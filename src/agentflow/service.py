"""Core AgentFlow application service coordinating threads, checkpointed runs, SSE, proposals, and durable worker."""

from __future__ import annotations

import asyncio
from datetime import timedelta
import os
from pathlib import Path
from typing import Any
from uuid import UUID

from agentflow.bridge.ingest_bridge import DocumentIngestBridge
from agentflow.core.crypto import canonical_digest, ensure_traceparent, extract_trace_id, scrub_pii_text
from agentflow.core.state_codec import decode_state_value, encode_state_value
from agentflow.core.state_store import PostgresStateStore
from agentflow.domain.contracts import (
    ActionProposal,
    AgentCheckpoint,
    AgentRun,
    AgentThread,
    ApprovalDecision,
    ApproveProposalRequest,
    ClarifyRunRequest,
    CreateProposalRequest,
    CreateRunRequest,
    CreateThreadRequest,
    EvidenceCitation,
    EvidenceRefs,
    ExecutionJob,
    IngestDocumentRequest,
    IngestJobRecord,
    PrincipalBinding,
    ReconcileDocumentsResponse,
    RejectProposalRequest,
    ResolveExecutionRequest,
    ReviseProposalRequest,
    RunEvent,
    utc_now,
)
from agentflow.erp.odoo_client import InMemoryOdooBackend, OdooBackend
from agentflow.integrations.http_clients import DocFlowHttpClient, RagFlowHttpClient
from agentflow.orchestration.gpuflow_adapters import (
    AgentFlowGpuOrchestrator,
    ConstrainedLocalLlmClient,
)
from agentflow.orchestration.state_graph import PlaybookStateGraph, classify_playbook
from agentflow.policy.engine import PolicyEngine, PolicyViolationError, assert_hitl_invariant
from agentflow.worker.executor import DurableProposalWorker


class AgentFlowServiceError(RuntimeError):
    def __init__(self, status_code: int, code: str, title: str, detail: str) -> None:
        super().__init__(detail)
        self.status_code = status_code
        self.code = code
        self.title = title
        self.detail = detail


class AgentFlowService:
    """Self-contained stateful AgentFlow service enforcing HITL, idempotency, and cross-service contracts."""

    def __init__(
        self,
        *,
        principals_by_token: dict[str, PrincipalBinding],
        odoo: OdooBackend | None = None,
        docflow: DocFlowHttpClient | None = None,
        ragflow: RagFlowHttpClient | None = None,
        llm_client: ConstrainedLocalLlmClient | None = None,
        gpuflow_state_dir: Path | None = None,
        state_store: PostgresStateStore | None = None,
    ) -> None:
        assert_hitl_invariant()
        self.principals_by_token = dict(principals_by_token)
        self.principals_by_subject = {p.subject: p for p in principals_by_token.values()}
        self.odoo: OdooBackend = odoo or InMemoryOdooBackend()
        self.docflow = docflow or DocFlowHttpClient(
            base_url=os.getenv("DOCFLOW_URL", "http://127.0.0.1:14000")
        )
        self.ragflow = ragflow or RagFlowHttpClient(
            base_url=os.getenv("RAGFLOW_URL", "http://127.0.0.1:14100")
        )
        self.policy = PolicyEngine()

        self.bridge = DocumentIngestBridge(
            odoo=self.odoo,
            docflow=self.docflow,
            ragflow=self.ragflow,
        )
        self.gpu_orchestrator = AgentFlowGpuOrchestrator(state_dir=gpuflow_state_dir)
        self.state_graph = PlaybookStateGraph(
            odoo=self.odoo,
            ragflow=self.ragflow,
            bridge=self.bridge,
            gpu_orchestrator=self.gpu_orchestrator,
            llm_client=llm_client,
        )
        self.worker = DurableProposalWorker(
            odoo=self.odoo,
            principal_lookup=lambda subj: self.principals_by_subject.get(subj),
            audit_sink=self._record_audit,
            durable_checkpoint=self.persist_state,
            validate_evidence=self._validate_execution_evidence,
        )

        self._threads: dict[UUID, AgentThread] = {}
        self._runs: dict[UUID, AgentRun] = {}
        self._run_requests: dict[UUID, CreateRunRequest] = {}
        self._checkpoints: dict[UUID, list[AgentCheckpoint]] = {}
        self._events: dict[UUID, list[RunEvent]] = {}
        self._citations_by_id: dict[UUID, tuple[int, EvidenceCitation]] = {}
        self._proposals: dict[UUID, ActionProposal] = {}
        self._decisions: dict[tuple[UUID, int], ApprovalDecision] = {}
        self._jobs: dict[UUID, ExecutionJob] = {}
        self._audit_log: list[dict[str, Any]] = []
        self._resource_scopes: dict[UUID, tuple[str, str, str]] = {}
        self._idempotency: dict[tuple[tuple[str, str, str], str, str, str], tuple[str, Any]] = {}
        self.state_store = state_store
        self._persist_lock = asyncio.Lock()
        self._job_worker_lock = asyncio.Lock()

    def register_principal(self, principal: PrincipalBinding) -> None:
        """Make a verified OIDC principal available to worker-side identity checks."""
        self.principals_by_subject[principal.subject] = principal

    def dump_state(self) -> dict[str, Any]:
        return encode_state_value(
            {
                "threads": self._threads,
                "runs": self._runs,
                "run_requests": self._run_requests,
                "checkpoints": self._checkpoints,
                "events": self._events,
                "citations": self._citations_by_id,
                "proposals": self._proposals,
                "decisions": self._decisions,
                "jobs": self._jobs,
                "audit_log": self._audit_log,
                "resource_scopes": self._resource_scopes,
                "idempotency": self._idempotency,
                "bridge": self.bridge.dump_state(),
            }
        )

    def restore_state(self, state: dict[str, Any]) -> None:
        restored = decode_state_value(state)
        self._threads = restored.get("threads", {})
        self._runs = restored.get("runs", {})
        self._run_requests = restored.get("run_requests", {})
        self._checkpoints = restored.get("checkpoints", {})
        self._events = restored.get("events", {})
        self._citations_by_id = restored.get("citations", {})
        self._proposals = restored.get("proposals", {})
        self._decisions = restored.get("decisions", {})
        self._jobs = restored.get("jobs", {})
        self._audit_log = restored.get("audit_log", [])
        self._resource_scopes = restored.get("resource_scopes", {})
        self._idempotency = restored.get("idempotency", {})
        self.bridge.restore_state(restored.get("bridge", {}))

    async def initialize_state(self) -> None:
        if self.state_store is None:
            return
        await self.state_store.initialize()
        state = await self.state_store.load()
        if state:
            self.restore_state(state)

    async def persist_state(self) -> None:
        if self.state_store is not None:
            async with self._persist_lock:
                await self.state_store.save(self.dump_state())

    def _record_audit(self, proposal_id: UUID, actor: str, event: str, detail: str = "") -> None:
        self._audit_log.append(
            {
                "proposal_id": str(proposal_id),
                "actor": actor,
                "event": event,
                "detail": detail,
                "timestamp": utc_now().isoformat(),
            }
        )

    def list_audit_events(self, proposal_id: UUID | None = None) -> list[dict[str, Any]]:
        if proposal_id is None:
            return list(self._audit_log)
        target = str(proposal_id)
        return [e for e in self._audit_log if e["proposal_id"] == target]

    def _check_idempotency(
        self,
        *,
        principal: PrincipalBinding,
        route: str,
        idempotency_key: str | None,
        payload: Any,
    ) -> tuple[str, Any | None]:
        if not idempotency_key or len(idempotency_key.strip()) < 6:
            raise AgentFlowServiceError(
                422,
                "IDEMPOTENCY_KEY_REQUIRED",
                "Idempotency-Key header required",
                "Durum değiştiren isteklerde en az 6 karakterlik `Idempotency-Key` başlığı zorunludur.",
            )
        digest = canonical_digest({"route": route, "payload": payload})
        key = (principal.resource_scope, principal.subject, route, idempotency_key.strip())
        saved = self._idempotency.get(key)
        if saved is not None:
            saved_digest, saved_response = saved
            if saved_digest != digest:
                raise AgentFlowServiceError(
                    409,
                    "IDEMPOTENCY_CONFLICT",
                    "Idempotency key reused with different payload",
                    "Aynı `Idempotency-Key` farklı bir istek içeriği için kullanılamaz.",
                )
            return digest, saved_response
        return digest, None

    def _save_idempotency(
        self,
        *,
        principal: PrincipalBinding,
        route: str,
        idempotency_key: str,
        digest: str,
        response: Any,
    ) -> None:
        self._idempotency[(principal.resource_scope, principal.subject, route, idempotency_key.strip())] = (digest, response)

    def _assert_resource_scope(self, principal: PrincipalBinding, resource_id: UUID) -> None:
        if self._resource_scopes.get(resource_id) != principal.resource_scope:
            raise AgentFlowServiceError(404, "RESOURCE_OUT_OF_SCOPE", "Resource not found", "Kayıt erişim kapsamında değil.")

    async def _assert_record_access(
        self, principal: PrincipalBinding, company_id: int, model: str, res_id: int,
    ) -> None:
        if not await self.odoo.can_read_record(principal, company_id, model=model, res_id=res_id):
            raise AgentFlowServiceError(403, "ODOO_RECORD_ACCESS_DENIED", "Odoo record access denied", "Odoo kaydına erişim yetkiniz bulunmuyor.")

    async def _check_cached_access(self, principal: PrincipalBinding, cached: Any) -> None:
        if isinstance(cached, AgentRun):
            await self._assert_run_access(principal, cached)
        elif isinstance(cached, ActionProposal):
            await self._assert_proposal_access(principal, cached)
        elif isinstance(cached, ExecutionJob):
            await self.get_execution(principal, cached.job_id)
        elif isinstance(cached, IngestJobRecord):
            self.get_ingest_job(principal, cached.job_id)
        elif isinstance(cached, AgentThread):
            self.get_thread(principal, cached.thread_id)
        elif isinstance(cached, ReconcileDocumentsResponse):
            self.policy.assert_company_access(principal, cached.company_id)
        elif isinstance(cached, tuple):
            for value in cached:
                await self._check_cached_access(principal, value)

    # ------------------------------------------------------------------
    # Threads
    # ------------------------------------------------------------------
    async def create_thread(
        self,
        *,
        principal: PrincipalBinding,
        req: CreateThreadRequest,
        idempotency_key: str | None,
    ) -> AgentThread:
        self.policy.assert_company_access(principal, req.company_id)
        await self.odoo.verify_identity(principal, req.company_id)
        digest, cached = self._check_idempotency(
            principal=principal,
            route="POST:/v1/threads",
            idempotency_key=idempotency_key,
            payload=req.model_dump(mode="json"),
        )
        if cached is not None:
            await self._check_cached_access(principal, cached)
            return cached
        thread = AgentThread(
            owner=principal.subject,
            company_id=req.company_id,
            title=req.title,
        )
        self._threads[thread.thread_id] = thread
        self._resource_scopes[thread.thread_id] = principal.resource_scope
        assert idempotency_key is not None
        self._save_idempotency(
            principal=principal,
            route="POST:/v1/threads",
            idempotency_key=idempotency_key,
            digest=digest,
            response=thread,
        )
        return thread

    def get_thread(self, principal: PrincipalBinding, thread_id: UUID) -> AgentThread:
        thread = self._threads.get(thread_id)
        if thread is None or thread.owner != principal.subject:
            raise AgentFlowServiceError(404, "THREAD_NOT_FOUND", "Thread not found", "Oturum bulunamadı.")
        self._assert_resource_scope(principal, thread_id)
        self.policy.assert_company_access(principal, thread.company_id)
        return thread

    # ------------------------------------------------------------------
    # Documents Bridge (DocFlow -> RagFlow)
    # ------------------------------------------------------------------
    async def ingest_document(
        self,
        *,
        principal: PrincipalBinding,
        req: IngestDocumentRequest,
        filename: str | None,
        content: bytes | None,
        mime_type: str = "application/pdf",
        idempotency_key: str | None,
        traceparent: str | None = None,
    ) -> IngestJobRecord:
        tp = ensure_traceparent(traceparent)
        trace_id = extract_trace_id(tp)
        digest, cached = self._check_idempotency(
            principal=principal,
            route="POST:/v1/documents/ingest",
            idempotency_key=idempotency_key,
            payload={
                "req": req.model_dump(mode="json"),
                "filename": filename,
                "sha": canonical_digest(content.hex()) if content else None,
            },
        )
        if cached is not None:
            await self._check_cached_access(principal, cached)
            return cached
        job = await self.bridge.ingest_document(
            principal=principal,
            req=req,
            filename=filename,
            content=content,
            mime_type=mime_type,
            trace_id=trace_id,
            traceparent=tp,
        )
        assert idempotency_key is not None
        self._save_idempotency(
            principal=principal,
            route="POST:/v1/documents/ingest",
            idempotency_key=idempotency_key,
            digest=digest,
            response=job,
        )
        return job

    def get_ingest_job(self, principal: PrincipalBinding, job_id: UUID) -> IngestJobRecord:
        job = self.bridge.get_job(principal, job_id)
        if job is None:
            raise AgentFlowServiceError(404, "INGEST_JOB_NOT_FOUND", "Job not found", "Belge işi bulunamadı.")
        self.policy.assert_company_access(principal, job.company_id)
        return job

    async def reconcile_documents(
        self,
        *,
        principal: PrincipalBinding,
        company_id: int,
        idempotency_key: str | None,
        traceparent: str | None = None,
    ) -> ReconcileDocumentsResponse:
        tp = ensure_traceparent(traceparent)
        digest, cached = self._check_idempotency(
            principal=principal,
            route="POST:/v1/documents/reconcile",
            idempotency_key=idempotency_key,
            payload={"company_id": company_id},
        )
        if cached is not None:
            await self._check_cached_access(principal, cached)
            return cached
        res = await self.bridge.reconcile_odoo_attachments(
            principal=principal,
            company_id=company_id,
            traceparent=tp,
        )
        assert idempotency_key is not None
        self._save_idempotency(
            principal=principal,
            route="POST:/v1/documents/reconcile",
            idempotency_key=idempotency_key,
            digest=digest,
            response=res,
        )
        return res

    # ------------------------------------------------------------------
    # Multi-Step Checkpointed Runs & SSE Events
    # ------------------------------------------------------------------
    def _make_event_emitter(self, run_id: UUID, trace_id: str):
        bucket = self._events.setdefault(run_id, [])

        def _emit(event_type: str, payload: dict[str, Any]) -> RunEvent:
            ev = RunEvent(
                sequence=len(bucket) + 1,
                run_id=run_id,
                event_type=event_type,  # type: ignore[arg-type]
                trace_id=trace_id,
                payload=payload,
            )
            bucket.append(ev)
            return ev

        return _emit

    async def create_run(
        self,
        *,
        principal: PrincipalBinding,
        req: CreateRunRequest,
        idempotency_key: str | None,
        traceparent: str | None = None,
    ) -> AgentRun:
        self.policy.assert_company_access(principal, req.company_id)
        tp = ensure_traceparent(traceparent)
        trace_id = extract_trace_id(tp)

        digest, cached = self._check_idempotency(
            principal=principal,
            route="POST:/v1/runs",
            idempotency_key=idempotency_key,
            payload=req.model_dump(mode="json"),
        )
        if cached is not None:
            await self._check_cached_access(principal, cached)
            return cached

        thread: AgentThread | None = None
        if req.thread_id is not None:
            thread = self.get_thread(principal, req.thread_id)
            if thread.company_id != req.company_id:
                raise AgentFlowServiceError(
                    422,
                    "THREAD_COMPANY_MISMATCH",
                    "Thread company mismatch",
                    "Gönderilen `thread_id` farklı bir şirket kapsamına ait.",
                )

        playbook = classify_playbook(req.question, req.playbook)
        run = AgentRun(
            thread_id=req.thread_id,
            owner=principal.subject,
            company_id=req.company_id,
            playbook=playbook,
            question=req.question,
            trace_id=trace_id,
        )
        self._runs[run.run_id] = run
        self._resource_scopes[run.run_id] = principal.resource_scope
        self._run_requests[run.run_id] = req
        ckpts: list[AgentCheckpoint] = []
        self._checkpoints[run.run_id] = ckpts
        emitter = self._make_event_emitter(run.run_id, trace_id)

        run = await self.state_graph.execute_or_resume(
            principal=principal,
            req=req,
            run=run,
            thread=thread,
            checkpoints=ckpts,
            emit_event=emitter,
            traceparent=tp,
        )
        for cit in run.citations:
            self._citations_by_id[cit.citation_id] = (run.company_id, cit)
            self._resource_scopes[cit.citation_id] = principal.resource_scope

        self._runs[run.run_id] = run
        assert idempotency_key is not None
        self._save_idempotency(
            principal=principal,
            route="POST:/v1/runs",
            idempotency_key=idempotency_key,
            digest=digest,
            response=run,
        )
        return run

    async def clarify_run(
        self,
        *,
        principal: PrincipalBinding,
        run_id: UUID,
        clarification: ClarifyRunRequest,
        idempotency_key: str | None,
        traceparent: str | None = None,
    ) -> AgentRun:
        run = await self.get_run(principal, run_id)
        if run.owner != principal.subject:
            raise AgentFlowServiceError(
                403,
                "RUN_OWNER_REQUIRED",
                "Only run owner can clarify",
                "Bekleyen çalışmayı yalnızca başlatan kullanıcı yanıtlayabilir.",
            )
        if run.status != "waiting_for_human":
            raise AgentFlowServiceError(
                409,
                "RUN_NOT_WAITING_FOR_HUMAN",
                "Run is not awaiting human clarification",
                f"Çalışma `waiting_for_human` durumunda değil (mevcut: {run.status}).",
            )

        digest, cached = self._check_idempotency(
            principal=principal,
            route=f"POST:/v1/runs/{run_id}/clarify",
            idempotency_key=idempotency_key,
            payload=clarification.model_dump(mode="json"),
        )
        if cached is not None:
            await self._check_cached_access(principal, cached)
            return cached

        # Resolve option_id -> entity_id if option was chosen
        resolved_clar = clarification
        if (
            clarification.selected_entity_id is None
            and clarification.selected_option_id
            and run.human_prompt
        ):
            for opt in run.human_prompt.options:
                if opt.option_id == clarification.selected_option_id and opt.entity_id is not None:
                    resolved_clar = clarification.model_copy(
                        update={"selected_entity_id": opt.entity_id}
                    )
                    break

        orig_req = self._run_requests[run_id]
        thread = self._threads.get(run.thread_id) if run.thread_id else None
        ckpts = self._checkpoints.setdefault(run_id, [])
        tp = ensure_traceparent(traceparent)
        emitter = self._make_event_emitter(run_id, run.trace_id)

        run.status = "running"
        run = await self.state_graph.execute_or_resume(
            principal=principal,
            req=orig_req,
            run=run,
            thread=thread,
            checkpoints=ckpts,
            emit_event=emitter,
            clarification=resolved_clar,
            traceparent=tp,
        )
        for cit in run.citations:
            self._citations_by_id[cit.citation_id] = (run.company_id, cit)
            self._resource_scopes[cit.citation_id] = principal.resource_scope

        self._runs[run_id] = run
        assert idempotency_key is not None
        self._save_idempotency(
            principal=principal,
            route=f"POST:/v1/runs/{run_id}/clarify",
            idempotency_key=idempotency_key,
            digest=digest,
            response=run,
        )
        return run

    async def get_run(self, principal: PrincipalBinding, run_id: UUID) -> AgentRun:
        run = self._runs.get(run_id)
        if run is None:
            raise AgentFlowServiceError(404, "RUN_NOT_FOUND", "Run not found", "Çalışma bulunamadı.")
        await self._assert_run_access(principal, run)
        return run

    async def _assert_run_access(self, principal: PrincipalBinding, run: AgentRun) -> None:
        if run.owner != principal.subject:
            raise AgentFlowServiceError(404, "RUN_NOT_FOUND", "Run not found", "Çalışma bulunamadı.")
        self._assert_resource_scope(principal, run.run_id)
        self.policy.assert_company_access(principal, run.company_id)
        records = {(record.model, record.res_id) for record in run.erp_records}
        for trace in run.tool_traces:
            for ref in trace.erp_record_refs:
                model, _, record_id = ref.partition(":")
                if model != "mail.activity" and record_id.isdecimal():
                    records.add((model, int(record_id)))
        for model, res_id in sorted(records):
            await self._assert_record_access(principal, run.company_id, model, res_id)
        for citation in run.citations:
            await self._assert_citation_access(principal, run.company_id, citation)

    async def get_run_events(self, principal: PrincipalBinding, run_id: UUID) -> list[RunEvent]:
        await self.get_run(principal, run_id)
        return list(self._events.get(run_id, []))

    async def get_run_checkpoints(self, principal: PrincipalBinding, run_id: UUID) -> list[AgentCheckpoint]:
        await self.get_run(principal, run_id)
        return list(self._checkpoints.get(run_id, []))

    async def get_citation_preview(
        self,
        *,
        principal: PrincipalBinding,
        citation_id: UUID,
        traceparent: str | None = None,
    ) -> bytes:
        entry = self._citations_by_id.get(citation_id)
        if entry is None:
            raise AgentFlowServiceError(404, "CITATION_NOT_FOUND", "Citation not found", "Atıf bulunamadı.")
        self._assert_resource_scope(principal, citation_id)
        company_id, cit = entry
        self.policy.assert_company_access(principal, company_id)
        await self._assert_citation_access(principal, company_id, cit)
        return await self.ragflow.fetch_citation_preview(
            bearer_token=principal.ragflow_token,
            citation_id=citation_id,
            traceparent=traceparent,
        )

    async def _assert_citation_access(
        self, principal: PrincipalBinding, company_id: int, citation: EvidenceCitation,
    ) -> None:
        if not await self.bridge.can_read_source(principal, company_id, citation.source_id):
            raise AgentFlowServiceError(403, "LATE_BINDING_ACL_DENIED", "Linked Odoo record access denied", "Atfın bağlı olduğu Odoo kaydına erişim yetkiniz bulunmuyor.")

    # ------------------------------------------------------------------
    # HITL Proposals, Four-Eyes Approvals & Durable Execution
    # ------------------------------------------------------------------
    async def _build_proposal_components(
        self,
        *,
        principal: PrincipalBinding,
        company_id: int,
        run_id: UUID | None,
        action_type: str,
        target_model: str,
        target_id: int,
        assignee_id: int | None,
        deadline: Any,
        summary: str,
        citation_ids: list[UUID],
        requested_policy: Any,
    ) -> tuple[Any, Any, str | None, dict[str, Any], Any, EvidenceRefs, list[Any]]:
        self.policy.assert_company_access(principal, company_id)
        await self.odoo.verify_identity(principal, company_id)
        self.policy.validate_deadline(deadline, today=self.state_graph.reference_date)

        risk_tier, approval_policy = self.policy.classify_action(
            principal=principal,
            action_type=action_type,  # type: ignore[arg-type]
            assignee_id=assignee_id,
            requested_policy=requested_policy,
        )

        erp_snapshot = await self.odoo.get_record_snapshot(
            principal, company_id, model=target_model, res_id=target_id
        )

        assignee_name: str | None = None
        clean_summary = scrub_pii_text(summary)
        if action_type == "odoo.mail_activity.create":
            eff_assignee = assignee_id or principal.odoo_uid
            if deadline is None:
                raise AgentFlowServiceError(
                    422,
                    "DEADLINE_REQUIRED",
                    "Deadline required for mail.activity",
                    "`odoo.mail_activity.create` önerisi için `deadline` alanı zorunludur.",
                )
            assignee_name = await self.odoo.validate_assignee(principal, company_id, eff_assignee)
            write_values: dict[str, Any] = {
                "res_model": target_model,
                "res_id": target_id,
                "user_id": eff_assignee,
                "date_deadline": deadline.isoformat(),
                "summary": clean_summary,
            }
        else:
            write_values = {
                "res_model": target_model,
                "res_id": target_id,
                "body": clean_summary,
            }

        rag_corpus_id: UUID | None = None
        rag_snapshot_id: UUID | None = None
        has_flagged = False
        linked_run: AgentRun | None = None
        if run_id is not None:
            linked_run = await self.get_run(principal, run_id)
            if linked_run.company_id != company_id:
                raise AgentFlowServiceError(
                    422,
                    "RUN_COMPANY_MISMATCH",
                    "Run company mismatch",
                    "Bağlanan çalışma farklı bir şirkete ait.",
                )
            rag_corpus_id = linked_run.rag_corpus_id
            rag_snapshot_id = linked_run.rag_snapshot_id

        allowed_citations = {citation.citation_id: citation for citation in linked_run.citations} if linked_run else {}
        for cid in citation_ids:
            citation = allowed_citations.get(cid)
            if citation is None:
                raise AgentFlowServiceError(
                    422,
                    "UNKNOWN_CITATION_ID",
                    "Citation not found in company scope",
                    f"Atıf doğrulanamadı veya şirket kapsamı dışında: {cid}",
                )
            if "needs_review" in citation.quality_flags:
                has_flagged = True

        evidence_refs = EvidenceRefs(
            rag_corpus_id=rag_corpus_id,
            rag_snapshot_id=rag_snapshot_id,
            citation_ids=list(citation_ids),
            has_flagged_evidence=has_flagged,
        )

        edit_diffs = self.policy.compute_human_edit_diff(
            linked_run.candidate_draft if linked_run else None,
            action_type=action_type,  # type: ignore[arg-type]
            target_model=target_model,
            target_id=target_id,
            assignee_id=assignee_id or (principal.odoo_uid if action_type == "odoo.mail_activity.create" else None),
            deadline=deadline,
            summary=clean_summary,
            citation_ids=citation_ids,
        )
        return risk_tier, approval_policy, assignee_name, write_values, erp_snapshot, evidence_refs, edit_diffs

    async def create_proposal(
        self,
        *,
        principal: PrincipalBinding,
        req: CreateProposalRequest,
        idempotency_key: str | None,
        traceparent: str | None = None,
    ) -> ActionProposal:
        assert_hitl_invariant()
        tp = ensure_traceparent(traceparent)
        trace_id = extract_trace_id(tp)

        digest_idem, cached = self._check_idempotency(
            principal=principal,
            route="POST:/v1/proposals",
            idempotency_key=idempotency_key,
            payload=req.model_dump(mode="json"),
        )
        if cached is not None:
            await self._check_cached_access(principal, cached)
            return cached

        (
            risk_tier,
            approval_policy,
            assignee_name,
            write_values,
            erp_snapshot,
            evidence_refs,
            edit_diffs,
        ) = await self._build_proposal_components(
            principal=principal,
            company_id=req.company_id,
            run_id=req.run_id,
            action_type=req.action_type,
            target_model=req.target_model,
            target_id=req.target_id,
            assignee_id=req.assignee_id,
            deadline=req.deadline,
            summary=req.summary,
            citation_ids=req.citation_ids,
            requested_policy=req.requested_policy,
        )

        eff_assignee = (
            req.assignee_id or principal.odoo_uid
            if req.action_type == "odoo.mail_activity.create"
            else None
        )
        sig = self.policy.sign_proposal_payload(
            company_id=req.company_id,
            owner_subject=principal.subject,
            owner_odoo_uid=principal.odoo_uid,
            version=1,
            approval_policy=approval_policy,
            action_type=req.action_type,
            target_model=req.target_model,
            target_id=req.target_id,
            odoo_write_values=write_values,
            erp_snapshot=erp_snapshot,
            evidence_refs=evidence_refs,
        )
        now = utc_now()
        proposal = ActionProposal(
            run_id=req.run_id,
            owner=principal.subject,
            owner_name=principal.name,
            owner_odoo_uid=principal.odoo_uid,
            company_id=req.company_id,
            version=1,
            risk_tier=risk_tier,
            approval_policy=approval_policy,
            action_type=req.action_type,
            target_model=req.target_model,
            target_id=req.target_id,
            assignee_id=eff_assignee,
            assignee_name=assignee_name,
            deadline=req.deadline,
            summary=scrub_pii_text(req.summary),
            odoo_write_values=write_values,
            erp_snapshot=erp_snapshot,
            evidence_refs=evidence_refs,
            human_edit_diff=edit_diffs,
            digest=sig,
            status="PENDING",
            trace_id=trace_id,
            expires_at=now + timedelta(hours=24),
            created_at=now,
            updated_at=now,
        )
        self._proposals[proposal.proposal_id] = proposal
        self._resource_scopes[proposal.proposal_id] = principal.resource_scope
        self._record_audit(
            proposal.proposal_id,
            principal.subject,
            "PROPOSED",
            f"v1 ({approval_policy}, edits={len(edit_diffs)})",
        )
        assert idempotency_key is not None
        self._save_idempotency(
            principal=principal,
            route="POST:/v1/proposals",
            idempotency_key=idempotency_key,
            digest=digest_idem,
            response=proposal,
        )
        return proposal

    async def revise_proposal(
        self,
        *,
        principal: PrincipalBinding,
        proposal_id: UUID,
        req: ReviseProposalRequest,
        idempotency_key: str | None,
        traceparent: str | None = None,
    ) -> ActionProposal:
        existing = await self.get_proposal(principal, proposal_id)
        if existing.owner != principal.subject:
            raise AgentFlowServiceError(
                403,
                "PROPOSAL_OWNER_REQUIRED",
                "Only proposal owner can revise",
                "Öneriyi yalnızca oluşturan kullanıcı güncelleyebilir.",
            )
        if existing.status != "PENDING":
            raise AgentFlowServiceError(
                409,
                "PROPOSAL_NOT_REVISABLE",
                "Proposal is no longer pending",
                "Yalnızca `PENDING` durumundaki öneriler sürümlenebilir.",
            )

        digest_idem, cached = self._check_idempotency(
            principal=principal,
            route=f"POST:/v1/proposals/{proposal_id}/revisions",
            idempotency_key=idempotency_key,
            payload=req.model_dump(mode="json"),
        )
        if cached is not None:
            await self._check_cached_access(principal, cached)
            return cached

        new_citations = (
            req.citation_ids if req.citation_ids is not None else existing.evidence_refs.citation_ids
        )
        new_deadline = req.deadline if req.deadline is not None else existing.deadline
        new_assignee = req.assignee_id if req.assignee_id is not None else existing.assignee_id

        (
            risk_tier,
            approval_policy,
            assignee_name,
            write_values,
            erp_snapshot,
            evidence_refs,
            edit_diffs,
        ) = await self._build_proposal_components(
            principal=principal,
            company_id=existing.company_id,
            run_id=existing.run_id,
            action_type=existing.action_type,
            target_model=existing.target_model,
            target_id=existing.target_id,
            assignee_id=new_assignee,
            deadline=new_deadline,
            summary=req.summary,
            citation_ids=new_citations,
            requested_policy=existing.approval_policy,
        )

        self._assert_current_proposal(existing)
        new_version = existing.version + 1
        sig = self.policy.sign_proposal_payload(
            company_id=existing.company_id,
            owner_subject=principal.subject,
            owner_odoo_uid=principal.odoo_uid,
            version=new_version,
            approval_policy=approval_policy,
            action_type=existing.action_type,
            target_model=existing.target_model,
            target_id=existing.target_id,
            odoo_write_values=write_values,
            erp_snapshot=erp_snapshot,
            evidence_refs=evidence_refs,
        )
        now = utc_now()
        updated = existing.model_copy(
            update={
                "version": new_version,
                "risk_tier": risk_tier,
                "approval_policy": approval_policy,
                "assignee_id": new_assignee,
                "assignee_name": assignee_name,
                "deadline": new_deadline,
                "summary": scrub_pii_text(req.summary),
                "odoo_write_values": write_values,
                "erp_snapshot": erp_snapshot,
                "evidence_refs": evidence_refs,
                "human_edit_diff": edit_diffs,
                "digest": sig,
                "expires_at": now + timedelta(hours=24),
                "updated_at": now,
            }
        )
        self._proposals[proposal_id] = updated
        self._record_audit(proposal_id, principal.subject, "REVISED", f"v{new_version}")
        assert idempotency_key is not None
        self._save_idempotency(
            principal=principal,
            route=f"POST:/v1/proposals/{proposal_id}/revisions",
            idempotency_key=idempotency_key,
            digest=digest_idem,
            response=updated,
        )
        return updated

    def _assert_current_proposal(self, proposal: ActionProposal) -> None:
        current = self._proposals[proposal.proposal_id]
        if current is not proposal or current.status != "PENDING" or current.expires_at <= utc_now():
            raise AgentFlowServiceError(409, "PROPOSAL_CHANGED", "Proposal changed", "Öneri değişti, karara bağlandı veya süresi doldu. Güncel sürümü yeniden inceleyin.")

    async def _assert_proposal_access(self, principal: PrincipalBinding, proposal: ActionProposal) -> None:
        self._assert_resource_scope(principal, proposal.proposal_id)
        self.policy.assert_company_access(principal, proposal.company_id)
        await self._assert_record_access(principal, proposal.company_id, proposal.target_model, proposal.target_id)
        await self._assert_proposal_evidence(principal, proposal)

    async def _validate_execution_evidence(self, principal: PrincipalBinding, proposal: ActionProposal) -> None:
        try:
            await self._assert_proposal_evidence(principal, proposal)
        except AgentFlowServiceError as exc:
            raise PolicyViolationError(exc.status_code, exc.code, exc.title, exc.detail) from exc

    async def _assert_proposal_evidence(self, principal: PrincipalBinding, proposal: ActionProposal) -> None:
        for citation_id in proposal.evidence_refs.citation_ids:
            entry = self._citations_by_id.get(citation_id)
            if entry is None or entry[0] != proposal.company_id:
                raise AgentFlowServiceError(403, "CITATION_UNAVAILABLE", "Citation unavailable", "Önerinin kanıtına erişilemiyor.")
            self._assert_resource_scope(principal, citation_id)
            await self._assert_citation_access(principal, proposal.company_id, entry[1])

    async def get_proposal(self, principal: PrincipalBinding, proposal_id: UUID) -> ActionProposal:
        proposal = self._proposals.get(proposal_id)
        if proposal is None:
            raise AgentFlowServiceError(404, "PROPOSAL_NOT_FOUND", "Proposal not found", "Öneri bulunamadı.")
        await self._assert_proposal_access(principal, proposal)
        if proposal is self._proposals[proposal_id] and proposal.status == "PENDING" and proposal.expires_at <= utc_now():
            return proposal.model_copy(update={"status": "EXPIRED"})
        return proposal

    async def list_pending_approvals(self, principal: PrincipalBinding) -> list[ActionProposal]:
        now = utc_now()
        visible: list[ActionProposal] = []
        for p in list(self._proposals.values()):
            if p.company_id not in principal.approve_companies or p.company_id not in principal.companies:
                continue
            if self._resource_scopes.get(p.proposal_id) != principal.resource_scope:
                continue
            if p.status != "PENDING" or p.expires_at <= now:
                continue
            if p.approval_policy == "four_eyes" and (
                p.owner == principal.subject or p.owner_odoo_uid == principal.odoo_uid
            ):
                continue
            try:
                await self._assert_proposal_access(principal, p)
            except AgentFlowServiceError:
                continue
            if self._proposals[p.proposal_id] is p and p.status == "PENDING" and p.expires_at > utc_now():
                visible.append(p)
        visible.sort(key=lambda x: x.created_at)
        return visible

    async def approve_proposal(
        self,
        *,
        principal: PrincipalBinding,
        proposal_id: UUID,
        req: ApproveProposalRequest,
        idempotency_key: str | None,
        auto_run_worker: bool = False,
        traceparent: str | None = None,
    ) -> tuple[ActionProposal, ExecutionJob]:
        assert_hitl_invariant()
        tp = ensure_traceparent(traceparent)
        trace_id = extract_trace_id(tp)

        digest_idem, cached = self._check_idempotency(
            principal=principal,
            route=f"POST:/v1/proposals/{proposal_id}/approve",
            idempotency_key=idempotency_key,
            payload=req.model_dump(mode="json"),
        )
        if cached is not None:
            await self._check_cached_access(principal, cached)
            return cached

        proposal = await self.get_proposal(principal, proposal_id)
        await self.odoo.verify_identity(principal, proposal.company_id)
        # Re-verify approver can actually read target Odoo record right now!
        await self.odoo.get_record_snapshot(
            principal,
            proposal.company_id,
            model=proposal.target_model,
            res_id=proposal.target_id,
        )

        self.policy.verify_approval(proposal=proposal, approver=principal, request=req)
        self._assert_current_proposal(proposal)

        decision = ApprovalDecision(
            proposal_id=proposal.proposal_id,
            version=proposal.version,
            actor=principal.subject,
            actor_odoo_uid=principal.odoo_uid,
            decision="APPROVED",
            digest=proposal.digest,
            acknowledged_flagged_evidence=req.acknowledge_flagged_evidence,
            note=req.comment,
            trace_id=trace_id,
        )
        self._decisions[(proposal.proposal_id, proposal.version)] = decision

        ext_model = (
            "mail.activity"
            if proposal.action_type == "odoo.mail_activity.create"
            else "mail.message"
        )
        job = ExecutionJob(
            proposal_id=proposal.proposal_id,
            version=proposal.version,
            company_id=proposal.company_id,
            state="QUEUED",
            external_model=ext_model,
            trace_id=trace_id,
        )
        self._jobs[job.job_id] = job

        proposal.status = "APPROVED"
        proposal.approver = principal.subject
        proposal.execution_id = job.job_id
        proposal.updated_at = utc_now()
        self._proposals[proposal.proposal_id] = proposal
        self._record_audit(proposal.proposal_id, principal.subject, "APPROVED", req.comment)

        if auto_run_worker:
            await self.process_execution_job(job.job_id)

        result = (self._proposals[proposal.proposal_id], self._jobs[job.job_id])
        assert idempotency_key is not None
        self._save_idempotency(
            principal=principal,
            route=f"POST:/v1/proposals/{proposal_id}/approve",
            idempotency_key=idempotency_key,
            digest=digest_idem,
            response=result,
        )
        return result

    async def reject_proposal(
        self,
        *,
        principal: PrincipalBinding,
        proposal_id: UUID,
        req: RejectProposalRequest,
        idempotency_key: str | None,
        traceparent: str | None = None,
    ) -> ActionProposal:
        tp = ensure_traceparent(traceparent)
        trace_id = extract_trace_id(tp)

        digest_idem, cached = self._check_idempotency(
            principal=principal,
            route=f"POST:/v1/proposals/{proposal_id}/reject",
            idempotency_key=idempotency_key,
            payload=req.model_dump(mode="json"),
        )
        if cached is not None:
            await self._check_cached_access(principal, cached)
            return cached

        proposal = await self.get_proposal(principal, proposal_id)
        self.policy.assert_company_access(principal, proposal.company_id, require_approve=True)
        if proposal.status != "PENDING":
            raise PolicyViolationError(409, "PROPOSAL_NOT_PENDING", "Proposal not pending", "Öneri beklemede değil.")
        if req.version != proposal.version or req.digest != proposal.digest:
            raise PolicyViolationError(409, "PROPOSAL_DIGEST_MISMATCH", "Digest mismatch", "Öneri özeti değişmiş.")
        self._assert_current_proposal(proposal)
        if proposal.approval_policy == "four_eyes" and (
            principal.subject == proposal.owner or principal.odoo_uid == proposal.owner_odoo_uid
        ):
            raise PolicyViolationError(
                403,
                "SECOND_APPROVER_REQUIRED",
                "Second human reviewer required",
                "Çift göz politikasında öneriyi açan kişi karar veremez.",
            )

        decision = ApprovalDecision(
            proposal_id=proposal.proposal_id,
            version=proposal.version,
            actor=principal.subject,
            actor_odoo_uid=principal.odoo_uid,
            decision="REJECTED",
            digest=proposal.digest,
            rejection_reason=req.reason,
            note=req.note,
            trace_id=trace_id,
        )
        self._decisions[(proposal.proposal_id, proposal.version)] = decision

        proposal.status = "REJECTED"
        proposal.approver = principal.subject
        proposal.rejection_reason = req.reason
        proposal.rejection_note = req.note
        proposal.updated_at = utc_now()
        self._proposals[proposal.proposal_id] = proposal
        self._record_audit(proposal.proposal_id, principal.subject, "REJECTED", f"{req.reason}: {req.note}")

        assert idempotency_key is not None
        self._save_idempotency(
            principal=principal,
            route=f"POST:/v1/proposals/{proposal_id}/reject",
            idempotency_key=idempotency_key,
            digest=digest_idem,
            response=proposal,
        )
        return proposal

    async def process_execution_job(self, job_id: UUID) -> ExecutionJob:
        async with self._job_worker_lock:
            job = self._jobs.get(job_id)
            if job is None:
                raise AgentFlowServiceError(
                    404, "JOB_NOT_FOUND", "Execution job not found", "İş bulunamadı."
                )
            proposal = self._proposals[job.proposal_id]
            decision = self._decisions.get((proposal.proposal_id, job.version))
            return await self.worker.process_job(
                job=job, proposal=proposal, decision=decision,
                resource_scope=self._resource_scopes.get(proposal.proposal_id),
            )

    async def process_all_queued_jobs(self) -> int:
        processed = 0
        for job in list(self._jobs.values()):
            if job.state in ("QUEUED", "VERIFYING", "SENDING"):
                await self.process_execution_job(job.job_id)
                processed += 1
        if processed:
            await self.persist_state()
        return processed

    async def get_execution(self, principal: PrincipalBinding, job_id: UUID) -> ExecutionJob:
        job = self._jobs.get(job_id)
        if job is None:
            raise AgentFlowServiceError(404, "JOB_NOT_FOUND", "Execution job not found", "Yürütme işi bulunamadı.")
        await self.get_proposal(principal, job.proposal_id)
        return job

    async def resolve_execution(
        self,
        *,
        principal: PrincipalBinding,
        job_id: UUID,
        req: ResolveExecutionRequest,
        idempotency_key: str | None,
    ) -> ExecutionJob:
        digest_idem, cached = self._check_idempotency(
            principal=principal,
            route=f"POST:/v1/executions/{job_id}/resolve",
            idempotency_key=idempotency_key,
            payload=req.model_dump(mode="json"),
        )
        if cached is not None:
            await self._check_cached_access(principal, cached)
            return cached

        job = await self.get_execution(principal, job_id)
        proposal = self._proposals[job.proposal_id]
        resolved = await self.worker.resolve_by_human(
            job=job,
            proposal=proposal,
            operator=principal,
            req=req,
        )
        assert idempotency_key is not None
        self._save_idempotency(
            principal=principal,
            route=f"POST:/v1/executions/{job_id}/resolve",
            idempotency_key=idempotency_key,
            digest=digest_idem,
            response=resolved,
        )
        return resolved
