"""FastAPI REST v1 application for AgentFlow with SSE event streaming, W3C trace correlation, and HITL gates."""

from __future__ import annotations

import asyncio
import json
import logging
import os
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator
from uuid import UUID, uuid4

from fastapi import Depends, FastAPI, File, Form, Header, HTTPException, Query, Request, Response, UploadFile
from fastapi.responses import HTMLResponse, JSONResponse, StreamingResponse

from agentflow import AUTO_EXECUTE_ENABLED, __version__
from agentflow.api.operator_ui import OPERATOR_CONSOLE_HTML
from agentflow.core.crypto import ensure_traceparent, extract_trace_id
from agentflow.domain.contracts import (
    ActionProposal,
    AgentCheckpoint,
    AgentRun,
    AgentThread,
    ApproveProposalRequest,
    ClarifyRunRequest,
    CreateProposalRequest,
    CreateRunRequest,
    CreateThreadRequest,
    ExecutionJob,
    IngestDocumentRequest,
    IngestJobRecord,
    MCPToolDescriptor,
    PrincipalBinding,
    ProblemDetail,
    ReconcileDocumentsResponse,
    RejectProposalRequest,
    ResolveExecutionRequest,
    ReviseProposalRequest,
    StrictModel,
)
from agentflow.api.oidc import OidcAuthenticationError, OidcPrincipalAuthenticator
from agentflow.core.state_store import state_store_from_env
from agentflow.erp.odoo_client import OdooJson2Client, OdooRpcError
from agentflow.integrations.http_clients import DownstreamHttpError
from agentflow.mcp.registry import get_mcp_tool_descriptors
from agentflow.policy.engine import PolicyViolationError, assert_hitl_invariant
from agentflow.service import AgentFlowService, AgentFlowServiceError

logger = logging.getLogger(__name__)

class ApprovalActionResponse(StrictModel):
    proposal: ActionProposal
    execution: ExecutionJob


class ReconcileRequest(StrictModel):
    company_id: int


DEFAULT_DEV_PRINCIPALS: dict[str, PrincipalBinding] = {
    "dev-ayse-maker": PrincipalBinding(
        subject="ayse",
        name="Ayşe Yılmaz",
        tenant_id="tenant_a",
        odoo_uid=11,
        companies=[1],
        approve_companies=[1],
        allow_single_human_tier1=False,
        key_ref="ayse_key",
        docflow_token="dev-tenant-a-admin",
        ragflow_token="dev-tenant-a-admin",
    ),
    "dev-deniz-approver": PrincipalBinding(
        subject="deniz",
        name="Deniz Kaya",
        tenant_id="tenant_a",
        odoo_uid=12,
        companies=[1],
        approve_companies=[1],
        allow_single_human_tier1=False,
        key_ref="deniz_key",
        docflow_token="dev-tenant-a-admin",
        ragflow_token="dev-tenant-a-admin",
    ),
    "dev-solo-tier1": PrincipalBinding(
        subject="selin",
        name="Selin Arslan",
        tenant_id="tenant_a",
        odoo_uid=12,
        companies=[1],
        approve_companies=[1],
        allow_single_human_tier1=True,
        key_ref="deniz_key",
        docflow_token="dev-tenant-a-admin",
        ragflow_token="dev-tenant-a-admin",
    ),
    "dev-cem-company2": PrincipalBinding(
        subject="cem",
        name="Cem Demir",
        tenant_id="tenant_b",
        odoo_uid=21,
        companies=[2],
        approve_companies=[2],
        allow_single_human_tier1=False,
        key_ref="cem_key",
        docflow_token="dev-tenant-b-admin",
        ragflow_token="dev-tenant-b-admin",
    ),
}


def _problem_response(
    request: Request,
    *,
    status: int,
    code: str,
    title: str,
    detail: str,
) -> JSONResponse:
    trace_id = getattr(request.state, "trace_id", None)
    body = ProblemDetail(
        type=f"https://agentflow.local/problems/{code.lower()}",
        title=title,
        status=status,
        code=code,
        detail=detail,
        instance=str(request.url.path),
        trace_id=trace_id,
    )
    return JSONResponse(
        status_code=status,
        content=body.model_dump(mode="json"),
        media_type="application/problem+json",
    )


def create_app(
    *,
    service: AgentFlowService | None = None,
    principals: dict[str, PrincipalBinding] | None = None,
) -> FastAPI:
    assert_hitl_invariant()
    environment = os.getenv("AGENTFLOW_ENV", "development").strip().lower()
    auth_mode = os.getenv("AGENTFLOW_AUTH_MODE", "dev").strip().lower()
    if environment not in ("development", "test", "production"):
        raise RuntimeError("AGENTFLOW_ENV must be 'development', 'test' or 'production'.")
    default_odoo_mode = "live" if environment == "production" else "dev"
    odoo_mode = os.getenv("AGENTFLOW_ODOO_BACKEND", default_odoo_mode).strip().lower()
    if environment == "production" and auth_mode != "oidc":
        raise RuntimeError("Production requires AGENTFLOW_AUTH_MODE=oidc.")
    if environment == "production" and odoo_mode != "live":
        raise RuntimeError("Production requires AGENTFLOW_ODOO_BACKEND=live.")
    if auth_mode not in ("dev", "oidc"):
        raise RuntimeError("AGENTFLOW_AUTH_MODE must be 'dev' or 'oidc'.")
    if odoo_mode not in ("dev", "live"):
        raise RuntimeError("AGENTFLOW_ODOO_BACKEND must be 'dev' or 'live'.")

    oidc_authenticator = OidcPrincipalAuthenticator.from_env() if auth_mode == "oidc" else None
    if principals is not None:
        token_map = dict(principals)
    elif oidc_authenticator is not None:
        token_map = {}
    else:
        token_map = dict(DEFAULT_DEV_PRINCIPALS)
    if service is not None:
        svc = service
    else:
        state_store = state_store_from_env()
        svc = AgentFlowService(
            principals_by_token=token_map,
            odoo=OdooJson2Client() if odoo_mode == "live" else None,
            state_store=state_store,
        )
    if environment == "production":
        if svc.state_store is None:
            raise RuntimeError("Production requires AGENTFLOW_DB_URL for persistent service state.")
        if not isinstance(svc.odoo, OdooJson2Client):
            raise RuntimeError("Production requires the live Odoo JSON-2 backend.")
    if oidc_authenticator is not None:
        for configured_principal in oidc_authenticator.configured_principals():
            svc.register_principal(configured_principal)

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        app.state.ready = False
        worker_task: asyncio.Task[None] | None = None
        try:
            await svc.initialize_state()
            app.state.ready = True
            worker_task = asyncio.create_task(execution_worker_loop(), name="agentflow-execution-worker")
            yield
        finally:
            app.state.ready = False
            if worker_task is not None:
                worker_task.cancel()
                try:
                    await worker_task
                except asyncio.CancelledError:
                    pass
            if svc.state_store is not None:
                await svc.state_store.close()

    async def execution_worker_loop() -> None:
        while True:
            try:
                await svc.process_all_queued_jobs()
            except Exception:
                logger.exception("AgentFlow queued execution worker failed")
            await asyncio.sleep(1.0)

    app = FastAPI(
        title="AgentFlow Odoo Operations & HITL Evidence API",
        version=__version__,
        lifespan=lifespan,
        description=(
            "Human-in-the-loop Odoo ERP operations agent service orchestrated on GPUFlow "
            "with grounded DocFlow packages and RagFlow CorpusSnapshots."
        ),
    )
    app.state.service = svc
    app.state.tokens = token_map
    app.state.ready = svc.state_store is None

    @app.middleware("http")
    async def trace_and_security_headers(request: Request, call_next: Any) -> Response:
        tp = ensure_traceparent(request.headers.get("traceparent"))
        trace_id = extract_trace_id(tp)
        request.state.traceparent = tp
        request.state.trace_id = trace_id
        req_id = request.headers.get("X-Request-ID") or str(uuid4())

        expected_origin = os.getenv("AGENTFLOW_ENFORCE_ORIGIN")
        if (
            expected_origin
            and request.method not in ("GET", "HEAD", "OPTIONS")
            and request.headers.get("origin") != expected_origin
        ):
            resp: Response = _problem_response(
                request,
                status=403,
                code="ORIGIN_MISMATCH",
                title="Origin validation failed",
                detail="İstek kaynağı doğrulanamadı.",
            )
        else:
            resp = await call_next(request)

        if request.method in ("POST", "PUT", "PATCH", "DELETE"):
            await svc.persist_state()

        resp.headers["Cache-Control"] = "no-store"
        resp.headers["X-Request-ID"] = req_id
        resp.headers["traceparent"] = tp
        return resp

    @app.exception_handler(PolicyViolationError)
    async def _on_policy_error(request: Request, exc: PolicyViolationError) -> JSONResponse:
        return _problem_response(
            request,
            status=exc.status_code,
            code=exc.code,
            title=exc.title,
            detail=exc.detail,
        )

    @app.exception_handler(AgentFlowServiceError)
    async def _on_service_error(request: Request, exc: AgentFlowServiceError) -> JSONResponse:
        return _problem_response(
            request,
            status=exc.status_code,
            code=exc.code,
            title=exc.title,
            detail=exc.detail,
        )

    @app.exception_handler(OdooRpcError)
    async def _on_odoo_error(request: Request, exc: OdooRpcError) -> JSONResponse:
        return _problem_response(
            request,
            status=exc.status_code,
            code=exc.code,
            title="Odoo ERP RPC error",
            detail=exc.detail,
        )

    @app.exception_handler(DownstreamHttpError)
    async def _on_downstream_error(request: Request, exc: DownstreamHttpError) -> JSONResponse:
        return _problem_response(
            request,
            status=exc.status_code if exc.status_code in (403, 404, 409, 422) else 502,
            code=exc.code,
            title=f"Downstream {exc.service} error",
            detail=exc.detail,
        )

    async def get_principal(authorization: str = Header(default="")) -> PrincipalBinding:
        if not authorization.startswith("Bearer "):
            raise HTTPException(status_code=401, detail="Bearer oturum jetonu zorunludur.")
        raw = authorization[len("Bearer ") :].strip()
        if oidc_authenticator is not None:
            try:
                principal = await oidc_authenticator.resolve(raw)
                svc.register_principal(principal)
                return principal
            except OidcAuthenticationError as exc:
                raise HTTPException(status_code=401, detail=str(exc)) from exc
        if environment == "production":
            raise HTTPException(status_code=401, detail="Üretimde geliştirme token'ları kapalıdır.")
        principal = app.state.tokens.get(raw)
        if principal is None:
            raise HTTPException(status_code=401, detail="Geçersiz oturum jetonu.")
        return principal

    @app.get("/healthz")
    async def healthz() -> dict[str, Any]:
        assert_hitl_invariant()
        return {
            "ok": True,
            "service": "agentflow",
            "version": __version__,
            "auto_execute_enabled": AUTO_EXECUTE_ENABLED,
        }

    @app.get("/readyz", response_model=None)
    async def readyz() -> dict[str, Any] | JSONResponse:
        if not app.state.ready or (svc.state_store is not None and not svc.state_store.writer_ready):
            return JSONResponse(status_code=503, content={"ready": False, "service": "agentflow"})
        return {"ready": True, "service": "agentflow", "hitl_enforced": not AUTO_EXECUTE_ENABLED}

    @app.get("/ui", response_class=HTMLResponse)
    async def operator_console() -> HTMLResponse:
        return HTMLResponse(OPERATOR_CONSOLE_HTML.replace('data-auth-mode="dev"', f'data-auth-mode="{auth_mode}"'))

    @app.get("/v1/me")
    async def me(principal: PrincipalBinding = Depends(get_principal)) -> dict[str, Any]:
        return {
            "subject": principal.subject,
            "name": principal.name,
            "tenant_id": principal.tenant_id,
            "odoo_uid": principal.odoo_uid,
            "companies": principal.companies,
            "approve_companies": principal.approve_companies,
            "auto_execute_enabled": AUTO_EXECUTE_ENABLED,
        }

    @app.get("/v1/mcp/tools", response_model=list[MCPToolDescriptor])
    async def list_mcp_tools(
        _principal: PrincipalBinding = Depends(get_principal),
    ) -> list[MCPToolDescriptor]:
        return get_mcp_tool_descriptors()

    # ------------------------------------------------------------------
    # Threads
    # ------------------------------------------------------------------
    @app.post("/v1/threads", status_code=201, response_model=AgentThread)
    async def create_thread_endpoint(
        body: CreateThreadRequest,
        idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
        principal: PrincipalBinding = Depends(get_principal),
    ) -> AgentThread:
        return await svc.create_thread(
            principal=principal,
            req=body,
            idempotency_key=idempotency_key,
        )

    @app.get("/v1/threads/{thread_id}", response_model=AgentThread)
    async def get_thread_endpoint(
        thread_id: UUID,
        principal: PrincipalBinding = Depends(get_principal),
    ) -> AgentThread:
        return svc.get_thread(principal, thread_id)

    # ------------------------------------------------------------------
    # Documents Ingest & Incremental Odoo Reconcile
    # ------------------------------------------------------------------
    @app.post("/v1/documents/ingest", status_code=202, response_model=IngestJobRecord)
    async def ingest_document_endpoint(
        request: Request,
        metadata_json: str = Form(...),
        file: UploadFile | None = File(default=None),
        idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
        principal: PrincipalBinding = Depends(get_principal),
    ) -> IngestJobRecord:
        try:
            parsed_req = IngestDocumentRequest(**json.loads(metadata_json))
        except Exception as exc:
            raise AgentFlowServiceError(
                422, "INVALID_INGEST_METADATA", "Invalid ingest metadata", str(exc)
            ) from exc

        raw_bytes: bytes | None = None
        fname: str | None = None
        mime = "application/pdf"
        if file is not None:
            raw_bytes = await file.read()
            fname = file.filename
            mime = file.content_type or "application/pdf"

        return await svc.ingest_document(
            principal=principal,
            req=parsed_req,
            filename=fname,
            content=raw_bytes,
            mime_type=mime,
            idempotency_key=idempotency_key,
            traceparent=request.state.traceparent,
        )

    @app.get("/v1/documents/jobs/{job_id}", response_model=IngestJobRecord)
    async def get_ingest_job_endpoint(
        job_id: UUID,
        principal: PrincipalBinding = Depends(get_principal),
    ) -> IngestJobRecord:
        return svc.get_ingest_job(principal, job_id)

    @app.post("/v1/documents/reconcile", response_model=ReconcileDocumentsResponse)
    async def reconcile_documents_endpoint(
        body: ReconcileRequest,
        request: Request,
        idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
        principal: PrincipalBinding = Depends(get_principal),
    ) -> ReconcileDocumentsResponse:
        return await svc.reconcile_documents(
            principal=principal,
            company_id=body.company_id,
            idempotency_key=idempotency_key,
            traceparent=request.state.traceparent,
        )

    # ------------------------------------------------------------------
    # Checkpointed Runs, HITL Clarification & SSE Stream
    # ------------------------------------------------------------------
    @app.post("/v1/runs", status_code=202, response_model=AgentRun)
    async def create_run_endpoint(
        body: CreateRunRequest,
        request: Request,
        response: Response,
        idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
        principal: PrincipalBinding = Depends(get_principal),
    ) -> AgentRun:
        run = await svc.create_run(
            principal=principal,
            req=body,
            idempotency_key=idempotency_key,
            traceparent=request.state.traceparent,
        )
        response.headers["Location"] = f"/v1/runs/{run.run_id}"
        return run

    @app.post("/v1/runs/{run_id}/clarify", response_model=AgentRun)
    async def clarify_run_endpoint(
        run_id: UUID,
        body: ClarifyRunRequest,
        request: Request,
        idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
        principal: PrincipalBinding = Depends(get_principal),
    ) -> AgentRun:
        return await svc.clarify_run(
            principal=principal,
            run_id=run_id,
            clarification=body,
            idempotency_key=idempotency_key,
            traceparent=request.state.traceparent,
        )

    @app.get("/v1/runs/{run_id}", response_model=AgentRun)
    async def get_run_endpoint(
        run_id: UUID,
        principal: PrincipalBinding = Depends(get_principal),
    ) -> AgentRun:
        return await svc.get_run(principal, run_id)

    @app.get("/v1/runs/{run_id}/checkpoints", response_model=list[AgentCheckpoint])
    async def get_run_checkpoints_endpoint(
        run_id: UUID,
        principal: PrincipalBinding = Depends(get_principal),
    ) -> list[AgentCheckpoint]:
        return await svc.get_run_checkpoints(principal, run_id)

    @app.get("/v1/runs/{run_id}/events")
    async def stream_run_events_endpoint(
        run_id: UUID,
        principal: PrincipalBinding = Depends(get_principal),
    ) -> StreamingResponse:
        events = await svc.get_run_events(principal, run_id)

        async def _sse_gen() -> AsyncIterator[str]:
            for ev in events:
                data = json.dumps(ev.model_dump(mode="json"), ensure_ascii=False)
                yield f"id: {ev.sequence}\nevent: {ev.event_type}\ndata: {data}\n\n"

        return StreamingResponse(_sse_gen(), media_type="text/event-stream")

    @app.get("/v1/citations/{citation_id}/preview")
    async def citation_preview_endpoint(
        citation_id: UUID,
        request: Request,
        principal: PrincipalBinding = Depends(get_principal),
    ) -> Response:
        png = await svc.get_citation_preview(
            principal=principal,
            citation_id=citation_id,
            traceparent=request.state.traceparent,
        )
        return Response(content=png, media_type="image/png")

    # ------------------------------------------------------------------
    # HITL Proposals, Four-Eyes Approvals & Durable Executions
    # ------------------------------------------------------------------
    @app.post("/v1/proposals", status_code=201, response_model=ActionProposal)
    async def create_proposal_endpoint(
        body: CreateProposalRequest,
        request: Request,
        idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
        principal: PrincipalBinding = Depends(get_principal),
    ) -> ActionProposal:
        return await svc.create_proposal(
            principal=principal,
            req=body,
            idempotency_key=idempotency_key,
            traceparent=request.state.traceparent,
        )

    @app.get("/v1/proposals/{proposal_id}", response_model=ActionProposal)
    async def get_proposal_endpoint(
        proposal_id: UUID,
        principal: PrincipalBinding = Depends(get_principal),
    ) -> ActionProposal:
        return await svc.get_proposal(principal, proposal_id)

    @app.post("/v1/proposals/{proposal_id}/revisions", status_code=201, response_model=ActionProposal)
    async def revise_proposal_endpoint(
        proposal_id: UUID,
        body: ReviseProposalRequest,
        request: Request,
        idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
        principal: PrincipalBinding = Depends(get_principal),
    ) -> ActionProposal:
        return await svc.revise_proposal(
            principal=principal,
            proposal_id=proposal_id,
            req=body,
            idempotency_key=idempotency_key,
            traceparent=request.state.traceparent,
        )

    @app.get("/v1/approvals", response_model=list[ActionProposal])
    async def list_approvals_endpoint(
        principal: PrincipalBinding = Depends(get_principal),
    ) -> list[ActionProposal]:
        return await svc.list_pending_approvals(principal)

    @app.post("/v1/proposals/{proposal_id}/approve", response_model=ApprovalActionResponse)
    async def approve_proposal_endpoint(
        proposal_id: UUID,
        body: ApproveProposalRequest,
        request: Request,
        execute_now: bool = Query(default=True),
        idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
        principal: PrincipalBinding = Depends(get_principal),
    ) -> ApprovalActionResponse:
        prop, job = await svc.approve_proposal(
            principal=principal,
            proposal_id=proposal_id,
            req=body,
            idempotency_key=idempotency_key,
            auto_run_worker=execute_now,
            traceparent=request.state.traceparent,
        )
        return ApprovalActionResponse(proposal=prop, execution=job)

    @app.post("/v1/proposals/{proposal_id}/reject", response_model=ActionProposal)
    async def reject_proposal_endpoint(
        proposal_id: UUID,
        body: RejectProposalRequest,
        request: Request,
        idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
        principal: PrincipalBinding = Depends(get_principal),
    ) -> ActionProposal:
        return await svc.reject_proposal(
            principal=principal,
            proposal_id=proposal_id,
            req=body,
            idempotency_key=idempotency_key,
            traceparent=request.state.traceparent,
        )

    @app.get("/v1/executions/{job_id}", response_model=ExecutionJob)
    async def get_execution_endpoint(
        job_id: UUID,
        principal: PrincipalBinding = Depends(get_principal),
    ) -> ExecutionJob:
        return await svc.get_execution(principal, job_id)

    @app.post("/v1/executions/{job_id}/resolve", response_model=ExecutionJob)
    async def resolve_execution_endpoint(
        job_id: UUID,
        body: ResolveExecutionRequest,
        idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
        principal: PrincipalBinding = Depends(get_principal),
    ) -> ExecutionJob:
        return await svc.resolve_execution(
            principal=principal,
            job_id=job_id,
            req=body,
            idempotency_key=idempotency_key,
        )

    return app


app = create_app()
