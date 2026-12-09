"""Durable Playbook State-Graph runner with checkpointing, SSE events, entity disambiguation, and HITL stops."""

from __future__ import annotations

from datetime import date, timedelta
from decimal import Decimal
import re
import time
from typing import Any, Callable
from uuid import UUID

from agentflow.bridge.ingest_bridge import DocumentIngestBridge
from agentflow.core.crypto import canonical_digest, scrub_pii_text
from agentflow.domain.contracts import (
    AgentCheckpoint,
    AgentRun,
    AgentThread,
    CandidateDraft,
    ClarifyRunRequest,
    CreateRunRequest,
    DecimalFinancialSummary,
    DisambiguationOption,
    ErpRecordSnapshot,
    EvidenceCitation,
    HumanPrompt,
    PlaybookKind,
    PrincipalBinding,
    RunEvent,
    utc_now,
)
from agentflow.erp.odoo_client import OdooBackend
from agentflow.integrations.http_clients import RagFlowHttpClient
from agentflow.math.finance import (
    DeterministicFinanceCalculator,
    extract_contract_unit_prices,
    extract_percentages,
    extract_policy_thresholds,
    to_decimal,
)
from agentflow.mcp.payables import RETRIEVE_EVIDENCE, VENDOR_BILLS, McpReadError, PayablesMcp
from agentflow.orchestration.gpuflow_adapters import (
    AgentFlowGpuOrchestrator,
    ConstrainedLocalLlmClient,
)
from agentflow.orchestration.loop_guard import LoopGuard
from agentflow.policy.engine import PolicyEngine

_PARTNER_HINT_TOKENS = ("anadolu metal", "kuzey rulman", "marmara lojistik", "ege kimya")


def classify_playbook(question: str, explicit: PlaybookKind | None = None) -> PlaybookKind:
    if explicit is not None:
        return explicit
    q = question.lower()
    if any(k in q for k in ("tedarikçi", "satınalma", "bill", "po/", "fiyat fark", "birim fiyat", "rulman", "vendor")):
        return "payables_contract_check"
    if any(k in q for k in ("satış sipariş", "sale", "so/", "iskonto", "kredi limit", "discount")):
        return "sales_policy_gate"
    if any(k in q for k in ("tahsilat", "gecikmiş", "vade", "alacak", "fatura", "bakiye", "overdue", "cari")):
        return "collections_receivables"
    return "general_ops"


def detect_partner_mention(question: str) -> str | None:
    q = question.lower()
    for token in _PARTNER_HINT_TOKENS:
        if token in q:
            return token
    m = re.search(r"([A-ZÇĞİÖŞÜ][a-zçğıöşü]+(?:\s+[A-ZÇĞİÖŞÜ][a-zçğıöşü]+)+)\s*(?:A\.Ş\.|Ltd\.|şirket|cari)?", question)
    if m:
        candidate = m.group(1).strip()
        if len(candidate) >= 5 and candidate.lower() not in {"tahsilat politikası", "satış siparişi"}:
            return candidate
    return None


class PlaybookStateGraph:
    """Executes deterministic ERP + RagFlow + GPUFlow state transitions with resumable checkpoints."""

    def __init__(
        self,
        *,
        odoo: OdooBackend,
        ragflow: RagFlowHttpClient,
        bridge: DocumentIngestBridge,
        gpu_orchestrator: AgentFlowGpuOrchestrator,
        llm_client: ConstrainedLocalLlmClient | None = None,
        reference_date: date | None = None,
    ) -> None:
        self.odoo = odoo
        self.ragflow = ragflow
        self.bridge = bridge
        self.gpu_orchestrator = gpu_orchestrator
        self.llm = llm_client or ConstrainedLocalLlmClient()
        self.calc = DeterministicFinanceCalculator()
        self.policy = PolicyEngine()
        self._reference_date = reference_date

    def _fail_mcp_read(
        self,
        run: AgentRun,
        checkpoints: list[AgentCheckpoint],
        guard: LoopGuard,
        emit_event: Callable[[str, dict[str, Any]], RunEvent],
        *,
        tool_name: str,
        args_digest: str,
        started: float,
    ) -> AgentRun:
        guard.record_step(
            node_name="gather_erp_and_rag",
            tool_name=tool_name,
            args_digest=args_digest,
            args_summary={},
            latency_ms=(time.monotonic() - started) * 1000.0,
            status="error",
            note="mcp:tools/call",
        )
        run.status = "failed"
        run.candidate_draft = None
        run.tool_traces = list(guard.traces)
        run.warnings = ["MCP_TOOL_READ_FAILED"]
        run.answer_markdown = "Gerekli Odoo veya sözleşme verisi alınamadığı için çalışma durduruldu."
        run.updated_at = utc_now()
        self._save_checkpoint(run, checkpoints, "mcp_read_failed", {"tool_name": tool_name})
        emit_event("run_failed", {"code": "MCP_TOOL_READ_FAILED", "tool_name": tool_name})
        return run

    @property
    def reference_date(self) -> date:
        return self._reference_date or date.today()

    def _save_checkpoint(
        self,
        run: AgentRun,
        checkpoints: list[AgentCheckpoint],
        node_name: str,
        state_payload: dict[str, Any],
    ) -> AgentCheckpoint:
        digest = canonical_digest(state_payload)
        ckpt = AgentCheckpoint(
            run_id=run.run_id,
            step_index=len(checkpoints),
            node_name=node_name,
            trace_id=run.trace_id,
            state_payload=state_payload,
            state_digest=digest,
        )
        checkpoints.append(ckpt)
        run.checkpoint_count = len(checkpoints)
        return ckpt

    async def execute_or_resume(
        self,
        *,
        principal: PrincipalBinding,
        req: CreateRunRequest,
        run: AgentRun,
        thread: AgentThread | None,
        checkpoints: list[AgentCheckpoint],
        emit_event: Callable[[str, dict[str, Any]], RunEvent],
        clarification: ClarifyRunRequest | None = None,
        traceparent: str | None = None,
    ) -> AgentRun:
        self.policy.assert_company_access(principal, req.company_id)
        await self.odoo.verify_identity(principal, req.company_id)
        analysis_date = self._reference_date or run.created_at.astimezone().date()

        guard = LoopGuard(max_steps=6)
        guard.traces.extend(run.tool_traces)

        emit_event("run_started", {"playbook": run.playbook, "company_id": run.company_id})

        # ------------------------------------------------------------------
        # NODE 1: route_and_scope
        # ------------------------------------------------------------------
        resolved_partner_id: int | None = req.partner_id
        if clarification and clarification.selected_entity_id is not None:
            resolved_partner_id = clarification.selected_entity_id
        elif resolved_partner_id is None and thread and thread.pinned_partner_id is not None:
            # Reuse verified thread entity only if user didn't mention a brand-new partner name
            mention = detect_partner_mention(req.question)
            if mention is None or (
                thread.pinned_partner_name and mention.lower() in thread.pinned_partner_name.lower()
            ):
                resolved_partner_id = thread.pinned_partner_id

        effective_as_of = (
            clarification.as_of_date
            if (clarification and clarification.as_of_date)
            else req.as_of_date
        )

        pinned_corpus_id = (
            req.rag_corpus_id
            or run.rag_corpus_id
            or (thread.pinned_rag_corpus_id if thread else None)
            or self.bridge.get_company_corpus_id(principal, req.company_id)
        )
        pinned_snapshot_id = run.rag_snapshot_id or (thread.pinned_rag_snapshot_id if thread else None)

        self._save_checkpoint(
            run,
            checkpoints,
            "route_and_scope",
            {
                "playbook": run.playbook,
                "resolved_partner_id": resolved_partner_id,
                "pinned_corpus_id": str(pinned_corpus_id) if pinned_corpus_id else None,
                "pinned_snapshot_id": str(pinned_snapshot_id) if pinned_snapshot_id else None,
            },
        )
        emit_event("node_completed", {"node": "route_and_scope"})

        # ------------------------------------------------------------------
        # NODE 2: resolve_entities (Fuzzy Disambiguation -> HITL pause)
        # ------------------------------------------------------------------
        if resolved_partner_id is None:
            mention = detect_partner_mention(req.question)
            if mention:
                t0 = time.monotonic()
                ok_exec, args_dig = guard.should_execute("odoo_search_partners", {"query": mention})
                matches = (
                    await self.odoo.search_partners(principal, req.company_id, query=mention)
                    if ok_exec
                    else []
                )
                guard.record_step(
                    node_name="resolve_entities",
                    tool_name="odoo_search_partners",
                    args_digest=args_dig,
                    args_summary={"query": mention},
                    latency_ms=(time.monotonic() - t0) * 1000.0,
                    erp_record_refs=[f"res.partner:{m['id']}" for m in matches],
                )
                if len(matches) > 1:
                    options = [
                        DisambiguationOption(
                            option_id=f"partner-{m['id']}",
                            label=f"{m['name']} (#{m['id']})",
                            entity_model="res.partner",
                            entity_id=int(m["id"]),
                            metadata={"credit_limit": str(m.get("credit_limit", "0"))},
                        )
                        for m in matches
                    ]
                    run.status = "waiting_for_human"
                    run.human_prompt = HumanPrompt(
                        kind="entity_disambiguation",
                        field="partner_id",
                        message=(
                            f"'{mention}' araması birden fazla aktif cari kartla eşleşti. "
                            "Tahmin yürütmemek için lütfen işlem yapılacak cariyi seçin:"
                        ),
                        options=options,
                    )
                    run.rag_corpus_id = pinned_corpus_id
                    run.rag_snapshot_id = pinned_snapshot_id
                    run.tool_traces = list(guard.traces)
                    run.updated_at = utc_now()
                    self._save_checkpoint(
                        run,
                        checkpoints,
                        "waiting_entity_disambiguation",
                        {"mention": mention, "candidate_ids": [m["id"] for m in matches]},
                    )
                    emit_event(
                        "waiting_for_human",
                        {"kind": "entity_disambiguation", "options": [o.model_dump() for o in options]},
                    )
                    return run
                if len(matches) == 1:
                    resolved_partner_id = int(matches[0]["id"])

        # ------------------------------------------------------------------
        # NODE 3: gather_erp_and_rag (Live ERP + Pinned RagFlow Snapshot + Open Activity Check)
        # ------------------------------------------------------------------
        erp_snapshots: list[ErpRecordSnapshot] = []
        overdue_invoices: list[dict[str, Any]] = []
        vendor_bills: list[dict[str, Any]] = []
        po_prices: dict[str, Decimal] = {}
        sales_order: dict[str, Any] | None = None
        sales_partner: dict[str, Any] | None = None
        open_activities: list[dict[str, Any]] = []
        primary_target: tuple[str, int] | None = None
        payables_mcp: PayablesMcp | None = None

        t_erp = time.monotonic()
        if run.playbook in ("collections_receivables", "general_ops"):
            args = {"partner_id": resolved_partner_id, "invoice_id": req.target_record_id}
            ok_exec, args_dig = guard.should_execute("odoo_list_overdue_invoices", args)
            if ok_exec:
                overdue_invoices = await self.odoo.list_overdue_invoices(
                    principal,
                    req.company_id,
                    reference_date=analysis_date,
                    partner_id=resolved_partner_id,
                    invoice_id=req.target_record_id,
                )
            for inv in overdue_invoices[:10]:
                erp_snapshots.append(
                    await self.odoo.get_record_snapshot(
                        principal, req.company_id, model="account.move", res_id=int(inv["id"])
                    )
                )
            if overdue_invoices:
                primary_target = ("account.move", int(overdue_invoices[0]["id"]))
                if effective_as_of is None and "tarih" in req.question.lower():
                    effective_as_of = date.fromisoformat(str(overdue_invoices[0]["invoice_date"]))
            guard.record_step(
                node_name="gather_erp_and_rag",
                tool_name="odoo_list_overdue_invoices",
                args_digest=args_dig,
                args_summary=args,
                latency_ms=(time.monotonic() - t_erp) * 1000.0,
                erp_record_refs=[f"account.move:{r['id']}" for r in overdue_invoices],
            )

        elif run.playbook == "payables_contract_check":
            payables_mcp = PayablesMcp(
                odoo=self.odoo,
                ragflow=self.ragflow,
                principal=principal,
                company_id=req.company_id,
                corpus_id=pinned_corpus_id,
                traceparent=traceparent,
            )
            args = {"partner_id": resolved_partner_id, "bill_id": req.target_record_id}
            ok_exec, args_dig = guard.should_execute(VENDOR_BILLS, args)
            if ok_exec:
                try:
                    payables = await payables_mcp.vendor_bills(resolved_partner_id, req.target_record_id)
                except McpReadError:
                    return self._fail_mcp_read(
                        run, checkpoints, guard, emit_event,
                        tool_name=VENDOR_BILLS, args_digest=args_dig, started=t_erp,
                    )
                vendor_bills = [bill.model_dump(mode="json") for bill in payables.bills]
                po_prices = payables.po_prices
                if effective_as_of is None and req.target_record_id is not None and payables.bills:
                    effective_as_of = payables.bills[0].invoice_date
            for bill in vendor_bills[:5]:
                erp_snapshots.append(
                    await self.odoo.get_record_snapshot(
                        principal, req.company_id, model="account.move", res_id=int(bill["id"])
                    )
                )
            if vendor_bills:
                primary_target = ("account.move", int(vendor_bills[0]["id"]))
                resolved_partner_id = resolved_partner_id or int(vendor_bills[0]["partner_id"])
            guard.record_step(
                node_name="gather_erp_and_rag",
                tool_name=VENDOR_BILLS,
                args_digest=args_dig,
                args_summary=args,
                latency_ms=(time.monotonic() - t_erp) * 1000.0,
                erp_record_refs=[f"account.move:{b['id']}" for b in vendor_bills],
                status="ok" if ok_exec else "deduplicated",
                note="mcp:tools/call" if ok_exec else "",
            )

        elif run.playbook == "sales_policy_gate":
            args = {"order_id": req.target_record_id, "partner_id": resolved_partner_id}
            ok_exec, args_dig = guard.should_execute("odoo_get_sales_order_exposure", args)
            if ok_exec:
                sales_order, sales_partner, overdue_invoices = await self.odoo.get_sales_order_context(
                    principal,
                    req.company_id,
                    order_id=req.target_record_id,
                    partner_id=resolved_partner_id,
                )
            if sales_order:
                erp_snapshots.append(
                    await self.odoo.get_record_snapshot(
                        principal, req.company_id, model="sale.order", res_id=int(sales_order["id"])
                    )
                )
                primary_target = ("sale.order", int(sales_order["id"]))
                resolved_partner_id = resolved_partner_id or int(sales_order["partner_id"])
            guard.record_step(
                node_name="gather_erp_and_rag",
                tool_name="odoo_get_sales_order_exposure",
                args_digest=args_dig,
                args_summary=args,
                latency_ms=(time.monotonic() - t_erp) * 1000.0,
                erp_record_refs=[f"sale.order:{sales_order['id']}"] if sales_order else [],
            )

        emit_event("erp_queried", {"record_count": len(erp_snapshots)})

        # Always check open mail.activity on primary target (trajectory duplicate-task prevention!)
        if primary_target is not None:
            t_act = time.monotonic()
            act_args = {"res_model": primary_target[0], "res_id": primary_target[1]}
            ok_act, act_dig = guard.should_execute("odoo_list_open_activities", act_args)
            if ok_act:
                open_activities = await self.odoo.list_open_activities(
                    principal,
                    req.company_id,
                    res_model=primary_target[0],
                    res_id=primary_target[1],
                )
            guard.record_step(
                node_name="gather_erp_and_rag",
                tool_name="odoo_list_open_activities",
                args_digest=act_dig,
                args_summary=act_args,
                latency_ms=(time.monotonic() - t_act) * 1000.0,
                erp_record_refs=[f"mail.activity:{a['id']}" for a in open_activities],
            )

        # Query RagFlow `/v1/retrieve` (LLM-free!) with pinned snapshot_id & late-binding ACL check
        verified_citations: list[EvidenceCitation] = []
        version_diffs: list[dict[str, Any]] = []
        rag_status: str | None = None
        warnings: list[str] = []

        if pinned_corpus_id is not None:
            t_rag = time.monotonic()
            mode = "as_of" if effective_as_of is not None else "current"
            rag_args = {
                "corpus_id": str(pinned_corpus_id),
                "query": req.question,
                "snapshot_id": str(pinned_snapshot_id) if pinned_snapshot_id else None,
                "mode": mode,
                "effective_date": effective_as_of.isoformat() if effective_as_of else None,
            }
            ok_rag, rag_dig = guard.should_execute(RETRIEVE_EVIDENCE, rag_args)
            if ok_rag:
                if payables_mcp is None:
                    pack = await self.ragflow.retrieve(
                        bearer_token=principal.ragflow_token,
                        corpus_id=pinned_corpus_id,
                        query=req.question,
                        snapshot_id=pinned_snapshot_id,
                        mode=mode,
                        effective_date=effective_as_of,
                        traceparent=traceparent,
                    )
                else:
                    try:
                        retrieval = await payables_mcp.retrieve(
                            req.question, pinned_snapshot_id, effective_as_of,
                        )
                    except McpReadError:
                        return self._fail_mcp_read(
                            run, checkpoints, guard, emit_event,
                            tool_name=RETRIEVE_EVIDENCE, args_digest=rag_dig, started=t_rag,
                        )
                    pack = retrieval.model_dump(mode="json")
                rag_status = str(pack.get("status", "ok"))
                if pack.get("snapshot_id") and pinned_snapshot_id is None:
                    pinned_snapshot_id = UUID(str(pack["snapshot_id"]))
                for w in pack.get("warnings") or []:
                    warnings.append(str(w))

                raw_cits = list(pack.get("citations") or [])
                verified_citations = await self.bridge.filter_citations_late_binding_acl(
                    principal=principal,
                    company_id=req.company_id,
                    raw_citations=raw_cits,
                )
                if rag_status == "ok" and self._has_policy_percentage_conflict(verified_citations):
                    rag_status = "conflict"
                guard.record_step(
                    node_name="gather_erp_and_rag",
                    tool_name=RETRIEVE_EVIDENCE,
                    args_digest=rag_dig,
                    args_summary={
                        "mode": mode,
                        "effective_date": effective_as_of.isoformat() if effective_as_of else None,
                        "pinned_snapshot": str(pinned_snapshot_id),
                    },
                    latency_ms=(time.monotonic() - t_rag) * 1000.0,
                    device="cuda",
                    vram_budget_mb=800,
                    citation_ids=[c.citation_id for c in verified_citations],
                    note="mcp:tools/call" if payables_mcp is not None else "",
                )
                emit_event(
                    "citations_pinned",
                    {
                        "rag_status": rag_status,
                        "snapshot_id": str(pinned_snapshot_id) if pinned_snapshot_id else None,
                        "citation_count": len(verified_citations),
                    },
                )

                if req.compare_package_ids is not None:
                    t_cmp = time.monotonic()
                    base_pkg, target_pkg = req.compare_package_ids
                    cmp_args = {"base": str(base_pkg), "target": str(target_pkg)}
                    ok_cmp, cmp_dig = guard.should_execute("ragflow_compare_versions", cmp_args)
                    if ok_cmp:
                        cmp_resp = await self.ragflow.compare_packages(
                            bearer_token=principal.ragflow_token,
                            corpus_id=pinned_corpus_id,
                            base_package_id=base_pkg,
                            target_package_id=target_pkg,
                            traceparent=traceparent,
                        )
                        version_diffs = list(cmp_resp.get("changes") or [])
                        guard.record_step(
                            node_name="gather_erp_and_rag",
                            tool_name="ragflow_compare_versions",
                            args_digest=cmp_dig,
                            args_summary=cmp_args,
                            latency_ms=(time.monotonic() - t_cmp) * 1000.0,
                        )

                # Strict RagFlow status discipline (HITL stops)
                if rag_status == "needs_context":
                    missing = list(pack.get("missing_context_fields") or ["scope"])
                    run.status = "waiting_for_human"
                    run.rag_corpus_id = pinned_corpus_id
                    run.rag_snapshot_id = pinned_snapshot_id
                    run.rag_status = rag_status
                    run.erp_records = erp_snapshots
                    run.open_activities = open_activities
                    run.human_prompt = HumanPrompt(
                        kind="missing_context",
                        field=missing[0],
                        message=f"Belge kapsamı netleştirilmeden arama tamamlanamıyor. Eksik alanlar: {', '.join(missing)}",
                    )
                    run.tool_traces = list(guard.traces)
                    run.updated_at = utc_now()
                    self._save_checkpoint(run, checkpoints, "waiting_missing_context", {"missing": missing})
                    emit_event("waiting_for_human", {"kind": "missing_context", "missing": missing})
                    return run

                if rag_status == "conflict":
                    run.status = "conflict"
                    run.rag_corpus_id = pinned_corpus_id
                    run.rag_snapshot_id = pinned_snapshot_id
                    run.rag_status = "conflict"
                    run.erp_records = erp_snapshots
                    run.open_activities = open_activities
                    run.citations = verified_citations
                    run.warnings = warnings + ["CONFLICTING_EQUAL_AUTHORITY_DOCUMENTS"]
                    run.answer_markdown = (
                        "Eşit yetkili iki farklı politika/sözleşme belgesi arasında çelişki tespit edildi. "
                        "Human-in-the-Loop kuralı gereği taraf seçilmedi ve otomatik aksiyon taslağı üretilmedi; "
                        "lütfen ekteki çelişen sayfa kanıtlarını inceleyin."
                    )
                    run.candidate_draft = None
                    run.tool_traces = list(guard.traces)
                    run.updated_at = utc_now()
                    self._save_checkpoint(run, checkpoints, "halted_on_conflict", {"citations": len(verified_citations)})
                    emit_event("run_conflict", {"citation_count": len(verified_citations)})
                    return run

        # ------------------------------------------------------------------
        # NODE 4: compute_decimal_metrics (Zero LLM Float Math)
        # ------------------------------------------------------------------
        t_calc = time.monotonic()
        quotes = [c.quote for c in verified_citations]
        fin_summary = DecimalFinancialSummary()

        if run.playbook in ("collections_receivables", "general_ops"):
            fin_summary = self.calc.summarize_overdue_invoices(
                overdue_invoices, reference_date=analysis_date
            )
        elif run.playbook == "payables_contract_check":
            contract_prices = extract_contract_unit_prices(quotes)
            fin_summary = self.calc.check_vendor_bill_discrepancies(
                vendor_bills,
                po_prices_by_code=po_prices,
                contract_prices_by_code=contract_prices,
            )
        elif run.playbook == "sales_policy_gate" and sales_order is not None:
            thresholds = extract_policy_thresholds(quotes)
            erp_limit = sales_partner.get("credit_limit") if sales_partner else None
            p_limit: Decimal | None
            if erp_limit is not None and to_decimal(erp_limit) > 0 and sales_partner:
                p_limit = to_decimal(erp_limit)
                credit_currency = sales_partner.get("credit_currency") or sales_order.get("currency")
            else:
                p_limit = thresholds.get("credit_limit")
                credit_currency = thresholds.get("credit_currency")
            fin_summary = self.calc.evaluate_sales_credit_gate(
                order=sales_order,
                open_invoices=overdue_invoices,
                partner_credit_limit=p_limit,
                credit_limit_currency=credit_currency,
                max_policy_discount_pct=thresholds.get("max_discount_pct"),
            )

        _, calc_dig = guard.should_execute("finance_compute_decimal_summary", {"playbook": run.playbook})
        guard.record_step(
            node_name="compute_decimal_metrics",
            tool_name="finance_compute_decimal_summary",
            args_digest=calc_dig,
            args_summary={"playbook": run.playbook},
            latency_ms=(time.monotonic() - t_calc) * 1000.0,
        )

        # If neither ERP records nor verified citations exist -> abstain honestly!
        if not erp_snapshots and not verified_citations:
            run.status = "abstained"
            run.rag_corpus_id = pinned_corpus_id
            run.rag_snapshot_id = pinned_snapshot_id
            run.rag_status = rag_status or "insufficient_evidence"
            run.answer_markdown = (
                "Yetkili şirket kapsamında eşleşen canlı Odoo kaydı veya doğrulanmış sözleşme/politika kanıtı bulunamadı."
            )
            run.tool_traces = list(guard.traces)
            run.updated_at = utc_now()
            self._save_checkpoint(run, checkpoints, "abstained_no_evidence", {})
            emit_event("run_abstained", {})
            return run

        # ------------------------------------------------------------------
        # NODE 5: synthesize_and_draft (GPUFlow 8 GB DAG + Constrained LLM / Fallback)
        # ------------------------------------------------------------------
        gpu_report, trace_path = self.gpu_orchestrator.execute_run_dag(
            run_id=run.run_id,
            playbook=run.playbook,
            llm_model=self.llm.model_name,
            has_rag_stage=pinned_corpus_id is not None,
            summary_payload=fin_summary.model_dump(mode="json"),
        )

        llm_parsed, model_mode = await self.llm.synthesize_structured(
            playbook=run.playbook,
            question=req.question,
            decimal_summary=fin_summary.model_dump(mode="json"),
            untrusted_quotes=quotes,
        )

        answer_lines = self._render_verified_prose(
            playbook=run.playbook,
            fin=fin_summary,
            citations=verified_citations,
            version_diffs=version_diffs,
            open_activities=open_activities,
            llm_headline=llm_parsed.get("headline") if llm_parsed else None,
        )

        candidate_draft: CandidateDraft | None = None
        if primary_target is not None and not open_activities:
            candidate_draft = self._build_candidate_draft(
                principal=principal,
                company_id=req.company_id,
                playbook=run.playbook,
                primary_target=primary_target,
                fin=fin_summary,
                citations=verified_citations,
                suggested_assignee_id=req.suggested_assignee_id,
                rationale=(
                    scrub_pii_text(str(llm_parsed["rationale"]))
                    if llm_parsed
                    else "Doğrulanmış ERP anlık görüntüsü ve belge kanıtlarına dayalı taslak öneri."
                ),
            )
            if candidate_draft is not None:
                emit_event("draft_ready", {"target": f"{primary_target[0]}:{primary_target[1]}"})
        elif open_activities:
            warnings.append("EXISTING_OPEN_ACTIVITY_FOUND")

        # Update multi-turn thread compact state without bloating KV-cache
        if thread is not None:
            if resolved_partner_id is not None:
                partners = await self.odoo.search_partners(
                    principal, req.company_id, partner_id=resolved_partner_id
                )
                thread.pinned_partner_id = resolved_partner_id
                if partners:
                    thread.pinned_partner_name = str(partners[0]["name"])
            if pinned_corpus_id is not None:
                thread.pinned_rag_corpus_id = pinned_corpus_id
            if pinned_snapshot_id is not None:
                thread.pinned_rag_snapshot_id = pinned_snapshot_id
            thread.pinned_record_refs = [f"{s.model}:{s.res_id}" for s in erp_snapshots[:5]]
            if run.run_id not in thread.run_ids:
                thread.run_ids.append(run.run_id)
            thread.updated_at = utc_now()

        run.status = "completed"
        run.model_mode = model_mode  # type: ignore[assignment]
        run.rag_corpus_id = pinned_corpus_id
        run.rag_snapshot_id = pinned_snapshot_id
        run.rag_status = rag_status
        run.erp_records = erp_snapshots
        run.open_activities = open_activities
        run.citations = verified_citations
        run.version_diff_summary = version_diffs
        run.financial_summary = fin_summary
        run.answer_markdown = "\n".join(answer_lines)
        run.warnings = warnings
        run.human_prompt = None
        run.candidate_draft = candidate_draft
        run.tool_traces = list(guard.traces)
        run.gpuflow_trace_path = str(trace_path)
        run.gpuflow_summary = {
            "status": gpu_report.status,
            "completed_stages": list(gpu_report.execution_order),
            "model_loads": gpu_report.model_loads,
            "model_switches": gpu_report.model_switches,
            "cache_hits": gpu_report.cache_hits,
        }
        run.updated_at = utc_now()
        self._save_checkpoint(
            run,
            checkpoints,
            "synthesize_and_draft",
            {"status": "completed", "has_draft": candidate_draft is not None},
        )
        emit_event("run_completed", {"status": run.status, "model_mode": run.model_mode})
        return run

    def _has_policy_percentage_conflict(self, citations: list[EvidenceCitation]) -> bool:
        # Check competing revisions of the same policy if the retriever did not
        # recognize a natural-language percentage as a structured value.
        families: dict[str, dict[UUID, set[Decimal]]] = {}
        for citation in citations:
            binding = self.bridge.get_binding_by_source(citation.source_id)
            if binding is None or not binding.document_family or not binding.doc_type.endswith("_policy"):
                continue
            percentages = extract_percentages(citation.quote)
            if percentages:
                revisions = families.setdefault(binding.document_family, {})
                revisions.setdefault(citation.source_id, set()).update(percentages)
        return any(len({frozenset(values) for values in revisions.values()}) > 1 for revisions in families.values())

    def _render_verified_prose(
        self,
        *,
        playbook: PlaybookKind,
        fin: DecimalFinancialSummary,
        citations: list[EvidenceCitation],
        version_diffs: list[dict[str, Any]],
        open_activities: list[dict[str, Any]],
        llm_headline: str | None,
    ) -> list[str]:
        lines: list[str] = []
        if llm_headline:
            lines.append(f"**Özet:** {scrub_pii_text(llm_headline)}")

        if playbook in ("collections_receivables", "general_ops"):
            if fin.overdue_invoice_count > 0:
                totals = ", ".join(f"{v} {k}" for k, v in sorted(fin.totals_by_currency.items()))
                lines.append(
                    f"Açık gecikmiş fatura sayısı: **{fin.overdue_invoice_count}** | "
                    f"Toplam açık bakiye (`Decimal`): **{totals}** | "
                    f"En eski vade: **{fin.oldest_invoice_number}** ({fin.oldest_due_date}, {fin.max_days_overdue} gün gecikme)."
                )
            else:
                lines.append("Erişilebilir gecikmiş müşteri faturası bulunamadı.")

        elif playbook == "payables_contract_check":
            if fin.line_discrepancies:
                for d in fin.line_discrepancies:
                    direction = "fazla faturalama" if to_decimal(d.total_overcharge) > 0 else "eksik faturalama"
                    lines.append(
                        f"**Birim Fiyat Sapması (`{d.product_code}`):** Fatura birim fiyatı **{d.billed_unit_price} {d.currency}**, "
                        f"referans ({d.reference_source}) fiyatı **{d.reference_unit_price} {d.currency}** "
                        f"(Fark: `{d.unit_delta} {d.currency}` × `{d.quantity}` adet = **{d.total_overcharge} {d.currency}**, {direction})."
                    )
            elif fin.compared_price_lines:
                totals = ", ".join(f"{v} {k}" for k, v in sorted(fin.totals_by_currency.items()))
                lines.append(f"Fatura toplamı: **{totals}**. Karşılaştırılabilen {fin.compared_price_lines} satırda fiyat sapması saptanmadı.")
            if not fin.compared_price_lines:
                lines.append("Birim fiyat karşılaştırması için yeterli fatura satırı veya fiyat dayanağı bulunamadı.")
            elif fin.unverified_price_items:
                lines.append(f"{fin.unverified_price_items} kalem için fiyat karşılaştırması doğrulanamadı.")

        elif playbook == "sales_policy_gate":
            if fin.credit_comparison_incomplete:
                lines.append("Para birimleri farklı olduğu için kredi limiti karşılaştırması tamamlanamadı.")
            if fin.projected_exposure is not None:
                lines.append(
                    f"Açık alacak: **{fin.open_receivables_total}** + Sipariş: **{fin.order_amount}** "
                    f"= Toplam risk: **{fin.projected_exposure}** (Kredi limiti: **{fin.credit_limit or 'Tanımsız'}**)."
                )
            if fin.requested_discount_pct is None:
                lines.append("Sipariş satırlarından iskonto doğrulanamadı.")
            if fin.credit_exceeded_by:
                lines.append(f"- **Kredi Limiti Aşımı:** **{fin.credit_exceeded_by}** tutarında limit aşımı var.")
            if fin.discount_exceeded_by_pct:
                lines.append(
                    f"- **İskonto Politikası Aşımı:** Talep edilen `%{fin.requested_discount_pct}` iskonto, "
                    f"politika üst sınırını (`%{fin.max_policy_discount_pct}`) `%{fin.discount_exceeded_by_pct}` aşıyor."
                )

        if version_diffs:
            lines.append(f"Sözleşme revizyon karşılaştırmasında **{len(version_diffs)}** yapısal değişiklik doğrulandı.")

        if citations:
            refs = ", ".join(f"`{c.filename}` (s.{c.page_number})" for c in citations[:3])
            lines.append(f"Dayanak belge kanıtları: {refs}.")

        if open_activities:
            lines.append(
                f"Not: Hedef kayıt üzerinde zaten **{len(open_activities)}** adet açık takip aktivitesi bulunduğu için mükerrer görev taslağı açılmadı."
            )
        return lines

    def _build_candidate_draft(
        self,
        *,
        principal: PrincipalBinding,
        company_id: int,
        playbook: PlaybookKind,
        primary_target: tuple[str, int],
        fin: DecimalFinancialSummary,
        citations: list[EvidenceCitation],
        suggested_assignee_id: int | None,
        rationale: str,
    ) -> CandidateDraft | None:
        target_model, target_id = primary_target
        assignee = suggested_assignee_id or principal.odoo_uid
        deadline = self.reference_date + timedelta(days=2)

        if playbook in ("collections_receivables", "general_ops") and fin.overdue_invoice_count > 0:
            summary = f"Tahsilat takibi: {fin.oldest_invoice_number} ({fin.max_days_overdue} gün gecikme) sözleşme vade kontrolü"
        elif playbook == "payables_contract_check" and fin.line_discrepancies:
            d = fin.line_discrepancies[0]
            summary = f"Tedarikçi fiyat mutabakatı: {d.product_code} kaleminde {d.total_overcharge} {d.currency} sözleşme sapması"
        elif playbook == "sales_policy_gate" and (fin.credit_exceeded_by or fin.discount_exceeded_by_pct):
            summary = "Satış siparişi kredi/iskonto politika istisnası inceleme görevi"
        else:
            return None

        risk_tier, req_policy = self.policy.classify_action(
            principal=principal,
            action_type="odoo.mail_activity.create",
            assignee_id=assignee,
            requested_policy=None,
        )
        flagged = any("needs_review" in c.quality_flags for c in citations)

        return CandidateDraft(
            action_type="odoo.mail_activity.create",
            target_model=target_model,
            target_id=target_id,
            company_id=company_id,
            suggested_assignee_id=assignee,
            suggested_deadline=deadline,
            summary=summary[:300],
            citation_ids=[c.citation_id for c in citations[:3]],
            risk_tier=risk_tier,
            required_approval_policy=req_policy,
            has_flagged_evidence=flagged,
            open_existing_activities=0,
            rationale=rationale[:260],
        )
