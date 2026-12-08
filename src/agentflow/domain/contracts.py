"""Typed domain models and wire contracts for AgentFlow REST v1."""

from __future__ import annotations

from datetime import date, datetime, timezone
from decimal import Decimal
from typing import Any, Literal
from uuid import UUID, uuid4

from pydantic import BaseModel, ConfigDict, Field


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


class StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)


PlaybookKind = Literal[
    "collections_receivables",
    "payables_contract_check",
    "sales_policy_gate",
    "general_ops",
]

ApprovalPolicy = Literal["four_eyes", "single_human_confirm"]
RiskTier = Literal["tier_1_low", "tier_2_dual_control", "tier_3_denied"]

ActionType = Literal[
    "odoo.mail_activity.create",
    "odoo.internal_note.post",
    "odoo.account_move.write",
]

RunStatus = Literal[
    "running",
    "waiting_for_human",
    "completed",
    "abstained",
    "conflict",
    "failed",
]

ProposalStatus = Literal[
    "PENDING",
    "APPROVED",
    "REJECTED",
    "EXPIRED",
    "QUEUED",
    "SENDING",
    "VERIFYING",
    "COMPLETED",
    "REVIEW_REQUIRED",
    "OUTCOME_UNKNOWN",
    "DENIED",
    "CANCELLED",
]

JobState = Literal[
    "QUEUED",
    "SENDING",
    "VERIFYING",
    "COMPLETED",
    "REVIEW_REQUIRED",
    "OUTCOME_UNKNOWN",
    "DENIED",
    "CANCELLED",
]

RejectionReason = Literal[
    "wrong_contract_clause",
    "wrong_record",
    "duplicate_task",
    "stale_erp_state",
    "policy_override",
    "other",
]

ResolutionAction = Literal["mark_reconciled", "cancel_without_retry"]
HumanPromptKind = Literal["entity_disambiguation", "missing_context", "conflict_arbitration"]


class PrincipalBinding(StrictModel):
    subject: str = Field(min_length=1)
    name: str = Field(min_length=1)
    tenant_id: str = Field(min_length=1)
    issuer: str = "http://127.0.0.1:18181/realms/agentflow"
    odoo_url: str = "http://127.0.0.1:18069"
    odoo_database: str = "agentflow_erp"
    odoo_uid: int = Field(gt=0)
    companies: list[int] = Field(min_length=1)
    approve_companies: list[int] = Field(default_factory=list)
    allow_single_human_tier1: bool = False
    key_ref: str = Field(min_length=1)
    docflow_token: str = "dev-tenant-a-admin"
    ragflow_token: str = "dev-tenant-a-admin"

    @property
    def resource_scope(self) -> tuple[str, str, str]:
        return self.tenant_id, self.odoo_url.rstrip("/"), self.odoo_database


class ProblemDetail(StrictModel):
    type: str
    title: str
    status: int
    code: str
    detail: str
    instance: str | None = None
    trace_id: str | None = None


class CreateThreadRequest(StrictModel):
    company_id: int = Field(gt=0)
    title: str = Field(default="Odoo Operasyon Oturumu", min_length=1, max_length=200)


class AgentThread(StrictModel):
    thread_id: UUID = Field(default_factory=uuid4)
    owner: str
    company_id: int = Field(gt=0)
    title: str
    pinned_partner_id: int | None = None
    pinned_partner_name: str | None = None
    pinned_record_refs: list[str] = Field(default_factory=list)
    pinned_rag_corpus_id: UUID | None = None
    pinned_rag_snapshot_id: UUID | None = None
    run_ids: list[UUID] = Field(default_factory=list)
    created_at: datetime = Field(default_factory=utc_now)
    updated_at: datetime = Field(default_factory=utc_now)


class DisambiguationOption(StrictModel):
    option_id: str
    label: str
    entity_model: str
    entity_id: int | None = None
    metadata: dict[str, Any] = Field(default_factory=dict)


class HumanPrompt(StrictModel):
    kind: HumanPromptKind
    field: str
    message: str
    options: list[DisambiguationOption] = Field(default_factory=list)


class ErpRecordSnapshot(StrictModel):
    model: str
    res_id: int = Field(gt=0)
    company_id: int = Field(gt=0)
    display_name: str
    write_date: str
    fields: dict[str, Any] = Field(default_factory=dict)
    odoo_url: str


class BBoxCoord(StrictModel):
    page_number: int = Field(ge=1)
    x0: float
    y0: float
    x1: float
    y1: float


class EvidenceCitation(StrictModel):
    citation_id: UUID
    source_id: UUID
    package_id: UUID
    chunk_id: str | None = None
    filename: str
    page_number: int = Field(ge=1)
    printed_page_label: str | None = None
    section_path: list[str] = Field(default_factory=list)
    bboxes: list[dict[str, Any]] = Field(default_factory=list)
    quote: str
    score: float = 0.0
    quality_flags: list[str] = Field(default_factory=list)
    preview_url: str
    linked_odoo_model: str | None = None
    linked_odoo_res_id: int | None = None


class LinePriceDiscrepancy(StrictModel):
    product_code: str
    description: str
    billed_unit_price: str
    reference_unit_price: str
    quantity: str
    unit_delta: str
    total_overcharge: str
    currency: str
    reference_source: str


class DecimalFinancialSummary(StrictModel):
    totals_by_currency: dict[str, str] = Field(default_factory=dict)
    overdue_invoice_count: int = 0
    max_days_overdue: int = 0
    oldest_invoice_number: str | None = None
    oldest_due_date: str | None = None
    line_discrepancies: list[LinePriceDiscrepancy] = Field(default_factory=list)
    compared_price_lines: int = 0
    unverified_price_items: int = 0
    credit_comparison_incomplete: bool = False
    credit_limit: str | None = None
    open_receivables_total: str | None = None
    order_amount: str | None = None
    projected_exposure: str | None = None
    credit_exceeded_by: str | None = None
    requested_discount_pct: str | None = None
    max_policy_discount_pct: str | None = None
    discount_exceeded_by_pct: str | None = None


class CandidateDraft(StrictModel):
    """Unqueued AI candidate suggestion requiring explicit human review and submission."""

    action_type: ActionType
    target_model: str
    target_id: int = Field(gt=0)
    company_id: int = Field(gt=0)
    suggested_assignee_id: int | None = None
    suggested_deadline: date | None = None
    summary: str = Field(min_length=1, max_length=300)
    citation_ids: list[UUID] = Field(default_factory=list)
    risk_tier: RiskTier
    required_approval_policy: ApprovalPolicy
    has_flagged_evidence: bool = False
    open_existing_activities: int = 0
    rationale: str = ""


class ToolStepTrace(StrictModel):
    step_index: int = Field(ge=0)
    node_name: str
    tool_name: str
    args_digest: str
    args_summary: dict[str, Any] = Field(default_factory=dict)
    latency_ms: float = Field(ge=0.0)
    device: Literal["cpu", "cuda"] = "cpu"
    vram_budget_mb: int = Field(default=0, ge=0)
    erp_record_refs: list[str] = Field(default_factory=list)
    citation_ids: list[UUID] = Field(default_factory=list)
    status: Literal["ok", "deduplicated", "paused", "fallback", "error"] = "ok"
    note: str = ""


class AgentCheckpoint(StrictModel):
    checkpoint_id: UUID = Field(default_factory=uuid4)
    run_id: UUID
    step_index: int = Field(ge=0)
    node_name: str
    trace_id: str
    state_payload: dict[str, Any] = Field(default_factory=dict)
    state_digest: str
    created_at: datetime = Field(default_factory=utc_now)


class RunEvent(StrictModel):
    sequence: int = Field(ge=1)
    run_id: UUID
    event_type: Literal[
        "run_started",
        "node_completed",
        "erp_queried",
        "citations_pinned",
        "waiting_for_human",
        "draft_ready",
        "run_completed",
        "run_abstained",
        "run_conflict",
        "run_failed",
    ]
    trace_id: str
    payload: dict[str, Any] = Field(default_factory=dict)
    created_at: datetime = Field(default_factory=utc_now)


class CreateRunRequest(StrictModel):
    company_id: int = Field(gt=0)
    question: str = Field(min_length=2, max_length=1500)
    thread_id: UUID | None = None
    playbook: PlaybookKind | None = None
    rag_corpus_id: UUID | None = None
    as_of_date: date | None = None
    compare_package_ids: tuple[UUID, UUID] | None = None
    partner_id: int | None = None
    target_record_id: int | None = None
    suggested_assignee_id: int | None = None


class ClarifyRunRequest(StrictModel):
    selected_option_id: str | None = None
    selected_entity_id: int | None = None
    clarification_text: str | None = None
    as_of_date: date | None = None


class AgentRun(StrictModel):
    run_id: UUID = Field(default_factory=uuid4)
    thread_id: UUID | None = None
    owner: str
    company_id: int = Field(gt=0)
    playbook: PlaybookKind
    question: str
    trace_id: str
    status: RunStatus = "running"
    model_mode: Literal["local_llm", "graceful_fallback"] = "graceful_fallback"
    rag_corpus_id: UUID | None = None
    rag_snapshot_id: UUID | None = None
    rag_status: str | None = None
    erp_records: list[ErpRecordSnapshot] = Field(default_factory=list)
    open_activities: list[dict[str, Any]] = Field(default_factory=list)
    citations: list[EvidenceCitation] = Field(default_factory=list)
    version_diff_summary: list[dict[str, Any]] = Field(default_factory=list)
    financial_summary: DecimalFinancialSummary = Field(default_factory=DecimalFinancialSummary)
    answer_markdown: str = ""
    warnings: list[str] = Field(default_factory=list)
    human_prompt: HumanPrompt | None = None
    candidate_draft: CandidateDraft | None = None
    tool_traces: list[ToolStepTrace] = Field(default_factory=list)
    checkpoint_count: int = 0
    gpuflow_trace_path: str | None = None
    gpuflow_summary: dict[str, Any] = Field(default_factory=dict)
    created_at: datetime = Field(default_factory=utc_now)
    updated_at: datetime = Field(default_factory=utc_now)


class HumanFieldDiff(StrictModel):
    field: str
    ai_value: Any
    human_value: Any


class EvidenceRefs(StrictModel):
    rag_corpus_id: UUID | None = None
    rag_snapshot_id: UUID | None = None
    citation_ids: list[UUID] = Field(default_factory=list)
    has_flagged_evidence: bool = False


class CreateProposalRequest(StrictModel):
    company_id: int = Field(gt=0)
    run_id: UUID | None = None
    action_type: ActionType
    target_model: str = Field(min_length=1)
    target_id: int = Field(gt=0)
    assignee_id: int | None = None
    deadline: date | None = None
    summary: str = Field(min_length=1, max_length=300)
    citation_ids: list[UUID] = Field(default_factory=list)
    requested_policy: ApprovalPolicy | None = None


class ReviseProposalRequest(StrictModel):
    assignee_id: int | None = None
    deadline: date | None = None
    summary: str = Field(min_length=1, max_length=300)
    citation_ids: list[UUID] | None = None


class ActionProposal(StrictModel):
    proposal_id: UUID = Field(default_factory=uuid4)
    run_id: UUID | None = None
    owner: str
    owner_name: str
    owner_odoo_uid: int
    company_id: int = Field(gt=0)
    version: int = Field(default=1, ge=1)
    risk_tier: RiskTier
    approval_policy: ApprovalPolicy
    action_type: ActionType
    target_model: str
    target_id: int = Field(gt=0)
    assignee_id: int | None = None
    assignee_name: str | None = None
    deadline: date | None = None
    summary: str
    odoo_write_values: dict[str, Any] = Field(default_factory=dict)
    erp_snapshot: ErpRecordSnapshot
    evidence_refs: EvidenceRefs
    human_edit_diff: list[HumanFieldDiff] = Field(default_factory=list)
    digest: str = Field(pattern="^[0-9a-f]{64}$")
    status: ProposalStatus = "PENDING"
    approver: str | None = None
    rejection_reason: RejectionReason | None = None
    rejection_note: str | None = None
    execution_id: UUID | None = None
    trace_id: str
    expires_at: datetime
    created_at: datetime = Field(default_factory=utc_now)
    updated_at: datetime = Field(default_factory=utc_now)


class ApproveProposalRequest(StrictModel):
    version: int = Field(ge=1)
    digest: str = Field(pattern="^[0-9a-f]{64}$")
    acknowledge_flagged_evidence: bool = False
    comment: str = Field(default="", max_length=300)


class RejectProposalRequest(StrictModel):
    version: int = Field(ge=1)
    digest: str = Field(pattern="^[0-9a-f]{64}$")
    reason: RejectionReason
    note: str = Field(default="", max_length=400)


class ApprovalDecision(StrictModel):
    decision_id: UUID = Field(default_factory=uuid4)
    proposal_id: UUID
    version: int
    actor: str
    actor_odoo_uid: int
    decision: Literal["APPROVED", "REJECTED"]
    digest: str
    acknowledged_flagged_evidence: bool = False
    rejection_reason: RejectionReason | None = None
    note: str = ""
    trace_id: str
    decided_at: datetime = Field(default_factory=utc_now)


class ExecutionJob(StrictModel):
    job_id: UUID = Field(default_factory=uuid4)
    proposal_id: UUID
    version: int
    company_id: int
    state: JobState = "QUEUED"
    external_model: str
    external_id: int | None = None
    odoo_url: str | None = None
    attempts: int = 0
    reason: str = ""
    reconciled_by: str | None = None
    reconciliation_note: str | None = None
    trace_id: str
    created_at: datetime = Field(default_factory=utc_now)
    updated_at: datetime = Field(default_factory=utc_now)


class ResolveExecutionRequest(StrictModel):
    action: ResolutionAction
    external_id: int | None = None
    note: str = Field(min_length=3, max_length=400)


class IngestDocumentRequest(StrictModel):
    company_id: int = Field(gt=0)
    title: str = Field(min_length=1, max_length=200)
    doc_type: Literal["collection_policy", "customer_contract", "vendor_contract", "sales_policy", "erp_attachment"] = "customer_contract"
    odoo_attachment_id: int | None = None
    linked_odoo_model: str | None = None
    linked_odoo_res_id: int | None = None
    partner_id: int | None = None
    document_family: str | None = None
    revision_label: str = "v1"
    effective_from: date | None = None
    effective_to: date | None = None
    classification: str = "internal"
    quality_policy: Literal["quarantine", "allow_flagged", "block"] = "allow_flagged"


class DocumentBindingRecord(StrictModel):
    binding_id: UUID = Field(default_factory=uuid4)
    company_id: int
    title: str
    filename: str
    doc_type: str
    odoo_attachment_id: int | None = None
    linked_odoo_model: str | None = None
    linked_odoo_res_id: int | None = None
    partner_id: int | None = None
    document_family: str | None = None
    revision_label: str = "v1"
    effective_from: date | None = None
    effective_to: date | None = None
    docflow_source_id: UUID
    docflow_package_id: UUID
    quality_status: str
    rag_corpus_id: UUID
    rag_snapshot_id: UUID | None = None
    active: bool = True
    created_at: datetime = Field(default_factory=utc_now)


class IngestJobRecord(StrictModel):
    job_id: UUID = Field(default_factory=uuid4)
    company_id: int
    status: Literal["queued", "packaging", "indexing", "succeeded", "failed"] = "queued"
    docflow_source_id: UUID | None = None
    docflow_job_id: UUID | None = None
    docflow_package_id: UUID | None = None
    quality_status: str | None = None
    rag_corpus_id: UUID | None = None
    rag_sync_job_id: UUID | None = None
    rag_snapshot_id: UUID | None = None
    binding_id: UUID | None = None
    error_detail: str | None = None
    trace_id: str
    created_at: datetime = Field(default_factory=utc_now)
    updated_at: datetime = Field(default_factory=utc_now)


class ReconcileDocumentsResponse(StrictModel):
    company_id: int
    checked_bindings: int
    revoked_bindings: int
    removed_docflow_sources: list[UUID] = Field(default_factory=list)
    updated_rag_corpora: list[UUID] = Field(default_factory=list)


class MCPToolDescriptor(StrictModel):
    name: str
    description: str
    read_only: bool = True
    mutates_erp: bool = False
    input_schema: dict[str, Any]
