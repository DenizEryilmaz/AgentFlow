"""Two-phase durable worker with snapshot-drift detection, pre-send marker, and human reconciliation."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Awaitable, Callable
from uuid import UUID

from agentflow.core.crypto import canonical_digest, ensure_traceparent
from agentflow.domain.contracts import (
    ActionProposal,
    ApprovalDecision,
    ExecutionJob,
    JobState,
    PrincipalBinding,
    ResolveExecutionRequest,
    utc_now,
)
from agentflow.erp.odoo_client import OdooBackend, OdooRpcError
from agentflow.policy.engine import PolicyEngine, PolicyViolationError, assert_hitl_invariant


class DurableProposalWorker:
    """Executes human-approved ActionProposals safely with zero duplicate side effects."""

    MAX_VERIFY_ATTEMPTS = 3

    def __init__(
        self,
        *,
        odoo: OdooBackend,
        principal_lookup: Callable[[str], PrincipalBinding | None],
        audit_sink: Callable[[UUID, str, str, str], None],
        durable_checkpoint: Callable[[], Awaitable[None]] | None = None,
        validate_evidence: Callable[[PrincipalBinding, ActionProposal], Awaitable[None]] | None = None,
    ) -> None:
        self.odoo = odoo
        self.principal_lookup = principal_lookup
        self.audit_sink = audit_sink
        self.durable_checkpoint = durable_checkpoint
        self.validate_evidence = validate_evidence
        self.policy = PolicyEngine()

    def _transition(
        self,
        job: ExecutionJob,
        proposal: ActionProposal,
        new_state: JobState,
        *,
        reason: str = "",
        external_model: str | None = None,
        external_id: int | None = None,
        actor: str = "worker",
    ) -> None:
        now = utc_now()
        job.state = new_state
        job.reason = reason
        if external_model:
            job.external_model = external_model
        if external_id is not None:
            job.external_id = external_id
            job.odoo_url = self.odoo.record_url(job.external_model, external_id)
        job.updated_at = now

        proposal.status = new_state
        proposal.updated_at = now
        self.audit_sink(proposal.proposal_id, actor, new_state, reason)

    async def process_job(
        self,
        *,
        job: ExecutionJob,
        proposal: ActionProposal,
        decision: ApprovalDecision | None,
        resource_scope: tuple[str, str, str] | None,
        now: datetime | None = None,
    ) -> ExecutionJob:
        assert_hitl_invariant()
        current_time = now or datetime.now(timezone.utc)

        # 1. Crash recovery rule: if a prior worker crashed AFTER committing SENDING
        # but BEFORE recording the write response, NEVER re-send automatically!
        if job.state == "SENDING":
            self._transition(
                job,
                proposal,
                "OUTCOME_UNKNOWN",
                reason="Dış Odoo yazma çağrısı sırasında süreç kesildi; mükerrer kayıt önlemek için insan mutabakatı bekleniyor.",
            )
            return job

        owner_principal = self.principal_lookup(proposal.owner)
        approver_principal = self.principal_lookup(proposal.approver or "") if proposal.approver else None
        if (
            owner_principal is None or approver_principal is None or resource_scope is None
            or owner_principal.resource_scope != resource_scope
            or approver_principal.resource_scope != resource_scope
        ):
            self._transition(
                job,
                proposal,
                "REVIEW_REQUIRED",
                reason="Öneri sahibi veya onaylayıcı kimlik eşlemesi çözümlenemedi.",
            )
            return job

        # 2. Verification retry path when external_id is already known:
        if job.state == "VERIFYING":
            if job.external_id is None:
                self._transition(
                    job,
                    proposal,
                    "OUTCOME_UNKNOWN",
                    reason="Doğrulama aşamasında dış Odoo kimliği eksik.",
                )
                return job
            try:
                verified = await self.odoo.verify_action(
                    owner_principal,
                    proposal.company_id,
                    external_model=job.external_model,
                    external_id=job.external_id,
                    expected_values=proposal.odoo_write_values,
                )
            except (OdooRpcError, OSError):
                job.attempts += 1
                job.updated_at = utc_now()
                if job.attempts < self.MAX_VERIFY_ATTEMPTS:
                    return job
                verified = False

            self._transition(
                job,
                proposal,
                "COMPLETED" if verified else "REVIEW_REQUIRED",
                reason="" if verified else "Oluşturulan Odoo kaydı beklenen alanlarla doğrulanamadı.",
            )
            return job

        if job.state != "QUEUED":
            return job

        # 3. Pre-execution invariant & approval integrity re-verification
        try:
            if (
                decision is None
                or decision.decision != "APPROVED"
                or decision.version != proposal.version
                or job.version != proposal.version
                or decision.actor != proposal.approver
                or owner_principal.odoo_uid != proposal.owner_odoo_uid
                or approver_principal.odoo_uid != decision.actor_odoo_uid
                or decision.digest != proposal.digest
                or proposal.expires_at <= current_time
            ):
                raise ValueError("Onay kaydı eksik, süresi dolmuş veya sürüm uyumsuz.")

            recomputed_digest = self.policy.sign_proposal_payload(
                company_id=proposal.company_id,
                owner_subject=proposal.owner,
                owner_odoo_uid=proposal.owner_odoo_uid,
                version=proposal.version,
                approval_policy=proposal.approval_policy,
                action_type=proposal.action_type,
                target_model=proposal.target_model,
                target_id=proposal.target_id,
                odoo_write_values=proposal.odoo_write_values,
                erp_snapshot=proposal.erp_snapshot,
                evidence_refs=proposal.evidence_refs,
            )
            if recomputed_digest != proposal.digest:
                raise ValueError("Öneri kriptografik özeti doğrulanamadı.")

            if proposal.approval_policy == "four_eyes" and (
                owner_principal.subject == approver_principal.subject
                or owner_principal.odoo_uid == approver_principal.odoo_uid
            ):
                raise ValueError("Çift göz (four-eyes) onay kuralı ihlali.")

            if proposal.evidence_refs.has_flagged_evidence and not decision.acknowledged_flagged_evidence:
                raise ValueError("İnceleme bayraklı (`needs_review`) belge kanıtı onay teyidi eksik.")

            self.policy.assert_company_access(approver_principal, proposal.company_id, require_approve=True)
            self.policy.assert_company_access(owner_principal, proposal.company_id)
            await self.odoo.verify_identity(approver_principal, proposal.company_id)
            await self.odoo.get_record_snapshot(
                approver_principal, proposal.company_id, model=proposal.target_model, res_id=proposal.target_id,
            )
            if self.validate_evidence is not None:
                await self.validate_evidence(owner_principal, proposal)
                await self.validate_evidence(approver_principal, proposal)

            # Live ERP Snapshot Drift detection!
            live_snapshot = await self.odoo.get_record_snapshot(
                owner_principal,
                proposal.company_id,
                model=proposal.target_model,
                res_id=proposal.target_id,
            )
            expected_snap_sig = canonical_digest(
                {
                    "write_date": proposal.erp_snapshot.write_date,
                    "fields": proposal.erp_snapshot.fields,
                }
            )
            live_snap_sig = canonical_digest(
                {
                    "write_date": live_snapshot.write_date,
                    "fields": live_snapshot.fields,
                }
            )
            if expected_snap_sig != live_snap_sig:
                self._transition(
                    job,
                    proposal,
                    "REVIEW_REQUIRED",
                    reason="Onay sonrasında hedef Odoo kaydı değişmiş (`snapshot drift`); otomatik yazma durduruldu.",
                )
                return job

        except (ValueError, PolicyViolationError, OdooRpcError) as exc:
            self._transition(
                job,
                proposal,
                "REVIEW_REQUIRED",
                reason=f"Önkoşul doğrulaması başarısız: {exc}",
            )
            return job

        # 4. Commit durable SENDING marker BEFORE the first possible external side effect!
        self._transition(job, proposal, "SENDING")
        if self.durable_checkpoint is not None:
            await self.durable_checkpoint()

        traceparent = ensure_traceparent(f"00-{job.trace_id}-0000000000000001-01")
        try:
            ext_model, ext_id = await self.odoo.execute_action(
                owner_principal,
                proposal.company_id,
                action_type=proposal.action_type,
                values=proposal.odoo_write_values,
                traceparent=traceparent,
            )
        except OdooRpcError as exc:
            target_state: JobState = "DENIED" if exc.status_code == 403 else "OUTCOME_UNKNOWN"
            self._transition(job, proposal, target_state, reason=exc.detail)
            return job
        except Exception as exc:
            self._transition(
                job,
                proposal,
                "OUTCOME_UNKNOWN",
                reason=f"Belirsiz dış yazma hatası: {type(exc).__name__}",
            )
            return job

        # 5. Transition to VERIFYING with recorded external_id and read back from Odoo
        self._transition(
            job,
            proposal,
            "VERIFYING",
            external_model=ext_model,
            external_id=ext_id,
        )
        if self.durable_checkpoint is not None:
            await self.durable_checkpoint()
        return await self.process_job(job=job, proposal=proposal, decision=decision, resource_scope=resource_scope, now=current_time)

    async def resolve_by_human(
        self,
        *,
        job: ExecutionJob,
        proposal: ActionProposal,
        operator: PrincipalBinding,
        req: ResolveExecutionRequest,
    ) -> ExecutionJob:
        assert_hitl_invariant()
        self.policy.assert_company_access(operator, proposal.company_id, require_approve=True)
        if job.state not in ("REVIEW_REQUIRED", "OUTCOME_UNKNOWN"):
            raise PolicyViolationError(
                409,
                "JOB_NOT_RECONCILABLE",
                "Execution job does not require human reconciliation",
                f"Yalnızca REVIEW_REQUIRED veya OUTCOME_UNKNOWN durumundaki işler uzlaştırılabilir (mevcut: {job.state}).",
            )

        owner_principal = self.principal_lookup(proposal.owner) or operator
        if req.action == "cancel_without_retry":
            job.reconciled_by = operator.subject
            job.reconciliation_note = req.note
            self._transition(
                job,
                proposal,
                "CANCELLED",
                reason=f"Operatör tarafından iptal edildi: {req.note}",
                actor=operator.subject,
            )
            return job

        # mark_reconciled requires verifying the external Odoo ID actually exists & matches!
        ext_id = req.external_id or job.external_id
        if ext_id is None:
            raise PolicyViolationError(
                422,
                "EXTERNAL_ID_REQUIRED",
                "External Odoo ID required for reconciliation",
                "`mark_reconciled` kararı için doğrulanacak `external_id` zorunludur.",
            )
        ok = await self.odoo.verify_action(
            owner_principal,
            proposal.company_id,
            external_model=job.external_model,
            external_id=ext_id,
            expected_values=proposal.odoo_write_values,
        )
        if not ok:
            raise PolicyViolationError(
                409,
                "ODOO_RECONCILE_VERIFY_FAILED",
                "Odoo record verification failed",
                f"Belirtilen Odoo kaydı ({job.external_model}#{ext_id}) beklenen öneri değerleriyle eşleşmiyor.",
            )

        job.reconciled_by = operator.subject
        job.reconciliation_note = req.note
        self._transition(
            job,
            proposal,
            "COMPLETED",
            reason=f"Operatör mutabakatıyla doğrulandı: {req.note}",
            external_id=ext_id,
            actor=operator.subject,
        )
        return job
