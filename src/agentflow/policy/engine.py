"""Tiered risk policy engine, HITL invariants, four-eyes rules, and human edit diffing."""

from __future__ import annotations

from datetime import date, datetime, timezone
import os
from typing import Any

from agentflow import AUTO_EXECUTE_ENABLED
from agentflow.core.crypto import canonical_digest
from agentflow.domain.contracts import (
    ActionProposal,
    ActionType,
    ApprovalPolicy,
    ApproveProposalRequest,
    CandidateDraft,
    ErpRecordSnapshot,
    EvidenceRefs,
    HumanFieldDiff,
    PrincipalBinding,
    RiskTier,
)


class PolicyViolationError(RuntimeError):
    """Structured policy or HITL security boundary violation."""

    def __init__(self, status_code: int, code: str, title: str, detail: str) -> None:
        super().__init__(detail)
        self.status_code = status_code
        self.code = code
        self.title = title
        self.detail = detail


def assert_hitl_invariant() -> None:
    """Ensure no environment variable or runtime mutation can ever enable autonomous writes."""
    if AUTO_EXECUTE_ENABLED is not False:
        raise PolicyViolationError(
            500,
            "HITL_INVARIANT_BROKEN",
            "Human-in-the-loop invariant broken",
            "AUTO_EXECUTE_ENABLED must remain strictly False.",
        )
    raw_override = os.getenv("AGENTFLOW_AUTO_EXECUTE", "").strip().lower()
    if raw_override in {"1", "true", "yes", "on"}:
        raise PolicyViolationError(
            403,
            "AUTO_EXECUTE_FORBIDDEN",
            "Autonomous ERP execution is forbidden",
            "AGENTFLOW_AUTO_EXECUTE yapılandırması yasaktır; son onay her zaman insan kullanıcıdadır.",
        )


class PolicyEngine:
    """Evaluates company access, action risk tiers, approval rules, and cryptographic digests."""

    POLICY_VERSION = "agentflow-hitl/v1"

    def assert_company_access(
        self,
        principal: PrincipalBinding,
        company_id: int,
        *,
        require_approve: bool = False,
    ) -> None:
        if company_id not in principal.companies:
            raise PolicyViolationError(
                403,
                "COMPANY_ACCESS_DENIED",
                "Company access denied",
                f"Kullanıcının şirket {company_id} üzerinde erişim yetkisi yok.",
            )
        if require_approve and company_id not in principal.approve_companies:
            raise PolicyViolationError(
                403,
                "COMPANY_APPROVAL_DENIED",
                "Company approval permission denied",
                f"Kullanıcının şirket {company_id} üzerinde onay yetkisi yok.",
            )

    def classify_action(
        self,
        *,
        principal: PrincipalBinding,
        action_type: ActionType,
        assignee_id: int | None,
        requested_policy: ApprovalPolicy | None = None,
    ) -> tuple[RiskTier, ApprovalPolicy]:
        assert_hitl_invariant()

        if action_type == "odoo.account_move.write":
            raise PolicyViolationError(
                403,
                "POLICY_TIER3_DENIED",
                "Direct financial record mutation denied",
                "Tier-3 finansal kayıt mutasyonları (`account.move` yazma) pilot politikasında kesin olarak kapalıdır.",
            )

        # Tier-1 low risk: internal audit note OR personal reminder assigned to self,
        # ONLY if principal/company policy explicitly permits single_human_confirm.
        is_self_note = action_type == "odoo.internal_note.post" or (
            action_type == "odoo.mail_activity.create" and assignee_id == principal.odoo_uid
        )
        if (
            is_self_note
            and principal.allow_single_human_tier1
            and requested_policy == "single_human_confirm"
        ):
            return "tier_1_low", "single_human_confirm"

        if requested_policy == "single_human_confirm" and not (
            is_self_note and principal.allow_single_human_tier1
        ):
            raise PolicyViolationError(
                403,
                "FOUR_EYES_REQUIRED",
                "Dual control (four-eyes) approval required",
                "Bu aksiyon tipi veya kullanıcı politikası için ikinci kişi (çift göz) onayı zorunludur.",
            )

        return "tier_2_dual_control", "four_eyes"

    def validate_deadline(self, deadline: date | None, *, today: date | None = None) -> None:
        if deadline is None:
            return
        ref = today or datetime.now(timezone.utc).date()
        if deadline < ref:
            raise PolicyViolationError(
                422,
                "INVALID_DEADLINE_PAST",
                "Deadline cannot be in the past",
                f"Vade tarihi ({deadline.isoformat()}) geçmişte olamaz.",
            )

    def sign_proposal_payload(
        self,
        *,
        company_id: int,
        owner_subject: str,
        owner_odoo_uid: int,
        version: int,
        approval_policy: ApprovalPolicy,
        action_type: ActionType,
        target_model: str,
        target_id: int,
        odoo_write_values: dict[str, Any],
        erp_snapshot: ErpRecordSnapshot,
        evidence_refs: EvidenceRefs,
    ) -> str:
        canonical_body = {
            "policy_version": self.POLICY_VERSION,
            "company_id": company_id,
            "owner_subject": owner_subject,
            "owner_odoo_uid": owner_odoo_uid,
            "version": version,
            "approval_policy": approval_policy,
            "action_type": action_type,
            "target_model": target_model,
            "target_id": target_id,
            "odoo_write_values": odoo_write_values,
            "erp_snapshot": {
                "model": erp_snapshot.model,
                "res_id": erp_snapshot.res_id,
                "company_id": erp_snapshot.company_id,
                "write_date": erp_snapshot.write_date,
                "fields": erp_snapshot.fields,
            },
            "evidence_refs": evidence_refs.model_dump(mode="json"),
        }
        return canonical_digest(canonical_body)

    def verify_approval(
        self,
        *,
        proposal: ActionProposal,
        approver: PrincipalBinding,
        request: ApproveProposalRequest,
        now: datetime | None = None,
    ) -> None:
        assert_hitl_invariant()
        current_time = now or datetime.now(timezone.utc)
        self.assert_company_access(approver, proposal.company_id, require_approve=True)

        if proposal.status != "PENDING":
            raise PolicyViolationError(
                409,
                "PROPOSAL_NOT_PENDING",
                "Proposal is no longer pending",
                f"Öneri durumu '{proposal.status}' olduğu için onaylanamaz.",
            )
        if proposal.expires_at <= current_time:
            raise PolicyViolationError(
                409,
                "PROPOSAL_EXPIRED",
                "Proposal expired",
                "Önerinin 24 saatlik onay süresi dolmuş; güncel kayıtla yeni öneri oluşturun.",
            )
        if request.version != proposal.version or request.digest != proposal.digest:
            raise PolicyViolationError(
                409,
                "PROPOSAL_DIGEST_MISMATCH",
                "Proposal version or digest mismatch",
                "Görüntülenen öneri özeti veya sürümü güncel kayıtla eşleşmiyor.",
            )

        recomputed = self.sign_proposal_payload(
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
        if recomputed != proposal.digest:
            raise PolicyViolationError(
                409,
                "PROPOSAL_TAMPERED",
                "Proposal integrity verification failed",
                "Öneri bütünlük imzası doğrulanamadı.",
            )

        if proposal.approval_policy == "four_eyes":
            if approver.subject == proposal.owner or approver.odoo_uid == proposal.owner_odoo_uid:
                raise PolicyViolationError(
                    403,
                    "SECOND_APPROVER_REQUIRED",
                    "Second human approver required",
                    "Çift göz (maker-checker) politikası gereği öneriyi açan kullanıcı kendi önerisini onaylayamaz.",
                )

        if proposal.evidence_refs.has_flagged_evidence and not request.acknowledge_flagged_evidence:
            raise PolicyViolationError(
                422,
                "FLAGGED_EVIDENCE_ACK_REQUIRED",
                "Flagged OCR evidence acknowledgment required",
                "Dayanak belgelerden en az biri DocFlow `needs_review` uyarısı taşıyor; sayfa görselini doğrulayıp `acknowledge_flagged_evidence=true` göndermelisiniz.",
            )

    def compute_human_edit_diff(
        self,
        candidate: CandidateDraft | None,
        *,
        action_type: ActionType,
        target_model: str,
        target_id: int,
        assignee_id: int | None,
        deadline: date | None,
        summary: str,
        citation_ids: list[Any],
    ) -> list[HumanFieldDiff]:
        if candidate is None:
            return []
        comparisons: list[tuple[str, Any, Any]] = [
            ("action_type", candidate.action_type, action_type),
            ("target_model", candidate.target_model, target_model),
            ("target_id", candidate.target_id, target_id),
            ("assignee_id", candidate.suggested_assignee_id, assignee_id),
            (
                "deadline",
                candidate.suggested_deadline.isoformat() if candidate.suggested_deadline else None,
                deadline.isoformat() if deadline else None,
            ),
            ("summary", candidate.summary, summary),
            (
                "citation_ids",
                sorted(str(x) for x in candidate.citation_ids),
                sorted(str(x) for x in citation_ids),
            ),
        ]
        diffs: list[HumanFieldDiff] = []
        for field_name, ai_val, human_val in comparisons:
            if ai_val != human_val:
                diffs.append(HumanFieldDiff(field=field_name, ai_value=ai_val, human_value=human_val))
        return diffs
