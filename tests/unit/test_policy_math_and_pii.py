"""Unit tests for HITL invariants, tiered policy engine, PII stripping, Decimal math, and LoopGuard."""

from __future__ import annotations

from datetime import date
from decimal import Decimal
import pytest

from agentflow import AUTO_EXECUTE_ENABLED
from agentflow.core.crypto import project_allowed_fields, scrub_pii_text
from agentflow.erp.odoo_client import ALLOWED_MODEL_FIELDS, InMemoryOdooBackend
from agentflow.math.finance import (
    DeterministicFinanceCalculator,
    extract_contract_unit_prices,
    extract_policy_thresholds,
)
from agentflow.mcp.registry import get_mcp_tool_descriptors
from agentflow.orchestration.loop_guard import LoopBudgetExceededError, LoopGuard
from agentflow.policy.engine import PolicyEngine, PolicyViolationError, assert_hitl_invariant
from agentflow.api.app import DEFAULT_DEV_PRINCIPALS


def test_auto_execute_hard_invariant(monkeypatch: pytest.MonkeyPatch) -> None:
    assert AUTO_EXECUTE_ENABLED is False
    assert_hitl_invariant()

    monkeypatch.setenv("AGENTFLOW_AUTO_EXECUTE", "true")
    with pytest.raises(PolicyViolationError) as exc:
        assert_hitl_invariant()
    assert exc.value.code == "AUTO_EXECUTE_FORBIDDEN"


def test_mcp_tools_contain_zero_erp_mutation_tools() -> None:
    tools = get_mcp_tool_descriptors()
    assert len(tools) >= 7
    for tool in tools:
        assert tool.read_only is True
        assert tool.mutates_erp is False
        assert "create_activity" not in tool.name
        assert "write" not in tool.name


def test_tiered_policy_classification() -> None:
    engine = PolicyEngine()
    ayse = DEFAULT_DEV_PRINCIPALS["dev-ayse-maker"]
    solo = DEFAULT_DEV_PRINCIPALS["dev-solo-tier1"]

    # Tier-3 financial write is strictly blocked
    with pytest.raises(PolicyViolationError) as t3:
        engine.classify_action(
            principal=ayse,
            action_type="odoo.account_move.write",
            assignee_id=11,
        )
    assert t3.value.code == "POLICY_TIER3_DENIED"

    # Cross-user activity assignment mandates four-eyes
    tier, policy = engine.classify_action(
        principal=ayse,
        action_type="odoo.mail_activity.create",
        assignee_id=12,
    )
    assert tier == "tier_2_dual_control"
    assert policy == "four_eyes"

    # Trying to bypass four_eyes when principal is not authorized for single_human_confirm
    with pytest.raises(PolicyViolationError) as bypass:
        engine.classify_action(
            principal=ayse,
            action_type="odoo.internal_note.post",
            assignee_id=None,
            requested_policy="single_human_confirm",
        )
    assert bypass.value.code == "FOUR_EYES_REQUIRED"

    # Authorized Tier-1 internal note still requires human confirmation (single_human_confirm)
    t1_tier, t1_pol = engine.classify_action(
        principal=solo,
        action_type="odoo.internal_note.post",
        assignee_id=None,
        requested_policy="single_human_confirm",
    )
    assert t1_tier == "tier_1_low"
    assert t1_pol == "single_human_confirm"


@pytest.mark.asyncio
async def test_pii_stripping_and_field_allowlist() -> None:
    odoo = InMemoryOdooBackend()
    ayse = DEFAULT_DEV_PRINCIPALS["dev-ayse-maker"]

    snap = await odoo.get_record_snapshot(ayse, 1, model="res.partner", res_id=101)
    assert "iban" not in snap.fields
    assert "vat" not in snap.fields
    assert "phone" not in snap.fields
    assert snap.fields["name"] == "Anadolu Metal A.Ş."

    raw_note = "Müşteri IBAN TR330006100519786457841326 ve tel +90 532 555 11 22 üzerinden arandı."
    scrubbed = scrub_pii_text(raw_note)
    assert "TR330006" not in scrubbed
    assert "532 555" not in scrubbed
    assert "[REDACTED_IBAN]" in scrubbed
    assert "[REDACTED_PHONE]" in scrubbed

    projected = project_allowed_fields(
        {"id": 1, "name": "Test", "iban": "TR00123", "secret": "xyz"},
        ALLOWED_MODEL_FIELDS["res.partner"],
    )
    assert set(projected.keys()) == {"id", "name"}


def test_deterministic_decimal_finance_calculations() -> None:
    calc = DeterministicFinanceCalculator()

    # 1. Multi-currency overdue receivables
    inv_summary = calc.summarize_overdue_invoices(
        [
            {"name": "INV/1", "amount_residual": "145000.50", "currency": "TRY", "invoice_date_due": "2026-10-15"},
            {"name": "INV/2", "amount_residual": "160000.00", "currency": "TRY", "invoice_date_due": "2026-11-01"},
            {"name": "INV/3", "amount_residual": "12400.25", "currency": "EUR", "invoice_date_due": "2026-11-20"},
        ],
        reference_date=date(2026, 12, 7),
    )
    assert inv_summary.totals_by_currency == {"EUR": "12400.25", "TRY": "305000.50"}
    assert inv_summary.oldest_invoice_number == "INV/1"
    assert inv_summary.max_days_overdue == 53

    # 2. Vendor bill vs cited contract unit price
    quotes = ["Madde 4: AX-200A endüstriyel rulman sabit sözleşme birim fiyatı 1200.00 EUR olarak uygulanır."]
    prices = extract_contract_unit_prices(quotes)
    assert prices["AX-200A"] == (Decimal("1200.00"), "EUR")

    bill_summary = calc.check_vendor_bill_discrepancies(
        [
            {
                "amount_total": "14800.00",
                "currency": "EUR",
                "lines": [{"product_code": "AX-200A", "name": "Rulman", "quantity": "10", "price_unit": "1480.00"}],
            }
        ],
        po_prices_by_code={"AX-200A": Decimal("1250.00")},
        contract_prices_by_code=prices,
    )
    assert len(bill_summary.line_discrepancies) == 1
    disc = bill_summary.line_discrepancies[0]
    assert disc.unit_delta == "280.00"
    assert disc.total_overcharge == "2800.00"
    assert disc.reference_source == "contract_citation"

    # 3. Sales order credit & discount policy gate
    pol_quotes = ["Satış Politikası Madde 2: Standart bayilerde maksimum iskonto %10.00 olarak uygulanır."]
    thresholds = extract_policy_thresholds(pol_quotes)
    assert thresholds["max_discount_pct"] == Decimal("10.00")

    so_summary = calc.evaluate_sales_credit_gate(
        order={"amount_total": "95000.00", "currency": "TRY", "discount_pct": "14.50"},
        open_invoices=[{"amount_residual": "160000.00", "currency": "TRY"}],
        partner_credit_limit=Decimal("200000.00"),
        max_policy_discount_pct=thresholds["max_discount_pct"],
    )
    assert so_summary.projected_exposure == "255000.00"
    assert so_summary.credit_exceeded_by == "55000.00"
    assert so_summary.discount_exceeded_by_pct == "4.50"


def test_loop_guard_deduplication_and_step_limit() -> None:
    guard = LoopGuard(max_steps=2)
    ok1, dig1 = guard.should_execute("odoo_list_overdue_invoices", {"partner_id": 101})
    assert ok1 is True
    guard.record_step(
        node_name="n1",
        tool_name="odoo_list_overdue_invoices",
        args_digest=dig1,
        args_summary={"partner_id": 101},
        latency_ms=2.5,
    )

    # Identical tool call is deduplicated immediately
    ok_dup, dig_dup = guard.should_execute("odoo_list_overdue_invoices", {"partner_id": 101})
    assert ok_dup is False
    assert dig_dup == dig1

    ok2, dig2 = guard.should_execute("odoo_list_open_activities", {"res_id": 501})
    assert ok2 is True
    guard.record_step(
        node_name="n2",
        tool_name="odoo_list_open_activities",
        args_digest=dig2,
        args_summary={"res_id": 501},
        latency_ms=1.1,
    )

    with pytest.raises(LoopBudgetExceededError):
        guard.should_execute("ragflow_retrieve_evidence", {"query": "test"})
