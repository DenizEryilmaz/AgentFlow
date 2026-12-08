from __future__ import annotations

import asyncio
from datetime import date, timedelta
from pathlib import Path

import httpx
import pytest

from agentflow.api.app import DEFAULT_DEV_PRINCIPALS, create_app
from agentflow.domain.contracts import ErpRecordSnapshot, PrincipalBinding
from agentflow.erp.odoo_client import InMemoryOdooBackend
from agentflow.math.finance import DeterministicFinanceCalculator
from agentflow.service import AgentFlowService


def _headers(role: str, key: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {role}", "Idempotency-Key": key}


def test_finance_marks_incomplete_currency_and_price_comparisons() -> None:
    calc = DeterministicFinanceCalculator()
    credit = calc.evaluate_sales_credit_gate(
        order={"amount_total": "10", "currency": "USD"},
        open_invoices=[{"amount_residual": "90", "currency": "EUR"}],
    )
    assert credit.credit_comparison_incomplete
    assert credit.projected_exposure is None
    assert credit.requested_discount_pct is None

    payables = calc.check_vendor_bill_discrepancies([{"currency": "USD", "amount_total": "100"}])
    assert payables.compared_price_lines == 0
    assert payables.unverified_price_items == 1


async def test_approval_cannot_queue_a_revision_replaced_during_odoo_check(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    odoo = InMemoryOdooBackend()
    service = AgentFlowService(principals_by_token=DEFAULT_DEV_PRINCIPALS, odoo=odoo, gpuflow_state_dir=tmp_path)
    app = create_app(service=service)
    entered = asyncio.Event()
    resume = asyncio.Event()
    original_snapshot = odoo.get_record_snapshot

    async def paused_snapshot(
        principal: PrincipalBinding, company_id: int, *, model: str, res_id: int,
    ) -> ErpRecordSnapshot:
        if principal.subject == "deniz" and not entered.is_set():
            entered.set()
            await resume.wait()
        return await original_snapshot(principal, company_id, model=model, res_id=res_id)

    monkeypatch.setattr(odoo, "get_record_snapshot", paused_snapshot)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        response = await client.post("/v1/proposals", headers=_headers("dev-ayse-maker", "race-create"), json={
            "company_id": 1, "action_type": "odoo.mail_activity.create", "target_model": "account.move",
            "target_id": 501, "deadline": (date.today() + timedelta(days=2)).isoformat(), "summary": "First version",
        })
        assert response.status_code == 201, response.text
        first = response.json()
        path = f"/v1/proposals/{first['proposal_id']}"
        pending = asyncio.create_task(client.post(
            f"{path}/approve", headers=_headers("dev-deniz-approver", "race-approve"),
            json={"version": first["version"], "digest": first["digest"]},
        ))
        try:
            await asyncio.wait_for(entered.wait(), timeout=5)
            revised = await client.post(
                f"{path}/revisions", headers=_headers("dev-ayse-maker", "race-revise"), json={"summary": "Second version"},
            )
        finally:
            resume.set()
            approval = await pending
        assert revised.is_success, revised.text
        assert approval.status_code == 409, approval.text
        current = (await client.get(path, headers=_headers("dev-ayse-maker", "race-read"))).json()
        assert current["version"] == 2
        assert current["status"] == "PENDING"
        assert not odoo.activities


async def test_saved_run_and_replay_require_current_record_access(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    odoo = InMemoryOdooBackend()
    service = AgentFlowService(principals_by_token=DEFAULT_DEV_PRINCIPALS, odoo=odoo, gpuflow_state_dir=tmp_path)
    app = create_app(service=service)
    maker = _headers("dev-ayse-maker", "authorization-run")
    args = {
        "company_id": 1, "playbook": "collections_receivables", "target_record_id": 501,
        "question": "Check overdue balance",
    }
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        response = await client.post("/v1/runs", headers=maker, json=args)
        assert response.status_code == 202, response.text
        path = f"/v1/runs/{response.json()['run_id']}"
        other = await client.get(path, headers=_headers("dev-deniz-approver", "authorization-read"))
        assert other.status_code == 404
        original = odoo.can_read_record

        async def record_access(principal: PrincipalBinding, company_id: int, *, model: str, res_id: int) -> bool:
            if model == "account.move" and res_id == 501:
                return False
            return await original(principal, company_id, model=model, res_id=res_id)

        monkeypatch.setattr(odoo, "can_read_record", record_access)
        for suffix in ("", "/checkpoints", "/events"):
            assert (await client.get(path + suffix, headers=maker)).status_code == 403
        assert (await client.post("/v1/runs", headers=maker, json=args)).status_code == 403
