"""Opt-in JSON-2 integration test for the disposable Odoo fixture."""

from datetime import date, timedelta
import json
import os
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit
from uuid import uuid4

import httpx
import pytest

from agentflow.api.app import create_app
from agentflow.core.state_store import PostgresStateStore
from agentflow.domain.contracts import PrincipalBinding
from agentflow.erp.odoo_client import OdooJson2Client
from agentflow.integrations.http_clients import DocFlowHttpClient, RagFlowHttpClient
from agentflow.service import AgentFlowService


@pytest.fixture
def live_odoo(monkeypatch: pytest.MonkeyPatch) -> tuple[dict[str, Any], dict[str, PrincipalBinding], OdooJson2Client]:
    raw_fixture = os.getenv("AGENTFLOW_LIVE_FIXTURE_JSON")
    if not raw_fixture:
        pytest.skip("Use the isolated Odoo smoke fixture to enable this test.")
    fixture = json.loads(raw_fixture)
    assert fixture["database"] == "agentflow_smoke"
    url = os.getenv("AGENTFLOW_LIVE_ODOO_URL", "http://127.0.0.1:18069")
    company_id = fixture["company_id"]
    principals = {}
    for role, data in fixture.pop("actors").items():
        key_ref = f"smoke_{role}"
        monkeypatch.setenv(f"ODOO_API_KEY_{key_ref.upper()}", data["key"])
        principals[role] = PrincipalBinding(
            subject=role, name=role, tenant_id="odoo-smoke", odoo_uid=data["uid"], key_ref=key_ref,
            companies=[company_id], approve_companies=[company_id], odoo_url=url, odoo_database=fixture["database"],
        )

    return fixture, principals, OdooJson2Client(odoo_url=url)


def headers(role: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {role}", "Idempotency-Key": str(uuid4())}


async def test_live_odoo_finance_approval_and_verified_write(
    tmp_path: Path,
    live_odoo: tuple[dict[str, Any], dict[str, PrincipalBinding], OdooJson2Client],
) -> None:
    fixture, principals, backend = live_odoo
    company_id = fixture["company_id"]
    service = AgentFlowService(principals_by_token=principals, odoo=backend, gpuflow_state_dir=tmp_path)
    app = create_app(service=service, principals=principals)

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://agentflow.test") as client:
        payables = await client.post("/v1/runs", headers=headers("maker"), json={
            "question": "Compare unit prices on the vendor bill", "company_id": company_id,
            "playbook": "payables_contract_check", "target_record_id": fixture["bill_id"],
        })
        assert payables.status_code == 202, payables.text
        result = payables.json()
        assert result["status"] == "completed"
        line = result["financial_summary"]["line_discrepancies"][0]
        assert line["reference_source"] == "purchase_order"
        assert line["total_overcharge"] == "50.00"

        scenarios = fixture.get("scenarios", [])
        assert len(scenarios) == 30, f"Expected 30 seeded Odoo cases, got {len(scenarios)}"
        assert len({item["bill_id"] for item in scenarios}) == 30, (
            "Scenario bills must be distinct Odoo records"
        )
        for scenario in scenarios:
            response = await client.post("/v1/runs", headers=headers("maker"), json={
                "question": f"Check synthetic payable scenario {scenario['name']}",
                "company_id": company_id, "playbook": "payables_contract_check",
                "target_record_id": scenario["bill_id"],
            })
            assert response.status_code == 202, f"{scenario['name']}: {response.text}"
            scenario_result = response.json()
            assert scenario_result["status"] == "completed", scenario["name"]
            assert any(
                step["tool_name"] == "odoo_get_vendor_bills_and_pos"
                and step["note"] == "mcp:tools/call" and step["status"] == "ok"
                for step in scenario_result["tool_traces"]
            ), scenario["name"]
            summary = scenario_result["financial_summary"]
            assert summary["compared_price_lines"] == scenario["compared_price_lines"], scenario["name"]
            assert summary["unverified_price_items"] == scenario["unverified_price_items"], scenario["name"]
            actual = sorted(
                (item["product_code"], item["total_overcharge"], item["reference_source"])
                for item in summary["line_discrepancies"]
            )
            expected = sorted(
                (item["product_code"], item["total_overcharge"], item["reference_source"])
                for item in scenario["expected_discrepancies"]
            )
            assert actual == expected, f"{scenario['name']}: expected {expected}, got {actual}"

        sales = await client.post("/v1/runs", headers=headers("maker"), json={
            "question": "Check open exposure and sales discount", "company_id": company_id,
            "playbook": "sales_policy_gate", "target_record_id": fixture["sale_id"],
        })
        assert sales.status_code == 202, sales.text
        finance = sales.json()["financial_summary"]
        assert finance["open_receivables_total"] == "80.00"
        assert finance["requested_discount_pct"] == "15.00"

        proposal = await client.post("/v1/proposals", headers=headers("maker"), json={
            "company_id": company_id, "run_id": result["run_id"], "target_model": "account.move",
            "target_id": fixture["bill_id"], "action_type": "odoo.mail_activity.create",
            "deadline": (date.today() + timedelta(days=2)).isoformat(),
            "summary": f"AgentFlow smoke {uuid4().hex[:10]}",
        })
        assert proposal.status_code == 201, proposal.text
        draft = proposal.json()
        approve_path = f"/v1/proposals/{draft['proposal_id']}/approve"
        decision = {"version": draft["version"], "digest": draft["digest"]}
        self_approval = await client.post(approve_path, headers=headers("maker"), json=decision)
        assert self_approval.status_code == 403
        approval = await client.post(approve_path, headers=headers("checker"), json=decision)
        assert approval.status_code == 200, approval.text
        execution = approval.json()["execution"]
        assert execution["state"] == "COMPLETED", execution
        assert execution["external_model"] == "mail.activity"
        assert execution["external_id"] > 0

        assert await backend.verify_action(
            principals["maker"], company_id, external_model="mail.activity", external_id=execution["external_id"],
            expected_values=draft["odoo_write_values"],
        )

        note = await client.post("/v1/proposals", headers=headers("maker"), json={
            "company_id": company_id, "target_model": "account.move", "target_id": fixture["bill_id"],
            "action_type": "odoo.internal_note.post", "summary": f"Internal smoke note {uuid4().hex[:10]}",
        })
        assert note.status_code == 201, note.text
        note_draft = note.json()
        note_response = await client.post(
            f"/v1/proposals/{note_draft['proposal_id']}/approve", headers=headers("checker"),
            json={"version": note_draft["version"], "digest": note_draft["digest"]},
        )
        assert note_response.status_code == 200, note_response.text
        note_execution = note_response.json()["execution"]
        assert note_execution["state"] == "COMPLETED", note_execution
        assert note_execution["external_model"] == "mail.message"


async def test_live_odoo_mcp_contract_revision_and_approved_activity(
    tmp_path: Path,
    live_odoo: tuple[dict[str, Any], dict[str, PrincipalBinding], OdooJson2Client],
) -> None:
    fitz = pytest.importorskip("fitz")
    docflow_api = pytest.importorskip("docflow.api.app")
    docflow_packaging = pytest.importorskip("docflow.packaging.service")
    ragflow_api = pytest.importorskip("ragflow.api.app")
    ragflow_service = pytest.importorskip("ragflow.service")
    hybrid = pytest.importorskip("ragflow.retrieval.hybrid")

    fixture, principals, backend = live_odoo
    company_id = fixture["company_id"]
    bill_id = fixture["bill_id"]
    snapshot = await backend.get_record_snapshot(
        principals["maker"], company_id, model="account.move", res_id=bill_id,
    )
    bill_date = date.fromisoformat(str(snapshot.fields["invoice_date"]))
    next_day = bill_date + timedelta(days=1)

    docflow_app = docflow_api.create_app(
        package_service=docflow_packaging.SourcePackageService(storage_dir=tmp_path / "docflow"),
    )
    docflow_transport = httpx.ASGITransport(app=docflow_app)
    ragflow_app = ragflow_api.create_app(service=ragflow_service.RagFlowService(
        docflow_transport=docflow_transport,
        index_factory=lambda _profile: hybrid.HybridSearchIndex(embedder=hybrid.CharNgramHashEmbedder()),
    ))
    service = AgentFlowService(
        principals_by_token=principals,
        odoo=backend,
        docflow=DocFlowHttpClient(base_url="http://docflow.test", transport=docflow_transport),
        ragflow=RagFlowHttpClient(base_url="http://ragflow.test", transport=httpx.ASGITransport(app=ragflow_app)),
        gpuflow_state_dir=tmp_path / "gpuflow",
    )
    app = create_app(service=service, principals=principals)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://agentflow.test") as client:
        packages = []
        for rev, price, start, end in [
            ("v1", "110.00", bill_date - timedelta(days=30), next_day),
            ("v2", "140.00", next_day, None),
        ]:
            with fitz.open() as doc:
                page = doc.new_page()
                page.insert_textbox(
                    fitz.Rect(50, 60, 545, 780),
                    f"TEDARIK SOZLESMESI REVIZYON {rev}\n"
                    f"SMOKE-100 endustriyel parca birim fiyati {price} USD olarak belirlenmistir.",
                )
                pdf = doc.tobytes()
            ingest = await client.post(
                "/v1/documents/ingest", headers=headers("maker"),
                files={"file": (f"contract-{rev}.pdf", pdf, "application/pdf")},
                data={"metadata_json": json.dumps({
                    "company_id": company_id,
                    "title": f"Tedarik sözleşmesi {rev}",
                    "doc_type": "vendor_contract",
                    "partner_id": snapshot.fields["partner_id"],
                    "document_family": "AF30-MCP-CONTRACT",
                    "revision_label": rev,
                    "effective_from": start.isoformat(),
                    "effective_to": end.isoformat() if end else None,
                })},
            )
            assert ingest.status_code == 202, ingest.text
            assert ingest.json()["status"] == "succeeded", ingest.text
            packages.append(ingest.json()["docflow_package_id"])

        request = {
            "question": "SMOKE-100 ürününün fatura birim fiyatını tedarik sözleşmesiyle karşılaştır.",
            "company_id": company_id, "playbook": "payables_contract_check", "target_record_id": bill_id,
        }
        run_response = await client.post("/v1/runs", headers=headers("maker"), json=request)
        assert run_response.status_code == 202, run_response.text
        run = run_response.json()
        assert run["status"] == "completed", run
        traces = {trace["tool_name"]: trace for trace in run["tool_traces"]}
        for name in ("odoo_get_vendor_bills_and_pos", "ragflow_retrieve_evidence"):
            assert traces[name]["note"] == "mcp:tools/call"
            assert traces[name]["status"] == "ok"
        assert traces["ragflow_retrieve_evidence"]["args_summary"]["effective_date"] == bill_date.isoformat()
        assert {citation["package_id"] for citation in run["citations"]} == {packages[0]}
        citation = run["citations"][0]
        assert citation["page_number"] == 1
        line, = run["financial_summary"]["line_discrepancies"]
        assert line["reference_source"] == "contract_citation"
        assert line["reference_unit_price"] == "110.00"
        assert line["total_overcharge"] == "30.00"

        revision_response = await client.post(
            "/v1/runs", headers=headers("maker"), json={**request, "as_of_date": next_day.isoformat()},
        )
        assert revision_response.status_code == 202, revision_response.text
        revision = revision_response.json()
        assert {item["package_id"] for item in revision["citations"]} == {packages[1]}
        revised_line, = revision["financial_summary"]["line_discrepancies"]
        assert revised_line["reference_unit_price"] == "140.00"
        assert revised_line["total_overcharge"] == "-30.00"

        summary = f"AgentFlow MCP contract review {uuid4().hex[:10]}"
        proposal = await client.post("/v1/proposals", headers=headers("maker"), json={
            "company_id": company_id, "run_id": run["run_id"], "target_model": "account.move",
            "target_id": bill_id, "action_type": "odoo.mail_activity.create",
            "deadline": (date.today() + timedelta(days=2)).isoformat(),
            "summary": summary, "citation_ids": [citation["citation_id"]],
        })
        assert proposal.status_code == 201, proposal.text
        draft = proposal.json()
        path = f"/v1/proposals/{draft['proposal_id']}/approve"
        decision = {"version": draft["version"], "digest": draft["digest"]}
        denied = await client.post(path, headers=headers("maker"), json=decision)
        assert denied.status_code == 403
        open_activities = await backend.list_open_activities(
            principals["maker"], company_id, res_model="account.move", res_id=bill_id,
        )
        assert all(activity["summary"] != summary for activity in open_activities)
        approved = await client.post(path, headers=headers("checker"), json=decision)
        assert approved.status_code == 200, approved.text
        execution = approved.json()["execution"]
        assert execution["state"] == "COMPLETED", execution
        assert execution["external_model"] == "mail.activity"
        assert await backend.verify_action(
            principals["maker"], company_id, external_model=execution["external_model"],
            external_id=execution["external_id"], expected_values=draft["odoo_write_values"],
        )


async def test_postgres_snapshot_survives_restart_and_rejects_a_second_writer() -> None:
    url = os.getenv("AGENTFLOW_SMOKE_STATE_DB_URL")
    if not url:
        pytest.skip("Use the isolated AgentFlow smoke PostgreSQL database to enable this test.")
    assert urlsplit(url).path == "/agentflow_smoke"
    first = PostgresStateStore(url)
    second = PostgresStateStore(url)
    label = str(uuid4())
    try:
        await first.initialize()
        await first.save({"smoke": label})
        with pytest.raises(RuntimeError, match="already has an active writer"):
            await second.initialize()
        await first.close()
        await second.initialize()
        assert await second.load() == {"smoke": label}
    finally:
        await first.close()
        await second.close()
