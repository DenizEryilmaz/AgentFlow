from pathlib import Path
from uuid import uuid4

import httpx
from mcp import Client

from agentflow.api.app import DEFAULT_DEV_PRINCIPALS, create_app
from agentflow.erp.odoo_client import InMemoryOdooBackend
from agentflow.integrations.http_clients import RagFlowHttpClient
from agentflow.mcp.payables import RETRIEVE_EVIDENCE, VENDOR_BILLS, PayablesMcp
from agentflow.service import AgentFlowService


async def test_mcp_discovers_and_calls_only_scoped_read_tools() -> None:
    principal = DEFAULT_DEV_PRINCIPALS["dev-ayse-maker"]
    odoo = InMemoryOdooBackend()

    def scoped_tools(company_id: int) -> PayablesMcp:
        return PayablesMcp(
            odoo=odoo, ragflow=RagFlowHttpClient(), principal=principal,
            company_id=company_id, corpus_id=None, traceparent=None,
        )

    async with Client(scoped_tools(1)._server) as client:
        result = await client.list_tools()
        tools = {tool.name: tool for tool in result.tools}
        assert set(tools) == {VENDOR_BILLS, RETRIEVE_EVIDENCE}
        for tool in tools.values():
            assert tool.annotations is not None and tool.annotations.read_only_hint
            assert "company_id" not in tool.input_schema.get("properties", {})
            assert tool.output_schema is not None
        allowed = await client.call_tool(VENDOR_BILLS, {"bill_id": 601})
        assert not allowed.is_error
        assert allowed.structured_content is not None
        assert allowed.structured_content["bills"][0]["id"] == 601
        rejected = await client.call_tool(VENDOR_BILLS, {"bill_id": -1})
        assert rejected.is_error

    async with Client(scoped_tools(2)._server) as client:
        denied = await client.call_tool(VENDOR_BILLS, {"bill_id": 601})
        assert denied.is_error
        assert denied.structured_content is None
    assert not odoo.activities


async def test_failed_mcp_evidence_read_halts_run_before_draft(tmp_path: Path) -> None:
    def unavailable(_: httpx.Request) -> httpx.Response:
        return httpx.Response(503, json={"detail": "unavailable"})

    odoo = InMemoryOdooBackend()
    service = AgentFlowService(
        principals_by_token=DEFAULT_DEV_PRINCIPALS,
        odoo=odoo,
        ragflow=RagFlowHttpClient(transport=httpx.MockTransport(unavailable)),
        gpuflow_state_dir=tmp_path,
    )
    app = create_app(service=service, principals=DEFAULT_DEV_PRINCIPALS)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://agentflow.test") as client:
        response = await client.post("/v1/runs", headers={
            "Authorization": "Bearer dev-ayse-maker", "Idempotency-Key": "mcp-citation-error",
        }, json={
            "question": "Compare the vendor bill with the contract",
            "company_id": 1, "playbook": "payables_contract_check", "target_record_id": 601,
            "rag_corpus_id": str(uuid4()),
        })
    assert response.status_code == 202, response.text
    run = response.json()
    assert run["status"] == "failed"
    assert run["warnings"] == ["MCP_TOOL_READ_FAILED"]
    assert run["candidate_draft"] is None
    assert run["tool_traces"][-1]["tool_name"] == RETRIEVE_EVIDENCE
    assert run["tool_traces"][-1]["status"] == "error"
    assert not odoo.activities
