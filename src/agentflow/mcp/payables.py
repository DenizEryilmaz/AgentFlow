"""Run-scoped MCP client and server for the payables playbook."""

from __future__ import annotations

from datetime import date
from decimal import Decimal
from typing import Annotated, Any, Literal, TypeVar
from uuid import UUID

import httpx
from mcp import Client
from mcp.server import MCPServer
from mcp.shared.exceptions import MCPError
from mcp.types import ToolAnnotations
from pydantic import BaseModel, Field, ValidationError

from agentflow.domain.contracts import PrincipalBinding
from agentflow.erp.odoo_client import OdooBackend
from agentflow.integrations.http_clients import RagFlowHttpClient
from agentflow.policy.engine import PolicyEngine

VENDOR_BILLS = "odoo_get_vendor_bills_and_pos"
RETRIEVE_EVIDENCE = "ragflow_retrieve_evidence"


class McpReadError(RuntimeError):
    """A required read failed at the MCP boundary."""


class BillLine(BaseModel):
    product_code: str
    name: str
    price_unit: Decimal
    quantity: Decimal
    purchase_price_unit: Decimal | None = None


class VendorBill(BaseModel):
    id: int
    partner_id: int
    invoice_date: date | None = None
    currency: str
    amount_total: Decimal
    lines: list[BillLine]


class VendorBillsResult(BaseModel):
    bills: list[VendorBill]
    po_prices: dict[str, Decimal]


class RetrievedCitation(BaseModel):
    citation_id: UUID
    source_id: UUID
    package_id: UUID
    chunk_id: str | None = None
    filename: str = "document.pdf"
    page_number: int = Field(default=1, ge=1)
    printed_page_label: str | None = None
    section_path: list[str] = Field(default_factory=list)
    bboxes: list[dict[str, Any]] = Field(default_factory=list)
    quote: str = ""
    score: float = 0.0
    quality_flags: list[str] = Field(default_factory=list)


class RetrievalResult(BaseModel):
    status: Literal["ok", "needs_context", "conflict", "insufficient_evidence"]
    snapshot_id: UUID | None = None
    warnings: list[str] = Field(default_factory=list)
    missing_context_fields: list[str] = Field(default_factory=list)
    citations: list[RetrievedCitation] = Field(default_factory=list)


ResultT = TypeVar("ResultT", bound=BaseModel)


class PayablesMcp:
    def __init__(
        self,
        *,
        odoo: OdooBackend,
        ragflow: RagFlowHttpClient,
        principal: PrincipalBinding,
        company_id: int,
        corpus_id: UUID | None,
        traceparent: str | None,
    ) -> None:
        # The authenticated run binds identity and scope before any tool arguments are parsed.
        policy = PolicyEngine()
        self._server: MCPServer[None] = MCPServer("AgentFlow Payables")
        annotations = ToolAnnotations(
            read_only_hint=True, destructive_hint=False, idempotent_hint=True, open_world_hint=True,
        )

        @self._server.tool(name=VENDOR_BILLS, annotations=annotations)
        async def read_vendor_bills(
            partner_id: Annotated[int, Field(gt=0)] | None = None,
            bill_id: Annotated[int, Field(gt=0)] | None = None,
            limit: Annotated[int, Field(ge=1, le=100)] = 50,
        ) -> VendorBillsResult:
            """Read posted vendor bills and purchase order line prices for the run's company."""
            try:
                policy.assert_company_access(principal, company_id)
                bills, prices = await odoo.list_vendor_bills_and_pos(
                    principal, company_id, partner_id=partner_id, bill_id=bill_id, limit=limit,
                )
                normalized = [
                    VendorBill.model_validate({**bill, "invoice_date": bill.get("invoice_date") or None})
                    for bill in bills
                ]
                return VendorBillsResult(bills=normalized, po_prices=prices)
            except (RuntimeError, ValueError, httpx.HTTPError, OSError):
                raise McpReadError("Odoo vendor bill read failed.") from None

        @self._server.tool(name=RETRIEVE_EVIDENCE, annotations=annotations)
        async def retrieve_evidence(
            query: Annotated[str, Field(min_length=2, max_length=1500)],
            snapshot_id: UUID | None = None,
            effective_date: date | None = None,
        ) -> RetrievalResult:
            """Read RagFlow citations from the run's corpus, optionally at an effective date."""
            try:
                policy.assert_company_access(principal, company_id)
                if corpus_id is None:
                    raise McpReadError("The run has no RagFlow corpus.")
                pack = await ragflow.retrieve(
                    bearer_token=principal.ragflow_token,
                    corpus_id=corpus_id,
                    query=query,
                    snapshot_id=snapshot_id,
                    mode="as_of" if effective_date else "current",
                    effective_date=effective_date,
                    traceparent=traceparent,
                )
                return RetrievalResult.model_validate(pack)
            except (RuntimeError, ValueError, httpx.HTTPError, OSError):
                raise McpReadError("RagFlow evidence read failed.") from None

    async def _call(
        self, name: str, arguments: dict[str, Any], result_type: type[ResultT],
    ) -> ResultT:
        try:
            async with Client(self._server, read_timeout_seconds=35) as client:
                response = await client.call_tool(name, arguments)
            if response.is_error or response.structured_content is None:
                raise McpReadError(f"{name} returned a tool error.")
            return result_type.model_validate(response.structured_content)
        except (MCPError, TimeoutError, ValidationError) as exc:
            raise McpReadError(f"{name} failed at the MCP protocol boundary.") from exc

    async def vendor_bills(
        self, partner_id: int | None, bill_id: int | None,
    ) -> VendorBillsResult:
        return await self._call(
            VENDOR_BILLS, {"partner_id": partner_id, "bill_id": bill_id}, VendorBillsResult,
        )

    async def retrieve(
        self, query: str, snapshot_id: UUID | None, effective_date: date | None,
    ) -> RetrievalResult:
        return await self._call(
            RETRIEVE_EVIDENCE,
            {
                "query": query,
                "snapshot_id": str(snapshot_id) if snapshot_id else None,
                "effective_date": effective_date.isoformat() if effective_date else None,
            },
            RetrievalResult,
        )
