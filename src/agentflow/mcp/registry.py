"""MCP (Model Context Protocol) tool schema registry enforcing zero direct ERP mutation tools."""

from __future__ import annotations

from agentflow.domain.contracts import MCPToolDescriptor


def get_mcp_tool_descriptors() -> list[MCPToolDescriptor]:
    """Return MCP-compliant JSON Schema descriptors for all agent-accessible tools."""
    return [
        MCPToolDescriptor(
            name="odoo_list_overdue_invoices",
            description="List company-scoped overdue customer invoices (`account.move` out_invoice) with Decimal balances and overdue aging.",
            read_only=True,
            mutates_erp=False,
            input_schema={
                "type": "object",
                "properties": {
                    "partner_id": {"type": ["integer", "null"]},
                    "min_days_overdue": {"type": "integer", "minimum": 0, "default": 0},
                    "currency": {"type": ["string", "null"]},
                    "limit": {"type": "integer", "minimum": 1, "maximum": 100, "default": 50},
                },
                "additionalProperties": False,
            },
        ),
        MCPToolDescriptor(
            name="odoo_get_vendor_bills_and_pos",
            description="Fetch company-scoped vendor bills (`in_invoice`) and matching purchase order (`purchase.order`) unit prices.",
            read_only=True,
            mutates_erp=False,
            input_schema={
                "type": "object",
                "properties": {
                    "partner_id": {"type": ["integer", "null"]},
                    "bill_id": {"type": ["integer", "null"]},
                    "limit": {"type": "integer", "minimum": 1, "maximum": 100, "default": 50},
                },
                "additionalProperties": False,
            },
        ),
        MCPToolDescriptor(
            name="odoo_get_sales_order_exposure",
            description="Fetch sales order total, requested discount, partner credit limit, and open receivable exposure.",
            read_only=True,
            mutates_erp=False,
            input_schema={
                "type": "object",
                "properties": {
                    "order_id": {"type": ["integer", "null"]},
                    "partner_id": {"type": ["integer", "null"]},
                },
                "additionalProperties": False,
            },
        ),
        MCPToolDescriptor(
            name="odoo_list_open_activities",
            description="Check existing open `mail.activity` records on a target ERP record to prevent duplicate task suggestions.",
            read_only=True,
            mutates_erp=False,
            input_schema={
                "type": "object",
                "required": ["res_model", "res_id"],
                "properties": {
                    "res_model": {"type": "string"},
                    "res_id": {"type": "integer", "minimum": 1},
                },
                "additionalProperties": False,
            },
        ),
        MCPToolDescriptor(
            name="ragflow_retrieve_evidence",
            description="Retrieve sub-page bbox-grounded contract and policy citations from RagFlow `/v1/retrieve` with pinned `snapshot_id` and `as_of` support.",
            read_only=True,
            mutates_erp=False,
            input_schema={
                "type": "object",
                "required": ["corpus_id", "query"],
                "properties": {
                    "corpus_id": {"type": "string", "format": "uuid"},
                    "query": {"type": "string", "minLength": 2},
                    "snapshot_id": {"type": ["string", "null"], "format": "uuid"},
                    "mode": {"type": "string", "enum": ["current", "as_of"], "default": "current"},
                    "effective_date": {"type": ["string", "null"], "format": "date"},
                    "family_code": {"type": ["string", "null"]},
                    "top_k": {"type": "integer", "minimum": 1, "maximum": 20, "default": 5},
                },
                "additionalProperties": False,
            },
        ),
        MCPToolDescriptor(
            name="ragflow_compare_versions",
            description="Compare two contract or policy packages in RagFlow `/v1/compare` for structural, textual, and numeric diffs.",
            read_only=True,
            mutates_erp=False,
            input_schema={
                "type": "object",
                "required": ["corpus_id", "base_package_id", "target_package_id"],
                "properties": {
                    "corpus_id": {"type": "string", "format": "uuid"},
                    "base_package_id": {"type": "string", "format": "uuid"},
                    "target_package_id": {"type": "string", "format": "uuid"},
                },
                "additionalProperties": False,
            },
        ),
        MCPToolDescriptor(
            name="finance_compute_decimal_summary",
            description="Perform deterministic Decimal currency summation, aging, contract unit-price variance, and credit limit checks.",
            read_only=True,
            mutates_erp=False,
            input_schema={
                "type": "object",
                "required": ["playbook"],
                "properties": {
                    "playbook": {
                        "type": "string",
                        "enum": [
                            "collections_receivables",
                            "payables_contract_check",
                            "sales_policy_gate",
                        ],
                    }
                },
                "additionalProperties": False,
            },
        ),
        MCPToolDescriptor(
            name="prepare_candidate_draft",
            description="Prepare an unqueued CandidateDraft for human review in the UI. Never writes to Odoo or queues an ExecutionJob.",
            read_only=True,
            mutates_erp=False,
            input_schema={
                "type": "object",
                "required": ["action_type", "target_model", "target_id", "summary"],
                "properties": {
                    "action_type": {
                        "type": "string",
                        "enum": ["odoo.mail_activity.create", "odoo.internal_note.post"],
                    },
                    "target_model": {"type": "string"},
                    "target_id": {"type": "integer", "minimum": 1},
                    "suggested_assignee_id": {"type": ["integer", "null"]},
                    "suggested_deadline": {"type": ["string", "null"], "format": "date"},
                    "summary": {"type": "string", "minLength": 3, "maxLength": 300},
                    "citation_ids": {"type": "array", "items": {"type": "string", "format": "uuid"}},
                },
                "additionalProperties": False,
            },
        ),
    ]
