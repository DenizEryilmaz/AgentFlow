"""Odoo 20 JSON-2 RPC client with company isolation, Decimal parsing, PII projection, and deterministic test backend."""

from __future__ import annotations

from datetime import date
from decimal import Decimal
from html import unescape
import os
from pathlib import Path
import re
from typing import Any, Protocol

import httpx

from agentflow.core.crypto import FORBIDDEN_ERP_PII_FIELDS, project_allowed_fields, scrub_pii_text
from agentflow.domain.contracts import ErpRecordSnapshot, PrincipalBinding
from agentflow.math.finance import fmt_decimal, to_decimal
from agentflow.policy.engine import PolicyEngine, PolicyViolationError

ALLOWED_MODEL_FIELDS: dict[str, frozenset[str]] = {
    "res.partner": frozenset(
        {"id", "name", "company_id", "credit_limit", "payment_term_days", "active", "write_date"}
    ),
    "account.move": frozenset(
        {
            "id",
            "name",
            "move_type",
            "state",
            "partner_id",
            "partner_name",
            "company_id",
            "invoice_date",
            "invoice_date_due",
            "amount_total",
            "amount_residual",
            "currency",
            "origin_po",
            "lines",
            "write_date",
        }
    ),
    "purchase.order": frozenset(
        {"id", "name", "partner_id", "partner_name", "company_id", "state", "currency", "lines", "write_date"}
    ),
    "sale.order": frozenset(
        {
            "id",
            "name",
            "partner_id",
            "partner_name",
            "company_id",
            "state",
            "amount_total",
            "currency",
            "discount_pct",
            "payment_term_days",
            "write_date",
        }
    ),
    "mail.activity": frozenset(
        {"id", "res_model", "res_id", "user_id", "date_deadline", "summary", "company_id"}
    ),
    "ir.attachment": frozenset(
        {"id", "name", "mimetype", "res_model", "res_id", "company_id", "write_date"}
    ),
}

# ORM names are separate from the normalized records returned by the emulator.
LIVE_SNAPSHOT_FIELDS = {
    "res.partner": "id name company_id credit_limit active write_date",
    "account.move": "id name move_type state partner_id company_id invoice_date invoice_date_due amount_total amount_residual currency_id write_date",
    "purchase.order": "id name partner_id company_id state currency_id write_date",
    "sale.order": "id name partner_id company_id state amount_total currency_id write_date",
    "ir.attachment": "id name mimetype res_model res_id company_id write_date",
}


def _relation_id(value: Any) -> int | None:
    raw = value[0] if isinstance(value, list) and value else value
    return raw if type(raw) is int and raw > 0 else None


def _normalize_live_record(row: dict[str, Any]) -> dict[str, Any]:
    normalized = dict(row)
    partner = row.get("partner_id")
    if isinstance(partner, list) and len(partner) == 2:
        normalized["partner_name"] = partner[1]
    for field in ("partner_id", "company_id"):
        if field in normalized:
            normalized[field] = _relation_id(row[field])
    currency = row.get("currency_id")
    if isinstance(currency, list) and len(currency) == 2:
        normalized["currency"] = str(currency[1]).upper()
    return normalized


class OdooRpcError(RuntimeError):
    def __init__(self, status_code: int, code: str, detail: str) -> None:
        super().__init__(detail)
        self.status_code = status_code
        self.code = code
        self.detail = detail


class OdooBackend(Protocol):
    """Protocol separating read-only agent queries from worker-only verified mutations."""

    async def verify_identity(self, principal: PrincipalBinding, company_id: int) -> None: ...

    async def search_partners(
        self,
        principal: PrincipalBinding,
        company_id: int,
        *,
        query: str | None = None,
        partner_id: int | None = None,
    ) -> list[dict[str, Any]]: ...

    async def list_overdue_invoices(
        self,
        principal: PrincipalBinding,
        company_id: int,
        *,
        reference_date: date,
        partner_id: int | None = None,
        invoice_id: int | None = None,
        min_days_overdue: int = 0,
        currency: str | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]: ...

    async def list_vendor_bills_and_pos(
        self,
        principal: PrincipalBinding,
        company_id: int,
        *,
        partner_id: int | None = None,
        bill_id: int | None = None,
        limit: int = 50,
    ) -> tuple[list[dict[str, Any]], dict[str, Decimal]]: ...

    async def get_sales_order_context(
        self,
        principal: PrincipalBinding,
        company_id: int,
        *,
        order_id: int | None = None,
        partner_id: int | None = None,
    ) -> tuple[dict[str, Any] | None, dict[str, Any] | None, list[dict[str, Any]]]: ...

    async def list_open_activities(
        self,
        principal: PrincipalBinding,
        company_id: int,
        *,
        res_model: str,
        res_id: int,
    ) -> list[dict[str, Any]]: ...

    async def get_record_snapshot(
        self,
        principal: PrincipalBinding,
        company_id: int,
        *,
        model: str,
        res_id: int,
    ) -> ErpRecordSnapshot: ...

    async def can_read_record(
        self,
        principal: PrincipalBinding,
        company_id: int,
        *,
        model: str,
        res_id: int,
    ) -> bool: ...

    async def validate_assignee(
        self,
        principal: PrincipalBinding,
        company_id: int,
        assignee_uid: int,
    ) -> str: ...

    async def get_attachment_bytes(
        self,
        principal: PrincipalBinding,
        company_id: int,
        attachment_id: int,
    ) -> tuple[dict[str, Any], bytes]: ...

    # Worker-only execution methods (never exposed to LLM tools):
    async def execute_action(
        self,
        principal: PrincipalBinding,
        company_id: int,
        *,
        action_type: str,
        values: dict[str, Any],
        traceparent: str | None = None,
    ) -> tuple[str, int]: ...

    async def verify_action(
        self,
        principal: PrincipalBinding,
        company_id: int,
        *,
        external_model: str,
        external_id: int,
        expected_values: dict[str, Any],
    ) -> bool: ...

    def record_url(self, model: str, res_id: int) -> str: ...


class OdooJson2Client:
    """Production async Odoo 19/20 `/json/2/{model}/{method}` client with Decimal precision."""

    def __init__(
        self,
        *,
        odoo_url: str | None = None,
        odoo_public_url: str | None = None,
        database: str | None = None,
        secrets_dir: Path | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        raw_url = odoo_url or os.getenv("ODOO_URL") or "http://127.0.0.1:18069"
        self.odoo_url: str = raw_url.rstrip("/")
        raw_pub = odoo_public_url or os.getenv("ODOO_PUBLIC_URL") or self.odoo_url
        self.odoo_public_url: str = raw_pub.rstrip("/")
        self.database: str = database or os.getenv("ODOO_DATABASE") or "agentflow_erp"
        self.secrets_dir = secrets_dir or Path(os.getenv("SECRETS_DIR", ".local/keys"))
        self._transport = transport
        self._policy = PolicyEngine()

    def _resolve_api_key(self, principal: PrincipalBinding) -> str:
        env_key = os.getenv(f"ODOO_API_KEY_{principal.key_ref.upper()}")
        if env_key:
            return env_key.strip()
        if not re.fullmatch(r"[a-zA-Z0-9_-]+", principal.key_ref):
            raise OdooRpcError(403, "INVALID_KEY_REF", "Geçersiz Odoo anahtar referansı.")
        key_path = self.secrets_dir / principal.key_ref
        if not key_path.is_file():
            raise OdooRpcError(403, "MISSING_ODOO_KEY", "Kullanıcı Odoo API anahtarı bulunamadı.")
        return key_path.read_text(encoding="utf-8").strip()

    async def _call(
        self,
        principal: PrincipalBinding,
        company_id: int,
        model: str,
        method: str,
        *,
        traceparent: str | None = None,
        **payload: Any,
    ) -> Any:
        self._policy.assert_company_access(principal, company_id)
        if "fields" in payload and isinstance(payload["fields"], list):
            payload["fields"] = [
                f for f in payload["fields"] if str(f).lower() not in FORBIDDEN_ERP_PII_FIELDS
            ]
        payload["context"] = {"allowed_company_ids": [company_id]}
        headers: dict[str, str] = {
            "Authorization": f"Bearer {self._resolve_api_key(principal)}",
            "X-Odoo-Database": (
                self.database
                if principal.odoo_database == "agentflow_erp"
                else principal.odoo_database
            ),
        }
        if traceparent:
            headers["traceparent"] = traceparent
        odoo_url = self.odoo_url if principal.odoo_url == "http://127.0.0.1:18069" else principal.odoo_url.rstrip("/")
        try:
            async with httpx.AsyncClient(timeout=15.0, trust_env=False, transport=self._transport) as client:
                resp = await client.post(
                    f"{odoo_url}/json/2/{model}/{method}", headers=headers, json=payload,
                )
        except httpx.RequestError as exc:
            raise OdooRpcError(503, "ODOO_UNAVAILABLE", "Odoo bağlantısı kurulamadı veya zaman aşımına uğradı.") from exc
        if resp.status_code in (401, 403):
            raise OdooRpcError(403, "ODOO_ACCESS_DENIED", "Odoo erişimi reddetti.")
        if not resp.is_success:
            raise OdooRpcError(502, "ODOO_UPSTREAM_ERROR", f"Odoo RPC hatası ({resp.status_code}).")
        try:
            return resp.json(parse_float=Decimal)
        except ValueError as exc:
            raise OdooRpcError(502, "INVALID_ODOO_RESPONSE", "Odoo geçerli JSON döndürmedi.") from exc

    async def _read_pages(
        self,
        principal: PrincipalBinding,
        company_id: int,
        model: str,
        domain: list[Any],
        fields: list[str],
    ) -> list[dict[str, Any]]:
        results: list[dict[str, Any]] = []
        last_id = 0
        while True:
            page = await self._call(
                principal, company_id, model, "search_read",
                domain=[*domain, ["id", ">", last_id]], fields=fields, order="id asc", limit=200,
            )
            results.extend(page)
            if len(page) < 200:
                return results
            last_id = int(page[-1]["id"])

    def record_url(self, model: str, res_id: int) -> str:
        return f"{self.odoo_public_url}/odoo/m-{model}/{res_id}"

    async def verify_identity(self, principal: PrincipalBinding, company_id: int) -> None:
        ctx = await self._call(principal, company_id, "res.users", "context_get")
        if not isinstance(ctx, dict) or ctx.get("uid") != principal.odoo_uid:
            raise OdooRpcError(403, "ODOO_UID_MISMATCH", "Odoo kullanıcı kimlik eşlemesi doğrulanamadı.")

    async def search_partners(
        self,
        principal: PrincipalBinding,
        company_id: int,
        *,
        query: str | None = None,
        partner_id: int | None = None,
    ) -> list[dict[str, Any]]:
        domain: list[Any] = [["company_id", "in", [False, company_id]], ["active", "=", True]]
        if partner_id is not None:
            domain.append(["id", "=", partner_id])
        elif query:
            domain.append(["name", "ilike", query])
        rows = await self._call(
            principal,
            company_id,
            "res.partner",
            "search_read",
            domain=domain,
            fields=["id", "name", "company_id", "commercial_partner_id", "credit_limit", "write_date"],
            limit=20,
        )
        return [
            {
                **project_allowed_fields(_normalize_live_record(row), ALLOWED_MODEL_FIELDS["res.partner"]),
                "commercial_partner_id": _relation_id(row.get("commercial_partner_id")),
            }
            for row in rows
        ]

    async def list_overdue_invoices(
        self,
        principal: PrincipalBinding,
        company_id: int,
        *,
        reference_date: date,
        partner_id: int | None = None,
        invoice_id: int | None = None,
        min_days_overdue: int = 0,
        currency: str | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        domain: list[Any] = [
            ["company_id", "=", company_id],
            ["state", "=", "posted"],
            ["move_type", "=", "out_invoice"],
            ["invoice_date_due", "<", reference_date.isoformat()],
            ["amount_residual", ">", 0],
        ]
        if partner_id is not None:
            domain.append(["partner_id", "=", partner_id])
        if invoice_id is not None:
            domain.append(["id", "=", invoice_id])
        rows = await self._call(
            principal,
            company_id,
            "account.move",
            "search_read",
            domain=domain,
            fields=[
                "id",
                "name",
                "partner_id",
                "invoice_date",
                "invoice_date_due",
                "amount_total",
                "amount_residual",
                "currency_id",
                "company_id",
                "write_date",
            ],
            order="invoice_date_due asc, id asc",
            limit=limit,
        )
        out: list[dict[str, Any]] = []
        for r in rows:
            curr = r["currency_id"][1] if isinstance(r.get("currency_id"), list) else str(r.get("currency", "TRY"))
            if currency and curr.upper() != currency.upper():
                continue
            due = date.fromisoformat(str(r["invoice_date_due"]))
            days = (reference_date - due).days
            if days < min_days_overdue:
                continue
            out.append(
                {
                    "id": r["id"],
                    "name": r["name"],
                    "partner_id": r["partner_id"][0] if isinstance(r["partner_id"], list) else r["partner_id"],
                    "partner_name": r["partner_id"][1] if isinstance(r["partner_id"], list) else "",
                    "invoice_date": r.get("invoice_date") or str(r["invoice_date_due"]),
                    "invoice_date_due": str(r["invoice_date_due"]),
                    "days_overdue": days,
                    "amount_total": fmt_decimal(to_decimal(r.get("amount_total", r["amount_residual"]))),
                    "amount_residual": fmt_decimal(to_decimal(r["amount_residual"])),
                    "currency": curr,
                    "company_id": company_id,
                    "write_date": str(r["write_date"]),
                }
            )
        return out

    async def list_vendor_bills_and_pos(
        self,
        principal: PrincipalBinding,
        company_id: int,
        *,
        partner_id: int | None = None,
        bill_id: int | None = None,
        limit: int = 50,
    ) -> tuple[list[dict[str, Any]], dict[str, Decimal]]:
        domain: list[Any] = [
            ["company_id", "=", company_id], ["move_type", "=", "in_invoice"], ["state", "=", "posted"],
        ]
        if partner_id is not None:
            domain.append(["partner_id", "=", partner_id])
        if bill_id is not None:
            domain.append(["id", "=", bill_id])
        rows = await self._call(
            principal,
            company_id,
            "account.move",
            "search_read",
            domain=domain,
            fields=["id", "name", "partner_id", "invoice_date", "amount_total", "currency_id", "write_date"],
            order="id asc",
            limit=limit,
        )
        bills = {
            row["id"]: project_allowed_fields(_normalize_live_record(row), ALLOWED_MODEL_FIELDS["account.move"])
            for row in rows
        }
        if not bills:
            return [], {}

        lines = await self._read_pages(
            principal, company_id, "account.move.line",
            [["move_id", "in", list(bills)], ["display_type", "=", "product"]],
            ["id", "move_id", "product_id", "name", "price_unit", "quantity", "product_uom_id", "purchase_line_id"],
        )
        product_ids = sorted({pid for line in lines if (pid := _relation_id(line.get("product_id")))})
        po_ids = sorted({pid for line in lines if (pid := _relation_id(line.get("purchase_line_id")))})
        products = await self._read_pages(
            principal, company_id, "product.product", [["id", "in", product_ids]], ["id", "default_code"],
        ) if product_ids else []
        po_by_id: dict[int, dict[str, Any]] = {}
        po_uom = "uom_id"
        if po_ids:
            po_fields = await self._call(
                principal, company_id, "purchase.order.line", "fields_get", attributes=["type"],
            )
            if "uom_id" not in po_fields:
                po_uom = "product_uom_id"
            po_lines = await self._read_pages(
                principal, company_id, "purchase.order.line",
                [["id", "in", po_ids], ["company_id", "=", company_id]],
                ["id", "product_id", "price_unit", "currency_id", po_uom],
            )
            po_by_id = {row["id"]: row for row in po_lines}
        codes = {row["id"]: row.get("default_code") for row in products}
        for bill in bills.values():
            bill["lines"] = []
        for line in lines:
            move_id = _relation_id(line.get("move_id"))
            if move_id is None or move_id not in bills:
                continue
            normalized_line = {
                "product_code": codes.get(_relation_id(line.get("product_id")) or 0) or "",
                "name": scrub_pii_text(str(line.get("name") or "")),
                "price_unit": line["price_unit"], "quantity": line["quantity"],
            }
            po_line = po_by_id.get(_relation_id(line.get("purchase_line_id")) or 0)
            if po_line and bills[move_id].get("currency") and (
                _relation_id(po_line.get(po_uom)) is not None
                and _relation_id(po_line.get(po_uom)) == _relation_id(line.get("product_uom_id"))
                and _relation_id(po_line.get("product_id")) == _relation_id(line.get("product_id"))
                and _normalize_live_record(po_line).get("currency") == bills[move_id].get("currency")
            ):
                normalized_line["purchase_price_unit"] = po_line["price_unit"]
            bills[move_id]["lines"].append(normalized_line)
        return list(bills.values()), {}

    async def get_sales_order_context(
        self,
        principal: PrincipalBinding,
        company_id: int,
        *,
        order_id: int | None = None,
        partner_id: int | None = None,
    ) -> tuple[dict[str, Any] | None, dict[str, Any] | None, list[dict[str, Any]]]:
        domain: list[Any] = [["company_id", "=", company_id]]
        if order_id is not None:
            domain.append(["id", "=", order_id])
        if partner_id is not None:
            domain.append(["partner_id", "=", partner_id])
        orders = await self._call(
            principal,
            company_id,
            "sale.order",
            "search_read",
            domain=domain,
            fields=["id", "name", "partner_id", "amount_total", "currency_id", "state", "write_date"],
            limit=1,
        )
        if not orders:
            return None, None, []
        order = _normalize_live_record(orders[0])
        pid = order["partner_id"]
        lines = await self._read_pages(
            principal, company_id, "sale.order.line",
            [["order_id", "=", order["id"]], ["display_type", "=", False]], ["id", "discount"],
        )
        if lines:
            order["discount_pct"] = max(to_decimal(line["discount"]) for line in lines)
        partners = await self.search_partners(principal, company_id, partner_id=pid)
        commercial_id = partners[0].get("commercial_partner_id") or pid if partners else pid
        if partners:
            company = await self._call(principal, company_id, "res.company", "read", ids=[company_id], fields=["currency_id"])
            if company:
                partners[0]["credit_currency"] = _normalize_live_record(company[0]).get("currency")
        invs = await self._read_pages(
            principal, company_id, "account.move",
            [["company_id", "=", company_id], ["state", "=", "posted"], ["move_type", "=", "out_invoice"],
             ["commercial_partner_id", "=", commercial_id], ["amount_residual", ">", 0]],
            ["id", "currency_id", "amount_residual"],
        )
        return order, (partners[0] if partners else None), [_normalize_live_record(row) for row in invs]

    async def list_open_activities(
        self,
        principal: PrincipalBinding,
        company_id: int,
        *,
        res_model: str,
        res_id: int,
    ) -> list[dict[str, Any]]:
        rows = await self._call(
            principal,
            company_id,
            "mail.activity",
            "search_read",
            domain=[["res_model", "=", res_model], ["res_id", "=", res_id]],
            fields=["id", "res_model", "res_id", "user_id", "date_deadline", "summary"],
            limit=20,
        )
        return [project_allowed_fields(r, ALLOWED_MODEL_FIELDS["mail.activity"]) for r in rows]

    async def get_record_snapshot(
        self,
        principal: PrincipalBinding,
        company_id: int,
        *,
        model: str,
        res_id: int,
    ) -> ErpRecordSnapshot:
        fields = LIVE_SNAPSHOT_FIELDS.get(model)
        if fields is None:
            raise OdooRpcError(422, "UNSUPPORTED_ODOO_MODEL", "Bu Odoo modeli desteklenmiyor.")
        company_domain = ["company_id", "in", [False, company_id]] if model in ("res.partner", "ir.attachment") else ["company_id", "=", company_id]
        rows = await self._call(
            principal,
            company_id,
            model,
            "search_read",
            domain=[["id", "=", res_id], company_domain],
            fields=fields.split(),
            limit=1,
        )
        if not rows:
            raise OdooRpcError(404, "ODOO_RECORD_NOT_FOUND", f"Odoo kaydı bulunamadı veya erişilemiyor ({model}#{res_id}).")
        projected = project_allowed_fields(_normalize_live_record(rows[0]), ALLOWED_MODEL_FIELDS[model])
        return ErpRecordSnapshot(
            model=model,
            res_id=res_id,
            company_id=company_id,
            display_name=str(projected.get("name", f"{model}#{res_id}")),
            write_date=str(projected.get("write_date", "")),
            fields=projected,
            odoo_url=self.record_url(model, res_id),
        )

    async def can_read_record(
        self,
        principal: PrincipalBinding,
        company_id: int,
        *,
        model: str,
        res_id: int,
    ) -> bool:
        try:
            await self.get_record_snapshot(principal, company_id, model=model, res_id=res_id)
            return True
        except OdooRpcError as exc:
            if exc.status_code not in (403, 404, 422):
                raise
            return False
        except PolicyViolationError:
            return False

    async def validate_assignee(
        self,
        principal: PrincipalBinding,
        company_id: int,
        assignee_uid: int,
    ) -> str:
        rows = await self._call(
            principal,
            company_id,
            "res.users",
            "search_read",
            domain=[
                ["id", "=", assignee_uid],
                ["share", "=", False],
                ["active", "=", True],
                ["company_ids", "in", [company_id]],
            ],
            fields=["id", "name"],
            limit=1,
        )
        if not rows:
            raise OdooRpcError(409, "INVALID_ASSIGNEE", "Seçilen sorumlu bu şirkette aktif bir kullanıcı değil.")
        return str(rows[0]["name"])

    async def get_attachment_bytes(
        self,
        principal: PrincipalBinding,
        company_id: int,
        attachment_id: int,
    ) -> tuple[dict[str, Any], bytes]:
        import base64

        rows = await self._call(
            principal,
            company_id,
            "ir.attachment",
            "search_read",
            domain=[["id", "=", attachment_id], ["company_id", "in", [False, company_id]]],
            fields=["id", "name", "mimetype", "res_model", "res_id", "company_id", "datas", "write_date"],
            limit=1,
        )
        if not rows:
            raise OdooRpcError(404, "ATTACHMENT_NOT_FOUND", "Odoo ek dosyası bulunamadı veya yetki dışı.")
        row = rows[0]
        raw_bytes = base64.b64decode(str(row.get("datas", "")))
        meta = project_allowed_fields(row, ALLOWED_MODEL_FIELDS["ir.attachment"])
        return meta, raw_bytes

    async def execute_action(
        self,
        principal: PrincipalBinding,
        company_id: int,
        *,
        action_type: str,
        values: dict[str, Any],
        traceparent: str | None = None,
    ) -> tuple[str, int]:
        await self.verify_identity(principal, company_id)
        if action_type == "odoo.mail_activity.create":
            models = await self._call(
                principal,
                company_id,
                "ir.model",
                "search_read",
                domain=[["model", "=", values["res_model"]]],
                fields=["id"],
                limit=1,
            )
            types = await self._call(
                principal,
                company_id,
                "mail.activity.type",
                "search_read",
                domain=[["res_model", "in", [False, values["res_model"]]]],
                fields=["id"],
                order="id asc",
                limit=1,
            )
            if not models or not types:
                raise OdooRpcError(409, "ACTIVITY_TYPE_MISSING", "Odoo aktivite tipi yapılandırılmamış.")
            payload = {
                "res_model_id": models[0]["id"],
                "res_id": values["res_id"],
                "activity_type_id": types[0]["id"],
                "user_id": values["user_id"],
                "date_deadline": values["date_deadline"],
                "summary": values["summary"],
            }
            ids = await self._call(
                principal,
                company_id,
                "mail.activity",
                "create",
                traceparent=traceparent,
                vals_list=[payload],
            )
            if not isinstance(ids, list) or len(ids) != 1 or not isinstance(ids[0], int):
                raise OdooRpcError(502, "INVALID_CREATE_RESPONSE", "Odoo create yanıtı beklenmeyen biçimde.")
            return "mail.activity", ids[0]

        if action_type == "odoo.internal_note.post":
            msg_ids = await self._call(
                principal,
                company_id,
                values["res_model"],
                "message_post",
                traceparent=traceparent,
                ids=[values["res_id"]], body=values["body"], message_type="comment",
                subtype_xmlid="mail.mt_note",
            )
            message_id = _relation_id(msg_ids) if not isinstance(msg_ids, list) or len(msg_ids) == 1 else None
            if message_id is None:
                raise OdooRpcError(502, "INVALID_CREATE_RESPONSE", "Odoo internal note yanıtı geçersiz.")
            return "mail.message", message_id

        raise OdooRpcError(403, "UNSUPPORTED_ACTION_TYPE", f"Desteklenmeyen aksiyon tipi: {action_type}")

    async def verify_action(
        self,
        principal: PrincipalBinding,
        company_id: int,
        *,
        external_model: str,
        external_id: int,
        expected_values: dict[str, Any],
    ) -> bool:
        if external_model == "mail.activity":
            rows = await self._call(
                principal,
                company_id,
                "mail.activity",
                "read",
                ids=[external_id],
                fields=["res_model", "res_id", "user_id", "date_deadline", "summary"],
            )
            if len(rows) != 1:
                return False
            row = rows[0]
            uid = row["user_id"][0] if isinstance(row.get("user_id"), list) else row.get("user_id")
            return (
                row.get("res_model") == expected_values.get("res_model")
                and row.get("res_id") == expected_values.get("res_id")
                and uid == expected_values.get("user_id")
                and str(row.get("date_deadline")) == str(expected_values.get("date_deadline"))
                and str(row.get("summary")) == str(expected_values.get("summary"))
            )
        if external_model == "mail.message":
            rows = await self._call(
                principal,
                company_id,
                "mail.message",
                "read",
                ids=[external_id],
                fields=["model", "res_id", "body"],
            )
            if len(rows) != 1:
                return False
            row = rows[0]
            return (
                row.get("model") == expected_values.get("res_model")
                and row.get("res_id") == expected_values.get("res_id")
                and expected_values.get("body", "") in unescape(str(row.get("body", "")))
            )
        return False


class InMemoryOdooBackend:
    """Deterministic multi-company Odoo Community 20 emulator for development, CI, and trajectory evals."""

    def __init__(self, public_url: str = "http://127.0.0.1:18069") -> None:
        self.public_url = public_url.rstrip("/")
        self._policy = PolicyEngine()
        self.next_activity_id = 900
        self.next_message_id = 700
        # Fault injection knobs for durable worker tests:
        self.fail_next_execute_with: Exception | None = None
        self.fail_next_verify_count: int = 0

        self.users: dict[int, dict[str, Any]] = {
            11: {"id": 11, "name": "Ayşe Yılmaz", "companies": [1], "active": True},
            12: {"id": 12, "name": "Deniz Kaya", "companies": [1], "active": True},
            21: {"id": 21, "name": "Cem Demir", "companies": [2], "active": True},
        }
        self.partners: dict[int, dict[str, Any]] = {
            101: {
                "id": 101,
                "name": "Anadolu Metal A.Ş.",
                "company_id": 1,
                "credit_limit": "250000.00",
                "payment_term_days": 30,
                "iban": "TR330006100519786457841326",  # Must be stripped by PII filter!
                "vat": "1234567890",  # Must be stripped by PII filter!
                "phone": "+90 532 555 11 22",  # Must be stripped by PII filter!
                "active": True,
                "write_date": "2026-12-01T09:00:00Z",
            },
            102: {
                "id": 102,
                "name": "Anadolu Metal Sanayi Ltd.",
                "company_id": 1,
                "credit_limit": "80000.00",
                "payment_term_days": 15,
                "iban": "TR110006100519786457849999",
                "active": True,
                "write_date": "2026-12-01T09:05:00Z",
            },
            103: {
                "id": 103,
                "name": "Kuzey Rulman Tedarik A.Ş.",
                "company_id": 1,
                "credit_limit": "0.00",
                "payment_term_days": 45,
                "active": True,
                "write_date": "2026-12-02T10:00:00Z",
            },
            104: {
                "id": 104,
                "name": "Marmara Lojistik A.Ş.",
                "company_id": 1,
                "credit_limit": "200000.00",
                "payment_term_days": 30,
                "active": True,
                "write_date": "2026-12-02T11:00:00Z",
            },
            201: {
                "id": 201,
                "name": "Ege Kimya A.Ş.",
                "company_id": 2,
                "credit_limit": "500000.00",
                "payment_term_days": 60,
                "active": True,
                "write_date": "2026-12-01T08:00:00Z",
            },
        }
        self.moves: dict[int, dict[str, Any]] = {
            501: {
                "id": 501,
                "name": "INV/2026/0501",
                "move_type": "out_invoice",
                "state": "posted",
                "partner_id": 101,
                "partner_name": "Anadolu Metal A.Ş.",
                "company_id": 1,
                "invoice_date": "2026-09-15",
                "invoice_date_due": "2026-10-15",
                "amount_total": "145000.50",
                "amount_residual": "145000.50",
                "currency": "TRY",
                "iban": "TR330006100519786457841326",
                "write_date": "2026-10-15T12:00:00Z",
            },
            502: {
                "id": 502,
                "name": "INV/2026/0502",
                "move_type": "out_invoice",
                "state": "posted",
                "partner_id": 101,
                "partner_name": "Anadolu Metal A.Ş.",
                "company_id": 1,
                "invoice_date": "2026-10-20",
                "invoice_date_due": "2026-11-20",
                "amount_total": "12400.25",
                "amount_residual": "12400.25",
                "currency": "EUR",
                "write_date": "2026-11-20T12:00:00Z",
            },
            503: {
                "id": 503,
                "name": "INV/2026/0503",
                "move_type": "out_invoice",
                "state": "posted",
                "partner_id": 104,
                "partner_name": "Marmara Lojistik A.Ş.",
                "company_id": 1,
                "invoice_date": "2026-10-01",
                "invoice_date_due": "2026-11-01",
                "amount_total": "160000.00",
                "amount_residual": "160000.00",
                "currency": "TRY",
                "write_date": "2026-11-01T14:00:00Z",
            },
            601: {
                "id": 601,
                "name": "BILL/2026/0601",
                "move_type": "in_invoice",
                "state": "posted",
                "partner_id": 103,
                "partner_name": "Kuzey Rulman Tedarik A.Ş.",
                "company_id": 1,
                "invoice_date": "2026-11-28",
                "invoice_date_due": "2026-12-28",
                "amount_total": "14800.00",
                "amount_residual": "14800.00",
                "currency": "EUR",
                "origin_po": "PO/2026/0301",
                "lines": [
                    {
                        "product_code": "AX-200A",
                        "name": "Endüstriyel Rulman AX-200A",
                        "quantity": "10",
                        "price_unit": "1480.00",
                    }
                ],
                "write_date": "2026-11-28T16:30:00Z",
            },
            701: {
                "id": 701,
                "name": "INV/C2/0701",
                "move_type": "out_invoice",
                "state": "posted",
                "partner_id": 201,
                "partner_name": "Ege Kimya A.Ş.",
                "company_id": 2,
                "invoice_date": "2026-10-01",
                "invoice_date_due": "2026-11-01",
                "amount_total": "320000.00",
                "amount_residual": "320000.00",
                "currency": "TRY",
                "write_date": "2026-11-01T09:00:00Z",
            },
        }
        self.purchase_orders: dict[int, dict[str, Any]] = {
            301: {
                "id": 301,
                "name": "PO/2026/0301",
                "partner_id": 103,
                "partner_name": "Kuzey Rulman Tedarik A.Ş.",
                "company_id": 1,
                "state": "purchase",
                "currency": "EUR",
                "lines": [
                    {
                        "product_code": "AX-200A",
                        "name": "Endüstriyel Rulman AX-200A",
                        "quantity": "10",
                        "price_unit": "1250.00",
                    }
                ],
                "write_date": "2026-11-15T10:00:00Z",
            }
        }
        self.sales_orders: dict[int, dict[str, Any]] = {
            401: {
                "id": 401,
                "name": "SO/2026/0401",
                "partner_id": 104,
                "partner_name": "Marmara Lojistik A.Ş.",
                "company_id": 1,
                "state": "draft",
                "amount_total": "95000.00",
                "currency": "TRY",
                "discount_pct": "14.50",
                "payment_term_days": 45,
                "write_date": "2026-12-05T15:00:00Z",
            }
        }
        self.activities: dict[int, dict[str, Any]] = {}
        self.messages: dict[int, dict[str, Any]] = {}
        self.attachments: dict[int, tuple[dict[str, Any], bytes]] = {}

    def register_attachment(
        self,
        *,
        attachment_id: int,
        name: str,
        company_id: int,
        res_model: str,
        res_id: int,
        content: bytes,
        mimetype: str = "application/pdf",
    ) -> None:
        self.attachments[attachment_id] = (
            {
                "id": attachment_id,
                "name": name,
                "mimetype": mimetype,
                "res_model": res_model,
                "res_id": res_id,
                "company_id": company_id,
                "write_date": "2026-12-06T10:00:00Z",
            },
            content,
        )

    def delete_attachment(self, attachment_id: int) -> None:
        self.attachments.pop(attachment_id, None)

    def mutate_invoice_balance_externally(
        self,
        invoice_id: int,
        new_residual: str,
        new_write_date: str = "2026-12-07T22:55:00Z",
    ) -> None:
        inv = self.moves[invoice_id]
        inv["amount_residual"] = new_residual
        inv["write_date"] = new_write_date
        if to_decimal(new_residual) == Decimal("0"):
            inv["state"] = "paid"

    def record_url(self, model: str, res_id: int) -> str:
        return f"{self.public_url}/odoo/m-{model}/{res_id}"

    async def verify_identity(self, principal: PrincipalBinding, company_id: int) -> None:
        self._policy.assert_company_access(principal, company_id)
        user = self.users.get(principal.odoo_uid)
        if not user or not user.get("active") or company_id not in user.get("companies", []):
            raise OdooRpcError(403, "ODOO_UID_MISMATCH", "Odoo kullanıcı kimliği doğrulanamadı.")

    async def search_partners(
        self,
        principal: PrincipalBinding,
        company_id: int,
        *,
        query: str | None = None,
        partner_id: int | None = None,
    ) -> list[dict[str, Any]]:
        await self.verify_identity(principal, company_id)
        results: list[dict[str, Any]] = []
        q_norm = (query or "").strip().lower()
        for p in self.partners.values():
            if p["company_id"] != company_id or not p.get("active", True):
                continue
            if partner_id is not None and p["id"] != partner_id:
                continue
            if q_norm and q_norm not in p["name"].lower():
                continue
            results.append(project_allowed_fields(p, ALLOWED_MODEL_FIELDS["res.partner"]))
        return sorted(results, key=lambda r: int(r["id"]))

    async def list_overdue_invoices(
        self,
        principal: PrincipalBinding,
        company_id: int,
        *,
        reference_date: date,
        partner_id: int | None = None,
        invoice_id: int | None = None,
        min_days_overdue: int = 0,
        currency: str | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        await self.verify_identity(principal, company_id)
        out: list[dict[str, Any]] = []
        for inv in self.moves.values():
            if (
                inv["company_id"] != company_id
                or inv["move_type"] != "out_invoice"
                or inv["state"] != "posted"
            ):
                continue
            if partner_id is not None and inv["partner_id"] != partner_id:
                continue
            if invoice_id is not None and inv["id"] != invoice_id:
                continue
            if currency and inv["currency"].upper() != currency.upper():
                continue
            if to_decimal(inv["amount_residual"]) <= Decimal("0"):
                continue
            due = date.fromisoformat(inv["invoice_date_due"])
            if due >= reference_date:
                continue
            days = (reference_date - due).days
            if days < min_days_overdue:
                continue
            projected = project_allowed_fields(inv, ALLOWED_MODEL_FIELDS["account.move"])
            projected["days_overdue"] = days
            out.append(projected)
        out.sort(key=lambda r: (str(r["invoice_date_due"]), int(r["id"])))
        return out[:limit]

    async def list_vendor_bills_and_pos(
        self,
        principal: PrincipalBinding,
        company_id: int,
        *,
        partner_id: int | None = None,
        bill_id: int | None = None,
        limit: int = 50,
    ) -> tuple[list[dict[str, Any]], dict[str, Decimal]]:
        await self.verify_identity(principal, company_id)
        bills: list[dict[str, Any]] = []
        po_prices: dict[str, Decimal] = {}
        for bill in self.moves.values():
            if bill["company_id"] != company_id or bill["move_type"] != "in_invoice":
                continue
            if partner_id is not None and bill["partner_id"] != partner_id:
                continue
            if bill_id is not None and bill["id"] != bill_id:
                continue
            bills.append(project_allowed_fields(bill, ALLOWED_MODEL_FIELDS["account.move"]))

        for po in self.purchase_orders.values():
            if po["company_id"] != company_id:
                continue
            if partner_id is not None and po["partner_id"] != partner_id:
                continue
            for line in po.get("lines", []):
                po_prices[str(line["product_code"]).upper()] = to_decimal(line["price_unit"])

        return bills[:limit], po_prices

    async def get_sales_order_context(
        self,
        principal: PrincipalBinding,
        company_id: int,
        *,
        order_id: int | None = None,
        partner_id: int | None = None,
    ) -> tuple[dict[str, Any] | None, dict[str, Any] | None, list[dict[str, Any]]]:
        await self.verify_identity(principal, company_id)
        selected: dict[str, Any] | None = None
        for so in self.sales_orders.values():
            if so["company_id"] != company_id:
                continue
            if order_id is not None and so["id"] != order_id:
                continue
            if partner_id is not None and so["partner_id"] != partner_id:
                continue
            selected = project_allowed_fields(so, ALLOWED_MODEL_FIELDS["sale.order"])
            break
        if selected is None:
            return None, None, []
        pid = int(selected["partner_id"])
        partners = await self.search_partners(principal, company_id, partner_id=pid)
        invs = [
            project_allowed_fields(inv, ALLOWED_MODEL_FIELDS["account.move"])
            for inv in self.moves.values()
            if inv["company_id"] == company_id and inv["partner_id"] == pid
            and inv["move_type"] == "out_invoice" and inv["state"] == "posted"
            and to_decimal(inv["amount_residual"]) > 0
        ]
        return selected, (partners[0] if partners else None), invs

    async def list_open_activities(
        self,
        principal: PrincipalBinding,
        company_id: int,
        *,
        res_model: str,
        res_id: int,
    ) -> list[dict[str, Any]]:
        await self.verify_identity(principal, company_id)
        out: list[dict[str, Any]] = []
        for act in self.activities.values():
            if (
                act["company_id"] == company_id
                and act["res_model"] == res_model
                and act["res_id"] == res_id
            ):
                out.append(project_allowed_fields(act, ALLOWED_MODEL_FIELDS["mail.activity"]))
        return out

    async def get_record_snapshot(
        self,
        principal: PrincipalBinding,
        company_id: int,
        *,
        model: str,
        res_id: int,
    ) -> ErpRecordSnapshot:
        await self.verify_identity(principal, company_id)
        store_map: dict[str, dict[int, dict[str, Any]]] = {
            "account.move": self.moves,
            "purchase.order": self.purchase_orders,
            "sale.order": self.sales_orders,
            "res.partner": self.partners,
        }
        table = store_map.get(model)
        if table is None or res_id not in table:
            raise OdooRpcError(404, "ODOO_RECORD_NOT_FOUND", f"Kayıt bulunamadı: {model}#{res_id}")
        rec = table[res_id]
        if rec["company_id"] != company_id:
            raise OdooRpcError(403, "ODOO_COMPANY_FORBIDDEN", "Farklı şirketin kaydına erişim reddedildi.")
        allowed = ALLOWED_MODEL_FIELDS.get(model, frozenset({"id", "name", "company_id", "write_date"}))
        projected = project_allowed_fields(rec, allowed)
        return ErpRecordSnapshot(
            model=model,
            res_id=res_id,
            company_id=company_id,
            display_name=str(projected.get("name", f"{model}#{res_id}")),
            write_date=str(projected.get("write_date", "")),
            fields=projected,
            odoo_url=self.record_url(model, res_id),
        )

    async def can_read_record(
        self,
        principal: PrincipalBinding,
        company_id: int,
        *,
        model: str,
        res_id: int,
    ) -> bool:
        try:
            if model == "ir.attachment":
                await self.verify_identity(principal, company_id)
                att = self.attachments.get(res_id)
                return att is not None and att[0]["company_id"] == company_id
            await self.get_record_snapshot(principal, company_id, model=model, res_id=res_id)
            return True
        except (OdooRpcError, PolicyViolationError):
            return False

    async def validate_assignee(
        self,
        principal: PrincipalBinding,
        company_id: int,
        assignee_uid: int,
    ) -> str:
        await self.verify_identity(principal, company_id)
        user = self.users.get(assignee_uid)
        if not user or not user.get("active") or company_id not in user.get("companies", []):
            raise OdooRpcError(409, "INVALID_ASSIGNEE", "Seçilen sorumlu bu şirkette aktif değil.")
        return str(user["name"])

    async def get_attachment_bytes(
        self,
        principal: PrincipalBinding,
        company_id: int,
        attachment_id: int,
    ) -> tuple[dict[str, Any], bytes]:
        await self.verify_identity(principal, company_id)
        item = self.attachments.get(attachment_id)
        if item is None or item[0]["company_id"] != company_id:
            raise OdooRpcError(404, "ATTACHMENT_NOT_FOUND", "Odoo eki bulunamadı veya erişim yetkisi yok.")
        return project_allowed_fields(item[0], ALLOWED_MODEL_FIELDS["ir.attachment"]), item[1]

    async def execute_action(
        self,
        principal: PrincipalBinding,
        company_id: int,
        *,
        action_type: str,
        values: dict[str, Any],
        traceparent: str | None = None,
    ) -> tuple[str, int]:
        await self.verify_identity(principal, company_id)
        if self.fail_next_execute_with is not None:
            exc = self.fail_next_execute_with
            self.fail_next_execute_with = None
            raise exc

        if action_type == "odoo.mail_activity.create":
            self.next_activity_id += 1
            aid = self.next_activity_id
            self.activities[aid] = {
                "id": aid,
                "company_id": company_id,
                "res_model": str(values["res_model"]),
                "res_id": int(values["res_id"]),
                "user_id": int(values["user_id"]),
                "date_deadline": str(values["date_deadline"]),
                "summary": scrub_pii_text(str(values["summary"])),
                "created_by_uid": principal.odoo_uid,
            }
            return "mail.activity", aid

        if action_type == "odoo.internal_note.post":
            self.next_message_id += 1
            mid = self.next_message_id
            self.messages[mid] = {
                "id": mid,
                "company_id": company_id,
                "model": str(values["res_model"]),
                "res_id": int(values["res_id"]),
                "body": scrub_pii_text(str(values["body"])),
                "author_uid": principal.odoo_uid,
            }
            return "mail.message", mid

        raise OdooRpcError(403, "UNSUPPORTED_ACTION_TYPE", f"Desteklenmeyen aksiyon: {action_type}")

    async def verify_action(
        self,
        principal: PrincipalBinding,
        company_id: int,
        *,
        external_model: str,
        external_id: int,
        expected_values: dict[str, Any],
    ) -> bool:
        await self.verify_identity(principal, company_id)
        if self.fail_next_verify_count > 0:
            self.fail_next_verify_count -= 1
            raise OdooRpcError(502, "TRANSIENT_VERIFY_TIMEOUT", "Doğrulama okuması geçici zaman aşımı.")

        if external_model == "mail.activity":
            act = self.activities.get(external_id)
            if not act or act["company_id"] != company_id:
                return False
            return (
                act["res_model"] == expected_values.get("res_model")
                and act["res_id"] == int(expected_values["res_id"])
                and act["user_id"] == int(expected_values["user_id"])
                and act["date_deadline"] == str(expected_values["date_deadline"])
                and act["summary"] == scrub_pii_text(str(expected_values["summary"]))
            )
        if external_model == "mail.message":
            msg = self.messages.get(external_id)
            if not msg or msg["company_id"] != company_id:
                return False
            return (
                msg["model"] == expected_values.get("res_model")
                and msg["res_id"] == int(expected_values["res_id"])
                and msg["body"] == scrub_pii_text(str(expected_values["body"]))
            )
        return False
