"""Deterministic Decimal-only financial calculations (zero LLM float arithmetic)."""

from __future__ import annotations

from datetime import date
from decimal import Decimal, ROUND_HALF_UP
import re
from typing import Any

from agentflow.domain.contracts import DecimalFinancialSummary, LinePriceDiscrepancy

_TWO_DEC = Decimal("0.01")
_PRICE_PATTERN = re.compile(
    r"\b([A-Z]{2,6}-\d{2,4}[A-Z]?)\b[^\n]{0,120}?(\d+(?:[.,]\d{1,2})?)\s*(TRY|EUR|USD)\b",
    re.IGNORECASE,
)
_DISCOUNT_PATTERN = re.compile(
    r"(?:maksimum|azami|max(?:imum)?)\s+(?:iskonto|discount)[^0-9%\n]{0,25}?%?\s*(\d+(?:[.,]\d{1,2})?)\s*%?",
    re.IGNORECASE,
)
_CREDIT_LIMIT_PATTERN = re.compile(
    r"(?:kredi\s+limiti|credit\s+limit)[^0-9\n]{0,25}?(\d+(?:[.,]\d{3})*(?:[.,]\d{1,2})?)\s*(TRY|EUR|USD)",
    re.IGNORECASE,
)
_PERCENT_PATTERN = re.compile(r"%\s*(\d+(?:[.,]\d+)?)|(\d+(?:[.,]\d+)?)\s*%")


def to_decimal(value: Any) -> Decimal:
    """Convert string, int, or Decimal strictly without binary float imprecision."""
    if isinstance(value, Decimal):
        return value
    if isinstance(value, int) and not isinstance(value, bool):
        return Decimal(value)
    if isinstance(value, str):
        cleaned = value.strip()
        # Handle Turkish formatted numbers like '150.000,50' vs ISO '150000.50'
        if "," in cleaned and "." in cleaned:
            if cleaned.rfind(",") > cleaned.rfind("."):
                cleaned = cleaned.replace(".", "").replace(",", ".")
            else:
                cleaned = cleaned.replace(",", "")
        elif "," in cleaned:
            cleaned = cleaned.replace(",", ".")
        return Decimal(cleaned)
    if isinstance(value, float):
        return Decimal(str(value))
    raise ValueError(f"Cannot convert {value!r} to Decimal")


def fmt_decimal(value: Decimal) -> str:
    q = value.quantize(_TWO_DEC, rounding=ROUND_HALF_UP)
    return format(q, "f")


def extract_contract_unit_prices(quotes: list[str]) -> dict[str, tuple[Decimal, str]]:
    """Deterministically extract structured `(product_code -> (unit_price, currency))` from cited contract quotes."""
    extracted: dict[str, tuple[Decimal, str]] = {}
    for quote in quotes:
        for match in _PRICE_PATTERN.finditer(quote):
            code = match.group(1).upper()
            price = to_decimal(match.group(2))
            curr = match.group(3).upper()
            extracted[code] = (price, curr)
    return extracted


def extract_policy_thresholds(quotes: list[str]) -> dict[str, Any]:
    """Extract deterministic policy max discount % or credit limit from cited policy text."""
    thresholds: dict[str, Any] = {}
    for quote in quotes:
        d_match = _DISCOUNT_PATTERN.search(quote)
        if d_match and "max_discount_pct" not in thresholds:
            thresholds["max_discount_pct"] = to_decimal(d_match.group(1))
        c_match = _CREDIT_LIMIT_PATTERN.search(quote)
        if c_match and "credit_limit" not in thresholds:
            thresholds["credit_limit"] = to_decimal(c_match.group(1))
            thresholds["credit_currency"] = c_match.group(2).upper()
    return thresholds


def extract_percentages(quote: str) -> set[Decimal]:
    return {to_decimal(before or after) for before, after in _PERCENT_PATTERN.findall(quote)}


class DeterministicFinanceCalculator:
    """Computes currency-grouped totals, overdue aging, price variances, and credit exposure."""

    def summarize_overdue_invoices(
        self,
        invoices: list[dict[str, Any]],
        *,
        reference_date: date,
    ) -> DecimalFinancialSummary:
        totals: dict[str, Decimal] = {}
        max_days = 0
        oldest_num: str | None = None
        oldest_due: date | None = None

        for inv in invoices:
            curr = str(inv.get("currency", "TRY")).upper()
            bal = to_decimal(inv.get("amount_residual", "0"))
            totals[curr] = totals.get(curr, Decimal("0")) + bal

            due_raw = inv.get("invoice_date_due")
            if due_raw:
                due_dt = date.fromisoformat(str(due_raw))
                days = max(0, (reference_date - due_dt).days)
                if days > max_days:
                    max_days = days
                if oldest_due is None or due_dt < oldest_due:
                    oldest_due = due_dt
                    oldest_num = str(inv.get("name", inv.get("id", "")))

        return DecimalFinancialSummary(
            totals_by_currency={k: fmt_decimal(v) for k, v in sorted(totals.items())},
            overdue_invoice_count=len(invoices),
            max_days_overdue=max_days,
            oldest_invoice_number=oldest_num,
            oldest_due_date=oldest_due.isoformat() if oldest_due else None,
        )

    def check_vendor_bill_discrepancies(
        self,
        bills: list[dict[str, Any]],
        *,
        po_prices_by_code: dict[str, Decimal] | None = None,
        contract_prices_by_code: dict[str, tuple[Decimal, str]] | None = None,
    ) -> DecimalFinancialSummary:
        totals: dict[str, Decimal] = {}
        discrepancies: list[LinePriceDiscrepancy] = []
        po_map = po_prices_by_code or {}
        contract_map = contract_prices_by_code or {}
        compared = 0
        unverified = 0

        for bill in bills:
            curr = str(bill.get("currency", "TRY")).upper()
            amt = to_decimal(bill.get("amount_total", bill.get("amount_residual", "0")))
            totals[curr] = totals.get(curr, Decimal("0")) + amt

            lines = bill.get("lines") or []
            if not lines:
                unverified += 1
            for line in lines:
                code = str(line.get("product_code", "")).upper()
                billed_price = to_decimal(line.get("price_unit", "0"))
                qty = to_decimal(line.get("quantity", "1"))
                ref_price: Decimal | None = None
                ref_source = ""
                if code in contract_map and contract_map[code][1] == curr:
                    ref_price = contract_map[code][0]
                    ref_source = "contract_citation"
                elif line.get("purchase_price_unit") is not None:
                    ref_price = to_decimal(line["purchase_price_unit"])
                    ref_source = "purchase_order"
                elif code in po_map:
                    ref_price = po_map[code]
                    ref_source = "purchase_order"

                if ref_price is None:
                    unverified += 1
                    continue
                compared += 1
                if billed_price != ref_price:
                    delta = billed_price - ref_price
                    overcharge = delta * qty
                    discrepancies.append(
                        LinePriceDiscrepancy(
                            product_code=code,
                            description=str(line.get("name", code)),
                            billed_unit_price=fmt_decimal(billed_price),
                            reference_unit_price=fmt_decimal(ref_price),
                            quantity=fmt_decimal(qty),
                            unit_delta=fmt_decimal(delta),
                            total_overcharge=fmt_decimal(overcharge),
                            currency=curr,
                            reference_source=ref_source,
                        )
                    )

        return DecimalFinancialSummary(
            totals_by_currency={k: fmt_decimal(v) for k, v in sorted(totals.items())},
            line_discrepancies=discrepancies,
            compared_price_lines=compared,
            unverified_price_items=unverified,
        )

    def evaluate_sales_credit_gate(
        self,
        *,
        order: dict[str, Any],
        open_invoices: list[dict[str, Any]],
        partner_credit_limit: Decimal | None = None,
        credit_limit_currency: str | None = None,
        max_policy_discount_pct: Decimal | None = None,
    ) -> DecimalFinancialSummary:
        order_curr = str(order.get("currency", "TRY")).upper()
        order_amt = to_decimal(order.get("amount_total", "0"))
        discount = order.get("discount_pct")
        discount_pct = to_decimal(discount) if discount is not None else None

        open_rec = Decimal("0")
        other_currencies: set[str] = set()
        for inv in open_invoices:
            currency = str(inv.get("currency") or "UNKNOWN").upper()
            if currency == order_curr:
                open_rec += to_decimal(inv.get("amount_residual", "0"))
            else:
                other_currencies.add(currency)

        projected = open_rec + order_amt if not other_currencies else None
        currency_mismatch = credit_limit_currency is not None and credit_limit_currency.upper() != order_curr
        exceeded: Decimal | None = None
        if partner_credit_limit is not None and projected is not None and not currency_mismatch and projected > partner_credit_limit:
            exceeded = projected - partner_credit_limit

        disc_exceeded: Decimal | None = None
        if max_policy_discount_pct is not None and discount_pct is not None and discount_pct > max_policy_discount_pct:
            disc_exceeded = discount_pct - max_policy_discount_pct

        return DecimalFinancialSummary(
            totals_by_currency={order_curr: fmt_decimal(projected)} if projected is not None else {},
            credit_comparison_incomplete=bool(other_currencies) or currency_mismatch,
            credit_limit=fmt_decimal(partner_credit_limit) if partner_credit_limit is not None else None,
            open_receivables_total=fmt_decimal(open_rec),
            order_amount=fmt_decimal(order_amt),
            projected_exposure=fmt_decimal(projected) if projected is not None else None,
            credit_exceeded_by=fmt_decimal(exceeded) if exceeded is not None else None,
            requested_discount_pct=fmt_decimal(discount_pct) if discount_pct is not None else None,
            max_policy_discount_pct=(
                fmt_decimal(max_policy_discount_pct) if max_policy_discount_pct is not None else None
            ),
            discount_exceeded_by_pct=(
                fmt_decimal(disc_exceeded) if disc_exceeded is not None else None
            ),
        )
