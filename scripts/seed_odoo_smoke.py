"""Seed 30 deterministic, synthetic payable cases in agentflow_smoke only."""

from datetime import datetime, timedelta
from decimal import Decimal
import json

from odoo import Command, fields

if env.cr.dbname != "agentflow_smoke":
    raise RuntimeError("Use the disposable agentflow_smoke database.")

company = env.company
if not company.chart_template:
    company.country_id = env.ref("base.us")
    env["account.chart.template"].try_loading("us", company)

group_xmlids = (
    "base.group_user", "account.group_account_manager", "purchase.group_purchase_manager",
    "sales_team.group_sale_manager",
)
groups = Command.set([env.ref(xmlid).id for xmlid in group_xmlids])
users = env["res.users"]
actors = {}
for role in ("maker", "checker"):
    login = f"agentflow-smoke-{role}"
    user = users.search([("login", "=", login)], limit=1)
    if not user:
        user = users.create({
            "name": f"AgentFlow Smoke {role.title()}", "login": login,
            "company_id": company.id, "company_ids": [Command.set([company.id])],
            "group_ids": [groups],
        })
    key = env["res.users.apikeys"].with_user(user)._generate(
        "rpc", "AgentFlow local smoke", datetime.now() + timedelta(hours=2),
    )
    actors[role] = {"uid": user.id, "key": key}

partners = env["res.partner"]
vendor_ids = []
for index in range(6):
    name = f"AgentFlow Synthetic Vendor {index + 1:02d}"
    partner = partners.search([("name", "=", name), ("company_id", "=", False)], limit=1)
    if not partner:
        partner = partners.create({"name": name, "company_id": False, "supplier_rank": 1})
    vendor_ids.append(partner.id)

# Each case creates one posted vendor bill. Values are synthetic and deliberately
# include exact matches, positive/negative variances, multiple lines and missing PO links.
specs = []
for index, (quantity, reference, currency) in enumerate([
    (1, "10.00", "USD"), (2, "12.50", "USD"), (3, "19.95", "EUR"),
    (4, "25.00", "USD"), (5, "33.33", "EUR"), (10, "0.75", "USD"),
], start=1):
    specs.append({"name": f"exact_{index:02d}", "currency": currency,
                  "lines": [{"quantity": quantity, "reference": reference, "billed": reference}]})

for index, (quantity, reference, delta, currency) in enumerate([
    (1, "8.00", "0.01", "USD"), (2, "12.50", "2.50", "EUR"),
    (3, "19.95", "5.05", "USD"), (4, "25.00", "10.00", "EUR"),
    (5, "33.33", "0.67", "USD"), (6, "40.00", "3.25", "EUR"),
    (7, "55.55", "4.45", "USD"), (8, "75.00", "0.50", "EUR"),
    (9, "100.00", "12.34", "USD"), (12, "0.99", "0.01", "EUR"),
], start=1):
    specs.append({"name": f"overcharge_{index:02d}", "currency": currency,
                  "lines": [{"quantity": quantity, "reference": reference,
                             "billed": str(Decimal(reference) + Decimal(delta))}]})

for index, (quantity, reference, delta, currency) in enumerate([
    (1, "10.00", "0.01", "EUR"), (2, "12.50", "2.50", "USD"),
    (3, "19.95", "5.05", "EUR"), (4, "25.00", "10.00", "USD"),
    (5, "33.33", "0.67", "EUR"), (8, "75.00", "0.50", "USD"),
], start=1):
    specs.append({"name": f"undercharge_{index:02d}", "currency": currency,
                  "lines": [{"quantity": quantity, "reference": reference,
                             "billed": str(Decimal(reference) - Decimal(delta))}]})

multi_line_specs = [
    [(2, "10.00", "12.00"), (1, "50.00", "50.00")],
    [(3, "5.25", "4.25"), (4, "8.10", "9.10")],
    [(1, "99.99", "100.00"), (7, "0.75", "0.80"), (2, "12.00", "12.00")],
    [(5, "18.40", "16.40"), (2, "42.00", "43.00")],
    [(6, "7.77", "8.77"), (3, "11.11", "10.11")],
    [(2, "1.25", "1.25"), (9, "2.50", "2.75")],
]
for index, values in enumerate(multi_line_specs, start=1):
    specs.append({"name": f"multi_line_{index:02d}", "currency": "USD" if index % 2 else "EUR",
                  "lines": [{"quantity": q, "reference": ref, "billed": billed}
                            for q, ref, billed in values]})

for index, (quantity, billed, currency) in enumerate([
    (2, "14.25", "USD"), (5, "88.80", "EUR"),
], start=1):
    specs.append({"name": f"missing_po_{index:02d}", "currency": currency,
                  "lines": [{"quantity": quantity, "reference": None, "billed": billed}]})

if len(specs) != 30:
    raise AssertionError(f"Expected 30 scenarios, got {len(specs)}")

products = env["product.product"]
orders = env["purchase.order"]
moves = env["account.move"]
fixture_scenarios = []
for index, spec in enumerate(specs, start=1):
    currency = env["res.currency"].with_context(active_test=False).search(
        [("name", "=", spec["currency"])], limit=1,
    )
    if not currency:
        raise RuntimeError(f"Required Odoo currency is unavailable: {spec['currency']}")
    if not currency.active:
        currency.active = True
    partner = partners.browse(vendor_ids[(index - 1) % len(vendor_ids)])
    product_rows = []
    for line_index, line in enumerate(spec["lines"], start=1):
        code = f"AF30-{index:02d}-{line_index:02d}"
        product = products.search([("default_code", "=", code)], limit=1)
        if not product:
            product = products.create({
                "name": f"Synthetic {spec['name']} item {line_index}", "default_code": code,
                "type": "consu", "taxes_id": [Command.clear()], "supplier_taxes_id": [Command.clear()],
            })
        product_rows.append((line, product))

    po = orders.search([("partner_ref", "=", f"AGENTFLOW-30-{index:02d}-PO")], limit=1)
    po_lines = {}
    linked = [line for line, _product in product_rows if line["reference"] is not None]
    if linked and not po:
        po = orders.create({
            "partner_id": partner.id, "partner_ref": f"AGENTFLOW-30-{index:02d}-PO",
            "company_id": company.id, "currency_id": currency.id,
            "order_line": [Command.create({
                "product_id": product.id, "product_qty": line["quantity"],
                "price_unit": float(line["reference"]),
            }) for line, product in product_rows if line["reference"] is not None],
        })
        po.button_confirm()
    if linked:
        po_lines = {row.product_id.id: row for row in po.order_line}

    ref = f"AGENTFLOW-30-{index:02d}-{spec['name'].upper()}"
    bill = moves.search([("ref", "=", ref), ("move_type", "=", "in_invoice")], limit=1)
    if not bill:
        invoice_lines = []
        for line, product in product_rows:
            values = {
                "product_id": product.id, "quantity": line["quantity"],
                "price_unit": float(line["billed"]),
            }
            if line["reference"] is not None:
                values["purchase_line_id"] = po_lines[product.id].id
            invoice_lines.append(Command.create(values))
        bill = moves.create({
            "move_type": "in_invoice", "company_id": company.id, "ref": ref,
            "partner_id": partner.id, "currency_id": currency.id,
            "invoice_date": fields.Date.today() - timedelta(days=index % 28),
            "invoice_line_ids": invoice_lines,
        })
        bill.action_post()

    expected = []
    compared = 0
    unverified = 0
    for line, product in product_rows:
        if line["reference"] is None:
            unverified += 1
            continue
        compared += 1
        delta = Decimal(line["billed"]) - Decimal(line["reference"])
        if delta:
            expected.append({
                "product_code": product.default_code,
                "total_overcharge": str((delta * Decimal(str(line["quantity"]))).quantize(Decimal("0.01"))),
                "reference_source": "purchase_order",
            })
    fixture_scenarios.append({
        "name": spec["name"], "bill_id": bill.id, "currency": spec["currency"],
        "compared_price_lines": compared, "unverified_price_items": unverified,
        "expected_discrepancies": expected,
    })

# Retain the original simple receipt/discount smoke cases too.
partner = partners.search([("name", "=", "AgentFlow Smoke Trading")], limit=1)
if not partner:
    partner = partners.create({"name": "AgentFlow Smoke Trading", "company_id": company.id})
product = products.search([("default_code", "=", "SMOKE-100")], limit=1)
if not product:
    product = products.create({
        "name": "AgentFlow Smoke Part", "default_code": "SMOKE-100", "type": "consu",
        "taxes_id": [Command.clear()], "supplier_taxes_id": [Command.clear()],
    })
po = orders.search([("partner_ref", "=", "AGENTFLOW-SMOKE-PO")], limit=1)
if not po:
    po = orders.create({
        "partner_id": partner.id, "partner_ref": "AGENTFLOW-SMOKE-PO", "company_id": company.id,
        "currency_id": company.currency_id.id,
        "order_line": [Command.create({"product_id": product.id, "product_qty": 2, "price_unit": 100})],
    })
    po.button_confirm()
bill = moves.search([("ref", "=", "AGENTFLOW-SMOKE-BILL"), ("move_type", "=", "in_invoice")], limit=1)
if not bill:
    bill = moves.create({
        "move_type": "in_invoice", "company_id": company.id, "ref": "AGENTFLOW-SMOKE-BILL",
        "partner_id": partner.id, "invoice_date": fields.Date.today(),
        "invoice_line_ids": [Command.create({
            "product_id": product.id, "quantity": 2, "price_unit": 125,
            "purchase_line_id": po.order_line.id,
        })],
    })
    bill.action_post()

customer_invoice = moves.search([("ref", "=", "AGENTFLOW-SMOKE-OPEN"), ("move_type", "=", "out_invoice")], limit=1)
if not customer_invoice:
    customer_invoice = moves.create({
        "move_type": "out_invoice", "company_id": company.id, "ref": "AGENTFLOW-SMOKE-OPEN",
        "partner_id": partner.id, "invoice_date": fields.Date.today(),
        "invoice_date_due": fields.Date.today() + timedelta(days=14),
        "invoice_line_ids": [Command.create({"product_id": product.id, "quantity": 1, "price_unit": 80})],
    })
    customer_invoice.action_post()

sales = env["sale.order"]
sale = sales.search([("client_order_ref", "=", "AGENTFLOW-SMOKE-SALE")], limit=1)
if not sale:
    sale = sales.create({
        "company_id": company.id, "partner_id": partner.id, "client_order_ref": "AGENTFLOW-SMOKE-SALE",
        "order_line": [Command.create({"product_id": product.id, "product_uom_qty": 1, "price_unit": 100, "discount": 15})],
    })

env.cr.commit()
print("AGENTFLOW_SMOKE=" + json.dumps({
    "database": env.cr.dbname, "company_id": company.id, "bill_id": bill.id,
    "sale_id": sale.id, "partner_id": partner.id, "actors": actors,
    "scenarios": fixture_scenarios,
}))
