"""Run inside `odoo shell` against the disposable agentflow_smoke database."""

from datetime import datetime, timedelta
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
partner = partners.search([("name", "=", "AgentFlow Smoke Trading")], limit=1)
if not partner:
    partner = partners.create({"name": "AgentFlow Smoke Trading", "company_id": company.id})

products = env["product.product"]
product = products.search([("default_code", "=", "SMOKE-100")], limit=1)
if not product:
    product = products.create({
        "name": "AgentFlow Smoke Part", "default_code": "SMOKE-100", "type": "consu",
        "taxes_id": [Command.clear()], "supplier_taxes_id": [Command.clear()],
    })

orders = env["purchase.order"]
po = orders.search([("partner_ref", "=", "AGENTFLOW-SMOKE-PO")], limit=1)
if not po:
    po = orders.create({
        "partner_id": partner.id, "partner_ref": "AGENTFLOW-SMOKE-PO", "company_id": company.id,
        "currency_id": company.currency_id.id,
        "order_line": [Command.create({"product_id": product.id, "product_qty": 2, "price_unit": 100})],
    })
    po.button_confirm()

moves = env["account.move"]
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
}))
