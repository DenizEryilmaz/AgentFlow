<div align="center">

# AgentFlow

### ERP work, grounded in evidence and approved by people.

Analyze Odoo records alongside revision-pinned contracts and policies. AgentFlow prepares an evidence-linked recommendation; authorized people decide whether it becomes an ERP action.

[![CI](https://github.com/DenizEryilmaz/AgentFlow/actions/workflows/ci.yml/badge.svg)](https://github.com/DenizEryilmaz/AgentFlow/actions/workflows/ci.yml)
[![Python 3.12+](https://img.shields.io/badge/python-3.12%2B-3776AB?logo=python&logoColor=white)](#quick-start)
[![OpenAPI 3.1](https://img.shields.io/badge/OpenAPI-3.1-6BA539?logo=swagger&logoColor=white)](./docs/openapi.v1.json)
[![Human approval required](https://img.shields.io/badge/ERP%20writes-human%20approval%20required-D58C35)](#the-approval-gate)
[![Apache 2.0](https://img.shields.io/badge/license-Apache%202.0-555)](./LICENSE)

[Start the API](#quick-start) · [See the approval gate](#the-approval-gate) · [Explore the API](#api-at-a-glance) · [Production setup](#production-configuration)

<img src="./docs/images/agentflow-overview.svg" alt="AgentFlow system map: Odoo and document evidence feed a checkpointed agent, a human-reviewed draft, and a two-person approval before ERP execution" width="100%">

<sub>System map · Every suggested action remains a draft until a person submits it and a separate authorized reviewer approves it.</sub>

</div>

## At a glance

<table>
<tr>
<td width="33%" valign="top">

### 🔎 Grounded analysis

Bring company-scoped Odoo records together with contract and policy citations from DocFlow and RagFlow. Runs keep their evidence snapshot and checkpoints.

</td>
<td width="33%" valign="top">

### 🧮 Deterministic finance

Use `Decimal` arithmetic for invoice aging, vendor price checks, credit exposure, and policy thresholds. Sensitive fields are filtered before they reach agent context.

</td>
<td width="33%" valign="top">

### 🛡️ Human-controlled writes

LLM tools are read-only. A maker submits the exact proposal; a different checker approves its version and digest before the worker can write to Odoo.

</td>
</tr>
</table>

## From question to ERP follow-up

| Playbook | What AgentFlow checks | Possible follow-up |
| --- | --- | --- |
| **Collections** | Overdue customer invoices, balances by currency, payment terms, and collection policy | Prepare a customer follow-up task |
| **Payables** | Vendor bill line prices against purchase orders and cited contract revisions | Prepare an invoice review task |
| **Sales policy** | Order discount and projected exposure against credit policy | Prepare a review note or follow-up |

The proposed action is a reviewable draft. AgentFlow does not queue it for execution by itself.

## The approval gate

<div align="center">
  <img src="./docs/images/approval-lifecycle.svg" alt="Five-step approval lifecycle: maker review, proposal digest, second-person approval, live Odoo recheck, and verified result, with drift and network-failure paths" width="100%">
</div>

The worker records `SENDING` before an external Odoo write. If the live record changed after approval, execution stops for review. If the RPC outcome is uncertain, the job becomes `OUTCOME_UNKNOWN` and is never blindly sent again.

## Quick start

The development API uses demo bearer tokens and an in-memory Odoo emulator, so you can explore the operator console without connecting a real ERP:

```bash
python -m pip install "https://github.com/DenizEryilmaz/GPUFlow/releases/download/v0.3.0/gpuflow-0.3.0-py3-none-any.whl"
python -m pip install -e ".[dev]"
uvicorn agentflow.api.app:app --host 127.0.0.1 --port 14200
```

Open [the operator console](http://127.0.0.1:14200/ui) or [the API reference](http://127.0.0.1:14200/docs). For local development, use the demo maker token `dev-ayse-maker` and checker token `dev-deniz-approver`.

To run the Compose setup with PostgreSQL-backed state and persistent GPUFlow traces:

```bash
cp .env.example .env
docker compose up --build
```

In PowerShell, use `Copy-Item .env.example .env` for the first command.

The Compose file includes PostgreSQL, Odoo, and Keycloak. AgentFlow defaults to its safe development Odoo emulator; DocFlow and RagFlow run as separate services and need to be available at the configured URLs for document ingestion and retrieval.

## Architecture

```mermaid
flowchart LR
    U[Operator] --> API[AgentFlow API]
    API --> O[Odoo JSON-2<br/>company-scoped reads]
    API --> D[DocFlow<br/>PDF package + OCR]
    D --> R[RagFlow<br/>pinned citations]
    O --> G[GPUFlow playbook]
    R --> G
    G --> F[Decimal verification]
    F --> C[Candidate draft]
    C --> M[Maker submits proposal]
    M --> H[Second human approves digest]
    H --> W[Durable worker]
    W -->|live check, then write| O
    W -->|drift or uncertain result| X[Human reconciliation]
```

The current PostgreSQL store persists one atomic service snapshot and the worker polls queued work once per second. Run **one API process only**: multi-process deployments need row-level repositories and distributed job claiming. Compose stores GPUFlow trace files in a named volume.

## API at a glance

| Route group | Main endpoints |
| --- | --- |
| **Identity & tools** | `GET /v1/me`, `GET /v1/mcp/tools` |
| **Evidence** | `POST /v1/documents/ingest`, `POST /v1/documents/reconcile`, `GET /v1/citations/{id}/preview` |
| **Runs** | `POST /v1/runs`, `GET /v1/runs/{id}`, `POST /v1/runs/{id}/clarify`, `GET /v1/runs/{id}/events` |
| **Human decisions** | `POST /v1/proposals`, `POST /v1/proposals/{id}/approve`, `POST /v1/proposals/{id}/reject` |
| **Execution** | `GET /v1/executions/{id}`, `POST /v1/executions/{id}/resolve` |

Browse the complete [OpenAPI 3.1 schema](./docs/openapi.v1.json). The operator console is served at `/ui`.

<details>
<summary><strong>Security and execution boundaries</strong></summary>

- Agent tools are read-only; only the worker can perform the two supported Odoo write actions.
- Company access, allowed fields, PII redaction, live record ACLs, proposal digest, expiry, and approval identity are checked server-side.
- `AUTO_EXECUTE_ENABLED = False` is an invariant. Setting `AGENTFLOW_AUTO_EXECUTE=true` prevents startup.
- A flagged OCR citation requires explicit approver acknowledgement.
- `REVIEW_REQUIRED` and `OUTCOME_UNKNOWN` need a human reconciliation decision.

</details>

## Production configuration

Production startup requires `AGENTFLOW_ENV=production`, `AGENTFLOW_AUTH_MODE=oidc`, `AGENTFLOW_ODOO_BACKEND=live`, and `AGENTFLOW_DB_URL`. OIDC access tokens are validated through the configured provider user-info endpoint. The OIDC subject must map to an approved AgentFlow profile with Odoo user, company scopes, key reference, and DocFlow/RagFlow tokens. Supply Odoo API keys as `ODOO_API_KEY_<KEY_REF>`; use a secrets manager for real deployments.

See [`.env.example`](./.env.example) for the configuration shape. Development tokens and passwords in Compose are local-only. Do not expose the development mode to a shared network.

## Development checks

```bash
python -m mypy src
python -m pytest tests -v
python scripts/export_openapi.py
```

## Türkçe

AgentFlow, Odoo kayıtlarını sözleşme ve politika kanıtlarıyla birlikte analiz eder. Ajan yalnızca kanıta bağlı taslak hazırlar; ERP’ye yazılacak işlem için taslağı oluşturan kişiden ayrı bir onaylayıcı gerekir. Yerel geliştirme konsolu `/ui` adresinde açılır.

## License

AgentFlow is licensed under [Apache 2.0](./LICENSE). DocFlow and RagFlow are accessed through their versioned HTTP APIs.
