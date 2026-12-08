"""HITL lifecycle, SSE streaming, entity disambiguation, multi-turn threads, snapshot drift, and crash tests."""

from __future__ import annotations

from datetime import date, timedelta

import httpx
import pytest

from agentflow.api.app import DEFAULT_DEV_PRINCIPALS, create_app
from agentflow.erp.odoo_client import InMemoryOdooBackend, OdooRpcError
from agentflow.service import AgentFlowService


def _build_test_stack() -> tuple[InMemoryOdooBackend, AgentFlowService, httpx.ASGITransport]:
    odoo = InMemoryOdooBackend()
    svc = AgentFlowService(principals_by_token=DEFAULT_DEV_PRINCIPALS, odoo=odoo)
    app = create_app(service=svc, principals=DEFAULT_DEV_PRINCIPALS)
    return odoo, svc, httpx.ASGITransport(app=app)


@pytest.mark.asyncio
async def test_fuzzy_entity_disambiguation_sse_and_multi_turn_thread() -> None:
    _odoo, _svc, transport = _build_test_stack()
    headers_ayse = {"Authorization": "Bearer dev-ayse-maker"}

    async with httpx.AsyncClient(transport=transport, base_url="http://agentflow.test") as client:
        # 1. Create a compact multi-turn thread
        t_resp = await client.post(
            "/v1/threads",
            headers={**headers_ayse, "Idempotency-Key": "thread-001"},
            json={"company_id": 1, "title": "Anadolu Metal Tahsilat İncelemesi"},
        )
        assert t_resp.status_code == 201
        thread_id = t_resp.json()["thread_id"]

        # 2. Ambiguous query ("Anadolu Metal") matches 2 partners -> pauses at waiting_for_human!
        r_resp = await client.post(
            "/v1/runs",
            headers={**headers_ayse, "Idempotency-Key": "run-ambig-001"},
            json={
                "company_id": 1,
                "thread_id": thread_id,
                "question": "Anadolu Metal gecikmiş faturalarını ve açık bakiyesini listele.",
            },
        )
        assert r_resp.status_code == 202
        run_paused = r_resp.json()
        run_id = run_paused["run_id"]
        assert run_paused["status"] == "waiting_for_human"
        assert run_paused["human_prompt"]["kind"] == "entity_disambiguation"
        assert len(run_paused["human_prompt"]["options"]) == 2
        assert run_paused["candidate_draft"] is None

        # Verify checkpoints & SSE stream include waiting_for_human
        ckpts = (await client.get(f"/v1/runs/{run_id}/checkpoints", headers=headers_ayse)).json()
        assert len(ckpts) >= 2
        sse_resp = await client.get(f"/v1/runs/{run_id}/events", headers=headers_ayse)
        assert sse_resp.status_code == 200
        assert "event: waiting_for_human" in sse_resp.text

        # 3. Human clarifies by selecting option 'partner-101' (Anadolu Metal A.Ş.)
        c_resp = await client.post(
            f"/v1/runs/{run_id}/clarify",
            headers={**headers_ayse, "Idempotency-Key": "clarify-001"},
            json={"selected_option_id": "partner-101"},
        )
        assert c_resp.status_code == 200
        run_done = c_resp.json()
        assert run_done["status"] == "completed"
        assert run_done["financial_summary"]["totals_by_currency"] == {
            "EUR": "12400.25",
            "TRY": "145000.50",
        }
        assert run_done["candidate_draft"] is not None

        # 4. Follow-up turn in the SAME thread remembers pinned partner 101 without re-asking!
        r2_resp = await client.post(
            "/v1/runs",
            headers={**headers_ayse, "Idempotency-Key": "run-followup-002"},
            json={
                "company_id": 1,
                "thread_id": thread_id,
                "question": "Bu carinin en eski gecikmiş faturası hangisi?",
            },
        )
        assert r2_resp.status_code == 202
        assert r2_resp.json()["status"] == "completed"
        assert r2_resp.json()["financial_summary"]["oldest_invoice_number"] == "INV/2026/0501"


@pytest.mark.asyncio
async def test_four_eyes_hitl_approval_human_edit_diff_and_duplicate_activity_prevention() -> None:
    odoo, _svc, transport = _build_test_stack()
    h_ayse = {"Authorization": "Bearer dev-ayse-maker"}
    h_deniz = {"Authorization": "Bearer dev-deniz-approver"}
    h_cem = {"Authorization": "Bearer dev-cem-company2"}

    async with httpx.AsyncClient(transport=transport, base_url="http://agentflow.test") as client:
        # Company 2 user cannot access Company 1 runs
        forbidden = await client.post(
            "/v1/runs",
            headers={**h_cem, "Idempotency-Key": "cem-cross-comp"},
            json={"company_id": 1, "question": "Gecikmiş faturaları göster"},
        )
        assert forbidden.status_code == 403
        assert forbidden.json()["code"] == "COMPANY_ACCESS_DENIED"

        # Ayşe runs analysis on partner 101
        run = (
            await client.post(
                "/v1/runs",
                headers={**h_ayse, "Idempotency-Key": "run-hitl-1"},
                json={"company_id": 1, "partner_id": 101, "question": "Gecikmiş faturaları analiz et"},
            )
        ).json()
        draft = run["candidate_draft"]
        assert draft is not None
        # Zero autonomous Odoo activities created by the agent run!
        assert len(odoo.activities) == 0

        # Ayşe edits the AI draft summary & assignee before submitting POST /v1/proposals
        prop_resp = await client.post(
            "/v1/proposals",
            headers={**h_ayse, "Idempotency-Key": "prop-hitl-1"},
            json={
                "company_id": 1,
                "run_id": run["run_id"],
                "action_type": draft["action_type"],
                "target_model": draft["target_model"],
                "target_id": draft["target_id"],
                "assignee_id": 12,  # Edited from 11 -> 12
                "deadline": (date.today() + timedelta(days=3)).isoformat(),
                "summary": "Uzman düzeltmesi: INV/2026/0501 için finans müdürü arama görevi",
                "citation_ids": [],
            },
        )
        assert prop_resp.status_code == 201
        proposal = prop_resp.json()
        pid = proposal["proposal_id"]
        edited_fields = {d["field"] for d in proposal["human_edit_diff"]}
        assert {"assignee_id", "deadline", "summary"}.issubset(edited_fields)

        # Idempotency conflict check: same key with different summary -> 409
        conflict_idem = await client.post(
            "/v1/proposals",
            headers={**h_ayse, "Idempotency-Key": "prop-hitl-1"},
            json={
                "company_id": 1,
                "action_type": "odoo.mail_activity.create",
                "target_model": "account.move",
                "target_id": 501,
                "assignee_id": 12,
                "deadline": (date.today() + timedelta(days=3)).isoformat(),
                "summary": "Farklı özet",
            },
        )
        assert conflict_idem.status_code == 409
        assert conflict_idem.json()["code"] == "IDEMPOTENCY_CONFLICT"

        # Four-eyes enforcement: Ayşe CANNOT approve her own proposal!
        self_app = await client.post(
            f"/v1/proposals/{pid}/approve",
            headers={**h_ayse, "Idempotency-Key": "self-approve-attempt"},
            json={"version": proposal["version"], "digest": proposal["digest"]},
        )
        assert self_app.status_code == 403
        assert self_app.json()["code"] == "SECOND_APPROVER_REQUIRED"
        assert len(odoo.activities) == 0

        # Second person (Deniz, uid=12) lists pending approvals and approves with exact digest
        queue = (await client.get("/v1/approvals", headers=h_deniz)).json()
        assert any(item["proposal_id"] == pid for item in queue)

        approved = await client.post(
            f"/v1/proposals/{pid}/approve",
            headers={**h_deniz, "Idempotency-Key": "deniz-approve-1"},
            json={
                "version": proposal["version"],
                "digest": proposal["digest"],
                "comment": "Fatura bakiyesi kontrol edildi, onaylandı.",
            },
        )
        assert approved.status_code == 200
        exec_job = approved.json()["execution"]
        assert exec_job["state"] == "COMPLETED"
        assert exec_job["external_id"] is not None
        assert len(odoo.activities) == 1
        # Executed under requester Ayşe's Odoo UID (11)!
        created_act = odoo.activities[exec_job["external_id"]]
        assert created_act["created_by_uid"] == 11
        assert created_act["user_id"] == 12

        # Trajectory duplicate-activity guard: running again on partner 101 sees open activity & suppresses duplicate draft!
        run_after = (
            await client.post(
                "/v1/runs",
                headers={**h_ayse, "Idempotency-Key": "run-after-act"},
                json={"company_id": 1, "partner_id": 101, "question": "Gecikmiş faturaları analiz et"},
            )
        ).json()
        assert len(run_after["open_activities"]) == 1
        assert "EXISTING_OPEN_ACTIVITY_FOUND" in run_after["warnings"]
        assert run_after["candidate_draft"] is None


@pytest.mark.asyncio
async def test_snapshot_drift_blocks_stale_write_and_network_crash_prevents_double_send() -> None:
    odoo, svc, transport = _build_test_stack()
    h_ayse = {"Authorization": "Bearer dev-ayse-maker"}
    h_deniz = {"Authorization": "Bearer dev-deniz-approver"}

    async with httpx.AsyncClient(transport=transport, base_url="http://agentflow.test") as client:
        # --- Case A: External ERP Snapshot Drift between Approval and Worker Execution ---
        p1 = (
            await client.post(
                "/v1/proposals",
                headers={**h_ayse, "Idempotency-Key": "drift-prop-1"},
                json={
                    "company_id": 1,
                    "action_type": "odoo.mail_activity.create",
                    "target_model": "account.move",
                    "target_id": 502,
                    "assignee_id": 12,
                    "deadline": (date.today() + timedelta(days=5)).isoformat(),
                    "summary": "EUR fatura tahsilat araması",
                },
            )
        ).json()

        app1 = (
            await client.post(
                f"/v1/proposals/{p1['proposal_id']}/approve?execute_now=false",
                headers={**h_deniz, "Idempotency-Key": "drift-app-1"},
                json={"version": p1["version"], "digest": p1["digest"]},
            )
        ).json()
        job1_id = app1["execution"]["job_id"]
        assert app1["execution"]["state"] == "QUEUED"

        # Invoice 502 is paid in Odoo BEFORE worker runs!
        odoo.mutate_invoice_balance_externally(502, "0.00")
        await svc.process_all_queued_jobs()

        job1_after = (await client.get(f"/v1/executions/{job1_id}", headers=h_ayse)).json()
        assert job1_after["state"] == "REVIEW_REQUIRED"
        assert "snapshot drift" in job1_after["reason"]
        assert len(odoo.activities) == 0

        # --- Case B: Network failure mid-write -> OUTCOME_UNKNOWN + Human Operator Reconciliation ---
        p2 = (
            await client.post(
                "/v1/proposals",
                headers={**h_ayse, "Idempotency-Key": "crash-prop-2"},
                json={
                    "company_id": 1,
                    "action_type": "odoo.mail_activity.create",
                    "target_model": "account.move",
                    "target_id": 503,
                    "assignee_id": 12,
                    "deadline": (date.today() + timedelta(days=7)).isoformat(),
                    "summary": "Marmara Lojistik takip araması",
                },
            )
        ).json()

        odoo.fail_next_execute_with = OdooRpcError(502, "NETWORK_RESET", "Connection reset during RPC")
        app2 = (
            await client.post(
                f"/v1/proposals/{p2['proposal_id']}/approve",
                headers={**h_deniz, "Idempotency-Key": "crash-app-2"},
                json={"version": p2["version"], "digest": p2["digest"]},
            )
        ).json()
        job2 = app2["execution"]
        assert job2["state"] == "OUTCOME_UNKNOWN"
        assert len(odoo.activities) == 0

        # Running worker loop again MUST NOT re-send an OUTCOME_UNKNOWN job!
        await svc.process_all_queued_jobs()
        assert len(odoo.activities) == 0

        # Human operator reconciles and cancels safely
        resolved = await client.post(
            f"/v1/executions/{job2['job_id']}/resolve",
            headers={**h_deniz, "Idempotency-Key": "resolve-job-2"},
            json={"action": "cancel_without_retry", "note": "Odoo kontrol edildi, kayıt oluşmamış; güvenli iptal."},
        )
        assert resolved.status_code == 200
        assert resolved.json()["state"] == "CANCELLED"

        # --- Case C: Structured Rejection Taxonomy ---
        p3 = (
            await client.post(
                "/v1/proposals",
                headers={**h_ayse, "Idempotency-Key": "rej-prop-3"},
                json={
                    "company_id": 1,
                    "action_type": "odoo.internal_note.post",
                    "target_model": "account.move",
                    "target_id": 503,
                    "summary": "Dahili tahsilat notu",
                },
            )
        ).json()
        rej = await client.post(
            f"/v1/proposals/{p3['proposal_id']}/reject",
            headers={**h_deniz, "Idempotency-Key": "rej-dec-3"},
            json={
                "version": p3["version"],
                "digest": p3["digest"],
                "reason": "wrong_contract_clause",
                "note": "Eski sözleşme maddesi referans alınmış.",
            },
        )
        assert rej.status_code == 200
        assert rej.json()["status"] == "REJECTED"
        assert rej.json()["rejection_reason"] == "wrong_contract_clause"
