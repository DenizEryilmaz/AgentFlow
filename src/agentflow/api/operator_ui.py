"""Embedded Human-in-the-Loop Operator & Four-Eyes Approval Console HTML."""

from __future__ import annotations

OPERATOR_CONSOLE_HTML = """<!doctype html>
<html lang="tr">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>AgentFlow · Human-in-the-Loop Odoo Operasyon ve Onay Konsolu</title>
  <style>
    :root { --bg: #0f172a; --panel: #1e293b; --border: #334155; --text: #f8fafc; --muted: #94a3b8; --accent: #38bdf8; --ok: #22c55e; --warn: #f59e0b; --err: #ef4444; }
    * { box-sizing: border-box; font-family: system-ui, -apple-system, sans-serif; }
    body { margin: 0; background: var(--bg); color: var(--text); padding: 20px; }
    header { display: flex; justify-content: space-between; align-items: center; border-bottom: 1px solid var(--border); padding-bottom: 14px; margin-bottom: 20px; }
    .badge { background: #0369a1; color: #e0f2fe; padding: 4px 10px; border-radius: 999px; font-size: 12px; font-weight: 600; }
    .grid { display: grid; grid-template-columns: 1.15fr 0.85fr; gap: 18px; }
    .card { background: var(--panel); border: 1px solid var(--border); border-radius: 10px; padding: 16px; margin-bottom: 16px; }
    h2 { margin: 0 0 12px 0; font-size: 16px; color: var(--accent); }
    label { display: block; font-size: 12px; color: var(--muted); margin: 8px 0 4px; }
    select, input, textarea { width: 100%; background: #0b1120; color: var(--text); border: 1px solid var(--border); border-radius: 6px; padding: 8px 10px; font-size: 13px; }
    button { background: #0284c7; color: white; border: none; border-radius: 6px; padding: 8px 14px; font-weight: 600; cursor: pointer; margin-top: 10px; margin-right: 6px; }
    button.approve { background: #16a34a; }
    button.reject { background: #dc2626; }
    pre { background: #0b1120; border: 1px solid var(--border); border-radius: 6px; padding: 10px; overflow-x: auto; font-size: 12px; color: #cbd5e1; max-height: 300px; }
    .hitl-banner { border-left: 4px solid var(--warn); background: rgba(245,158,11,0.1); padding: 10px 12px; font-size: 12.5px; margin-bottom: 16px; border-radius: 4px; }
  </style>
</head>
<body>
  <header>
    <div>
      <strong>AgentFlow v0.1.0</strong> · Odoo 20 + GPUFlow + DocFlow + RagFlow
    </div>
    <div>
      <span class="badge">AUTO_EXECUTE = FALSE (HITL Zorunlu)</span>
    </div>
  </header>
  <div class="hitl-banner">
    <strong>Human-in-the-Loop Kuralı:</strong> Ajan yalnızca aday taslak (<code>CandidateDraft</code>) önerebilir. İlk kullanıcı taslağı inceleyip <code>ActionProposal</code> başlatır; ikinci yetkili kullanıcı (<code>four_eyes</code>) canlı Odoo kaydını ve PDF sayfasındaki <code>bbox</code> kanıtını doğrulayıp son onayı vermeden hiçbir ERP yazması çalışmaz.
  </div>
  <div class="grid">
    <div>
      <div class="card">
        <h2>1. Operatör Oturumu ve Çok-Adımlı Analiz (`POST /v1/runs`)</h2>
        <label>Aktif Kullanıcı Jetonu (Maker / Checker)</label>
        <select id="token">
          <option value="dev-ayse-maker">Ayşe Yılmaz (Şirket 1 · Uzman / Maker, uid=11)</option>
          <option value="dev-deniz-approver">Deniz Kaya (Şirket 1 · Onaylayıcı / Checker, uid=12)</option>
          <option value="dev-cem-company2">Cem Demir (Şirket 2 · İzole Şirket, uid=21)</option>
        </select>
        <label>Operasyon Sorusu</label>
        <textarea id="question" rows="3">Kuzey Rulman tedarikçi faturasındaki AX-200A birim fiyatını sözleşme ile karşılaştır.</textarea>
        <button onclick="startRun()">Kanıtlı Analiz Başlat</button>
        <button onclick="loadApprovals()">Bekleyen Onayları Listele</button>
      </div>
      <div class="card">
        <h2>2. Çalışma Çıktısı, Decimal Özet ve SSE Adım İzi</h2>
        <pre id="runOutput">Henüz çalışma başlatılmadı.</pre>
      </div>
    </div>
    <div>
      <div class="card">
        <h2>3. İnsan Taslak İnceleme & Çift Göz Onay Kuyruğu</h2>
        <div id="proposalActions"></div>
        <pre id="approvalOutput">Onay kuyruğu için "Bekleyen Onayları Listele" düğmesine tıklayın.</pre>
      </div>
    </div>
  </div>
  <script>
    let latestRun = null;
    function headers() {
      return {
        "Authorization": "Bearer " + document.getElementById("token").value,
        "Content-Type": "application/json",
        "Idempotency-Key": "ui-" + crypto.randomUUID()
      };
    }
    async function startRun() {
      const q = document.getElementById("question").value;
      const tok = document.getElementById("token").value;
      const companyId = tok.includes("company2") ? 2 : 1;
      const resp = await fetch("/v1/runs", {
        method: "POST",
        headers: headers(),
        body: JSON.stringify({ company_id: companyId, question: q })
      });
      latestRun = await resp.json();
      document.getElementById("runOutput").textContent = JSON.stringify(latestRun, null, 2);
      const box = document.getElementById("proposalActions");
      box.innerHTML = "";
      if (latestRun.candidate_draft) {
        const btn = document.createElement("button");
        btn.textContent = "Aday Taslağı Onaya Gönder (POST /v1/proposals)";
        btn.onclick = submitCandidateDraft;
        box.appendChild(btn);
      }
    }
    async function submitCandidateDraft() {
      const d = latestRun.candidate_draft;
      const resp = await fetch("/v1/proposals", {
        method: "POST",
        headers: headers(),
        body: JSON.stringify({
          company_id: d.company_id,
          run_id: latestRun.run_id,
          action_type: d.action_type,
          target_model: d.target_model,
          target_id: d.target_id,
          assignee_id: d.suggested_assignee_id,
          deadline: d.suggested_deadline,
          summary: d.summary,
          citation_ids: d.citation_ids
        })
      });
      const prop = await resp.json();
      document.getElementById("approvalOutput").textContent = JSON.stringify(prop, null, 2);
    }
    async function loadApprovals() {
      const resp = await fetch("/v1/approvals", {
        headers: { "Authorization": "Bearer " + document.getElementById("token").value }
      });
      const list = await resp.json();
      document.getElementById("approvalOutput").textContent = JSON.stringify(list, null, 2);
      const box = document.getElementById("proposalActions");
      box.innerHTML = "";
      for (const p of list) {
        const bApp = document.createElement("button");
        bApp.className = "approve";
        bApp.textContent = "Son Onayı Ver (#" + p.proposal_id.slice(0, 8) + ")";
        bApp.onclick = async () => {
          const r = await fetch(`/v1/proposals/${p.proposal_id}/approve`, {
            method: "POST",
            headers: headers(),
            body: JSON.stringify({ version: p.version, digest: p.digest, acknowledge_flagged_evidence: true, comment: "UI çift göz onayı" })
          });
          document.getElementById("approvalOutput").textContent = JSON.stringify(await r.json(), null, 2);
        };
        box.appendChild(bApp);
      }
    }
  </script>
</body>
</html>
"""
