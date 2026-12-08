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
<body data-auth-mode="dev">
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
        <select id="token" aria-label="Geliştirme kullanıcısı">
          <option value="dev-ayse-maker">Ayşe Yılmaz (Şirket 1 · Uzman / Maker, uid=11)</option>
          <option value="dev-deniz-approver">Deniz Kaya (Şirket 1 · Onaylayıcı / Checker, uid=12)</option>
          <option value="dev-cem-company2">Cem Demir (Şirket 2 · İzole Şirket, uid=21)</option>
        </select>
        <input id="oidcToken" type="password" autocomplete="off" aria-label="OIDC erişim jetonu" hidden>
        <button id="connectSession" type="button" onclick="connectSession()" hidden>Oturumu bağla</button>
        <label id="companyLabel" for="company" hidden>Şirket</label>
        <select id="company" hidden></select>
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
    const liveAuth = document.body.dataset.authMode === "oidc";
    const demoToken = document.getElementById("token");
    const oidcToken = document.getElementById("oidcToken");
    const company = document.getElementById("company");
    if (liveAuth) {
      demoToken.hidden = true;
      oidcToken.hidden = false;
      document.getElementById("connectSession").hidden = false;
      document.getElementById("companyLabel").hidden = false;
      company.hidden = false;
      oidcToken.addEventListener("input", () => {
        company.replaceChildren();
        latestRun = null;
        document.getElementById("proposalActions").replaceChildren();
        document.getElementById("runOutput").textContent = "";
        document.getElementById("approvalOutput").textContent = "";
      });
    }
    function authHeader() {
      return { "Authorization": "Bearer " + (liveAuth ? oidcToken.value.trim() : demoToken.value) };
    }
    async function connectSession() {
      const response = await fetch("/v1/me", { headers: authHeader() });
      const me = await response.json();
      company.replaceChildren();
      if (!response.ok) {
        document.getElementById("runOutput").textContent = JSON.stringify(me, null, 2);
        return;
      }
      for (const id of me.companies) company.add(new Option(String(id), String(id)));
    }
    function headers() {
      return {
        ...authHeader(),
        "Content-Type": "application/json",
        "Idempotency-Key": "ui-" + crypto.randomUUID()
      };
    }
    async function startRun() {
      const q = document.getElementById("question").value;
      const companyId = liveAuth ? Number(company.value) : (demoToken.value.includes("company2") ? 2 : 1);
      if (!companyId) {
        document.getElementById("runOutput").textContent = "Önce oturumu bağlayıp bir şirket seçin.";
        return;
      }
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
        headers: authHeader()
      });
      const list = await resp.json();
      document.getElementById("approvalOutput").textContent = JSON.stringify(list, null, 2);
      const box = document.getElementById("proposalActions");
      box.innerHTML = "";
      if (!resp.ok) return;
      for (const p of list) {
        const review = document.createElement("section");
        const summary = document.createElement("p");
        summary.textContent = p.summary;
        review.appendChild(summary);
        for (const id of p.evidence_refs.citation_ids) {
          const preview = document.createElement("button");
          preview.textContent = "Kanıt sayfasını göster";
          preview.onclick = async () => {
            const response = await fetch(`/v1/citations/${id}/preview`, { headers: authHeader() });
            if (!response.ok) {
              document.getElementById("approvalOutput").textContent = JSON.stringify(await response.json(), null, 2);
              return;
            }
            const previous = review.querySelector("img");
            if (previous) {
              URL.revokeObjectURL(previous.src);
              previous.remove();
            }
            const img = document.createElement("img");
            img.alt = "Belge kanıtı";
            img.style.maxWidth = "100%";
            img.src = URL.createObjectURL(await response.blob());
            img.onload = () => URL.revokeObjectURL(img.src);
            review.appendChild(img);
          };
          review.appendChild(preview);
        }
        const acknowledged = document.createElement("input");
        acknowledged.type = "checkbox";
        if (p.evidence_refs.has_flagged_evidence) {
          const label = document.createElement("label");
          label.append(acknowledged, " OCR uyarısı olan kanıtı inceledim.");
          review.appendChild(label);
        }
        const bApp = document.createElement("button");
        bApp.className = "approve";
        bApp.textContent = "Son Onayı Ver (#" + p.proposal_id.slice(0, 8) + ")";
        bApp.disabled = p.evidence_refs.has_flagged_evidence;
        acknowledged.onchange = () => { bApp.disabled = !acknowledged.checked; };
        bApp.onclick = async () => {
          const r = await fetch(`/v1/proposals/${p.proposal_id}/approve`, {
            method: "POST",
            headers: headers(),
            body: JSON.stringify({ version: p.version, digest: p.digest, acknowledge_flagged_evidence: acknowledged.checked, comment: "UI çift göz onayı" })
          });
          document.getElementById("approvalOutput").textContent = JSON.stringify(await r.json(), null, 2);
        };
        review.appendChild(bApp);
        box.appendChild(review);
      }
    }
  </script>
</body>
</html>
"""
