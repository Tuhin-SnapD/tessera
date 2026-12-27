(function () {
  "use strict";

  const TERM_COLORS = [
    { bg: "rgba(100,116,139,0.16)", border: "#475569", text: "#cbd5e1" },
    { bg: "rgba(56,189,248,0.16)", border: "#38bdf8", text: "#bae6fd" },
    { bg: "rgba(245,158,11,0.16)", border: "#f59e0b", text: "#fde68a" },
    { bg: "rgba(167,139,250,0.16)", border: "#a78bfa", text: "#ddd6fe" },
    { bg: "rgba(16,185,129,0.16)", border: "#10b981", text: "#a7f3d0" },
    { bg: "rgba(244,114,182,0.16)", border: "#f472b6", text: "#fbcfe8" },
    { bg: "rgba(251,146,60,0.16)", border: "#fb923c", text: "#fed7aa" },
  ];

  const MSG_COLORS = {
    MsgVote: "#a78bfa",
    MsgVoteResp: "#c4b5fd",
    MsgApp: "#f59e0b",
    MsgAppResp: "#34d399",
    MsgHB: "#38bdf8",
    MsgHBResp: "#7dd3fc",
  };

  const PROBE_METHODS = [
    { method: "RawGet", impl: true, cat: "raw" },
    { method: "KvGet", impl: false, cat: "txn" },
    { method: "KvScan", impl: false, cat: "txn" },
    { method: "KvPrewrite", impl: false, cat: "txn" },
    { method: "KvCommit", impl: false, cat: "txn" },
    { method: "KvCheckTxnStatus", impl: false, cat: "txn" },
    { method: "KvBatchRollback", impl: false, cat: "txn" },
    { method: "KvResolveLock", impl: false, cat: "txn" },
    { method: "Raft", impl: false, cat: "stream" },
    { method: "Snapshot", impl: false, cat: "stream" },
    { method: "Coprocessor", impl: false, cat: "cop" },
  ];

  const state = {
    activeTab: "raft",
    activeSubtab: "node",
    selectedNodeId: 1,
    raft: null,
    activeCF: "default",
    scannedEntries: [],
    probeResults: {},
    kvStatus: null,
    lastGrpcurl: "",
    animatedPackets: [],
    seenMsgIDs: new Set(),
    toastTimer: null,
  };

  const $ = (sel) => document.querySelector(sel);
  const $$ = (sel) => Array.from(document.querySelectorAll(sel));

  function esc(s) {
    return String(s == null ? "" : s)
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;");
  }

  function toast(msg, kind) {
    const el = $("#toast");
    el.textContent = msg;
    el.className = "toast" + (kind ? " " + kind : "");
    el.hidden = false;
    clearTimeout(state.toastTimer);
    state.toastTimer = setTimeout(() => { el.hidden = true; }, 4200);
  }

  async function api(url, opts) {
    const res = await fetch(url, Object.assign({ headers: { "Content-Type": "application/json" } }, opts));
    const data = await res.json().catch(() => ({}));
    if (!res.ok) {
      const err = new Error(data.error || res.statusText);
      err.data = data;
      throw err;
    }
    return data;
  }

  // ==================== TABS ====================
  $$(".tab").forEach((btn) => {
    btn.addEventListener("click", () => {
      const tab = btn.dataset.tab;
      state.activeTab = tab;
      $$(".tab").forEach((b) => {
        b.classList.toggle("active", b === btn);
        b.setAttribute("aria-selected", b === btn ? "true" : "false");
      });
      $$(".panel-view").forEach((v) => v.classList.toggle("active", v.id === "view-" + tab));
      if (tab === "kv") {
        refreshKVStatus();
        refreshRPCHistory();
        if (state.scannedEntries.length === 0) runKVScan(true);
      }
    });
  });

  $$(".subtab").forEach((btn) => {
    btn.addEventListener("click", () => {
      state.activeSubtab = btn.dataset.subtab;
      $$(".subtab").forEach((b) => b.classList.toggle("active", b === btn));
      $$(".subview").forEach((v) => v.classList.toggle("active", v.id === "subview-" + state.activeSubtab));
    });
  });

  // ==================== RAFT CONTROLS ====================
  $("#btn-play-pause").addEventListener("click", async () => {
    const next = !(state.raft && state.raft.autoRunning);
    state.raft = await api("/api/raft/options", { method: "POST", body: JSON.stringify({ autoRunning: next }) });
    renderRaft();
  });

  $("#btn-tick-1").addEventListener("click", async () => {
    state.raft = await api("/api/raft/tick", { method: "POST", body: JSON.stringify({ steps: 1 }) });
    renderRaft();
  });

  $("#btn-tick-5").addEventListener("click", async () => {
    state.raft = await api("/api/raft/tick", { method: "POST", body: JSON.stringify({ steps: 5 }) });
    renderRaft();
  });

  $("#btn-deliver-one").addEventListener("click", async () => {
    state.raft = await api("/api/raft/deliver", { method: "POST", body: JSON.stringify({ all: false }) });
    renderRaft();
  });

  $("#btn-deliver-all").addEventListener("click", async () => {
    state.raft = await api("/api/raft/deliver", { method: "POST", body: JSON.stringify({ all: true }) });
    renderRaft();
  });

  $("#sel-speed").addEventListener("change", async (e) => {
    state.raft = await api("/api/raft/options", { method: "POST", body: JSON.stringify({ tickMs: Number(e.target.value) }) });
    renderRaft();
  });

  $("#rng-drop").addEventListener("input", (e) => {
    $("#lbl-drop").textContent = e.target.value + "%";
  });
  $("#rng-drop").addEventListener("change", async (e) => {
    state.raft = await api("/api/raft/options", { method: "POST", body: JSON.stringify({ dropRate: Number(e.target.value) }) });
    renderRaft();
  });

  $("#chk-autodeliver").addEventListener("change", async (e) => {
    state.raft = await api("/api/raft/options", { method: "POST", body: JSON.stringify({ autoDeliver: e.target.checked }) });
    renderRaft();
  });

  $("#chk-sync-kv").addEventListener("change", async (e) => {
    state.raft = await api("/api/raft/options", { method: "POST", body: JSON.stringify({ syncToLiveKV: e.target.checked }) });
    toast(e.target.checked ? "Committed PUT/DEL entries will now mirror to live Badger KV (default CF)." : "Stopped mirroring Raft entries to live KV.", "ok");
  });

  $("#btn-heal").addEventListener("click", async () => {
    state.raft = await api("/api/raft/heal", { method: "POST", body: "{}" });
    toast("All network partitions healed.", "ok");
    renderRaft();
  });

  $("#btn-reset").addEventListener("click", async () => {
    const n = Number($("#sel-nodes").value);
    state.seenMsgIDs.clear();
    state.animatedPackets = [];
    state.raft = await api("/api/raft/reset", { method: "POST", body: JSON.stringify({ nodes: n }) });
    state.selectedNodeId = 1;
    renderRaft();
    toast(`Cluster reset (${n} fresh raft.RawNode instances).`, "ok");
  });

  $("#sel-nodes").addEventListener("change", async (e) => {
    const n = Number(e.target.value);
    state.seenMsgIDs.clear();
    state.animatedPackets = [];
    state.raft = await api("/api/raft/reset", { method: "POST", body: JSON.stringify({ nodes: n }) });
    state.selectedNodeId = 1;
    renderRaft();
  });

  $$("[data-scenario]").forEach((btn) => {
    btn.addEventListener("click", async () => {
      try {
        const res = await api("/api/raft/scenario", { method: "POST", body: JSON.stringify({ name: btn.dataset.scenario }) });
        state.raft = res;
        if (res.notice) toast(res.notice, "ok");
        renderRaft();
      } catch (err) {
        toast(err.message, "err");
      }
    });
  });

  $("#form-propose").addEventListener("submit", async (e) => {
    e.preventDefault();
    const cmd = $("#inp-propose").value.trim();
    const target = Number($("#sel-propose-target").value);
    if (!cmd) return;
    try {
      state.raft = await api("/api/raft/propose", { method: "POST", body: JSON.stringify({ nodeId: target, command: cmd }) });
      renderRaft();
    } catch (err) {
      if (err.data && err.data.state) state.raft = err.data.state;
      toast("Propose rejected: " + err.message, "err");
      renderRaft();
    }
  });

  $$("[data-cmd]").forEach((btn) => {
    btn.addEventListener("click", () => {
      $("#inp-propose").value = btn.dataset.cmd;
    });
  });

  $("#chk-hide-hb").addEventListener("change", () => renderRaftMessages());

  // ==================== RAFT RENDERING ====================
  function nodePositions(count) {
    const cx = 320, cy = 190;
    const rx = count === 3 ? 175 : 195;
    const ry = count === 3 ? 115 : 128;
    const pos = {};
    for (let i = 0; i < count; i++) {
      const ang = -Math.PI / 2 + (2 * Math.PI * i) / count;
      pos[i + 1] = { x: cx + rx * Math.cos(ang), y: cy + ry * Math.sin(ang) };
    }
    return pos;
  }

  function renderRaft() {
    const r = state.raft;
    if (!r) return;

    // Header pill
    const leaderTxt = r.leader ? `Leader N${r.leader}` : "No leader";
    $("#pill-raft-text").textContent = `Raft: ${r.nodeCount}N · T${r.term} · ${leaderTxt}`;

    // Controls sync
    $("#btn-play-pause").textContent = r.autoRunning ? "Pause" : "Resume";
    $("#chk-autodeliver").checked = !!r.autoDeliver;
    $("#chk-sync-kv").checked = !!r.syncToLiveKV;
    $("#rng-drop").value = r.dropRate;
    $("#lbl-drop").textContent = r.dropRate + "%";
    $("#hud-tick").textContent = r.tick;
    $("#hud-term").textContent = r.term;
    $("#hud-leader").textContent = r.leader ? "N" + r.leader : "—";
    $("#hud-inflight").textContent = (r.inFlight || []).length;
    $("#hud-cut").textContent = (r.linksCut || []).length;

    // Update propose target dropdown
    const sel = $("#sel-propose-target");
    const prevVal = sel.value;
    const opts = [`<option value="0">Auto (Leader${r.leader ? " N" + r.leader : ""})</option>`];
    r.nodes.forEach((n) => {
      opts.push(`<option value="${n.id}">N${n.id} (${n.alive ? n.state : "Down"})</option>`);
    });
    sel.innerHTML = opts.join("");
    if (Array.from(sel.options).some((o) => o.value === prevVal)) sel.value = prevVal;

    // Spawn SVG animated packets for newly seen messages (skip heartbeats to stay readable)
    const now = performance.now();
    (r.messages || []).slice(0, 14).forEach((m) => {
      if (state.seenMsgIDs.has(m.id)) return;
      state.seenMsgIDs.add(m.id);
      if (m.type === "MsgHB" || m.type === "MsgHBResp") return;
      if (state.animatedPackets.length < 18) {
        state.animatedPackets.push({
          from: m.from,
          to: m.to,
          type: m.type,
          status: m.status,
          start: now,
          dur: 650,
          reject: m.reject,
        });
      }
    });
    if (state.seenMsgIDs.size > 600) state.seenMsgIDs.clear();

    renderTopologySVG();
    renderSelectedNode();
    renderLogStrips();
    renderReadyLog();
    renderRaftMessages();
  }

  function renderTopologySVG() {
    const r = state.raft;
    const svg = $("#raft-svg");
    const pos = nodePositions(r.nodeCount);
    const cutSet = new Set(r.linksCut || []);
    const parts = [];

    // Links
    for (let i = 1; i <= r.nodeCount; i++) {
      for (let j = i + 1; j <= r.nodeCount; j++) {
        const p1 = pos[i], p2 = pos[j];
        const key = `${i}-${j}`;
        const isCut = cutSet.has(key);
        const mx = (p1.x + p2.x) / 2, my = (p1.y + p2.y) / 2;
        if (isCut) {
          parts.push(`<line class="link-line" x1="${p1.x}" y1="${p1.y}" x2="${p2.x}" y2="${p2.y}" stroke="#f43f5e" stroke-opacity="0.55" stroke-width="1.7" stroke-dasharray="5 5"/>`);
          parts.push(`<circle cx="${mx}" cy="${my}" r="6" fill="#0b0f17" stroke="#f43f5e" stroke-width="1.3"/>`);
          parts.push(`<text x="${mx}" y="${my + 3.5}" text-anchor="middle" fill="#fda4af" font-size="9" font-weight="700">×</text>`);
        } else {
          parts.push(`<line class="link-line" x1="${p1.x}" y1="${p1.y}" x2="${p2.x}" y2="${p2.y}" stroke="#2b384d" stroke-width="1.4"/>`);
        }
        parts.push(`<line class="link-hit" data-a="${i}" data-b="${j}" x1="${p1.x}" y1="${p1.y}" x2="${p2.x}" y2="${p2.y}"><title>Click to ${isCut ? "restore" : "partition"} link N${i} ↔ N${j}</title></line>`);
      }
    }

    // Queued in-flight dots (when auto-deliver is off)
    (r.inFlight || []).forEach((m, idx) => {
      const p1 = pos[m.from], p2 = pos[m.to];
      if (!p1 || !p2) return;
      const frac = 0.25 + ((idx % 5) * 0.11);
      const x = p1.x + (p2.x - p1.x) * frac;
      const y = p1.y + (p2.y - p1.y) * frac;
      const col = MSG_COLORS[m.type] || "#94a3b8";
      parts.push(`<g><circle cx="${x}" cy="${y}" r="5.5" fill="${col}" stroke="#0b0f17" stroke-width="1.5"/><title>${esc(m.type)} N${m.from}→N${m.to} T${m.term} idx=${m.index}</title></g>`);
    });

    // Animated packets layer
    parts.push(`<g id="pkt-layer"></g>`);

    // Nodes
    r.nodes.forEach((n) => {
      const p = pos[n.id];
      const isSelected = n.id === state.selectedNodeId;
      let stroke = "#38bdf8", fill = "#101a28", glow = "";
      if (!n.alive) { stroke = "#f43f5e"; fill = "#1f1015"; }
      else if (n.state === "Leader") { stroke = "#f59e0b"; fill = "#231c0d"; glow = `<circle class="leader-ring" cx="${p.x}" cy="${p.y}" r="39" fill="none" stroke="#f59e0b" stroke-width="2"/>`; }
      else if (n.state === "Candidate") { stroke = "#a78bfa"; fill = "#191326"; }

      const selRing = isSelected ? `<circle cx="${p.x}" cy="${p.y}" r="43" fill="none" stroke="#e6edf3" stroke-opacity="0.55" stroke-width="1.2" stroke-dasharray="3 3"/>` : "";
      const roleShort = !n.alive ? "DOWN" : n.state.toUpperCase();
      parts.push(`
        <g class="node-g" data-node="${n.id}">
          ${selRing}
          ${glow}
          <circle class="node-body" cx="${p.x}" cy="${p.y}" r="32" fill="${fill}" stroke="${stroke}" stroke-width="2.4"/>
          <text x="${p.x}" y="${p.y - 6}" text-anchor="middle" fill="#e6edf3" font-size="14" font-weight="700" font-family="var(--mono)">N${n.id}</text>
          <text x="${p.x}" y="${p.y + 8}" text-anchor="middle" fill="${stroke}" font-size="9" font-weight="700" letter-spacing="0.06em">${roleShort}</text>
          <text x="${p.x}" y="${p.y + 20}" text-anchor="middle" fill="#94a3b8" font-size="9.5" font-family="var(--mono)">T${n.term} · C${n.commit}</text>
        </g>
      `);
    });

    svg.innerHTML = parts.join("");

    svg.querySelectorAll(".node-g").forEach((el) => {
      el.addEventListener("click", () => {
        state.selectedNodeId = Number(el.dataset.node);
        renderSelectedNode();
        renderLogStrips();
        renderTopologySVG();
      });
    });
    svg.querySelectorAll(".link-hit").forEach((el) => {
      el.addEventListener("click", async () => {
        const a = Number(el.dataset.a), b = Number(el.dataset.b);
        state.raft = await api("/api/raft/link/toggle", { method: "POST", body: JSON.stringify({ a, b }) });
        renderRaft();
      });
    });
  }

  function animatePackets() {
    const r = state.raft;
    const layer = document.getElementById("pkt-layer");
    if (r && layer) {
      const pos = nodePositions(r.nodeCount);
      const now = performance.now();
      state.animatedPackets = state.animatedPackets.filter((pk) => now - pk.start < pk.dur);
      const html = state.animatedPackets.map((pk) => {
        const p1 = pos[pk.from], p2 = pos[pk.to];
        if (!p1 || !p2) return "";
        const t = Math.min(1, (now - pk.start) / pk.dur);
        const fail = pk.status === "dropped" || pk.status === "partitioned" || pk.status === "target-down";
        const travel = fail ? Math.min(t, 0.5) : t;
        const x = p1.x + (p2.x - p1.x) * travel;
        const y = p1.y + (p2.y - p1.y) * travel;
        const op = fail ? Math.max(0, 1 - (t - 0.35) * 1.6) : 1 - Math.max(0, t - 0.8) * 5;
        const col = fail ? "#f43f5e" : (pk.reject ? "#fbbf24" : (MSG_COLORS[pk.type] || "#e2e8f0"));
        const lbl = pk.type.replace("Msg", "");
        return `<g opacity="${op.toFixed(2)}"><circle cx="${x}" cy="${y}" r="4.5" fill="${col}"/><text x="${x}" y="${y - 7}" text-anchor="middle" fill="${col}" font-size="8.5" font-family="var(--mono)" font-weight="600">${esc(lbl)}</text></g>`;
      }).join("");
      layer.innerHTML = html;
    }
    requestAnimationFrame(animatePackets);
  }
  requestAnimationFrame(animatePackets);

  function renderSelectedNode() {
    const r = state.raft;
    const n = r.nodes.find((x) => x.id === state.selectedNodeId) || r.nodes[0];
    if (!n) return;
    state.selectedNodeId = n.id;
    $("#subtab-node-id").textContent = "N" + n.id;

    const badgeCls = !n.alive ? "badge-err" : n.state === "Leader" ? "badge-warn" : n.state === "Candidate" ? "badge-info" : "badge-info";
    $("#inspector-node-head").innerHTML = `
      <div class="node-title">Node N${n.id} <span class="badge ${badgeCls}">${n.alive ? n.state.toUpperCase() : "CRASHED"}</span></div>
    `;

    const isLeader = n.alive && n.state === "Leader";
    $("#inspector-node-actions").innerHTML = `
      <button class="btn btn-sm ${n.alive ? "btn-danger-ghost" : "btn-primary"}" id="act-toggle-alive">${n.alive ? "Kill Node" : "Restart Node"}</button>
      <button class="btn btn-sm" id="act-campaign" ${!n.alive ? "disabled" : ""}>Campaign</button>
      <button class="btn btn-sm" id="act-isolate">Isolate / Rejoin</button>
      ${r.leader && r.leader !== n.id && n.alive ? `<button class="btn btn-sm" id="act-transfer">Transfer Leader Here</button>` : ""}
    `;
    $("#act-toggle-alive").onclick = async () => {
      state.raft = await api("/api/raft/node/toggle", { method: "POST", body: JSON.stringify({ nodeId: n.id }) });
      renderRaft();
    };
    $("#act-campaign").onclick = async () => {
      try {
        state.raft = await api("/api/raft/campaign", { method: "POST", body: JSON.stringify({ nodeId: n.id }) });
        renderRaft();
      } catch (err) { toast(err.message, "err"); }
    };
    $("#act-isolate").onclick = async () => {
      state.raft = await api("/api/raft/node/isolate", { method: "POST", body: JSON.stringify({ nodeId: n.id }) });
      renderRaft();
    };
    const tr = $("#act-transfer");
    if (tr) tr.onclick = async () => {
      try {
        state.raft = await api("/api/raft/transfer", { method: "POST", body: JSON.stringify({ targetId: n.id }) });
        renderRaft();
      } catch (err) { toast(err.message, "err"); }
    };

    $("#inspector-node-meta").innerHTML = `
      <div class="mini-stat"><div class="k">Term</div><div class="v">${n.term}</div></div>
      <div class="mini-stat"><div class="k">Vote</div><div class="v">${n.vote ? "N" + n.vote : "—"}</div></div>
      <div class="mini-stat"><div class="k">Lead</div><div class="v">${n.lead ? "N" + n.lead : "—"}</div></div>
      <div class="mini-stat"><div class="k">Last Idx</div><div class="v">${n.lastIndex}</div></div>
      <div class="mini-stat"><div class="k">Commit</div><div class="v">${n.commit}</div></div>
      <div class="mini-stat"><div class="k">Applied</div><div class="v">${n.applied}</div></div>
    `;

    // Progress table
    if (isLeader && n.progress && n.progress.length) {
      const rows = n.progress.map((pr) => `
        <tr><td>N${pr.id}${pr.id === n.id ? " (self)" : ""}</td><td>${pr.match}</td><td>${pr.next}</td></tr>
      `).join("");
      $("#inspector-progress").innerHTML = `<table class="prs-table"><thead><tr><th>Peer</th><th>Match</th><th>Next</th></tr></thead><tbody>${rows}</tbody></table>`;
    } else {
      $("#inspector-progress").innerHTML = `<div class="muted">${isLeader ? "No peers" : "Tracked only on the current Leader."}</div>`;
    }

    // Applied KV state machine
    const keys = Object.keys(n.kvState || {}).sort();
    if (keys.length === 0) {
      $("#inspector-kv-state").innerHTML = `<div class="muted">Empty. Propose <code>PUT k=v</code> or <code>DEL k</code> to apply entries.</div>`;
    } else {
      const rows = keys.map((k) => `<tr><td>${esc(k)}</td><td>${esc(n.kvState[k])}</td></tr>`).join("");
      $("#inspector-kv-state").innerHTML = `<table class="prs-table"><thead><tr><th>Key</th><th>Value</th></tr></thead><tbody>${rows}</tbody></table>`;
    }
  }

  function renderLogStrips() {
    const r = state.raft;
    const seenTerms = new Set();
    r.nodes.forEach((n) => (n.log || []).forEach((e) => seenTerms.add(e.term)));
    const sortedTerms = Array.from(seenTerms).sort((a, b) => a - b);
    $("#term-legend").innerHTML = sortedTerms.map((t) => {
      const c = TERM_COLORS[t % TERM_COLORS.length];
      return `<span class="term-pill" style="background:${c.bg};border-color:${c.border};color:${c.text}">T${t}</span>`;
    }).join("");

    $("#log-strips").innerHTML = r.nodes.map((n) => {
      const cls = ["log-row"];
      if (n.id === state.selectedNodeId) cls.push("selected");
      if (!n.alive) cls.push("down");
      const roleCol = !n.alive ? "var(--down)" : n.state === "Leader" ? "var(--leader)" : n.state === "Candidate" ? "var(--candidate)" : "var(--follower)";
      const cells = (n.log || []).map((e) => {
        const tc = TERM_COLORS[e.term % TERM_COLORS.length];
        const cellCls = ["log-cell"];
        if (e.committed) cellCls.push("committed");
        if (e.divergent) cellCls.push("divergent");
        if (e.entryType === "noop") cellCls.push("noop");
        return `
          <div class="${cellCls.join(" ")}" style="background:${tc.bg};border-color:${e.divergent ? "var(--down)" : tc.border}" title="Index #${e.index} · Term ${e.term} · ${e.committed ? "Committed" : "Uncommitted"}${e.divergent ? " · DIVERGENT" : ""}">
            <div class="idx"><span>#${e.index}</span><span>T${e.term}</span></div>
            <div class="cmd">${esc(e.data)}</div>
          </div>
        `;
      }).join("");
      return `
        <div class="${cls.join(" ")}" data-row-node="${n.id}" style="cursor:pointer">
          <div class="log-node-meta">
            <div class="log-node-name"><span style="width:7px;height:7px;border-radius:50%;background:${roleCol}"></span>N${n.id} <span class="muted" style="margin:0;font-weight:500">${n.alive ? n.state : "Down"}</span></div>
            <div class="log-node-sub">T${n.term} · C${n.commit} · A${n.applied}</div>
          </div>
          <div class="log-cells">${cells || `<span class="muted" style="padding:6px">No log entries yet</span>`}</div>
        </div>
      `;
    }).join("");

    $$("[data-row-node]").forEach((el) => {
      el.addEventListener("click", () => {
        state.selectedNodeId = Number(el.dataset.rowNode);
        renderSelectedNode();
        renderLogStrips();
        renderTopologySVG();
      });
    });
  }

  function renderReadyLog() {
    const list = (state.raft.readyLog || []).slice(0, 30);
    if (!list.length) {
      $("#ready-list").innerHTML = `<div class="muted">Waiting for RawNode.Ready() events…</div>`;
      return;
    }
    $("#ready-list").innerHTML = list.map((rd) => {
      const lines = [];
      if (rd.softState) lines.push(`SoftState: ${esc(rd.softState)}`);
      if (rd.hardState) lines.push(`HardState: ${esc(rd.hardState)}`);
      if (rd.entries && rd.entries.length) lines.push(`Entries: [${rd.entries.map(esc).join(", ")}]`);
      if (rd.committedEntries && rd.committedEntries.length) lines.push(`Committed: [${rd.committedEntries.map(esc).join(", ")}]`);
      if (rd.messages && rd.messages.length) lines.push(`Messages: ${rd.messages.length} (${esc(rd.messages.slice(0, 2).join("; "))}${rd.messages.length > 2 ? "…" : ""})`);
      return `
        <div class="ready-item">
          <div class="ready-head"><strong>N${rd.nodeId} Ready()</strong><span class="muted">tick ${rd.tick}</span></div>
          <div>${lines.join("<br/>")}</div>
        </div>
      `;
    }).join("");
  }

  function renderRaftMessages() {
    if (!state.raft) return;
    const hideHB = $("#chk-hide-hb").checked;
    const list = (state.raft.messages || []).filter((m) => !hideHB || (m.type !== "MsgHB" && m.type !== "MsgHBResp"));
    $("#msg-count").textContent = `${list.length} events`;
    $("#msg-list").innerHTML = list.slice(0, 50).map((m) => {
      const cls = ["msg-item"];
      if (m.status !== "delivered") cls.push("dropped");
      if (m.reject) cls.push("reject");
      const col = MSG_COLORS[m.type] || "#94a3b8";
      return `
        <div class="${cls.join(" ")}">
          <div class="msg-head">
            <span style="color:${col};font-weight:600">${esc(m.type)} N${m.from}→N${m.to}</span>
            <span class="muted">${esc(m.status)}${m.reject ? " · REJECT" : ""}</span>
          </div>
          <div class="muted">T${m.term} · idx=${m.index} · logT=${m.logTerm} · cmt=${m.commit}${m.entryCount ? ` · ents=${m.entryCount}` : ""}</div>
        </div>
      `;
    }).join("");
  }

  // ==================== LIVE KV WORKBENCH ====================
  async function refreshKVStatus() {
    try {
      const st = await api("/api/kv/status");
      state.kvStatus = st;
      const ind = $("#pill-kv-ind");
      if (st.connected) {
        ind.className = "indicator ok";
        $("#pill-kv-text").textContent = `gRPC: ${st.addr}`;
        $("#kv-stat-conn").innerHTML = `<span style="color:var(--ok)">Connected</span>`;
      } else {
        ind.className = "indicator err";
        $("#pill-kv-text").textContent = `gRPC: offline`;
        $("#kv-stat-conn").innerHTML = `<span style="color:var(--down)">${esc(st.state)}</span>`;
      }
      $("#kv-stat-lat").textContent = st.connected ? st.latencyMs.toFixed(2) + " ms" : "—";
      $("#kv-stat-rpcs").textContent = st.rpcCount;
    } catch (_) {
      $("#pill-kv-ind").className = "indicator err";
      $("#pill-kv-text").textContent = "gRPC: error";
    }
  }

  function showKVResult(text, ok) {
    const box = $("#kv-result-box");
    box.hidden = false;
    box.className = "result-box " + (ok ? "ok" : "err");
    box.textContent = text;
  }

  function setGrpcurl(cmd) {
    state.lastGrpcurl = cmd || "";
    $("#kv-grpcurl").textContent = cmd || "Run an operation to see its grpcurl command.";
  }

  $$(".cf-tab").forEach((btn) => {
    btn.addEventListener("click", () => {
      state.activeCF = btn.dataset.cf;
      $$(".cf-tab").forEach((b) => b.classList.toggle("active", b === btn));
      $("#kv-stat-cf").textContent = state.activeCF;
      $("#lbl-table-cf").textContent = state.activeCF;
      runKVScan(true);
    });
  });

  $("#form-reconnect").addEventListener("submit", async (e) => {
    e.preventDefault();
    const addr = $("#inp-kv-addr").value.trim();
    const st = await api("/api/kv/reconnect", { method: "POST", body: JSON.stringify({ addr }) });
    toast(st.connected ? `Connected to ${addr}` : `Could not reach ${addr}`, st.connected ? "ok" : "err");
    refreshKVStatus();
  });

  $("#btn-kv-put").addEventListener("click", async () => {
    const key = $("#inp-kv-key").value;
    const value = $("#inp-kv-val").value;
    const encoding = $("#sel-kv-enc").value;
    if (!key) { toast("Key cannot be empty.", "err"); return; }
    try {
      const res = await api("/api/kv/put", { method: "POST", body: JSON.stringify({ cf: state.activeCF, key, value, encoding }) });
      setGrpcurl(res.grpcurl);
      showKVResult(`RawPut OK (${res.latencyMs.toFixed(2)} ms)\nCF=${state.activeCF} key=${key}`, true);
      runKVScan(true);
      refreshRPCHistory();
      refreshKVStatus();
    } catch (err) {
      if (err.data && err.data.grpcurl) setGrpcurl(err.data.grpcurl);
      showKVResult("RawPut Error: " + err.message, false);
    }
  });

  $("#btn-kv-get").addEventListener("click", async () => {
    const key = $("#inp-kv-key").value;
    const encoding = $("#sel-kv-enc").value;
    if (!key) { toast("Key cannot be empty.", "err"); return; }
    try {
      const res = await api("/api/kv/get", { method: "POST", body: JSON.stringify({ cf: state.activeCF, key, encoding }) });
      setGrpcurl(res.grpcurl);
      if (res.notFound) {
        showKVResult(`NotFound=true (${res.latencyMs.toFixed(2)} ms)\nCF=${state.activeCF} key=${key}`, true);
      } else {
        const e = res.entry;
        $("#inp-kv-val").value = encoding === "hex" ? e.valHex : encoding === "base64" ? e.valB64 : e.valUtf8;
        showKVResult(`RawGet OK (${res.latencyMs.toFixed(2)} ms)\nBadgerKey: ${e.badgerKey}\nUTF-8: ${e.valUtf8}\nHex:   ${e.valHex}\nSize:  ${e.valBytes} B`, true);
      }
      refreshRPCHistory();
    } catch (err) {
      showKVResult("RawGet Error: " + err.message, false);
    }
  });

  $("#btn-kv-del").addEventListener("click", async () => {
    const key = $("#inp-kv-key").value;
    const encoding = $("#sel-kv-enc").value;
    if (!key) { toast("Key cannot be empty.", "err"); return; }
    try {
      const res = await api("/api/kv/delete", { method: "POST", body: JSON.stringify({ cf: state.activeCF, key, encoding }) });
      setGrpcurl(res.grpcurl);
      showKVResult(`RawDelete OK (${res.latencyMs.toFixed(2)} ms)\nCF=${state.activeCF} key=${key}`, true);
      runKVScan(true);
      refreshRPCHistory();
    } catch (err) {
      showKVResult("RawDelete Error: " + err.message, false);
    }
  });

  async function runKVScan(quiet) {
    const startKey = $("#inp-scan-start").value;
    const limit = Number($("#inp-scan-limit").value) || 100;
    const encoding = $("#sel-kv-enc").value;
    try {
      const qs = new URLSearchParams({ cf: state.activeCF, startKey, limit: String(limit), encoding });
      const res = await api("/api/kv/scan?" + qs.toString());
      state.scannedEntries = res.entries || [];
      $("#kv-stat-keys").textContent = state.scannedEntries.length;
      if (!quiet) {
        setGrpcurl(res.grpcurl);
        showKVResult(`RawScan OK: ${res.count} kv(s) in ${res.latencyMs.toFixed(2)} ms`, true);
      } else if (!state.lastGrpcurl) {
        setGrpcurl(res.grpcurl);
      }
      renderKVTable();
      refreshRPCHistory();
    } catch (err) {
      if (!quiet) showKVResult("RawScan Error: " + err.message, false);
    }
  }

  $("#btn-kv-scan").addEventListener("click", () => runKVScan(false));
  $("#inp-kv-filter").addEventListener("input", renderKVTable);
  $("#sel-val-disp").addEventListener("change", renderKVTable);

  $("#btn-kv-seed").addEventListener("click", async () => {
    try {
      const res = await api("/api/kv/seed", { method: "POST", body: "{}" });
      toast(`Seeded ${res.seeded} sample keys across default, write, and lock CFs.`, "ok");
      runKVScan(false);
    } catch (err) {
      toast("Seed failed: " + err.message, "err");
    }
  });

  $("#btn-kv-export").addEventListener("click", () => {
    const blob = new Blob([JSON.stringify(state.scannedEntries, null, 2)], { type: "application/json" });
    const a = document.createElement("a");
    a.href = URL.createObjectURL(blob);
    a.download = `tessera-${state.activeCF}.json`;
    a.click();
    URL.revokeObjectURL(a.href);
  });

  $("#btn-copy-grpcurl").addEventListener("click", () => {
    const txt = $("#kv-grpcurl").textContent;
    if (navigator.clipboard) navigator.clipboard.writeText(txt).then(() => toast("Copied grpcurl command.", "ok"));
  });

  $("#btn-clear-rpc").addEventListener("click", async () => {
    await api("/api/kv/history", { method: "DELETE" });
    refreshRPCHistory();
  });

  function renderKVTable() {
    const filter = ($("#inp-kv-filter").value || "").toLowerCase();
    const disp = $("#sel-val-disp").value;
    const rows = state.scannedEntries.filter((e) => !filter || e.keyUtf8.toLowerCase().includes(filter) || e.keyHex.toLowerCase().includes(filter));
    if (!rows.length) {
      $("#kv-table-body").innerHTML = `<tr><td colspan="5" class="empty-cell">No keys in <code>${esc(state.activeCF)}</code> matching filter.</td></tr>`;
      return;
    }
    $("#kv-table-body").innerHTML = rows.map((e, i) => {
      const val = disp === "hex" ? e.valHex : disp === "base64" ? e.valB64 : e.valUtf8;
      return `
        <tr>
          <td class="mono">${esc(e.keyUtf8)}</td>
          <td class="mono muted" style="font-size:11px">${esc(e.badgerKey)}</td>
          <td class="mono">${esc(val)}</td>
          <td class="num mono muted">${e.valBytes}B</td>
          <td style="white-space:nowrap">
            <button class="btn btn-sm btn-ghost" data-edit="${i}">Edit</button>
            <button class="btn btn-sm btn-danger-ghost" data-del="${i}">Del</button>
          </td>
        </tr>
      `;
    }).join("");

    $$("[data-edit]").forEach((btn) => {
      btn.addEventListener("click", () => {
        const e = rows[Number(btn.dataset.edit)];
        $("#sel-kv-enc").value = "utf8";
        $("#inp-kv-key").value = e.keyUtf8;
        $("#inp-kv-val").value = e.valUtf8;
        $("#inp-kv-key").focus();
      });
    });
    $$("[data-del]").forEach((btn) => {
      btn.addEventListener("click", async () => {
        const e = rows[Number(btn.dataset.del)];
        try {
          const res = await api("/api/kv/delete", { method: "POST", body: JSON.stringify({ cf: e.cf, key: e.keyB64, encoding: "base64" }) });
          setGrpcurl(res.grpcurl);
          toast(`Deleted ${e.keyUtf8} from ${e.cf}.`, "ok");
          runKVScan(true);
        } catch (err) { toast(err.message, "err"); }
      });
    });
  }

  function renderProbeGrid() {
    $("#probe-grid").innerHTML = PROBE_METHODS.map((pm) => {
      const res = state.probeResults[pm.method];
      let badge = `<span class="badge ${pm.impl ? "badge-ok" : "badge-off"}">${pm.impl ? "BUILT" : "STUB"}</span>`;
      let msg = "Click to call live server";
      if (res) {
        if (res.status === "OK") badge = `<span class="badge badge-ok">OK ${res.latencyMs.toFixed(1)}ms</span>`;
        else badge = `<span class="badge badge-warn">NOT IMPL</span>`;
        msg = res.message || res.status;
      }
      return `
        <div class="probe-card" data-probe="${pm.method}">
          <div class="probe-top"><span class="probe-name">${pm.method}</span>${badge}</div>
          <div class="probe-msg">${esc(msg)}</div>
        </div>
      `;
    }).join("");

    $$("[data-probe]").forEach((el) => {
      el.addEventListener("click", async () => {
        const m = el.dataset.probe;
        const res = await api("/api/kv/probe?method=" + encodeURIComponent(m));
        state.probeResults[m] = res;
        renderProbeGrid();
        refreshRPCHistory();
      });
    });
  }

  $("#btn-probe-all").addEventListener("click", async () => {
    const res = await api("/api/kv/probe?method=all");
    (res.results || []).forEach((item) => { state.probeResults[item.method] = item; });
    renderProbeGrid();
    refreshRPCHistory();
    toast("Probed all 11 TinyKv gRPC endpoints.", "ok");
  });

  async function refreshRPCHistory() {
    try {
      const data = await api("/api/kv/history");
      const events = data.events || [];
      if (!events.length) {
        $("#rpc-history-body").innerHTML = `<tr><td colspan="7" class="empty-cell">No RPCs recorded yet.</td></tr>`;
        return;
      }
      $("#rpc-history-body").innerHTML = events.slice(0, 40).map((ev) => {
        const bCls = ev.status === "OK" ? "badge-ok" : ev.status === "NOT_FOUND" ? "badge-info" : "badge-warn";
        return `
          <tr>
            <td class="muted">${esc(ev.timestamp)}</td>
            <td><strong>${esc(ev.method)}</strong></td>
            <td class="muted">${esc(ev.cf || "—")}</td>
            <td>${esc(ev.key || "—")}</td>
            <td><span class="badge ${bCls}">${esc(ev.status)}</span></td>
            <td class="num">${ev.latencyMs.toFixed(2)}ms</td>
            <td class="muted">${esc(ev.detail || "")}</td>
          </tr>
        `;
      }).join("");
    } catch (_) {}
  }

  // ==================== BOOT & POLLING ====================
  renderProbeGrid();
  async function pollRaft() {
    try {
      state.raft = await api("/api/raft/state");
      renderRaft();
    } catch (_) {}
  }

  pollRaft();
  refreshKVStatus();
  setInterval(pollRaft, 450);
  setInterval(refreshKVStatus, 3500);
})();
