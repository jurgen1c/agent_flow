export const AGENT_FLOW_RUN_INSPECTION_UI_HTML = String.raw`<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <meta name="color-scheme" content="dark">
  <title>Agent Flow run inspector</title>
  <link rel="stylesheet" href="/inspection.css">
</head>
<body>
  <header class="topbar">
    <div>
      <p class="eyebrow">Agent Flow</p>
      <h1>Run inspector</h1>
    </div>
    <div class="connection" id="connection-status" role="status">Connecting</div>
  </header>
  <section class="token-panel" id="token-panel" hidden>
    <div id="token-form">
      <label for="token-input">Inspection token</label>
      <div class="token-controls">
        <input id="token-input" type="password" autocomplete="off" required>
        <button id="token-submit" type="button">Connect</button>
      </div>
      <p>The token stays in this tab and is sent only in the inspection request header.</p>
    </div>
  </section>
  <main class="shell">
    <aside class="run-rail" aria-label="Runs">
      <div class="rail-heading">
        <div>
          <p class="eyebrow">Repository</p>
          <h2>Runs</h2>
        </div>
        <button class="icon-button" id="refresh-runs" type="button" aria-label="Refresh runs">Refresh</button>
      </div>
      <div class="queue" role="group" aria-label="Run queue">
        <button id="all-runs" aria-pressed="true">All runs</button>
        <button id="review-runs" aria-pressed="false">Needs review</button>
      </div>
      <label class="search-label" for="run-filter">Filter runs</label>
      <input class="search" id="run-filter" type="search" placeholder="ID, workflow, status">
      <div id="run-list" class="run-list" aria-live="polite"></div>
    </aside>
    <section class="workspace" id="workspace" aria-live="polite">
      <div class="center-state">
        <p class="eyebrow">Inspection</p>
        <h2>Select a run</h2>
        <p>Choose a run to inspect its progress, evidence, and decision trail.</p>
      </div>
    </section>
  </main>
  <template id="loading-template">
    <div class="center-state loading-state" role="status">
      <span class="spinner" aria-hidden="true"></span>
      <h2>Loading run state</h2>
      <p>Reading the latest durable inspection snapshot.</p>
    </div>
  </template>
  <script src="/inspection.js" defer></script>
</body>
</html>`;

export const AGENT_FLOW_RUN_INSPECTION_UI_CSS = String.raw`:root {
  color-scheme: dark;
  --bg: #0b0e12;
  --surface: #12171d;
  --surface-raised: #171e26;
  --line: #29323d;
  --line-strong: #3b4653;
  --text: #edf2f7;
  --muted: #98a6b7;
  --accent: #78dce8;
  --accent-soft: #17343b;
  --good: #78d6a3;
  --warn: #f2c572;
  --bad: #ff8f8f;
  --waiting: #b8a1ff;
  font-family: ui-sans-serif, system-ui, -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif;
}

* { box-sizing: border-box; }

body {
  margin: 0;
  min-width: 320px;
  min-height: 100vh;
  background: var(--bg);
  color: var(--text);
}

button, input, textarea { font: inherit; }
button { cursor: pointer; }

.topbar {
  min-height: 76px;
  padding: 14px 24px;
  border-bottom: 1px solid var(--line);
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 20px;
  background: rgba(11, 14, 18, 0.96);
}

h1, h2, h3, p { margin-top: 0; }
h1 { margin-bottom: 0; font-size: 1.2rem; letter-spacing: -0.01em; }
h2 { margin-bottom: 6px; font-size: 1.05rem; }
h3 { margin-bottom: 6px; font-size: 0.95rem; }

.eyebrow {
  margin-bottom: 4px;
  color: var(--muted);
  font-size: 0.68rem;
  font-weight: 700;
  letter-spacing: 0.13em;
  text-transform: uppercase;
}

.connection, .badge, .count {
  border: 1px solid var(--line-strong);
  border-radius: 999px;
  padding: 4px 9px;
  color: var(--muted);
  font-size: 0.72rem;
  font-weight: 700;
  white-space: nowrap;
}

.connection.connected { border-color: #275c43; color: var(--good); }
.connection.failed { border-color: #6b3636; color: var(--bad); }

.token-panel {
  padding: 14px 24px;
  border-bottom: 1px solid #6b4f23;
  background: #211b12;
}

.token-panel #token-form { max-width: 520px; }
.token-panel label { display: block; margin-bottom: 6px; font-size: 0.8rem; font-weight: 700; }
.token-panel p { margin: 7px 0 0; color: var(--muted); font-size: 0.76rem; }
.token-controls { display: flex; gap: 8px; }
.token-controls input { flex: 1; min-width: 0; }

input, textarea {
  width: 100%;
  border: 1px solid var(--line-strong);
  border-radius: 7px;
  padding: 9px 10px;
  outline: none;
  background: #0e1318;
  color: var(--text);
}

input:focus, textarea:focus { border-color: var(--accent); box-shadow: 0 0 0 2px rgba(120, 220, 232, 0.12); }

button {
  border: 1px solid var(--line-strong);
  border-radius: 7px;
  padding: 8px 11px;
  background: var(--surface-raised);
  color: var(--text);
}

button:hover { border-color: var(--accent); }
button:focus-visible { outline: 2px solid var(--accent); outline-offset: 2px; }

.shell {
  display: grid;
  grid-template-columns: minmax(250px, 310px) minmax(0, 1fr);
  height: calc(100vh - 76px);
  min-height: 520px;
}

.run-rail {
  min-width: 0;
  padding: 18px 14px;
  overflow: hidden;
  border-right: 1px solid var(--line);
  display: flex;
  flex-direction: column;
  background: #0e1217;
}

.rail-heading, .section-heading, .run-title-row, .card-heading, .metadata-row {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
}

.rail-heading { margin-bottom: 14px; }
.rail-heading h2 { margin-bottom: 0; }
.icon-button, .copy-button, .load-more { color: var(--accent); font-size: 0.74rem; }
.search-label { margin-bottom: 6px; color: var(--muted); font-size: 0.72rem; font-weight: 700; }
.search { margin-bottom: 12px; }

.run-list { overflow: auto; padding-right: 3px; }
.run-card {
  width: 100%;
  margin-bottom: 7px;
  padding: 11px;
  border-color: transparent;
  text-align: left;
  background: transparent;
}
.run-card:hover { background: var(--surface); }
.run-card.selected { border-color: var(--accent); background: var(--accent-soft); }
.run-card strong, .run-card small { display: block; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.run-card strong { margin: 5px 0 3px; font-size: 0.84rem; }
.run-card small { color: var(--muted); font-size: 0.72rem; }

.workspace { min-width: 0; overflow: auto; padding: 24px; }
.center-state { max-width: 480px; margin: 18vh auto 0; text-align: center; color: var(--muted); }
.center-state h2 { color: var(--text); }
.error-state { border: 1px solid #6b3636; border-radius: 10px; padding: 24px; background: #211416; }
.error-state code { color: var(--bad); }

.spinner {
  display: inline-block;
  width: 24px;
  height: 24px;
  margin-bottom: 16px;
  border: 3px solid var(--line-strong);
  border-top-color: var(--accent);
  border-radius: 50%;
  animation: spin 0.8s linear infinite;
}
@keyframes spin { to { transform: rotate(360deg); } }

.run-header { margin-bottom: 22px; }
.run-title-row { align-items: flex-start; }
.run-title { min-width: 0; }
.run-title h2 { margin-bottom: 4px; overflow-wrap: anywhere; font-size: 1.38rem; }
.run-title p { margin-bottom: 0; color: var(--muted); }
.run-badges { display: flex; flex-wrap: wrap; justify-content: flex-end; gap: 7px; }
.badge.status-completed, .badge.status-approved, .badge.status-succeeded { border-color: #275c43; color: var(--good); }
.badge.status-failed, .badge.status-rejected, .badge.status-cancelled { border-color: #6b3636; color: var(--bad); }
.badge.status-paused, .badge.status-waiting, .badge.status-requested, .badge.status-stale { border-color: #665788; color: var(--waiting); }
.badge.status-running { border-color: #25616a; color: var(--accent); }

.action-panel {
  margin: 0 0 22px;
  padding: 15px;
  border: 1px solid var(--line-strong);
  border-radius: 9px;
  background: var(--surface-raised);
}
.action-panel h3 { margin-bottom: 3px; }
.receipt-list { padding: 10px 0; font-size: 13px; }
.receipt-row { display: flex; gap: 12px; align-items: center; padding: 6px 0; flex-wrap: wrap; }
.receipt-row time { margin-left: auto; color: var(--muted); }
.receipt-row .status-uncertain { color: #ffc580; }
.action-prompt { white-space: pre-wrap; overflow-wrap: anywhere; margin: 10px 0; color: var(--text); }
.action-warning-list { margin: 12px 0; display: grid; gap: 7px; }
.action-warning { margin: 0; padding: 9px 10px; border: 1px solid var(--warn); border-radius: 5px; background: #211b12; color: var(--muted); }
.action-warning.danger { border-color: var(--bad); background: #211416; }
.action-controls { display: flex; flex-wrap: wrap; gap: 8px; align-items: flex-end; }
.action-controls button.primary { border-color: #25616a; background: var(--accent-soft); color: var(--accent); }
.action-controls button.danger { border-color: #6b3636; color: var(--bad); }
.action-controls button:disabled { cursor: not-allowed; opacity: 0.45; border-color: var(--line); }
.answer-control { flex: 1 1 320px; }
.answer-control label { display: block; margin-bottom: 6px; color: var(--muted); font-size: 0.72rem; font-weight: 700; }
.answer-control textarea { width: 100%; min-height: 84px; resize: vertical; }
.action-result { margin: 10px 0 0; color: var(--muted); }
.action-result.failed { color: var(--bad); }

.summary-grid {
  margin-top: 16px;
  display: grid;
  grid-template-columns: repeat(4, minmax(0, 1fr));
  gap: 8px;
}
.summary-item, .panel, .detail-card {
  border: 1px solid var(--line);
  border-radius: 9px;
  background: var(--surface);
}
.summary-item { padding: 11px; }
.summary-item span { display: block; color: var(--muted); font-size: 0.68rem; text-transform: uppercase; letter-spacing: 0.07em; }
.summary-item strong { display: block; margin-top: 5px; overflow-wrap: anywhere; font-size: 0.82rem; }

.tabs { display: flex; gap: 4px; overflow-x: auto; border-bottom: 1px solid var(--line); }
.tab { border: 0; border-radius: 0; padding: 10px 12px; background: transparent; color: var(--muted); white-space: nowrap; }
.tab.active { box-shadow: inset 0 -2px var(--accent); color: var(--text); }
.tab-panel { padding-top: 18px; }
.section-heading { margin-bottom: 12px; align-items: baseline; }
.section-heading h3 { margin-bottom: 0; }
.count { padding: 2px 7px; }

.panel { margin-bottom: 12px; padding: 14px; }
.panel.warning { border-color: #5c4926; background: #1e1a12; }
.panel.failure { border-color: #623638; background: #1e1416; }
.panel.empty { padding: 32px 16px; text-align: center; color: var(--muted); }
.panel p:last-child { margin-bottom: 0; }

.timeline { position: relative; margin-left: 7px; padding-left: 25px; }
.timeline::before { content: ""; position: absolute; inset: 6px auto 6px 5px; width: 1px; background: var(--line-strong); }
.timeline-entry { position: relative; margin-bottom: 10px; }
.timeline-entry::before { content: ""; position: absolute; left: -24px; top: 16px; width: 9px; height: 9px; border: 2px solid var(--bg); border-radius: 50%; background: var(--accent); }
.timeline-entry .panel { margin-bottom: 0; }

.detail-card { margin-bottom: 9px; overflow: hidden; }
.detail-card summary { padding: 12px 14px; cursor: pointer; list-style-position: inside; }
.detail-card summary:hover { background: var(--surface-raised); }
.detail-card[open] summary { border-bottom: 1px solid var(--line); }
.detail-body { padding: 14px; }

.metadata-grid { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 8px 18px; }
.metadata-row { align-items: baseline; border-bottom: 1px solid var(--line); padding: 6px 0; }
.metadata-row span { color: var(--muted); font-size: 0.72rem; }
.metadata-row code, .metadata-row strong { min-width: 0; overflow-wrap: anywhere; text-align: right; font-size: 0.76rem; }

.code-block { margin-top: 10px; }
.code-toolbar { display: flex; justify-content: flex-end; margin-bottom: 6px; }
.code-block pre {
  max-height: 420px;
  margin: 0;
  overflow: auto;
  border: 1px solid var(--line);
  border-radius: 7px;
  padding: 13px;
  background: #090c10;
  color: #d7e1eb;
  font: 0.75rem/1.55 ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
  tab-size: 2;
  white-space: pre-wrap;
  overflow-wrap: anywhere;
}
.code-block .copy-button { max-width: 100%; background: #121820; white-space: normal; text-align: left; }
.load-more { width: 100%; margin-top: 8px; }

.queue { display: flex; gap: 5px; margin-bottom: 16px; }
.queue button { flex: 1; font-size: .83rem; padding-inline: 4px; }
.queue button[aria-pressed=true] { background: var(--accent-soft); color: var(--accent); border-color: #397480; }
.run-list, .tab-panel, .action-panel, .run-header { overflow-wrap: anywhere; }
.run-badges .badge { white-space: normal; }
.run-badges { min-width: 0; }
.action-panel { background: var(--surface); border-color: var(--line); padding: 18px; }
.action-panel:empty { display: none; }
.action-panel .action-warning { border: 1px solid #684b28; border-radius: 6px; color: var(--text); }
.action-panel .action-warning.danger { border-color: #623638; }
.action-controls button { min-height: 38px; }
.action-controls .review-note { flex-basis: 100%; }
.review-note textarea { display: block; margin: 6px 0; resize: vertical; }
.review-note, .run-links, .route-label { font-size: .84rem; color: var(--muted); }
.run-links { display: flex; gap: 8px; flex-wrap: wrap; align-items: center; margin-top: 10px; }
.run-links button { padding: 5px 8px; overflow-wrap: anywhere; }
.evidence { margin: 12px 0; }
.evidence summary { color: var(--accent); cursor: pointer; padding-block: 7px; }
.evidence pre { max-height: 22rem; overflow: auto; white-space: pre-wrap; font-size: .85rem; line-height: 1.6; padding: 12px; background: var(--bg); }
.evidence small { display: block; color: var(--muted); overflow-wrap: anywhere; }
.workflow-path { padding: 0; list-style: none; }
.workflow-path li { display: grid; grid-template-columns: 18px minmax(0,1fr) auto; align-items: baseline; gap: 10px; position: relative; padding: 12px 6px; }
.workflow-path li::before { content: ""; border-radius: 50%; width: 8px; height: 8px; border: 2px solid var(--muted); }
.workflow-path li:not(:last-child)::after { content: ""; position: absolute; left: 11px; top: 28px; bottom: -10px; width: 1px; background: var(--line-strong); }
.workflow-path li.current { color: var(--accent); background: var(--accent-soft); }
.workflow-path li.current::before { background: var(--accent); border-color: var(--accent); }
.workflow-path li.done::before { background: var(--good); border-color: var(--good); }
.route-label { display: block; margin-top: 5px; }
.summary-item { border: none; background: transparent; padding: 5px 0; }
.run-rail .run-card.selected { border-color: #397480; }
@media (max-width: 900px) {
  .summary-grid { grid-template-columns: repeat(2, minmax(0, 1fr)); }
  .metadata-grid { grid-template-columns: 1fr; }
}

@media (max-width: 680px) {
  .topbar { padding-inline: 16px; }
  .shell { display: block; height: auto; }
  .run-rail { height: 300px; border-right: 0; border-bottom: 1px solid var(--line); }
  .workspace { min-height: 520px; padding: 18px 14px; }
  .run-title-row { display: block; }
  .run-badges { justify-content: flex-start; margin-top: 12px; }
  .summary-grid { grid-template-columns: 1fr 1fr; }
}

@media (prefers-reduced-motion: reduce) {
  .spinner { animation: none; }
}`;

export const AGENT_FLOW_RUN_INSPECTION_UI_JAVASCRIPT = String.raw`(function () {
  "use strict";

  var TOKEN_HEADER = "x-agent-flow-token";
  var RUN_ID_HEADER = "x-agent-flow-run-id";
  var EVENT_PAGE_SIZE = 100;
  var state = {
    token: tokenFromFragment(),
    runs: [],
    selectedRunId: null,
    model: null,
    sectionViews: {},
    listRequestId: 0,
    loadingList: false,
    detailRequestId: 0
  };
  var elements = {
    connection: document.getElementById("connection-status"),
    tokenPanel: document.getElementById("token-panel"),
    tokenSubmit: document.getElementById("token-submit"),
    tokenInput: document.getElementById("token-input"),
    refresh: document.getElementById("refresh-runs"),
    filter: document.getElementById("run-filter"),
    runList: document.getElementById("run-list"),
    workspace: document.getElementById("workspace"),
    loadingTemplate: document.getElementById("loading-template")
  };

  elements.tokenSubmit.addEventListener("click", connectToken);
  elements.tokenInput.addEventListener("keydown", function (event) {
    if (event.key === "Enter") connectToken();
  });

  function connectToken() {
    var token = elements.tokenInput.value;
    if (!token) return;
    state.token = token;
    elements.tokenPanel.hidden = true;
    void loadRuns();
  }
  elements.refresh.addEventListener("click", function () { void loadRuns(state.selectedRunId); });
  var searchTimer;
  elements.filter.addEventListener("input", function () {
    clearTimeout(searchTimer);
    state.listRequestId += 1;
    state.listMessage = "Loading runs…";
    renderRunList();
    searchTimer = setTimeout(function () { void loadRuns(null, true); }, 200);
  });
  ["all-runs", "review-runs"].forEach(function (id) {
    document.getElementById(id).onclick = function () {
      state.review = id === "review-runs";
      document.getElementById("all-runs").setAttribute("aria-pressed", String(!state.review));
      document.getElementById("review-runs").setAttribute("aria-pressed", String(state.review));
      void loadRuns(null, true);
    };
  });
  setInterval(poll, 1500);
  document.addEventListener("visibilitychange", poll);
  window.addEventListener("focus", poll);

  async function poll() {
    if (!state.token || document.hidden || state.polling || !elements.tokenPanel.hidden) return;
    state.polling = true;
    var current = state.model;
    var request = state.detailRequestId;
    try {
      if (!state.loadingList && (!state.lastList || Date.now() - state.lastList > 5000)) await loadRuns(null, true);
      if (!current || request !== state.detailRequestId || current !== state.model) return;
      var runId = current.run.id;
      var headers = Object.fromEntries([[RUN_ID_HEADER, encodeURIComponent(runId)]]);
      var overview = await api("/api/run?section=overview", headers);
      if (request !== state.detailRequestId || current !== state.model) return;
      var changed = overview.lastSequence !== current.lastSequence || overview.run.updatedAt !== current.run.updatedAt ||
        overview.run.status !== current.run.status || overview.run.currentStepId !== current.run.currentStepId;
      // Evidence files and nested workflows can change without a parent event.
      var recheck = (current.run.status === "paused" || (current.actionSnapshot.receipts || []).some(function(r) { return r.status === "running"; })) && Date.now() - (current.checkedAt || 0) >= 5000;
      if (changed || recheck || current.actionSnapshot.pendingRefresh) {
        var details = await readRunDetails(headers, overview);
        if (overview !== details[0]) changed = true;
        overview = details[0];
        var snapshot = details[1];
        if (request !== state.detailRequestId || current !== state.model) return;
        current.checkedAt = Date.now();
        if (JSON.stringify(snapshot.receipts) !== JSON.stringify(current.actionSnapshot.receipts)) {
          current.actionSnapshot.receipts = snapshot.receipts;
          elements.workspace.querySelector(".receipt-list").replaceWith(renderReceipts(snapshot));
        }
        if (snapshot.guard !== current.actionSnapshot.guard ||
            JSON.stringify(snapshot.actions) !== JSON.stringify(current.actionSnapshot.actions)) {
          changed = true;
          var panel = elements.workspace.querySelector(".action-panel");
          current.actionDraft = pendingActionDraft(current.actionSnapshot, snapshot, panel, current.actionDraft);
          current.actionSnapshot = snapshot;
          panel.replaceWith(renderActionPanel(snapshot, current.actionDraft));
        }
      }
      if (changed) {
        Object.assign(current, overview);
        elements.workspace.querySelector(".run-header").replaceWith(runHeader(current.run));
        state.runs = state.runs.map(function (run) { return run.id === runId ? current.run : run; });
        renderRunList();
        Object.keys(state.sectionViews).forEach(function (id) {
          var view = state.sectionViews[id];
          if (id === "timeline") return;
          view.stale = true;
          if (!view.panel.hidden && !view.loading) void loadSection(id);
        });
      } else if (overview.provider !== current.provider || overview.attempt !== current.attempt ||
          JSON.stringify(overview.children) !== JSON.stringify(current.children) ||
          JSON.stringify(overview.budgets) !== JSON.stringify(current.budgets)) {
        Object.assign(current, overview);
        elements.workspace.querySelector(".run-header").replaceWith(runHeader(current.run));
      } else if (current.run.startedAt && !current.run.finishedAt) {
        elements.workspace.querySelector(".summary-grid").replaceWith(summaryGrid(current.run));
      }
      var timeline = state.sectionViews.timeline;
      refreshVisibleTimeline(timeline, current);
      setConnection("Connected", "connected");
    } catch (error) {
      if (request === state.detailRequestId) {
        if (error.status === 403) requireToken("Reconnect with a valid inspection token.");
        else setConnection("Retrying…", "failed");
      }
    } finally { state.polling = false; }
  }

  function refreshVisibleTimeline(view, model) {
    if (view && !view.panel.hidden && view.loaded && !view.loading && view.nextOffset === null &&
        model.lastSequence > (view.sequence || 0)) void loadSection("timeline", true);
  }

  function pendingActionDraft(previous, next, panel, draft) {
    // Runtime availability is added after the guard is computed. A different
    // interaction, run, or evidence snapshot must never inherit a draft.
    if (!next.waiting || !next.guard || previous.guard !== next.guard || previous.runId !== next.runId ||
        next.readOnly || JSON.stringify(previous.waiting) !== JSON.stringify(next.waiting)) return null;
    var answer = panel.querySelector("#run-action-answer");
    var note = panel.querySelector(".review-note textarea");
    return { answer: answer ? answer.value : draft && draft.answer, note: note ? note.value : draft && draft.note };
  }

  async function readRunDetails(headers, overview) {
    // A transition can fall between the two read transactions. Retry once,
    // then withhold controls and let the next poll catch up on a busy run.
    for (var attempt = 0; attempt < 2; attempt++) {
      var pair = await Promise.all([
        overview || api("/api/run?section=overview", headers),
        api("/api/run/actions", headers)
      ]);
      var run = pair[0].run;
      var snapshot = pair[1];
      if (snapshot.status === run.status && snapshot.updatedAt === run.updatedAt) return pair;
      overview = null;
    }
    return [pair[0], { pendingRefresh: true, actions: [], receipts: [], warnings: [] }];
  }

  if (state.token) {
    elements.tokenPanel.hidden = true;
    void loadRuns();
  } else {
    requireToken("Enter the inspection token to load run state.");
  }

  function tokenFromFragment() {
    var fragment = location.hash.slice(1);
    if (!fragment) return "";
    var params = new URLSearchParams(fragment);
    var token = params.get("token");
    if (!token) {
      try { token = decodeURIComponent(fragment); } catch (_) { return ""; }
    }
    if (!token) return "";
    history.replaceState(null, "", location.pathname + location.search);
    return token;
  }

  async function api(path, headers, requestOptions) {
    var options = requestOptions || {};
    var response = await fetch(path, {
      method: options.method || "GET",
      headers: Object.assign({}, headers, options.headers, Object.fromEntries([[TOKEN_HEADER, state.token]])),
      body: options.body,
      cache: "no-store"
    });
    var body;
    try { body = await response.json(); } catch (_) { body = null; }
    if (!response.ok) {
      var error = new Error(body && body.error ? body.error : "Inspection request failed with status " + response.status + ".");
      error.status = response.status;
      error.code = body && body.code ? body.code : "INSPECTION_REQUEST_FAILED";
      throw error;
    }
    return body;
  }

  async function loadRuns(preferredRunId, railOnly, cursor) {
    var requestId = ++state.listRequestId;
    // Only selectRun supersedes pending details. A filter change may
    // replace this list request before it starts a new selection.
    var selection = state.detailRequestId;
    if (!railOnly) {
      setConnection("Connecting", "");
      renderRailState("Loading runs…");
    }
    state.lastList = Date.now();
    state.loadingList = true;
    try {
      var params = new URLSearchParams({ q: elements.filter.value.trim(), review: state.review ? "1" : "0" });
      var query = params.toString();
      if (query !== state.listQuery) {
        cursor = null;
        state.listMessage = "Loading runs…";
        renderRunList();
      }
      // Rebuild the loaded range on poll. Runs can enter or leave a filter
      // anywhere in the list, so publish only after all pages have arrived.
      var limit = query === state.listQuery ? state.listLimit : 50;
      var runs = cursor ? state.runs.slice() : [];
      if (cursor) limit += 50;
      do {
        params.set("limit", String(Math.min(200, limit - runs.length)));
        if (cursor) params.set("before", cursor);
        var body = await api("/api/runs?" + params);
        if (requestId !== state.listRequestId) return;
        runs.push.apply(runs, body.runs);
        cursor = body.nextCursor;
      } while (cursor && runs.length < limit && body.runs.length);
      state.runs = runs;
      state.listMessage = null;
      state.listQuery = query;
      state.listLimit = limit;
      state.nextCursor = cursor;
      setConnection("Connected", "connected");
      elements.tokenPanel.hidden = true;
      renderRunList();
      if (railOnly || selection !== state.detailRequestId) return;
      var target = preferredRunId || state.selectedRunId;
      if (target) {
        await selectRun(target);
      } else if (state.runs.length === 0) {
        renderWorkspaceState("No runs yet", "Run a workflow, then refresh to inspect its durable state.");
      } else {
        renderWorkspaceState("Select a run", "Choose a run to inspect its progress, evidence, and decision trail.");
      }
    } catch (error) {
      if (requestId !== state.listRequestId) return;
      if (error.status === 403) {
        requireToken("The inspection token was missing or invalid.");
        return;
      }
      setConnection("Load failed", "failed");
      state.listMessage = "Could not load runs. Refresh to retry.";
      renderRunList();
      // The selected run loads and polls independently of the list. Keep
      // its workspace, including pending decisions, attached during retries.
      if (railOnly || state.selectedRunId) return;
      renderError(error, function () { void loadRuns(); });
    } finally {
      if (requestId === state.listRequestId) state.loadingList = false;
    }
  }

  function requireToken(message) {
    setConnection("Token required", "failed");
    elements.tokenPanel.hidden = false;
    elements.tokenPanel.querySelector("p").textContent = message + " It stays in this tab and is sent only in the inspection request header.";
    elements.tokenInput.focus();
    renderRailState("Connect to load runs.");
  }

  function renderRunList() {
    if (state.listMessage) return renderRailState(state.listMessage);
    var scroll = elements.runList.scrollTop;
    var focus = elements.runList.contains(document.activeElement) ? document.activeElement.dataset.runId : null;
    elements.runList.replaceChildren();
    var query = elements.filter.value.trim().toLowerCase();
    var runs = state.runs.filter(function (run) {
      return !query || [run.id, run.workflowName, run.status, run.currentStepId]
        .filter(Boolean).join(" ").toLowerCase().includes(query);
    });
    if (runs.length === 0) {
      renderRailState(state.runs.length === 0 ? (state.review ? "No pending reviews." : "No runs available.") : "No runs match this filter.");
      return;
    }
    runs.forEach(function (run) {
      var button = node("button", "run-card" + (state.selectedRunId === run.id ? " selected" : ""));
      button.type = "button";
      button.dataset.runId = run.id;
      button.append(statusBadge(run.status), textNode("strong", run.workflowName), textNode("small", run.id));
      button.append(textNode("small", run.currentStepId ? "Current: " + run.currentStepId : "Updated " + formatDate(run.updatedAt)));
      button.addEventListener("click", function () { void selectRun(run.id); });
      elements.runList.append(button);
      if (focus === run.id) button.focus({ preventScroll: true });
    });
    if (state.nextCursor) {
      var more = textNode("button", "Load older runs", "load-more");
      more.onclick = function () { void loadRuns(null, true, state.nextCursor); };
      elements.runList.append(more);
    }
    elements.runList.scrollTop = scroll;
  }

  async function selectRun(runId) {
    var requestId = ++state.detailRequestId;
    state.selectedRunId = runId;
    state.model = null;
    state.sectionViews = {};
    renderRunList();
    elements.workspace.replaceChildren(elements.loadingTemplate.content.cloneNode(true));
    try {
      var detailHeaders = Object.fromEntries([[RUN_ID_HEADER, encodeURIComponent(runId)]]);
      var responses = await readRunDetails(detailHeaders);
      if (requestId !== state.detailRequestId || state.selectedRunId !== runId) return;
      state.model = responses[0];
      state.model.actionSnapshot = responses[1];
      state.model.checkedAt = Date.now();
      renderModel();
    } catch (error) {
      if (requestId !== state.detailRequestId || state.selectedRunId !== runId) return;
      if (error.status === 403) {
        requireToken("The inspection token is no longer valid.");
        return;
      }
      renderError(error, function () { void selectRun(runId); });
    }
  }

  function runHeader(run) {
    var header = node("header", "run-header");
    var titleRow = node("div", "run-title-row");
    var title = node("div", "run-title");
    title.append(textNode("p", run.workflowName, "eyebrow"), textNode("h2", run.id));
    title.append(textNode("p", "Workflow v" + run.workflowVersion + " · " + run.workflowStyle + " · " + run.workflowMaturity));
    var badges = node("div", "run-badges");
    badges.append(statusBadge(run.status));
    if (run.currentStepId) badges.append(textNode("span", "Step: " + run.currentStepId, "badge"));
    titleRow.append(title, badges);
    header.append(titleRow, summaryGrid(run));
    var links = node("div", "run-links");
    function link(id, label) {
      var button = textNode("button", label + " " + id);
      button.onclick = function () { void selectRun(id); };
      links.append(button);
    }
    if (run.parentRunId) link(run.parentRunId, "Parent");
    state.model.children.forEach(function (id) { link(id, "Child"); });
    state.model.budgets.forEach(function (b) {
      links.append(textNode("span", b.kind.replace(/_/g, " ") + " " + b.used + " / " + b.limit));
    });
    if (links.children.length) header.append(links);
    return header;
  }

  function renderModel() {
    var model = state.model;
    var run = model.run;
    elements.workspace.replaceChildren();
    elements.workspace.append(runHeader(run));
    elements.workspace.append(renderActionPanel(model.actionSnapshot), renderReceipts(model.actionSnapshot));

    var tabs = [
      ["timeline", "Timeline"],
      ["graph", "Workflow"],
      ["steps", "Steps"],
      ["artifacts", "Artifacts"],
      ["failures", "Failures"],
      ["approvals", "Approvals"],
      ["decisions", "Decisions"],
      ["state", "Run state"],
      ["warnings", "Warnings"]
    ];
    var tabBar = node("nav", "tabs");
    tabBar.setAttribute("aria-label", "Run inspection sections");
    var panels = new Map();
    tabs.forEach(function (item, index) {
      var id = item[0];
      var button = textNode("button", item[1], "tab" + (index === 0 ? " active" : ""));
      button.type = "button";
      button.dataset.tab = id;
      button.setAttribute("aria-selected", index === 0 ? "true" : "false");
      button.addEventListener("click", function () { activateTab(id, tabBar, panels); });
      tabBar.append(button);
      var panel = node("section", "tab-panel");
      panel.dataset.tab = id;
      panel.hidden = index !== 0;
      panels.set(id, panel);
      state.sectionViews[id] = { panel: panel, loaded: false, loading: false, nextOffset: 0, count: 0 };
    });
    elements.workspace.append(tabBar);
    panels.forEach(function (panel) { elements.workspace.append(panel); });
    void loadSection("timeline");
  }

  function renderReceipts(snapshot) {
    var section = node("details", "receipt-list");
    var receipts = snapshot.receipts || [];
    section.hidden = !receipts.length;
    section.open = receipts.some(function(r) { return r.status === "uncertain" || r.status === "failed"; });
    section.append(textNode("summary", "Recent actions · " + receipts.length));
    receipts.forEach(function(receipt) {
      var row = node("div", "receipt-row");
      row.title = receipt.id;
      row.append(statusBadge(receipt.status), textNode("strong", receipt.action),
        textNode("time", formatDate(receipt.updated_at)));
      section.append(row);
    });
    return section;
  }

  function renderActionPanel(snapshot, draft) {
    var panel = node("section", "action-panel");
    if (snapshot.readOnly && snapshot.waiting) panel.append(textNode("p", "Read-only inspector. Start with --actions to enable controls.", "route-label"));
    if (!snapshot.waiting && !snapshot.warnings.length && !snapshot.actions.some(function (a) { return a.enabled; })) {
      panel.hidden = true;
      return panel;
    }
    if (snapshot.waiting) {
      panel.append(textNode("h3", snapshot.waiting.prompt, "action-prompt"));
      if (snapshot.waiting.routes) {
        panel.append(textNode("p", Object.entries(snapshot.waiting.routes).map(function (entry) {
          return entry[0] + " → " + entry[1];
        }).join("   ·   "), "route-label"));
      }
      (snapshot.waiting.evidence || []).forEach(function (entry, index) {
        panel.append(preview(snapshot.waiting.childRunId || snapshot.runId, entry.path, entry.checksum, index === 0));
      });
      panel.append(textNode("p", "Waiting at " + snapshot.waiting.stepId + " · " + snapshot.waiting.kind, "eyebrow"));
    } else {
      if (snapshot.status === "paused") panel.append(textNode("p", "Execution paused. Check failures before resuming.", "action-prompt"));
    }
    if (snapshot.warnings.length > 0) {
      var warningList = node("div", "action-warning-list");
      snapshot.warnings.forEach(function (warning) {
        var item = node("p", "action-warning " + warning.severity);
        item.append(textNode("strong", warning.code + ": "), document.createTextNode(warning.message));
        warningList.append(item);
      });
      panel.append(warningList);
    }
    var controls = node("div", "action-controls");
    var answerInput = null;
    var inputAction = snapshot.actions.find(function (action) { return action.action === "provide_input"; });
    if (inputAction && inputAction.enabled) {
      var answerControl = node("div", "answer-control");
      var answerLabel = textNode("label", "Input answer");
      answerLabel.setAttribute("for", "run-action-answer");
      answerInput = node("textarea");
      answerInput.id = "run-action-answer";
      if (draft && draft.answer) answerInput.value = draft.answer;
      answerInput.placeholder = "Text or JSON value";
      answerControl.append(answerLabel, answerInput);
      controls.append(answerControl);
    }
    if (snapshot.actions.some(function (a) { return a.enabled && ["choose", "approve", "reject"].includes(a.action); })) {
      var note = textNode("label", snapshot.waiting.requireChangeReason ? "Decision note (required to reject)" : "Decision note", "review-note");
      var reason = node("textarea");
      reason.rows = 2;
      if (draft && draft.note) reason.value = draft.note;
      reason.maxLength = 4096;
      reason.placeholder = "Record a reason or describe the changes needed";
      note.append(reason);
      controls.append(note);
    }
    snapshot.actions.forEach(function (availability) {
      if (!availability.enabled && !(snapshot.waiting && ["approve", "reject"].includes(availability.action) &&
          snapshot.waiting.validOutcomes.includes(availability.action))) return;
      var button = textNode(
        "button",
        availability.action === "resume" && (snapshot.receipts || []).some(function(r) {
          return r.id.startsWith("external:") && r.status === "uncertain";
        }) ? "Reconcile delivery" : availability.label,
        availability.action === "cancel" || availability.action === "reject" ? "danger" : availability.action === "approve" ? "primary" : ""
      );
      button.type = "button";
      button.disabled = !availability.enabled;
      if (availability.reason) button.title = availability.reason;
      button.addEventListener("click", function () {
        void performAction(snapshot, availability, answerInput, panel, controls);
      });
      controls.append(button);
    });
    panel.append(controls);
    return panel;
  }

  async function performAction(snapshot, availability, answerInput, panel, controls) {
    if (availability.action === "reject" && snapshot.waiting && snapshot.waiting.requireChangeReason) {
      var feedback = controls.querySelector(".review-note textarea");
      feedback.setCustomValidity(feedback.value.trim() ? "" : "Give a reason for rejecting this gate.");
      if (!feedback.reportValidity()) return;
    }
    if (availability.confirmation && !window.confirm(availability.confirmation)) return;
    var previousDisabled = Array.from(controls.querySelectorAll("button")).map(function (button) { return button.disabled; });
    var oldStatus = panel.querySelector(".action-result");
    if (oldStatus) oldStatus.remove();
    var status = textNode("p", "Applying " + availability.label.toLowerCase() + "…", "action-result");
    panel.append(status);
    try {
      var payload = { action: availability.action, guard: snapshot.guard };
      if (availability.outcome) payload.outcome = availability.outcome;
      var note = controls.querySelector(".review-note textarea");
      if (note && note.value.trim() && ["approve","reject","choose"].includes(availability.action)) payload.reason = note.value.trim();
      if (availability.action === "provide_input") {
        payload.answer = parseActionAnswer(answerInput ? answerInput.value : "");
      }
      Array.from(controls.querySelectorAll("button, textarea")).forEach(function (control) { control.disabled = true; });
      setTimeout(poll, 120);
      var result = await api(
        "/api/run/actions",
        Object.fromEntries([[RUN_ID_HEADER, encodeURIComponent(snapshot.runId)]]),
        { method: "POST", headers: { "content-type": "application/json", "prefer": "respond-async" }, body: JSON.stringify(payload) }
      );
      status.textContent = result.accepted ? "Decision accepted. Following progress…" : availability.label + " completed. Run status: " + result.status + ".";
      if (state.selectedRunId === snapshot.runId && state.model) {
        await poll();
        if (state.model && state.model.actionSnapshot === snapshot) await selectRun(snapshot.runId);
      }
      if (!state.loadingList) void loadRuns(null, true);
    } catch (error) {
      Array.from(controls.querySelectorAll("textarea")).forEach(function (control) { control.disabled = false; });
      status.textContent = (error.code ? error.code + ": " : "") + (error.message || String(error));
      status.classList.add("failed");
      if (error.status === 400) {
        Array.from(controls.querySelectorAll("button")).forEach(function (button, index) {
          button.disabled = previousDisabled[index];
        });
        return;
      }
      var refresh = textNode("button", "Refresh action state");
      refresh.type = "button";
      refresh.addEventListener("click", function () { void selectRun(snapshot.runId); });
      panel.append(refresh);
    }
  }

  function assertFiniteActionAnswer(value) {
    var maxDepth = 50;
    var pending = [{ value: value, depth: 0 }];
    while (pending.length > 0) {
      var current = pending.pop();
      if (current.depth > maxDepth) {
        var depthError = new Error("Input answer JSON cannot exceed " + maxDepth + " nested levels.");
        depthError.code = "AGENT_FLOW_ACTION_BODY_INVALID";
        throw depthError;
      }
      if (typeof current.value === "number" && !Number.isFinite(current.value)) {
        var numberError = new Error("Input answer JSON numbers must be finite.");
        numberError.code = "AGENT_FLOW_ACTION_BODY_INVALID";
        throw numberError;
      }
      if (Array.isArray(current.value)) {
        current.value.forEach(function (entry) {
          pending.push({ value: entry, depth: current.depth + 1 });
        });
      } else if (current.value !== null && typeof current.value === "object") {
        Object.values(current.value).forEach(function (entry) {
          pending.push({ value: entry, depth: current.depth + 1 });
        });
      }
    }
    return value;
  }

  function parseActionAnswer(value) {
    var trimmed = value.trim();
    if (!trimmed) return "";
    try {
      return assertFiniteActionAnswer(JSON.parse(trimmed));
    } catch (error) {
      if (error && error.code === "AGENT_FLOW_ACTION_BODY_INVALID") throw error;
      return value;
    }
  }

  function summaryGrid(run) {
    var grid = node("div", "summary-grid");
    [
      ["Elapsed", duration(run)],
      ["Attempt", state.model.attempt || "—"],
      ["Updated", formatDate(run.updatedAt)],
      ["Provider", state.model.provider || "—"]
    ].forEach(function (item) {
      var cell = node("div", "summary-item");
      cell.append(textNode("span", item[0]), textNode("strong", item[1]));
      grid.append(cell);
    });
    return grid;
  }

  function duration(run) {
    if (!run.startedAt) return "—";
    var end = run.finishedAt;
    if (!end && run.stepId && run.status !== "running") {
      if (!run.updatedAt) return "—";
      end = run.updatedAt;
    }
    var seconds = Math.max(0, Math.floor(((end ? Date.parse(end) : Date.now()) - Date.parse(run.startedAt)) / 1000));
    return Math.floor(seconds / 60) + "m " + seconds % 60 + "s";
  }

  function activateTab(id, tabBar, panels) {
    Array.from(tabBar.children).forEach(function (button) {
      var active = button.dataset.tab === id;
      button.classList.toggle("active", active);
      button.setAttribute("aria-selected", active ? "true" : "false");
    });
    panels.forEach(function (panel, panelId) { panel.hidden = panelId !== id; });
    var view = state.sectionViews[id];
    if (!view.loaded || view.stale) void loadSection(id);
    else if (id === "timeline") refreshVisibleTimeline(view, state.model);
  }

  async function loadSection(id, incremental) {
    var view = state.sectionViews[id];
    if (!view || view.loading || (view.loaded && !view.stale && view.nextOffset === null && !incremental)) return;
    var requestId = state.detailRequestId;
    var runId = state.selectedRunId;
    var refresh = view.stale && view.loaded;
    var offset = incremental ? view.count : refresh || !view.loaded ? 0 : view.nextOffset;
    var end = refresh ? Math.max(view.range || view.count, EVENT_PAGE_SIZE) : offset + EVENT_PAGE_SIZE;
    view.stale = false;
    view.loading = true;
    if (view.more) view.more.disabled = true;
    if (view.error) view.error.remove();
    if (!view.loaded) view.panel.replaceChildren(loadingPanel("Loading " + sectionConfiguration(id).label.toLowerCase() + "…"));
    try {
      var section = id === "timeline" ? "events" : id;
      // Keep the visible records until every previously loaded page is
      // ready. A poll during a request queues one refresh instead of
      // discarding a user's in-flight "Show next" request.
      var items = [];
      var page;
      do {
        var limit = Math.min(200, end - offset);
        page = await api(
          "/api/run?section=" + encodeURIComponent(section) + (id === "timeline" ? "&after=" + (view.sequence || 0) : "&offset=" + offset) + "&limit=" + limit,
          Object.fromEntries([[RUN_ID_HEADER, encodeURIComponent(runId)]])
        );
        if (requestId !== state.detailRequestId || runId !== state.selectedRunId) return;
        if (!Array.isArray(page.items)) break;
        items.push.apply(items, page.items);
        // Warnings paginate source records, including pages with no warnings.
        if (page.nextOffset == null || page.nextOffset <= offset) break;
        offset = page.nextOffset;
      } while (refresh && offset < end);
      view.range = end;
      if (id === "timeline") {
        view.sequence = page.lastSequence;
        page.nextOffset = page.more ? view.count + page.items.length : null;
        if (view.container && !view.count) view.container.replaceChildren();
      }
      if (id === "graph") {
        renderGraph(view.panel, page);
        view.loaded = true;
        view.nextOffset = null;
        return;
      }
      if (id === "state") {
        renderState(view.panel, page.state);
        view.loaded = true;
        view.nextOffset = null;
        return;
      }
      var expanded = new Set();
      if (refresh) {
        view.panel.querySelectorAll("details[data-record]").forEach(function (item) {
          if (item.open) expanded.add(item.dataset.record);
        });
        view.loaded = false;
        view.count = 0;
      }
      appendSectionPage(id, view, items, page.nextOffset);
      if (expanded.size) {
        view.panel.querySelectorAll("details[data-record]").forEach(function (item) {
          if (expanded.has(item.dataset.record)) item.open = true;
        });
      }
    } catch (error) {
      if (requestId !== state.detailRequestId || runId !== state.selectedRunId) return;
      view.error = sectionError(error, function () {
        if (refresh) view.stale = true;
        void loadSection(id, incremental);
      });
      if (view.loaded) view.panel.append(view.error);
      else view.panel.replaceChildren(view.error);
    } finally {
      view.loading = false;
      if (view.more) view.more.disabled = false;
      if (view.stale && !view.panel.hidden && requestId === state.detailRequestId && runId === state.selectedRunId) {
        void loadSection(id);
      }
    }
  }

  function appendSectionPage(id, view, items, nextOffset) {
    var configuration = sectionConfiguration(id);
    if (!view.loaded) {
      view.panel.replaceChildren(sectionHeading(configuration.label, 0));
      view.container = node("div", id === "timeline" ? "timeline" : "section-records");
      view.panel.append(view.container);
      view.loaded = true;
    }
    if (view.more) view.more.remove();
    appendSectionItems(id, view.container, items);
    view.count += items.length;
    view.nextOffset = nextOffset === null ? null : Number(nextOffset);
    view.panel.querySelector(".count").textContent = String(view.count) + (view.nextOffset === null ? "" : "+");
    if (view.count === 0 && view.nextOffset === null) view.container.append(emptyPanel(configuration.empty));
    if (view.nextOffset !== null) {
      view.more = textNode("button", "Show next " + EVENT_PAGE_SIZE, "load-more");
      view.more.type = "button";
      view.more.addEventListener("click", function () { void loadSection(id); });
      view.panel.append(view.more);
    }
  }

  function sectionConfiguration(id) {
    var configurations = {
      graph: { label: "Workflow" },
      timeline: { label: "Event timeline", empty: "No events were recorded for this run." },
      steps: { label: "Step attempts", empty: "This run has no persisted step attempts." },
      artifacts: { label: "Artifact inventory", empty: "No artifacts are registered for this run." },
      failures: { label: "Failure evidence", empty: "No failures are recorded for this run." },
      approvals: { label: "Approvals", empty: "No approval records are associated with this run." },
      decisions: { label: "Decision records", empty: "No decision records are registered for this run." },
      state: { label: "Persisted run state", empty: "No persisted run state is available." },
      warnings: { label: "Inspection warnings", empty: "No inspection warnings were reported." }
    };
    return configurations[id];
  }

  function appendSectionItems(id, container, items) {
    if (id === "timeline") return appendTimelineEntries(container, items);
    if (id === "steps") return renderSteps(container, items);
    if (id === "artifacts") return renderArtifacts(container, items);
    if (id === "failures") return renderFailures(container, items);
    if (id === "approvals") return renderApprovals(container, items);
    if (id === "decisions") return renderDecisions(container, items);
    if (id === "warnings") return renderWarnings(container, items);
  }

  function appendTimelineEntries(timeline, events) {
    events.forEach(function (event) {
      var entry = node("article", "timeline-entry");
      var body = node("div", "panel");
      var heading = node("div", "card-heading");
      heading.append(textNode("strong", event.type), textNode("span", formatDate(event.createdAt), "eyebrow"));
      body.append(heading, metadata([["Sequence", event.sequence], ["Step", event.stepId || "—"]]));
      if (event.payload !== null && event.payload !== undefined) body.append(codeBlock(event.payload, "Copy event"));
      entry.append(body);
      timeline.append(entry);
    });
  }

  function renderSteps(panel, steps) {
    steps.forEach(function (step) {
      var details = node("details", "detail-card");
      details.dataset.record = JSON.stringify([step.stepId, step.attempt]);
      var summary = node("summary");
      summary.append(statusBadge(step.status), document.createTextNode("  " + (step.parentStepId ? step.parentStepId + " / " : "") + step.stepId + " · attempt " + step.attempt + " · " + duration(step)));
      var body = node("div", "detail-body");
      body.append(metadata([
        ["Started", formatDate(step.startedAt)], ["Finished", formatDate(step.finishedAt)],
        ["Session", step.sessionId || "—"], ["Updated", formatDate(step.updatedAt)]
      ]));
      if (step.input !== null && step.input !== undefined) body.append(labeledCode("Input", step.input));
      if (step.output !== null && step.output !== undefined) body.append(labeledCode("Output", step.output));
      if (step.error !== null && step.error !== undefined) body.append(labeledCode("Error", step.error));
      details.append(summary, body);
      panel.append(details);
    });
  }

  function renderGraph(panel, data) {
    var list = node("ol", "workflow-path");
    var steps = new Map(data.attempts.map(function (s) { return [s.stepId, s]; }));
    var edges = new Map();
    data.edges.forEach(function (edge) {
      if (!edges.has(edge.from)) edges.set(edge.from, []);
      edges.get(edge.from).push((edge.label || edge.kind) + " → " + edge.to);
    });
    data.nodes.forEach(function (step) {
      if (step.type === "terminal") return;
      var attempt = steps.get(step.id);
      var row = node("li", step.id === state.model.run.currentStepId ? "current" : attempt && attempt.status === "completed" ? "done" : "");
      var content = textNode("div", step.id + " · " + step.type);
      content.append(textNode("span", (edges.get(step.id) || []).join("   /   "), "route-label"));
      row.append(content, statusBadge(attempt ? attempt.status : "pending"));
      list.append(row);
    });
    panel.replaceChildren(list);
  }

  function preview(runId, path, checksum, open) {
    var details = node("details", "evidence");
    details.dataset.record = JSON.stringify([path, checksum]);
    details.append(textNode("summary", "Review " + path), textNode("small", checksum));
    var body;
    details.ontoggle = async function () {
      if (!details.open || details.dataset.loaded) return;
      details.dataset.loaded = "1";
      if (!body) {
        body = node("pre");
        details.append(body);
      }
      body.textContent = "Loading evidence…";
      body.className = "";
      try {
        var query = new URLSearchParams({ section: "preview", path: path, checksum: checksum });
        var result = await api("/api/run?" + query, Object.fromEntries([[RUN_ID_HEADER, encodeURIComponent(runId)]]));
        body.textContent = (result.redacted ? "Sensitive values redacted.\n" : "") + result.text;
      } catch (error) {
        delete details.dataset.loaded;
        body.textContent = error.message + " Close and reopen to retry.";
        body.classList.add("action-warning");
      }
    };
    details.open = open;
    return details;
  }

  function renderArtifacts(panel, artifacts) {
    artifacts.forEach(function (artifact) {
      var details = node("details", "detail-card");
      details.dataset.record = JSON.stringify([artifact.declaredPath]);
      var summary = node("summary");
      summary.append(statusBadge(artifact.status), document.createTextNode("  " + artifact.declaredPath));
      var body = node("div", "detail-body");
      body.append(metadata([
        ["Kind", artifact.kind], ["Content type", artifact.contentType], ["Step", artifact.producerStepId || "—"],
        ["Bytes", artifact.sizeBytes === null ? "—" : artifact.sizeBytes], ["Checksum", artifact.checksum || "—"],
        ["Written", formatDate(artifact.writtenAt)]
      ]));
      if (artifact.checksum) body.append(preview(state.selectedRunId, artifact.declaredPath, artifact.checksum, false));
      body.append(labeledCode("Copyable metadata", artifact));
      details.append(summary, body);
      panel.append(details);
    });
  }

  function renderFailures(panel, failures) {
    failures.forEach(function (failure) {
      var card = node("article", "panel failure");
      var heading = node("div", "card-heading");
      heading.append(textNode("h3", failure.message || failure.id), statusBadge(failure.resolvedAt ? "resolved" : "unresolved"));
      card.append(heading, metadata([
        ["ID", failure.id], ["Step", failure.stepId || "—"], ["Classification", failure.classification],
        ["Retryable", String(Boolean(failure.retryable))], ["Created", formatDate(failure.createdAt)],
        ["Resolved", formatDate(failure.resolvedAt)]
      ]));
      if (failure.failurePayload) {
        var payload = failure.failurePayload.document || { error: failure.failurePayload.error };
        card.append(labeledCode("Persisted failure payload", payload));
      } else {
        card.append(textNode("p", "No readable persisted failure payload is available."));
      }
      panel.append(card);
    });
  }

  function renderApprovals(panel, approvals) {
    approvals.forEach(function (approval) {
      var details = node("details", "detail-card");
      details.dataset.record = JSON.stringify([approval.id]);
      var summary = node("summary");
      summary.append(statusBadge(approval.status), document.createTextNode("  " + approval.id));
      var body = node("div", "detail-body");
      body.append(metadata([
        ["Step", approval.stepId || "—"], ["Requested by", approval.requestedBy || "—"],
        ["Decided by", approval.decidedBy || "—"], ["Decision", approval.decision || "—"],
        ["Requested", formatDate(approval.createdAt)], ["Decided", formatDate(approval.decidedAt)]
      ]));
      if (approval.context !== null && approval.context !== undefined) body.append(labeledCode("Approval context", approval.context));
      details.append(summary, body);
      panel.append(details);
    });
  }

  function renderDecisions(panel, decisions) {
    decisions.forEach(function (decision) {
      var documentValue = decision.document;
      var details = node("details", "detail-card");
      details.dataset.record = JSON.stringify([decision.artifact.declaredPath]);
      var summary = node("summary");
      summary.append(statusBadge(decision.error ? "unavailable" : "available"));
      summary.append(document.createTextNode("  " + (documentValue && documentValue.topic ? documentValue.topic : decision.artifact.declaredPath)));
      var body = node("div", "detail-body");
      if (decision.error) body.append(textNode("p", decision.error));
      body.append(labeledCode("Copyable decision record", documentValue || decision.artifact));
      details.append(summary, body);
      panel.append(details);
    });
  }

  function renderState(panel, runState) {
    panel.replaceChildren(sectionHeading("Persisted run state", null));
    [["Inputs", runState.inputs], ["Output", runState.output], ["Error", runState.error], ["Waiting", runState.waiting]]
      .forEach(function (item) { panel.append(labeledCode(item[0], item[1])); });
  }

  function renderWarnings(panel, warnings) {
    warnings.forEach(function (warning) {
      var card = node("article", "panel warning");
      card.append(textNode("h3", warning.code), textNode("p", warning.message));
      if (warning.path) card.append(textNode("code", warning.path));
      panel.append(card);
    });
  }

  function labeledCode(label, value) {
    var wrapper = node("section", "code-section");
    wrapper.append(textNode("p", label, "eyebrow"), codeBlock(value, "Copy " + label.toLowerCase()));
    return wrapper;
  }

  function codeBlock(value, label) {
    var text = stringify(value);
    var wrapper = node("div", "code-block");
    var pre = node("pre");
    pre.append(textNode("code", text));
    var copy = textNode("button", label, "copy-button");
    copy.type = "button";
    copy.addEventListener("click", async function () {
      try {
        await navigator.clipboard.writeText(text);
        copy.textContent = "Copied";
      } catch (_) {
        copy.textContent = "Copy failed";
      }
      setTimeout(function () { copy.textContent = label; }, 1400);
    });
    var toolbar = node("div", "code-toolbar");
    toolbar.append(copy);
    wrapper.append(toolbar, pre);
    return wrapper;
  }

  function metadata(items) {
    var grid = node("div", "metadata-grid");
    items.forEach(function (item) {
      var row = node("div", "metadata-row");
      row.append(textNode("span", item[0]), textNode("code", String(item[1] === null || item[1] === undefined ? "—" : item[1])));
      grid.append(row);
    });
    return grid;
  }

  function sectionHeading(title, count) {
    var heading = node("div", "section-heading");
    heading.append(textNode("h3", title));
    if (count !== null) heading.append(textNode("span", String(count), "count"));
    return heading;
  }

  function emptyPanel(message) { return textNode("div", message, "panel empty"); }

  function loadingPanel(message) {
    var panel = node("div", "panel empty");
    panel.append(node("span", "spinner"), document.createTextNode(" " + message));
    return panel;
  }

  function sectionError(error, retry) {
    var panel = node("div", "panel failure");
    panel.append(textNode("h3", "Could not load this section"), textNode("p", error.message || String(error)));
    var button = textNode("button", "Try again");
    button.type = "button";
    button.addEventListener("click", retry);
    panel.append(button);
    return panel;
  }

  function statusBadge(status) {
    var normalized = String(status || "unknown").toLowerCase().replace(/[^a-z0-9_-]+/g, "-");
    return textNode("span", String(status || "unknown"), "badge status-" + normalized);
  }

  function renderWorkspaceState(title, message) {
    var stateNode = node("div", "center-state");
    stateNode.append(textNode("p", "Inspection", "eyebrow"), textNode("h2", title), textNode("p", message));
    elements.workspace.replaceChildren(stateNode);
  }

  function renderError(error, retry) {
    var card = node("div", "center-state error-state");
    card.append(textNode("p", "Load failed", "eyebrow"), textNode("h2", "Could not load inspection data"));
    card.append(textNode("p", error.message || String(error)));
    if (error.code) card.append(textNode("code", error.code));
    var button = textNode("button", "Try again");
    button.type = "button";
    button.addEventListener("click", retry);
    card.append(document.createElement("br"), document.createElement("br"), button);
    elements.workspace.replaceChildren(card);
  }

  function renderRailState(message) { elements.runList.replaceChildren(textNode("div", message, "panel empty")); }
  function setConnection(message, className) { elements.connection.textContent = message; elements.connection.className = "connection " + className; }
  function stringify(value) { return value === undefined ? "—" : JSON.stringify(value, null, 2); }
  function formatDate(value) {
    if (!value) return "—";
    var date = new Date(value);
    return Number.isNaN(date.getTime()) ? String(value) : date.toLocaleString();
  }
  function node(tag, className) {
    var element = document.createElement(tag);
    if (className) element.className = className;
    return element;
  }
  function textNode(tag, text, className) {
    var element = node(tag, className);
    element.textContent = text;
    return element;
  }
}());`;
