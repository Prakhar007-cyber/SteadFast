/*
 * public/dashboard/app.js
 * Entry script: metrics tiles, the run list with filters, URL-hash selection (#/runs/<id>), and the
 * 2-second polling loop. Rendering of a single run lives in detail.js.
 */
"use strict";

// ---------- metrics ----------
async function refreshMetrics() {
  const m = await api("/metrics");
  const tiles = [
    ["Running", m.running],
    ["Completed", m.completed],
    ["Failed", m.failed],
    ["Queue depth", m.queue_depth],
    ["Leased tasks", m.leased],
    [
      "Schedule→start",
      m.scheduleToStartMs?.p50 == null ? "–" : fmtMs(m.scheduleToStartMs.p50),
      m.scheduleToStartMs?.p99 == null ? "" : `p99 ${fmtMs(m.scheduleToStartMs.p99)}`,
    ],
    ["Activity retries", m.activityRetries ?? 0],
    ["Replays", m.replays ?? 0],
  ];
  $("metrics").replaceChildren(
    ...tiles.map(([k, v, extra]) =>
      h(
        "div",
        { class: "tile" },
        h("div", { class: "k" }, k),
        h("div", { class: "v" }, String(v ?? 0), extra ? h("small", {}, " " + extra) : null),
      ),
    ),
  );
}

// ---------- run list ----------
async function refreshRuns() {
  const q = new URLSearchParams({ limit: "100" });
  if (state.status) q.set("status", state.status);
  if (state.type) q.set("type", state.type);
  const { runs } = await api("/runs?" + q);
  let added = false;
  for (const r of runs)
    if (!state.types.has(r.workflow_type)) {
      state.types.add(r.workflow_type);
      added = true;
    }
  if (added)
    $("fType").replaceChildren(
      h("option", { value: "" }, "All"),
      ...[...state.types].sort().map((t) => h("option", { value: t, selected: t === state.type }, t)),
    );
  if (runs.length === 0) {
    $("runList").replaceChildren(
      h(
        "li",
        { class: "empty" },
        h("h2", {}, "No runs yet"),
        h("p", {}, "Start one with the REST API, e.g. POST /workflows/orderWorkflow/runs, and it appears here."),
      ),
    );
    return;
  }
  $("runList").replaceChildren(
    ...runs.map((r) =>
      h(
        "li",
        {},
        h(
          "button",
          {
            class: "runBtn" + (r.run_id === state.selected ? " sel" : ""),
            title: r.run_id,
            onclick: () => select(r.run_id),
          },
          h("span", { class: `dot d-${r.status}` }),
          h("span", { class: "t" }, r.workflow_type),
          h("span", { class: "dur" }, fmtMs(runDuration(r))),
          h("span", { class: "id mono" }, shortId(r.run_id) + " · " + r.status + " · " + ago(r.created_at)),
        ),
      ),
    ),
  );
}

// ---------- wiring ----------
function readHash() {
  const m = location.hash.match(/^#\/runs\/(.+)$/);
  state.selected = m ? decodeURIComponent(m[1]) : null;
}

let lastDetailStatus = null;
async function tick(forceDetail) {
  try {
    await Promise.all([refreshMetrics(), refreshRuns()]);
    if (state.selected && (forceDetail || lastDetailStatus !== "closed")) {
      const run = await refreshDetail();
      if (run) lastDetailStatus = run.status === "running" ? "running" : "closed";
    }
    $("apiError").hidden = true;
    $("pulse").classList.remove("down");
    $("updated").textContent = "live · updated " + new Date().toLocaleTimeString();
  } catch (err) {
    $("apiError").textContent = "Cannot load data: " + err.message + ". Is `npm run dev` running?";
    $("apiError").hidden = false;
    $("pulse").classList.add("down");
  }
}

$("fTenant").value = state.tenant;
$("fStatus").addEventListener("change", (e) => {
  state.status = e.target.value;
  tick(false);
});
$("fType").addEventListener("change", (e) => {
  state.type = e.target.value;
  tick(false);
});
$("fTenant").addEventListener("change", (e) => {
  state.tenant = e.target.value.trim() || "default";
  save("tenant", state.tenant);
  state.types.clear();
  tick(true);
});
window.addEventListener("hashchange", () => {
  readHash();
  lastDetailStatus = null;
  tick(true);
});

readHash();
tick(true);
setInterval(() => tick(false), REFRESH_MS);
