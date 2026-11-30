/*
 * public/dashboard/detail.js
 * The selected run: header facts, a "blocked" banner for non-determinism, the timeline drawn from
 * the explain model (attempts, failed attempts, queue/backoff, timers, child runs, critical path),
 * the plain-English story, input/result/error, and the event history table.
 */
"use strict";

// ---------- run detail ----------
function select(id) {
  location.hash = "#/runs/" + encodeURIComponent(id);
}

async function refreshDetail() {
  const id = state.selected;
  if (!id) return null;
  const enc = encodeURIComponent(id);
  const [run, ex] = await Promise.all([api(`/runs/${enc}`), api(`/runs/${enc}/explain`)]);
  if (id !== state.selected) return null; // user clicked elsewhere meanwhile
  const runLink = (rid) => h("button", { class: "linkBtn", onclick: () => select(rid) }, shortId(rid));
  const facts = [
    ["Run", h("span", { class: "mono" }, run.run_id)],
    ["Tenant", run.tenant_id],
    ["Started", new Date(run.created_at).toLocaleString()],
    ["Duration", fmtMs(runDuration(run))],
    ["Events", run.last_seq],
    run.parent_run_id && ["Parent", runLink(run.parent_run_id)],
    run.retry_of && ["Retry of", runLink(run.retry_of)],
  ].filter(Boolean);
  $("detail").replaceChildren(
    h(
      "div",
      { class: "head" },
      h("h2", {}, run.workflow_type),
      h("span", { class: `badge s-${run.status}` }, run.status),
    ),
    h(
      "div",
      { class: "facts" },
      facts.map(([k, v]) => h("span", {}, k + ": ", h("b", {}, v))),
    ),
    ...(run.last_error && run.status === "running"
      ? [h("div", { class: "banner warn" }, "Blocked: " + run.last_error)]
      : []),
    h("div", { class: "block" }, h("h3", {}, "Timeline"), timeline(ex.model)),
    h("div", { class: "block" }, h("h3", {}, "What happened"), h("pre", { class: "story" }, ex.story)),
    h(
      "div",
      { class: "block io" },
      ["input", "result", "error"].map((k) => h("div", {}, h("div", { class: "k" }, k), h("pre", {}, json(run[k])))),
    ),
    h(
      "div",
      { class: "block" },
      h("h3", {}, `History (${ex.events.length} events)`),
      events(ex.events, ex.model.startAt),
    ),
  );
  return run;
}

function timeline(m) {
  if (m.steps.length === 0) return h("p", { class: "sub" }, "No steps yet.");
  const total = Math.max(1, m.totalMs);
  const pct = (t) => `${Math.min(100, Math.max(0, ((t - m.startAt) / total) * 100)).toFixed(3)}%`;
  const width = (a, b) => `${Math.max(0, ((b - a) / total) * 100).toFixed(3)}%`;
  const crit = new Set(m.criticalPath);
  const rows = m.steps.flatMap((s) => {
    const end = s.endAt ?? m.endAt;
    const isCrit = crit.has(s.cmdId);
    const segs = [];
    if (s.kind === "activity") {
      segs.push(
        h("div", {
          class: "seg wait",
          style: `left:${pct(s.scheduledAt)};width:${width(s.scheduledAt, end)}`,
          title: "queued / backoff",
        }),
      );
      for (const a of s.attempts) {
        segs.push(
          h("div", {
            class: "seg work" + (a.error ? " fail" : "") + (isCrit && !a.error ? " crit" : ""),
            style: `left:${pct(a.start)};width:${width(a.start, a.end)}`,
            title: `attempt ${a.n}: ${fmtMs(a.end - a.start)}${a.error ? ` – ${a.error.name}: ${a.error.message}` : ""}`,
          }),
        );
      }
    } else {
      const cls = s.kind === "child" ? "child" : "timer";
      segs.push(
        h("div", {
          class: `seg ${cls}` + (isCrit ? " crit" : ""),
          style: `left:${pct(s.scheduledAt)};width:${width(s.scheduledAt, end)}`,
          title: `${s.kind} ${s.name}: ${s.status}`,
        }),
      );
    }
    const name = (s.compensationFor !== undefined ? "undo: " : "") + s.name;
    const label =
      s.kind === "child" && s.childRunId
        ? h(
            "button",
            {
              class: "linkBtn lab" + (isCrit ? " crit" : ""),
              onclick: () => select(s.childRunId),
              title: "open child run",
            },
            `#${s.cmdId} ${name}`,
          )
        : h(
            "span",
            { class: "lab" + (isCrit ? " crit" : ""), title: `#${s.cmdId} ${s.kind} ${name} (${s.status})` },
            `#${s.cmdId} ${name}`,
          );
    return [
      label,
      h("div", { class: "track" }, segs),
      h("span", { class: "num" }, s.durationMs == null ? "pending" : fmtMs(s.durationMs)),
    ];
  });
  const legend = h(
    "div",
    { class: "legend" },
    [
      ["work", "attempt"],
      ["fail", "failed attempt"],
      ["wait", "queued / backoff"],
      ["timer", "timer / signal wait"],
      ["child", "child workflow"],
    ].map(([c, t]) => h("span", {}, h("i", { class: `seg ${c}`, style: "position:static" }), t)),
    h("span", {}, h("i", { style: `background:var(--critical);border-radius:50%;width:8px` }), "critical path"),
  );
  return h(
    "div",
    {},
    legend,
    h(
      "div",
      { class: "tl" },
      rows,
      h("div", { class: "axis" }, h("span", {}, "0"), h("span", {}, fmtMs(total / 2)), h("span", {}, fmtMs(total))),
    ),
  );
}

function events(list, startAt) {
  return h(
    "table",
    { class: "events" },
    h("thead", {}, h("tr", {}, h("th", {}, "seq"), h("th", {}, "time"), h("th", {}, "event"), h("th", {}, "details"))),
    h(
      "tbody",
      {},
      list.map((e) =>
        h(
          "tr",
          {},
          h("td", { class: "n" }, String(e.seq)),
          h("td", { class: "n" }, "+" + fmtMs(new Date(e.at).getTime() - startAt)),
          h("td", { class: "evType" }, e.type),
          h("td", {}, e.description),
        ),
      ),
    ),
  );
}
