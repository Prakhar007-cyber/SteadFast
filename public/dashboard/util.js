/*
 * public/dashboard/util.js
 * Shared helpers for the dashboard scripts (loaded first, classic scripts share globals): state,
 * the h() element builder (textContent only, never innerHTML, so run data cannot inject markup),
 * the fetch wrapper that sends the tenant header, and formatting.
 */
"use strict";
"use strict";

const REFRESH_MS = 2000;
const $ = (id) => document.getElementById(id);
const state = { tenant: load("tenant") || "default", status: "", type: "", types: new Set(), selected: null };

function load(k) {
  try {
    return localStorage.getItem("steadfast." + k);
  } catch {
    return null;
  }
}
function save(k, v) {
  try {
    localStorage.setItem("steadfast." + k, v);
  } catch {
    /* private mode */
  }
}

function h(tag, props, ...kids) {
  const el = document.createElement(tag);
  for (const [k, v] of Object.entries(props || {})) {
    if (v === null || v === undefined || v === false) continue;
    if (k === "class") el.className = v;
    else if (k === "style") el.style.cssText = v;
    else if (k.startsWith("on")) el.addEventListener(k.slice(2), v);
    else el.setAttribute(k, v === true ? "" : v);
  }
  for (const kid of kids.flat())
    if (kid !== null && kid !== undefined && kid !== false) el.append(kid instanceof Node ? kid : String(kid));
  return el;
}

async function api(path) {
  const res = await fetch(path, { headers: { "x-tenant-id": state.tenant } });
  const body = await res.json().catch(() => null);
  if (!res.ok) throw new Error(body?.error?.message || `${res.status} ${res.statusText}`);
  return body;
}

const fmtMs = (n) =>
  n == null
    ? "–"
    : n < 1000
      ? `${Math.round(n)}ms`
      : n < 60000
        ? `${(n / 1000).toFixed(2)}s`
        : `${(n / 60000).toFixed(1)}min`;
const ago = (d) => {
  const s = Math.max(0, (Date.now() - new Date(d).getTime()) / 1000);
  return s < 60 ? `${Math.round(s)}s ago` : s < 3600 ? `${Math.round(s / 60)}m ago` : new Date(d).toLocaleString();
};
const shortId = (id) => (id.length > 22 ? id.slice(0, 8) + "…" + id.slice(-10) : id);
const json = (v) => (v === null || v === undefined ? "—" : JSON.stringify(v, null, 2));
const runDuration = (r) => new Date(r.closed_at || Date.now()) - new Date(r.created_at);
