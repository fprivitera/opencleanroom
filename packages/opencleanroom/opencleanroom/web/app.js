// SPDX-License-Identifier: Apache-2.0
// Workbench: calls /v1/schema, /v1/budget, /v1/explain and /v1/query with the key typed by the user.
// The key lives in this closure only. Every server value reaches the page through textContent, never as HTML.
(() => {
  "use strict";
  const $ = (id) => document.getElementById(id);
  const METADATA = /^\s*(?:(?:describe|desc|show\s+columns\s+(?:from|in))\s+[A-Za-z_][A-Za-z0-9_]*|show\s+tables)\s*;?\s*$/i;
  const REFUSALS = {
    unsupported_query: "This SQL feature isn't supported.",
    policy_violation: "The policy doesn't allow this request.",
    budget_exhausted: "Not enough ε left for this query.",
    rate_limited: "Too many requests. Wait a moment and try again.",
    invalid_key: "This key is unknown or revoked.",
    in_progress: "This request is still running. Try again shortly.",
    query_failed: "The backend could not run the query. Its ε was charged.",
    bad_request: "The request is not valid. Check the SQL and ε.",
    network: "The connection dropped.",
  };
  let key = null, plan = null, planFor = null, budgetMax = 0, lastResult = null, retry = null, timer = null;

  const el = (tag, props = {}, ...children) => {
    const node = Object.assign(document.createElement(tag), props);
    node.append(...children);
    return node;
  };
  const fmt = (x) => typeof x === "number" ? x.toLocaleString("en-US", { maximumFractionDigits: Number.isInteger(x) ? 0 : 2 }) : String(x ?? "");
  const eps = () => Number($("eps").value);

  async function api(path, body, headers = {}) {
    const res = await fetch(path, {
      method: body === undefined ? "GET" : "POST",
      headers: { Authorization: `Bearer ${key}`, ...(body === undefined ? {} : { "Content-Type": "application/json" }), ...headers },
      body: body === undefined ? undefined : JSON.stringify(body),
    });
    let json = {};
    try { json = await res.json(); } catch { /* an error page from a proxy: keep the status */ }
    return { ok: res.ok, status: res.status, json };
  }

  function setBudget(remaining) {
    budgetMax = Math.max(budgetMax, remaining);
    $("budget-value").textContent = fmt(remaining);
    const share = budgetMax > 0 ? remaining / budgetMax : 0;
    $("budget-bar").style.width = `${Math.max(0, Math.min(1, share)) * 100}%`;
    $("budget-bar").classList.toggle("low", share < 0.2);
  }

  function show(id, visible) { $(id).hidden = !visible; }

  function refuse(r, target = "refusal") {
    const title = REFUSALS[r.json.error] || `The request failed (HTTP ${r.status}).`;
    if (target === "connect") { $("connect-error").textContent = title; show("connect-error", true); return; }
    $("refusal-title").textContent = title;
    $("refusal-detail").textContent = r.json.detail || "";
    $("refusal-code").textContent = r.json.error ? `code: ${r.json.error}` : "";
    show("refusal", true);
  }

  // -- connect -------------------------------------------------------------

  $("connect-form").addEventListener("submit", async (e) => {
    e.preventDefault();
    key = $("key").value.trim();
    show("connect-error", false);
    let schema, budget;
    try { [schema, budget] = await Promise.all([api("/v1/schema"), api("/v1/budget")]); } catch {
      $("connect-error").textContent = "The server did not answer."; show("connect-error", true); return;
    }
    if (!schema.ok || !budget.ok) { key = null; refuse(schema.ok ? budget : schema, "connect"); return; }
    $("key").value = "";
    setBudget(budget.json.remaining);
    renderSchema(schema.json.tables);
    show("connect", false); show("app", true); show("budget", true);
    $("sql").focus();
    schedulePreview();
  });

  $("disconnect").addEventListener("click", () => location.reload());

  function insert(text) {
    const box = $("sql"), at = box.selectionStart ?? box.value.length;
    box.setRangeText(text, at, box.selectionEnd ?? at, "end");
    box.focus();
    schedulePreview();
  }

  function renderSchema(tables) {
    const examples = [["SHOW TABLES", null]];
    $("schema").replaceChildren(...Object.entries(tables).map(([name, t]) => {
      const isPrivate = !t.kind.startsWith("public");
      if (isPrivate && examples.length < 6) examples.push([`SELECT COUNT(*) FROM ${name}`, 0.1]);
      const cols = t.columns.map((c) => {
        if (isPrivate && c.clamp && examples.length < 6) examples.push([`SELECT AVG(${c.column}) FROM ${name}`, 0.2]);
        const link = el("button", { className: "link", type: "button", textContent: c.column, title: "Insert in the query" });
        link.addEventListener("click", () => insert(c.column));
        return el("li", {}, link, el("span", { className: "muted", textContent: c.clamp ? `${c.type} ${c.clamp}` : c.type }));
      });
      const title = el("button", { className: "link tbl-name", type: "button", textContent: name, title: "Insert in the query" });
      title.addEventListener("click", () => insert(name));
      return el("div", { className: "tbl" }, title, el("span", { className: "kind", textContent: t.kind }), el("ul", { className: "cols" }, ...cols));
    }));
    $("examples").replaceChildren(...examples.map(([sql, e]) => {
      const b = el("button", { type: "button", textContent: sql, title: sql });
      b.addEventListener("click", () => load(sql, e));
      return b;
    }));
    if (!$("sql").value) load(examples[1] ? examples[1][0] : examples[0][0], 0.1);
  }

  function load(sql, e) {
    $("sql").value = sql;
    if (e) { $("eps").value = e; $("eps-range").value = e; }
    schedulePreview();
  }

  // -- plan ----------------------------------------------------------------

  function schedulePreview() {
    clearTimeout(timer);
    timer = setTimeout(() => preview(true), 700);
  }

  async function preview(quiet = false) {
    clearTimeout(timer);
    const sql = $("sql").value, e = eps();
    if (!key || !sql.trim() || METADATA.test(sql) || !(e > 0)) { plan = null; show("plan", false); if (!quiet) show("refusal", false); return null; }
    if (plan && planFor.sql === sql && planFor.e === e) return plan;
    let r;
    try { r = await api("/v1/explain", { sql, epsilon: e }); } catch { return null; }
    if ($("sql").value !== sql || eps() !== e) return null;  // the query changed while this one was on the wire
    if (!r.ok) {
      plan = null; show("plan", false);
      if (r.json.error === "rate_limited" && quiet) return null;  // typing must not turn into an error banner
      refuse(r);
      return null;
    }
    plan = r.json; planFor = { sql, e };
    show("refusal", false);
    setBudget(plan.remaining);
    const after = plan.remaining - e;
    $("plan-summary").textContent = `Costs ε ${fmt(e)}, split over ${plan.measurements.length} measurement(s). ` +
      (after < 0 ? "That is more than you have left." : `You would have ε ${fmt(after)} left.`);
    $("plan-table").replaceChildren(
      el("tr", {}, ...["Measurement", "Sensitivity Δ", "ε each", "95% of answers within"].map((h, i) => el("th", { textContent: h, className: i ? "num" : "" }))),
      ...plan.measurements.map((m, i) => el("tr", {},
        el("td", {}, el("code", { textContent: m })),
        el("td", { className: "num", textContent: fmt(plan.sensitivities[i]) }),
        el("td", { className: "num", textContent: fmt(plan.epsilon_per_measurement) }),
        el("td", { className: "num", textContent: `± ${fmt(Math.round(plan.ci95_halfwidth[i]))}` }))));
    $("plan-sql").textContent = plan.rewritten_sql;
    $("run").textContent = `Run · spends ε ${fmt(e)}`;
    show("plan", true);
    return plan;
  }

  // -- run -----------------------------------------------------------------

  async function run() {
    const sql = $("sql").value, e = eps();
    if (!sql.trim()) return;
    $("run").disabled = true;
    try {
      show("result", false);
      if (METADATA.test(sql)) {
        const r = await api("/v1/query", { sql });
        if (!r.ok) { refuse(r); return; }
        show("refusal", false);
        const head = r.json.rows[0] && r.json.rows[0].length === 3 ? ["column", "type", "clamp"] : ["table", "kind"];
        renderResult(head.map((name) => ({ name, role: "key" })), r.json.rows, "free", "ok", "Answered from the policy: no ε spent.");
        return;
      }
      const p = await preview();
      if (!p) return;
      // A dropped connection is retried under the same idempotency key: the server replays the answer without spending again.
      const id = retry && retry.sql === sql && retry.e === e ? retry.id : crypto.randomUUID();
      let r;
      try { r = await api("/v1/query", { sql, epsilon: e }, { "Idempotency-Key": id }); } catch {
        retry = { sql, e, id };
        refuse({ status: 0, json: { error: "network", detail: "Run again: the same request is replayed and is not charged twice." } });
        return;
      }
      retry = null; plan = null;
      if (!r.ok) { refuse(r); log(sql, e, false); refreshBudget(); return; }
      show("refusal", false);
      setBudget(r.json.remaining);
      renderResult(p.columns, r.json.rows, `ε ${fmt(r.json.epsilon_spent)} spent`, "spent",
        "± is the 95% noise interval of a value. Greyed values are smaller than their interval: treat them as noise. " +
        "An average has no interval: it is a noisy sum over a noisy count.");
      log(sql, e, true);
    } finally {
      $("run").disabled = false;
    }
  }

  async function refreshBudget() {
    try { const b = await api("/v1/budget"); if (b.ok) setBudget(b.json.remaining); } catch { /* shown at the next answer */ }
  }

  function log(sql, e, ok) {
    show("history-empty", false);
    const b = el("button", { className: "link", type: "button", textContent: sql, title: sql });
    b.addEventListener("click", () => load(sql, e));
    const time = new Date().toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" });
    $("history").prepend(el("li", {}, b,
      el("span", { className: ok ? "ok" : "bad", textContent: ok ? `ε ${fmt(e)} spent` : "refused" }), el("span", { className: "muted", textContent: ` · ${time}` })));
  }

  function renderResult(columns, rows, tag, tagClass, note) {
    lastResult = { columns, rows };
    $("result-tag").textContent = tag;
    $("result-tag").className = `tag ${tagClass}`;
    $("result-note").textContent = note;
    $("result-table").replaceChildren(
      el("tr", {}, ...columns.map((c) => el("th", { textContent: c.name, className: c.role === "key" ? "" : "num" }))),
      ...rows.map((row) => el("tr", {}, ...row.map((v, i) => {
        const c = columns[i] || { role: "key" };
        if (c.role === "key") return el("td", { textContent: fmt(v) });
        const ci = c.ci95_halfwidth;
        const td = el("td", { className: ci != null && Math.abs(v) < ci ? "num noise" : "num", textContent: fmt(v) });
        if (ci != null) td.append(el("span", { className: "pm", textContent: `± ${fmt(Math.round(ci))}` }));
        return td;
      }))));
    renderChart(columns, rows);
    show("result", true);
  }

  // Horizontal bars for a grouped result: the first aggregate per key, with its noise interval as a whisker.
  function renderChart(columns, rows) {
    const keys = columns.map((c, i) => c.role === "key" ? i : -1).filter((i) => i >= 0);
    const m = columns.findIndex((c) => c.role !== "key");
    const box = $("chart");
    box.replaceChildren();
    if (m < 0 || !keys.length || rows.length < 2 || rows.length > 40) return;
    const NS = "http://www.w3.org/2000/svg", W = 760, LEFT = 190, RIGHT = 90, ROW = 22, ci = columns[m].ci95_halfwidth || 0;
    const svg = document.createElementNS(NS, "svg");
    const add = (tag, attrs, text) => {
      const n = document.createElementNS(NS, tag);
      for (const [k, v] of Object.entries(attrs)) n.setAttribute(k, v);
      if (text !== undefined) n.textContent = text;
      svg.append(n);
    };
    const values = rows.map((r) => Number(r[m]));
    const lo = Math.min(0, ...values.map((v) => v - ci)), hi = Math.max(0, ...values.map((v) => v + ci)) || 1;
    const x = (v) => LEFT + (v - lo) / (hi - lo) * (W - LEFT - RIGHT);
    svg.setAttribute("viewBox", `0 0 ${W} ${rows.length * ROW + 24}`);
    svg.setAttribute("role", "img");
    svg.setAttribute("aria-label", `${columns[m].name} per ${keys.map((i) => columns[i].name).join(", ")}`);
    add("text", { x: LEFT, y: 12, class: "val" }, columns[m].name + (ci ? `, whisker = 95% noise interval (± ${fmt(Math.round(ci))})` : ""));
    rows.forEach((r, i) => {
      const y = 22 + i * ROW, v = values[i];
      const label = keys.map((k) => fmt(r[k])).join(" · ");
      add("text", { x: LEFT - 8, y: y + 12, "text-anchor": "end" }, label.length > 26 ? `${label.slice(0, 25)}…` : label);
      add("rect", { x: Math.min(x(0), x(v)), y: y + 2, width: Math.max(1, Math.abs(x(v) - x(0))), height: ROW - 8, rx: 2, class: Math.abs(v) < ci ? "bar noise" : "bar" });
      if (ci) add("line", { x1: x(v - ci), x2: x(v + ci), y1: y + ROW / 2 - 2, y2: y + ROW / 2 - 2, class: "whisker" });
      add("text", { x: x(v + ci) + 6, y: y + 12, class: "val" }, fmt(v));
    });
    add("line", { x1: x(0), x2: x(0), y1: 18, y2: 22 + rows.length * ROW, class: "axis" });
    box.append(svg);
  }

  $("csv").addEventListener("click", () => {
    if (!lastResult) return;
    const cell = (v) => /[",\n]/.test(String(v ?? "")) ? `"${String(v).replaceAll('"', '""')}"` : String(v ?? "");
    const lines = [lastResult.columns.map((c) => cell(c.name)), ...lastResult.rows.map((r) => r.map(cell))].map((r) => r.join(","));
    const a = el("a", { href: URL.createObjectURL(new Blob([lines.join("\n") + "\n"], { type: "text/csv" })), download: "opencleanroom-result.csv" });
    a.click();
    URL.revokeObjectURL(a.href);
  });

  $("sql").addEventListener("input", () => { $("run").textContent = "Run"; schedulePreview(); });
  $("sql").addEventListener("keydown", (e) => { if ((e.ctrlKey || e.metaKey) && e.key === "Enter") { e.preventDefault(); run(); } });
  $("eps").addEventListener("input", () => { $("eps-range").value = $("eps").value; $("run").textContent = "Run"; schedulePreview(); });
  $("eps-range").addEventListener("input", () => { $("eps").value = $("eps-range").value; $("run").textContent = "Run"; schedulePreview(); });
  $("preview").addEventListener("click", () => preview());
  $("run").addEventListener("click", run);
})();
