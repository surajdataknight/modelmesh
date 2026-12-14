// @ts-check

/**
 * One provider, as GET /admin/providers gives it.
 * @typedef {object} Provider
 * @property {string} name
 * @property {Object<string, string>} breakers model -> closed | half_open | open
 * @property {Object<string, number>} cooldown_seconds model -> seconds left
 * @property {number} in_flight
 * @property {number} max_in_flight
 */

/**
 * Counts for one model since the gateway started, from GET /admin/requests.
 * @typedef {object} ModelCounts
 * @property {string} model
 * @property {number} requests
 * @property {number} successes
 * @property {number} retries
 * @property {number} failovers
 */

/**
 * Answers one provider has given since the gateway started, from GET /admin/requests.
 * @typedef {object} ProviderAnswers
 * @property {string} provider
 * @property {number} count
 */

/**
 * One finished request, from GET /admin/requests.
 * @typedef {object} RequestRecord
 * @property {string} time
 * @property {string} id
 * @property {string} model
 * @property {boolean} stream
 * @property {string} outcome
 * @property {number} status
 * @property {string} provider
 * @property {string} upstream_model
 * @property {number} attempts
 * @property {number} retries
 * @property {number} failovers
 * @property {number} ttfb_ms
 * @property {number} duration_ms
 * @property {number} prompt_tokens
 * @property {number} completion_tokens
 * @property {number} cost_usd
 * @property {string} error_code
 */

/** @param {string} id */
function byId(id) {
  const el = document.getElementById(id);
  if (!el) throw new Error("missing #" + id);
  return el;
}

/**
 * Replaces the rows of a table body; a cell is text or an element.
 * @param {string} id
 * @param {(string | Node)[][]} rows
 */
function fill(id, rows) {
  byId(id).replaceChildren(...rows.map((cells) => {
    const tr = document.createElement("tr");
    for (const cell of cells) {
      const td = document.createElement("td");
      td.append(cell);
      tr.append(td);
    }
    return tr;
  }));
}

/**
 * A coloured dot and a word.
 * @param {"good" | "warning" | "critical"} kind
 * @param {string} text
 */
function badge(kind, text) {
  const span = document.createElement("span");
  span.className = "badge " + kind;
  span.textContent = text;
  return span;
}

/** @param {string} state */
function breaker(state) {
  if (state === "closed") return badge("good", "closed");
  if (state === "half_open") return badge("warning", "half-open");
  return badge("critical", state);
}

/** @param {number} ms */
function duration(ms) {
  return ms < 1000 ? Math.round(ms) + " ms" : (ms / 1000).toFixed(1) + " s";
}

/** @param {number} n */
function num(n) {
  return n.toLocaleString();
}

/** @returns {Promise<{providers: Provider[], retry_budget_tokens: number}>} */
async function getProviders() {
  const res = await fetch("/admin/providers");
  if (!res.ok) throw new Error(res.statusText);
  return res.json();
}

/**
 * What GET /admin/requests gives.
 * @typedef {{models: ModelCounts[], answers: ProviderAnswers[], requests: RequestRecord[]}} Requests
 */

/** @returns {Promise<Requests>} */
async function getRequests() {
  const res = await fetch("/admin/requests");
  if (!res.ok) throw new Error(res.statusText);
  return res.json();
}

/**
 * @param {{providers: Provider[], retry_budget_tokens: number}} p
 * @param {Requests} r
 */
function draw(p, r) {
  let requests = 0, successes = 0, failovers = 0, retries = 0, inFlight = 0;
  for (const m of r.models) {
    requests += m.requests;
    successes += m.successes;
    failovers += m.failovers;
    retries += m.retries;
  }
  for (const prov of p.providers) inFlight += prov.in_flight;
  byId("t-requests").textContent = num(requests);
  byId("t-success").textContent = requests ? Math.round((100 * successes) / requests) + "%" : "-";
  byId("t-failovers").textContent = num(failovers);
  byId("t-retries").textContent = num(retries);
  byId("t-budget").textContent = p.retry_budget_tokens.toFixed(1);
  byId("t-inflight").textContent = num(inFlight);

  /** @type {(string | Node)[][]} */
  const rows = [];
  for (const prov of p.providers) {
    Object.keys(prov.breakers).forEach((model, i) => {
      const cd = prov.cooldown_seconds[model] || 0;
      rows.push([
        i === 0 ? prov.name : "",
        model,
        breaker(prov.breakers[model]),
        cd > 0 ? Math.ceil(cd) + " s" : "-",
        i === 0 ? prov.in_flight + " / " + prov.max_in_flight : "",
      ]);
    });
  }
  fill("providers", rows);

  fill("models", r.models.map((m) => [
    m.model, num(m.requests), num(m.successes), num(m.failovers), num(m.retries),
  ]));

  fill("requests", r.requests.map((q) => [
    new Date(q.time).toLocaleTimeString(),
    q.model,
    q.outcome === "success" ? badge("good", "success") : badge("critical", q.outcome),
    q.provider ? q.provider + " (" + q.upstream_model + ")" : "-",
    String(q.attempts),
    String(q.failovers),
    String(q.retries),
    q.provider ? duration(q.ttfb_ms) : "-",
    duration(q.duration_ms),
    q.provider ? q.prompt_tokens + " / " + q.completion_tokens : "-",
    q.cost_usd > 0 ? "$" + q.cost_usd.toFixed(6) : "-",
    q.error_code ? q.status + " " + q.error_code : "-",
  ]));
  byId("no-requests").hidden = r.requests.length > 0;
}

/**
 * The running totals at one moment.
 * @typedef {object} Sample
 * @property {number} t when they were read, in ms
 * @property {number[]} answers answers since start, per provider
 * @property {number} failed failed requests since start
 * @property {number} total all of the above added up
 */

/**
 * One line on a chart.
 * @typedef {{name: string, color: string, values: number[]}} Series
 */

const minuteMs = 60000;
const chartW = 640, chartH = 120, padLeft = 40, padRight = 8, padTop = 8, padBottom = 20;

/** @type {Sample[]} */
const samples = [];
/** @type {string[]} */
let providerNames = [];

/** @param {Requests} r */
function remember(r) {
  /** @type {Sample} */
  const s = { t: Date.now(), answers: r.answers.map((a) => a.count), failed: 0, total: 0 };
  for (const m of r.models) s.failed += m.requests - m.successes;
  s.total = s.answers.reduce((sum, n) => sum + n, s.failed);
  const last = samples[samples.length - 1];
  // the gateway restarted
  if (last && (s.total < last.total || s.answers.length !== last.answers.length)) samples.length = 0;
  samples.push(s);
  // keep one sample from before the minute: the first rate needs it
  while (samples.length > 2 && samples[1].t < s.t - minuteMs) samples.shift();
  providerNames = r.answers.map((a) => a.provider);
}

/**
 * The y-axis top: 1, 2 or 5 times a power of ten.
 * @param {number} max
 */
function niceTop(max) {
  if (max <= 1) return 1;
  const p = 10 ** Math.floor(Math.log10(max));
  for (const m of [1, 2, 5]) if (max <= m * p) return m * p;
  return 10 * p;
}

/**
 * @param {string} tag
 * @param {Object<string, string | number>} attrs
 * @param {string} [text]
 */
function svgEl(tag, attrs, text) {
  const e = document.createElementNS("http://www.w3.org/2000/svg", tag);
  for (const [k, v] of Object.entries(attrs)) e.setAttribute(k, String(v));
  if (text) e.textContent = text;
  return e;
}

/**
 * Draws lines over the last minute, with a browser tooltip on each reading.
 * @param {string} id the svg
 * @param {Series[]} lines
 * @param {number[]} times one per value, in ms
 * @param {number} top
 */
function chart(id, lines, times, top) {
  const now = times.length ? times[times.length - 1] : Date.now();
  /** @param {number} t */
  const x = (t) => padLeft + (chartW - padLeft - padRight) * (1 - (now - t) / minuteMs);
  /** @param {number} v */
  const y = (v) => padTop + (chartH - padTop - padBottom) * (1 - v / top);
  const parts = [];
  for (const v of [0, top / 2, top]) {
    const gy = Math.round(y(v)) + 0.5;
    parts.push(svgEl("line", { x1: padLeft, x2: chartW - padRight, y1: gy, y2: gy, class: v ? "grid" : "axis" }));
    parts.push(svgEl("text", { x: padLeft - 6, y: gy + 4, "text-anchor": "end" }, String(v)));
  }
  parts.push(svgEl("text", { x: padLeft, y: chartH - 4 }, "60 s ago"));
  parts.push(svgEl("text", { x: chartW - padRight, y: chartH - 4, "text-anchor": "end" }, "now"));
  for (const s of lines) {
    const points = times.map((t, i) => x(t).toFixed(1) + "," + y(s.values[i]).toFixed(1));
    const line = svgEl("polyline", { points: points.join(" "), class: "series" });
    line.style.stroke = s.color;
    parts.push(line);
  }
  const slot = (chartW - padLeft - padRight) / 60;
  times.forEach((t, i) => {
    const hit = svgEl("rect", { x: x(t) - slot / 2, y: padTop, width: slot, height: chartH - padTop - padBottom });
    const tip = lines.map((s) => s.name + ": " + s.values[i].toFixed(1) + " /s");
    hit.append(svgEl("title", {}, [new Date(t).toLocaleTimeString(), ...tip].join("\n")));
    parts.push(hit);
  });
  byId(id).replaceChildren(...parts);
}

function drawCharts() {
  /** @type {number[]} */
  const times = [];
  /** @type {number[][]} */
  const answers = providerNames.map(() => []);
  /** @type {number[]} */
  const failed = [];
  for (let i = 1; i < samples.length; i++) {
    const a = samples[Math.max(0, i - 3)], b = samples[i]; // over 3 readings, so it does not zigzag
    const sec = (b.t - a.t) / 1000;
    times.push(b.t);
    answers.forEach((values, j) => values.push((b.answers[j] - a.answers[j]) / sec));
    failed.push((b.failed - a.failed) / sec);
  }
  // eight colours, never repeated: providers past the eighth share one grey line
  /** @type {Series[]} */
  const lines = providerNames.slice(0, 8).map((name, j) => ({ name, color: `var(--s${j + 1})`, values: answers[j] }));
  if (providerNames.length > 8) {
    const rest = answers.slice(8);
    lines.push({ name: "other providers", color: "var(--muted)",
      values: times.map((_, i) => rest.reduce((sum, values) => sum + values[i], 0)) });
  }
  const top = niceTop(Math.max(0, ...lines.flatMap((s) => s.values), ...failed));

  byId("legend").replaceChildren(...lines.map((s) => {
    const item = document.createElement("span");
    const key = document.createElement("i");
    key.style.background = s.color;
    item.append(key, s.name);
    return item;
  }));
  chart("answers-chart", lines, times, top);
  chart("failed-chart", [{ name: "failed", color: "var(--critical)", values: failed }], times, top);
}

async function refresh() {
  try {
    const [p, r] = await Promise.all([getProviders(), getRequests()]);
    remember(r);
    drawCharts();
    draw(p, r);
    byId("updated").textContent = "Updated " + new Date().toLocaleTimeString();
  } catch {
    byId("updated").textContent = "Gateway not reachable; retrying";
  }
  setTimeout(refresh, 1000);
}

refresh();
