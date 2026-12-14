// @ts-check

/**
 * The preset the mock runs, from GET /_mock/fault; "custom" when the profile
 * was set another way.
 * @typedef {"none" | "fail" | "slow" | "hang" | "custom"} Fault
 */

/**
 * Counters since the mock started, from GET /_mock/stats.
 * @typedef {object} Stats
 * @property {number} requests
 * @property {number} active
 * @property {number} completed
 * @property {number} errors
 * @property {number} hangs
 * @property {number} cancelled
 */

/** @type {Record<Fault, string>} */
const nowText = {
  none: "Now: healthy",
  fail: "Now: failing every request",
  slow: "Now: slow, first token after 3 s",
  hang: "Now: never answering",
  custom: "Now: a custom profile, set with PUT /_mock/profile",
};

/** @param {string} id */
function byId(id) {
  const el = document.getElementById(id);
  if (!el) throw new Error("missing #" + id);
  return el;
}

/**
 * @param {string} url
 * @param {RequestInit} [init]
 * @returns {Promise<unknown>}
 */
async function call(url, init) {
  const res = await fetch(url, init);
  if (!res.ok) throw new Error(res.statusText);
  return res.json();
}

/** @param {Fault} fault */
function showFault(fault) {
  byId("now").textContent = nowText[fault];
  for (const b of document.querySelectorAll("button")) {
    b.setAttribute("aria-pressed", String(b.value === fault));
  }
}

/** @param {Stats} s */
function showStats(s) {
  byId("t-requests").textContent = String(s.requests);
  byId("t-active").textContent = String(s.active);
  byId("t-completed").textContent = String(s.completed);
  byId("t-errors").textContent = String(s.errors);
  byId("t-hangs").textContent = String(s.hangs);
  byId("t-cancelled").textContent = String(s.cancelled);
}

async function refresh() {
  try {
    const [f, s] = await Promise.all([call("/_mock/fault"), call("/_mock/stats")]);
    showFault(/** @type {{fault: Fault}} */ (f).fault);
    showStats(/** @type {Stats} */ (s));
    byId("updated").textContent = "Updated " + new Date().toLocaleTimeString();
  } catch {
    byId("updated").textContent = "Mock not reachable; retrying";
  }
  setTimeout(refresh, 1000);
}

for (const b of document.querySelectorAll("button")) {
  b.addEventListener("click", async () => {
    try {
      const f = await call("/_mock/fault", { method: "PUT", body: JSON.stringify({ fault: b.value }) });
      showFault(/** @type {{fault: Fault}} */ (f).fault);
    } catch {
      byId("now").textContent = "Could not change it; is the mock running?";
    }
  });
}

byId("host").textContent = location.host;
document.title = "Break mockllm " + location.host;
refresh();
