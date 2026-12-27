// The SPA shell: a tiny history-API router over the views, plus the token
// gate. Every view is a module exporting mount(container, ctx) that returns a
// cleanup function; ctx gives it the route params, navigation, and the topbar
// slots (controls, stats, subtitle) so views never reach into the shell's DOM.
import { adoptTokenFromLocation, getToken, setToken, probe, mutations } from "./api.js";
import { el, h, clear } from "./ui.js";

// Each view's code is a bundle of its own, fetched when a page needs it. The
// shell preloads the one its page opens on (views in webapp.go). ahead asks for
// what the page shows while that code is on its way: ctx.ahead.
const ROUTES = [
  { pattern: /^\/external-feeds\/?$/, load: () => import("./external_feeds.js"), nav: "external-feeds", params: () => ({}) },
  { pattern: /^\/feed\/?$/, load: () => import("./feed.js"), nav: "feed", params: () => ({}) },
  { pattern: /^\/connections\/?$/, load: () => import("./connections.js"), nav: "connections", params: () => ({}) },
  { pattern: /^\/notifications\/?$/, load: () => import("./notifications.js"), nav: "notifications", params: () => ({}) },
  { pattern: /^\/timeline(?:\/([^/]+)\/(.+))?\/?$/, load: () => import("./timeline.js"), nav: "timeline", params: (m) => ({ adapter: m[1] ? decodeURIComponent(m[1]) : "", eventId: m[2] ? decodeURIComponent(m[2]) : "" }) },
  { pattern: /^\/search\/?$/, load: () => import("./search.js"), nav: "search", params: () => ({}) },
  { pattern: /^\/mutation-review(?:\/requests\/([^/]+))?\/?$/, load: () => import("./mutations.js"), nav: "mutation-review", params: (m) => ({ id: m[1] ? decodeURIComponent(m[1]) : "" }),
    // A later page of a request's mutations (?page=) is for the view to ask.
    ahead: ({ id }) => (id && !location.search ? mutations.get(id) : null) },
  // Approval tokens live under the Review tab beside mutation requests.
  { pattern: /^\/approval-tokens(?:\/([^/]+))?\/?$/, load: () => import("./approval_tokens.js"), nav: "mutation-review", params: (m) => ({ id: m[1] ? decodeURIComponent(m[1]) : "" }) },
];

const NOTHING = { route: null, cleanup: null, update: null };
let current = NOTHING;
// This runs before the stylesheets are in; views measure themselves as they draw.
// The page's own load event covers one that failed before this could listen.
const styled = Promise.race([
  new Promise((done) => (document.readyState === "complete" ? done() : addEventListener("load", done))),
  Promise.all([...document.querySelectorAll("link[rel=stylesheet]")].map((sheet) => sheet.sheet || new Promise((done) => sheet.addEventListener("load", done)))),
]);
let renders = 0;

function navigate(path, { replace = false } = {}) {
  if (replace) history.replaceState(null, "", path); else history.pushState(null, "", path);
  render();
}

function matchRoute(path) {
  for (const route of ROUTES) {
    const m = route.pattern.exec(path);
    if (m) return { route, params: route.params(m) };
  }
  return null;
}

async function render() {
  const mine = ++renders;
  const path = location.pathname;
  const match = matchRoute(path);
  if (!match) { navigate("/timeline", { replace: true }); return; }
  const { route, params } = match;
  document.querySelectorAll("#nav a[data-nav]").forEach((a) => a.classList.toggle("on", a.getAttribute("data-nav") === route.nav));
  // A route change inside the same view (opening an item, a request) is the
  // view's own business: hand it the new params instead of remounting.
  if (current.route === route && current.update) {
    current.update(params);
    return;
  }
  const ahead = route.ahead && getToken() ? route.ahead(params) : null;
  if (ahead) ahead.catch(() => { /* the view reports it */ });
  let view;
  try { [view] = await Promise.all([route.load(), styled]); } catch (e) {
    console.error(e);
    if (mine === renders) viewFailed();
    return;
  }
  if (mine !== renders) return; // the reader has moved on
  if (current.cleanup) { try { current.cleanup(); } catch (e) { console.error(e); } }
  clear(el("view")); clear(el("topctl")); clear(el("stats"));
  el("subtitle").textContent = route.nav.replace(/-/g, " ");
  const ctx = {
    params,
    ahead,
    navigate,
    setControls(node) { clear(el("topctl")); if (node) el("topctl").appendChild(node); },
    setStats(node) { const s = clear(el("stats")); if (node) s.appendChild(typeof node === "string" ? document.createTextNode(node) : node); },
    setSubtitle(text) { el("subtitle").textContent = text; },
  };
  const result = view.mount(el("view"), ctx) || {};
  current = { route, cleanup: result.cleanup || null, update: result.update || null };
  await result.ready;
}

// A deploy replaces the bundles, so a tab from before it cannot fetch another
// view; the page itself, asked for again, names the new ones. A page that never
// got its first view says so instead, or it would reload for ever.
function viewFailed() {
  if (current.route) { location.reload(); return; }
  clear(el("view")).appendChild(h("p", "bad", "Could not load this page. Reload to try again."));
}

// --- token gate --------------------------------------------------------------
function openGate(rejected) {
  el("gate").classList.add("open");
  el("gatebad").style.display = rejected && getToken() ? "block" : "none";
  el("gatetoken").focus();
}
function closeGate() { el("gate").classList.remove("open"); }

let signInAttempt = 0;
el("gateform").addEventListener("submit", async (ev) => {
  ev.preventDefault();
  const attempt = ++signInAttempt;
  setToken(el("gatetoken").value);
  const submitted = getToken();
  el("gatetoken").value = "";
  let rejected = false;
  try {
    await probe();
  } catch (e) {
    rejected = e?.status === 401 || e?.status === 403;
    // Any other failure (no timeline configured) still lets the user in; the
    // view reports the API's error where it happens.
  }
  // A retry can even submit the same token while the first probe is in flight.
  if (attempt !== signInAttempt || submitted !== getToken()) return;
  if (rejected) { openGate(true); return; }
  closeGate();
  if (current.cleanup) { try { current.cleanup(); } catch (e) { console.error(e); } }
  current = NOTHING;
  render().finally(refreshPendingCount);
});
el("lock").addEventListener("click", () => openGate(false));
document.addEventListener("pdw:unauthorized", () => openGate(true));

// --- pending review badge ---------------------------------------------------
async function refreshPendingCount() {
  if (!getToken()) return;
  try {
    const pending = await mutations.list({ statuses: ["pending_review"], limit: 100 });
    const badge = el("pendingcount");
    badge.textContent = String(pending.length);
    badge.hidden = pending.length === 0;
  } catch (e) { /* the badge is best-effort */ }
}
document.addEventListener("pdw:mutations-changed", refreshPendingCount);

// --- links & boot -------------------------------------------------------------
document.addEventListener("click", (ev) => {
  const a = ev.target.closest && ev.target.closest("a[data-link]");
  if (!a || ev.metaKey || ev.ctrlKey || ev.shiftKey || ev.button !== 0) return;
  ev.preventDefault();
  navigate(a.getAttribute("href"));
});
window.addEventListener("popstate", render);

adoptTokenFromLocation();
render().finally(refreshPendingCount); // after what the page is for
if (!getToken()) openGate(false);
setInterval(refreshPendingCount, 60000);
