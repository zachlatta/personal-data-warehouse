// The card page (/mutation-review/requests/<id>/card, webapp/card.go): one
// mutation request inside another app's page, a chat for example. The page
// PDW serves is the same for every id and holds nothing about any request; all
// of it is read here, through the review API, with the web app's own sign-in.
//
// The page around it is told three things, as JSON-RPC notifications sent to an
// origin PDW was set up to trust and to no other: the height the card needs, a
// link to open, and that the request was edited or has another status. It is
// never listened to.
import { getToken, setToken, keepsToken, setClientName, mutations } from "./api.js";
import { h, clear, button } from "./ui.js";
import * as V from "./mutation_view.js";
import { renderContext, renderMutationItem } from "./mutations.js";
import { createReviewForm } from "./review_form.js";

// What a chat accepts. A longer card scrolls inside itself.
const MIN_HEIGHT = 40;
const MAX_HEIGHT = 1400;
const POLL_MS = 5000;
const SLOW_POLL_MS = 30000;
const QUIET_MS = 5 * 60 * 1000;
const GIVE_UP_MS = 30 * 60 * 1000;

const requestId = decodeURIComponent(location.pathname.split("/")[3]);
const requestURL = location.origin + "/mutation-review/requests/" + encodeURIComponent(requestId);
const framed = window.parent !== window;
const box = document.getElementById("card");

// --- the page around this one ---

// The trusted origin that frames this page, "" when it is not known to be one.
function parentOrigin() {
  if (!framed) return "";
  let trusted = [];
  try { trusted = JSON.parse(document.documentElement.dataset.parents); } catch { return ""; }
  let around = location.ancestorOrigins && location.ancestorOrigins[0];
  if (!around && document.referrer) around = new URL(document.referrer).origin;
  // A parent that hides its address: with one trusted origin it can only be
  // that one, and the browser delivers to no other.
  if (!around && trusted.length === 1) return trusted[0];
  return trusted.includes(around) ? around : "";
}
const target = parentOrigin();

function notify(method, params) {
  if (target) window.parent.postMessage({ jsonrpc: "2.0", method, params }, target);
}

let toldHeight = 0;
function reportHeight(again) {
  const height = Math.min(MAX_HEIGHT, Math.max(MIN_HEIGHT, Math.ceil(box.getBoundingClientRect().height)));
  if (height === toldHeight && !again) return;
  toldHeight = height;
  notify("ui/notifications/size-changed", { height });
}

// The request as the page around this one can know it. What the first read finds
// is where that starts, not a change: a chat that reloads the card on a change
// would otherwise reload it for ever.
let known = null;
function requestIs(status, revision) {
  const changed = known !== null && (status !== known.status || revision > known.revision);
  known = { status, revision: Math.max(revision, known ? known.revision : 0) };
  if (changed) {
    lastNews = Date.now();
    notify("pdw/request-changed", { id: requestId, status });
  }
}

function openInPDW() {
  const a = h("a", "doc-link", "Open in PDW");
  a.href = requestURL;
  a.target = "_blank";
  a.rel = "noopener noreferrer";
  return a;
}

// The frame may not open windows, so the page around it is asked to. A file of
// PDW's own has a signed address, which stays here: the request is opened. This
// runs before a link's own listeners, which may stop the click. A click on a link
// in text being edited places the cursor.
document.addEventListener("click", (event) => {
  const a = event.target.closest && event.target.closest("a[href]");
  if (!a || !framed || a.isContentEditable) return;
  event.preventDefault();
  if (a.protocol !== "https:" && a.protocol !== "http:") return;
  notify("ui/open-link", { url: a.origin === location.origin ? requestURL : a.href });
}, true);

// --- what is on show ---
let form = null;        // the request, with whatever is typed in it
let formBox = null;
let signedOut = true;
let writes = 0;         // a read that began before a change was sent says nothing new
let lastNews = Date.now();
let timer = 0;

function show(...nodes) {
  clear(box);
  nodes.forEach((node) => box.appendChild(node));
  reportHeight(true);
}

// --- sign-in ---
function showSignIn(problem) {
  signedOut = true;
  clearTimeout(timer);
  const view = h("form", "card-signin");
  view.appendChild(h("strong", "", "Sign in to PDW"));
  const input = h("input");
  input.type = "password";
  input.placeholder = "Secret token";
  input.autocomplete = "off";
  input.setAttribute("aria-label", "PDW secret token");
  view.appendChild(input);
  const row = h("div", "row");
  const submit = button("Sign in", "primary");
  submit.type = "submit";
  row.appendChild(submit);
  row.appendChild(openInPDW());
  view.appendChild(row);
  if (problem) {
    const line = h("div", "error", problem);
    line.setAttribute("role", "alert");
    view.appendChild(line);
  }
  if (!keepsToken()) view.appendChild(h("div", "note", "This browser keeps nothing for a page inside another one, so this sign-in ends when the card reloads."));
  view.addEventListener("submit", (event) => {
    event.preventDefault();
    if (!input.value.trim()) return;
    setToken(input.value);
    submit.disabled = true;
    load();
  });
  show(view);
}

// Every call to PDW. A refused token brings the sign-in back; the form is taken
// off the page with what is typed in it and put back by load.
async function call(what) {
  const used = getToken();
  try { return await what(); } catch (err) {
    if (err.status !== 401 && err.status !== 403) throw err;
    if (getToken() === used && !signedOut) showSignIn("PDW refused this sign-in. Sign in again." + (form && form.hasText() ? " What you typed is kept." : ""));
    throw Object.assign(new Error("PDW refused the sign-in, so nothing was sent. Try again."), { status: err.status });
  }
}

// --- the request ---
async function load() {
  if (!getToken()) { showSignIn(""); return; }
  if (!form) show(h("div", "note", "Loading…"));
  signedOut = false;
  let request;
  try { request = await call(() => mutations.get(requestId)); } catch (err) {
    if (signedOut || err.status === 401 || err.status === 403) return;
    const row = h("div", "row");
    if (err.status !== 404) row.appendChild(button("Try again", "", load));
    row.appendChild(openInPDW());
    const problem = h("div", "error", err.status === 404 ? "PDW has no such request." : "Could not load this request: " + err.message);
    if (form) { show(formBox); form.notice(problem.textContent, "error"); schedule(); } else show(problem, row);
    return;
  }
  // Back from the sign-in with something typed: that comes first.
  if (form && form.isBusy()) {
    show(formBox);
    form.notice("");
    seen(request);
    schedule();
    return;
  }
  draw(request);
  schedule();
}

function draw(request) {
  const list = Array.isArray(request.mutations) ? request.mutations : [];
  const total = V.requestMutationCount(request);
  const page = {
    requestId, title: request.title, status: request.status, revision: request.revision, mutations: total,
    pending: request.status === "pending_review", request,
  };
  formBox = h("div", "box");
  form = createReviewForm(formBox, page, {
    tell(state) {
      reportHeight(state !== "resized");
      if (state === "edited" || state === "decided") requestIs(page.status, page.revision);
    },
    edit: (mutationId, endpoint, input) => send(() => saveEdit(page, mutationId, endpoint, input)),
    decide: (action, reason) => send(() => (action === "approve" ? mutations.approve(requestId, page.revision) : mutations.reject(requestId, reason))),
    reload: () => { form = null; load(); },
    items: (shown) => V.groupMutations(shown.mutations || []),
    renderItem,
    appendIntro(node) {
      if (page.request.reason) node.appendChild(h("p", "mreason", page.request.reason));
      if (page.request.requested_by) node.appendChild(h("div", "note", "Asked by " + page.request.requested_by));
      const context = renderContext(page.request.context);
      if (context) node.appendChild(context);
      if (total > list.length) node.appendChild(h("div", "error", "This card shows the first " + list.length + " of " + total + ". Open the request in PDW to see all of them."));
      if (page.request.error) node.appendChild(h("div", "error", page.request.error));
    },
    appendDocuments: (node) => node.appendChild(openInPDW()),
    actions: {
      // The frame may not save files either.
      openFile: framed ? () => notify("ui/open-link", { url: requestURL }) : null,
      loadAttachment: (...file) => call(() => mutations.emailAttachment(...file)),
      loadThreadMessage: (...message) => call(() => mutations.threadMessage(...message)),
    },
    editButton: true,
  });
  requestIs(request.status, request.revision);
  try {
    form.render("This request is " + String(request.status).replace(/_/g, " ") + ".");
  } catch (err) {
    // A request that cannot be drawn in full is never offered for approval.
    console.error(err);
    form = null;
    show(h("div", "error", "This request could not be shown in full, so it cannot be decided here."), openInPDW());
    return;
  }
  show(formBox);
}

// A message that can be edited is drawn compact, without its own heading, so
// the account it goes out from is said here.
function renderItem(request, item, actions) {
  const node = renderMutationItem(request, item, actions);
  if (node.classList.contains("compact")) node.insertBefore(h("p", "mmeta m", item.mutation.operation + " for " + item.mutation.account), node.firstChild);
  return node;
}

// Sends one change, and says what became of the request when PDW refuses it.
async function send(what) {
  writes++;
  try { return await call(what); } catch (err) {
    const body = err.body || {};
    err.conflict = body.conflict === true;
    err.requestStatus = body.status || "";
    if (err.status === 409 && !err.requestStatus) {
      try { err.requestStatus = (await mutations.get(requestId, { limit: 1 })).status; } catch { /* the first error stands */ }
    }
    if (err.requestStatus === "pending_review") err.requestStatus = "";
    if (err.requestStatus) requestIs(err.requestStatus, 0);
    throw err;
  } finally { writes++; lastNews = Date.now(); }
}

const SAVE = { "update-email": "updateEmail", "update-slack-message": "updateSlackMessage", "update-text-message": "updateTextMessage" };

async function saveEdit(page, mutationId, endpoint, input) {
  await mutations[SAVE[endpoint]](requestId, mutationId, input, page.revision);
  // The edit is saved. Without this read, or when more than the edit changed
  // meanwhile, the form keeps its older revision, which PDW will not approve.
  let request;
  try { request = await mutations.get(requestId); } catch { return {}; }
  if (request.revision !== page.revision + 1) return {};
  return { request, revision: request.revision, status: request.status };
}

// What a poll found out.
function seen(request) {
  const page = form.page;
  requestIs(request.status, request.revision);
  if (page.pending) {
    if (request.status !== "pending_review") form.decidedElsewhere(request.status);
    else if (request.revision > page.revision) {
      if (form.isBusy()) form.changedElsewhere(); else load();
    }
  } else if (request.status !== page.status && !form.hasText()) load();
}

function schedule() {
  clearTimeout(timer);
  if (signedOut || !form) return;
  const quiet = Date.now() - lastNews;
  if (!form.page.pending && quiet > GIVE_UP_MS) return;
  timer = setTimeout(poll, quiet > QUIET_MS ? SLOW_POLL_MS : POLL_MS);
}

async function poll() {
  clearTimeout(timer);
  if (signedOut || !form) return;
  const before = writes;
  const polled = form;
  if (!document.hidden && !form.isSending()) {
    try {
      const request = await call(() => mutations.get(requestId, { limit: 1 }));
      if (before === writes && polled === form && !signedOut) seen(request);
    } catch { /* the next one may answer */ }
  }
  schedule();
}
document.addEventListener("visibilitychange", () => { if (!document.hidden) { lastNews = Date.now(); poll(); } });

setClientName("web-inline");
new ResizeObserver(() => reportHeight(false)).observe(box);
load();
