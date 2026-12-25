// The browser's client for the app's JSON API. It is the same API the iOS app
// calls (mobile/src/lib/api.ts): the bearer is "<client_name>:<PDW_SECRET_TOKEN>",
// every request names the client, and the paths below are the phone's paths.

const TOKEN_KEY = "pdw_timeline_token";
export const CLIENT_NAME = "web";

// Accept a one-time token handoff via the URL fragment (#token=...) or, as a
// fallback for terminals that cut links at the "#", a ?token= query param.
// Either way it is stored and immediately stripped from the address bar.
export function adoptTokenFromLocation() {
  if (location.hash.indexOf("#token=") === 0) {
    setToken(decodeURIComponent(location.hash.slice(7)));
    history.replaceState(null, "", location.pathname);
  } else if (location.search.indexOf("token=") !== -1) {
    const qtoken = new URLSearchParams(location.search).get("token");
    if (qtoken) {
      setToken(qtoken);
      history.replaceState(null, "", location.pathname);
    }
  }
}

// A browser that blocks third-party storage throws as soon as a framed page
// reads localStorage, so every access is caught. The token then lives
// in this page alone, until it is left.
let heldToken = null;
export function getToken() {
  if (heldToken !== null) return heldToken;
  try { return localStorage.getItem(TOKEN_KEY) || ""; } catch { return ""; }
}
export function setToken(value) {
  const token = (value || "").trim();
  heldToken = null;
  try { localStorage.setItem(TOKEN_KEY, token); } catch { heldToken = token; }
}
export function clearToken() {
  heldToken = null;
  try { localStorage.removeItem(TOKEN_KEY); } catch { /* nothing was kept */ }
}
// Whether a token given now would still be here after a reload.
export function keepsToken() {
  try { return !!localStorage; } catch { return false; }
}

// The client name requests go out under, for a page that is not the web app.
let clientName = CLIENT_NAME;
export function setClientName(name) { clientName = name; }

export class ApiError extends Error {
  constructor(status, message, body) {
    super(message);
    this.status = status;
    this.body = body || {};
  }
}

function queryString(params) {
  const qs = new URLSearchParams();
  for (const key of Object.keys(params || {})) {
    const value = params[key];
    if (value === "" || value === null || value === undefined) continue;
    qs.set(key, Array.isArray(value) ? value.join(",") : String(value));
  }
  const text = qs.toString();
  return text ? "?" + text : "";
}

export async function request(path, options = {}) {
  const client = options.client || clientName;
  const headers = new Headers(options.headers || {});
  headers.set("Authorization", "Bearer " + client + ":" + getToken());
  headers.set("X-PDW-Client", client);
  headers.set("Accept", "application/json");
  const init = { method: options.method || "GET", headers };
  if (options.keepalive) init.keepalive = true;
  if (options.body !== undefined) {
    headers.set("Content-Type", "application/json");
    init.body = JSON.stringify(options.body);
  }
  const response = await fetch(path + queryString(options.params), init);
  const text = await response.text();
  let parsed = null;
  try { parsed = text ? JSON.parse(text) : null; } catch (e) { parsed = null; }
  if (response.status === 401 || response.status === 403) {
    document.dispatchEvent(new CustomEvent("pdw:unauthorized"));
    throw new ApiError(response.status, "unauthorized");
  }
  if (!response.ok) {
    const message = (parsed && typeof parsed.error === "string" && parsed.error) || text.trim() || ("HTTP " + response.status);
    throw new ApiError(response.status, message, parsed);
  }
  return parsed;
}

// --- timeline ---------------------------------------------------------------

export const PRIORITIES = ["self", "direct", "cc", "noise", "background"];
export const TIMELINE_CONTEXT_MAX_WINDOW = 50;

export const timeline = {
  list(params) { return request("/api/timeline", { params }); },
  sources() { return request("/api/timeline/sources"); },
  item(adapter, eventId) { return request("/api/timeline/item", { params: { adapter, event_id: eventId } }); },
  context(adapter, eventId, before, after) {
    return request("/api/timeline/item/context", { params: { adapter, event_id: eventId, before, after } });
  },
  children(adapter, eventId, child, offset) {
    return request("/api/timeline/item/children", { params: { adapter, event_id: eventId, child, offset } });
  },
};

// --- mutations --------------------------------------------------------------

const REQUESTS = "/api/mutations/requests";
function requestPath(id, ...rest) {
  return [REQUESTS, encodeURIComponent(id), ...rest.map(encodeURIComponent)].join("/");
}

// What the review does without (review_omit.go): the bytes of attachments and
// a thread's closed messages, both read one at a time below, and the plain text
// of a thread it shows as HTML.
const LEAN = { omit: "attachment_data,thread_text,thread_bodies" };

// revision, where a call takes one, is the request as it was read: PDW refuses
// the call (409, body.conflict) when the request has changed since.
function at(revision, params = {}) { return revision > 0 ? { ...params, expected_revision: revision } : params; }

export const mutations = {
  async list(options = {}) {
    const params = {};
    if (options.statuses && options.statuses.length) params.status = options.statuses.join(",");
    if (options.limit) params.limit = options.limit;
    const body = await request(REQUESTS, { params });
    return body.requests || [];
  },
  // page: { offset, limit } — the window of the request's mutations to read.
  async get(id, page) { return (await request(requestPath(id), { params: { ...page, ...LEAN } })).request; },
  // One file of an email: { filename, content_type, data_base64 }. variant is
  // "" for the email as it stands.
  async emailAttachment(requestId, mutationId, variant, index) {
    return (await request(requestPath(requestId, "mutations", mutationId, "email-attachment"), { params: { variant, index } })).attachment;
  },
  // One message of the thread an email replies to: { body_html, body_text, quoted_html }.
  async threadMessage(requestId, mutationId, thread, message) {
    return (await request(requestPath(requestId, "mutations", mutationId, "thread-message"), { params: { thread, message } })).message;
  },
  async approve(id, revision) { return (await request(requestPath(id, "approve"), { method: "POST", params: at(revision, LEAN) })).request; },
  // Mutation policies: GET lists them with their grants and the kill switch;
  // the two writes are reviewer-only switches.
  async policies() { return request("/api/mutations/policies"); },
  async setPolicyMode(id, mode) { return request("/api/mutations/policies/" + encodeURIComponent(id) + "/mode", { method: "POST", body: { mode } }); },
  async setAutoApprove(enabled) { return request("/api/mutations/policies/settings", { method: "POST", body: { auto_approve: enabled } }); },
  // Cancel an approved request before it runs (a scheduled plan).
  async cancel(id, reason) { return (await request(requestPath(id, "cancel"), { method: "POST", params: LEAN, body: { reason: reason || "" } })).request; },
  // Undo a thermostat change that ran: the answer is the new request.
  async undo(id) { return (await request(requestPath(id, "undo"), { method: "POST", params: LEAN })).request; },
  async reject(id, reason) { return (await request(requestPath(id, "reject"), { method: "POST", params: LEAN, body: { reason: reason || "" } })).request; },
  async supersede(id, supersededBy) {
    return (await request(requestPath(id, "supersede"), { method: "POST", params: LEAN, body: { superseded_by: supersededBy } })).request;
  },
  async remove(requestId, mutationId) {
    return (await request(requestPath(requestId, "mutations", mutationId, "remove"), { method: "POST", params: LEAN })).mutation;
  },
  // input: { delivery_mode, selected_variant_id, message: { to, cc, bcc, subject, body_text, body_html, reply_to_thread_id, in_reply_to, references } }
  // The reply fields are echoed back as shown. The server keeps the stored reply_to_message_id
  // (never sent from here) and re-derives the thread, in_reply_to and references from that message.
  async updateEmail(requestId, mutationId, input, revision) {
    return (await request(requestPath(requestId, "mutations", mutationId, "update-email"), { method: "POST", params: at(revision, LEAN), body: input })).mutation;
  },
  async updateSlackMessage(requestId, mutationId, input, revision) {
    return (await request(requestPath(requestId, "mutations", mutationId, "update-slack-message"), { method: "POST", params: at(revision), body: input })).mutation;
  },
  // input: { text } -- the words of a pending android_messages.send_message
  async updateTextMessage(requestId, mutationId, input, revision) {
    return (await request(requestPath(requestId, "mutations", mutationId, "update-text-message"), { method: "POST", params: at(revision), body: input })).mutation;
  },
};

// --- temporary approval tokens (Zach's review of agents' token requests) ----

const APPROVAL_TOKENS = "/api/mutations/approval-tokens";
function approvalTokenPath(id, action) {
  return APPROVAL_TOKENS + "/" + encodeURIComponent(id) + (action ? "/" + action : "");
}

export const approvalTokens = {
  // options: { statuses: [...stored statuses], limit }
  async list(options = {}) {
    const params = {};
    if (options.statuses && options.statuses.length) params.status = options.statuses.join(",");
    if (options.limit) params.limit = options.limit;
    const body = await request(APPROVAL_TOKENS, { params });
    return (body && body.approval_tokens) || [];
  },
  // { approval_token, uses, unclaimed_approved_requests_count, delegation_tiers, target_request }
  get(id) { return request(approvalTokenPath(id)); },
  // body: the narrowing overrides (approval_token_view.js approvalPayload).
  async approve(id, body) {
    return (await request(approvalTokenPath(id, "approve"), { method: "POST", body: { ...(body || {}), decided_via: "web" } })).approval_token;
  },
  async deny(id, note) {
    const body = { decided_via: "web" };
    if (note) body.note = note;
    return (await request(approvalTokenPath(id, "deny"), { method: "POST", body })).approval_token;
  },
  async revoke(id, reason) {
    return (await request(approvalTokenPath(id, "revoke"), { method: "POST", body: { reason: reason || "" } })).approval_token;
  },
};

// --- search (the app's hybrid search tool, POST /api/tools/search) ----------

export const search = {
  async run(input) {
    const body = await request("/api/tools/search", { method: "POST", body: input });
    const data = (body && body.data) || {};
    return { ...data, rows: data.rows || [] };
  },
};

// --- feed (the same routes as the phone's Feed tab) -------------------------

// The marts count these as Zach, so a card seen here leaves the fresh part on
// his phone. A browser cannot read its hostname, so the names are fixed: any
// browser on the live page counts as this laptop (docs/feed.md).
export const FEED_CLIENT = "crobat-web";
export const FEED_DEVICE = "crobat";

export const feed = {
  page(limit = 200) { return request("/api/feed", { client: FEED_CLIENT, params: { limit } }); },
  article(url) { return request("/api/feed/article", { client: FEED_CLIENT, params: { url } }); },
  postEvents(events, options = {}) {
    return request("/api/feed/events", { client: FEED_CLIENT, method: "POST", body: { device: FEED_DEVICE, events }, keepalive: options.keepalive });
  },
};

// A search hit's ref is "<adapter>:<event_id>"; the item endpoint wants the halves.
export function splitRef(ref) {
  const idx = (ref || "").indexOf(":");
  if (idx <= 0) return null;
  return { adapter: ref.slice(0, idx), eventId: ref.slice(idx + 1) };
}

// A cheap authenticated probe used by the token gate.
export function probe() { return request("/api/timeline", { params: { limit: 1 } }); }
