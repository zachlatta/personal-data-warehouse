// Pure view-model helpers for the mutation-review view. Nothing in here
// touches the DOM, so every function runs under node and is covered by
// tests/mutations.test.mjs. They are ports of the helpers the old
// server-rendered review UI (app/internal/mutations/ui.go, calendar_ui.go)
// used, kept behaviourally identical so the SPA reads the same way.

// --- small coercions (the JSON is loosely typed, exactly like the Go side) --

export function str(value) {
  if (value === null || value === undefined) return "";
  if (typeof value === "string") return value;
  if (typeof value === "number" || typeof value === "boolean") return String(value);
  return "";
}

export function trimStr(value) { return str(value).trim(); }

export function asMap(value) {
  return value && typeof value === "object" && !Array.isArray(value) ? value : {};
}

export function mapSlice(value) {
  if (!Array.isArray(value)) return [];
  return value.filter((item) => item && typeof item === "object" && !Array.isArray(item) && Object.keys(item).length > 0);
}

export function stringSlice(value) {
  if (!Array.isArray(value)) return [];
  return value.map((item) => str(item)).filter((item) => item !== "");
}

export function normalizeStringSlice(values) {
  return (values || []).map((value) => str(value).trim()).filter((value) => value !== "");
}

export function intFromAny(value) {
  const n = typeof value === "number" ? value : parseInt(str(value), 10);
  return Number.isFinite(n) ? Math.trunc(n) : 0;
}

export function compactWhitespace(value) { return str(value).trim().split(/\s+/).filter(Boolean).join(" "); }

export function prettyJSON(value) {
  try { return JSON.stringify(value === undefined ? {} : value, null, 2); } catch (e) { return "{}"; }
}

export function plural(n) { return n === 1 ? "" : "s"; }

// --- request list -----------------------------------------------------------

export function displayRequestStatus(status) { return status === "rejected" ? "denied" : (status || ""); }

// A resolved failure must not read as an open one in the list, which is where
// a stale red row is actually noticed. A withdrawn request with a replacement
// reads "replaced" rather than "superseded": the agent took it back for the
// other one, nothing failed.
export function requestListStatus(request) {
  const status = displayRequestStatus(request.status);
  if (!trimStr(request.superseded_by)) return status;
  return status + (request.status === "withdrawn" ? " (replaced)" : " (superseded)");
}

// preconditionText says what a step's precondition checks, in plain words.
export function preconditionText(precondition) {
  const p = asMap(precondition);
  const kind = trimStr(p.kind);
  if (!kind) return "";
  if (kind === "not_home") {
    const minutes = Number(p.within_minutes);
    return "Skipped if the phone was at home (or had no location) in the " + (Number.isFinite(minutes) ? minutes : "?") + " minutes before it runs";
  }
  return "Precondition " + kind;
}

// mutationSchedule is one step's own "Runs at", deadline and precondition,
// which a plan's steps each carry (a trip's away step and its return step).
export function mutationSchedule(mutation) {
  const m = asMap(mutation);
  return { runsAt: trimStr(m.not_before), deadline: trimStr(m.not_after), precondition: preconditionText(m.precondition) };
}

// requestSchedule is a scheduled request's "Runs at" and deadline (the
// API's not_before / not_after), empty strings when it runs once approved.
export function requestSchedule(request) {
  const r = asMap(request);
  return { runsAt: trimStr(r.not_before), deadline: trimStr(r.not_after) };
}

// policyChangeView is a pdw.mutation_policy change as the reviewer reads it:
// PDW's verdict (narrowing or not), why not, and the field-by-field diff.
export function policyChangeView(mutation) {
  if (!mutation || mutation.operation !== "pdw.mutation_policy") return null;
  const change = asMap(asMap(mutation.preview).policy_change);
  const show = (value) => (value === null || value === undefined) ? "none" : (typeof value === "string" ? value : JSON.stringify(value));
  return {
    narrowing: change.narrowing === true,
    summary: trimStr(change.summary),
    widens: stringSlice(change.widens).map((line) => line.trim()).filter(Boolean),
    diff: mapSlice(change.diff).map((line) => ({ field: trimStr(line.field), before: show(line.before), after: show(line.after), verdict: trimStr(line.verdict) })),
  };
}

// policyChangeTable is the diff of a policy change as a table: one header per
// column and the same four cells in every row. Its own class: the request
// list's "rtable" right-aligns its 3rd column and hides the 3rd and 4th on a
// phone, which shifted "After" over the verdict.
export function policyChangeTable(view) {
  return {
    className: "policy-diff",
    headers: ["Field", "Before", "After", "Verdict"],
    rows: (view ? view.diff : []).map((line) => ({ cells: [line.field, line.before, line.after, line.verdict], widens: line.verdict === "widens" })),
  };
}

// policyBadge is the mutation policy's decision as a badge: "would
// auto-approve" for a dry run, who approved it for an enforced policy, and
// why a policy did not cover it. Null when no policy could touch the request.
export function policyBadge(request) {
  const policy = asMap(request && request.policy);
  const decision = trimStr(policy.decision);
  if (!decision) return null;
  const tone = {
    approved: "ok", would_approve: "info", review: "muted", would_refuse: "warn", refused: "bad",
  }[decision] || "muted";
  const reasons = stringSlice(policy.reasons).map((line) => line.trim()).filter(Boolean);
  return { decision, tone, label: trimStr(policy.label) || decision.replace(/_/g, " "), reasons, policyId: trimStr(policy.policy_id), mode: trimStr(policy.mode) };
}

// requestLifecycle is what happened to a request after it was proposed, for
// the header: an agent withdrawal (who, why, and the request that stands in
// for it), a human's supersede link on a dead request, and the request this
// one replaces. `withdrawn` is null unless the status is withdrawn; its reason
// is the row's error, exactly where a reviewer's denial reason lives, so the
// header must not print that line twice.
export function requestLifecycle(request) {
  const supersededBy = trimStr(request.superseded_by);
  const replaces = trimStr(request.replaces);
  const withdrawn = request.status === "withdrawn"
    ? { by: trimStr(request.withdrawn_by) || "an agent", reason: trimStr(request.error), at: trimStr(request.withdrawn_at) }
    : null;
  return { withdrawn, supersededBy, replaces };
}

export function splitRequestsForList(requests) {
  const pending = []; const past = [];
  for (const request of requests || []) (request.status === "pending_review" ? pending : past).push(request);
  return { pending, past };
}

export function requestMutationCount(request) {
  const count = intFromAny(request.mutation_count);
  return count || (Array.isArray(request.mutations) ? request.mutations.length : 0);
}

// How many actions a stopped worker left without an outcome, for the reviewer to close.
export function staleClaimCount(request) { return intFromAny(request.stale_claim_count); }

// What approving runs now, across every page — not the page on screen.
export function requestApproveCount(request) {
  if (typeof request.pending_mutation_count === "number") return request.pending_mutation_count;
  return requestMutationCount(request);
}

// --- paging --------------------------------------------------------------------

// A request's review is read a page of mutations at a time: an inbox cleanup
// is one request of a thousand archives, and read whole it never finished
// loading. The page lives in the address (?page=N) so a reload keeps it.
export const MUTATION_PAGE_SIZE = 50;

export function mutationPageFromSearch(search) {
  const raw = new URLSearchParams(search || "").get("page");
  if (!raw || !/^\d+$/.test(raw)) return 1;
  const page = Number(raw);
  return page >= 1 ? page : 1;
}

export function mutationPageQuery(page) {
  return { offset: (Math.max(1, page) - 1) * MUTATION_PAGE_SIZE, limit: MUTATION_PAGE_SIZE };
}

export function mutationPageView(request) {
  const shown = Array.isArray(request.mutations) ? request.mutations.length : 0;
  const meta = request.mutations_page && typeof request.mutations_page === "object" ? request.mutations_page : null;
  const total = meta ? intFromAny(meta.total) : Math.max(requestMutationCount(request), shown);
  const offset = meta ? intFromAny(meta.offset) : 0;
  const size = meta ? intFromAny(meta.limit) || MUTATION_PAGE_SIZE : Math.max(shown, 1);
  const page = Math.floor(offset / size) + 1;
  const pages = Math.max(1, Math.ceil(total / size));
  return {
    page,
    pages,
    from: shown ? offset + 1 : 0,
    to: offset + shown,
    total,
    prevPage: page > 1 ? page - 1 : null,
    nextPage: meta && meta.next_offset !== null && meta.next_offset !== undefined ? page + 1 : null,
  };
}

// --- mutation classification and grouping -----------------------------------

export const GMAIL_ARCHIVE = "gmail.archive_threads";
export const GMAIL_UNARCHIVE = "gmail.unarchive_threads";
export const GMAIL_MODIFY_THREAD_LABELS = "gmail.modify_thread_labels";
export const GMAIL_SEND_EMAIL = "gmail.send_email";
export const SLACK_MARK_CONVERSATION_READ = "slack.mark_conversation_read";
export const SLACK_SEND_MESSAGE = "slack.send_message";
const CALENDAR_OPS = ["calendar.create_event", "calendar.update_event", "calendar.delete_event"];
const APPLE_NOTES_OPS = ["apple_notes.create_note", "apple_notes.update_note"];
const APPLE_CONTACTS_OPS = ["apple_contacts.create_contact", "apple_contacts.update_contact", "apple_contacts.merge_contacts"];

export function isGmailThreadMutation(m) {
  return m.provider === "gmail" && (
    m.operation === GMAIL_ARCHIVE || m.operation === GMAIL_UNARCHIVE || m.operation === GMAIL_MODIFY_THREAD_LABELS
  );
}
export function isGmailEmailMutation(m) { return m.provider === "gmail" && m.operation === GMAIL_SEND_EMAIL; }
export function isContactMutation(m) {
  return m.provider === "google_people" || m.operation === "contacts.batch_mutation" || m.operation === "google_people.contacts";
}
export function isCalendarMutation(m) { return m.provider === "google_calendar" || CALENDAR_OPS.includes(m.operation); }
export function isAppleNotesMutation(m) { return m.provider === "apple_notes" || APPLE_NOTES_OPS.includes(m.operation); }
export function isAppleContactsMutation(m) { return m.provider === "apple_contacts" || APPLE_CONTACTS_OPS.includes(m.operation); }
export const APPLE_MESSAGES_MARK_READ = "apple_messages.mark_read";
export function isAppleMessagesMarkReadMutation(m) {
  return m.operation === APPLE_MESSAGES_MARK_READ;
}
export const ANDROID_MESSAGES_SEND = "android_messages.send_message";
// isTextMessageMutation is a text to send: android_messages.send_message from
// the Pixel, or a historical apple_messages.send_message from the Mac.
export function isTextMessageMutation(m) {
  if (isAppleMessagesMarkReadMutation(m)) return false;
  return m.provider === "android_messages" || m.operation === ANDROID_MESSAGES_SEND ||
    m.provider === "apple_messages" || m.operation === "apple_messages.send_message";
}
export function isSlackMarkReadMutation(m) {
  return m.provider === "slack" && m.operation === SLACK_MARK_CONVERSATION_READ;
}
export function isSlackSendMessageMutation(m) {
  return m.provider === "slack" && m.operation === SLACK_SEND_MESSAGE;
}

// withOwnError is the mutation as its card draws it: without an error that only
// repeats the request's, which the request's heading already shows. Rejecting,
// withdrawing and an expired approval write one reason to both.
export function withOwnError(request, mutation) {
  const error = trimStr(mutation.error);
  return error && error === trimStr(request && request.error) ? { ...mutation, error: "" } : mutation;
}

// groupMutations mirrors renderMutationList: Gmail thread mutations group by
// operation+account+label changes, contact mutations by account, everything
// else stands alone. Groups keep the position of their first member and report
// "mixed" when members disagree on status.
export function groupMutations(mutations) {
  const items = []; const gmail = new Map(); const contacts = new Map();
  for (let mutation of mutations || []) {
    if (mutation.status === "rejected" && mutation.error === "removed during review") {
      mutation = { ...mutation, status: "removed" };
    }
    // A removed change must not turn a waiting or decided group into "mixed".
    const accountKey = mutation.status === "removed" ? "removed\0" + mutation.account : mutation.account;
    if (isGmailThreadMutation(mutation)) {
      const payload = asMap(mutation.payload);
      const labelChangeKey = mutation.operation === GMAIL_MODIFY_THREAD_LABELS
        ? JSON.stringify([
          stringSlice(payload.add_labels),
          stringSlice(payload.create_and_add_labels),
          stringSlice(payload.remove_labels),
        ])
        : "";
      const key = mutation.operation + "\0" + accountKey + "\0" + labelChangeKey;
      let group = gmail.get(key);
      if (!group) {
        group = { kind: "gmail", operation: mutation.operation, account: mutation.account, status: mutation.status, mutations: [] };
        gmail.set(key, group); items.push(group);
      }
      if (group.status !== mutation.status) group.status = "mixed";
      group.mutations.push(mutation);
      continue;
    }
    if (isContactMutation(mutation)) {
      let group = contacts.get(accountKey);
      if (!group) {
        group = { kind: "contact", account: mutation.account, status: mutation.status, mutations: [] };
        contacts.set(accountKey, group); items.push(group);
      }
      if (group.status !== mutation.status) group.status = "mixed";
      group.mutations.push(mutation);
      continue;
    }
    items.push({ kind: "single", mutation });
  }
  return items;
}

// --- gmail: sender names, labels, bodies -----------------------------------

const GENERIC_SENDER_LOCALS = ["", "no-reply", "noreply", "notifications", "notification", "receipts", "receipt", "support", "hello"];
export function isGenericSenderLocal(value) { return GENERIC_SENDER_LOCALS.includes(str(value).trim().toLowerCase()); }

export function titleSenderName(value) {
  return str(value).replace(/[._-]/g, " ").split(/\s+/).filter(Boolean)
    .map((part) => part[0].toUpperCase() + part.slice(1).toLowerCase()).join(" ");
}

export function gmailSenderDisplayName(from, subject) {
  from = trimStr(from);
  const lt = from.indexOf("<");
  if (lt >= 0) {
    const displayName = from.slice(0, lt).trim().replace(/^"+|"+$/g, "");
    if (displayName) return displayName;
  }
  const address = from.replace(/^[<>]+|[<>]+$/g, "");
  const at = address.indexOf("@");
  const hasDomain = at >= 0;
  const local = hasDomain ? address.slice(0, at) : address;
  const domain = hasDomain ? address.slice(at + 1) : "";
  let domainName = domain;
  const dot = domainName.indexOf(".");
  if (dot > 0) domainName = domainName.slice(0, dot);
  if (domain.includes("uber")) return "Uber Receipts";
  if (domain.includes("hcb")) return "HCB";
  if (domain.includes("turbotenant")) return "TurboTenant";
  if (domain.includes("dinobox")) return "dinobox";
  if (hasDomain && !isGenericSenderLocal(local)) return titleSenderName(local);
  if (hasDomain && domainName !== "") return titleSenderName(domainName);
  if (subject) return subject;
  return from;
}

// gmailMessageSender labels one message's sender: the display name and the
// address together, because a review has to be able to check the address.
export function gmailMessageSender(message) {
  const address = trimStr(asMap(message).from_address);
  const name = trimStr(asMap(message).from_name);
  if (name && address && name !== address) return name + " <" + address + ">";
  return name || address || "Unknown sender";
}

export function senderInitial(value) {
  const m = /[A-Za-z0-9]/.exec(str(value).trim());
  return m ? m[0].toUpperCase() : "?";
}

export function truncateRunes(value, max) {
  if (max <= 0) return "";
  const runes = Array.from(str(value));
  if (runes.length <= max) return str(value);
  if (max <= 3) return runes.slice(0, max).join("");
  return runes.slice(0, max - 3).join("") + "...";
}

export function formatGmailLabel(value) {
  const normalized = trimStr(value);
  if (normalized === "" || normalized.startsWith("Label_")) return "";
  switch (normalized) {
    case "INBOX": case "TRASH": case "SPAM": case "CATEGORY_PERSONAL": return "";
    case "UNREAD": return "Unread";
    case "IMPORTANT": return "Important";
    case "STARRED": return "Starred";
    case "SENT": return "Sent";
    case "CATEGORY_UPDATES": return "Updates";
    case "CATEGORY_PROMOTIONS": return "Promotions";
    case "CATEGORY_SOCIAL": return "Social";
    case "CATEGORY_FORUMS": return "Forums";
  }
  return normalized.replace(/^CATEGORY_/, "").replace(/_/g, " ");
}

export function appendVisibleGmailLabels(existing, labels) {
  const out = existing.slice(); const seen = new Set(out);
  for (const label of labels || []) {
    const normalized = formatGmailLabel(label);
    if (!normalized || seen.has(normalized)) continue;
    out.push(normalized); seen.add(normalized);
  }
  return out;
}

export function hasGmailUnreadLabel(labels) {
  return (labels || []).some((label) => str(label).trim().replace(/ /g, "_").toUpperCase() === "UNREAD");
}

// gmailThreadSummary is everything the thread row needs, resolved once.
export function gmailThreadSummary(thread) {
  const subject = trimStr(thread.subject) || "(no subject)";
  const sender = trimStr(thread.latest_from_address) || "Unknown sender";
  const messages = mapSlice(thread.messages);
  const messageCount = intFromAny(thread.message_count) || messages.length;
  const rawLabels = stringSlice(thread.labels);
  let labels = intFromAny(thread.inbox_message_count) > 0 ? ["Inbox"] : [];
  labels = appendVisibleGmailLabels(labels, rawLabels);
  return {
    threadId: trimStr(thread.thread_id),
    subject,
    // The real Gmail display name when the preview carries it (the warehouse
    // lifts the From header out of payload_json); the address-derived guess
    // only when it does not.
    senderName: trimStr(thread.latest_from_name) || gmailSenderDisplayName(sender, subject),
    latestPreview: truncateRunes(trimStr(thread.latest_preview), 420),
    latestAt: trimStr(thread.latest_at),
    messages,
    messageCount,
    labels,
    unread: hasGmailUnreadLabel(rawLabels),
  };
}

// A message opens when it carries UNREAD; when the thread is unread but its
// messages carry no label_ids at all, the last one opens instead.
export function gmailMessageOpen(message, index, messages, threadUnread) {
  if (hasGmailUnreadLabel(stringSlice(message.label_ids))) return true;
  const hasLabelIDs = Object.prototype.hasOwnProperty.call(message, "label_ids");
  return threadUnread && !hasLabelIDs && index === messages.length - 1;
}

export function gmailMutationGroupThreads(mutations) {
  const threads = [];
  for (const mutation of mutations) {
    let mutationThreads = mapSlice(asMap(mutation.preview).threads);
    if (mutationThreads.length === 0) {
      mutationThreads = gmailMutationThreadIDs(mutation).map((thread_id) => ({ thread_id }));
    }
    threads.push(...mutationThreads);
  }
  return threads;
}

export function gmailMutationThreadIDs(mutation) {
  const ids = stringSlice(asMap(mutation.payload).thread_ids);
  if (ids.length) return ids;
  return mapSlice(asMap(mutation.preview).threads).map((t) => trimStr(t.thread_id)).filter(Boolean);
}

export function gmailMutationGroupTitle(verb, threadCount) { return verb + " " + threadCount + " Gmail thread" + plural(threadCount); }

export function gmailMutationGroupVerb(operation) {
  if (operation === GMAIL_UNARCHIVE) return "Unarchive";
  if (operation === GMAIL_MODIFY_THREAD_LABELS) return "Update labels";
  return "Archive";
}

function humanList(values) {
  values = stringSlice(values);
  if (values.length <= 1) return values.join("");
  if (values.length === 2) return values.join(" and ");
  return values.slice(0, -1).join(", ") + ", and " + values[values.length - 1];
}

export function gmailMutationLabelChanges(payload = {}) {
  payload = asMap(payload);
  return [
    { kind: "created", heading: "Create if missing + add", symbol: "+", labels: stringSlice(payload.create_and_add_labels) },
    { kind: "added", heading: "Labels added", symbol: "+", labels: stringSlice(payload.add_labels) },
    { kind: "removed", heading: "Labels removed", symbol: "−", labels: stringSlice(payload.remove_labels) },
  ];
}

export function gmailMutationGroupActionText(operation, threadCount, payload = {}) {
  const noun = threadCount === 1 ? "this thread" : "these threads";
  if (operation === GMAIL_UNARCHIVE) return "Restores " + noun + " to the Inbox.";
  if (operation === GMAIL_MODIFY_THREAD_LABELS) {
    const [created, added, removed] = gmailMutationLabelChanges(payload);
    const createAndAdd = humanList(created.labels);
    const add = humanList(added.labels);
    const remove = humanList(removed.labels);
    const changes = [];
    if (createAndAdd) changes.push("Creates and adds " + createAndAdd);
    if (add) changes.push((changes.length ? "adds " : "Adds ") + add);
    if (remove) changes.push((changes.length ? "removes " : "Removes ") + remove);
    let summary = changes.join(" and ");
    if (changes.length > 2) summary = changes.slice(0, -1).join(", ") + ", and " + changes[changes.length - 1];
    return summary + " on " + noun + ".";
  }
  return "Removes " + noun + " from the Inbox.";
}

export function gmailMutationGroupStatus(status, mutationCount) {
  status = status || "unknown";
  return mutationCount <= 1 ? status : mutationCount + " " + status;
}

// A forward (email.forward, from email_view.go) names the original and the
// files the executor re-sends from Gmail with it. The forwarded text is the
// body's quoted part; the files are not editable in review.
export function gmailForwardView(email) {
  const forward = asMap(asMap(email).forward);
  if (!trimStr(forward.message_id)) return null;
  const subject = trimStr(forward.subject);
  const from = trimStr(forward.from);
  const files = mapSlice(forward.attachments).map((file) => ({
    filename: str(file.filename), contentType: str(file.content_type), size: intFromAny(file.size),
  }));
  return {
    heading: "Forwarding " + (subject ? "“" + subject + "”" : "a message") + (from ? " from " + from : ""),
    files,
    filesText: files.length
      ? "Also sends the original's " + files.length + " attachment" + plural(files.length) + ": " + files.map((file) => file.filename).join(", ")
      : "The original has no attachments.",
    quoteLabel: "Forwarded message",
  };
}

export function gmailEmailTitle(deliveryMode) { return deliveryMode === "draft" ? "Create Gmail draft" : "Send Gmail email"; }
export function gmailEmailActionText(deliveryMode) {
  return deliveryMode === "draft" ? "Creates a Gmail draft after approval." : "Will send this email after approval.";
}

const ENTITIES = { amp: "&", lt: "<", gt: ">", quot: '"', apos: "'", nbsp: " " };
export function unescapeHTML(value) {
  return str(value).replace(/&(#x[0-9a-f]+|#[0-9]+|[a-z]+);/gi, (whole, body) => {
    if (body[0] === "#") {
      const code = body[1].toLowerCase() === "x" ? parseInt(body.slice(2), 16) : parseInt(body.slice(1), 10);
      return Number.isFinite(code) ? String.fromCodePoint(code) : whole;
    }
    const named = ENTITIES[body.toLowerCase()];
    return named !== undefined ? named : whole;
  });
}

// htmlFragmentText is the Go helper of the same name: strip tags, turning
// <br>, </div> and </p> into line breaks, then drop blank lines.
export function htmlFragmentText(value) {
  value = str(value).replace(/\r\n/g, "\n");
  let out = ""; let index = 0;
  while (index < value.length) {
    if (value[index] !== "<") { out += value[index]; index += 1; continue; }
    const end = value.indexOf(">", index);
    if (end < 0) break;
    const tag = value.slice(index, end + 1).toLowerCase();
    if (tag.startsWith("<br") || tag.startsWith("</div") || tag.startsWith("</p")) out += "\n";
    index = end + 1;
  }
  return normalizeStringSlice(unescapeHTML(out).split("\n")).join("\n");
}

// gmailBodyFrameHeight estimates a sandboxed iframe's height from the text
// it will show, since a sandboxed frame cannot report its own scroll height.
export function gmailBodyFrameHeight(bodyHTML, quoted) {
  const lines = normalizeStringSlice(htmlFragmentText(bodyHTML).split("\n"));
  let visualLines = 1;
  if (lines.length > 0) {
    visualLines = 0;
    for (const line of lines) visualLines += Math.max(1, Math.floor((Array.from(line).length + 89) / 90));
  }
  let height = 76 + visualLines * 20;
  const lower = str(bodyHTML).toLowerCase();
  if (lower.includes("<img")) height += 140;
  if (lower.includes("<table")) height += 24;
  const [minHeight, maxHeight] = quoted ? [112, 200] : [128, 240];
  return Math.min(maxHeight, Math.max(minHeight, height));
}

export function emailHTMLDocument(bodyHTML) {
  const safeBody = str(bodyHTML).replace(/<script\b[^>]*>[\s\S]*?<\/script\s*>/gi, "");
  return '<!doctype html><html><head><meta http-equiv="Content-Security-Policy" content="default-src \'none\'; img-src https: http: data:; style-src \'unsafe-inline\'"><base target="_blank"><style>html,body{margin:0;padding:0;background:white;color:#202124;font-family:Arial,sans-serif;}img{max-width:100%;height:auto;}table{max-width:100%;}a{color:#1a73e8;}</style></head><body>'
    + safeBody + "</body></html>";
}

export function splitGmailQuotedHTML(bodyHTML) {
  bodyHTML = trimStr(bodyHTML);
  for (const pattern of ['<div class="gmail_quote gmail_quote_container"', '<div class="gmail_quote"', '<blockquote class="gmail_quote"']) {
    const index = bodyHTML.indexOf(pattern);
    if (index > 0) return { body: bodyHTML.slice(0, index).trim(), quoted: bodyHTML.slice(index).trim() };
  }
  return { body: bodyHTML, quoted: "" };
}

export function parsePreviewTime(value) {
  value = trimStr(value);
  if (!value) return null;
  const normalized = /^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(\.\d+)?$/.test(value) ? value.replace(" ", "T") + "Z" : value;
  const d = new Date(normalized);
  return isNaN(d.getTime()) ? null : d;
}

const MONTHS_SHORT = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
export function formatGmailCompactTime(value) {
  const d = parsePreviewTime(value);
  return d ? MONTHS_SHORT[d.getUTCMonth()] + " " + d.getUTCDate() : str(value);
}
export function formatGmailFullTime(value) {
  const d = parsePreviewTime(value);
  if (!d) return trimStr(value);
  const p2 = (n) => (n < 10 ? "0" : "") + n;
  return MONTHS_SHORT[d.getUTCMonth()] + " " + d.getUTCDate() + ", " + d.getUTCFullYear() + " " + p2(d.getUTCHours()) + ":" + p2(d.getUTCMinutes()) + " UTC";
}

// normalizeEmailText is the old composer's text normalizer: CRLF to LF, trailing
// whitespace off each line, blank lines only kept when interior.
export function normalizeEmailText(value) {
  return str(value).replace(/\r\n/g, "\n").split("\n").map((line) => line.replace(/\s+$/, ""))
    .filter((line, index, lines) => line.trim() !== "" || (index > 0 && index < lines.length - 1)).join("\n").trim();
}

const DROP_SUBTREE_ELEMENTS = new Set([
  "script", "style", "svg", "math", "iframe", "frame", "frameset", "object",
  "embed", "applet", "noscript", "template", "form", "input", "button",
  "select", "textarea", "base", "meta", "link", "xmp", "noembed", "plaintext",
  "audio", "video", "source", "canvas", "marquee",
]);

const ALLOWED_EDITOR_ELEMENTS = new Set([
  "p", "div", "br", "span", "strong", "b", "em", "i", "u", "s", "strike",
  "del", "ins", "sub", "sup", "a", "ul", "ol", "li", "h1", "h2", "h3", "h4",
  "h5", "h6", "blockquote", "pre", "code", "hr", "table", "thead", "tbody",
  "tfoot", "tr", "th", "td", "caption", "colgroup", "col", "img", "font",
  "center", "small", "big", "abbr", "cite", "dl", "dt", "dd", "section",
  "article", "header", "footer",
]);

const ALLOWED_EDITOR_ATTRS = new Set([
  "href", "src", "alt", "title", "target", "rel", "style", "class", "dir",
  "align", "valign", "width", "height", "colspan", "rowspan", "cellpadding",
  "cellspacing", "border", "color", "face", "size", "start", "type",
  "role", "bgcolor", "background", "nowrap",
]);

function isSafeURL(raw, isSrc) {
  const cleaned = str(raw).replace(/[\u0000-\u0020\u007f]+/g, "").toLowerCase();
  if (!cleaned || cleaned.startsWith("#") || cleaned.startsWith("/")) return true;
  for (const prefix of ["http://", "https://", "mailto:", "tel:", "cid:"]) {
    if (cleaned.startsWith(prefix)) return true;
  }
  if (isSrc) {
    for (const prefix of ["data:image/png", "data:image/jpeg", "data:image/jpg", "data:image/gif", "data:image/webp"]) {
      if (cleaned.startsWith(prefix)) return true;
    }
  }
  return !cleaned.includes(":");
}

function isSafeStyle(raw) {
  const lower = str(raw).replace(/[\u0000-\u0020\u007f]+/g, "").toLowerCase();
  for (const bad of ["javascript:", "vbscript:", "expression(", "@import", "behavior:", "-moz-binding"]) {
    if (lower.includes(bad)) return false;
  }
  const idx = lower.indexOf("url(");
  if (idx >= 0) {
    const rest = lower.slice(idx + 4).replace(/^["']+/, "");
    if (!rest.startsWith("https://") && !rest.startsWith("http://")) return false;
  }
  return true;
}

function sanitizeNodeTree(parent, { stripClass = false } = {}) {
  for (let child = parent.firstChild; child;) {
    const next = child.nextSibling;
    if (child.nodeType === 8) { // Comment
      parent.removeChild(child);
    } else if (child.nodeType === 1) { // Element
      const tag = child.tagName.toLowerCase();
      if (DROP_SUBTREE_ELEMENTS.has(tag)) {
        parent.removeChild(child);
      } else if (!ALLOWED_EDITOR_ELEMENTS.has(tag)) {
        sanitizeNodeTree(child, { stripClass });
        while (child.firstChild) parent.insertBefore(child.firstChild, child);
        parent.removeChild(child);
      } else {
        for (const attr of Array.from(child.attributes)) {
          const name = attr.name.toLowerCase();
          if (!ALLOWED_EDITOR_ATTRS.has(name) || (stripClass && name === "class")) {
            child.removeAttribute(attr.name);
            continue;
          }
          if (name === "href" || name === "src" || name === "background") {
            if (!isSafeURL(attr.value, name !== "href")) child.setAttribute(attr.name, "#");
          } else if (name === "style" && !isSafeStyle(attr.value)) {
            child.removeAttribute(attr.name);
          }
        }
        sanitizeNodeTree(child, { stripClass });
      }
    }
    child = next;
  }
}

// sanitizeEmailEditorHTML parses HTML into an inert DOM document (DOMParser)
// with a strict element/attribute allow-list so executable markup never runs
// and visible text (including "once = 5", "only=yes", etc.) is never altered.
export function sanitizeEmailEditorHTML(value) {
  const raw = str(value);
  if (!raw.trim()) return "";
  const doc = new DOMParser().parseFromString(raw, "text/html");
  sanitizeNodeTree(doc.body, { stripClass: false });
  return doc.body.innerHTML.trim();
}

// sanitizePastedHTML parses clipboard HTML into an inert DOM document with the
// same allow-list while stripping noisy class attributes.
export function sanitizePastedHTML(value) {
  const raw = str(value);
  if (!raw.trim()) return "";
  const doc = new DOMParser().parseFromString(raw, "text/html");
  sanitizeNodeTree(doc.body, { stripClass: true });
  return doc.body.innerHTML.trim();
}

// assembleEmailBody is what the old form's editor sync produced for the
// hidden body_html/body_text fields: editor, then signature, then the quoted
// thread, in that order, separated by an empty div (HTML) or a blank line
// (text). The server splits the stored body on exactly those seams next time
// it builds the editor view, so the order is load-bearing.
export function assembleEmailBody({ editorHTML, editorText, signatureHTML, signatureText, quotedHTML, quotedText }) {
  const body_html = [trimStr(editorHTML), trimStr(signatureHTML), trimStr(quotedHTML)].filter(Boolean).join("<div><br></div>");
  const body_text = [str(editorText).replace(/\s+$/, ""), normalizeEmailText(signatureText), normalizeEmailText(quotedText)].filter(Boolean).join("\n\n") + "\n";
  return { body_html, body_text };
}

export function splitEmailAddressList(value) {
  const fields = [];
  let current = "";
  let inQuotes = false;
  let escaped = false;
  const flush = () => {
    const entry = current.trim();
    if (entry) fields.push(entry);
    current = "";
    inQuotes = false;
    escaped = false;
  };
  for (const ch of str(value)) {
    if (ch === "\n" || ch === "\r") { flush(); continue; }
    if (escaped) { current += ch; escaped = false; continue; }
    if (ch === "\\" && inQuotes) { current += ch; escaped = true; continue; }
    if (ch === '"') { inQuotes = !inQuotes; current += ch; continue; }
    if (ch === "," && !inQuotes) { flush(); continue; }
    current += ch;
  }
  flush();
  return normalizeStringSlice(fields);
}

// --- contacts ---------------------------------------------------------------

export function canonicalContactOp(op) {
  switch (op) {
    case "create": return "create_contact";
    case "update": return "update_contact";
    case "delete": return "delete_contact";
  }
  return op;
}

function emptySummary(s) { return !s.displayName && !s.primaryEmail && !s.primaryPhone && !s.organization; }

export function contactOperationSummary(operation) {
  operation = asMap(operation);
  let summary = contactSummaryFromSummaryMap(asMap(operation.summary));
  if (!emptySummary(summary)) return summary;
  for (const key of ["person", "after", "before"]) {
    summary = contactSummaryFromPerson(asMap(operation[key]));
    if (!emptySummary(summary)) return summary;
  }
  summary = contactSummaryFromFlatOperation(operation);
  if (!emptySummary(summary)) return summary;
  return { displayName: "", primaryEmail: "", primaryPhone: "", organization: "" };
}

export function contactSummaryFromSummaryMap(value) {
  return {
    displayName: trimStr(value.display_name), primaryEmail: trimStr(value.primary_email),
    primaryPhone: trimStr(value.primary_phone), organization: trimStr(value.organization),
  };
}

function contactPersonValue(person, ...keys) {
  for (const key of keys) if (Object.prototype.hasOwnProperty.call(person, key)) return person[key];
  return null;
}

export function contactSummaryFromPerson(person) {
  person = asMap(person);
  return {
    displayName: mapSlice(person.names).map(contactNameText).find(Boolean) || "",
    primaryEmail: firstContactFieldValue(contactPersonValue(person, "emailAddresses", "email_addresses", "emails"), "value"),
    primaryPhone: firstContactFieldValue(contactPersonValue(person, "phoneNumbers", "phone_numbers", "phones"), "value", "canonicalForm"),
    organization: contactOrganizationSummary(contactPersonValue(person, "organizations")),
  };
}

// Some proposers put the fields straight on the operation instead of inside a
// Google Person; both shapes must read the same.
export function contactSummaryFromFlatOperation(operation) {
  let displayName = trimStr(operation.display_name);
  if (!displayName) displayName = (trimStr(operation.given_name) + " " + trimStr(operation.family_name)).trim();
  let organization = trimStr(operation.organization);
  const jobTitle = trimStr(operation.job_title);
  if (jobTitle) organization = organization ? jobTitle + ", " + organization : jobTitle;
  return { displayName, primaryEmail: trimStr(operation.primary_email), primaryPhone: trimStr(operation.primary_phone), organization };
}

export function personFromFlatOperation(operation) {
  operation = asMap(operation);
  const person = {};
  const given = trimStr(operation.given_name); const family = trimStr(operation.family_name);
  let displayName = trimStr(operation.display_name);
  if (!displayName) displayName = (given + " " + family).trim();
  if (displayName || given || family) {
    const name = {};
    if (displayName) name.displayName = displayName;
    if (given) name.givenName = given;
    if (family) name.familyName = family;
    person.names = [name];
  }
  const email = trimStr(operation.primary_email);
  if (email) person.emailAddresses = [{ value: email }];
  const phone = trimStr(operation.primary_phone);
  if (phone) person.phoneNumbers = [{ canonicalForm: phone, value: phone }];
  const organization = trimStr(operation.organization); const jobTitle = trimStr(operation.job_title);
  if (organization || jobTitle) {
    const org = {};
    if (organization) org.name = organization;
    if (jobTitle) org.title = jobTitle;
    person.organizations = [org];
  }
  return person;
}

export function contactOperationTitle(op) {
  switch (op) {
    case "create_contact": return "Create contact";
    case "update_contact": return "Update contact";
    case "delete_contact": return "Delete contact";
  }
  return "Change contact";
}

export function contactSummaryTitle(summary, operation) {
  for (const value of [summary.displayName, summary.primaryEmail, trimStr(asMap(operation).resource_name)]) if (value) return value;
  return "Unnamed contact";
}

export function contactClearedFields(operation) { return stringSlice(asMap(operation).clear_person_fields); }

export function contactUpdateFields(operation) {
  operation = asMap(operation);
  for (const key of ["update_person_fields", "updatePersonFields"]) {
    const value = operation[key];
    const values = stringSlice(value);
    if (values.length) return values;
    const text = trimStr(value);
    if (text) return normalizeStringSlice(text.split(","));
  }
  return [];
}

// contactEffect describes what approving the operation does. A masked field
// with no incoming value is a wipe, not an edit, so cleared fields are named
// separately: that sentence is the only thing between an approval click and
// silently emptying a field in Google Contacts.
export function contactEffect(operation, op) {
  const cleared = contactClearedFields(operation);
  if (op === "update_contact") {
    const replaced = contactUpdateFields(operation).filter((field) => !cleared.includes(field));
    return { replaced, cleared, sentence: "" };
  }
  if (op === "delete_contact") return { replaced: [], cleared: [], sentence: "Deletes this contact from Google Contacts." };
  if (op === "create_contact") return { replaced: [], cleared: [], sentence: "Creates a new Google Contact." };
  return { replaced: [], cleared: [], sentence: "" };
}

// contactEtagWarning: the executor refuses an operation whose contact has
// moved past the state the proposal was built on, so approving one can only
// produce a failed run. Say so at review time instead.
export function contactEtagWarning(operation, op) {
  if (op !== "update_contact" && op !== "delete_contact") return "";
  operation = asMap(operation);
  if (operation.contact_found === false) return "This contact is not in the synced Google Contacts copy, so the change cannot be previewed.";
  if (operation.etag_is_current === false) return "This contact changed since this was proposed, so the change will be refused. Re-propose it against the current contact.";
  return "";
}

export function contactFieldDisplayValue(value) { return contactFieldValueSummary(value) || "Not set"; }

export function contactFieldValueSummary(value) {
  if (value === null || value === undefined) return "";
  if (Array.isArray(value)) return value.map((item) => contactFieldMapSummary(asMap(item))).filter(Boolean).join("; ");
  if (typeof value === "object") return contactFieldMapSummary(value);
  return compactWhitespace(str(value));
}

// What a row holds in parts, and as a whole when that says something else:
// Google takes both.
function partsAndWhole(value, keys, by, whole) {
  const parts = keys.map((key) => trimStr(value[key])).filter(Boolean).join(by);
  const text = compactWhitespace(value[whole]);
  const known = parts.toLowerCase().split(/[\s,]+/);
  return parts && text.toLowerCase().split(/[\s,]+/).every((word) => !word || known.includes(word)) ? parts : [parts, text].filter(Boolean).join(" / ");
}

// Google works out displayName itself, so it only stands in for a missing name.
function contactNameText(name) {
  return partsAndWhole(name, ["honorificPrefix", "givenName", "middleName", "familyName", "honorificSuffix"], " ", "unstructuredName") || trimStr(name.displayName);
}

// What Google writes comes first; what a row says about itself (displayName,
// canonicalForm) is said beside it, or alone when there is nothing else.
export function contactFieldMapSummary(value) {
  value = asMap(value);
  const written = trimStr(value.value), called = trimStr(value.displayName);
  const date = asMap(value.date);
  const text = (written && (trimStr(value.key) ? trimStr(value.key) + ": " : "") + written + (called && called !== written ? " “" + called + "”" : "")) ||
    [contactOrganizationSummary([value]), trimStr(value.department)].filter(Boolean).join(", ") ||
    contactNameText(value) ||
    partsAndWhole(value, ["streetAddress", "extendedAddress", "poBox", "city", "region", "postalCode", "country"], ", ", "formattedValue") ||
    [date.year, date.month, date.day].filter(Boolean).map((part) => String(part).padStart(2, "0")).join("-") || trimStr(value.canonicalForm);
  if (!text) return compactWhitespace(prettyJSON(value));
  return text + (trimStr(value.type) ? " (" + trimStr(value.type) + ")" : "");
}

export function firstContactFieldValue(value, ...keys) {
  for (const item of mapSlice(value)) {
    const text = firstContactValueFromMap(item, ...keys);
    if (text) return text;
  }
  return "";
}

export function firstContactValueFromMap(value, ...keys) {
  for (const key of keys) {
    const text = trimStr(asMap(value)[key]);
    if (text) return text;
  }
  return "";
}

export function contactOrganizationSummary(value) {
  for (const item of mapSlice(value)) {
    const name = trimStr(item.name); const title = trimStr(item.title);
    if (name && title) return title + ", " + name;
    if (name) return name;
    if (title) return title;
  }
  return "";
}

export function contactMutationGroupOperations(mutations) {
  const out = [];
  for (const mutation of mutations) {
    let ops = mapSlice(asMap(mutation.preview).operations);
    if (ops.length === 0) ops = mapSlice(asMap(mutation.payload).operations);
    for (const operation of ops) out.push({ operation, mutation });
  }
  return out;
}

export function contactMutationGroupTitle(count) { return "Apply " + count + " contact change" + plural(count); }

export function contactOperationClass(op) {
  switch (op) {
    case "delete_contact": return "destructive";
    case "create_contact": return "creating";
    case "update_contact": return "updating";
  }
  return "";
}

// --- request context --------------------------------------------------------

export function splitRequestContext(ctx) {
  ctx = asMap(ctx);
  const source = trimStr(ctx.source); const note = trimStr(ctx.note);
  const identifications = mapSlice(ctx.identifications);
  // The policy decision has its own badge in the header.
  const handled = new Set(["policy"]);
  if (source) handled.add("source");
  if (note) handled.add("note");
  if (identifications.length) handled.add("identifications");
  const leftover = {};
  for (const key of Object.keys(ctx)) if (!handled.has(key)) leftover[key] = ctx[key];
  const empty = !source && !note && !identifications.length && Object.keys(leftover).length === 0;
  return { source, note, identifications, leftover, empty };
}

export function identificationView(item) {
  item = asMap(item);
  const name = trimStr(item.inferred_name) || trimStr(item.name) || trimStr(item.display_name) || "Unidentified";
  return {
    name, confidence: trimStr(item.confidence), action: trimStr(item.action), maskedPhone: trimStr(item.masked_phone),
    evidence: stringSlice(item.evidence).map((line) => line.trim()).filter(Boolean),
  };
}

export function confidenceCSSClass(confidence) {
  switch (trimStr(confidence).toLowerCase()) {
    case "high": return "confidence-high";
    case "medium-high": return "confidence-medium-high";
    case "medium": return "confidence-medium";
    case "medium-low": return "confidence-medium-low";
    case "low": return "confidence-low";
  }
  return "";
}

// --- calendar ---------------------------------------------------------------

export function calendarOperation(mutation) {
  const preview = asMap(asMap(mutation.preview).event);
  let operation = str(preview.operation).toLowerCase();
  if (!operation) {
    switch (mutation.operation) {
      case "calendar.create_event": operation = "create"; break;
      case "calendar.update_event": operation = "update"; break;
      case "calendar.delete_event": operation = "delete"; break;
    }
  }
  return operation;
}

export function calendarVerbForOperation(op) {
  switch (op) {
    case "create": return "Create event";
    case "update": return "Update event";
    case "delete": return "Delete event";
  }
  return "Change event";
}

export function calendarTitle(mutation, preview, operation, verb) {
  let title = trimStr(preview.summary);
  if (operation === "update" && !title) title = trimStr(asMap(asMap(mutation.payload).patch).summary);
  if (operation === "delete" && !title) title = "Cancel this event";
  if (!title) title = trimStr(mutation.title);
  if (!title) title = verb + " calendar event";
  return title;
}

export function calendarStatusClass(status) {
  switch (status) {
    case "pending_review": return "pending";
    case "approved": return "approved";
    case "succeeded": case "observed": return "succeeded";
    case "rejected": case "failed_terminal": case "blocked_missing_credentials": return "failed";
    case "failed_retryable": case "outcome_unknown": return "retry";
  }
  return "";
}

export function humanStatus(status) {
  switch (status) {
    case "pending_review": return "Pending review";
    case "blocked_missing_credentials": return "Blocked";
    case "failed_retryable": return "Retrying";
    case "failed_terminal": return "Failed";
    case "outcome_unknown": return "Outcome unknown";
  }
  if (!status) return "";
  return status[0].toUpperCase() + status.slice(1);
}

export function notifyClass(value) { return value === "none" ? "off" : value === "externalOnly" ? "external" : "all"; }
export function notifyIcon(value) { return value === "none" ? "🔕" : "🔔"; }
export function sendUpdatesLabel(value) {
  return value === "none" ? "Don't notify" : value === "externalOnly" ? "External guests only" : "All guests";
}
export function deleteNotificationSentence(value) {
  return value === "none" ? "Guests will not be notified." : value === "externalOnly" ? "External guests will be notified." : "Guests will be notified.";
}

export function humanFieldName(key) {
  const known = { summary: "Summary", description: "Description", location: "Location", start: "Start", end: "End", attendees: "Guests", recurrence: "Recurrence" };
  if (known[key]) return known[key];
  return key ? key[0].toUpperCase() + key.slice(1) : key;
}

export function humanResponseStatus(status) {
  switch (status) {
    case "accepted": return "Accepted";
    case "declined": return "Declined";
    case "tentative": return "Maybe";
    case "needsAction": return "Awaiting reply";
  }
  return status;
}

export function calendarInitials(name, email) {
  let source = trimStr(name) || trimStr(email);
  if (!source) return "?";
  const at = source.indexOf("@");
  if (at >= 0) source = source.slice(0, at);
  const fields = source.replace(/[._-]/g, " ").split(/\s+/).filter(Boolean);
  if (fields.length === 0) return Array.from(source)[0].toUpperCase();
  if (fields.length === 1) return Array.from(fields[0])[0].toUpperCase();
  return (Array.from(fields[0])[0] + Array.from(fields[fields.length - 1])[0]).toUpperCase();
}

const AVATAR_PALETTE = ["a", "b", "c", "d", "e", "f", "g", "h"];
export function calendarAvatarColor(seed) {
  if (!seed) return AVATAR_PALETTE[0];
  let sum = 0;
  for (const ch of seed) sum += ch.codePointAt(0);
  return "color-" + AVATAR_PALETTE[sum % AVATAR_PALETTE.length];
}

// Resolve a wall clock using the browser's IANA data. Try the offsets on
// either side of a transition, preferring the first occurrence in a fold.
// In a gap the pre-transition offset moves the clock forward by the gap.
function calendarInstant(wall, zone) {
  const fmt = new Intl.DateTimeFormat("en-US", { timeZone: zone, timeZoneName: "longOffset" });
  const offset = (ms) => {
    const name = fmt.formatToParts(ms).find((p) => p.type === "timeZoneName").value;
    const m = /^GMT([+-])(\d\d):(\d\d)$/.exec(name);
    return m ? (m[1] === "-" ? -1 : 1) * (+m[2] * 60 + +m[3]) * 60000 : 0;
  };
  const before = offset(wall - DAY_MS);
  const after = offset(wall + DAY_MS);
  if (before !== after && offset(wall - before) !== before && offset(wall - after) === after) return new Date(wall - after);
  return new Date(wall - before);
}

export function parseCalendarTime(value) {
  value = asMap(value);
  const timezone = trimStr(value.timeZone);
  const date = trimStr(value.date);
  if (date) {
    const m = /^(\d{4})-(\d{2})-(\d{2})$/.exec(date);
    if (m) return { allDay: true, date: { year: +m[1], month: +m[2], day: +m[3] }, time: null, timezone: "" };
  }
  const dt = trimStr(value.dateTime);
  const offset = dt.match(/Z$|[+-]\d\d:\d\d$/i)?.[0];
  const wall = Date.parse(dt.slice(0, dt.length - (offset?.length || 0)) + "Z");
  const instant = offset ? new Date(dt) : null;
  if (!Number.isFinite(wall) || (instant && isNaN(instant.getTime()))) return null;
  if (timezone) {
    try {
      const time = instant || calendarInstant(wall, timezone);
      if (instant) new Intl.DateTimeFormat("en-US", { timeZone: timezone });
      return { allDay: false, time, timezone };
    } catch (err) {
      if (!(err instanceof RangeError)) throw err;
    }
  }
  // With no usable zone, keep the supplied clock and offset. UTC is only
  // a formatting coordinate for the wall fields, never an inferred zone.
  const label = offset ? "UTC" + (offset.toUpperCase() === "Z" ? "" : offset)
    : timezone ? "(unknown time zone: " + timezone + ")" : "(time zone not given)";
  return { allDay: false, time: instant, wall: new Date(wall), label, timezone: "UTC" };
}

const DAY_MS = 86400000;
function dateToUTC(d) { return Date.UTC(d.year, d.month - 1, d.day); }
export function addDays(d, n) {
  const shifted = new Date(dateToUTC(d) + n * DAY_MS);
  return { year: shifted.getUTCFullYear(), month: shifted.getUTCMonth() + 1, day: shifted.getUTCDate() };
}
export function sameDate(a, b) { return a.year === b.year && a.month === b.month && a.day === b.day; }

// Use UTC for bare calendar dates so the viewer's zone cannot shift the day.
export function formatFullDate(value, timeZone) {
  if (value instanceof Date) return value.toLocaleDateString("en-US", { timeZone, dateStyle: "full" });
  return new Date(dateToUTC(value)).toLocaleDateString("en-US", { timeZone: "UTC", dateStyle: "full" });
}

export function formatTimeOfDay(instant, timeZone) {
  return instant.toLocaleTimeString("en-US", { timeZone, timeStyle: "short" }).replace(/\s/, " ");
}

export function calendarTimeZoneLabel(instant, timeZone) {
  return new Intl.DateTimeFormat("en-US", { timeZone, timeZoneName: "short" })
    .formatToParts(instant).find((part) => part.type === "timeZoneName").value;
}

// Share the period and zone only when they match at both ends.
export function formatTimeRange(start, end, timeZone, label) {
  const clock = (at) => formatTimeOfDay(at, timeZone);
  const zone = (at) => label || calendarTimeZoneLabel(at, timeZone);
  let from = clock(start);
  const first = zone(start);
  if (!end) return from + " " + first;
  const to = clock(end), last = zone(end);
  if (first !== last) from += " " + first;
  else if (from.slice(-3) === to.slice(-3)) from = from.slice(0, -3);
  return from + " – " + to + " " + last;
}

// calendarWhen is the hero "when" block: {date, time} strings, or null.
export function calendarWhen(preview) {
  preview = asMap(preview);
  const start = parseCalendarTime(preview.start); const end = parseCalendarTime(preview.end);
  if (!start && !end) return null;
  if (start && start.allDay) {
    let time = "All day";
    if (end && end.allDay) {
      // Google's all-day end date is exclusive; show the inclusive range.
      const inclusive = addDays(end.date, -1);
      if (!sameDate(inclusive, start.date)) time = "All day · through " + formatFullDate(inclusive);
    }
    return { date: formatFullDate(start.date), time };
  }
  if (!start) return null;
  const date = formatFullDate(start.wall || start.time, start.timezone);
  const until = end && !end.allDay ? end : null;
  if (until) {
    const endDate = formatFullDate(until.wall || until.time, until.timezone);
    if (start.timezone !== until.timezone || start.label !== until.label || date !== endDate) {
      return { date, time: calendarClock(start) + " – " + (date === endDate ? "" : endDate + " ") + calendarClock(until) };
    }
  }
  return { date, time: calendarClock(start, until) };
}

function calendarClock(start, end) {
  const range = formatTimeRange(start.wall || start.time, end && (end.wall || end.time), start.timezone, start.label);
  return start.label || start.timezone === "UTC" ? range : range + " (" + start.timezone + ")";
}

export function formatCalendarPatchTime(value) {
  const parsed = parseCalendarTime(value);
  if (!parsed) return "";
  if (parsed.allDay) return formatFullDate(parsed.date) + " (all day)";
  return formatFullDate(parsed.wall || parsed.time, parsed.timezone) + " " + calendarClock(parsed);
}

// calendarPatchValue renders one patch field: {text} for a readable value,
// {json} when only the raw structure is honest.
export function calendarPatchValue(key, value) {
  if (typeof value === "string") return { text: value };
  if (Array.isArray(value)) {
    if (key === "recurrence") return { text: humanRecurrence(stringSliceForList(value)) };
    if (key === "attendees") return { text: mapSlice(value).map((m) => trimStr(m.email)).filter(Boolean).join(", ") };
  } else if (value && typeof value === "object" && (key === "start" || key === "end")) {
    const formatted = formatCalendarPatchTime(value);
    if (formatted) return { text: formatted };
  }
  return { json: prettyJSON(value) };
}

export function stringSliceForList(value) { return Array.isArray(value) ? normalizeStringSlice(value.map(str)) : []; }

export function humanRecurrence(rules) {
  return (rules || []).map((raw) => humanSingleRecurrence(raw) || raw).join("; ");
}

function formatUntil(until) {
  const m = /^(\d{4})(\d{2})(\d{2})(?:T\d{6}Z)?$/.exec(until);
  if (!m) return "";
  return new Date(Date.UTC(+m[1], +m[2] - 1, +m[3])).toLocaleDateString("en-US", { timeZone: "UTC", dateStyle: "long" });
}

export function humanSingleRecurrence(raw) {
  raw = str(raw);
  if (!raw.startsWith("RRULE:")) return "";
  const props = {};
  for (const segment of raw.slice(6).split(";")) {
    const eq = segment.indexOf("=");
    if (eq > 0) props[segment.slice(0, eq).toUpperCase()] = segment.slice(eq + 1);
  }
  const freq = str(props.FREQ).toUpperCase(); const interval = str(props.INTERVAL); const byDay = str(props.BYDAY);
  let base = "";
  switch (freq) {
    case "DAILY":
      base = "Daily";
      if (byDay === "MO,TU,WE,TH,FR") base = "Every weekday";
      else if (interval && interval !== "1") base = "Every " + interval + " days";
      break;
    case "WEEKLY":
      base = interval && interval !== "1" ? "Every " + interval + " weeks" : "Weekly";
      if (byDay && byDay !== "MO,TU,WE,TH,FR") base += " on " + humanByDay(byDay);
      break;
    case "MONTHLY":
      base = interval && interval !== "1" ? "Every " + interval + " months" : "Monthly";
      break;
    case "YEARLY":
      base = "Annually";
      break;
    default:
      return "";
  }
  const count = trimStr(props.COUNT); const until = trimStr(props.UNTIL);
  if (count) base += ", for " + count + " occurrences";
  else if (until) {
    const formatted = formatUntil(until);
    if (formatted) base += ", until " + formatted;
  }
  return base;
}

export function humanByDay(spec) {
  const names = { MO: "Monday", TU: "Tuesday", WE: "Wednesday", TH: "Thursday", FR: "Friday", SA: "Saturday", SU: "Sunday" };
  const out = str(spec).split(",").map((code) => names[code.trim().toUpperCase()]).filter(Boolean);
  if (out.length === 0) return spec;
  if (out.length === 1) return out[0];
  return out.slice(0, -1).join(", ") + " and " + out[out.length - 1];
}

export function calendarAttendees(value) {
  return mapSlice(value).map((item) => ({
    email: trimStr(item.email), displayName: trimStr(item.displayName), responseStatus: trimStr(item.responseStatus),
    organizer: item.organizer === true, optional: item.optional === true,
  })).filter((a) => a.email);
}

// autolinkSegments splits prose into text and URL segments so the DOM layer
// can build anchors without innerHTML. Trailing punctuation stays prose.
const URL_PATTERN = /https?:\/\/[^\s<>"']+/g;
export function autolinkSegments(text) {
  text = str(text);
  const out = []; let cursor = 0;
  for (const match of text.matchAll(URL_PATTERN)) {
    const start = match.index; const end = start + match[0].length;
    let trimmed = end;
    while (trimmed > start && ".,;:!?)\"'".includes(text[trimmed - 1])) trimmed -= 1;
    if (start > cursor) out.push({ text: text.slice(cursor, start) });
    out.push({ url: text.slice(start, trimmed) });
    if (trimmed < end) out.push({ text: text.slice(trimmed, end) });
    cursor = end;
  }
  if (cursor < text.length) out.push({ text: text.slice(cursor) });
  return out;
}

// --- apple notes -------------------------------------------------------------

export function appleNotesView(mutation) {
  const note = asMap(asMap(mutation.preview).note), stored = asMap(mutation.payload);
  // The preview's body is cut short; what is written is what is stored.
  const body = [str(stored.body), str(stored.append_body)].filter((text) => trimStr(text)).join("\n\n");
  return {
    heading: str(note.action) === "create" ? "Create Apple Note" : "Update Apple Note",
    name: str(note.name), folder: str(note.folder), noteId: str(note.note_id),
    changes: stringSlice(note.changes), body: body || str(note.body_preview),
  };
}

// --- apple contacts ------------------------------------------------------------

function contactEntries(value) {
  return mapSlice(value).map((e) => ({ label: trimStr(e.label), value: trimStr(e.value) })).filter((e) => e.value);
}

// One view per proposal: the proposed fields, what is destructive, and the current
// state of every card it names (hydrated on read; `missing` when the warehouse no
// longer holds the card). A merge lists the kept card first.
export function appleContactsView(mutation) {
  const preview = asMap(asMap(mutation.preview).contact);
  const contact = asMap(preview.contact);
  const action = str(preview.action) || "update";
  const heading = action === "create" ? "Create Apple Contact" : action === "merge" ? "Merge Apple Contacts" : "Update Apple Contact";
  const scalars = [];
  for (const key of ["given_name", "family_name", "middle_name", "nickname", "organization", "job_title", "department"]) {
    if (trimStr(contact[key])) scalars.push([key.replace("_", " "), trimStr(contact[key])]);
  }
  const remove = asMap(preview.remove);
  // merge_check is the merge rule applied when the request was read: what each
  // card to delete shares with the kept card, what it spells differently (kept
  // in the note), and why the merge will stop, if it will.
  const check = asMap(preview.merge_check);
  const checked = new Map(mapSlice(check.cards).map((entry) => [trimStr(entry.card_id), entry]));
  const cards = mapSlice(preview.cards).map((card) => {
    const rule = asMap(checked.get(trimStr(card.card_id)));
    return {
      cardId: trimStr(card.card_id), missing: card.missing === true,
      displayName: trimStr(card.display_name), organization: trimStr(card.organization), jobTitle: trimStr(card.job_title),
      emails: contactEntries(card.emails), phones: contactEntries(card.phones), urls: contactEntries(card.urls), note: str(card.note),
      addresses: stringSlice(card.addresses), birthday: trimStr(card.birthday), hasPhoto: card.has_photo === true,
      kept: action === "merge" && trimStr(card.card_id) === trimStr(preview.keep_card_id),
      shared: [...stringSlice(rule.shared_emails).map((v) => "email " + v), ...stringSlice(rule.shared_phones).map((v) => "phone " + v)],
      conflicts: mapSlice(rule.conflicts).map((c) => trimStr(c.label) + " " + trimStr(c.other) + " (the kept card has " + trimStr(c.kept) + ")"),
    };
  });
  const mergeProblems = action === "merge" ? stringSlice(check.problems) : [];
  const changes = stringSlice(preview.changes);
  return {
    heading, action, name: str(preview.name), cardId: trimStr(preview.card_id), keepCardId: trimStr(preview.keep_card_id),
    mergeCardIds: stringSlice(preview.merge_card_ids), scalars, note: str(contact.note), appendNote: str(contact.append_note),
    emails: contactEntries(contact.emails), phones: contactEntries(contact.phones), urls: contactEntries(contact.urls),
    remove: { emails: stringSlice(remove.emails), phones: stringSlice(remove.phones), urls: stringSlice(remove.urls) },
    changes, destructive: changes.some((c) => c.includes("removed") || c.includes("replaced") || c.includes("deleted")),
    cards, mergeProblems,
  };
}

// --- slack -------------------------------------------------------------------

export function slackMarkReadView(mutation) {
  const payload = asMap(mutation.payload);
  const preview = asMap(asMap(mutation.preview).slack_read);
  const conversationType = trimStr(preview.conversation_type);
  let conversationLabel = trimStr(preview.conversation_name) || trimStr(preview.conversation_id) || trimStr(payload.conversation_id);
  if ((conversationType === "public_channel" || conversationType === "private_channel") && conversationLabel && !conversationLabel.startsWith("#")) {
    conversationLabel = "#" + conversationLabel;
  }
  const messages = mapSlice(preview.messages).map((message) => {
    const position = trimStr(message.position) || (message.is_target === true ? "target" : "before");
    return {
      messageTs: trimStr(message.message_ts),
      sentAt: trimStr(message.sent_at),
      userId: trimStr(message.user_id),
      actorName: trimStr(message.actor_name) || "Unknown",
      text: str(message.text),
      isTarget: message.is_target === true,
      isFromMe: message.is_from_me === true,
      position,
      isAfterBoundary: position === "after",
      avatarUrl: trimStr(message.avatar_url),
      open: deepLink(message.open),
    };
  });
  const targetMessage = messages.find((message) => message.isTarget || message.position === "target") || null;
  if (conversationType === "im" && /^U[A-Z0-9]+$/i.test(conversationLabel) && targetMessage && !targetMessage.isFromMe && targetMessage.actorName !== "Unknown") {
    conversationLabel = targetMessage.actorName;
  } else if (conversationType === "mpim" && conversationLabel.startsWith("mpdm-")) {
    const selfNames = new Set(messages.filter((message) => message.isFromMe).flatMap((message) => {
      const name = compactWhitespace(message.actorName).toLowerCase();
      return name ? [name, name.replaceAll(" ", "."), name.replaceAll(" ", "")] : [];
    }));
    const participants = conversationLabel.slice(5).replace(/-\d+$/, "").split("--")
      .filter((name) => name && !selfNames.has(name.toLowerCase()))
      .map((name) => name.replaceAll(".", " "));
    if (participants.length) conversationLabel = participants.join(", ");
  }
  const contextKind = trimStr(preview.context_kind) || "conversation";
  return {
    heading: "Mark Slack conversation read",
    conversationId: trimStr(preview.conversation_id) || trimStr(payload.conversation_id),
    messageTs: trimStr(preview.message_ts) || trimStr(payload.message_ts),
    effect: trimStr(preview.effect) || "Moves the entire conversation read cursor through this message.",
    conversationType,
    conversationLabel,
    currentUnreadCount: intFromAny(preview.current_unread_count),
    currentLastRead: trimStr(preview.current_last_read),
    contextKind,
    contextLabel: contextKind === "thread" ? "Thread context" : "Conversation context",
    threadTs: trimStr(preview.thread_ts),
    avatarUrl: trimStr(preview.avatar_url) || (targetMessage ? targetMessage.avatarUrl : ""),
    open: deepLink(preview.open) || (targetMessage ? targetMessage.open : null),
    messages,
    targetMessage,
  };
}

// A Slack send, as the reviewer reads it: who it goes to, where it lands, the
// words (the payload is authoritative -- an edit rewrites both, but an old
// preview could lag), the context it replies into, and every warning the
// proposer found. `resolved` is false when the recipient was never checked
// against the warehouse at all, which is its own warning.
export function slackSendMessageView(mutation) {
  const payload = asMap(mutation.payload);
  const preview = asMap(asMap(mutation.preview).slack_message);
  const result = asMap(mutation.result);
  const proposedConversationId = trimStr(preview.conversation_id) || trimStr(payload.conversation_id);
  const conversationId = trimStr(preview.resolved_conversation_id) || proposedConversationId;
  const userId = trimStr(preview.user_id) || trimStr(payload.user_id);
  const threadTs = trimStr(preview.thread_ts) || trimStr(payload.thread_ts);
  const delivery = trimStr(preview.delivery) || (threadTs ? "thread_reply" : (userId && !proposedConversationId) ? "dm" : "conversation");
  const conversationType = trimStr(preview.conversation_type) || (delivery === "dm" ? "im" : "");
  const text = str(payload.text) || str(preview.text);
  const resolved = "team_id" in preview;
  let recipientLabel = trimStr(preview.recipient_label) || trimStr(preview.recipient_name) || trimStr(preview.conversation_name) || (delivery === "dm" ? userId : conversationId);
  if ((conversationType === "public_channel" || conversationType === "private_channel") && recipientLabel && !recipientLabel.startsWith("#")) {
    recipientLabel = "#" + recipientLabel;
  }
  const messages = mapSlice(preview.messages).map((message) => ({
    messageTs: trimStr(message.message_ts),
    sentAt: trimStr(message.sent_at),
    userId: trimStr(message.user_id),
    actorName: message.is_from_me === true ? "You" : (trimStr(message.actor_name) || "Unknown"),
    text: str(message.text),
    isFromMe: message.is_from_me === true,
    isThreadParent: message.is_thread_parent === true,
    avatarUrl: trimStr(message.avatar_url),
    open: deepLink(message.open),
  }));
  const warnings = stringSlice(preview.warnings);
  if (!resolved) warnings.push("The recipient was not checked against the warehouse when this was proposed. Verify the exact ids below before approving.");
  const verified = resolved && (delivery === "dm" ? preview.recipient_found === true : preview.conversation_found === true);
  const deliveryLabel = delivery === "dm" ? "Direct message" : delivery === "thread_reply" ? "Thread reply" : "Message";
  const heading = delivery === "dm" ? "Send Slack DM" : delivery === "thread_reply" ? "Reply in Slack thread" : "Send Slack message";
  const sentMessageTs = trimStr(result.message_ts);
  const sentOpen = sentMessageTs
    ? slackPermalink(trimStr(result.team_id) || trimStr(preview.team_id), trimStr(result.conversation_id) || conversationId, sentMessageTs, trimStr(result.thread_ts), trimStr(preview.team_domain))
    : null;
  return {
    heading,
    delivery,
    deliveryLabel,
    recipientLabel,
    conversationId,
    userId,
    threadTs,
    replyBroadcast: preview.reply_broadcast === true || payload.reply_broadcast === true,
    conversationType,
    text,
    effect: trimStr(preview.effect) || "Posts this message as you. Once approved it is posted and cannot be unsent by the warehouse.",
    resolved,
    verified,
    warnings,
    edited: preview.edited === true,
    contextLabel: delivery === "thread_reply" ? "The thread" : "Recent messages",
    messages,
    avatarUrl: trimStr(preview.avatar_url),
    open: deepLink(preview.open),
    sent: sentMessageTs ? { messageTs: sentMessageTs, alreadySent: result.already_sent === true, open: sentOpen } : null,
  };
}

// The permalink shape the server builds (app/internal/deeplink), repeated here
// for the one link the server cannot precompute: the message a send created.
export function slackPermalink(teamId, conversationId, messageTs, threadTs, domain) {
  if (!teamId || !conversationId || !messageTs) return null;
  const p = "p" + messageTs.replaceAll(".", "");
  if (!domain) return { url: "https://app.slack.com/client/" + encodeURIComponent(teamId) + "/" + encodeURIComponent(conversationId) + "/" + p, label: "Slack" };
  let url = "https://" + domain + ".slack.com/archives/" + encodeURIComponent(conversationId) + "/" + p;
  if (threadTs && threadTs !== messageTs) url += "?thread_ts=" + encodeURIComponent(threadTs) + "&cid=" + encodeURIComponent(conversationId);
  return { url, label: "Slack" };
}

// The link that opens a record in the app it came from, as both surfaces
// receive it. Only an https url is usable in a browser; app_url is the phone's
// native scheme and is ignored here.
export function deepLink(value) {
  const link = asMap(value);
  const url = trimStr(link.url);
  return url ? { url, label: trimStr(link.label) || "Slack" } : null;
}

const SLACK_REVIEW_GROUPS = [
  { key: "direct", label: "Direct messages", description: "One-to-one conversations", icon: "@", types: ["im"] },
  { key: "group", label: "Group DMs", description: "Small-group conversations", icon: "◎", types: ["mpim"] },
  { key: "private", label: "Private channels", description: "Private workspace channels", icon: "◈", types: ["private_channel"] },
  { key: "public", label: "Public channels", description: "Public workspace channels", icon: "#", types: ["public_channel"] },
  { key: "other", label: "Other conversations", description: "Slack conversations", icon: "•", types: [] },
];

// Large mark-read proposals are only reviewable when the 100+ nearly-identical
// actions scan as compact conversation groups. Keep the presentation grouping
// here so the web and mobile renderers can remain mechanical.
export function slackMarkReadGroups(mutations) {
  const groups = SLACK_REVIEW_GROUPS.map((definition) => ({ ...definition, items: [] }));
  for (const mutation of mutations || []) {
    if (!isSlackMarkReadMutation(mutation)) continue;
    const view = slackMarkReadView(mutation);
    const group = groups.find((candidate) => candidate.types.includes(view.conversationType)) || groups[groups.length - 1];
    group.items.push({ mutation, view });
  }
  return groups.filter((group) => group.items.length > 0);
}

const REVIEW_COUNT_DEFINITIONS = [
  ["generic_channel", "Generic channels", "#"],
  ["automated_dm", "Automated DMs", "⚙"],
  ["terminal_direct", "Direct acknowledgements", "@"],
  ["terminal_group", "Group acknowledgements", "◎"],
];

function humanContextCountLabel(key) {
  return compactWhitespace(key.replaceAll("_", " ")).replace(/^./, (c) => c.toUpperCase());
}

export function mutationReviewContext(value) {
  const context = asMap(value);
  const rawCounts = asMap(context.candidate_counts);
  const claimed = new Set();
  const counts = [];
  for (const [key, label, icon] of REVIEW_COUNT_DEFINITIONS) {
    if (!(key in rawCounts)) continue;
    claimed.add(key);
    counts.push({ key, label, icon, count: intFromAny(rawCounts[key]) });
  }
  for (const key of Object.keys(rawCounts).sort()) {
    if (claimed.has(key)) continue;
    counts.push({ key, label: humanContextCountLabel(key), icon: "•", count: intFromAny(rawCounts[key]) });
  }
  const leftover = { ...context };
  for (const key of ["source", "snapshot_utc", "total_conversations", "candidate_counts", "selection", "preserved", "policy"]) delete leftover[key];
  return {
    source: trimStr(context.source),
    snapshotAt: trimStr(context.snapshot_utc),
    counts,
    total: counts.reduce((sum, item) => sum + item.count, 0),
    selection: stringSlice(context.selection).map(compactWhitespace),
    preserved: stringSlice(context.preserved).map(compactWhitespace),
    leftover,
  };
}

// Attachment data stays with the reviewed message, never a mutable URL. A
// review read gives a file's size_bytes in place of its data (review_omit.go).
export function emailAttachments(message) {
  return Array.isArray(message?.attachments) ? message.attachments : [];
}

export function attachmentSize(attachment) {
  if (Number.isFinite(attachment.size_bytes)) return attachment.size_bytes;
  const data = str(attachment.data_base64);
  return Math.max(0, data.length / 4 * 3 - (data.endsWith("==") ? 2 : data.endsWith("=") ? 1 : 0));
}

export function checkAttachmentLimits(attachments) {
  if (attachments.length > 100 || attachments.reduce((sum, a) => sum + attachmentSize(a), 0) > 20 * 1024 * 1024) {
    throw new Error("Attachments may contain at most 100 files and total at most 20 MiB.");
  }
}

// textMessageView is a text message as a reviewer must read it: the exact
// number it goes to (or, for a group text, every member's number and card),
// who the contact book says that is, the words (from the payload, which is
// what runs), the latest messages with that number (or in that group), and the
// warnings for a stranger or a first text. `resolved` is false when the read
// path could not consult the warehouse, which is its own warning. Only a
// Pixel send (android_messages) is editable; Mac sends are history.
export function textMessageView(mutation) {
  const payload = asMap(mutation.payload);
  const preview = asMap(asMap(mutation.preview).text_message);
  const result = asMap(mutation.result);
  const android = mutation.provider === "android_messages" || mutation.operation === ANDROID_MESSAGES_SEND;
  // A group text (payload.recipients) goes to one conversation with every
  // member; each member is shown as its number and the card it is on.
  const groupNumbers = stringSlice(payload.recipients).length ? stringSlice(payload.recipients) : stringSlice(preview.recipients);
  const group = groupNumbers.length > 0;
  const memberInfo = new Map(mapSlice(preview.members).map((member) => [trimStr(member.recipient), member]));
  const members = groupNumbers.map((number) => {
    const info = asMap(memberInfo.get(number));
    return { recipient: number, name: trimStr(info.recipient_name) || stringSlice(info.recipient_names).join(" / "), hasHistory: info.has_history === true };
  });
  const recipient = group ? groupNumbers.join(", ") : (trimStr(payload.recipient) || trimStr(preview.recipient));
  const names = group ? members.map((member) => member.name).filter(Boolean) : stringSlice(preview.recipient_names);
  const resolved = "warnings" in preview;
  const warnings = stringSlice(preview.warnings);
  if (!resolved) warnings.push(group
    ? "The members were not checked against the warehouse. Verify every number below before approving."
    : "The recipient was not checked against the warehouse. Verify the number or address below before approving.");
  const service = trimStr(payload.service) || trimStr(preview.service) || "auto";
  const senderName = (address) => {
    const member = members.find((m) => m.recipient === address);
    return (member && member.name) || address;
  };
  const recent = mapSlice(preview.recent_messages).map((message) => ({
    at: trimStr(message.message_at),
    isFromMe: message.is_from_me === true,
    actor: message.is_from_me === true ? "You" : (group ? senderName(trimStr(message.sender)) || "A member" : (names[0] || recipient)),
    service: trimStr(message.service),
    text: str(message.text),
  })).reverse();
  const rawAttachments = mapSlice(preview.attachments).length ? mapSlice(preview.attachments) : mapSlice(payload.attachments);
  const attachments = rawAttachments.map((att) => ({
    filename: trimStr(att.filename),
    contentType: trimStr(att.content_type),
    sizeBytes: Number(att.size_bytes) || 0,
    sha256: trimStr(att.sha256),
    url: safeReviewMediaURL(att.url),
  })).filter((att) => att.filename || att.contentType);
  const heading = group
    ? "Group text " + members.map((member) => member.name || member.recipient).join(", ")
    : (names.length ? "Text " + names.join(" / ") : "Text " + recipient);
  return {
    heading,
    group,
    members,
    android,
    editable: android,
    recipient,
    recipientName: names.join(" / "),
    service,
    serviceLabel: android ? "RCS, or SMS/MMS when they have no RCS (Google Messages decides)" : (service === "auto" ? "existing conversation (iMessage if none)" : service),
    from: android ? "Google Messages on the Pixel" : "Messages on the Mac",
    text: str(payload.text) || str(preview.text),
    attachments,
    edited: preview.edited === true,
    recent,
    warnings,
    effect: trimStr(preview.effect) || (group
      ? "Sends this text as Zach from Google Messages on his Pixel to one group conversation with " + recipient + ", starting the group if it does not exist yet. Everyone in it sees every member's number and every reply. It cannot be unsent once delivered."
      : android
      ? "Sends this text as Zach from Google Messages on his Pixel to " + recipient + ". It cannot be unsent once delivered."
      : "Sends this text as Zach from Messages on his Mac to " + recipient + ". It cannot be unsent once delivered."),
    sent: trimStr(result.message_guid) !== "" || Number(result.bugle_id) > 0,
    sentService: (trimStr(result.protocol) || trimStr(result.service)).toUpperCase(),
    alreadySent: result.already_sent === true,
  };
}

// appleMessagesMarkReadView is a conversation to mark read as a reviewer must
// see it: whose conversation it is, what is unread in it now (hydrated on the
// read path), and what approving does. `resolved` is false when the read path
// could not consult the warehouse.
export function appleMessagesMarkReadView(mutation) {
  const payload = asMap(mutation.payload);
  const preview = asMap(asMap(mutation.preview).mark_read);
  const result = asMap(mutation.result);
  const chat = trimStr(payload.chat) || trimStr(preview.chat);
  const names = stringSlice(preview.chat_names);
  const resolved = "warnings" in preview;
  const warnings = stringSlice(preview.warnings);
  if (!resolved) warnings.push("What is unread in this conversation could not be checked against the warehouse.");
  const unread = mapSlice(preview.unread_messages).map((message) => ({
    at: trimStr(message.message_at),
    service: trimStr(message.service),
    text: str(message.text),
  })).reverse();
  const unreadCount = Number(preview.unread_count) || unread.length;
  const who = names.length ? names.join(" / ") : chat;
  return {
    heading: "Mark texts from " + who + " read",
    chat,
    chatName: names.join(" / "),
    unread,
    unreadCount,
    warnings,
    effect: str(preview.effect) || "Opens this conversation in Messages on Zach's Mac so it is marked read, then closes the window.",
    done: mutation.status === "succeeded",
    markedRead: Number(result.marked_read) || 0,
    alreadyRead: result.already_read === true,
  };
}

// --- Gmail filters and labels -------------------------------------------------
//
// The server renders each rule as words (preview.gmail_filter.rule.text, the
// previous rule on a replace or delete) so the web and the phone show the same
// sentence; these views only arrange it. A match preview is approximate by
// construction and is never shown as a count when the server could not make
// one: "unknown" and "unavailable" are words, not zeros.

export const GMAIL_SETTINGS_OPS = [
  "gmail.create_filter", "gmail.replace_filter", "gmail.delete_filter",
  "gmail.create_label", "gmail.update_label", "gmail.delete_label",
];

export function isGmailSettingsMutation(m) {
  return m.provider === "gmail" && GMAIL_SETTINGS_OPS.includes(m.operation);
}

function gmailMatchText(match) {
  const status = trimStr(match.status);
  if (!status) return "";
  if (status === "unknown") return "Match preview unknown";
  if (status === "unavailable") return "No match preview";
  const threads = Number(match.thread_count) || 0;
  const messages = Number(match.message_count) || 0;
  const days = Number(match.window_days) || 90;
  const bound = status === "upper_bound" ? "at most " : "";
  return `Matched ${bound}~${threads} thread${threads === 1 ? "" : "s"} (${messages} message${messages === 1 ? "" : "s"}) in the last ${days} days`;
}

export function gmailSettingsView(mutation) {
  const payload = asMap(mutation.payload);
  const preview = asMap(mutation.preview);
  const result = asMap(mutation.result);
  const operation = trimStr(mutation.operation);
  const isFilter = operation.endsWith("_filter");
  const view = asMap(isFilter ? preview.gmail_filter : preview.gmail_label);
  const resolved = "warnings" in view;
  const warnings = stringSlice(view.warnings);
  if (!resolved) warnings.push("The current Gmail labels and filters could not be checked against the warehouse.");
  if (isFilter) {
    const rule = trimStr(asMap(view.rule).text);
    const previous = trimStr(asMap(view.previous_rule).text);
    const match = asMap(view.match);
    const heading = operation === "gmail.create_filter" ? "New Gmail filter"
      : operation === "gmail.replace_filter" ? "Change Gmail filter" : "Delete Gmail filter";
    return {
      kind: "filter",
      heading,
      before: operation === "gmail.delete_filter" ? rule : previous,
      after: operation === "gmail.delete_filter" ? "" : rule,
      filterId: trimStr(payload.filter_id),
      matchText: gmailMatchText(match),
      matchNote: str(match.note),
      examples: mapSlice(match.examples).map((example) => ({
        threadId: trimStr(example.thread_id),
        sender: trimStr(example.from_name) || trimStr(example.from_address),
        address: trimStr(example.from_address),
        subject: str(example.subject),
        date: trimStr(example.date),
      })),
      existingMailNote: operation === "gmail.delete_filter" ? ""
        : "Applies to new mail only; mail already in the mailbox is not moved unless this request also moves it.",
      effect: str(view.effect),
      warnings,
      done: mutation.status === "succeeded" || mutation.status === "observed",
      resultNote: result.already_existed ? "An identical filter already existed" : result.already_deleted ? "Already deleted"
        : result.already_replaced ? "Already replaced" : "",
    };
  }
  const current = asMap(view.current);
  const name = trimStr(current.name) || trimStr(payload.label) || trimStr(payload.name);
  const heading = operation === "gmail.create_label" ? `New Gmail label "${trimStr(payload.name)}"`
    : operation === "gmail.update_label" ? `Change Gmail label "${name}"` : `Delete Gmail label "${name}"`;
  const color = asMap(payload.color);
  let labelFacts = "";
  if ("message_count" in view) {
    const messages = Number(view.message_count) || 0;
    const threads = Number(view.thread_count) || 0;
    labelFacts = `On ${messages} message${messages === 1 ? "" : "s"} in ${threads} thread${threads === 1 ? "" : "s"}`;
  }
  return {
    kind: "label",
    heading,
    name,
    newName: trimStr(payload.new_name),
    changes: stringSlice(view.changes),
    // An update says these among its changes.
    visibility: operation === "gmail.create_label" ? [
      ["In label list", { labelShow: "Show", labelShowIfUnread: "Show if unread", labelHide: "Hide" }[payload.label_list_visibility]],
      ["In message list", { show: "Show", hide: "Hide" }[payload.message_list_visibility]],
    ].filter((pair) => pair[1]) : [],
    color: trimStr(color.background_color) ? { background: trimStr(color.background_color), text: trimStr(color.text_color) } : null,
    labelFacts,
    warnings,
    done: mutation.status === "succeeded" || mutation.status === "observed",
    resultNote: result.already_existed ? "That label already existed" : result.already_deleted ? "Already deleted"
      : result.already_applied ? "Already looked like that" : "",
  };
}

export function safeReviewMediaURL(value) {
  const raw = trimStr(value);
  if (!raw) return "";
  if (raw.startsWith("/") && !raw.startsWith("//")) return raw;
  try {
    const parsed = new URL(raw);
    return parsed.protocol === "https:" || parsed.protocol === "http:" ? parsed.href : "";
  } catch {
    return "";
  }
}

export function printDocumentPDFLink(mutation) {
  if (!mutation || mutation.operation !== "printer.print_document") return "";
  const preview = asMap(mutation.preview);
  const doc = asMap(preview.print_document);
  return safeReviewMediaURL(doc.pdf_url);
}

export function screenPurgeDetails(payload, preview) {
  const count = preview.screenshots?.length;
  const copies = preview.same_content_frames;
  return [
    ["Permanently delete", count == null ? "Screenshot count unknown" : count + " screenshot" + plural(count)],
    ["Device", payload.device], ["Captured", payload.captured_at],
    ["Scope", payload.display_index ? "Display " + payload.display_index : "All displays"],
    ["Reason", payload.reason],
    ["Also delete", preview.accessibility_tree ? "Accessibility tree" : ""],
    ["Descriptions", str(preview.descriptions)], ["Agent runs cleared", str(preview.agent_runs)],
    ["Claims deleted", str(preview.agent_claims)],
    ["Timeline event", preview.removes_timeline == null ? "" : preview.removes_timeline ? "Deleted" : "Recomputed"],
    ["Kept", copies == null ? "" : copies + " other identical screenshot" + plural(copies)],
  ];
}
