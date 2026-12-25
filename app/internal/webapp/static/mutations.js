// The mutation-review view: the request list at /mutation-review and one
// request's detail at /mutation-review/requests/<id>. It is the SPA twin of
// the old server-rendered review UI (app/internal/mutations/ui.go), over the
// same JSON API the iOS app uses. Every pure decision lives in
// mutation_view.js; this file only builds DOM and talks to the API.
import { mutations } from "./api.js";
import { h, clear, frag, button, link, confirmDialog, formatWhen, fmtFull } from "./ui.js";
import * as V from "./mutation_view.js";
import {
  details,
  dl,
  errorText,
  mutationHead,
  pill,
  pre,
  renderGmailThread,
  renderGmailEmail,
  renderSlackSendMessage,
  renderTextMessage,
  slackAvatar,
  slackOpenLink,
} from "./mutation_messages.js";
import { RequestCache } from "./request_cache.js";
import { approvalTokenBadge } from "./approval_token_link.js";
import { renderReviewSubnav } from "./review_subnav.js";

const LIST_PATH = "/mutation-review";
function requestPath(id) { return LIST_PATH + "/requests/" + encodeURIComponent(id); }

// What the API last said, so a page paints before it fetches; a decision
// invalidates it because the next read must show the request's new status.
const cache = new RequestCache();
function mutationsChanged() { cache.invalidate(); document.dispatchEvent(new CustomEvent("pdw:mutations-changed")); }

// --- shared bits ---------------------------------------------------------------

// A request a temporary approval token approved says so, with a link to the
// token, so a delegated approval never reads like Zach's own or a policy's.
function approvalTokenBadgeNode(request) {
  const badge = approvalTokenBadge(request);
  if (!badge) return null;
  const node = link(badge.href, badge.label, "policy-badge policy-warn approval-token-badge");
  node.title = "approved_by approval-token:" + badge.id;
  return node;
}

function policyBadgeNode(request) {
  const badge = V.policyBadge(request);
  if (!badge) return null;
  const node = h("span", "policy-badge policy-" + badge.tone, badge.label);
  if (badge.reasons.length) node.title = badge.reasons.join("\n");
  return node;
}

function codeList(container, fields) {
  fields.forEach((field, index) => {
    if (index > 0) container.appendChild(document.createTextNode(", "));
    container.appendChild(h("code", "", field));
  });
}

// --- gmail threads --------------------------------------------------------------

function renderGmailLabelChanges(payload, threadCount) {
  const section = h("section", "glabel-delta");
  section.setAttribute("aria-label", "Gmail label changes");
  section.appendChild(h("div", "glabel-delta-heading", "Label changes after approval"));
  const grid = h("div", "glabel-change-grid");
  for (const change of V.gmailMutationLabelChanges(payload)) {
    if (change.kind === "created" && change.labels.length === 0) continue;
    const card = h("div", "glabel-change " + change.kind);
    const heading = h("div", "glabel-change-heading");
    heading.appendChild(h("span", "glabel-change-symbol", change.symbol));
    heading.appendChild(h("strong", "", change.heading));
    card.appendChild(heading);
    const values = h("div", "glabel-change-values");
    if (change.labels.length === 0) {
      values.appendChild(h("span", "glabel-change-none", "None"));
    } else {
      change.labels.forEach((label) => values.appendChild(h("span", "glabel-change-chip", change.symbol + " " + label)));
    }
    card.appendChild(values);
    if (change.kind === "created") {
      card.appendChild(h("p", "glabel-create-note", "Existing same-name labels will be reused."));
    }
    grid.appendChild(card);
  }
  section.appendChild(grid);
  section.appendChild(h("p", "glabel-delta-scope", "Applies to " + threadCount + " Gmail thread" + V.plural(threadCount) + "."));
  return section;
}

function renderGmailGroup(group) {
  const verb = V.gmailMutationGroupVerb(group.operation);
  const threads = V.gmailMutationGroupThreads(group.mutations);
  const payload = group.mutations.length > 0 ? group.mutations[0].payload : {};
  const article = h("article", "mut gmail");
  article.appendChild(mutationHead(verb, V.gmailMutationGroupTitle(verb, threads.length), V.gmailMutationGroupStatus(group.status, group.mutations.length)));
  article.appendChild(h("p", "mmeta m", group.operation + " for " + group.account));
  if (group.operation === V.GMAIL_MODIFY_THREAD_LABELS) {
    article.appendChild(renderGmailLabelChanges(payload, threads.length));
  } else {
    article.appendChild(h("p", "mreason", V.gmailMutationGroupActionText(group.operation, threads.length, payload)));
  }
  const list = h("div", "gthreads");
  threads.forEach((thread) => list.appendChild(renderGmailThread(thread)));
  article.appendChild(list);
  return article;
}

// --- contacts -------------------------------------------------------------------

function renderContactPersonBlock(title, person) {
  if (!person || Object.keys(person).length === 0) return null;
  const s = V.contactSummaryFromPerson(person);
  const block = h("div", "person-block");
  block.appendChild(h("div", "eyebrow", title));
  block.appendChild(dl([["Name", s.displayName], ["Email", s.primaryEmail], ["Phone", s.primaryPhone], ["Organization", s.organization]]));
  return block;
}

function renderContactOperation({ operation, mutation }) {
  const op = V.canonicalContactOp(V.trimStr(operation.op));
  const summary = V.contactOperationSummary(operation);
  const node = h("div", "contact-op " + V.contactOperationClass(op));
  const main = h("div", "contact-main");
  main.appendChild(h("span", "avatar", V.senderInitial(summary.displayName)));
  const copy = h("div", "contact-copy");
  copy.appendChild(h("div", "eyebrow", V.contactOperationTitle(op)));
  copy.appendChild(h("h4", "", V.contactSummaryTitle(summary, operation)));
  const meta = h("div", "contact-meta m");
  [summary.primaryEmail, summary.primaryPhone, summary.organization].filter(Boolean).forEach((v) => meta.appendChild(h("span", "", v)));
  copy.appendChild(meta);

  const effect = V.contactEffect(operation, op);
  if (op === "update_contact") {
    const p = h("p", "effect", "Replaces ");
    if (effect.replaced.length === 0) p.appendChild(document.createTextNode("selected fields"));
    else codeList(p, effect.replaced);
    copy.appendChild(p);
    if (effect.cleared.length) {
      const clears = h("p", "effect clears", "Clears ");
      codeList(clears, effect.cleared);
      clears.appendChild(document.createTextNode(" — the current value is deleted."));
      copy.appendChild(clears);
    }
  } else if (effect.sentence) {
    copy.appendChild(h("p", "effect", effect.sentence));
  }
  const resource = V.trimStr(operation.resource_name);
  if (resource) { const p = h("p", "m"); p.appendChild(h("code", "", resource)); copy.appendChild(p); }
  const warning = V.contactEtagWarning(operation, op);
  if (warning) copy.appendChild(h("p", "effect clears", warning));
  main.appendChild(copy);
  main.appendChild(pill(mutation.status));
  node.appendChild(main);

  if (op === "update_contact") {
    const fields = V.contactUpdateFields(operation);
    const before = V.asMap(operation.before); const after = V.asMap(operation.after);
    node.appendChild(h("p", "m", "Fields not listed here are not part of this update."));
    const diff = h("div", "cdiff");
    for (const field of fields) {
      const row = h("div", "crow");
      row.appendChild(h("code", "", field));
      const b = V.contactFieldDisplayValue(before[field]); const a = V.contactFieldDisplayValue(after[field]);
      if (a === b) row.appendChild(h("span", "unchanged", a));
      else {
        const change = h("span", "change");
        change.appendChild(h("del", "old", b));
        change.appendChild(h("span", "arrow", "→"));
        change.appendChild(h("ins", "new", a));
        row.appendChild(change);
      }
      diff.appendChild(row);
    }
    if (fields.length === 0) diff.appendChild(h("p", "m", "No explicit update fields were provided."));
    node.appendChild(diff);
  } else if (op === "create_contact") {
    let person = V.asMap(operation.person);
    if (Object.keys(person).length === 0) person = V.personFromFlatOperation(operation);
    const block = renderContactPersonBlock("Contact to create", person);
    if (block) node.appendChild(block);
  } else if (op === "delete_contact") {
    let person = V.asMap(operation.before);
    if (Object.keys(person).length === 0) person = V.personFromFlatOperation(operation);
    const block = renderContactPersonBlock("Contact to delete", person);
    if (block) node.appendChild(block);
  }
  const raw = details("Raw contact operation", "raw");
  raw.appendChild(pre(operation));
  node.appendChild(raw);
  return node;
}

function renderContactGroup(group) {
  const operations = V.contactMutationGroupOperations(group.mutations);
  const article = h("article", "mut contacts");
  article.appendChild(mutationHead("Contacts", V.contactMutationGroupTitle(operations.length), V.gmailMutationGroupStatus(group.status, group.mutations.length)));
  article.appendChild(h("p", "mmeta m", "contacts.batch_mutation for " + group.account));
  const list = h("div", "contact-ops");
  operations.forEach((view) => list.appendChild(renderContactOperation(view)));
  article.appendChild(list);
  return article;
}

// --- calendar -------------------------------------------------------------------

function autolinked(text) {
  const out = document.createDocumentFragment();
  for (const seg of V.autolinkSegments(text)) {
    if (seg.url) {
      const a = h("a", "", seg.url); a.href = seg.url; a.target = "_blank"; a.rel = "nofollow noopener";
      out.appendChild(a);
    } else out.appendChild(document.createTextNode(seg.text));
  }
  return out;
}

function renderCalendar(mutation) {
  const preview = V.asMap(V.asMap(mutation.preview).event);
  const operation = V.calendarOperation(mutation);
  const verb = V.calendarVerbForOperation(operation);
  const calendarID = V.str(preview.calendar_id) || "primary";
  const sendUpdates = V.str(preview.send_updates) || "all";
  const eventID = V.str(preview.event_id); const etag = V.str(preview.expected_etag);
  const article = h("article", "mut calendar " + operation);

  const banner = h("div", "cal-banner");
  const left = h("div", "cal-banner-left");
  left.appendChild(h("span", "cal-op", verb));
  left.appendChild(h("span", "m", mutation.account));
  banner.appendChild(left);
  banner.appendChild(h("span", "mpill cal-" + V.calendarStatusClass(mutation.status), V.humanStatus(mutation.status)));
  article.appendChild(banner);

  const body = h("div", "cal-body");
  body.appendChild(h("h3", "cal-title", V.calendarTitle(mutation, preview, operation, verb)));
  if (V.trimStr(mutation.reason)) body.appendChild(h("p", "mreason", mutation.reason.trim()));

  const when = V.calendarWhen(preview);
  if (when) {
    const block = h("div", "cal-when");
    block.appendChild(h("span", "cal-icon", "🗓"));
    const inner = h("div");
    inner.appendChild(h("div", "cal-when-date", when.date));
    inner.appendChild(h("div", "cal-when-time", when.time));
    block.appendChild(inner);
    body.appendChild(block);
  }

  const meta = h("ul", "cal-meta");
  const calItem = h("li"); calItem.appendChild(h("span", "lab", "Calendar ")); calItem.appendChild(h("code", "", calendarID)); meta.appendChild(calItem);
  const notify = h("li", "notify-" + V.notifyClass(sendUpdates));
  notify.appendChild(h("span", "", V.notifyIcon(sendUpdates) + " ")); notify.appendChild(h("span", "lab", "Notifications ")); notify.appendChild(h("span", "", V.sendUpdatesLabel(sendUpdates)));
  meta.appendChild(notify);
  const rrules = V.stringSliceForList(preview.recurrence);
  if (rrules.length) { const r = h("li"); r.appendChild(h("span", "", "🔁 ")); r.appendChild(h("span", "lab", "Repeats ")); r.appendChild(h("span", "", V.humanRecurrence(rrules))); meta.appendChild(r); }
  body.appendChild(meta);

  const location = V.trimStr(preview.location);
  if (location) { const l = h("div", "cal-sect cal-location"); l.appendChild(h("span", "cal-icon", "📍")); l.appendChild(h("div", "", location)); body.appendChild(l); }
  const description = V.trimStr(preview.description);
  if (description) {
    const d = h("div", "cal-sect"); d.appendChild(h("h4", "", "Description"));
    const p = h("p", "cal-desc");
    description.split("\n").forEach((line, index) => { if (index > 0) p.appendChild(h("br")); p.appendChild(autolinked(line)); });
    d.appendChild(p); body.appendChild(d);
  }

  const attendees = V.calendarAttendees(preview.attendees);
  if (attendees.length) {
    const sect = h("div", "cal-sect"); sect.appendChild(h("h4", "", "Guests (" + attendees.length + ")"));
    const ul = h("ul", "cal-attendees");
    for (const a of attendees) {
      const li = h("li", "cal-attendee");
      li.appendChild(h("span", "avatar " + V.calendarAvatarColor(a.email + a.displayName), V.calendarInitials(a.displayName, a.email)));
      const ab = h("div");
      ab.appendChild(h("div", "", a.displayName || a.email));
      if (a.displayName) ab.appendChild(h("div", "m", a.email));
      const tags = h("div", "cal-tags");
      if (a.organizer) tags.appendChild(h("span", "tag organizer", "Organizer"));
      if (a.optional) tags.appendChild(h("span", "tag optional", "Optional"));
      if (a.responseStatus) tags.appendChild(h("span", "tag rsvp-" + a.responseStatus, V.humanResponseStatus(a.responseStatus)));
      if (tags.childNodes.length) ab.appendChild(tags);
      li.appendChild(ab); ul.appendChild(li);
    }
    sect.appendChild(ul); body.appendChild(sect);
  }

  if (operation === "update") {
    const patch = V.asMap(V.asMap(mutation.payload).patch);
    const keys = Object.keys(patch).sort();
    if (keys.length) {
      const sect = h("div", "cal-sect"); sect.appendChild(h("h4", "", "Changes"));
      const table = h("table", "cal-patch");
      const thead = h("thead"); const hr = h("tr"); hr.appendChild(h("th", "", "Field")); hr.appendChild(h("th", "", "New value")); thead.appendChild(hr); table.appendChild(thead);
      const tbody = h("tbody");
      for (const key of keys) {
        const tr = h("tr"); tr.appendChild(h("th", "", V.humanFieldName(key)));
        const td = h("td"); const value = V.calendarPatchValue(key, patch[key]);
        if (value.json !== undefined) td.appendChild(pre(value.json)); else td.textContent = value.text;
        tr.appendChild(td); tbody.appendChild(tr);
      }
      table.appendChild(tbody); sect.appendChild(table); body.appendChild(sect);
    }
  }
  if (operation === "delete") {
    const warn = h("div", "cal-sect cal-delete");
    warn.appendChild(h("strong", "", "This event will be cancelled. "));
    warn.appendChild(document.createTextNode(V.deleteNotificationSentence(sendUpdates)));
    body.appendChild(warn);
  }
  if (eventID || etag) {
    const tech = details("Technical details", "raw");
    tech.appendChild(dl([["Event ID", eventID], ["Expected etag", etag]]));
    body.appendChild(tech);
  }
  article.appendChild(body);
  return article;
}

// --- apple notes and the generic fallback -------------------------------------

function renderAppleNotes(mutation) {
  const note = V.appleNotesView(mutation);
  const article = h("article", "mut notes");
  article.appendChild(mutationHead("Apple Notes", note.heading, mutation.status));
  article.appendChild(h("p", "mmeta m", mutation.operation + " for " + mutation.account));
  article.appendChild(dl([["Title", note.name], ["Folder", note.folder], ["Note", note.noteId], ["Changes", note.changes.join(", ")]]));
  if (note.bodyPreview) article.appendChild(pre(note.bodyPreview));
  return article;
}

function contactEntryList(entries) {
  const list = h("ul", "contact-entries");
  for (const entry of entries) {
    const item = h("li", "");
    if (entry.label) item.appendChild(h("span", "m", entry.label + " "));
    item.appendChild(document.createTextNode(entry.value));
    list.appendChild(item);
  }
  return list;
}

function renderContactCard(card) {
  const box = h("section", "contact-card" + (card.kept ? " kept" : ""));
  const head = h("div", "contact-card-head");
  head.appendChild(h("strong", "", card.missing ? "Card not in warehouse" : (card.displayName || "(no name)")));
  if (card.kept) head.appendChild(h("span", "mpill", "kept"));
  else if (!card.missing && card.mergeTarget) head.appendChild(h("span", "mpill s-failed", "deleted after merge"));
  box.appendChild(head);
  box.appendChild(h("p", "m", card.cardId));
  if (card.missing) return box;
  box.appendChild(dl([["Organization", card.organization], ["Title", card.jobTitle], ["Birthday", card.birthday], ["Photo", card.hasPhoto ? "yes" : ""]]));
  if (card.mergeTarget) {
    box.appendChild(card.shared.length
      ? h("p", "", "Shares with the kept card: " + card.shared.join(", "))
      : h("p", "bad", "Shares no email or phone with the kept card"));
    if (card.conflicts.length) box.appendChild(h("p", "m", "Kept in the kept card's note: " + card.conflicts.join("; ")));
  }
  if (card.addresses.length) box.appendChild(contactEntryList(card.addresses.map((value) => ({ label: "address", value }))));
  if (card.emails.length) box.appendChild(contactEntryList(card.emails));
  if (card.phones.length) box.appendChild(contactEntryList(card.phones));
  if (card.urls.length) box.appendChild(contactEntryList(card.urls));
  if (card.note) box.appendChild(pre(card.note));
  return box;
}

function renderAppleContacts(mutation) {
  const view = V.appleContactsView(mutation);
  const article = h("article", "mut contacts");
  article.appendChild(mutationHead("Apple Contacts", view.heading, mutation.status));
  article.appendChild(h("p", "mmeta m", mutation.operation + " for " + mutation.account));
  if (view.mergeProblems.length) article.appendChild(h("p", "bad", "This merge will stop without deleting anything: " + view.mergeProblems.join(" ")));
  if (view.destructive) article.appendChild(h("p", "bad", "Destructive: " + view.changes.filter((c) => c.includes("removed") || c.includes("replaced") || c.includes("deleted")).join("; ")));
  const proposed = h("section", "contact-proposed");
  proposed.appendChild(h("h4", "", view.action === "merge" ? "Overrides applied after the merge" : "Proposed"));
  proposed.appendChild(dl([["Name", view.name], ...view.scalars, ["Changes", view.changes.join(", ")]]));
  if (view.emails.length) proposed.appendChild(contactEntryList(view.emails));
  if (view.phones.length) proposed.appendChild(contactEntryList(view.phones));
  if (view.urls.length) proposed.appendChild(contactEntryList(view.urls));
  if (view.note) proposed.appendChild(pre(view.note));
  if (view.appendNote) proposed.appendChild(pre("+ " + view.appendNote));
  const removed = [...view.remove.emails, ...view.remove.phones, ...view.remove.urls];
  if (removed.length) proposed.appendChild(h("p", "bad", "Remove: " + removed.join(", ")));
  article.appendChild(proposed);
  if (view.cards.length) {
    const current = h("section", "contact-current");
    current.appendChild(h("h4", "", view.action === "merge" ? "Cards being merged" : "Card today"));
    for (const card of view.cards) current.appendChild(renderContactCard({ ...card, mergeTarget: view.action === "merge" && !card.kept }));
    article.appendChild(current);
  }
  return article;
}

function renderSlackMarkReadBody(mutation, view, requestReason) {
  const body = h("div", "slack-review-body");
  const action = h("div", "slack-action");
  action.appendChild(h("strong", "", "What will happen"));
  action.appendChild(h("p", "", "Everything in this conversation up to and including the highlighted message will be marked read."));
  action.appendChild(h("p", "slack-boundary-note", "Messages shown after the boundary stay unread."));
  action.appendChild(dl([
    ["Conversation", view.conversationLabel || view.conversationId],
    ["Unread now", view.currentUnreadCount ? String(view.currentUnreadCount) : ""],
    ["Account", mutation.account],
  ]));
  body.appendChild(action);

  const context = h("section", "slack-context");
  const contextHead = h("div", "slack-context-head");
  contextHead.appendChild(h("h4", "", view.contextLabel));
  contextHead.appendChild(h("span", "m", view.messages.length + " message" + V.plural(view.messages.length)));
  context.appendChild(contextHead);
  if (!view.messages.length) {
    context.appendChild(h("p", "slack-context-missing", "Conversation context was unavailable when this proposal was created. Verify the exact IDs below before approving."));
  } else {
    const transcript = h("div", "slack-transcript");
    for (const message of view.messages) {
      const row = h("article", "slack-msg" + (message.isTarget ? " target" : "") + (message.isAfterBoundary ? " after" : ""));
      row.appendChild(slackAvatar(message.avatarUrl, message.isFromMe ? "You" : message.actorName));
      const copy = h("div", "slack-msg-copy");
      const head = h("div", "slack-msg-head");
      head.appendChild(h("strong", "", message.isFromMe ? "You" : message.actorName));
      if (message.sentAt) {
        const when = h("time", "", formatWhen(message.sentAt));
        when.title = fmtFull(message.sentAt);
        head.appendChild(when);
      }
      copy.appendChild(head);
      copy.appendChild(h("p", "slack-msg-text", message.text || "(no text)"));
      const tags = h("div", "slack-msg-tags");
      if (message.isTarget) tags.appendChild(h("span", "slack-read-through", "read through here"));
      if (message.isAfterBoundary) tags.appendChild(h("span", "slack-stays-unread", "stays unread"));
      if (tags.childNodes.length) copy.appendChild(tags);
      row.appendChild(copy);
      // Answering a message is usually what settles whether it should be
      // marked read, so every one of them opens in Slack.
      if (message.open) row.appendChild(slackOpenLink(message.open, message.actorName));
      transcript.appendChild(row);
    }
    context.appendChild(transcript);
  }
  body.appendChild(context);

  const technical = details("Exact Slack target", "raw");
  technical.appendChild(dl([
    ["Conversation ID", view.conversationId],
    ["Message timestamp", view.messageTs],
    ["Thread timestamp", view.threadTs],
    ["Current read cursor", view.currentLastRead],
  ]));
  body.appendChild(technical);
  if (mutation.reason && mutation.reason !== requestReason) body.appendChild(h("p", "mreason", mutation.reason));
  if (mutation.error) body.appendChild(h("p", "bad", mutation.error));
  return body;
}

function renderSlackMarkRead(request, mutation, suppliedView) {
  const view = suppliedView || V.slackMarkReadView(mutation);
  const node = h("details", "slack-review-row");
  const summary = h("summary", "slack-review-summary");
  const typeIcon = view.conversationType === "public_channel" ? "#"
    : view.conversationType === "private_channel" ? "◈"
      : view.conversationType === "mpim" ? "◎" : "@";
  summary.appendChild(
    view.avatarUrl && (view.conversationType === "im" || view.conversationType === "mpim")
      ? slackAvatar(view.avatarUrl, view.conversationLabel)
      : h("span", "slack-kind-icon", typeIcon),
  );
  const copy = h("span", "slack-row-copy");
  const headline = h("span", "slack-row-headline");
  headline.appendChild(h("strong", "", view.conversationLabel || view.conversationId || "Unknown conversation"));
  headline.appendChild(h("span", "slack-context-chip", view.contextKind === "thread" ? "thread" : "conversation"));
  copy.appendChild(headline);
  const target = view.targetMessage;
  const preview = h("span", "slack-row-preview");
  if (target && target.actorName) preview.appendChild(h("b", "", (target.isFromMe ? "You" : target.actorName) + ": "));
  preview.appendChild(document.createTextNode(target && target.text ? target.text : "Review exact read boundary"));
  copy.appendChild(preview);
  summary.appendChild(copy);
  const trailing = h("span", "slack-row-trailing");
  if (view.currentUnreadCount) trailing.appendChild(h("span", "slack-unread", view.currentUnreadCount + " unread"));
  if (target && target.sentAt) {
    const when = h("time", "", formatWhen(target.sentAt));
    when.title = fmtFull(target.sentAt);
    trailing.appendChild(when);
  }
  if (view.open) trailing.appendChild(slackOpenLink(view.open, view.conversationLabel));
  trailing.appendChild(h("span", "slack-chevron", "›"));
  summary.appendChild(trailing);
  node.appendChild(summary);
  node.dataset.search = [view.conversationLabel, view.conversationId, view.conversationType, target && target.actorName, target && target.text]
    .filter(Boolean).join(" ").toLowerCase();
  let rendered = false;
  node.addEventListener("toggle", () => {
    if (!node.open || rendered) return;
    rendered = true;
    node.appendChild(renderSlackMarkReadBody(mutation, view, request && request.reason));
  });
  return node;
}

function renderAppleMessagesMarkRead(mutation) {
  const view = V.appleMessagesMarkReadView(mutation);
  const article = h("article", "mut text-message");
  article.appendChild(mutationHead("Messages", mutation.title || view.heading, mutation.status));
  const action = h("div", "slack-action");
  action.appendChild(h("strong", "", "What will happen"));
  action.appendChild(h("p", "", view.effect));
  action.appendChild(dl([["Conversation", view.chat], ["Contact", view.chatName || "not on any contact card"], ["Unread now", String(view.unreadCount)], ["Account", mutation.account]]));
  article.appendChild(action);
  for (const warning of view.warnings) article.appendChild(h("p", "bad slack-warning", warning));
  if (view.unread.length) {
    const context = h("section", "slack-context");
    context.appendChild(h("h4", "", "Unread from " + (view.chatName || view.chat)));
    for (const message of view.unread) {
      const row = h("p", "m");
      if (message.at) row.appendChild(h("span", "m", formatWhen(message.at) + " "));
      row.appendChild(document.createTextNode(message.text));
      context.appendChild(row);
    }
    article.appendChild(context);
  }
  if (view.done) article.appendChild(h("p", "m", view.alreadyRead ? "Already read" : "Marked " + view.markedRead + " message(s) read"));
  if (mutation.error) article.appendChild(h("p", "bad", mutation.error));
  return article;
}

function renderGmailSettings(mutation) {
  const view = V.gmailSettingsView(mutation);
  const article = h("article", "mut gmail-settings");
  article.appendChild(mutationHead("Gmail", view.heading, mutation.status));
  const action = h("div", "slack-action");
  if (view.kind === "filter") {
    if (view.before) {
      action.appendChild(h("strong", "", view.after ? "Now" : "Rule being removed"));
      action.appendChild(h("p", view.after ? "m" : "", view.before));
    }
    if (view.after) {
      action.appendChild(h("strong", "", view.before ? "Becomes" : "Rule"));
      action.appendChild(h("p", "", view.after));
    }
    if (view.effect) action.appendChild(h("p", "m", view.effect));
    action.appendChild(dl([["Account", mutation.account], ...(view.filterId ? [["Filter", view.filterId]] : [])]));
  } else {
    if (view.changes.length) {
      action.appendChild(h("strong", "", "Changes"));
      for (const change of view.changes) action.appendChild(h("p", "", change));
    }
    const pairs = [["Account", mutation.account]];
    if (view.newName) pairs.push(["New name", view.newName]);
    if (view.color) pairs.push(["Color", view.color.background + " on " + view.color.text]);
    if (view.labelFacts) pairs.push(["Now", view.labelFacts]);
    action.appendChild(dl(pairs));
    if (view.color) {
      const chip = h("span", "label-chip", view.newName || view.name);
      chip.style.background = view.color.background;
      chip.style.color = view.color.text;
      chip.style.padding = "2px 8px";
      chip.style.borderRadius = "4px";
      action.appendChild(chip);
    }
  }
  article.appendChild(action);
  for (const warning of view.warnings) article.appendChild(h("p", "bad slack-warning", warning));
  if (view.kind === "filter" && view.matchText) {
    const context = h("section", "slack-context");
    context.appendChild(h("h4", "", view.matchText));
    if (view.matchNote) context.appendChild(h("p", "m", view.matchNote));
    for (const example of view.examples) {
      const row = h("p", "m");
      if (example.date) row.appendChild(h("span", "m", formatWhen(example.date) + " "));
      row.appendChild(h("strong", "", example.sender + " "));
      row.appendChild(document.createTextNode(example.subject));
      context.appendChild(row);
    }
    if (view.existingMailNote) context.appendChild(h("p", "m", view.existingMailNote));
    article.appendChild(context);
  }
  if (view.done && view.resultNote) article.appendChild(h("p", "m", view.resultNote));
  if (mutation.error) article.appendChild(h("p", "bad", mutation.error));
  return article;
}

export function renderGeneric(mutation) {
  const article = h("article", "mut generic");
  article.appendChild(mutationHead(mutation.provider || "mutation", mutation.title || mutation.operation || "mutation", mutation.status));
  article.appendChild(h("p", "mmeta m", [mutation.status, mutation.operation, "for", mutation.account].filter(Boolean).join(" ")));
  if (mutation.reason) article.appendChild(h("p", "mreason", mutation.reason));
  if (mutation.error) article.appendChild(h("p", "bad", mutation.error));
  const pdfURL = V.printDocumentPDFLink(mutation);
  if (pdfURL) {
    const row = h("div", "mactions");
    const link = h("a", "b", "Open PDF ↗");
    link.href = pdfURL;
    link.target = "_blank";
    link.rel = "noopener noreferrer";
    row.appendChild(link);
    article.appendChild(row);
  }
  article.appendChild(h("div", "eyebrow", "payload")); article.appendChild(pre(mutation.payload || {}));
  article.appendChild(h("div", "eyebrow", "preview")); article.appendChild(pre(mutation.preview || {}));
  return article;
}

// renderMutation is a step's card with its own schedule (runs at, deadline,
// precondition) when it has one.
function renderMutation(request, mutation, actions) {
  const card = renderMutationCard(request, mutation, actions);
  const schedule = V.mutationSchedule(mutation);
  if (!schedule.runsAt && !schedule.deadline && !schedule.precondition) return card;
  const line = h("p", "mutation-schedule m");
  const parts = [];
  if (schedule.runsAt) parts.push("Runs at " + formatWhen(schedule.runsAt));
  if (schedule.deadline) parts.push("deadline " + formatWhen(schedule.deadline));
  if (schedule.precondition) parts.push(schedule.precondition);
  line.textContent = parts.join(" · ");
  if (schedule.runsAt) line.title = fmtFull(schedule.runsAt);
  card.insertBefore(line, card.firstChild ? card.firstChild.nextSibling : null);
  return card;
}

function renderPolicyChange(mutation) {
  const view = V.policyChangeView(mutation);
  const article = h("article", "mut policy-change");
  article.appendChild(mutationHead("pdw", mutation.title || "Change mutation policies", mutation.status));
  article.appendChild(h("p", view.narrowing ? "ok" : "warn", view.narrowing
    ? "PDW checked this only narrows what may run without you."
    : "Widens what may run without you: " + (view.widens.join("; ") || "not provably a narrowing")));
  if (view.summary) article.appendChild(h("p", "mreason", view.summary));
  if (mutation.reason) article.appendChild(h("p", "m", mutation.reason));
  if (mutation.error) article.appendChild(h("p", "bad", mutation.error));
  const diff = V.policyChangeTable(view);
  const table = h("table", diff.className);
  const thead = h("thead"); const head = h("tr");
  diff.headers.forEach((t) => head.appendChild(h("th", "", t)));
  thead.appendChild(head); table.appendChild(thead);
  const tbody = h("tbody");
  for (const row of diff.rows) {
    const tr = h("tr", row.widens ? "widens" : "");
    row.cells.forEach((cell, i) => tr.appendChild(h("td", i === row.cells.length - 1 ? (row.widens ? "bad" : "m") : "", cell)));
    tbody.appendChild(tr);
  }
  table.appendChild(tbody);
  article.appendChild(table);
  return article;
}

function renderMutationCard(request, mutation, actions) {
  if (V.policyChangeView(mutation)) return renderPolicyChange(mutation);
  if (V.isGmailEmailMutation(mutation)) return renderGmailEmail(request, mutation, actions);
  if (V.isGmailSettingsMutation(mutation)) return renderGmailSettings(mutation);
  if (V.isCalendarMutation(mutation)) return renderCalendar(mutation);
  if (V.isAppleNotesMutation(mutation)) return renderAppleNotes(mutation);
  if (V.isAppleContactsMutation(mutation)) return renderAppleContacts(mutation);
  if (V.isAppleMessagesMarkReadMutation(mutation)) return renderAppleMessagesMarkRead(mutation);
  if (V.isTextMessageMutation(mutation)) return renderTextMessage(request, mutation, actions);
  if (V.isSlackMarkReadMutation(mutation)) return renderSlackMarkRead(request, mutation);
  if (V.isSlackSendMessageMutation(mutation)) return renderSlackSendMessage(request, mutation, actions);
  return renderGeneric(mutation);
}

// renderMutationItem draws one item of V.groupMutations.
export function renderMutationItem(request, item, actions) {
  if (item.kind === "gmail") return renderGmailGroup(item);
  if (item.kind === "contact") return renderContactGroup(item);
  return renderMutation(request, item.mutation, actions);
}

// --- request context -----------------------------------------------------------------

export function renderContext(ctxMap) {
  const review = V.mutationReviewContext(ctxMap);
  if (review.counts.length || review.selection.length || review.preserved.length) {
    const sect = h("section", "rsect review-overview");
    const head = h("div", "review-section-head");
    const headCopy = h("div");
    headCopy.appendChild(h("div", "eyebrow", "Approval scope"));
    headCopy.appendChild(h("h2", "", "What this request changes"));
    head.appendChild(headCopy);
    if (review.snapshotAt) {
      const snapshot = h("span", "snapshot-chip", "snapshot " + formatWhen(review.snapshotAt));
      snapshot.title = fmtFull(review.snapshotAt);
      head.appendChild(snapshot);
    }
    sect.appendChild(head);

    if (review.counts.length) {
      const metrics = h("div", "review-metrics");
      for (const item of review.counts) {
        const metric = h("div", "review-metric metric-" + item.key.replaceAll("_", "-"));
        metric.appendChild(h("span", "review-metric-icon", item.icon));
        const copy = h("span", "review-metric-copy");
        copy.appendChild(h("strong", "", item.count));
        copy.appendChild(h("span", "", item.label));
        metric.appendChild(copy);
        metrics.appendChild(metric);
      }
      sect.appendChild(metrics);
    }

    const guardrails = h("div", "review-guardrails");
    if (review.selection.length) {
      const selected = h("article", "guardrail-card selected");
      selected.appendChild(h("div", "guardrail-title", "→ Included"));
      const ul = h("ul");
      review.selection.forEach((line) => ul.appendChild(h("li", "", line)));
      selected.appendChild(ul);
      guardrails.appendChild(selected);
    }
    if (review.preserved.length) {
      const preserved = h("article", "guardrail-card preserved");
      preserved.appendChild(h("div", "guardrail-title", "✓ Preserved"));
      const ul = h("ul");
      review.preserved.forEach((line) => ul.appendChild(h("li", "", line)));
      preserved.appendChild(ul);
      guardrails.appendChild(preserved);
    }
    if (guardrails.childNodes.length) sect.appendChild(guardrails);
    if (review.source) {
      const source = h("p", "review-source");
      source.appendChild(h("span", "lab", "Source "));
      source.appendChild(document.createTextNode(review.source));
      sect.appendChild(source);
    }
    if (Object.keys(review.leftover).length) {
      const raw = details("Other context", "raw"); raw.appendChild(pre(review.leftover)); sect.appendChild(raw);
    }
    return sect;
  }
  const c = V.splitRequestContext(ctxMap);
  if (c.empty) return null;
  const sect = h("section", "rsect");
  sect.appendChild(h("h2", "", "Context"));
  if (c.source) { const p = h("p"); p.appendChild(h("span", "lab", "Source ")); p.appendChild(document.createTextNode(c.source)); sect.appendChild(p); }
  if (c.note) sect.appendChild(h("p", "note", c.note));
  if (c.identifications.length) {
    sect.appendChild(h("div", "eyebrow", "Identifications"));
    const list = h("div", "idents");
    for (const item of c.identifications) {
      const v = V.identificationView(item);
      const card = h("article", "ident");
      const head = h("div", "ident-head");
      head.appendChild(h("strong", "", v.name));
      const chips = h("div", "ident-chips");
      if (v.confidence) chips.appendChild(h("span", "conf " + V.confidenceCSSClass(v.confidence), v.confidence + " confidence"));
      if (v.action) chips.appendChild(h("span", "chip mini", v.action));
      if (v.maskedPhone) chips.appendChild(h("code", "", v.maskedPhone));
      head.appendChild(chips); card.appendChild(head);
      if (v.evidence.length) { const ul = h("ul", "evidence"); v.evidence.forEach((line) => ul.appendChild(h("li", "", line))); card.appendChild(ul); }
      list.appendChild(card);
    }
    sect.appendChild(list);
  }
  if (Object.keys(c.leftover).length) { const raw = details("Other context", "raw"); raw.appendChild(pre(c.leftover)); sect.appendChild(raw); }
  return sect;
}

// --- the two pages -----------------------------------------------------------------

function renderRequestTable(title, requests, emptyText) {
  const sect = h("section", "rsect");
  sect.appendChild(h("h2", "", title));
  if (!requests.length) { sect.appendChild(h("p", "m", emptyText)); return sect; }
  const table = h("table", "rtable");
  const thead = h("thead"); const hr = h("tr");
  ["Status", "Request", "Mutations", "Created"].forEach((t) => hr.appendChild(h("th", "", t)));
  thead.appendChild(hr); table.appendChild(thead);
  const tbody = h("tbody");
  for (const request of requests) {
    const tr = h("tr");
    const st = h("td"); st.appendChild(pill(V.requestListStatus(request))); tr.appendChild(st);
    const td = h("td", "rtitle");
    td.appendChild(link(requestPath(request.id), request.title || request.id));
    if (request.reason) td.appendChild(h("div", "m", request.reason));
    const badge = policyBadgeNode(request);
    if (badge) td.appendChild(badge);
    const tokenBadge = approvalTokenBadgeNode(request);
    if (tokenBadge) td.appendChild(tokenBadge);
    tr.appendChild(td);
    tr.appendChild(h("td", "num", V.requestMutationCount(request)));
    const created = h("td", "m", formatWhen(request.created_at)); created.title = fmtFull(request.created_at);
    tr.appendChild(created);
    tbody.appendChild(tr);
  }
  table.appendChild(tbody); sect.appendChild(table);
  return sect;
}

async function renderList(root, ctx, alive) {
  ctx.setSubtitle("mutation review");
  ctx.setStats("");
  const refresh = button("Refresh", "", () => renderList(root, ctx, alive));
  ctx.setControls(refresh);
  function paint(requests, refreshing) {
    const { pending, past } = V.splitRequestsForList(requests);
    ctx.setStats(pending.length + " pending · " + past.length + " past" + (refreshing ? " · refreshing…" : ""));
    clear(root);
    root.appendChild(subnav);
    root.appendChild(renderRequestTable("Pending review", pending, "No requests are waiting for review."));
    root.appendChild(renderRequestTable("Past requests", past, "No approved or denied requests yet."));
    root.appendChild(policyPanel);
  }
  const subnav = renderReviewSubnav("requests");
  // Automatic approvals: the kill switch and each policy's mode.
  const policyPanel = h("section", "rsect policy-panel");
  renderPolicyPanel(policyPanel);
  // The last answer paints at once; the fetch below replaces it.
  const cached = cache.peekList();
  if (cached) paint(cached, true); else clear(root).appendChild(h("p", "m", "loading…"));
  let requests;
  try { requests = await mutations.list({ limit: 200 }); } catch (err) {
    if (!alive()) return;
    if (cached) { ctx.setStats(errorText(err) || "could not refresh"); return; }
    clear(root).appendChild(h("p", "bad", errorText(err) || "could not load requests"));
    return;
  }
  if (!alive()) return;
  paint(cache.rememberList(requests), false);
}

async function renderPolicyPanel(sect) {
  clear(sect);
  sect.appendChild(h("h2", "", "Automatic approvals"));
  let overview;
  try { overview = await mutations.policies(); } catch (err) {
    sect.appendChild(h("p", "m", errorText(err) || "could not load policies"));
    return;
  }
  const errorNode = h("p", "bad");
  const act = (fn) => async () => {
    errorNode.textContent = "";
    try { if ((await fn()) === false) return; await renderPolicyPanel(sect); } catch (err) { errorNode.textContent = errorText(err); }
  };
  const top = h("p", "policy-switch");
  if (overview.auto_approve_forced_off) {
    top.appendChild(h("strong", "", "Off (PDW_MUTATION_AUTO_APPROVE=0 on the deployment)"));
  } else if (overview.auto_approve) {
    top.appendChild(h("strong", "", "On. "));
    top.appendChild(button("Switch every automatic approval off", "danger", act(() => mutations.setAutoApprove(false))));
  } else {
    top.appendChild(h("strong", "", "Off: everything comes to you. "));
    top.appendChild(button("Switch on", "", act(() => {
      if (!confirmDialog("Switch automatic approvals back on?")) return false;
      return mutations.setAutoApprove(true);
    })));
  }
  sect.appendChild(top);
  const policies = overview.policies || [];
  if (!policies.length) sect.appendChild(h("p", "m", "No policies yet. An agent proposes one as a pdw.mutation_policy request."));
  for (const policy of policies) {
    const row = h("div", "policy-row");
    row.appendChild(h("strong", "", policy.id + " v" + policy.version));
    row.appendChild(h("span", "m", " " + policy.operation + " · " + String(policy.mode).replace("_", " ")));
    if (policy.unreadable) row.appendChild(h("span", "bad", " unreadable: " + policy.unreadable));
    for (const mode of ["off", "dry_run", "enforce"]) {
      if (mode === policy.mode) continue;
      row.appendChild(button(mode.replace("_", " "), mode === "off" ? "danger" : "", act(() => {
        if (mode === "enforce" && !confirmDialog("Enforce " + policy.id + "? Changes inside it will run without asking you.")) return false;
        return mutations.setPolicyMode(policy.id, mode);
      })));
    }
    const grants = (overview.grants || []).filter((grant) => grant.policy_id === policy.id);
    for (const grant of grants) {
      row.appendChild(h("div", "m", "grant " + (grant.label || grant.id) + " → token " + grant.token_id + (grant.active ? " (active" + (grant.expires_at ? ", until " + formatWhen(grant.expires_at) : "") + ")" : " (inactive)")));
    }
    sect.appendChild(row);
  }
  sect.appendChild(errorNode);
}

function renderRequestHeader(request) {
  const sect = h("section", "rsect rhead review-hero");
  sect.appendChild(h("div", "review-hero-icon", "✓"));
  const main = h("div", "review-hero-main");
  const eyebrow = h("div", "review-hero-eyebrow");
  eyebrow.appendChild(h("span", "", "Mutation request"));
  eyebrow.appendChild(pill(V.requestListStatus(request)));
  main.appendChild(eyebrow);
  main.appendChild(h("h1", "", request.title || request.id));
  if (request.reason) main.appendChild(h("p", "mreason", request.reason));
  const tokenBadge = approvalTokenBadgeNode(request);
  if (tokenBadge) {
    const line = h("p", "policy-line");
    line.appendChild(tokenBadge);
    main.appendChild(line);
  }
  const badge = policyBadgeNode(request);
  if (badge) {
    const line = h("p", "policy-line");
    line.appendChild(badge);
    const reasons = V.policyBadge(request).reasons;
    if (reasons.length) line.appendChild(h("span", "m", " " + reasons.join("; ")));
    main.appendChild(line);
  }
  const meta = h("div", "request-meta");
  const metaPairs = [
    ["By", request.requested_by, ""], ["Created", formatWhen(request.created_at), request.created_at],
    ["Approved by", request.approved_by, ""], ["Approved", formatWhen(request.approved_at), request.approved_at],
    ["Executed", formatWhen(request.executed_at), request.executed_at], ["Updated", formatWhen(request.updated_at), request.updated_at],
    // Approve now, run later: when the worker may run it, and its deadline.
    ["Runs at", formatWhen(V.requestSchedule(request).runsAt), V.requestSchedule(request).runsAt],
    ["Deadline", formatWhen(V.requestSchedule(request).deadline), V.requestSchedule(request).deadline],
  ];
  for (const [label, value, rawTime] of metaPairs) {
    if (!value) continue;
    const item = h("span", "request-meta-item");
    item.appendChild(h("span", "", label));
    const strong = h("strong", "", value);
    if (rawTime) strong.title = fmtFull(rawTime);
    item.appendChild(strong);
    meta.appendChild(item);
  }
  main.appendChild(meta);
  const life = V.requestLifecycle(request);
  if (life.withdrawn) {
    // The reason lives in request.error; it is printed here, once, with who
    // withdrew it and what replaced it, instead of as a bare red line.
    const p = h("p", "superseded", "Withdrawn by " + life.withdrawn.by + (life.withdrawn.reason ? ": " + life.withdrawn.reason : "."));
    if (life.withdrawn.at) p.title = fmtFull(life.withdrawn.at);
    if (life.supersededBy) {
      p.appendChild(document.createTextNode(" Replaced by "));
      p.appendChild(link(requestPath(life.supersededBy), life.supersededBy, "code"));
      p.appendChild(document.createTextNode("."));
    }
    main.appendChild(p);
  } else {
    if (request.error) main.appendChild(h("p", "bad", request.error));
    if (life.supersededBy) {
      const p = h("p", "superseded", "Superseded by ");
      p.appendChild(link(requestPath(life.supersededBy), life.supersededBy, "code"));
      p.appendChild(document.createTextNode(". This request is kept as the record of what failed."));
      main.appendChild(p);
    }
  }
  if (life.replaces) {
    const p = h("p", "superseded", "Replaces ");
    p.appendChild(link(requestPath(life.replaces), life.replaces, "code"));
    p.appendChild(document.createTextNode(", which the agent withdrew for this one."));
    main.appendChild(p);
  }
  sect.appendChild(main);
  return sect;
}

function renderDecisionDock(request, actions) {
  const dock = h("section", "decision-dock");
  const errorNode = h("span", "bad decision-error");
  if (request.status === "pending_review") {
    const count = V.requestApproveCount(request);
    const copy = h("div", "decision-copy");
    copy.appendChild(h("strong", "", "Ready to decide"));
    copy.appendChild(h("span", "", count + " reviewed action" + V.plural(count)));
    dock.appendChild(copy);
    const controls = h("div", "decision-controls");
    const approveBtn = button("Approve " + count, "ok", async () => {
      const pendingSaves = actions.pendingSaves ? actions.pendingSaves() : [];
      const prompt = pendingSaves.length
        ? "Save edits and approve? " + count + " mutation" + V.plural(count) + " will run upstream."
        : "Approve? " + count + " mutation" + V.plural(count) + " will run upstream.";
      if (!confirmDialog(prompt)) return;
      errorNode.textContent = "";
      try {
        for (const saveFn of pendingSaves) await saveFn();
        await mutations.approve(request.id);
        mutationsChanged();
        actions.reload();
      } catch (err) { errorNode.textContent = errorText(err); }
    });
    dock._updateApproveLabel = (dirtyCount) => {
      approveBtn.textContent = dirtyCount > 0 ? "Save & Approve " + count : "Approve " + count;
    };
    controls.appendChild(approveBtn);
    const reason = h("input"); reason.placeholder = "denial reason (optional)"; reason.className = "reason";
    controls.appendChild(reason);
    controls.appendChild(button("Deny", "danger", async () => {
      errorNode.textContent = "";
      try { await mutations.reject(request.id, reason.value.trim()); mutationsChanged(); actions.reload(); } catch (err) { errorNode.textContent = errorText(err); }
    }));
    dock.appendChild(controls);
  } else if (request.can_cancel === true) {
    const copy = h("div", "decision-copy");
    const schedule = V.requestSchedule(request);
    copy.appendChild(h("strong", "", schedule.runsAt ? "Scheduled" : "Approved"));
    copy.appendChild(h("span", "", schedule.runsAt ? "Runs at " + formatWhen(schedule.runsAt) : "Waiting for the worker"));
    dock.appendChild(copy);
    const controls = h("div", "decision-controls");
    const reason = h("input"); reason.placeholder = "why (optional)"; reason.className = "reason";
    controls.appendChild(reason);
    controls.appendChild(button("Cancel", "danger", async () => {
      if (!confirmDialog("Cancel? What has not run yet never will.")) return;
      errorNode.textContent = "";
      try { await mutations.cancel(request.id, reason.value.trim()); mutationsChanged(); actions.reload(); } catch (err) { errorNode.textContent = errorText(err); }
    }));
    dock.appendChild(controls);
  } else if (request.can_undo === true) {
    const copy = h("div", "decision-copy");
    copy.appendChild(h("strong", "", "Ran"));
    copy.appendChild(h("span", "", "Undo puts the thermostat back to what it was before"));
    dock.appendChild(copy);
    const controls = h("div", "decision-controls");
    controls.appendChild(button("Undo", "danger", async () => {
      if (!confirmDialog("Undo? The thermostat goes back to its previous setpoint.")) return;
      errorNode.textContent = "";
      try {
        const undone = await mutations.undo(request.id);
        mutationsChanged();
        window.location.assign(requestPath(undone.id));
      } catch (err) { errorNode.textContent = errorText(err); }
    }));
    dock.appendChild(controls);
  } else if (!V.trimStr(request.superseded_by) && request.can_supersede === true) {
    const copy = h("div", "decision-copy");
    copy.appendChild(h("strong", "", "Replace failed request"));
    copy.appendChild(h("span", "", "Link this record to its replacement"));
    dock.appendChild(copy);
    const controls = h("div", "decision-controls");
    const input = h("input"); input.placeholder = "replacement request id"; input.className = "reason";
    controls.appendChild(input);
    controls.appendChild(button("Mark superseded", "", async () => {
      errorNode.textContent = "";
      try { await mutations.supersede(request.id, input.value.trim()); mutationsChanged(); actions.reload(); } catch (err) { errorNode.textContent = errorText(err); }
    }));
    dock.appendChild(controls);
  } else {
    return null;
  }
  dock.appendChild(errorNode);
  return dock;
}

function renderSlackReviewGroup(request, group) {
  const node = h("details", "slack-review-group group-" + group.key);
  node.open = true;
  const summary = h("summary", "slack-group-summary");
  summary.appendChild(h("span", "slack-group-icon", group.icon));
  const copy = h("span", "slack-group-copy");
  copy.appendChild(h("strong", "", group.label));
  copy.appendChild(h("span", "", group.description));
  summary.appendChild(copy);
  summary.appendChild(h("span", "slack-group-count", group.items.length));
  node.appendChild(summary);
  const rows = h("div", "slack-review-rows");
  for (const item of group.items) rows.appendChild(renderSlackMarkRead(request, item.mutation, item.view));
  node.appendChild(rows);
  node._reviewRows = Array.from(rows.children);
  return node;
}

function renderSlackBatch(request, list) {
  const sect = h("section", "rsect slack-batch");
  const toolbar = h("div", "mutation-toolbar");
  const title = h("div");
  title.appendChild(h("div", "eyebrow", "Reviewed boundaries"));
  title.appendChild(h("h2", "", list.length + " Slack conversations"));
  toolbar.appendChild(title);
  const filter = h("input", "mutation-filter");
  filter.type = "search";
  filter.placeholder = "Filter conversations";
  filter.setAttribute("aria-label", "Filter conversations");
  toolbar.appendChild(filter);
  sect.appendChild(toolbar);
  const groups = V.slackMarkReadGroups(list).map((group) => renderSlackReviewGroup(request, group));
  groups.forEach((group) => sect.appendChild(group));
  const empty = h("p", "m mutation-filter-empty", "No conversations match that filter.");
  empty.hidden = true;
  sect.appendChild(empty);
  filter.addEventListener("input", () => {
    const query = filter.value.trim().toLowerCase();
    let visible = 0;
    for (const group of groups) {
      let groupVisible = 0;
      for (const row of group._reviewRows) {
        const show = !query || row.dataset.search.includes(query);
        row.hidden = !show;
        if (show) { visible += 1; groupVisible += 1; }
      }
      group.hidden = groupVisible === 0;
    }
    empty.hidden = visible !== 0;
  });
  return sect;
}

// ahead is a read of the request already on its way (app.js), or null.
async function renderDetail(root, ctx, id, alive, ahead = null) {
  ctx.setSubtitle("mutation review");
  ctx.setControls(link(LIST_PATH, "← All requests"));
  const actions = { reload() { if (alive()) renderDetail(root, ctx, id, alive); } };
  const query = V.mutationPageQuery(V.mutationPageFromSearch(location.search));
  // A request already read this session paints from memory while the API
  // confirms it (a back-navigation from a review must not spin) — but only
  // when it is the same page, or the list would jump under the reader.
  const peeked = cache.peek(id);
  const cachedOffset = peeked && peeked.mutations_page ? peeked.mutations_page.offset : 0;
  const cached = peeked && cachedOffset === query.offset ? peeked : null;
  if (cached) paint(cached, true); else clear(root).appendChild(h("p", "m", "loading…"));
  function paint(shown, refreshing) {
    try {
      paintDetail(root, ctx, shown, actions, refreshing);
    } catch (err) {
      console.error(err);
      clear(root).appendChild(frag(
        link(LIST_PATH, "← All requests", "back"),
        h("p", "bad", "This request could not be shown in full, so it cannot be decided here: " + errorText(err)),
      ));
    }
  }
  let request;
  try { request = await (ahead || mutations.get(id, query)); } catch (err) {
    if (!alive()) return;
    if (cached) { ctx.setStats(errorText(err) || "could not refresh"); return; }
    clear(root);
    root.appendChild(link(LIST_PATH, "← All requests", "back"));
    root.appendChild(h("p", "bad", errorText(err) || "could not load request"));
    return;
  }
  if (alive()) paint(cache.remember(request), false);
}

// The pager under and over a page of mutations: previous, where this page
// sits in the whole request, next. A request that fits on one page has none.
function renderPager(request) {
  const view = V.mutationPageView(request);
  if (view.pages <= 1) return null;
  const nav = h("nav", "mutation-pager");
  nav.setAttribute("aria-label", "Mutation pages");
  const pageHref = (page) => requestPath(request.id) + (page > 1 ? "?page=" + page : "");
  nav.appendChild(view.prevPage ? link(pageHref(view.prevPage), "← Previous", "pager-link") : h("span", "pager-link off", "← Previous"));
  nav.appendChild(h("span", "pager-where", view.from + "–" + view.to + " of " + view.total + " · page " + view.page + " of " + view.pages));
  nav.appendChild(view.nextPage ? link(pageHref(view.nextPage), "Next →", "pager-link") : h("span", "pager-link off", "Next →"));
  return nav;
}

let lastPainted = "";

function paintDetail(root, ctx, request, actions, refreshing) {
  const list = Array.isArray(request.mutations) ? request.mutations : [];
  const total = V.requestMutationCount(request);
  ctx.setStats(total + " mutation" + V.plural(total) + " · " + V.requestListStatus(request) + (refreshing ? " · refreshing…" : ""));
  const pendingSaves = new Map();
  let decision = null;
  const pageActions = {
    ...actions,
    compact: false,
    loadAttachment: mutations.emailAttachment,
    loadThreadMessage: mutations.threadMessage,
    async saveEmail(requestId, mutationId, input) {
      const updated = await mutations.updateEmail(requestId, mutationId, input);
      mutationsChanged();
      return updated;
    },
    async saveSlackMessage(requestId, mutationId, input) {
      const updated = await mutations.updateSlackMessage(requestId, mutationId, input);
      mutationsChanged();
      return updated;
    },
    async saveTextMessage(requestId, mutationId, input) {
      const updated = await mutations.updateTextMessage(requestId, mutationId, input);
      mutationsChanged();
      return updated;
    },
    async removeMutation(requestId, mutationId) {
      const updated = await mutations.remove(requestId, mutationId);
      mutationsChanged();
      return updated;
    },
    setPendingSave(mutationId, fn) {
      if (fn) pendingSaves.set(mutationId, fn);
      else pendingSaves.delete(mutationId);
      if (decision && decision._updateApproveLabel) decision._updateApproveLabel(pendingSaves.size);
    },
    pendingSaves() {
      return [...pendingSaves.values()];
    },
  };
  // The whole page is built before any of it shows, and the decision last: a
  // request that cannot be drawn in full must never offer Approve.
  const content = frag(renderContext(request.context), renderPager(request));
  const slackBatch = list.length > 1 && list.every((mutation) => V.isSlackMarkReadMutation(mutation));
  if (slackBatch) {
    content.appendChild(renderSlackBatch(request, list));
  } else {
    const sect = h("section", "rsect");
    sect.appendChild(h("h2", "", "Mutations"));
    if (!list.length) sect.appendChild(h("p", "m", total ? "No mutations on this page." : "This request carries no mutations."));
    for (const item of V.groupMutations(list)) sect.appendChild(renderMutationItem(request, item, pageActions));
    content.appendChild(sect);
  }
  content.appendChild(frag(renderPager(request)));
  const header = renderRequestHeader(request);
  decision = renderDecisionDock(request, pageActions);
  clear(root).appendChild(frag(link(LIST_PATH, "← All requests", "back"), header, decision, content));
  // A new request or a new page starts at its top; a repaint of the same
  // page (a refresh, a dropped thread) keeps the reader where they were.
  const shown = request.id + ":" + V.mutationPageView(request).page;
  if (shown !== lastPainted) root.scrollTop = 0;
  lastPainted = shown;
}

export function mount(container, ctx) {
  const root = h("div", "mv");
  container.appendChild(root);
  // Each render gets its own generation so a slow response from a page the
  // user already left cannot paint over the current one.
  let generation = 0;
  function render(params, ahead) {
    const mine = ++generation;
    const alive = () => mine === generation;
    if (params && params.id) return renderDetail(root, ctx, params.id, alive, ahead);
    return renderList(root, ctx, alive);
  }
  return {
    ready: render(ctx.params, ctx.ahead),
    update(params) { render(params); },
    cleanup() { generation += 1; },
  };
}
