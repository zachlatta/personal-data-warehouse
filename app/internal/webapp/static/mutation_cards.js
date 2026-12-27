// How each kind of change is drawn on its review card, on every surface: the web
// page (mutations.js), the card a chat frames (review_card.js) and the review
// inside an MCP App (mutations/review_inline.html, which bundles this file with
// what it imports). So nothing here may import the API client or keep state:
// what a card can do arrives in actions (mutation_messages.js lists them).
import { h, button, formatWhen, fmtFull } from "./ui.js";
import * as V from "./mutation_view.js";
import { details, dl, mutationHead, pill, pre, renderGmailThread, renderGmailEmail, renderSlackSendMessage, renderTextMessage, slackAvatar, slackOpenLink } from "./mutation_messages.js";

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

// Changes of one group usually fail for one reason, so each reason is told once.
function appendGroupErrors(article, group) {
  for (const error of new Set(group.mutations.map((m) => V.trimStr(m.error)).filter(Boolean))) article.appendChild(h("p", "bad", error));
}

function renderGmailGroup(group, attach) {
  const verb = V.gmailMutationGroupVerb(group.operation);
  const threads = V.gmailMutationGroupThreads(group.mutations);
  const payload = group.mutations.length > 0 ? group.mutations[0].payload : {};
  const article = h("article", "mut gmail");
  article.appendChild(mutationHead(verb, V.gmailMutationGroupTitle(verb, threads.length), V.gmailMutationGroupStatus(group.status, group.mutations.length)));
  article.appendChild(h("p", "mmeta m", group.operation + " for " + group.account));
  appendGroupErrors(article, group);
  if (group.operation === V.GMAIL_MODIFY_THREAD_LABELS) {
    article.appendChild(renderGmailLabelChanges(payload, threads.length));
  } else {
    article.appendChild(h("p", "mreason", V.gmailMutationGroupActionText(group.operation, threads.length, payload)));
  }
  const list = h("div", "gthreads");
  if (group.operation === V.GMAIL_MODIFY_THREAD_LABELS) {
    // Each conversation is a change of its own, and is edited on its own.
    group.mutations.forEach((mutation) => {
      V.gmailMutationGroupThreads([mutation]).forEach((thread) => list.appendChild(renderGmailThread(thread)));
      attach(list, mutation);
    });
  } else threads.forEach((thread) => list.appendChild(renderGmailThread(thread)));
  article.appendChild(list);
  if (group.operation !== V.GMAIL_MODIFY_THREAD_LABELS) attach(article, group.mutations[0]); // one note speaks for all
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

function renderContactOperation({ operation, mutation }, attach) {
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
    const block = h("div", "person-block");
    block.appendChild(h("div", "eyebrow", "Contact to create"));
    block.appendChild(dl(Object.keys(person).map((field) => [V.humanFieldName(field.replace(/[A-Z]/g, (c) => " " + c.toLowerCase())), V.contactFieldDisplayValue(person[field])])));
    node.appendChild(block);
  } else if (op === "delete_contact") {
    let person = V.asMap(operation.before);
    if (Object.keys(person).length === 0) person = V.personFromFlatOperation(operation);
    const block = renderContactPersonBlock("Contact to delete", person);
    if (block) node.appendChild(block);
  }
  const raw = details("Raw contact operation", "raw");
  raw.appendChild(pre(operation));
  node.appendChild(raw);
  attach(node, mutation);
  return node;
}

function renderContactGroup(group, attach) {
  const operations = V.contactMutationGroupOperations(group.mutations);
  const article = h("article", "mut contacts");
  article.appendChild(mutationHead("Contacts", V.contactMutationGroupTitle(operations.length), V.gmailMutationGroupStatus(group.status, group.mutations.length)));
  article.appendChild(h("p", "mmeta m", "contacts.batch_mutation for " + group.account));
  appendGroupErrors(article, group);
  const list = h("div", "contact-ops");
  operations.forEach((view) => list.appendChild(renderContactOperation(view, attach)));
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
  const operation = V.calendarOperation(mutation);
  const stored = V.asMap(V.asMap(mutation.preview).calendar_copy);
  const deletion = operation === "delete";
  const preview = V.asMap(V.asMap(mutation.preview).event);
  const event = deletion ? stored : preview;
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
  body.appendChild(h("h3", "cal-title", V.calendarTitle(mutation, event, operation, verb)));
  if (V.trimStr(mutation.reason)) body.appendChild(h("p", "mreason", mutation.reason.trim()));
  if (mutation.error) body.appendChild(h("p", "bad", mutation.error));

  if (deletion) {
    const age = stored.synced_at ? "synced " + formatWhen(stored.synced_at) : "sync time unknown";
    const source = "PDW’s stored copy · " + age;
    const scope = stored.occurrence ? " · One occurrence" : V.stringSlice(stored.recurrence).length ? " · Entire series" : "";
    const note = stored.state === "found" ? source + scope
      : stored.state === "cancelled" ? source + " · Already cancelled."
      : stored.state === "missing" ? "Event not found in PDW’s stored calendar."
      : "Could not load PDW’s stored copy of this event.";
    body.appendChild(h("p", stored.state === "found" ? "note" : "warn", note));
  }
  const when = V.calendarWhen(event);
  if (deletion && stored.state === "found" && !when) body.appendChild(h("p", "warn", "Time unavailable."));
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
  const rrules = V.stringSliceForList(event.recurrence);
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

  const attendees = V.calendarAttendees(event.attendees);
  if (deletion && stored.state === "found") {
    if (stored.attendeesOmitted) body.appendChild(h("p", "warn", "The stored guest list is incomplete."));
    else if (!attendees.length) body.appendChild(h("p", "note", "No guests listed."));
  }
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
  if (deletion && stored.state !== "cancelled") {
    const warn = h("div", "cal-sect cal-delete");
    warn.appendChild(h("strong", "", "This event will be cancelled. "));
    warn.appendChild(document.createTextNode(V.deleteNotificationSentence(sendUpdates)));
    body.appendChild(warn);
  }
  if (eventID || etag) {
    const tech = details("Technical details", "raw");
    tech.open = true; // which event it is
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
  if (mutation.error) article.appendChild(h("p", "bad", mutation.error));
  article.appendChild(dl([["Title", note.name], ["Folder", note.folder], ["Note", note.noteId], ["Changes", note.changes.join(", ")]]));
  if (note.body) article.appendChild(pre(note.body));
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
  if (mutation.error) article.appendChild(h("p", "bad", mutation.error));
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

export function renderSlackMarkRead(request, change, suppliedView) {
  const mutation = V.withOwnError(request, change); // a batch draws its rows without renderMutationItem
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
  if (mutation.error) node.open = true; // the body is where a failure is told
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
    pairs.push(...view.visibility);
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

// A page that lists the files beside its decision (actions.listsFiles) has no
// second link on the card.
function pdfRow(mutation, actions) {
  if (actions && actions.listsFiles) return null;
  const pdfURL = V.printDocumentPDFLink(mutation);
  if (!pdfURL) return null;
  const row = h("div", "mactions");
  const link = h("a", "b", "Open PDF ↗");
  link.href = pdfURL;
  link.target = "_blank";
  link.rel = "noopener noreferrer";
  row.appendChild(link);
  return row;
}

// A card that says a device change as pairs, with everything stored below them.
function renderDevice(mutation, actions, service, pairs, preview) {
  const article = h("article", "mut generic");
  article.appendChild(mutationHead(service, mutation.title || mutation.operation, mutation.status));
  article.appendChild(h("p", "mmeta m", mutation.operation + " for " + mutation.account));
  if (mutation.reason) article.appendChild(h("p", "mreason", mutation.reason));
  if (mutation.error) article.appendChild(h("p", "bad", mutation.error));
  article.appendChild(dl(pairs));
  V.stringSlice(preview.warnings).forEach((warning) => article.appendChild(h("p", "warn", warning)));
  if (V.str(preview.effect)) article.appendChild(h("p", "m", preview.effect));
  const pdf = pdfRow(mutation, actions);
  if (pdf) article.appendChild(pdf);
  const raw = details("Everything stored", "raw");
  raw.appendChild(pre({ payload: mutation.payload || {}, preview: mutation.preview || {} }));
  article.appendChild(raw);
  return article;
}

const SIDES = { "one-sided": "One-sided", "two-sided-long-edge": "Two-sided, long edge", "two-sided-short-edge": "Two-sided, short edge" };

function renderPrintDocument(mutation, actions) {
  const doc = V.asMap(V.asMap(mutation.preview).print_document);
  if (!Object.keys(doc).length) return renderGeneric(mutation, actions);
  return renderDevice(mutation, actions, "Printer", [
    ["File", V.str(doc.filename)], ["Pages", V.str(doc.page_count)], ["Copies", V.str(doc.copies)],
    ["Sides", SIDES[doc.sides] || V.str(doc.sides)], ["Sheets of paper", V.str(doc.sheets)], ["Paper", V.str(doc.paper)], ["Printer", V.str(doc.printer)],
  ], doc);
}

const HOLDS = { temporary: "Until the next scheduled period", permanent: "Until something changes it" };

function renderThermostat(mutation, actions) {
  const preview = V.asMap(V.asMap(mutation.preview).thermostat);
  if (!Object.keys(preview).length) return renderGeneric(mutation, actions);
  const now = V.asMap(preview.current);
  const degrees = (value) => (V.str(value) ? V.str(value) + "°" : "");
  const change = (to, from) => (degrees(to) ? degrees(to) + (degrees(from) ? " (now " + degrees(from) + ")" : "") : "");
  return renderDevice(mutation, actions, "Thermostat", [
    ["Thermostat", V.str(now.name) || V.str(preview.device_id)],
    ["Heat to", change(preview.heat_setpoint, now.heat_setpoint)], ["Cool to", change(preview.cool_setpoint, now.cool_setpoint)],
    ["Hold", HOLDS[preview.hold] || V.str(preview.hold)], ["Indoors now", degrees(now.indoor_temperature)], ["Mode", V.str(now.system_mode)],
  ], preview);
}

const ROLES = { reader: "Can view", commenter: "Can comment", writer: "Can edit" };

// Drawn from the payload, so it is what will run; the preview adds the names of
// what the payload has by id.
function renderDrive(mutation, actions) {
  const change = V.asMap(mutation.payload), names = V.asMap(V.asMap(mutation.preview).google_drive);
  const role = (value) => ROLES[value] || V.str(value);
  const who = (share) => V.str(share.email_address) || V.str(share.domain) || (share.permission_type === "anyone" ? "Anyone with the link" : "");
  const emailed = (share) => (share.send_notification_email === undefined ? "" : share.send_notification_email ? "Gets an email" : "Gets no email");
  return renderDevice(mutation, actions, "Google Drive", [
    ["Name", V.str(change.name)], ["In folder", V.str(names.parent_id_name) || V.str(change.parent_id)], ["File", V.str(names.file_id_name) || V.str(change.file_id)],
    ["Kind of file", V.str(change.mime_type)], ["Bytes", V.str(change.size_bytes)], ["Shared with", who(change)],
    ["Access", role(change.role)], ["Access now", role(change.expected_role)], ["Notice", emailed(change)],
    ...V.mapSlice(change.initial_permissions).map((share) => ["Shared with", [who(share), role(share.role), emailed(share)].filter(Boolean).join(" · ")]),
  ], names);
}

export function renderGeneric(mutation, actions = {}) {
  const article = h("article", "mut generic");
  article.appendChild(mutationHead(mutation.provider || "mutation", mutation.title || mutation.operation || "mutation", mutation.status));
  article.appendChild(h("p", "mmeta m", [mutation.status, mutation.operation, "for", mutation.account].filter(Boolean).join(" ")));
  if (mutation.reason) article.appendChild(h("p", "mreason", mutation.reason));
  if (mutation.error) article.appendChild(h("p", "bad", mutation.error));
  const pdf = pdfRow(mutation, actions);
  if (pdf) article.appendChild(pdf);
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
  if (mutation.operation === "screen_timelapse.purge_moment") {
    const preview = V.asMap(V.asMap(mutation.preview).screen_timelapse_purge);
    return renderDevice(mutation, actions, "Screen capture", V.screenPurgeDetails(V.asMap(mutation.payload), preview), preview);
  }
  if (mutation.operation === "printer.print_document") return renderPrintDocument(mutation, actions);
  if (mutation.operation === "resideo.set_thermostat") return renderThermostat(mutation, actions);
  if (mutation.provider === "google_drive") return renderDrive(mutation, actions);
  return renderGeneric(mutation, actions);
}

// Why a pending change has no editor, said on its card.
export function renderEditNote(mutation) {
  const reason = V.str(V.asMap(mutation && mutation.edit).nothing);
  return reason ? h("p", "note edit-note", reason) : null;
}

// The button that opens a change's form, or null when it has none here. The
// form's code (mutation_editor.js) comes from actions.loadEditor on the first
// press: the change itself is drawn without it, so a form that is late or never
// comes takes nothing from what is being approved.
export function renderEditorOpener(request, mutation, actions = {}) {
  const edit = V.asMap(mutation.edit);
  if (!actions.saveEdit || edit.composer || !V.mapSlice(edit.fields).length) return null;
  const node = h("section", "edit-block");
  node._mutationId = mutation.id;
  const label = "Edit this change";
  let form = null, loading = null;
  const load = async () => {
    opener.textContent = "Opening the form…";
    problem.textContent = "";
    try {
      const editor = await actions.loadEditor();
      if (!opener.hidden) form = node.appendChild(editor.renderEditor(request, mutation, actions, opener)); // hidden: decided meanwhile
    } catch (err) {
      console.error(err);
      problem.textContent = "The form could not be loaded. The change is as shown above. Try again, or reload the page.";
    }
    opener.textContent = label;
    loading = null;
    if (actions.onLayoutChange) actions.onLayoutChange();
  };
  const opener = button(label, "edit-open", () => opener._open());
  opener._open = () => { if (form) form._open(); else loading = loading || load(); return loading; };
  const problem = h("div", "bad");
  problem.setAttribute("role", "alert");
  node.appendChild(opener);
  node.appendChild(problem);
  return node;
}

// Puts the forms that hold unsaved text back where a card was drawn again: its
// other changes are as they were.
export function keepForms(from, to, holds) {
  const blocks = (node) => [...node.querySelectorAll(".edit-block")];
  const held = new Map(blocks(from).filter((block) => holds(block._mutationId)).map((block) => [block._mutationId, block]));
  blocks(to).forEach((block) => { const kept = held.get(block._mutationId); if (kept) block.replaceWith(kept); });
}

// renderMutationItem draws one item of V.groupMutations.
export function renderMutationItem(request, item, actions = {}) {
  // A waiting change gets its form, or why it has none.
  const attach = (node, mutation) => {
    const block = request.status === "pending_review" && (renderEditorOpener(request, mutation, actions) || renderEditNote(mutation));
    if (block) node.appendChild(block);
  };
  const group = item.mutations && { ...item, mutations: item.mutations.map((m) => V.withOwnError(request, m)) };
  if (item.kind === "gmail") return renderGmailGroup(group, attach);
  if (item.kind === "contact") return renderContactGroup(group, attach);
  const card = renderMutation(request, V.withOwnError(request, item.mutation), actions);
  if (request.status === "pending_review" && card.tagName === "DETAILS") card.open = true; // what is decided is in sight
  attach(card, item.mutation);
  return card;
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
