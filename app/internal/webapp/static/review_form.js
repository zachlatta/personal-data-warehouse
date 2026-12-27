// A mutation request as one form: its changes, each editable in place, then
// Approve and Reject with their confirmation. Two pages show it and differ only
// in how they reach PDW (host below): the inline review page an MCP App frames
// (mutations/review_inline.html) and the card page a chat frames
// (review_card.js). Text a reviewer has typed is never dropped by the form
// itself: a change or a decision made elsewhere leaves it on the page to copy.
import * as V from "./mutation_view.js";
import { keepForms, renderContext, renderMutationItem } from "./mutation_cards.js";

function el(tag, attrs, text) {
  const node = document.createElement(tag);
  for (const k in attrs || {}) {
    if (k === "className") node.className = attrs[k]; else node.setAttribute(k, attrs[k]);
  }
  if (text) node.textContent = text;
  return node;
}

function empty(node) { while (node.firstChild) node.removeChild(node.firstChild); }

function hideButtonRows(node) {
  if (!node) return;
  if (/(^| )(cactions|edit-open|leave-out)( |$)/.test(node.className)) { node.hidden = true; return; }
  for (let i = 0; i < node.children.length; i++) hideButtonRows(node.children[i]);
}

// The button that leaves one change of a request out, or puts it back.
function leaveOut(mutation, setLeftOut) {
  const out = mutation.status === "removed"; // V.groupMutations
  const subjects = V.isGmailThreadMutation(mutation) ? V.gmailMutationGroupThreads([mutation]).map((thread) => V.str(thread.subject) || V.str(thread.thread_id)).join(", ") : "";
  const btn = el("button", { type: "button", "aria-label": (out ? "Put back " : "Leave out ") + (subjects || mutation.title || mutation.operation) }, out ? "Put back" : "Leave out");
  btn._changes = mutation.id;
  btn._leaves = !out;
  btn.addEventListener("click", () => setLeftOut(mutation.id, !out));
  const row = el("div", { className: "leave-out" });
  row.appendChild(btn);
  return row;
}

// Puts that button on each change of item, which node draws: beside its
// conversations, on its contacts, or on the card of a change drawn alone.
function placeLeaveOut(node, item, setLeftOut) {
  if (item.mutation) { node.appendChild(leaveOut(item.mutation, setLeftOut)); return; }
  const gmail = item.kind === "gmail";
  const drawn = [...node.querySelectorAll(gmail ? "details.gthread" : ".contact-op")];
  const parts = gmail ? V.gmailMutationGroupThreads : V.contactMutationGroupOperations;
  item.mutations.forEach((mutation) => {
    const own = drawn.splice(0, parts([mutation]).length);
    if (!own.length) return;
    const control = leaveOut(mutation, setLeftOut);
    if (!gmail) { own[own.length - 1].appendChild(control); return; }
    const row = el("div", { className: "leave-row" });
    const threads = el("div", { className: "gthreads" });
    own[0].parentNode.insertBefore(row, own[0]);
    own.forEach((thread) => threads.appendChild(thread));
    row.appendChild(threads);
    row.appendChild(control);
  });
}

function leaveButtons(node) {
  if (node._changes) return [node];
  return Array.from(node.children).flatMap(leaveButtons);
}

// A message is drawn compact, without its own heading, so the account it goes
// out from is said here.
function renderItem(request, item, actions) {
  const node = renderMutationItem(request, item, actions);
  const m = item.mutation;
  if (m && m.account && /(^| )compact( |$)/.test(node.className)) {
    const line = el("p", { className: "mmeta m" }, m.operation + " for " + m.account);
    node.insertBefore(line, node.firstChild);
  }
  // A request of one change has nothing to leave out.
  if (actions.setLeftOut && request.status === "pending_review" && V.requestMutationCount(request) > 1) placeLeaveOut(node, item, actions.setLeftOut);
  return node;
}

// page: { requestId, title, status, revision, mutations (their number), pending,
//   request }, kept up to date by the form; and unread, what unread() said of
//   the form that this one takes the place of (optional).
// host:
//   tell(state, extra)   what just happened: ready, editing, confirming, edited,
//                        decided, resized
//   edit(mutationId, fields, offset), decide(action, reason)
//                        send to PDW; the answer is { status, revision, request },
//                        and an error may carry conflict and requestStatus. offset
//                        is where the page to answer with starts.
//   leaveOut(mutationId, out)
//                        leave a change out of the request, or put it back; the
//                        answer is { mutation, revision, pending_mutation_count }
//   page(offset)         read the page of changes that starts there; the same answer
//   reload()             show the request as PDW has it now, from offset() on
//   engaged()            someone started typing or confirming (optional)
//   appendDocuments(node), actions, editButton (all optional)
export function createReviewForm(box, page, host) {
  const items = (request) => V.groupMutations((request && request.mutations) || []);
  const engaged = host.engaged || (() => {});
  const unsaved = new Set();      // composers holding text that is not saved
  const pendingSaves = new Map(); // mutation id -> save, for Save & Approve
  let currentAction = "";         // "approve" or "reject" while asking to confirm
  let sending = false;
  let reloadWhenIdle = false;     // what is shown is behind PDW
  let ui = {};
  let toldBusy = false;
  // The pages of changes on the page: the one on show, and each other that holds
  // text that is not saved, or a new verdict not seen, kept as it is. offset -> { offset, request, list, messages }.
  const views = new Map();
  let view = null;
  // Changes PDW has judged again (editSpec.Judged) since they were last on show.
  // While there is one, or an edit that will make one, nothing is approved. Each
  // is kept with the offset of its page, and outlives a reload: id -> offset.
  const unread = new Map(page.unread || []);
  const isJudged = (v, id) => (v.request.mutations || []).some((m) => m.id === id && V.asMap(m.edit).judged);
  const judgedEdits = () => [...pendingSaves.keys()].some((id) => [...views.values()].some((v) => isJudged(v, id)));
  const mustLook = () => judgedEdits() || unread.size > 0;
  const read = (v) => { [...unread].forEach(([id, at]) => { if (at === v.offset) unread.delete(id); }); };

  const offsetOf = (request) => Number(V.asMap(request && request.mutations_page).offset) || 0;
  const offset = () => (view ? view.offset : offsetOf(page.request));
  const holds = (v, key) => (v.request.mutations || []).some((m) => key.startsWith(m.id + "/"));
  const viewOf = (mutationId) => [...views.values()].find((v) => holds(v, mutationId + "/"));
  const hasUnsaved = (v) => [...unsaved].some((key) => holds(v, key)) || [...pendingSaves.keys()].some((id) => holds(v, id + "/"));

  // --- what a reload would lose ---
  function hasText() { return unsaved.size > 0 || !!(ui.reason && ui.reason.value.trim()); }
  function isBusy() {
    const active = document.activeElement;
    return sending || currentAction !== "" || hasText() || unread.size > 0 ||
      !!(active && (active.isContentEditable || active.tagName === "INPUT" || active.tagName === "TEXTAREA"));
  }
  function tell(state, extra) {
    toldBusy = isBusy();
    host.tell(state, extra);
  }
  function setUnsaved(key, dirty) {
    if (dirty) { engaged(); unsaved.add(key); } else unsaved.delete(key);
    if (isBusy() !== toldBusy) tell("editing");
  }
  // Catches up once a reload loses nothing.
  function settle() {
    if (reloadWhenIdle && page.pending && !isBusy()) host.reload();
  }

  // --- sending ---
  // Nothing on the page can be touched meanwhile: what was typed during a save
  // would not be in it.
  function send(what) {
    sending = true;
    box.inert = true;
    return what().then((body) => { sending = false; box.inert = false; return body; }, (err) => {
      sending = false;
      box.inert = false;
      throw err;
    });
  }

  function saveEdit(mutationId, fields) {
    const at = viewOf(mutationId);
    return send(() => host.edit(mutationId, fields, at.offset)).then((body) => {
      // An edit raises the revision by one. A higher one means someone else
      // changed the request too, and that has not been seen here: keep the
      // revision this edit made, which PDW will not approve.
      const mine = !(body.revision > page.revision + 1);
      if (body.revision > page.revision) page.revision = mine ? body.revision : page.revision + 1;
      reloadWhenIdle = !mine || !body.request;
      // This editor now edits what was saved; the others keep what is typed in them.
      if (!reloadWhenIdle) {
        at.request = body.request;
        if (at === view) page.request = body.request;
        if (isJudged(at, mutationId)) unread.set(mutationId, at.offset);
        replaceMessage(at, mutationId, fields);
      }
      return body;
    }).catch((err) => {
      // The composer shows any other error itself, beside the text.
      if (err.conflict || err.requestStatus) explain(err);
      throw err;
    });
  }

  // Moves what was just said from beside Approve to the change it is about: on
  // a long card the two are far apart.
  function sayAt(mutationId) {
    const pressed = [...views.values()].flatMap((v) => leaveButtons(v.list)).find((btn) => btn._changes === mutationId);
    if (pressed && !ui.notice.hidden) pressed.parentNode.parentNode.appendChild(ui.notice);
  }

  // Takes one change out of what Approve runs, or puts it back.
  function setLeftOut(mutationId, out) {
    if (sending) return;
    if ([...unsaved].some((key) => key.startsWith(mutationId + "/"))) {
      notice("Save or revert what you typed in this change before you leave it out.", "error");
      sayAt(mutationId);
      return;
    }
    engaged();
    askToConfirm("");
    const at = viewOf(mutationId);
    send(() => host.leaveOut(mutationId, out)).then((body) => {
      // As for an edit: a revision raised by more than this is someone else's
      // change too, and PDW will not approve the one kept here.
      page.revision += 1;
      reloadWhenIdle = body.revision !== page.revision;
      const rows = at.request.mutations;
      rows[rows.findIndex((m) => m.id === mutationId)] = body.mutation;
      const runs = body.pending_mutation_count ?? V.requestApproveCount(page.request) + (out ? -1 : 1);
      views.forEach((v) => { v.request.pending_mutation_count = runs; });
      redraw(at, mutationId);
      const pressed = leaveButtons(at.list).find((btn) => btn._changes === mutationId);
      if (pressed) pressed.focus({ preventScroll: true });
      notice(out ? "Left out. It does not run." : "Put back. It runs when you approve.", "ok-msg");
      tell("edited", { revision: page.revision, status: page.status });
      settle();
    }).catch((err) => { explain(err); if (page.pending) sayAt(mutationId); });
  }

  const actions = {
    ...(host.actions || {}),
    ...(host.leaveOut ? { setLeftOut } : {}),
    compact: true,
    saveEdit: (requestId, mutationId, fields) => saveEdit(mutationId, fields),
    setPendingSave(mutationId, fn) {
      if (fn) pendingSaves.set(mutationId, fn);
      else pendingSaves.delete(mutationId);
      syncApproveLabels();
    },
    setUnsaved,
    reload() {
      read(view); // it was saved from its own form, on show
      syncApproveLabels();
      notice(unsaved.size ? "Saved changes. What you typed elsewhere on this card is still here, not saved." : "Saved changes.", "ok-msg");
      tell("edited", { revision: page.revision, status: page.status });
      settle();
    },
    onLayoutChange: () => host.tell("resized"),
  };

  // Draws a change again as saved. An email's other versions keep the composers
  // that hold unsaved text: only the saved version changed.
  function replaceMessage(at, mutationId, saved) {
    const old = at.messages.get(mutationId);
    const fresh = items(at.request).find((item) => item.mutation && item.mutation.id === mutationId);
    if (!old) redraw(at, mutationId);
    if (!old || !fresh) return;
    const kept = new Map();
    old.querySelectorAll("form.composer").forEach((form) => {
      if (saved.selected_variant_id && form._variantId !== saved.selected_variant_id && unsaved.has(mutationId + "/" + form._variantId)) kept.set(form._variantId, form);
    });
    [...unsaved].forEach((key) => { if (key.startsWith(mutationId + "/")) unsaved.delete(key); });
    pendingSaves.delete(mutationId);
    const node = renderItem(at.request, fresh, actions);
    node.querySelectorAll("form.composer").forEach((form) => {
      const typed = kept.get(form._variantId);
      if (!typed) return;
      form.parentNode.replaceChild(typed, form);
      typed._followDeliveryMode(saved.delivery_mode);
    });
    at.list.replaceChild(node, old);
    at.messages.set(mutationId, node);
    syncApproveLabels();
  }

  // Draws one change again, and those that are drawn with others: saved, it may
  // belong to another group.
  function redraw(at, mutationId) {
    unsaved.delete(mutationId + "/");
    pendingSaves.delete(mutationId);
    const nodes = items(at.request).map((item) => {
      if (item.mutation && item.mutation.id !== mutationId) return at.messages.get(item.mutation.id);
      const node = renderItem(at.request, item, actions);
      if (item.mutation) at.messages.set(mutationId, node);
      else keepForms(at.list, node, (id) => unsaved.has(id + "/"));
      return node;
    });
    at.list.replaceChildren(...nodes);
    syncApproveLabels();
  }

  // --- the page ---
  function notice(message, cls, buttonLabel, onClick) {
    if (!ui.notice) return;
    if (ui.notice.parentNode !== ui.home) ui.home.appendChild(ui.notice);
    empty(ui.notice);
    ui.notice.hidden = !message;
    if (!message) return;
    const line = el("div", { className: buttonLabel ? "conflict-bar" : (cls || "note") });
    line.appendChild(el("span", null, message));
    if (buttonLabel) {
      const btn = el("button", { type: "button" }, buttonLabel);
      btn.addEventListener("click", onClick);
      line.appendChild(btn);
    }
    ui.notice.appendChild(line);
    host.tell("resized");
  }

  // How many changes Approve runs is said beside it and on it, whatever part of
  // them is on show.
  function syncApproveLabels() {
    if (currentAction === "approve" && mustLook()) { askToConfirm(""); return; }
    const dirty = pendingSaves.size > 0;
    const total = page.mutations || 0;
    const runs = V.requestApproveCount(page.request || {});
    if (ui.approve) {
      ui.approve.textContent = judgedEdits() ? "Save & judge again" : unread.size ? "See the new verdict"
        : (dirty ? "Save & Approve" : "Approve") + (total > 1 ? " " + runs : "");
    }
    if (ui.confirm && currentAction === "approve") {
      const count = total <= 1 ? "" : runs === total ? " all " + total : " " + runs + " of " + total;
      ui.confirm.textContent = (dirty ? "Confirm save & approve" : "Confirm approve") + count + (total <= 1 || runs === 1 ? ": it runs" : ": they run");
    }
    if (ui.runs) {
      const out = total - runs;
      ui.runs.textContent = "Approving runs " + (total <= 1 ? "1 change." : !out ? "all " + total + " changes."
        : runs + " of " + total + " changes. " + out + (out === 1 ? " is left out and does not run." : " are left out and do not run."));
      // PDW keeps the last one in: a request that runs nothing is a rejected one.
      const last = total > 1 && runs === 1;
      if (last) ui.runs.textContent += " The last change cannot be left out. To run none of them, press Reject.";
      if (total > 1) views.forEach((v) => leaveButtons(v.list).forEach((btn) => { btn.disabled = last && btn._leaves; }));
      const kept = [...views.values()].filter((v) => v !== view && hasUnsaved(v)).map((v) => rangeOf(v.request));
      ui.kept.hidden = !kept.length;
      ui.kept.textContent = "Not saved yet: what you typed on " + kept.join(" and ") + ".";
    }
  }

  function askToConfirm(which) {
    if (which) engaged();
    currentAction = which;
    ui.actions.hidden = which !== "";
    ui.confirmRow.hidden = which === "";
    ui.reason.hidden = which !== "reject";
    ui.confirm.disabled = false;
    ui.cancel.disabled = false;
    ui.confirm.className = which;
    if (which === "reject") ui.confirm.textContent = "Confirm reject";
    syncApproveLabels();
  }

  function changedElsewhere() {
    notice("This request was changed elsewhere, so nothing was sent." +
      (hasText() ? " What you typed is still here: copy what you need before you reload." : ""),
      "", hasText() ? "Drop my text and reload" : "Reload latest", () => host.reload());
  }

  // What went wrong, with the page left as it is.
  function explain(err) {
    if (err.requestStatus && err.requestStatus !== "pending_review") decidedElsewhere(err.requestStatus);
    else if (err.conflict) changedElsewhere();
    else notice(err.message, "error");
  }

  // Someone decided on another surface. Typed text stays, to copy; nothing can
  // be saved or decided here any more.
  function decidedElsewhere(status) {
    if (!page.pending || sending) return;
    page.pending = false;
    page.status = status;
    const now = "This request is now " + String(status).replace(/_/g, " ") + ": it was decided elsewhere.";
    askToConfirm("");
    if (!hasText()) { renderDecided(now, "note"); return; }
    ui.actions.hidden = true;
    ui.reason.hidden = !ui.reason.value.trim();
    views.forEach((v) => hideButtonRows(v.list));
    notice(now + " Your text was not saved. It is still here to copy.", "", "Discard my text", () => renderDecided(now, "note"));
    tell("editing");
  }

  function renderHead() {
    unsaved.clear();
    pendingSaves.clear();
    if (!page.pending) unread.clear();
    currentAction = "";
    ui = {};
    views.clear();
    view = null;
    empty(box);
    const head = el("div", { className: "inline-head" });
    head.appendChild(el("strong", null, page.title || "Mutation request"));
    head.appendChild(el("span", { className: "note" }, page.mutations + " mutation(s) · " + String(page.status).replace(/_/g, " ")));
    box.appendChild(head);
    const request = page.request || {};
    if (request.reason) box.appendChild(el("p", { className: "mreason" }, request.reason));
    if (request.requested_by) box.appendChild(el("div", { className: "note" }, "Asked by " + request.requested_by));
    const context = renderContext(request.context);
    if (context) box.appendChild(context);
    if (request.error) box.appendChild(el("div", { className: "error" }, request.error));
  }

  function rangeOf(request) {
    const at = V.mutationPageView(request);
    return at.from + " to " + at.to;
  }

  // Previous, which changes are on show, next: nothing when they all are.
  function renderPager(container) {
    ui.pager = el("nav", { className: "inline-pager", "aria-label": "Pages of changes" });
    container.appendChild(ui.pager);
    syncPager();
  }

  function syncPager() {
    if (!ui.pager) return;
    empty(ui.pager);
    const at = V.mutationPageView(page.request || {});
    ui.pager.hidden = at.pages <= 1;
    if (at.pages <= 1) return;
    const size = Number(V.asMap(page.request.mutations_page).limit);
    const turn = (label, there, to) => {
      const btn = el("button", { type: "button" }, label);
      btn.disabled = !there;
      btn.addEventListener("click", () => turnTo(Math.max(0, to)));
      ui.pager.appendChild(btn);
    };
    turn("← Previous", at.prevPage, offset() - size);
    ui.pager.appendChild(el("span", { className: "pager-where" }, rangeOf(page.request) + " of " + at.total));
    turn("Next →", at.nextPage, offset() + size);
  }

  // Shows the page that starts at to: as it was left when it holds unsaved text,
  // or read from PDW. Pages of two versions of the request are never mixed.
  function turnTo(to, shown = () => {}) {
    if (sending) return;
    engaged();
    if (page.pending) askToConfirm("");
    if (views.has(to)) { show(views.get(to)); shown(); return; }
    notice("");
    send(() => host.page(to)).then((body) => {
      if (page.pending && body.status !== "pending_review") { decidedElsewhere(body.status); return; }
      if (page.pending && body.revision !== page.revision) {
        if (hasText()) changedElsewhere(); else host.reload();
        return;
      }
      if ((body.request.mutations || []).length) { show(drawView(body.request)); shown(); }
    }).catch((err) => notice("Could not show those changes: " + err.message, "error"));
  }

  function show(next) {
    const last = view;
    view = next;
    views.set(next.offset, next);
    page.request = next.request;
    next.list.hidden = false;
    read(next);
    if (last && last !== next) {
      if (hasUnsaved(last) || (last.request.mutations || []).some((m) => unread.has(m.id))) last.list.hidden = true;
      else { views.delete(last.offset); last.list.parentNode.removeChild(last.list); }
      next.list.scrollIntoView({ block: "start" });
    }
    syncPager();
    syncApproveLabels();
    host.tell("resized");
  }

  function renderDecided(message, cls, withMessages) {
    renderHead();
    if (withMessages) { renderMessages(); renderPager(box); }
    box.appendChild(el("div", { className: cls }, message));
    ui.notice = el("div", { role: "status" });
    ui.notice.hidden = true;
    ui.home = box;
    box.appendChild(ui.notice);
    if (host.appendDocuments) {
      const row = el("div", { className: "row" });
      host.appendDocuments(row);
      if (row.firstChild) box.appendChild(row);
    }
    tell("decided", { status: page.status });
  }

  // Draws a page of changes, out of sight.
  function drawView(request) {
    const drawn = { offset: offsetOf(request), request, list: el("div", { className: "inline-messages" }), messages: new Map() };
    items(request).forEach((item) => {
      const node = renderItem(request, item, actions);
      if (item.mutation) drawn.messages.set(item.mutation.id, node);
      drawn.list.appendChild(node);
    });
    drawn.list.hidden = true;
    ui.pages.appendChild(drawn.list);
    return drawn;
  }

  function renderMessages() {
    if (!items(page.request).length) return;
    ui.pages = el("div", { className: "inline-pages" });
    box.appendChild(ui.pages);
    show(drawView(page.request));
  }

  // The first thing on the page that can be typed in, when there is one.
  function firstEditor() {
    if (!view) return null;
    return [...view.list.querySelectorAll(".slack-compose-text, .editor, .edit-open, .edit-form input, .edit-form select, .edit-form textarea")]
      .find((node) => node.getClientRects().length > 0) || null;
  }

  function editable() {
    return ((page.request && page.request.mutations) || []).some((m) => V.mapSlice(V.asMap(m.edit).fields).length > 0);
  }

  function renderPending() {
    renderHead();
    renderMessages();
    // Everything that decides is together, so a page can keep it in view.
    const dock = el("div", { className: "inline-dock" });
    renderPager(dock);
    ui.runs = el("div", { className: "note inline-runs" });
    dock.appendChild(ui.runs);
    ui.kept = el("div", { className: "error" });
    dock.appendChild(ui.kept);

    ui.actions = el("div", { className: "row inline-actions" });
    ui.approve = el("button", { type: "button", className: "approve" }, "Approve");
    const reject = el("button", { type: "button", className: "reject" }, "Reject");
    ui.actions.appendChild(ui.approve);
    if (host.editButton && editable()) {
      const edit = el("button", { type: "button" }, "Edit");
      edit.addEventListener("click", async () => {
        let editor = firstEditor();
        if (editor && editor._open) { await editor._open(); editor = firstEditor(); }
        if (!editor || !page.pending || currentAction) return;
        editor.scrollIntoView({ block: "start" });
        editor.focus({ preventScroll: true });
      });
      ui.actions.appendChild(edit);
    }
    ui.actions.appendChild(reject);
    if (host.appendDocuments) host.appendDocuments(ui.actions);
    dock.appendChild(ui.actions);

    ui.reason = el("textarea", { className: "inline-reject-reason", placeholder: "Why reject? (optional; recorded on the request)", "aria-label": "Rejection reason" });
    ui.reason.hidden = true;
    dock.appendChild(ui.reason);

    ui.confirmRow = el("div", { className: "row inline-confirm" });
    ui.confirmRow.hidden = true;
    ui.confirm = el("button", { type: "button" });
    ui.cancel = el("button", { type: "button" }, "Cancel");
    ui.confirmRow.appendChild(ui.confirm);
    ui.confirmRow.appendChild(ui.cancel);
    dock.appendChild(ui.confirmRow);

    ui.notice = el("div", { role: "status" });
    ui.notice.hidden = true;
    ui.home = dock;
    dock.appendChild(ui.notice);
    box.appendChild(dock);
    syncApproveLabels();

    ui.approve.addEventListener("click", () => {
      if (mustLook()) { look(); return; }
      askToConfirm("approve");
      tell("confirming");
    });
    reject.addEventListener("click", () => { askToConfirm("reject"); tell("confirming"); });
    ui.cancel.addEventListener("click", () => {
      askToConfirm("");
      tell("ready", { status: page.status });
      settle();
    });
    ui.confirm.addEventListener("click", () => decide(currentAction));
    tell("ready", { status: page.status });
  }

  async function saveAll() {
    for (const [id, save] of [...pendingSaves]) {
      // What is wrong with it is said beside it, so it comes on show.
      try { await save(); } catch (err) { if (viewOf(id)) show(viewOf(id)); throw err; }
    }
  }

  // Saves what is typed, brings a change that was judged again on show, and stops
  // there: approving it is a press of its own.
  function look() {
    if (sending) return;
    notice("");
    saveAll().then(() => {
      if (!unread.size) return;
      const [id, to] = [...unread][0];
      turnTo(to, () => {
        const card = view.messages.get(id);
        if (card) card.scrollIntoView({ block: "start" });
        notice("Saved, and judged again. Read the new verdict, then approve.", "ok-msg");
        tell("edited", { revision: page.revision, status: page.status });
        settle();
      });
    }).catch((err) => { if (page.pending) explain(err); });
  }

  function decide(action) {
    if (action === "approve" && mustLook()) { askToConfirm(""); return; }
    ui.confirm.disabled = true;
    ui.cancel.disabled = true;
    const saves = action === "approve" && pendingSaves.size > 0;
    ui.confirm.textContent = action === "approve" ? (saves ? "Saving & approving…" : "Approving…") : "Rejecting…";
    notice("");
    (saves ? saveAll() : Promise.resolve()).then(() => send(() => host.decide(action, action === "reject" ? ui.reason.value.trim() : ""))).then((body) => {
      page.status = body.status || (action === "approve" ? "approved" : "rejected");
      if (typeof body.revision === "number" && body.revision > 0) page.revision = body.revision;
      if (page.request) {
        page.request.status = page.status;
        for (const mutation of page.request.mutations || []) {
          if (mutation.status === "pending_review") mutation.status = page.status;
        }
      }
      page.pending = false;
      renderDecided(action === "approve" ? "Approved. It runs shortly." : "Rejected.", "ok-msg", true);
    }).catch((err) => {
      if (!page.pending) return; // decided elsewhere, and said so
      askToConfirm("");
      explain(err);
      if (page.pending) tell("ready", { status: page.status });
    });
  }

  return {
    page,
    isBusy,
    hasText,
    isSending: () => sending,
    notice,
    decidedElsewhere,
    changedElsewhere,
    offset,
    unread: () => [...unread],
    behind() { reloadWhenIdle = true; },
    render(message) {
      if (page.pending) renderPending();
      else renderDecided(message || "This request is no longer waiting for review.", "note", true);
    },
  };
}
