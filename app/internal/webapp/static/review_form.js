// A mutation request as one form: its messages, each editable in place, then
// Approve and Reject with their confirmation. Two pages show it and differ only
// in how they reach PDW (host below): the inline review page an MCP App frames
// (mutations/review_inline.html) and the card page a chat frames
// (review_card.js). Text a reviewer has typed is never dropped by the form
// itself: a change or a decision made elsewhere leaves it on the page to copy.
import * as V from "./mutation_view.js";
import { isOutgoingMessageMutation, renderGmailEmail, renderSlackSendMessage, renderTextMessage } from "./mutation_messages.js";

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
  if (/(^| )cactions( |$)/.test(node.className)) { node.hidden = true; return; }
  for (let i = 0; i < node.children.length; i++) hideButtonRows(node.children[i]);
}

function outgoingItems(request) {
  const list = request && Array.isArray(request.mutations) ? request.mutations : [];
  return list.filter((m) => isOutgoingMessageMutation(m)).map((mutation) => ({ kind: "mutation", mutation }));
}

function renderMessage(request, item, actions) {
  const m = item.mutation;
  if (V.isGmailEmailMutation(m)) return renderGmailEmail(request, m, actions);
  if (V.isSlackSendMessageMutation(m)) return renderSlackSendMessage(request, m, actions);
  return renderTextMessage(request, m, actions);
}

// page: { requestId, title, status, revision, mutations (their number), pending,
//   request }, kept up to date by the form.
// host:
//   tell(state, extra)   what just happened: ready, editing, confirming, edited,
//                        decided, resized
//   edit(mutationId, endpoint, input), decide(action, reason)
//                        send to PDW; the answer is { status, revision, request },
//                        and an error may carry conflict and requestStatus
//   reload()             show the request as PDW has it now
//   engaged()            someone started typing or confirming (optional)
//   items(request), renderItem(request, item, actions)
//                        what to list and how (optional; the messages alone)
//   appendDocuments(node), actions, editButton (all optional)
export function createReviewForm(box, page, host) {
  const items = host.items || outgoingItems;
  const renderItem = host.renderItem || renderMessage;
  const engaged = host.engaged || (() => {});
  const unsaved = new Set();      // composers holding text that is not saved
  const pendingSaves = new Map(); // mutation id -> save, for Save & Approve
  let currentAction = "";         // "approve" or "reject" while asking to confirm
  let sending = false;
  let reloadWhenIdle = false;     // what is shown is behind PDW
  let ui = {};
  let toldBusy = false;

  // --- what a reload would lose ---
  function hasText() { return unsaved.size > 0 || !!(ui.reason && ui.reason.value.trim()); }
  function isBusy() {
    const active = document.activeElement;
    return sending || currentAction !== "" || hasText() ||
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

  function saveEdit(mutationId, endpoint, input) {
    return send(() => host.edit(mutationId, endpoint, input)).then((body) => {
      if (typeof body.revision === "number" && body.revision > 0) page.revision = body.revision;
      // This composer now edits what was saved; the others keep what is typed in them.
      if (body.request) {
        page.request = body.request;
        replaceMessage(mutationId, input);
        reloadWhenIdle = false;
      } else {
        reloadWhenIdle = true;
      }
      return body;
    }).catch((err) => {
      // The composer shows any other error itself, beside the text.
      if (err.conflict || err.requestStatus) explain(err);
      throw err;
    });
  }

  const actions = {
    ...(host.actions || {}),
    compact: true,
    saveEmail: (requestId, mutationId, input) => saveEdit(mutationId, "update-email", input),
    saveSlackMessage: (requestId, mutationId, input) => saveEdit(mutationId, "update-slack-message", input),
    saveTextMessage: (requestId, mutationId, input) => saveEdit(mutationId, "update-text-message", input),
    setPendingSave(mutationId, fn) {
      if (fn) pendingSaves.set(mutationId, fn);
      else pendingSaves.delete(mutationId);
      syncApproveLabels();
    },
    setUnsaved,
    reload() {
      notice(unsaved.size ? "Saved changes. What you typed elsewhere on this card is still here, not saved." : "Saved changes.", "ok-msg");
      tell("edited", { revision: page.revision, status: page.status });
      settle();
    },
    onLayoutChange: () => host.tell("resized"),
  };

  // Draws a message again as saved. An email's other versions keep the composers
  // that hold unsaved text: only the saved version changed.
  function replaceMessage(mutationId, saved) {
    const old = ui.messages && ui.messages.get(mutationId);
    const fresh = outgoingItems(page.request).find((item) => item.mutation.id === mutationId);
    if (!old || !fresh) return;
    const kept = new Map();
    old.querySelectorAll("form.composer").forEach((form) => {
      if (form._variantId !== saved.selected_variant_id && unsaved.has(mutationId + "/" + form._variantId)) kept.set(form._variantId, form);
    });
    [...unsaved].forEach((key) => { if (key.startsWith(mutationId + "/")) unsaved.delete(key); });
    pendingSaves.delete(mutationId);
    const node = renderItem(page.request, fresh, actions);
    node.querySelectorAll("form.composer").forEach((form) => {
      const typed = kept.get(form._variantId);
      if (!typed) return;
      form.parentNode.replaceChild(typed, form);
      typed._followDeliveryMode(saved.delivery_mode);
    });
    ui.list.replaceChild(node, old);
    ui.messages.set(mutationId, node);
    syncApproveLabels();
  }

  // --- the page ---
  function notice(message, cls, buttonLabel, onClick) {
    if (!ui.notice) return;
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

  function syncApproveLabels() {
    const dirty = pendingSaves.size > 0;
    if (ui.approve) ui.approve.textContent = dirty ? "Save & Approve" : "Approve";
    if (ui.confirm && currentAction === "approve") {
      ui.confirm.textContent = dirty ? "Confirm save & approve: it runs" : "Confirm approve: it runs";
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
    hideButtonRows(ui.list);
    notice(now + " Your text was not saved. It is still here to copy.", "", "Discard my text", () => renderDecided(now, "note"));
    tell("editing");
  }

  function renderHead() {
    unsaved.clear();
    pendingSaves.clear();
    currentAction = "";
    ui = {};
    empty(box);
    const head = el("div", { className: "inline-head" });
    head.appendChild(el("strong", null, page.title || "Mutation request"));
    head.appendChild(el("span", { className: "note" }, page.mutations + " mutation(s) · " + String(page.status).replace(/_/g, " ")));
    box.appendChild(head);
    if (host.appendIntro) host.appendIntro(box);
  }

  function renderDecided(message, cls, withMessages) {
    renderHead();
    if (withMessages) renderMessages();
    box.appendChild(el("div", { className: cls }, message));
    if (host.appendDocuments) {
      const row = el("div", { className: "row" });
      host.appendDocuments(row);
      if (row.firstChild) box.appendChild(row);
    }
    tell("decided", { status: page.status });
  }

  function renderMessages() {
    const list = items(page.request);
    if (!list.length) return;
    ui.list = el("div", { className: "inline-messages" });
    ui.messages = new Map();
    list.forEach((item) => {
      const node = renderItem(page.request, item, actions);
      if (item.mutation) ui.messages.set(item.mutation.id, node);
      ui.list.appendChild(node);
    });
    box.appendChild(ui.list);
  }

  // The first thing on the page that can be typed in, when there is one.
  function firstEditor() {
    if (!ui.list) return null;
    return [...ui.list.querySelectorAll(".slack-compose-text, .editor")].find((node) => node.getClientRects().length > 0) || null;
  }

  function renderPending() {
    renderHead();
    renderMessages();
    // Everything that decides is together, so a page can keep it in view.
    const dock = el("div", { className: "inline-dock" });

    ui.actions = el("div", { className: "row inline-actions" });
    ui.approve = el("button", { type: "button", className: "approve" }, "Approve");
    const reject = el("button", { type: "button", className: "reject" }, "Reject");
    ui.actions.appendChild(ui.approve);
    if (host.editButton && outgoingItems(page.request).length) {
      const edit = el("button", { type: "button" }, "Edit");
      edit.addEventListener("click", () => {
        const editor = firstEditor();
        if (!editor) return;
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
    dock.appendChild(ui.notice);
    box.appendChild(dock);

    ui.approve.addEventListener("click", () => { askToConfirm("approve"); tell("confirming"); });
    reject.addEventListener("click", () => { askToConfirm("reject"); tell("confirming"); });
    ui.cancel.addEventListener("click", () => {
      askToConfirm("");
      tell("ready", { status: page.status });
      settle();
    });
    ui.confirm.addEventListener("click", () => decide(currentAction));
    tell("ready", { status: page.status });
  }

  function decide(action) {
    ui.confirm.disabled = true;
    ui.cancel.disabled = true;
    const saves = action === "approve" ? [...pendingSaves.values()] : [];
    ui.confirm.textContent = action === "approve" ? (saves.length ? "Saving & approving…" : "Approving…") : "Rejecting…";
    notice("");
    let chain = Promise.resolve();
    saves.forEach((save) => { chain = chain.then(() => save()); });
    chain.then(() => send(() => host.decide(action, action === "reject" ? ui.reason.value.trim() : ""))).then((body) => {
      page.status = body.status || (action === "approve" ? "approved" : "rejected");
      if (typeof body.revision === "number" && body.revision > 0) page.revision = body.revision;
      if (page.request) page.request.status = page.status;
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
    behind() { reloadWhenIdle = true; },
    render(message) {
      if (page.pending) renderPending();
      else renderDecided(message || "This request is no longer waiting for review.", "note", true);
    },
  };
}
