// The mutation-review view: the request list at /mutation-review and one
// request's detail at /mutation-review/requests/<id>. It is the SPA twin of
// the old server-rendered review UI (app/internal/mutations/ui.go), over the
// same JSON API the iOS app uses. Every pure decision lives in
// mutation_view.js; this file only builds DOM and talks to the API.
import { mutations } from "./api.js";
import { h, clear, frag, button, link, confirmDialog, formatWhen, fmtFull } from "./ui.js";
import * as V from "./mutation_view.js";
import { errorText, pill } from "./mutation_messages.js";
import { renderSlackMarkRead, renderContext, renderEditNote, renderMutationItem, keepForms } from "./mutation_cards.js";
import { RequestCache } from "./request_cache.js";
import { approvalTokenBadge } from "./approval_token_link.js";

const LIST_PATH = "/mutation-review";
export function requestPath(id) { return LIST_PATH + "/requests/" + encodeURIComponent(id); }

// What the API last said, so a page paints before it fetches; a decision
// invalidates it because the next read must show the request's new status.
export const cache = new RequestCache();
function mutationsChanged() { cache.invalidate(); document.dispatchEvent(new CustomEvent("pdw:mutations-changed")); }

// --- shared bits ---------------------------------------------------------------

// A request a temporary approval token approved says so, with a link to the
// token, so a delegated approval never reads like Zach's own or a policy's.
export function approvalTokenBadgeNode(request) {
  const badge = approvalTokenBadge(request);
  if (!badge) return null;
  const node = link(badge.href, badge.label, "policy-badge policy-warn approval-token-badge");
  node.title = "approved_by approval-token:" + badge.id;
  return node;
}

export function policyBadgeNode(request) {
  const badge = V.policyBadge(request);
  if (!badge) return null;
  const node = h("span", "policy-badge policy-" + badge.tone, badge.label);
  if (badge.reasons.length) node.title = badge.reasons.join("\n");
  return node;
}

// --- the two pages -----------------------------------------------------------------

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
  const errorNode = h("span", "bad decision-error", actions.held.problem);
  if (request.status === "pending_review") {
    const count = V.requestApproveCount(request);
    const copy = h("div", "decision-copy");
    copy.appendChild(h("strong", "", "Ready to decide"));
    copy.appendChild(h("span", "", count + " reviewed action" + V.plural(count)));
    dock.appendChild(copy);
    const controls = h("div", "decision-controls");
    const approveBtn = button("Approve " + count, "ok", async () => {
      const pendingSaves = actions.pendingSaves();
      // A change that is judged again as it is saved (editSpec.Judged) is approved
      // with a press of its own, once its new verdict is on the page.
      const judged = actions.savesAreJudged();
      const prompt = pendingSaves.length
        ? "Save edits and approve? " + count + " mutation" + V.plural(count) + " will run upstream."
        : "Approve? " + count + " mutation" + V.plural(count) + " will run upstream.";
      if (!judged && !confirmDialog(prompt)) return;
      errorNode.textContent = "";
      actions.held.problem = "";
      let saved = 0;
      try {
        for (const saveFn of pendingSaves) { await saveFn(); saved += 1; }
        if (judged) {
          actions.held.problem = "Saved, and judged again. Read the new verdict, then approve.";
          actions.reload();
          return;
        }
        await mutations.approve(request.id, actions.held.revision);
        mutationsChanged();
        actions.reload();
      } catch (err) {
        if (actions.changedElsewhere(err)) return;
        errorNode.textContent = errorText(err);
        // What was saved is drawn as saved; the rest keeps its text.
        if (saved) { actions.held.problem = errorText(err); actions.reload(); }
      }
    });
    dock._updateApproveLabel = (dirtyCount) => {
      approveBtn.textContent = dirtyCount && actions.savesAreJudged() ? "Save & judge again" : (dirtyCount > 0 ? "Save & Approve " : "Approve ") + count;
    };
    dock._updateApproveLabel(actions.pendingSaves().length);
    const page = V.mutationPageView(request);
    if (page.pages > 1) copy.appendChild(h("span", "bad unseen", "This page shows " + page.from + "–" + page.to + " of " + page.total + ". Approve covers all of them."));
    controls.appendChild(approveBtn);
    const reason = h("input"); reason.placeholder = "denial reason (optional)"; reason.className = "reason";
    controls.appendChild(reason);
    controls.appendChild(button("Deny", "danger", async () => {
      errorNode.textContent = "";
      try { await mutations.reject(request.id, reason.value.trim()); actions.held.drop(); mutationsChanged(); actions.reload(); } catch (err) { errorNode.textContent = errorText(err); }
    }));
    dock.appendChild(controls);
  } else if (V.staleClaimCount(request) > 0) {
    const count = V.staleClaimCount(request);
    const copy = h("div", "decision-copy");
    copy.appendChild(h("strong", "", "Outcome unknown"));
    copy.appendChild(h("span", "", count + " action" + V.plural(count) + " started over 15 minutes ago and never reported back. It may have been sent or applied, so check the account."));
    dock.appendChild(copy);
    const controls = h("div", "decision-controls");
    controls.appendChild(button("Close", "", async () => {
      if (!confirmDialog("Close as outcome unknown? This only records it: nothing is sent or tried again.")) return;
      errorNode.textContent = "";
      try { await mutations.closeUnknown(request.id); mutationsChanged(); actions.reload(); } catch (err) { errorNode.textContent = errorText(err); }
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
  const note = renderEditNote(group.items[0].mutation);
  if (note) node.appendChild(note);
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

// What is typed on a request's page and not saved. It outlives a repaint: a
// save of another change or a sign-in that ended redraws the page around the
// same editors. It holds the revision the reviewer has read, too, which moves
// only with their own edits while text is held, so PDW refuses to save or
// approve over a change they have not seen.
class HeldEdits {
  constructor(key) { this.key = key; this.drop(); }
  drop() {
    this.revision = 0;
    this.problem = "";            // why the last approval did not go through
    this.request = null;          // as last drawn
    this.unsaved = new Set();     // "<mutation>/<variant>" with unsaved text
    this.saves = new Map();       // mutation id -> save, for Save & Approve
    this.cards = new Map();       // mutation id -> its card, as drawn
  }
  has(mutationId) { return [...this.unsaved].some((key) => key.startsWith(mutationId + "/")); }
  forget(mutationId) {
    [...this.unsaved].forEach((key) => { if (key.startsWith(mutationId + "/")) this.unsaved.delete(key); });
    this.saves.delete(mutationId);
  }
  // Whether request is not what the unsaved text was typed over.
  isBehind(request) { return this.unsaved.size > 0 && (request.status !== "pending_review" || request.revision !== this.revision); }
}
let held = new HeldEdits("");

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
  const key = id + ":" + query.offset;
  if (held.key !== key) held = new HeldEdits(key);
  const cached = held.unsaved.size ? held.request : (peeked && cachedOffset === query.offset ? peeked : null);
  let drawn = false;
  if (cached) drawn = paint(cached, true); else clear(root).appendChild(h("p", "m", "loading…"));
  function paint(shown, refreshing) {
    try {
      paintDetail(root, ctx, shown, actions, refreshing);
      return true;
    } catch (err) {
      console.error(err);
      clear(root).appendChild(frag(
        link(LIST_PATH, "← All requests", "back"),
        h("p", "bad", "This request could not be shown in full, so it cannot be decided here: " + errorText(err)),
      ));
      return false;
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
  if (!alive()) return;
  cache.remember(request);
  if (held.isBehind(request)) { actions.showBehind(request.status); return; }
  // Drawing the same again would close what the reader has opened meanwhile.
  if (drawn && JSON.stringify(request) === JSON.stringify(cached)) showStats(ctx, request, false);
  else paint(request, false);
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

function showStats(ctx, request, refreshing) {
  const total = V.requestMutationCount(request);
  ctx.setStats(total + " mutation" + V.plural(total) + " · " + V.requestListStatus(request) + (refreshing ? " · refreshing…" : ""));
}

function paintDetail(root, ctx, request, actions, refreshing) {
  const list = Array.isArray(request.mutations) ? request.mutations : [];
  const total = V.requestMutationCount(request);
  showStats(ctx, request, refreshing);
  if (!held.unsaved.size) held.revision = request.revision;
  held.request = request;
  const mine = held;
  let decision = null;
  // Says that PDW has the request differently now. What is typed stays, to copy.
  const bar = h("div", "conflict-bar");
  bar.setAttribute("role", "alert");
  bar.hidden = true;
  mine.page = actions; // an editor kept from an earlier drawing acts on the page on show
  actions.showBehind = (status, refused) => {
    const decided = status && status !== "pending_review";
    clear(bar).appendChild(h("span", "", (decided
      ? "This request is now " + status.replace(/_/g, " ") + ": it was decided elsewhere."
      : "This request was changed elsewhere" + (refused ? ", so nothing was sent." : ".")) +
      (mine.unsaved.size ? " What you typed is still here: copy what you need before you reload." : "")));
    bar.appendChild(button(mine.unsaved.size ? "Drop my text and reload" : "Reload latest", "", () => { mine.drop(); cache.invalidate(); actions.reload(); }));
    bar.hidden = false;
  };
  const pageActions = {
    ...actions,
    compact: false,
    held: mine,
    reload: () => mine.page.reload(),
    loadAttachment: mutations.emailAttachment,
    loadThreadMessage: mutations.threadMessage,
    loadEditor: () => import("./mutation_editor.js"),
    // Whether err is PDW refusing because the request is not as shown.
    changedElsewhere(err) {
      const body = (err && err.body) || {};
      if (!body.conflict) return false;
      mine.page.showBehind(body.status, true);
      return true;
    },
    async saveEdit(requestId, mutationId, fields) {
      let saved;
      try { saved = await mutations.edit(requestId, mutationId, fields, mine.revision, V.mutationPageQuery(V.mutationPageFromSearch(location.search))); } catch (err) {
        pageActions.changedElsewhere(err);
        throw err;
      }
      // An edit raises the revision by one; more is someone else's change too.
      if (saved.revision > mine.revision) mine.revision += 1;
      mine.forget(mutationId);
      mutationsChanged();
      if (saved.request && saved.revision === mine.revision) mine.request = cache.remember(saved.request);
      return saved;
    },
    async removeMutation(requestId, mutationId) {
      let updated;
      try { updated = await mutations.leaveOut(requestId, mutationId, true, mine.revision); } catch (err) {
        pageActions.changedElsewhere(err);
        throw err;
      }
      mine.revision += 1;
      mine.forget(mutationId);
      mutationsChanged();
      return updated.mutation;
    },
    setPendingSave(mutationId, fn) {
      if (fn) mine.saves.set(mutationId, fn);
      else mine.saves.delete(mutationId);
      mine.onSaves();
    },
    setUnsaved(key, dirty) {
      if (dirty) mine.unsaved.add(key);
      else mine.unsaved.delete(key);
    },
    pendingSaves() {
      return [...mine.saves.values()];
    },
    savesAreJudged: () => list.some((mutation) => mine.saves.has(mutation.id) && V.asMap(mutation.edit).judged),
  };
  // An editor kept from an earlier drawing tells the decision on show now.
  mine.onSaves = () => { if (decision && decision._updateApproveLabel) decision._updateApproveLabel(mine.saves.size); };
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
    for (const item of V.groupMutations(list)) {
      const id = item.mutation ? item.mutation.id : "";
      const card = id && mine.has(id) && mine.cards.get(id) || renderMutationItem(request, item, pageActions);
      if (id) mine.cards.set(id, card);
      // Changes drawn together: a form that holds text goes back beside its own.
      for (const mutation of item.mutations || []) {
        const old = mine.has(mutation.id) && mine.cards.get(mutation.id);
        if (old) keepForms(old, card, (held) => held === mutation.id);
        mine.cards.set(mutation.id, card);
      }
      sect.appendChild(card);
    }
    content.appendChild(sect);
  }
  content.appendChild(frag(renderPager(request)));
  const header = renderRequestHeader(request);
  decision = renderDecisionDock(request, pageActions);
  clear(root).appendChild(frag(link(LIST_PATH, "← All requests", "back"), header, decision, bar, content));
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
    // The list is asked for while its code is on the way.
    const asked = mutations.list({ limit: 200 });
    asked.catch(() => { /* the list reports it */ });
    return import("./request_list.js").then((list) => { if (alive()) return list.renderList(root, ctx, alive, asked); }).catch(() => {
      if (alive()) clear(root).appendChild(h("p", "bad", "Could not load the request list. Reload to try again."));
    });
  }
  return {
    ready: render(ctx.params, ctx.ahead),
    update(params) { render(params); },
    cleanup() { generation += 1; },
  };
}
