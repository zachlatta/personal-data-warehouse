// The approval token review: the list at /approval-tokens and one token at
// /approval-tokens/<id>, under the Review tab beside mutation requests. An
// agent asks for a temporary, scoped approval token; Zach approves it
// (narrowing it as he likes), denies it, or revokes it later. It uses the
// SPA's unlocked bearer like every other view: no second password prompt.
// Every rule lives in approval_token_view.js; the summary-first form and
// collapsed narrowing drawer in approval_token_form.js are shared with the
// MCP App inline frame.
import { approvalTokens } from "./api.js";
import { h, clear, button, link, confirmDialog, formatWhen, fmtFull } from "./ui.js";
import * as T from "./approval_token_view.js";
import { renderApprovalForm } from "./approval_token_form.js";
import { errorText } from "./mutation_messages.js";

function changed() { document.dispatchEvent(new CustomEvent("pdw:approval-tokens-changed")); }

// --- the Review sub-nav, shared with mutations.js ------------------------------

// renderReviewSubnav is the Requests | Approval tokens bar inside Review;
// the tokens tab carries a count of requests waiting on Zach.
export function renderReviewSubnav(active) {
  const nav = h("nav", "review-subnav");
  const requests = link("/mutation-review", "Requests", active === "requests" ? "on" : "");
  const tokens = link(T.APPROVAL_TOKENS_PATH, "Approval tokens", active === "tokens" ? "on" : "");
  const badge = h("span", "count");
  badge.hidden = true;
  tokens.appendChild(badge);
  nav.appendChild(requests);
  nav.appendChild(tokens);
  approvalTokens.list({ statuses: ["pending"], limit: 100 }).then((list) => {
    const n = T.pendingCount(list);
    badge.textContent = String(n);
    badge.hidden = n === 0;
  }).catch(() => { /* the badge is best-effort */ });
  return nav;
}

function statusPill(token) {
  const status = T.effectiveStatus(token);
  return h("span", "mpill at-" + T.statusTone(status), status.replace(/_/g, " "));
}

function tokenBadges(token) {
  const wrap = h("div", "at-badges");
  if (T.tokenHasAutoApprove(token)) {
    const b = h("span", "at-badge at-badge-auto", "auto-approve");
    b.title = T.AUTO_APPROVE_SUMMARY;
    wrap.appendChild(b);
  }
  if (T.tokenHasHighRisk(token)) {
    const b = h("span", "at-badge at-badge-risk", "high-risk");
    b.title = T.HIGH_RISK_LABEL;
    wrap.appendChild(b);
  }
  return wrap.childNodes.length ? wrap : null;
}

// targetsNode lists who or what a side of a token reaches; null when it
// says nothing. Server lines (the list) or, with contact names, T.targetLines.
function targetsNode(lines) {
  if (!(lines || []).length) return null;
  const wrap = h("div", "at-targets");
  for (const line of lines) wrap.appendChild(h("div", line.kind === "any" ? "atf-any" : "", line.text));
  return wrap;
}

function when(at) {
  const node = h("span", "m", formatWhen(at));
  node.title = fmtFull(at);
  return node;
}

function usageNode(token) {
  const wrap = h("div", "at-usage");
  for (const line of T.usageProgress(token)) {
    const row = h("div", "at-usage-row");
    row.appendChild(h("span", "", line.text));
    if (line.max) {
      const bar = h("span", "at-bar");
      const fill = h("span", "at-bar-fill");
      fill.style.width = Math.round(line.ratio * 100) + "%";
      bar.appendChild(fill);
      row.appendChild(bar);
    }
    wrap.appendChild(row);
  }
  return wrap;
}

// --- the list -----------------------------------------------------------------------

function pendingTable(tokens) {
  const sect = h("section", "rsect");
  sect.appendChild(h("h2", "", "Pending requests"));
  if (!tokens.length) { sect.appendChild(h("p", "m", "No agent is waiting for an approval token.")); return sect; }
  const table = h("table", "rtable at-table");
  const head = h("tr");
  ["Requester", "Reason", "Asked for", "Asked"].forEach((t) => head.appendChild(h("th", "", t)));
  const thead = h("thead"); thead.appendChild(head); table.appendChild(thead);
  const tbody = h("tbody");
  for (const token of tokens) {
    const tr = h("tr");
    const who = h("td", "rtitle");
    who.appendChild(link(T.approvalTokenPath(token.id), token.requested_by_client || token.id));
    who.appendChild(h("div", "m", T.requesterText(token)));
    tr.appendChild(who);
    tr.appendChild(h("td", "", token.reason || ""));
    const asked = h("td");
    const requested = token.requested || {};
    asked.appendChild(h("div", "", T.scopeSummary(requested.spec)));
    const askedTargets = targetsNode(requested.target_lines);
    if (askedTargets) asked.appendChild(askedTargets);
    asked.appendChild(h("div", "m", (requested.actions || []).join(", ") + " · TTL " + T.formatTTL(requested.ttl_seconds)));
    const badges = tokenBadges(token);
    if (badges) asked.appendChild(badges);
    tr.appendChild(asked);
    const at = h("td", "m");
    at.appendChild(when(token.created_at));
    at.appendChild(h("div", "m", "request " + T.remainingText(token.request_expires_at)));
    tr.appendChild(at);
    tbody.appendChild(tr);
  }
  table.appendChild(tbody); sect.appendChild(table);
  return sect;
}

function activeTable(tokens, rerender) {
  const sect = h("section", "rsect");
  sect.appendChild(h("h2", "", "Active / approved tokens"));
  if (!tokens.length) { sect.appendChild(h("p", "m", "No approval token is live.")); return sect; }
  const table = h("table", "rtable at-table");
  const head = h("tr");
  ["Token", "Scope", "Usage", ""].forEach((t) => head.appendChild(h("th", "", t)));
  const thead = h("thead"); thead.appendChild(head); table.appendChild(thead);
  const tbody = h("tbody");
  for (const token of tokens) {
    const tr = h("tr");
    const id = h("td", "rtitle");
    id.appendChild(link(T.approvalTokenPath(token.id), token.token_prefix || T.shortTokenId(token.id)));
    const status = h("div", "m");
    status.appendChild(statusPill(token));
    status.appendChild(document.createTextNode(" " + T.remainingText(token.expires_at)));
    id.appendChild(status);
    id.appendChild(h("div", "m", token.requested_by_client || ""));
    tr.appendChild(id);
    const scope = h("td");
    scope.appendChild(h("div", "", T.scopeSummary((token.granted || {}).spec)));
    const grantedTargets = targetsNode((token.granted || {}).target_lines);
    if (grantedTargets) scope.appendChild(grantedTargets);
    scope.appendChild(h("div", "m", ((token.granted || {}).actions || []).join(", ")));
    const badges = tokenBadges(token);
    if (badges) scope.appendChild(badges);
    tr.appendChild(scope);
    const usage = h("td"); usage.appendChild(usageNode(token)); tr.appendChild(usage);
    const act = h("td");
    const error = h("div", "bad");
    act.appendChild(button("Revoke", "danger", async () => {
      if (!confirmDialog("Revoke approval token " + (token.token_prefix || token.id) + " now?")) return;
      try { await approvalTokens.revoke(token.id, ""); changed(); rerender(); } catch (err) { error.textContent = errorText(err); }
    }));
    act.appendChild(error);
    tr.appendChild(act);
    tbody.appendChild(tr);
  }
  table.appendChild(tbody); sect.appendChild(table);
  return sect;
}

function historyTable(tokens) {
  const sect = h("section", "rsect");
  sect.appendChild(h("h2", "", "History"));
  if (!tokens.length) { sect.appendChild(h("p", "m", "Nothing expired, denied, withdrawn or revoked yet.")); return sect; }
  const table = h("table", "rtable at-table");
  const head = h("tr");
  ["Status", "Requester", "Scope", "Updated"].forEach((t) => head.appendChild(h("th", "", t)));
  const thead = h("thead"); thead.appendChild(head); table.appendChild(thead);
  const tbody = h("tbody");
  for (const token of tokens) {
    const tr = h("tr");
    const st = h("td"); st.appendChild(statusPill(token)); tr.appendChild(st);
    const who = h("td", "rtitle");
    who.appendChild(link(T.approvalTokenPath(token.id), token.requested_by_client || token.id));
    if (T.effectiveStatus(token) === "withdrawn" && token.withdraw_reason) {
      who.appendChild(h("div", "m", "Withdrawn: " + token.withdraw_reason));
    } else if (token.reason) {
      who.appendChild(h("div", "m", token.reason));
    }
    tr.appendChild(who);
    const granted = (token.granted || {}).spec || {};
    const scope = h("td");
    scope.appendChild(h("div", "", T.scopeSummary(granted.scope ? granted : (token.requested || {}).spec)));
    const badges = tokenBadges(token);
    if (badges) scope.appendChild(badges);
    tr.appendChild(scope);
    const at = h("td", "m"); at.appendChild(when(token.updated_at)); tr.appendChild(at);
    tbody.appendChild(tr);
  }
  table.appendChild(tbody); sect.appendChild(table);
  return sect;
}

async function renderList(root, ctx, alive) {
  ctx.setSubtitle("approval tokens");
  ctx.setStats("");
  const rerender = () => renderList(root, ctx, alive);
  ctx.setControls(button("Refresh", "", rerender));
  clear(root);
  root.appendChild(renderReviewSubnav("tokens"));
  const body = h("div");
  body.appendChild(h("p", "m", "loading…"));
  root.appendChild(body);
  let tokens;
  try { tokens = await approvalTokens.list({ limit: 200 }); } catch (err) {
    if (!alive()) return;
    clear(body).appendChild(h("p", "bad", errorText(err) || "could not load approval tokens"));
    return;
  }
  if (!alive()) return;
  const groups = T.groupApprovalTokens(tokens);
  ctx.setStats(groups.pending.length + " pending · " + groups.active.length + " live · " + groups.history.length + " past");
  clear(body);
  body.appendChild(pendingTable(groups.pending));
  body.appendChild(activeTable(groups.active, rerender));
  body.appendChild(historyTable(groups.history));
}

// --- one token --------------------------------------------------------------------------

function kv(pairs) {
  const node = h("dl", "mdl");
  for (const [k, v] of pairs) {
    if (v === undefined || v === null || v === "") continue;
    node.appendChild(h("dt", "", k));
    const dd = h("dd");
    if (typeof v === "string" || typeof v === "number") dd.textContent = String(v); else dd.appendChild(v);
    node.appendChild(dd);
  }
  return node;
}

function auditSection(uses) {
  const sect = h("section", "rsect");
  sect.appendChild(h("h2", "", "Audit log"));
  const rows = T.auditRows(uses);
  if (!rows.length) { sect.appendChild(h("p", "m", "This token has not been used.")); return sect; }
  const table = h("table", "rtable at-table");
  const head = h("tr");
  ["When", "Action", "Request", "Outcome", "Client"].forEach((t) => head.appendChild(h("th", "", t)));
  const thead = h("thead"); thead.appendChild(head); table.appendChild(thead);
  const tbody = h("tbody");
  for (const row of rows) {
    const tr = h("tr");
    const at = h("td", "m"); at.appendChild(when(row.at)); tr.appendChild(at);
    tr.appendChild(h("td", "", row.action));
    const req = h("td");
    if (row.requestHref) req.appendChild(link(row.requestHref, row.requestId));
    if (row.mutationId) req.appendChild(h("div", "m", "mutation " + row.mutationId));
    tr.appendChild(req);
    const outcome = h("td");
    outcome.appendChild(h("span", "mpill at-" + (row.allowed ? "ok" : "bad"), row.outcome));
    if (row.reason) outcome.appendChild(h("div", "m", row.reason));
    tr.appendChild(outcome);
    tr.appendChild(h("td", "m", row.client));
    tbody.appendChild(tr);
  }
  table.appendChild(tbody); sect.appendChild(table);
  return sect;
}

function headerSection(token) {
  const sect = h("section", "rsect rhead review-hero");
  const main = h("div", "review-hero-main");
  const eyebrow = h("div", "review-hero-eyebrow");
  eyebrow.appendChild(h("span", "", "Approval token"));
  eyebrow.appendChild(statusPill(token));
  const badges = tokenBadges(token);
  if (badges) eyebrow.appendChild(badges);
  main.appendChild(eyebrow);
  main.appendChild(h("h1", "", (token.requested_by_client || "An agent") + " asks to approve on your behalf"));
  if (token.reason) main.appendChild(h("p", "mreason", token.reason));
  main.appendChild(kv([
    ["Requester", T.requesterText(token)],
    ["Token", token.token_prefix || token.id],
    ["Asked", formatWhen(token.created_at)],
    ["Request expires", token.request_expires_at ? formatWhen(token.request_expires_at) + " (" + T.remainingText(token.request_expires_at) + ")" : ""],
    ["Token expires", token.expires_at ? formatWhen(token.expires_at) + " (" + T.remainingText(token.expires_at) + ")" : ""],
    ["Decided", token.decided_at ? formatWhen(token.decided_at) + " by " + (token.decided_by || "?") + (token.decided_via ? " via " + token.decided_via : "") : ""],
    ["Note", token.decision_note],
    ["Withdrawn", token.withdrawn_at ? formatWhen(token.withdrawn_at) + " by " + (token.withdrawn_by || "?") + (token.withdraw_reason ? ": " + token.withdraw_reason : "") : ""],
    ["Replaces", token.replaces_token_id ? link(T.approvalTokenPath(token.replaces_token_id), token.replaces_token_id) : ""],
    ["Replaced by", token.superseded_by_token_id ? link(T.approvalTokenPath(token.superseded_by_token_id), token.superseded_by_token_id) : ""],
    ["Revoked", token.revoked_at ? formatWhen(token.revoked_at) + " by " + (token.revoked_by || "?") + (token.revoke_reason ? ": " + token.revoke_reason : "") : ""],
  ]));
  sect.appendChild(main);
  return sect;
}

function requestedSection(token, detail) {
  const requested = token.requested || {};
  const sect = h("section", "rsect");
  sect.appendChild(h("h2", "", "Asked for"));
  sect.appendChild(kv([
    ["Scope", T.scopeSummary(requested.spec)],
    ["Targets", targetsNode(T.targetLines(requested.spec, detail.delegation_tiers, detail.target_names))],
    ["Actions", (requested.actions || []).join(", ")],
    ["Caps", T.capsSummary(requested.spec)],
    ["TTL", T.formatTTL(requested.ttl_seconds)],
    ["High risk", (requested.high_risk || []).length ? requested.high_risk.join(", ") : ""],
  ]));
  return sect;
}

function grantedSection(token, detail, rerender) {
  const granted = token.granted || {};
  const sect = h("section", "rsect");
  sect.appendChild(h("h2", "", "Granted"));
  sect.appendChild(kv([
    ["Scope", T.scopeSummary(granted.spec)],
    ["Targets", targetsNode(T.targetLines(granted.spec, detail.delegation_tiers, detail.target_names))],
    ["Actions", (granted.actions || []).join(", ")],
    ["Caps", T.capsSummary(granted.spec)],
    ["TTL", T.formatTTL(granted.ttl_seconds)],
    ["High risk", (granted.high_risk || []).length ? granted.high_risk.join(", ") + (granted.confirmed_high_risk ? " (confirmed)" : "") : ""],
    ["Usage", usageNode(token)],
    ["Claimed", token.claimed_at ? formatWhen(token.claimed_at) : "not yet"],
  ]));
  const unclaimed = Number(detail.unclaimed_approved_requests_count) || 0;
  if (unclaimed > 0) {
    sect.appendChild(h("p", "at-warn", unclaimed + " request" + (unclaimed === 1 ? "" : "s") + " this token approved " + (unclaimed === 1 ? "has" : "have") +
      " not started yet; revoking now sends " + (unclaimed === 1 ? "it" : "them") + " back to review."));
  }
  const status = T.effectiveStatus(token);
  if (status === "approved" || status === "active") {
    const row = h("div", "at-revoke");
    const reason = h("input", "atf-text");
    reason.type = "text";
    reason.placeholder = "Reason (optional)";
    const error = h("p", "bad");
    row.appendChild(reason);
    row.appendChild(button("Revoke", "danger", async () => {
      if (!confirmDialog("Revoke this approval token now?")) return;
      try { await approvalTokens.revoke(token.id, reason.value.trim()); changed(); document.dispatchEvent(new CustomEvent("pdw:mutations-changed")); rerender(); } catch (err) { error.textContent = errorText(err); }
    }));
    sect.appendChild(row);
    sect.appendChild(error);
  }
  return sect;
}

function decisionSection(token, detail, rerender) {
  const sect = h("section", "rsect at-decide");
  const view = renderApprovalForm(detail, { via: "web" });
  const bar = h("div", "at-actions");
  let busy = false;
  const run = (fn) => async () => {
    if (busy) return;
    busy = true; view.setError("");
    try { await fn(); changed(); rerender(); } catch (err) { view.setError(errorText(err) || "could not decide"); } finally { busy = false; }
  };
  bar.appendChild(button("Approve", "primary approve", run(async () => {
    const out = view.readApproval();
    if (out.error) throw new Error(out.error);
    await approvalTokens.approve(token.id, out.body);
  })));
  bar.appendChild(button("Deny", "danger", run(async () => {
    await approvalTokens.deny(token.id, view.readDeny().note || "");
  })));
  view.actionsSlot.appendChild(bar);
  sect.appendChild(view.node);
  return sect;
}

async function renderDetail(root, ctx, id, alive) {
  ctx.setSubtitle("approval token");
  const rerender = () => renderDetail(root, ctx, id, alive);
  ctx.setControls(button("Refresh", "", rerender));
  clear(root);
  root.appendChild(renderReviewSubnav("tokens"));
  root.appendChild(link(T.APPROVAL_TOKENS_PATH, "← All approval tokens", "back"));
  const body = h("div");
  body.appendChild(h("p", "m", "loading…"));
  root.appendChild(body);
  let detail;
  try { detail = await approvalTokens.get(id); } catch (err) {
    if (!alive()) return;
    clear(body).appendChild(h("p", "bad", errorText(err) || "could not load the approval token"));
    return;
  }
  if (!alive()) return;
  const token = detail.approval_token || {};
  const status = T.effectiveStatus(token);
  ctx.setStats(status.replace(/_/g, " "));
  clear(body);
  body.appendChild(headerSection(token));
  if (status === "pending") {
    body.appendChild(decisionSection(token, detail, rerender));
  } else {
    if ((token.granted || {}).spec && (token.granted.spec.scope || "")) body.appendChild(grantedSection(token, detail, rerender));
    body.appendChild(requestedSection(token, detail));
  }
  body.appendChild(auditSection(detail.uses));
}

export function mount(container, ctx) {
  const root = h("div", "mv at");
  container.appendChild(root);
  let generation = 0;
  function render(params) {
    const mine = ++generation;
    const alive = () => mine === generation;
    if (params && params.id) renderDetail(root, ctx, params.id, alive);
    else renderList(root, ctx, alive);
  }
  render(ctx.params);
  return {
    update(params) { render(params); },
    cleanup() { generation += 1; },
  };
}
