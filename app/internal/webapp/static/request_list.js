// The request list at /mutation-review, with the automatic approvals under it.
// Its own file, so that one request opened from an alert does not wait for it.
import { mutations } from "./api.js";
import { h, clear, button, link, confirmDialog, formatWhen, fmtFull } from "./ui.js";
import * as V from "./mutation_view.js";
import { errorText, pill } from "./mutation_messages.js";
import { renderReviewSubnav } from "./review_subnav.js";
import { cache, requestPath, policyBadgeNode, approvalTokenBadgeNode } from "./mutations.js";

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

// asked is the read of the list, already on its way.
export async function renderList(root, ctx, alive, asked = mutations.list({ limit: 200 })) {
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
  try { requests = await asked; } catch (err) {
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
