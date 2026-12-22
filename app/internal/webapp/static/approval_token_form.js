// The summary-first review card and collapsed narrowing drawer for a pending
// approval token request, shared by the SPA (approval_tokens.js) and the MCP
// App inline frame (/inline-review/approval-tokens/<id>, which inlines this
// module). It only builds DOM and reads it back; every rule lives in
// approval_token_view.js. The caller mounts its Approve and Deny buttons into
// view.actionsSlot (directly below the summary & risk banner, above the
// collapsed narrowing drawer), because the two surfaces send decisions
// differently.
import { h } from "./ui.js";
import * as T from "./approval_token_view.js";

function checkbox(checked) {
  const input = h("input");
  input.type = "checkbox";
  input.checked = !!checked;
  return input;
}

function labelled(input, text, cls) {
  const label = h("label", cls || "atf-check");
  label.appendChild(input);
  label.appendChild(h("span", "", text));
  return label;
}

function textInput(value, placeholder) {
  const input = h("input", "atf-text");
  input.type = "text";
  input.value = value || "";
  if (placeholder) input.placeholder = placeholder;
  return input;
}

function clearNode(el) {
  while (el.firstChild) el.removeChild(el.firstChild);
}

// renderApprovalForm returns { node, actionsSlot, form, readApproval(), readDeny(), setError() }.
// readApproval answers { body } or { error } (approval_token_view.js).
export function renderApprovalForm(detail, options = {}) {
  const via = options.via || "web";
  const showRequester = Boolean(options.showRequester);
  const onChange = typeof options.onChange === "function" ? options.onChange : null;
  const form = T.approvalFormModel(detail);
  const token = (detail && detail.approval_token) || {};
  const requested = token.requested || {};
  const spec = requested.spec || {};
  const node = h("div", "atf");

  // --- 1. Primary decision card (always visible at top) -----------------------
  const card = h("div", "atf-card");

  if (showRequester) {
    const reqHead = h("div", "atf-req-head");
    reqHead.appendChild(h("strong", "atf-req-title", (token.requested_by_client || "An agent") + " asks for a temporary approval token"));
    const who = T.requesterText(token);
    if (who) reqHead.appendChild(h("div", "note", who));
    if (token.reason) reqHead.appendChild(h("p", "mreason", token.reason));
    card.appendChild(reqHead);
  }

  const summaryBox = h("div", "atf-summary");
  const scopeLine = h("div", "atf-summary-row");
  scopeLine.appendChild(h("span", "atf-summary-label", "Scope"));
  scopeLine.appendChild(h("span", "atf-summary-value", T.scopeSummary(spec)));
  summaryBox.appendChild(scopeLine);

  const actionsLine = h("div", "atf-summary-row");
  actionsLine.appendChild(h("span", "atf-summary-label", "Actions"));
  const actionsValue = h("div", "atf-summary-value");
  const reqActions = Array.isArray(requested.actions) ? requested.actions : [];
  if (reqActions.includes("auto_approve")) {
    const autoCallout = h("div", "atf-auto-callout");
    autoCallout.appendChild(h("span", "at-badge at-badge-auto", "auto-approve"));
    autoCallout.appendChild(h("span", "", T.AUTO_APPROVE_SUMMARY));
    actionsValue.appendChild(autoCallout);
    const others = reqActions.filter((a) => a !== "auto_approve");
    if (others.length) actionsValue.appendChild(h("div", "note", "Also: " + others.join(", ")));
  } else {
    actionsValue.appendChild(h("span", "", reqActions.join(", ") || "none"));
  }
  actionsLine.appendChild(actionsValue);
  summaryBox.appendChild(actionsLine);

  const ttlLine = h("div", "atf-summary-row");
  ttlLine.appendChild(h("span", "atf-summary-label", "TTL"));
  const ttlParts = [T.formatTTL(requested.ttl_seconds) || "default"];
  if (token.request_expires_at) ttlParts.push("request " + T.remainingText(token.request_expires_at));
  ttlLine.appendChild(h("span", "atf-summary-value", ttlParts.join(" · ")));
  summaryBox.appendChild(ttlLine);

  const chips = T.constraintChips(spec);
  if (chips.length) {
    const chipRow = h("div", "atf-chips");
    for (const c of chips) chipRow.appendChild(h("span", "atf-chip", c));
    summaryBox.appendChild(chipRow);
  }
  card.appendChild(summaryBox);

  // Prominent Risk Banner: visible whenever any high-risk op or escalated
  // payload toggle is checked; hides automatically when narrowed out.
  const riskBanner = h("div", "atf-risk-banner");
  riskBanner.setAttribute("role", "alert");
  card.appendChild(riskBanner);

  // The allowlists of the high-risk operations included, right under what
  // they reach: a value typed here changes the banner's words at once.
  const limitsBox = h("div", "atf-limits");
  const limitGroups = [];
  if (form.scope === "operations") {
    for (const item of form.items) {
      if (!item.targets) continue;
      const group = h("fieldset", "atf-group atf-limit");
      group.appendChild(h("legend", "", "Limit " + item.key));
      for (const dimension of item.targets.dimensions) {
        const wrap = h("label", "atf-field");
        const asked = Boolean((item.askedLimits[dimension.name] || []).length);
        wrap.appendChild(h("span", "", dimension.label + (asked ? " (asked; you can shorten this list)" : "")));
        const input = textInput(item.limits[dimension.name], "No limit. Allow only, e.g. " + dimension.example);
        input.setAttribute("data-limit", item.key + ":" + dimension.name);
        input.addEventListener("input", () => {
          T.setFormLimit(form, item.key, dimension.name, input.value);
          syncRiskBanner();
          syncModified();
          if (onChange) onChange();
        });
        wrap.appendChild(input);
        group.appendChild(wrap);
      }
      if (item.targets.exclusive) group.appendChild(h("div", "note", "Fill in one of these: a message goes to one or the other."));
      limitsBox.appendChild(group);
      limitGroups.push({ item, group });
    }
  }
  card.appendChild(limitsBox);

  const errorLine = h("p", "bad atf-error");
  errorLine.hidden = true;
  card.appendChild(errorLine);

  // Caller mounts Approve / Deny buttons directly below summary & risk banner.
  const actionsSlot = h("div", "atf-actions-slot");
  card.appendChild(actionsSlot);

  node.appendChild(card);

  // --- 2. Collapsed "Narrow / customize" disclosure ---------------------------
  const drawer = h("details", "atf-narrow");
  drawer.open = !!form.narrowOpen;
  const drawerSummary = h("summary", "atf-narrow-summary");
  drawerSummary.appendChild(h("span", "", "Narrow or customize scope, caps, TTL"));
  const modifiedBadge = h("span", "atf-modified-badge", "modified");
  modifiedBadge.hidden = true;
  drawerSummary.appendChild(modifiedBadge);
  drawer.appendChild(drawerSummary);
  drawer.addEventListener("toggle", () => { form.narrowOpen = !!drawer.open; if (onChange) onChange(); });

  const drawerBody = h("div", "atf-narrow-body");

  // Forward-declared sync functions wired once all controls exist.
  const subControls = [];
  let autoApproveInput = null;
  let autoApproveNote = null;
  let excludeSelfInput = null;
  let excludeSelfNote = null;

  function syncRiskBanner() {
    const items = T.formHighRiskItems(form);
    clearNode(riskBanner);
    riskBanner.hidden = items.length === 0;
    if (!items.length) return;
    riskBanner.appendChild(h("strong", "atf-risk-title", "High-risk permissions included"));
    const ul = h("ul", "atf-risk-list");
    for (const entry of items) {
      const li = h("li");
      li.appendChild(h("strong", "", entry.label));
      li.appendChild(document.createTextNode(" — "));
      li.appendChild(h("span", entry.unlimited ? "atf-any" : "", entry.why));
      ul.appendChild(li);
    }
    riskBanner.appendChild(ul);
    riskBanner.appendChild(h("div", "atf-risk-hint", "Approving grants these high-risk permissions. " + (items.some((entry) => entry.unlimited) ? "Fill in a limit below to allow only named targets, or uncheck" : "Uncheck") + " any in Narrow / customize below to leave them out."));
  }

  function syncLimits() {
    const open = T.formLimitItems(form);
    for (const { item, group } of limitGroups) group.hidden = !open.includes(item);
  }

  function syncModified() {
    modifiedBadge.hidden = !T.formIsModified(form, detail);
  }

  function syncMutualExclusion() {
    const autoOn = T.isAutoApproveChecked(form);
    if (excludeSelfInput) {
      excludeSelfInput.checked = !!form.excludeSelf;
      excludeSelfInput.disabled = form.excludeSelfLocked || autoOn;
    }
    if (excludeSelfNote) {
      excludeSelfNote.hidden = !autoOn;
    }
    if (autoApproveInput) {
      const autoEntry = (form.actions || []).find((a) => a.action === "auto_approve");
      autoApproveInput.checked = Boolean(autoEntry && autoEntry.checked);
      autoApproveInput.disabled = !!form.excludeSelf;
    }
    if (autoApproveNote) {
      autoApproveNote.hidden = !form.excludeSelf;
    }
  }

  function syncSubControls() {
    for (const sc of subControls) {
      sc.input.checked = !!sc.item.highRiskPayloadChecked;
      sc.input.disabled = sc.item.highRiskPayloadLocked || !sc.item.checked;
    }
  }

  function syncAll() {
    syncSubControls();
    syncMutualExclusion();
    syncRiskBanner();
    syncLimits();
    syncModified();
    if (onChange) onChange();
  }

  // Scope and operations / providers.
  const scopeBox = h("fieldset", "atf-group");
  scopeBox.appendChild(h("legend", "", form.itemKind === "providers" ? "Providers" : form.itemKind === "request" ? "Operations in request " + (spec.request_id || "") : "Operations"));
  if (form.scope === "all_standard") scopeBox.appendChild(h("p", "m", "Asked for every standard operation. Uncheck any to narrow the token to the rest; all_standard never covers escalated payloads."));
  if (form.scope === "providers") scopeBox.appendChild(h("p", "m", "Providers scope covers standard payloads only and cannot be widened into escalated payloads."));
  if (form.itemKind === "request") scopeBox.appendChild(h("p", "m", "The token reaches only this request. Standard operations come with it; high-risk items are pre-checked as asked."));
  if (form.targetMissing) scopeBox.appendChild(h("p", "bad", "That request no longer exists."));
  for (const item of form.items) {
    const input = checkbox(item.checked);
    input.setAttribute("data-op", item.key);
    input.setAttribute("data-tier", item.tier);
    if (item.highRisk) input.setAttribute("data-high-risk", "true");
    if (item.locked) input.disabled = true;
    input.addEventListener("change", () => {
      T.setFormItemChecked(form, item.key, input.checked);
      syncAll();
    });
    const row = labelled(input, item.label, "atf-check" + (item.highRisk ? " atf-high-risk" : ""));
    if (item.highRisk) row.appendChild(h("span", "atf-risk-badge", item.badge));
    scopeBox.appendChild(row);

    if (item.escalatable) {
      const subWrap = h("div", "atf-subcheck");
      const subInput = checkbox(item.highRiskPayloadChecked);
      subInput.setAttribute("data-escalate", item.key);
      if (item.highRiskPayloadLocked || !item.checked) subInput.disabled = true;
      subInput.addEventListener("change", () => {
        T.setFormHighRiskPayload(form, item.key, subInput.checked);
        syncAll();
      });
      const desc = item.escalationDescription || "Escalated payloads";
      subWrap.appendChild(labelled(subInput, "Allow high-risk payload: " + desc, "atf-check atf-escalate-check"));
      if (item.highRiskPayloadLocked) {
        subWrap.appendChild(h("div", "note atf-subcheck-note", "Blocked (all_standard scope covers standard payloads only)"));
      } else if (!item.highRiskPayloadRequested) {
        subWrap.appendChild(h("div", "note atf-subcheck-note", "Blocked unless enabled (requested standard payloads only)"));
      }
      scopeBox.appendChild(subWrap);
      subControls.push({ item, input: subInput });
    }
  }
  if (!form.items.length && !form.targetMissing) scopeBox.appendChild(h("p", "m", "Nothing to choose."));
  drawerBody.appendChild(scopeBox);

  // Actions.
  const actionsBox = h("fieldset", "atf-group");
  actionsBox.appendChild(h("legend", "", "Actions"));
  for (const entry of form.actions) {
    const input = checkbox(entry.checked);
    input.setAttribute("data-action", entry.action);
    input.addEventListener("change", () => {
      T.setFormAction(form, entry.action, input.checked);
      syncAll();
    });
    const labelText = entry.action === "auto_approve"
      ? "auto_approve — " + T.AUTO_APPROVE_SUMMARY
      : entry.action;
    actionsBox.appendChild(labelled(input, labelText));
    if (entry.action === "auto_approve") {
      autoApproveInput = input;
      autoApproveNote = h("div", "note atf-mutex-note", "Disabled while exclude self is checked.");
      autoApproveNote.hidden = true;
      actionsBox.appendChild(autoApproveNote);
    }
  }
  drawerBody.appendChild(actionsBox);

  // Optional constraints & TTL.
  const narrow = h("fieldset", "atf-group atf-grid");
  narrow.appendChild(h("legend", "", "Constraints & TTL"));
  const field = (label, input, onInput) => {
    const wrap = h("label", "atf-field");
    wrap.appendChild(h("span", "", label));
    wrap.appendChild(input);
    input.addEventListener("input", () => { onInput(input.value); syncModified(); });
    input.addEventListener("change", () => { onInput(input.value); syncModified(); });
    narrow.appendChild(wrap);
  };
  const ttl = h("select", "atf-text");
  for (const choice of T.ttlChoices(requested.ttl_seconds)) {
    const option = h("option", "", choice + (choice === form.ttl ? " (asked)" : ""));
    option.value = choice;
    if (choice === form.ttl) option.selected = true;
    ttl.appendChild(option);
  }
  const custom = h("option", "", "custom…");
  custom.value = "";
  ttl.appendChild(custom);
  ttl.value = form.ttl;
  const customTTL = textInput("", "e.g. 90m");
  customTTL.hidden = true;
  const ttlWrap = h("label", "atf-field");
  ttlWrap.appendChild(h("span", "", "TTL"));
  ttlWrap.appendChild(ttl);
  ttlWrap.appendChild(customTTL);
  ttl.addEventListener("change", () => {
    customTTL.hidden = ttl.value !== "";
    form.ttl = ttl.value || customTTL.value;
    syncModified();
  });
  customTTL.addEventListener("input", () => { form.ttl = customTTL.value; syncModified(); });
  narrow.appendChild(ttlWrap);

  field("Accounts", textInput(form.accounts, "comma-separated"), (v) => { form.accounts = v; });
  field("Max approvals", textInput(form.maxApprovals, "no cap"), (v) => { form.maxApprovals = v; });
  field("Max mutations", textInput(form.maxMutations, "no cap"), (v) => { form.maxMutations = v; });
  field("Max mutations per request", textInput(form.maxMutationsPerRequest, "no cap"), (v) => { form.maxMutationsPerRequest = v; });
  field("Proposer token ids", textInput(form.proposerTokenIds, "comma-separated"), (v) => { form.proposerTokenIds = v; });
  field("Proposer principals", textInput(form.proposerPrincipals, "workflow:<id>, bot:<id>, …"), (v) => { form.proposerPrincipals = v; });

  const excludeWrap = h("div", "atf-exclude-wrap");
  excludeSelfInput = checkbox(form.excludeSelf);
  excludeSelfInput.setAttribute("data-field", "exclude_self");
  if (form.excludeSelfLocked) excludeSelfInput.disabled = true;
  excludeSelfInput.addEventListener("change", () => {
    T.setFormExcludeSelf(form, excludeSelfInput.checked);
    syncAll();
  });
  excludeWrap.appendChild(labelled(excludeSelfInput, "Exclude self (skip requester's own proposals)"));
  excludeSelfNote = h("div", "note atf-mutex-note", "Disabled while auto_approve is checked (auto_approve only approves this agent's own proposals).");
  excludeSelfNote.hidden = true;
  excludeWrap.appendChild(excludeSelfNote);
  excludeWrap.appendChild(h("p", "note atf-hint", T.PROPOSER_FILTER_HINT));
  narrow.appendChild(excludeWrap);
  drawerBody.appendChild(narrow);

  const note = h("textarea", "atf-note");
  note.placeholder = "Decision note (optional)";
  note.addEventListener("input", () => { form.note = note.value; syncModified(); });
  drawerBody.appendChild(note);

  drawer.appendChild(drawerBody);
  node.appendChild(drawer);

  syncAll();

  return {
    node,
    actionsSlot,
    drawer,
    form,
    readApproval() { form.note = note.value || form.note; return T.approvalPayload(form, detail, via); },
    readDeny() { return T.denyPayload(note.value || form.note, via); },
    setError(message) { errorLine.textContent = message || ""; errorLine.hidden = !message; },
  };
}
