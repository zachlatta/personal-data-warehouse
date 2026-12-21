// The narrowing form of a pending approval token request, shared by the SPA
// (approval_tokens.js) and the MCP App inline frame
// (/inline-review/approval-tokens/<id>, which inlines this module). It only
// builds DOM and reads it back; every rule lives in approval_token_view.js.
// The caller owns the Approve and Deny buttons, because the two surfaces
// send the decision differently.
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

// renderApprovalForm returns { node, readApproval(), readDeny(), setError() }.
// readApproval answers { body } or { error } (approval_token_view.js).
export function renderApprovalForm(detail, options = {}) {
  const via = options.via || "web";
  const form = T.approvalFormModel(detail);
  const token = (detail && detail.approval_token) || {};
  const requested = token.requested || {};
  const node = h("div", "atf");

  // Scope and operations.
  const scopeBox = h("fieldset", "atf-group");
  scopeBox.appendChild(h("legend", "", form.itemKind === "providers" ? "Providers" : form.itemKind === "request" ? "Operations in request " + ((requested.spec || {}).request_id || "") : "Operations"));
  if (form.scope === "all_standard") scopeBox.appendChild(h("p", "m", "Asked for every standard operation. Uncheck any to narrow the token to the rest; it never covers a high-risk operation."));
  if (form.itemKind === "request") scopeBox.appendChild(h("p", "m", "The token reaches only this request. Its standard operations come with it; a high-risk one needs your opt-in."));
  if (form.targetMissing) scopeBox.appendChild(h("p", "bad", "That request no longer exists."));
  const confirm = checkbox(false);
  const confirmRow = labelled(confirm, "I confirm: this token may approve the external / destructive operations checked above.", "atf-check atf-confirm");
  confirm.setAttribute("data-field", "confirmed_high_risk");
  const syncConfirm = () => { confirmRow.hidden = !T.formNeedsHighRiskConfirmation(form); };
  for (const item of form.items) {
    const input = checkbox(item.checked);
    input.setAttribute("data-op", item.key);
    input.setAttribute("data-tier", item.tier);
    if (item.highRisk) input.setAttribute("data-high-risk", "true");
    if (item.locked) input.disabled = true;
    input.addEventListener("change", () => { item.checked = !!input.checked; syncConfirm(); });
    const row = labelled(input, item.label, "atf-check" + (item.highRisk ? " atf-high-risk" : ""));
    if (item.highRisk) row.appendChild(h("span", "atf-risk-badge", item.badge));
    scopeBox.appendChild(row);
  }
  if (!form.items.length && !form.targetMissing) scopeBox.appendChild(h("p", "m", "Nothing to choose."));
  scopeBox.appendChild(confirmRow);
  confirm.addEventListener("change", () => { form.confirmedHighRisk = !!confirm.checked; });
  syncConfirm();
  node.appendChild(scopeBox);

  // Actions.
  const actionsBox = h("fieldset", "atf-group");
  actionsBox.appendChild(h("legend", "", "Actions"));
  for (const entry of form.actions) {
    const input = checkbox(entry.checked);
    input.setAttribute("data-action", entry.action);
    input.addEventListener("change", () => { entry.checked = !!input.checked; });
    actionsBox.appendChild(labelled(input, entry.action));
  }
  node.appendChild(actionsBox);

  // Optional narrowing.
  const narrow = h("fieldset", "atf-group atf-grid");
  narrow.appendChild(h("legend", "", "Narrow further (optional)"));
  const field = (label, input, onInput) => {
    const wrap = h("label", "atf-field");
    wrap.appendChild(h("span", "", label));
    wrap.appendChild(input);
    input.addEventListener("input", () => onInput(input.value));
    input.addEventListener("change", () => onInput(input.value));
    narrow.appendChild(wrap);
  };
  field("Accounts", textInput(form.accounts, "comma-separated"), (v) => { form.accounts = v; });
  field("Proposer token ids", textInput(form.proposerTokenIds, "comma-separated"), (v) => { form.proposerTokenIds = v; });
  field("Proposer principals", textInput(form.proposerPrincipals, "workflow:<id>, …"), (v) => { form.proposerPrincipals = v; });
  field("Max approvals", textInput(form.maxApprovals, "no cap"), (v) => { form.maxApprovals = v; });
  field("Max mutations", textInput(form.maxMutations, "no cap"), (v) => { form.maxMutations = v; });
  field("Max mutations per request", textInput(form.maxMutationsPerRequest, "no cap"), (v) => { form.maxMutationsPerRequest = v; });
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
  });
  customTTL.addEventListener("input", () => { form.ttl = customTTL.value; });
  narrow.appendChild(ttlWrap);
  const excludeSelf = checkbox(form.excludeSelf);
  if (form.excludeSelfLocked) excludeSelf.disabled = true;
  excludeSelf.addEventListener("change", () => { form.excludeSelf = !!excludeSelf.checked; });
  narrow.appendChild(labelled(excludeSelf, "Exclude its own requester's proposals"));
  narrow.appendChild(h("p", "note atf-hint", T.PROPOSER_FILTER_HINT));
  node.appendChild(narrow);

  const note = h("textarea", "atf-note");
  note.placeholder = "Decision note (optional)";
  note.addEventListener("input", () => { form.note = note.value; });
  node.appendChild(note);
  const errorLine = h("p", "bad atf-error");
  errorLine.hidden = true;
  node.appendChild(errorLine);

  return {
    node,
    form,
    readApproval() { form.note = note.value || form.note; return T.approvalPayload(form, detail, via); },
    readDeny() { return T.denyPayload(note.value || form.note, via); },
    setError(message) { errorLine.textContent = message || ""; errorLine.hidden = !message; },
  };
}
