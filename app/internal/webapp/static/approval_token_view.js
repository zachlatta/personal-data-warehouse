// Pure decisions for the approval token review (approval_tokens.js in the
// SPA, and the MCP App inline frame, which inlines this module through
// webapp.InlineApprovalTokenBundle). No DOM here, so node --test covers it.
//
// The rules mirror app/internal/mutations/approval_tokens.go: an approval
// may narrow what an agent asked for, never widen it, and an explicit opt-in
// (high-risk) operation or escalated payload is granted only when Zach names
// it and confirms the risk. The server enforces every one of them; this
// module pre-checks what the agent asked for so Zach can narrow by
// unchecking, surfaces any checked high-risk items in the Risk Banner, and
// builds a body the server accepts.

export const APPROVAL_TOKEN_ACTOR_PREFIX = "approval-token:";
export const APPROVAL_ACTIONS = ["auto_approve", "approve", "reject", "trim", "cancel", "supersede"];
export const TTL_PRESETS = ["15m", "1h", "4h", "24h", "7d"];
export const TIER_STANDARD = "standard";
export const TIER_OPT_IN = "explicit_opt_in";
export const TIER_FORBIDDEN = "forbidden";
export const HIGH_RISK_LABEL = "External / Destructive — opt-in required";
export const AUTO_APPROVE_SUMMARY = "Auto-approves this agent's own matching proposals without further review";
export const NARROWING_DRAWER_DEFAULT_OPEN = false;
export const APPROVAL_TOKENS_PATH = "/approval-tokens";

function str(value) { return value === null || value === undefined ? "" : String(value); }
function list(value) { return Array.isArray(value) ? value.map(str).filter(Boolean) : []; }
function map(value) { return value && typeof value === "object" && !Array.isArray(value) ? value : {}; }

export function approvalTokenPath(id) { return APPROVAL_TOKENS_PATH + "/" + encodeURIComponent(str(id)); }
export function shortTokenId(id) { return str(id).slice(0, 8); }

// --- delegated approvals on a mutation request --------------------------------

export function isApprovalTokenActor(approvedBy) { return str(approvedBy).startsWith(APPROVAL_TOKEN_ACTOR_PREFIX); }

// approvalTokenBadge is what marks a request a temporary token approved
// (approved_by "approval-token:<id>"), so a delegated approval never reads
// like Zach's own or a policy's. Null for every other approver.
export function approvalTokenBadge(request) {
  const approvedBy = str(request && request.approved_by).trim();
  if (!isApprovalTokenActor(approvedBy)) return null;
  const id = approvedBy.slice(APPROVAL_TOKEN_ACTOR_PREFIX.length).trim();
  if (!id) return null;
  return { id, shortId: shortTokenId(id), label: "Approved by temporary token " + shortTokenId(id), href: approvalTokenPath(id) };
}

// --- the list -------------------------------------------------------------------

export function effectiveStatus(token) { return str(token && (token.effective_status || token.status)); }

export function isGrantedToken(token) {
  const t = map(token);
  const g = map(map(t.granted).spec);
  return Boolean(str(g.scope)) && str(t.status) !== "pending" && str(t.status) !== "denied" && str(t.status) !== "withdrawn";
}

export function tokenHasAutoApprove(token) {
  const t = map(token);
  const side = isGrantedToken(t) ? map(t.granted) : map(t.requested);
  return Boolean(side.auto_approve) || list(side.actions).includes("auto_approve");
}

export function tokenHasHighRisk(token) {
  const t = map(token);
  return list(map(t.requested).high_risk).length > 0 || list(map(t.granted).high_risk).length > 0;
}

// groupApprovalTokens splits the list into what waits on Zach, what can act
// now, and what is over (request expired, denied, withdrawn, expired, revoked).
export function groupApprovalTokens(tokens) {
  const pending = []; const active = []; const history = [];
  for (const token of tokens || []) {
    const status = effectiveStatus(token);
    if (status === "pending") pending.push(token);
    else if (status === "approved" || status === "active") active.push(token);
    else history.push(token);
  }
  return { pending, active, history };
}

export function pendingCount(tokens) { return groupApprovalTokens(tokens).pending.length; }

export function statusTone(status) {
  return {
    pending: "wait", approved: "info", active: "ok",
    request_expired: "muted", expired: "muted", withdrawn: "muted", denied: "bad", revoked: "bad",
  }[str(status)] || "muted";
}

// formatTTL renders seconds the way the API takes a ttl: 15m, 4h, 7d.
export function formatTTL(seconds) {
  const n = Math.floor(Number(seconds) || 0);
  if (n <= 0) return "";
  if (n % 86400 === 0) return n / 86400 + "d";
  if (n % 3600 === 0) return n / 3600 + "h";
  if (n % 60 === 0) return n / 60 + "m";
  return n + "s";
}

// remainingText is how long a timestamp is away: "42m left", "expired".
export function remainingText(at, now) {
  const end = Date.parse(str(at));
  if (!Number.isFinite(end)) return "";
  const nowMs = now instanceof Date ? now.getTime() : (typeof now === "number" ? now : Date.now());
  const left = Math.floor((end - nowMs) / 1000);
  if (left <= 0) return "expired";
  if (left < 60) return left + "s left";
  if (left < 3600) return Math.floor(left / 60) + "m left";
  if (left < 86400) {
    const hours = Math.floor(left / 3600); const minutes = Math.floor((left % 3600) / 60);
    return hours + "h" + (minutes ? " " + minutes + "m" : "") + " left";
  }
  const days = Math.floor(left / 86400); const hours = Math.floor((left % 86400) / 3600);
  return days + "d" + (hours ? " " + hours + "h" : "") + " left";
}

// usageProgress is the token's caps as used/max lines; a 0 max is no cap.
export function usageProgress(token) {
  const spec = map(map(token && token.granted).spec);
  const line = (label, used, max) => {
    const u = Math.max(0, Number(used) || 0); const m = Math.max(0, Number(max) || 0);
    return { label, used: u, max: m, text: u + " / " + (m ? m : "∞") + " " + label, ratio: m ? Math.min(1, u / m) : 0 };
  };
  return [line("approvals", token && token.approvals_used, spec.max_approvals), line("mutations", token && token.mutations_used, spec.max_mutations)];
}

// scopeSummary says in one line what a spec reaches.
export function scopeSummary(spec) {
  const s = map(spec);
  let out;
  switch (str(s.scope)) {
    case "request": out = "request " + str(s.request_id); break;
    case "operations": out = list(s.operations).join(", ") || "no operations"; break;
    case "providers": out = "standard operations of " + (list(s.providers).join(", ") || "no providers"); break;
    case "all_standard": out = "every standard operation"; break;
    default: out = str(s.scope) || "nothing";
  }
  const extra = [];
  if (list(s.accounts).length) extra.push("accounts " + list(s.accounts).join(", "));
  if (list(s.proposer_token_ids).length) extra.push("proposed by tokens " + list(s.proposer_token_ids).join(", "));
  if (list(s.proposer_principals).length) extra.push("proposed by " + list(s.proposer_principals).join(", "));
  if (s.exclude_self) extra.push("not its own requester's proposals");
  return extra.length ? out + " · " + extra.join(" · ") : out;
}

export function capsSummary(spec) {
  const s = map(spec);
  const parts = [];
  if (Number(s.max_approvals) > 0) parts.push("≤ " + s.max_approvals + " approvals");
  if (Number(s.max_mutations) > 0) parts.push("≤ " + s.max_mutations + " mutations");
  if (Number(s.max_mutations_per_request) > 0) parts.push("≤ " + s.max_mutations_per_request + " per request");
  return parts.join(" · ") || "no caps";
}

// constraintChips summarizes any non-default constraints in a spec for the
// compact chip row on the primary review card.
export function constraintChips(spec) {
  const s = map(spec);
  const chips = [];
  if (Number(s.max_approvals) > 0) chips.push("max " + s.max_approvals + (Number(s.max_approvals) === 1 ? " approval" : " approvals"));
  if (Number(s.max_mutations) > 0) chips.push("max " + s.max_mutations + (Number(s.max_mutations) === 1 ? " mutation" : " mutations"));
  if (Number(s.max_mutations_per_request) > 0) chips.push("max " + s.max_mutations_per_request + " per request");
  for (const account of list(s.accounts)) chips.push("account: " + account);
  for (const id of list(s.proposer_token_ids)) chips.push("proposer token: " + id);
  for (const principal of list(s.proposer_principals)) chips.push("proposer: " + principal);
  if (s.exclude_self) chips.push("exclude self");
  return chips;
}

// --- target constraints ---------------------------------------------------------

// The lines below say who or what an operation reaches, as the server's
// ApprovalTargetLines does (testdata/target_lines.json holds them together).
// They are composed here too so the form follows Zach's edits.

// displayTargetValue spaces a North American number, and puts a contact's
// name after a value, never instead of it.
export function displayTargetValue(format, value, names) {
  const raw = str(value);
  const m = format === "phone" ? /^\+1(\d{3})(\d{3})(\d{4})$/.exec(raw) : null;
  const shown = m ? "+1 " + m[1] + " " + m[2] + " " + m[3] : (format === "temp_range" ? raw + "°F" : raw);
  const who = list(map(names)[raw]);
  return who.length ? shown + " (" + who.join(" / ") + ")" : shown;
}

// targetLine is one operation's line: limits is dimension -> values. An
// operation with a limited line reaches nobody under any limit.
export function targetLine(targets, limits, names) {
  const t = map(targets);
  const parts = [str(t.action)];
  let limited = false;
  for (const d of t.dimensions || []) {
    const values = list(map(limits)[d.name]);
    if (values.length) {
      limited = true;
      parts.push(str(d.only) + " " + values.map((v) => displayTargetValue(d.format, v, names)).join(", "));
    } else if (d.open) parts.push(str(d.open));
  }
  if (limited && t.limited) return { kind: "none", text: str(t.limited) };
  return limited ? { kind: "only", text: parts.join(", ") } : { kind: "any", text: str(t.any) };
}

// targetLines is a spec's lines, unlimited operations first.
export function targetLines(spec, tiers, names) {
  const s = map(spec);
  const constraints = map(s.constraints);
  const out = [];
  for (const operation of [...new Set([...list(s.operations), ...Object.keys(constraints)])].sort()) {
    const entry = tierEntryFor(operation, tiers);
    if (!entry || !entry.targets) continue;
    const highRisk = isHighRiskTier(entry.tier) || list(s.high_risk_operations).includes(operation);
    const reachesTarget = highRisk || !str(entry.targets.none);
    const limited = Object.keys(map(constraints[operation])).length > 0;
    const named = str(s.scope) === "operations";
    if (!limited && !(reachesTarget && named)) continue;
    if (!reachesTarget && named) out.push({ operation, kind: "none", text: str(entry.targets.none) });
    else out.push({ operation, ...targetLine(entry.targets, constraints[operation], names) });
  }
  return [...out.filter((l) => l.kind === "any"), ...out.filter((l) => l.kind !== "any")];
}

// parseTargets splits an allowlist field. Numbers hold spaces, so only
// commas, semicolons and line breaks separate values.
export function parseTargets(text) {
  return [...new Set(str(text).split(/[,;\n]+/).map((v) => v.trim()).filter(Boolean))];
}

export function requesterText(token) {
  const t = map(token);
  return [str(t.requested_by_client), t.requested_by_token_id ? "token " + t.requested_by_token_id : "", str(t.requested_by_principal)].filter(Boolean).join(" · ");
}

// --- the approval form --------------------------------------------------------

export function tierEntryFor(operation, tiers) {
  for (const entry of tiers || []) if (entry && entry.operation === operation) return entry;
  return null;
}

export function tierFor(operation, tiers) {
  const entry = tierEntryFor(operation, tiers);
  if (entry) return str(entry.tier);
  // Like DelegationTierFor: an operation PDW has not classified is opt-in.
  return TIER_OPT_IN;
}

export function isHighRiskTier(tier) { return tier === TIER_OPT_IN; }

// PROPOSER_FILTER_HINT is the separation-of-duties note beside
// exclude_self: it only excludes what the server can tie to the requester,
// while naming proposers is an allow-list.
export const PROPOSER_FILTER_HINT = "Exclude self skips proposals by the asking token, its workflow and its issuer's other tokens. When an agent holds more than one credential, naming the proposers (proposer tokens or workflows) is the stronger separation of duties.";

function item(key, tier, opts = {}) {
  const highRisk = isHighRiskTier(tier);
  const escalatable = !highRisk && Boolean(opts.escalatable);
  return {
    key,
    label: opts.label || key,
    tier,
    highRisk,
    reason: opts.reason || "",
    // Everything the agent asked for starts checked so Zach narrows by unchecking.
    checked: opts.checked !== undefined ? !!opts.checked : true,
    locked: !!opts.locked,
    badge: highRisk ? HIGH_RISK_LABEL : "",
    escalatable,
    escalationDescription: str(opts.escalationDescription),
    highRiskPayloadRequested: escalatable && Boolean(opts.highRiskPayloadRequested),
    highRiskPayloadChecked: escalatable && Boolean(opts.highRiskPayloadChecked),
    highRiskPayloadLocked: escalatable && Boolean(opts.highRiskPayloadLocked),
    // What the operation can be limited to, and each limit's field text.
    targets: opts.targets || null,
    askedLimits: map(opts.limits),
    limits: Object.fromEntries((map(opts.targets).dimensions || []).map((d) => [d.name, list(map(opts.limits)[d.name]).join(", ")])),
  };
}

// approvalFormModel is the narrowing form's starting state for a pending
// request, from GET /api/mutations/approval-tokens/<id>.
export function approvalFormModel(detail) {
  const d = map(detail);
  const token = map(d.approval_token);
  const requested = map(token.requested);
  const spec = map(requested.spec);
  const tiers = Array.isArray(d.delegation_tiers) ? d.delegation_tiers : [];
  const scope = str(spec.scope);
  const requestedHighRiskOps = list(requested.high_risk_operations).length
    ? list(requested.high_risk_operations)
    : list(spec.high_risk_operations);
  const form = {
    scope, items: [], itemKind: "operations", targetMissing: false, targetNames: map(d.target_names),
    narrowOpen: NARROWING_DRAWER_DEFAULT_OPEN,
    actions: APPROVAL_ACTIONS.filter((a) => list(requested.actions).includes(a)).map((action) => ({ action, checked: true })),
    accounts: list(spec.accounts).join(", "),
    proposerTokenIds: list(spec.proposer_token_ids).join(", "),
    proposerPrincipals: list(spec.proposer_principals).join(", "),
    excludeSelf: !!spec.exclude_self, excludeSelfLocked: !!spec.exclude_self,
    maxApprovals: num(spec.max_approvals), maxMutations: num(spec.max_mutations), maxMutationsPerRequest: num(spec.max_mutations_per_request),
    ttl: formatTTL(requested.ttl_seconds), note: "",
  };
  if (scope === "operations") {
    form.items = list(spec.operations).map((op) => {
      const entry = tierEntryFor(op, tiers);
      const tier = entry ? str(entry.tier) : TIER_OPT_IN;
      const escalatable = !isHighRiskTier(tier) && Boolean(entry && entry.escalatable);
      const askedPayload = escalatable && requestedHighRiskOps.includes(op);
      return item(op, tier, {
        checked: true,
        escalatable,
        escalationDescription: entry ? entry.escalation_description : "",
        highRiskPayloadRequested: askedPayload,
        highRiskPayloadChecked: askedPayload,
        highRiskPayloadLocked: false,
        targets: entry && entry.targets,
        limits: map(spec.constraints)[op],
      });
    });
  } else if (scope === "all_standard") {
    form.items = tiers.filter((t) => t && t.tier === TIER_STANDARD).map((t) => item(str(t.operation), TIER_STANDARD, {
      checked: true,
      escalatable: Boolean(t.escalatable),
      escalationDescription: t.escalation_description,
      highRiskPayloadRequested: false,
      highRiskPayloadChecked: false,
      highRiskPayloadLocked: true,
    }));
  } else if (scope === "providers") {
    form.itemKind = "providers";
    form.items = list(spec.providers).map((p) => item(p, TIER_STANDARD, { label: p + " (standard operations)", checked: true }));
  } else if (scope === "request") {
    form.itemKind = "request";
    const target = map(d.target_request);
    form.targetMissing = target.exists === false;
    form.items = (Array.isArray(target.operations) ? target.operations : []).map((op) => {
      const opName = str(op && op.operation);
      const entry = tierEntryFor(opName, tiers);
      const tier = str(op && op.tier) || (entry ? str(entry.tier) : TIER_OPT_IN);
      const reason = str(op && op.reason);
      const label = reason ? opName + " — " + reason : opName;
      return item(opName, tier, isHighRiskTier(tier)
        ? { label, reason, checked: true, escalationDescription: entry ? entry.escalation_description : "", targets: entry && entry.targets, limits: map(spec.constraints)[opName] }
        : { locked: true, checked: true });
    });
  }
  return form;
}

function num(value) { const n = Number(value); return Number.isFinite(n) && n > 0 ? String(n) : ""; }

export function parseList(text) {
  const seen = new Set(); const out = [];
  for (const part of str(text).split(/[,\s]+/)) {
    const v = part.trim();
    if (v && !seen.has(v)) { seen.add(v); out.push(v); }
  }
  return out;
}

// itemLimits is the allowlist an item's fields hold now.
function itemLimits(entry) {
  const out = {};
  for (const [name, text] of Object.entries(map(entry && entry.limits))) {
    const values = parseTargets(text);
    if (values.length) out[name] = values;
  }
  return out;
}

export function setFormLimit(form, key, dimension, text) {
  const entry = ((form && form.items) || []).find((i) => i.key === key);
  if (entry && Object.hasOwn(entry.limits, dimension)) entry.limits[dimension] = str(text);
}

// formLimitItems are the operations whose allowlist Zach can edit now: the
// checked high-risk ones that reach somebody or something.
export function formLimitItems(form) {
  if (!form || form.scope !== "operations") return [];
  return form.items.filter((i) => i.targets && i.checked && (i.highRisk || i.highRiskPayloadChecked));
}

// highRiskWhy is the banner's words for a checked item: who or what it
// reaches when it declares targets, and otherwise why it is high risk. A
// request-scoped token reaches one existing request, so it is never "ANY".
function highRiskWhy(form, entry, fallback) {
  if (!entry.targets) return { why: fallback, unlimited: false };
  const line = targetLine(entry.targets, itemLimits(entry), form.targetNames);
  if (line.kind === "any" && form.scope !== "operations") return { why: fallback, unlimited: false };
  return { why: line.text, unlimited: line.kind === "any" };
}

// formHighRiskItems lists every currently checked high-risk operation or
// escalated payload toggle, with what the Risk Banner says about it:
// unlimited marks one that reaches ANY target.
export function formHighRiskItems(form) {
  const out = [];
  for (const i of (form && form.items) || []) {
    if (!i || !i.checked) continue;
    if (i.highRisk) {
      out.push({ key: i.key, label: i.key, ...highRiskWhy(form, i, i.reason || i.escalationDescription || HIGH_RISK_LABEL), kind: "explicit_opt_in" });
    } else if (i.escalatable && i.highRiskPayloadChecked) {
      out.push({ key: i.key, label: i.key, ...highRiskWhy(form, i, i.escalationDescription || "Escalated high-risk payload"), kind: "escalated_payload" });
    }
  }
  return out;
}

// formNeedsHighRiskConfirmation: true whenever any high-risk operation or
// escalated payload toggle is checked, so the Risk Banner is shown and
// approving sends confirmed_high_risk: true.
export function formNeedsHighRiskConfirmation(form) {
  return formHighRiskItems(form).length > 0;
}

export function isAutoApproveChecked(form) {
  return ((form && form.actions) || []).some((a) => a.action === "auto_approve" && a.checked);
}

// Mutual exclusion: checking auto_approve unchecks exclude_self; checking
// exclude_self unchecks auto_approve.
export function setFormAction(form, action, checked) {
  const entry = ((form && form.actions) || []).find((a) => a.action === action);
  if (!entry) return;
  if (action === "auto_approve" && checked && form.excludeSelfLocked) {
    entry.checked = false;
    return;
  }
  entry.checked = !!checked;
  if (action === "auto_approve" && entry.checked) {
    form.excludeSelf = false;
  }
}

export function setFormExcludeSelf(form, checked) {
  if (form.excludeSelfLocked && !checked) {
    form.excludeSelf = true;
    return;
  }
  form.excludeSelf = !!checked;
  if (form.excludeSelf) {
    const auto = ((form && form.actions) || []).find((a) => a.action === "auto_approve");
    if (auto) auto.checked = false;
  }
}

export function setFormItemChecked(form, key, checked) {
  const entry = ((form && form.items) || []).find((i) => i.key === key);
  if (!entry || entry.locked) return;
  entry.checked = !!checked;
  if (!entry.checked && entry.escalatable) {
    entry.highRiskPayloadChecked = false;
  }
}

export function setFormHighRiskPayload(form, key, checked) {
  const entry = ((form && form.items) || []).find((i) => i.key === key);
  if (!entry || !entry.escalatable || entry.highRiskPayloadLocked || !entry.checked) return;
  entry.highRiskPayloadChecked = !!checked;
}

// formIsModified reports whether Zach has changed anything from the initial
// ask, so the collapsed narrowing drawer can show a subtle indicator.
export function formIsModified(form, detail) {
  const initial = approvalFormModel(detail);
  if (form.items.length !== initial.items.length) return true;
  for (let i = 0; i < form.items.length; i += 1) {
    const a = form.items[i]; const b = initial.items[i];
    if (a.checked !== b.checked || a.highRiskPayloadChecked !== b.highRiskPayloadChecked) return true;
    if (!sameLimits(itemLimits(a), itemLimits(b))) return true;
  }
  for (let i = 0; i < form.actions.length; i += 1) {
    if (form.actions[i].checked !== initial.actions[i].checked) return true;
  }
  if (form.excludeSelf !== initial.excludeSelf) return true;
  if (str(form.maxApprovals).trim() !== initial.maxApprovals) return true;
  if (str(form.maxMutations).trim() !== initial.maxMutations) return true;
  if (str(form.maxMutationsPerRequest).trim() !== initial.maxMutationsPerRequest) return true;
  if (str(form.ttl).trim() !== initial.ttl) return true;
  if (!sameList(sorted(parseList(form.accounts)), sorted(parseList(initial.accounts)))) return true;
  if (!sameList(sorted(parseList(form.proposerTokenIds)), sorted(parseList(initial.proposerTokenIds)))) return true;
  if (!sameList(sorted(parseList(form.proposerPrincipals)), sorted(parseList(initial.proposerPrincipals)))) return true;
  if (str(form.note).trim() !== "") return true;
  return false;
}

function sameLimits(a, b) {
  const names = [...new Set([...Object.keys(a), ...Object.keys(b)])];
  return names.every((name) => sameList(sorted(a[name] || []), sorted(b[name] || [])));
}

// constraintsOverride is the constraints an approval sends: every checked
// operation's, once any of them differs from what was asked (the server
// compares normalized values and refuses a wider list).
function constraintsOverride(items) {
  const constraints = {};
  let changed = false;
  for (const i of items) {
    if (!i.checked || !i.targets) continue;
    const limits = itemLimits(i);
    for (const [name, asked] of Object.entries(i.askedLimits)) {
      if (list(asked).length && !limits[name]) return { error: i.key + " " + name + " was asked for limited to " + list(asked).join(", ") + ": shorten the list, or uncheck the operation" };
    }
    if (!sameLimits(limits, i.askedLimits)) changed = true;
    if (Object.keys(limits).length) constraints[i.key] = limits;
  }
  return changed ? { constraints } : {};
}

function sameList(a, b) { return a.length === b.length && a.every((v, i) => v === b[i]); }
function sorted(values) { return [...values].sort(); }

function capOverride(name, raw, requested, body) {
  const text = str(raw).trim();
  const req = Number(requested) || 0;
  if (text === "") return undefined; // blank keeps what was asked
  const n = Number(text);
  if (!Number.isInteger(n) || n < 0) return name + " must be a whole number";
  if (n === req) return undefined;
  if (req > 0 && (n === 0 || n > req)) return name + " may narrow the requested " + req + ", not widen it";
  body[name] = n;
  return undefined;
}

// approvalPayload turns the form into the body of POST .../approve, or an
// error to show. It sends only what narrows the request, plus the opt-ins.
export function approvalPayload(form, detail, via) {
  const d = map(detail);
  const token = map(d.approval_token);
  const requested = map(token.requested);
  const spec = map(requested.spec);
  const body = { decided_via: via || "web" };
  const items = form.items || [];
  const checked = items.filter((i) => i.checked).map((i) => i.key);
  const highRiskChecked = items.filter((i) => i.highRisk && i.checked);
  const escalatedChecked = items.filter((i) => i.checked && i.escalatable && i.highRiskPayloadChecked).map((i) => i.key);

  if (form.scope === "request") {
    if (form.targetMissing) return { error: "The request this token names no longer exists; deny it." };
    const missing = items.filter((i) => i.highRisk && !i.checked).map((i) => i.key);
    if (missing.length) return { error: "The request contains " + missing.join(", ") + ": check it to approve, or deny." };
    if (highRiskChecked.length) body.operations = sorted(highRiskChecked.map((i) => i.key));
  } else if (form.scope === "operations") {
    if (!checked.length) return { error: "Check at least one operation, or deny." };
    body.operations = sorted(checked);
    body.high_risk_operations = sorted(escalatedChecked);
    const limits = constraintsOverride(items);
    if (limits.error) return { error: limits.error };
    if (limits.constraints) body.constraints = limits.constraints;
  } else if (form.scope === "all_standard") {
    if (!checked.length) return { error: "Check at least one operation, or deny." };
    if (checked.length < items.length) { body.scope = "operations"; body.operations = sorted(checked); }
  } else if (form.scope === "providers") {
    if (!checked.length) return { error: "Check at least one provider, or deny." };
    if (checked.length < items.length) body.providers = sorted(checked);
  }
  if (formNeedsHighRiskConfirmation(form)) {
    body.confirmed_high_risk = true;
  }

  const actions = (form.actions || []).filter((a) => a.checked).map((a) => a.action);
  if (!actions.length) return { error: "Check at least one action, or deny." };
  if (actions.includes("auto_approve") && form.excludeSelf) {
    return { error: "auto_approve and exclude_self cannot both be enabled." };
  }
  if (!sameList(sorted(actions), sorted(list(requested.actions)))) body.actions = sorted(actions);

  for (const [key, text, requestedList] of [
    ["accounts", form.accounts, list(spec.accounts)],
    ["proposer_token_ids", form.proposerTokenIds, list(spec.proposer_token_ids)],
    ["proposer_principals", form.proposerPrincipals, list(spec.proposer_principals)],
  ]) {
    const values = sorted(parseList(text));
    if (!values.length) {
      if (requestedList.length) return { error: key.replace(/_/g, " ") + " may narrow what was asked, not drop it" };
      continue;
    }
    if (!sameList(values, sorted(requestedList))) {
      if (requestedList.length && !values.every((v) => requestedList.includes(v))) return { error: key.replace(/_/g, " ") + " may narrow the requested " + requestedList.join(", ") + ", not widen it" };
      body[key] = values;
    }
  }
  if (form.excludeSelf && !spec.exclude_self) body.exclude_self = true;
  for (const [name, raw, req] of [
    ["max_approvals", form.maxApprovals, spec.max_approvals],
    ["max_mutations", form.maxMutations, spec.max_mutations],
    ["max_mutations_per_request", form.maxMutationsPerRequest, spec.max_mutations_per_request],
  ]) {
    const err = capOverride(name, raw, req, body);
    if (err) return { error: err };
  }
  const ttl = str(form.ttl).trim();
  if (ttl && ttl !== formatTTL(requested.ttl_seconds)) {
    const seconds = ttlSeconds(ttl);
    if (!seconds) return { error: "TTL must look like 30m, 2h or 7d" };
    if (seconds > Number(requested.ttl_seconds || 0)) return { error: "TTL may shorten the requested " + formatTTL(requested.ttl_seconds) + ", not lengthen it" };
    body.ttl = ttl;
  }
  const note = str(form.note).trim();
  if (note) body.note = note;
  return { body };
}

export function denyPayload(note, via) {
  const body = { decided_via: via || "web" };
  const text = str(note).trim();
  if (text) body.note = text;
  return body;
}

// ttlSeconds parses what the API's parseApprovalTTL takes (whole days, or
// a Go duration in h/m/s), 0 when it cannot.
export function ttlSeconds(text) {
  const raw = str(text).trim();
  let m = /^(\d+)d$/.exec(raw);
  if (m) return Number(m[1]) * 86400;
  if (!/^(\d+(\.\d+)?(h|m|s))+$/.test(raw)) return 0;
  let total = 0;
  for (const part of raw.matchAll(/(\d+(?:\.\d+)?)(h|m|s)/g)) total += Number(part[1]) * { h: 3600, m: 60, s: 1 }[part[2]];
  return Math.floor(total);
}

// ttlChoices is the TTL selector: the presets no longer than what was asked,
// plus the asked TTL itself.
export function ttlChoices(requestedSeconds) {
  const max = Number(requestedSeconds) || 0;
  const out = TTL_PRESETS.filter((p) => !max || ttlSeconds(p) <= max);
  const asked = formatTTL(max);
  if (asked && !out.includes(asked)) out.push(asked);
  return out.sort((a, b) => ttlSeconds(a) - ttlSeconds(b));
}

// --- the audit log ---------------------------------------------------------------

export function auditRows(uses) {
  return (Array.isArray(uses) ? uses : []).map((u) => ({
    at: str(u.created_at), action: str(u.action), requestId: str(u.request_id), mutationId: str(u.mutation_id),
    requestHref: u.request_id ? "/mutation-review/requests/" + encodeURIComponent(str(u.request_id)) : "",
    allowed: !!u.allowed, outcome: u.allowed ? "allowed" : "refused", reason: str(u.refusal_reason), client: str(u.client_name),
  }));
}
