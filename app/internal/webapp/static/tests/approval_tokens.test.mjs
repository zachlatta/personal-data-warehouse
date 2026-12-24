import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import * as T from "../approval_token_view.js";
import { approvalTokenBadge } from "../approval_token_link.js";

const TIERS = [
  { operation: "gmail.archive_threads", tier: "standard", escalatable: false, escalation_description: "" },
  {
    operation: "gmail.modify_thread_labels",
    tier: "standard",
    escalatable: true,
    escalation_description: "Moving threads to Trash or Spam",
  },
  {
    operation: "calendar.create_event",
    tier: "standard",
    escalatable: true,
    escalation_description: "Emailing attendees (send_updates != none)",
  },
  {
    operation: "google_drive.create_folder",
    tier: "standard",
    escalatable: true,
    escalation_description: "Sharing the folder on creation (initial_permissions)",
  },
  { operation: "gmail.send_email", tier: "explicit_opt_in", escalatable: false, escalation_description: "" },
  { operation: "google_drive.add_permission", tier: "explicit_opt_in", escalatable: false, escalation_description: "" },
  { operation: "onepassword.get_credential", tier: "forbidden", escalatable: false, escalation_description: "" },
];

function detail(spec, extra = {}) {
  const reqExtra = extra.requested || {};
  return {
    approval_token: {
      id: "abcdefgh23456712", status: "pending", effective_status: "pending",
      requested_by_client: "codex", requested_by_token_id: "tok_alice", requested_by_principal: "workflow:inbox",
      reason: "Clean up the inbox for bob@example.com",
      requested: {
        spec: { max_approvals: 0, max_mutations: 0, max_mutations_per_request: 0, ...spec },
        actions: ["approve", "reject"],
        ttl_seconds: 3600,
        high_risk: [],
        high_risk_operations: [],
        ...reqExtra,
      },
      ...extra.token,
    },
    delegation_tiers: TIERS,
    target_request: extra.target || null,
    uses: [],
  };
}

test("groupApprovalTokens splits pending, live and history by effective status", () => {
  const groups = T.groupApprovalTokens([
    { id: "a", status: "pending", effective_status: "pending" },
    { id: "b", status: "pending", effective_status: "request_expired" },
    { id: "c", status: "approved", effective_status: "approved" },
    { id: "d", status: "active", effective_status: "active" },
    { id: "e", status: "active", effective_status: "expired" },
    { id: "f", status: "denied", effective_status: "denied" },
    { id: "g", status: "revoked", effective_status: "revoked" },
    { id: "h", status: "withdrawn", effective_status: "withdrawn" },
  ]);
  assert.deepEqual(groups.pending.map((t) => t.id), ["a"]);
  assert.deepEqual(groups.active.map((t) => t.id), ["c", "d"]);
  assert.deepEqual(groups.history.map((t) => t.id), ["b", "e", "f", "g", "h"]);
  assert.equal(T.statusTone("withdrawn"), "muted");
  assert.equal(T.isGrantedToken({ status: "withdrawn", granted: { spec: { scope: "operations" } } }), false);
  assert.equal(T.pendingCount([{ effective_status: "pending" }, { effective_status: "withdrawn" }, { effective_status: "active" }]), 1);
});

test("formatTTL and ttlSeconds round-trip the API's ttl spellings", () => {
  assert.equal(T.formatTTL(900), "15m");
  assert.equal(T.formatTTL(3600), "1h");
  assert.equal(T.formatTTL(7 * 86400), "7d");
  assert.equal(T.formatTTL(0), "");
  assert.equal(T.ttlSeconds("4h"), 4 * 3600);
  assert.equal(T.ttlSeconds("1h30m"), 5400);
  assert.equal(T.ttlSeconds("7d"), 7 * 86400);
  assert.equal(T.ttlSeconds("soon"), 0);
  assert.deepEqual(T.ttlChoices(4 * 3600), ["15m", "1h", "4h"]);
  assert.deepEqual(T.ttlChoices(5400), ["15m", "1h", "90m"]);
});

test("remainingText and usageProgress describe a live token", () => {
  const now = Date.parse("2026-12-20T12:00:00Z");
  assert.equal(T.remainingText("2026-12-20T12:42:00Z", now), "42m left");
  assert.equal(T.remainingText("2026-12-20T14:30:00Z", now), "2h 30m left");
  assert.equal(T.remainingText("2026-12-20T11:00:00Z", now), "expired");
  const usage = T.usageProgress({ approvals_used: 2, mutations_used: 7, granted: { spec: { max_approvals: 5, max_mutations: 0 } } });
  assert.equal(usage[0].text, "2 / 5 approvals");
  assert.equal(usage[0].ratio, 0.4);
  assert.equal(usage[1].text, "7 / ∞ mutations");
});

test("requested operations including high-risk start pre-checked with Risk Banner active, and unchecking drops confirmed_high_risk", () => {
  const d = detail({ scope: "operations", operations: ["gmail.archive_threads", "gmail.send_email"] });
  const form = T.approvalFormModel(d);
  const byKey = Object.fromEntries(form.items.map((i) => [i.key, i]));
  assert.equal(byKey["gmail.archive_threads"].checked, true);
  assert.equal(byKey["gmail.send_email"].checked, true, "requested explicit opt-in operation starts pre-checked");
  assert.equal(byKey["gmail.send_email"].highRisk, true);
  assert.equal(byKey["gmail.send_email"].badge, T.HIGH_RISK_LABEL);
  assert.equal(T.formNeedsHighRiskConfirmation(form), true);
  assert.deepEqual(T.formHighRiskItems(form).map((i) => i.key), ["gmail.send_email"]);

  // Approving as shown emits confirmed_high_risk: true and explicit empty high_risk_operations.
  assert.deepEqual(T.approvalPayload(form, d, "inline").body, {
    decided_via: "inline", operations: ["gmail.archive_threads", "gmail.send_email"], high_risk_operations: [], confirmed_high_risk: true,
  });

  // Unchecking the high-risk op hides the Risk Banner and drops confirmed_high_risk.
  T.setFormItemChecked(form, "gmail.send_email", false);
  assert.equal(T.formNeedsHighRiskConfirmation(form), false);
  assert.deepEqual(T.formHighRiskItems(form), []);
  assert.deepEqual(T.approvalPayload(form, d, "web").body, {
    decided_via: "web", operations: ["gmail.archive_threads"], high_risk_operations: [],
  });
});

test("mixed explicit opt-in and escalatable op explicitly sends high_risk_operations: [] when payload toggle is unchecked", () => {
  const d = detail({ scope: "operations", operations: ["gmail.send_email", "calendar.create_event"] });
  const form = T.approvalFormModel(d);
  assert.deepEqual(T.formHighRiskItems(form).map((i) => i.key), ["gmail.send_email"]);
  assert.deepEqual(T.approvalPayload(form, d, "web").body, {
    decided_via: "web",
    operations: ["calendar.create_event", "gmail.send_email"],
    high_risk_operations: [],
    confirmed_high_risk: true,
  });

  // Also when high_risk_operations was requested and Zach unchecks the payload toggle while keeping gmail.send_email checked.
  const asked = detail(
    { scope: "operations", operations: ["gmail.send_email", "calendar.create_event"] },
    { requested: { high_risk_operations: ["calendar.create_event"] } },
  );
  const askedForm = T.approvalFormModel(asked);
  T.setFormHighRiskPayload(askedForm, "calendar.create_event", false);
  assert.deepEqual(T.formHighRiskItems(askedForm).map((i) => i.key), ["gmail.send_email"]);
  assert.deepEqual(T.approvalPayload(askedForm, asked, "web").body, {
    decided_via: "web",
    operations: ["calendar.create_event", "gmail.send_email"],
    high_risk_operations: [],
    confirmed_high_risk: true,
  });
});

test("narrowing drawer starts collapsed by default on the form model", () => {
  assert.equal(T.NARROWING_DRAWER_DEFAULT_OPEN, false);
  for (const d of [
    detail({ scope: "operations", operations: ["gmail.archive_threads"] }),
    detail({ scope: "operations", operations: ["gmail.send_email"] }),
    detail({ scope: "providers", providers: ["gmail"] }),
    detail({ scope: "all_standard" }),
  ]) {
    assert.equal(T.approvalFormModel(d).narrowOpen, false);
  }
});

test("an unclassified operation is treated as high risk and starts checked as asked", () => {
  assert.equal(T.tierFor("future.unknown_op", TIERS), "explicit_opt_in");
  const form = T.approvalFormModel(detail({ scope: "operations", operations: ["future.unknown_op"] }));
  assert.equal(form.items[0].highRisk, true);
  assert.equal(form.items[0].checked, true);
  assert.equal(T.formNeedsHighRiskConfirmation(form), true);
});

test("escalatable standard operations expose escalation_description and emit high_risk_operations cleanly", () => {
  // Requested with calendar.create_event in high_risk_operations, google_drive.create_folder standard-only.
  const d = detail(
    { scope: "operations", operations: ["calendar.create_event", "google_drive.create_folder", "gmail.archive_threads"] },
    { requested: { high_risk_operations: ["calendar.create_event"] } },
  );
  const form = T.approvalFormModel(d);
  const cal = form.items.find((i) => i.key === "calendar.create_event");
  const drive = form.items.find((i) => i.key === "google_drive.create_folder");
  const archive = form.items.find((i) => i.key === "gmail.archive_threads");

  assert.equal(cal.escalatable, true);
  assert.equal(cal.escalationDescription, "Emailing attendees (send_updates != none)");
  assert.equal(cal.highRiskPayloadRequested, true);
  assert.equal(cal.highRiskPayloadChecked, true);

  assert.equal(drive.escalatable, true);
  assert.equal(drive.escalationDescription, "Sharing the folder on creation (initial_permissions)");
  assert.equal(drive.highRiskPayloadRequested, false);
  assert.equal(drive.highRiskPayloadChecked, false);

  assert.equal(archive.escalatable, false);

  // Risk banner lists calendar.create_event with its escalation_description.
  assert.equal(T.formNeedsHighRiskConfirmation(form), true);
  assert.deepEqual(T.formHighRiskItems(form), [
    { key: "calendar.create_event", label: "calendar.create_event", why: "Emailing attendees (send_updates != none)", unlimited: false, kind: "escalated_payload" },
  ]);
  assert.deepEqual(T.approvalPayload(form, d, "web").body, {
    decided_via: "web",
    operations: ["calendar.create_event", "gmail.archive_threads", "google_drive.create_folder"],
    high_risk_operations: ["calendar.create_event"],
    confirmed_high_risk: true,
  });

  // Checking google_drive.create_folder's escalated payload adds it to high_risk_operations.
  T.setFormHighRiskPayload(form, "google_drive.create_folder", true);
  assert.deepEqual(T.approvalPayload(form, d, "web").body.high_risk_operations, [
    "calendar.create_event",
    "google_drive.create_folder",
  ]);

  // Unchecking the parent operation clears its escalated payload toggle too.
  T.setFormItemChecked(form, "calendar.create_event", false);
  assert.equal(cal.highRiskPayloadChecked, false);
  T.setFormHighRiskPayload(form, "google_drive.create_folder", false);
  assert.equal(T.formNeedsHighRiskConfirmation(form), false);
  assert.deepEqual(T.approvalPayload(form, d, "web").body, {
    decided_via: "web",
    operations: ["gmail.archive_threads", "google_drive.create_folder"],
    high_risk_operations: [],
  });
});

test("escalatable toggles are locked off for all_standard scope", () => {
  const d = detail({ scope: "all_standard" });
  const form = T.approvalFormModel(d);
  const cal = form.items.find((i) => i.key === "calendar.create_event");
  assert.equal(cal.escalatable, true);
  assert.equal(cal.highRiskPayloadLocked, true);
  assert.equal(cal.highRiskPayloadChecked, false);
  T.setFormHighRiskPayload(form, "calendar.create_event", true);
  assert.equal(cal.highRiskPayloadChecked, false);
});

test("a request-scoped token starts with high-risk operations checked and Risk Banner active", () => {
  const d = detail({ scope: "request", request_id: "req_1" }, { target: {
    id: "req_1", exists: true,
    operations: [{ operation: "gmail.archive_threads", provider: "gmail", tier: "standard" }, { operation: "gmail.send_email", provider: "gmail", tier: "explicit_opt_in" }],
  } });
  const form = T.approvalFormModel(d);
  const [archive, send] = form.items;
  assert.equal(archive.locked, true);
  assert.equal(archive.checked, true);
  assert.equal(send.checked, true);
  assert.equal(T.formNeedsHighRiskConfirmation(form), true);
  assert.deepEqual(T.approvalPayload(form, d).body, { decided_via: "web", operations: ["gmail.send_email"], confirmed_high_risk: true });

  // Unchecking the high-risk op on a request-scoped grant blocks approval (must deny or re-check).
  T.setFormItemChecked(form, "gmail.send_email", false);
  assert.match(T.approvalPayload(form, d).error, /contains gmail.send_email/);

  const standardOnly = detail({ scope: "request", request_id: "req_2" }, { target: { id: "req_2", exists: true, operations: [{ operation: "gmail.archive_threads", provider: "gmail", tier: "standard" }] } });
  assert.deepEqual(T.approvalPayload(T.approvalFormModel(standardOnly), standardOnly).body, { decided_via: "web" });
  const gone = detail({ scope: "request", request_id: "req_3" }, { target: { id: "req_3", exists: false, operations: [] } });
  assert.match(T.approvalPayload(T.approvalFormModel(gone), gone).error, /no longer exists/);
});

test("all_standard narrows to operations only when some are unchecked", () => {
  const d = detail({ scope: "all_standard" });
  const form = T.approvalFormModel(d);
  assert.deepEqual(form.items.map((i) => i.key), [
    "gmail.archive_threads",
    "gmail.modify_thread_labels",
    "calendar.create_event",
    "google_drive.create_folder",
  ]);
  assert.ok(form.items.every((i) => i.checked && !i.highRisk));
  assert.deepEqual(T.approvalPayload(form, d).body, { decided_via: "web" });
  form.items[1].checked = false;
  assert.deepEqual(T.approvalPayload(form, d).body, {
    decided_via: "web",
    scope: "operations",
    operations: ["calendar.create_event", "gmail.archive_threads", "google_drive.create_folder"],
  });
  form.items.forEach((i) => { i.checked = false; });
  assert.match(T.approvalPayload(form, d).error, /at least one operation/);
});

test("providers narrow to a subset", () => {
  const d = detail({ scope: "providers", providers: ["gmail", "slack"] });
  const form = T.approvalFormModel(d);
  assert.deepEqual(T.approvalPayload(form, d).body, { decided_via: "web" });
  form.items.find((i) => i.key === "slack").checked = false;
  assert.deepEqual(T.approvalPayload(form, d).body, { decided_via: "web", providers: ["gmail"] });
});

test("auto_approve and exclude_self are mutually exclusive in the form model", () => {
  const d = detail(
    { scope: "operations", operations: ["gmail.archive_threads"] },
    { requested: { actions: ["auto_approve", "approve"] } },
  );
  const form = T.approvalFormModel(d);
  assert.equal(T.isAutoApproveChecked(form), true);
  assert.equal(form.excludeSelf, false);

  // Enabling exclude_self unchecks auto_approve.
  T.setFormExcludeSelf(form, true);
  assert.equal(form.excludeSelf, true);
  assert.equal(T.isAutoApproveChecked(form), false);
  assert.deepEqual(T.approvalPayload(form, d, "web").body, {
    decided_via: "web", operations: ["gmail.archive_threads"], high_risk_operations: [], actions: ["approve"], exclude_self: true,
  });

  // Re-enabling auto_approve unchecks exclude_self.
  T.setFormAction(form, "auto_approve", true);
  assert.equal(T.isAutoApproveChecked(form), true);
  assert.equal(form.excludeSelf, false);
  assert.deepEqual(T.approvalPayload(form, d, "web").body, {
    decided_via: "web", operations: ["gmail.archive_threads"], high_risk_operations: [],
  });

  // Manually forcing both reports an error.
  form.excludeSelf = true;
  assert.match(T.approvalPayload(form, d, "web").error, /auto_approve and exclude_self/);
});

test("the narrowing payload sends only what narrows, and refuses widening", () => {
  const d = detail({ scope: "operations", operations: ["gmail.archive_threads"], accounts: ["alice@example.com", "bob@example.com"], max_approvals: 10 });
  const form = T.approvalFormModel(d);
  assert.equal(form.ttl, "1h");
  assert.equal(form.maxApprovals, "10");
  assert.equal(T.formIsModified(form, d), false);
  form.actions.find((a) => a.action === "reject").checked = false;
  form.accounts = "bob@example.com";
  form.proposerPrincipals = "workflow:inbox";
  form.excludeSelf = true;
  form.maxApprovals = "3";
  form.maxMutationsPerRequest = "25";
  form.ttl = "15m";
  form.note = "  only bob's mail  ";
  assert.equal(T.formIsModified(form, d), true);
  assert.deepEqual(T.approvalPayload(form, d, "web").body, {
    decided_via: "web", operations: ["gmail.archive_threads"], high_risk_operations: [], actions: ["approve"],
    accounts: ["bob@example.com"], proposer_principals: ["workflow:inbox"], exclude_self: true,
    max_approvals: 3, max_mutations_per_request: 25, ttl: "15m", note: "only bob's mail",
  });

  for (const [field, value, pattern] of [
    ["maxApprovals", "20", /narrow the requested 10/],
    ["maxApprovals", "0", /narrow the requested 10/],
    ["ttl", "4h", /shorten the requested 1h/],
    ["accounts", "carol@example.com", /not widen/],
    ["accounts", "", /not drop/],
  ]) {
    const f = T.approvalFormModel(d);
    f[field] = value;
    assert.match(T.approvalPayload(f, d).error, pattern, field + "=" + value);
  }
  const noActions = T.approvalFormModel(d);
  noActions.actions.forEach((a) => { a.checked = false; });
  assert.match(T.approvalPayload(noActions, d).error, /at least one action/);
});

test("denyPayload carries the note and the surface", () => {
  assert.deepEqual(T.denyPayload("  not now ", "inline"), { decided_via: "inline", note: "not now" });
  assert.deepEqual(T.denyPayload("", ""), { decided_via: "web" });
});

test("approvalTokenBadge marks only a temporary token's approval", () => {
  assert.deepEqual(approvalTokenBadge({ approved_by: "approval-token:abcdefgh23456712" }), {
    id: "abcdefgh23456712", shortId: "abcdefgh", label: "Approved by temporary token abcdefgh", href: "/approval-tokens/abcdefgh23456712",
  });
  for (const approvedBy of ["app:web", "policy:inbox-archive", "", undefined, "approval-token:"]) {
    assert.equal(approvalTokenBadge({ approved_by: approvedBy }), null, String(approvedBy));
  }
});

test("constraintChips, tokenHasAutoApprove, and tokenHasHighRisk summarize badges cleanly", () => {
  assert.deepEqual(T.constraintChips({
    max_approvals: 10, max_mutations: 50, max_mutations_per_request: 5,
    accounts: ["alice@example.com"], proposer_principals: ["workflow:inbox"], exclude_self: true,
  }), [
    "max 10 approvals",
    "max 50 mutations",
    "max 5 per request",
    "account: alice@example.com",
    "proposer: workflow:inbox",
    "exclude self",
  ]);
  assert.deepEqual(T.constraintChips({}), []);

  assert.equal(T.tokenHasAutoApprove({ status: "pending", requested: { actions: ["auto_approve"] } }), true);
  assert.equal(T.tokenHasAutoApprove({ status: "active", granted: { spec: { scope: "operations" }, actions: ["approve"] }, requested: { actions: ["auto_approve", "approve"] } }), false);
  assert.equal(T.tokenHasAutoApprove({ status: "active", granted: { spec: { scope: "operations" }, actions: ["auto_approve"] } }), true);

  assert.equal(T.tokenHasHighRisk({ requested: { high_risk: ["gmail.send_email"] }, granted: { high_risk: [] } }), true);
  assert.equal(T.tokenHasHighRisk({ requested: { high_risk: [] }, granted: { high_risk: ["calendar.create_event"] } }), true);
  assert.equal(T.tokenHasHighRisk({ requested: { high_risk: [] }, granted: { high_risk: [] } }), false);
});

test("scopeSummary, capsSummary, requesterText and auditRows read the wire shape", () => {
  assert.equal(T.scopeSummary({ scope: "providers", providers: ["gmail"], accounts: ["alice@example.com"], exclude_self: true }),
    "standard operations of gmail · accounts alice@example.com · not its own requester's proposals");
  assert.equal(T.capsSummary({ max_approvals: 3, max_mutations: 0, max_mutations_per_request: 10 }), "≤ 3 approvals · ≤ 10 per request");
  assert.equal(T.requesterText({ requested_by_client: "codex", requested_by_token_id: "tok_alice", requested_by_principal: "" }), "codex · token tok_alice");
  const rows = T.auditRows([{ created_at: "2026-12-20T12:00:00Z", action: "approve", request_id: "req 1", allowed: false, refusal_reason: "outside scope", client_name: "codex" }]);
  assert.deepEqual(rows[0], {
    at: "2026-12-20T12:00:00Z", action: "approve", requestId: "req 1", mutationId: "", requestHref: "/mutation-review/requests/req%201",
    allowed: false, outcome: "refused", reason: "outside scope", client: "codex",
  });
});

test("a standard operation whose payload shares is opt-in in a request target, labelled with why", () => {
  const reason = "google_drive.create_folder with initial_permissions shares the folder and requires explicit opt-in";
  const d = detail({ scope: "request", request_id: "req_2" }, { target: {
    id: "req_2", exists: true,
    operations: [{ operation: "google_drive.create_folder", provider: "google_drive", tier: "explicit_opt_in", reason }],
  } });
  const form = T.approvalFormModel(d);
  const [folder] = form.items;
  assert.equal(folder.highRisk, true);
  assert.equal(folder.checked, true);
  assert.equal(folder.reason, reason);
  assert.match(folder.label, /initial_permissions shares the folder/);
  assert.deepEqual(T.formHighRiskItems(form), [
    { key: "google_drive.create_folder", label: "google_drive.create_folder", why: reason, unlimited: false, kind: "explicit_opt_in" },
  ]);
});

test("the exclude_self hint names proposers as the stronger separation of duties", () => {
  assert.match(T.PROPOSER_FILTER_HINT, /naming the proposers/);
  assert.match(T.PROPOSER_FILTER_HINT, /stronger separation of duties/);
});

test("an auto_approve ask can be approved as asked, and narrowed to review actions", () => {
  const d = detail({ scope: "operations", operations: ["gmail.archive_threads"] });
  d.approval_token.requested.actions = ["auto_approve", "approve"];
  const form = T.approvalFormModel(d);
  assert.deepEqual(form.actions.map((a) => a.action).sort(), ["approve", "auto_approve"]);
  const asked = { decided_via: "web", operations: ["gmail.archive_threads"], high_risk_operations: [] };
  assert.deepEqual(T.approvalPayload(form, d, "web").body, asked);
  T.setFormAction(form, "auto_approve", false);
  assert.deepEqual(T.approvalPayload(form, d, "web").body, { ...asked, actions: ["approve"] });
  const only = detail({ scope: "operations", operations: ["gmail.archive_threads"] });
  only.approval_token.requested.actions = ["auto_approve"];
  assert.deepEqual(T.approvalPayload(T.approvalFormModel(only), only, "web").body, asked);
});

// The server's own lines (approval_constraints.go) and this form's agree.
const SHARED = JSON.parse(fs.readFileSync(new URL("../../../mutations/testdata/target_lines.json", import.meta.url), "utf8"));

test("targetLines says who a spec reaches in the server's words", () => {
  for (const c of SHARED.cases) assert.deepEqual(T.targetLines(c.spec, SHARED.delegation_tiers, {}), c.lines, c.name);
});

const TEXTS = "android_messages.send_message";
function limitDetail(spec, extra) {
  return { ...detail({ scope: "operations", ...spec }, extra), delegation_tiers: SHARED.delegation_tiers, target_names: { "+15555550123": ["Ada Example"] } };
}

test("a high-risk operation with no constraint says ANY until Zach adds an allowlist", () => {
  const d = limitDetail({ operations: [TEXTS, "gmail.archive_threads"] });
  const form = T.approvalFormModel(d);
  assert.deepEqual(T.formHighRiskItems(form), [{ key: TEXTS, label: TEXTS, why: "Send texts to ANY recipient", unlimited: true, kind: "explicit_opt_in" }]);
  assert.deepEqual(T.formLimitItems(form).map((i) => i.key), [TEXTS]);
  assert.equal(T.approvalPayload(form, d).body.constraints, undefined);

  T.setFormLimit(form, TEXTS, "recipient", "+15555550123, +1 555 555 0199");
  const [entry] = T.formHighRiskItems(form);
  // The contact's name stands beside the number, never instead of it.
  assert.equal(entry.why, "Send texts, only to +1 555 555 0123 (Ada Example), +1 555 555 0199");
  assert.equal(entry.unlimited, false);
  assert.equal(T.formIsModified(form, d), true);
  assert.deepEqual(T.approvalPayload(form, d).body.constraints, { [TEXTS]: { recipient: ["+15555550123", "+1 555 555 0199"] } });

  T.setFormItemChecked(form, TEXTS, false);
  assert.deepEqual(T.formLimitItems(form), []);
  assert.equal(T.approvalPayload(form, d).body.constraints, undefined);
});

test("an asked allowlist is kept, can be shortened, and cannot be emptied", () => {
  const d = limitDetail({
    operations: [TEXTS, "gmail.send_email"],
    constraints: { [TEXTS]: { recipient: ["+15555550123", "+15555550199"] }, "gmail.send_email": { recipient: ["user@example.com"] } },
  });
  const form = T.approvalFormModel(d);
  assert.deepEqual(T.formHighRiskItems(form).map((i) => i.unlimited), [false, false]);
  assert.equal(T.approvalPayload(form, d).body.constraints, undefined, "as asked sends nothing");
  T.setFormLimit(form, TEXTS, "recipient", "+15555550123");
  // The other operation's limit goes along: the server replaces the whole.
  assert.deepEqual(T.approvalPayload(form, d).body.constraints, { [TEXTS]: { recipient: ["+15555550123"] }, "gmail.send_email": { recipient: ["user@example.com"] } });
  T.setFormLimit(form, TEXTS, "recipient", " , ");
  assert.match(T.approvalPayload(form, d).error, /android_messages\.send_message recipient was asked for limited to/);
  T.setFormItemChecked(form, TEXTS, false);
  assert.equal(T.approvalPayload(form, d).body.constraints, undefined);
});

test("a calendar allowlist shows only while the emailing payloads are included", () => {
  const op = "calendar.create_event";
  const d = limitDetail({ operations: [op], high_risk_operations: [op] });
  const form = T.approvalFormModel(d);
  assert.equal(T.formHighRiskItems(form)[0].why, "Create calendar events that email ANY attendee");
  T.setFormHighRiskPayload(form, op, false);
  assert.deepEqual(T.formLimitItems(form), []);
  assert.deepEqual(T.formHighRiskItems(form), []);
});

test("a request-scoped token never says ANY, and shows the limit it was asked with", () => {
  const target = { exists: true, operations: [{ operation: TEXTS, tier: "explicit_opt_in" }] };
  const spec = { scope: "request", request_id: "req_1" };
  const plain = T.approvalFormModel(limitDetail(spec, { target }));
  assert.equal(T.formHighRiskItems(plain)[0].why, T.HIGH_RISK_LABEL);
  assert.deepEqual(T.formLimitItems(plain), []);
  const limited = T.approvalFormModel(limitDetail({ ...spec, constraints: { [TEXTS]: { recipient: ["+15555550199"] } } }, { target }));
  assert.equal(T.formHighRiskItems(limited)[0].why, "Send texts, only to +1 555 555 0199");
});

test("limiting an event update says it emails nobody, not only the value typed", () => {
  const op = "calendar.update_event";
  const form = T.approvalFormModel(limitDetail({ operations: [op], high_risk_operations: [op] }));
  assert.equal(T.formHighRiskItems(form)[0].why, "Update calendar events, emailing ANY attendee");
  T.setFormLimit(form, op, "attendee", "user@example.com");
  const [entry] = T.formHighRiskItems(form);
  assert.match(entry.why, /emailing nobody/);
  assert.equal(entry.unlimited, false);
});
