import test from "node:test";
import assert from "node:assert/strict";
import * as T from "../approval_token_view.js";

const TIERS = [
  { operation: "gmail.archive_threads", tier: "standard" },
  { operation: "gmail.modify_thread_labels", tier: "standard" },
  { operation: "gmail.send_email", tier: "explicit_opt_in" },
  { operation: "google_drive.add_permission", tier: "explicit_opt_in" },
  { operation: "onepassword.get_credential", tier: "forbidden" },
];

function detail(spec, extra = {}) {
  return {
    approval_token: {
      id: "abcdefgh23456712", status: "pending", effective_status: "pending",
      requested_by_client: "codex", requested_by_token_id: "tok_alice", requested_by_principal: "workflow:inbox",
      reason: "Clean up the inbox for bob@example.com",
      requested: { spec: { max_approvals: 0, max_mutations: 0, max_mutations_per_request: 0, ...spec }, actions: ["approve", "reject"], ttl_seconds: 3600, high_risk: [] },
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
  ]);
  assert.deepEqual(groups.pending.map((t) => t.id), ["a"]);
  assert.deepEqual(groups.active.map((t) => t.id), ["c", "d"]);
  assert.deepEqual(groups.history.map((t) => t.id), ["b", "e", "f", "g"]);
  assert.equal(T.pendingCount([{ effective_status: "pending" }, { effective_status: "active" }]), 1);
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

test("high-risk operations start unchecked and need a confirmation", () => {
  const d = detail({ scope: "operations", operations: ["gmail.archive_threads", "gmail.send_email"] });
  const form = T.approvalFormModel(d);
  const byKey = Object.fromEntries(form.items.map((i) => [i.key, i]));
  assert.equal(byKey["gmail.archive_threads"].checked, true);
  assert.equal(byKey["gmail.send_email"].checked, false, "an explicit opt-in operation must start unchecked");
  assert.equal(byKey["gmail.send_email"].highRisk, true);
  assert.equal(byKey["gmail.send_email"].badge, T.HIGH_RISK_LABEL);
  assert.equal(T.formNeedsHighRiskConfirmation(form), false);

  // Approving as shown grants only the standard operation.
  assert.deepEqual(T.approvalPayload(form, d, "web").body, { decided_via: "web", operations: ["gmail.archive_threads"] });

  // Checking the high-risk one without confirming is refused here.
  byKey["gmail.send_email"].checked = true;
  assert.equal(T.formNeedsHighRiskConfirmation(form), true);
  assert.match(T.approvalPayload(form, d, "web").error, /Confirm the risk of gmail.send_email/);
  form.confirmedHighRisk = true;
  assert.deepEqual(T.approvalPayload(form, d, "inline").body, {
    decided_via: "inline", operations: ["gmail.archive_threads", "gmail.send_email"], confirmed_high_risk: true,
  });
});

test("an unclassified operation is treated as high risk", () => {
  assert.equal(T.tierFor("future.unknown_op", TIERS), "explicit_opt_in");
  const form = T.approvalFormModel(detail({ scope: "operations", operations: ["future.unknown_op"] }));
  assert.equal(form.items[0].checked, false);
});

test("a request-scoped token needs an opt-in for each high-risk operation in the request", () => {
  const d = detail({ scope: "request", request_id: "req_1" }, { target: {
    id: "req_1", exists: true,
    operations: [{ operation: "gmail.archive_threads", provider: "gmail", tier: "standard" }, { operation: "gmail.send_email", provider: "gmail", tier: "explicit_opt_in" }],
  } });
  const form = T.approvalFormModel(d);
  const [archive, send] = form.items;
  assert.equal(archive.locked, true);
  assert.equal(archive.checked, true);
  assert.equal(send.checked, false);
  assert.match(T.approvalPayload(form, d).error, /contains gmail.send_email/);
  send.checked = true;
  assert.match(T.approvalPayload(form, d).error, /Confirm the risk/);
  form.confirmedHighRisk = true;
  assert.deepEqual(T.approvalPayload(form, d).body, { decided_via: "web", operations: ["gmail.send_email"], confirmed_high_risk: true });

  const standardOnly = detail({ scope: "request", request_id: "req_2" }, { target: { id: "req_2", exists: true, operations: [{ operation: "gmail.archive_threads", provider: "gmail", tier: "standard" }] } });
  assert.deepEqual(T.approvalPayload(T.approvalFormModel(standardOnly), standardOnly).body, { decided_via: "web" });
  const gone = detail({ scope: "request", request_id: "req_3" }, { target: { id: "req_3", exists: false, operations: [] } });
  assert.match(T.approvalPayload(T.approvalFormModel(gone), gone).error, /no longer exists/);
});

test("all_standard narrows to operations only when some are unchecked", () => {
  const d = detail({ scope: "all_standard" });
  const form = T.approvalFormModel(d);
  assert.deepEqual(form.items.map((i) => i.key), ["gmail.archive_threads", "gmail.modify_thread_labels"]);
  assert.ok(form.items.every((i) => i.checked && !i.highRisk));
  assert.deepEqual(T.approvalPayload(form, d).body, { decided_via: "web" });
  form.items[1].checked = false;
  assert.deepEqual(T.approvalPayload(form, d).body, { decided_via: "web", scope: "operations", operations: ["gmail.archive_threads"] });
  form.items[0].checked = false;
  assert.match(T.approvalPayload(form, d).error, /at least one operation/);
});

test("providers narrow to a subset", () => {
  const d = detail({ scope: "providers", providers: ["gmail", "slack"] });
  const form = T.approvalFormModel(d);
  assert.deepEqual(T.approvalPayload(form, d).body, { decided_via: "web" });
  form.items.find((i) => i.key === "slack").checked = false;
  assert.deepEqual(T.approvalPayload(form, d).body, { decided_via: "web", providers: ["gmail"] });
});

test("the narrowing payload sends only what narrows, and refuses widening", () => {
  const d = detail({ scope: "operations", operations: ["gmail.archive_threads"], accounts: ["alice@example.com", "bob@example.com"], max_approvals: 10 });
  const form = T.approvalFormModel(d);
  assert.equal(form.ttl, "1h");
  assert.equal(form.maxApprovals, "10");
  form.actions.find((a) => a.action === "reject").checked = false;
  form.accounts = "bob@example.com";
  form.proposerPrincipals = "workflow:inbox";
  form.excludeSelf = true;
  form.maxApprovals = "3";
  form.maxMutationsPerRequest = "25";
  form.ttl = "15m";
  form.note = "  only bob's mail  ";
  assert.deepEqual(T.approvalPayload(form, d, "web").body, {
    decided_via: "web", operations: ["gmail.archive_threads"], actions: ["approve"],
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
  assert.deepEqual(T.approvalTokenBadge({ approved_by: "approval-token:abcdefgh23456712" }), {
    id: "abcdefgh23456712", shortId: "abcdefgh", label: "Approved by temporary token abcdefgh", href: "/approval-tokens/abcdefgh23456712",
  });
  for (const approvedBy of ["app:web", "policy:inbox-archive", "", undefined, "approval-token:"]) {
    assert.equal(T.approvalTokenBadge({ approved_by: approvedBy }), null, String(approvedBy));
  }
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
  assert.equal(folder.checked, false);
  assert.equal(folder.reason, reason);
  assert.match(folder.label, /initial_permissions shares the folder/);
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
  const asked = { decided_via: "web", operations: ["gmail.archive_threads"] };
  assert.deepEqual(T.approvalPayload(form, d, "web").body, asked);
  form.actions.find((a) => a.action === "auto_approve").checked = false;
  assert.deepEqual(T.approvalPayload(form, d, "web").body, { ...asked, actions: ["approve"] });
  const only = detail({ scope: "operations", operations: ["gmail.archive_threads"] });
  only.approval_token.requested.actions = ["auto_approve"];
  assert.deepEqual(T.approvalPayload(T.approvalFormModel(only), only, "web").body, asked);
});
