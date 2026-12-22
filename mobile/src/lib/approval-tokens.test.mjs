import test from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';

import {
  APPROVAL_TOKEN_ACTOR_PREFIX,
  NARROWING_DRAWER_DEFAULT_OPEN,
  PROPOSER_FILTER_HINT,
  approvalChoiceLabel,
  approvalConstraintChips,
  approvalOperationChoices,
  approvalScopeSummary,
  approvalTargetLines,
  approvalTokenActorBadge,
  approvalTokenBudgets,
  approvalTokenCounts,
  approvalTokenHasAutoApprove,
  approvalTokenIsGranted,
  approvalTokenIsHighRisk,
  approvalTokenSection,
  approvalTokenTimeLabel,
  approvalTokenUseSummary,
  buildApprovalDecision,
  delegationTierFor,
  draftHasHighRisk,
  draftHighRiskItems,
  draftIsModified,
  draftLimitChoices,
  formatDuration,
  groupApprovalTokens,
  initialApprovalDraft,
  setDraftExcludeSelf,
  setDraftLimit,
  toggleDraftAction,
  toggleDraftHighRiskPayload,
  toggleDraftOperation,
  ttlChoices,
} from './approval-tokens.ts';
import {
  approveApprovalToken,
  denyApprovalToken,
  getApprovalToken,
  listApprovalTokens,
  revokeApprovalToken,
} from './api.ts';

test('groupApprovalTokens puts withdrawn in history and renders its label', () => {
  const w = token({ id: 'w1', status: 'withdrawn', effective_status: 'withdrawn' });
  const groups = groupApprovalTokens([token({ id: 'p1' }), w]);
  assert.deepEqual(groups.pending.map((t) => t.id), ['p1']);
  assert.deepEqual(groups.history.map((t) => t.id), ['w1']);
  assert.equal(approvalTokenTimeLabel(w, NOW), 'Withdrawn');
  assert.equal(approvalTokenIsGranted(w), false);
});

const NOW = new Date('2026-12-20T12:00:00Z');

const TIERS = [
  { operation: 'gmail.archive_threads', tier: 'standard', escalatable: false, escalation_description: '' },
  { operation: 'gmail.label_threads', tier: 'standard', escalatable: false, escalation_description: '' },
  {
    operation: 'calendar.create_event',
    tier: 'standard',
    escalatable: true,
    escalation_description: 'Emailing attendees (send_updates != none)',
  },
  {
    operation: 'google_drive.create_folder',
    tier: 'standard',
    escalatable: true,
    escalation_description: 'Sharing the folder on creation (initial_permissions)',
  },
  { operation: 'gmail.send_email', tier: 'explicit_opt_in', escalatable: false, escalation_description: '' },
  { operation: 'slack.send_message', tier: 'explicit_opt_in', escalatable: false, escalation_description: '' },
];

function spec(overrides = {}) {
  return { scope: 'operations', max_approvals: 0, max_mutations: 0, max_mutations_per_request: 0, ...overrides };
}

function token(overrides = {}) {
  const { requested, granted, ...rest } = overrides;
  return {
    id: 'abcdefgh23456789',
    status: 'pending',
    effective_status: 'pending',
    active: false,
    exhausted: false,
    requested_by_client: 'agent-alpha',
    requested_by_token_id: 'tok_example',
    requested_by_principal: 'workflow:example',
    reason: 'Archive the newsletters from this week',
    requested: {
      spec: spec({ operations: ['gmail.archive_threads', 'gmail.label_threads'] }),
      actions: ['approve', 'reject'],
      ttl_seconds: 3600,
      high_risk: null,
      high_risk_operations: null,
      ...requested,
    },
    request_expires_at: '2026-12-21T11:00:00Z',
    granted: { spec: spec({ scope: '' }), actions: [], ttl_seconds: 0, confirmed_high_risk: false, high_risk: null, ...granted },
    decided_at: null,
    decided_by: '',
    decided_via: '',
    decision_note: '',
    expires_at: null,
    claimed_at: null,
    token_prefix: '',
    revoked_at: null,
    revoked_by: '',
    revoke_reason: '',
    use_count: 0,
    approvals_used: 0,
    mutations_used: 0,
    last_used_at: null,
    created_at: '2026-12-20T11:00:00Z',
    updated_at: '2026-12-20T11:00:00Z',
    ...rest,
  };
}

// --- grouping and counts -----------------------------------------------------

test('every effective status lands in exactly one section', () => {
  assert.equal(approvalTokenSection('pending'), 'pending');
  assert.equal(approvalTokenSection('approved'), 'active');
  assert.equal(approvalTokenSection('active'), 'active');
  for (const status of ['expired', 'denied', 'revoked', 'request_expired', 'something_new']) {
    assert.equal(approvalTokenSection(status), 'history', status);
  }
});

test('tokens group by the effective status, not the stored one, and keep the server order', () => {
  const tokens = [
    token({ id: 'p1' }),
    token({ id: 'lapsed', status: 'pending', effective_status: 'request_expired' }),
    token({ id: 'a1', status: 'active', effective_status: 'active', active: true }),
    token({ id: 'unclaimed', status: 'approved', effective_status: 'approved' }),
    token({ id: 'old', status: 'active', effective_status: 'expired' }),
    token({ id: 'd1', status: 'denied', effective_status: 'denied' }),
    token({ id: 'r1', status: 'revoked', effective_status: 'revoked' }),
    token({ id: 'p2' }),
  ];
  const groups = groupApprovalTokens(tokens);
  assert.deepEqual(groups.pending.map((t) => t.id), ['p1', 'p2']);
  assert.deepEqual(groups.active.map((t) => t.id), ['a1', 'unclaimed']);
  assert.deepEqual(groups.history.map((t) => t.id), ['lapsed', 'old', 'd1', 'r1']);
  assert.deepEqual(approvalTokenCounts(tokens), { pending: 2, active: 2 });
});

test('an empty or missing list counts zero', () => {
  assert.deepEqual(groupApprovalTokens([]), { pending: [], active: [], history: [] });
  assert.deepEqual(approvalTokenCounts([]), { pending: 0, active: 0 });
});

// --- formatting ---------------------------------------------------------------

test('durations read in the largest units that matter', () => {
  assert.equal(formatDuration(0), 'less than a minute');
  assert.equal(formatDuration(59), 'less than a minute');
  assert.equal(formatDuration(60), '1m');
  assert.equal(formatDuration(45 * 60), '45m');
  assert.equal(formatDuration(3600), '1h');
  assert.equal(formatDuration(5400), '1h 30m');
  assert.equal(formatDuration(86400), '1d');
  assert.equal(formatDuration(86400 + 4 * 3600 + 59), '1d 4h');
  assert.equal(formatDuration(30 * 86400), '30d');
  assert.equal(formatDuration(-5), 'less than a minute');
});

test('the time label says what the clock means for each status', () => {
  assert.equal(approvalTokenTimeLabel(token(), NOW), 'Request lapses in 23h');
  assert.equal(
    approvalTokenTimeLabel(token({ status: 'active', effective_status: 'active', expires_at: '2026-12-20T12:42:00Z' }), NOW),
    'Expires in 42m',
  );
  assert.equal(
    approvalTokenTimeLabel(token({ status: 'approved', effective_status: 'approved', expires_at: '2026-12-20T13:00:00Z' }), NOW),
    'Expires in 1h · not claimed yet',
  );
  assert.equal(approvalTokenTimeLabel(token({ effective_status: 'expired' }), NOW), 'Expired');
  assert.equal(approvalTokenTimeLabel(token({ effective_status: 'request_expired' }), NOW), 'Request lapsed');
  assert.equal(approvalTokenTimeLabel(token({ effective_status: 'denied' }), NOW), 'Denied');
  assert.equal(approvalTokenTimeLabel(token({ effective_status: 'revoked' }), NOW), 'Revoked');
  assert.equal(approvalTokenTimeLabel(token({ request_expires_at: '2026-12-20T11:59:00Z' }), NOW), 'Request lapsed');
});

test('the scope summary names what the token reaches', () => {
  assert.equal(approvalScopeSummary(spec({ scope: 'request', request_id: 'req_1' })), 'Request req_1');
  assert.equal(
    approvalScopeSummary(spec({ operations: ['gmail.archive_threads', 'gmail.send_email'] })),
    'Operations: gmail.archive_threads, gmail.send_email',
  );
  assert.equal(approvalScopeSummary(spec({ scope: 'providers', providers: ['gmail', 'slack'] })), 'Providers: gmail, slack');
  assert.equal(approvalScopeSummary(spec({ scope: 'all_standard' })), 'All standard operations');
  assert.equal(
    approvalScopeSummary(spec({ scope: 'all_standard', accounts: ['alice@example.com'], exclude_self: true })),
    'All standard operations · accounts alice@example.com · not its own proposals',
  );
  assert.equal(
    approvalScopeSummary(spec({ scope: 'all_standard', proposer_principals: ['workflow:example'] })),
    'All standard operations · proposed by workflow:example',
  );
  assert.equal(approvalScopeSummary(spec({ scope: '' })), 'No scope');
});

test('approvalConstraintChips and badges summarize non-default constraints, auto_approve, and high_risk', () => {
  assert.deepEqual(
    approvalConstraintChips(spec({ max_approvals: 10, accounts: ['alice@example.com'], exclude_self: true })),
    ['max 10 approvals', 'account: alice@example.com', 'exclude self'],
  );
  assert.deepEqual(approvalConstraintChips(spec()), []);

  assert.equal(approvalTokenHasAutoApprove(token({ requested: { actions: ['auto_approve'] } })), true);
  assert.equal(approvalTokenHasAutoApprove(token()), false);
  assert.equal(
    approvalTokenHasAutoApprove(
      token({
        status: 'active',
        requested: { actions: ['auto_approve', 'approve'] },
        granted: { spec: spec({ operations: ['gmail.archive_threads'] }), actions: ['approve'] },
      }),
    ),
    false,
  );
  assert.equal(
    approvalTokenHasAutoApprove(
      token({
        status: 'active',
        granted: { spec: spec({ operations: ['gmail.archive_threads'] }), actions: ['auto_approve'] },
      }),
    ),
    true,
  );

  assert.equal(approvalTokenIsHighRisk(token()), false);
  assert.equal(approvalTokenIsHighRisk(token({ requested: { high_risk: [] } })), false);
  assert.equal(approvalTokenIsHighRisk(token({ requested: { high_risk: ['gmail.send_email'] } })), true);
  assert.equal(approvalTokenIsHighRisk(token({ granted: { high_risk: ['calendar.create_event'] } })), true);
});

test('budgets show what a granted token has used against its caps', () => {
  const active = token({
    status: 'active',
    effective_status: 'active',
    granted: { spec: spec({ max_approvals: 3, max_mutations: 0, max_mutations_per_request: 25 }), actions: ['approve'], ttl_seconds: 3600 },
    approvals_used: 1,
    mutations_used: 4,
  });
  assert.deepEqual(approvalTokenBudgets(active), ['Approvals 1 / 3', 'Mutations 4 · no cap', 'At most 25 per request']);
});

test('a pending token shows the caps it asks for', () => {
  const pending = token({ requested: { spec: spec({ max_approvals: 5, max_mutations: 100, operations: ['gmail.archive_threads'] }) } });
  assert.deepEqual(approvalTokenBudgets(pending), ['Up to 5 approvals', 'Up to 100 mutations']);
  assert.deepEqual(approvalTokenBudgets(token()), ['No approval cap', 'No mutation cap']);
});

test('a granted token can still show the caps it asked for', () => {
  const active = token({
    status: 'active',
    effective_status: 'active',
    requested: { spec: spec({ max_approvals: 5, operations: ['gmail.archive_threads'] }) },
    granted: { spec: spec({ max_approvals: 3 }), actions: ['approve'], ttl_seconds: 3600 },
    approvals_used: 1,
  });
  assert.deepEqual(approvalTokenBudgets(active, 'requested'), ['Up to 5 approvals', 'No mutation cap']);
  assert.deepEqual(approvalTokenBudgets(active, 'granted'), ['Approvals 1 / 3', 'Mutations 0 · no cap']);
});

test('a token is granted once approved, whatever the clock did since; never while pending or denied', () => {
  const grant = { spec: spec({ operations: ['gmail.archive_threads'] }), actions: ['approve'], ttl_seconds: 3600 };
  assert.equal(approvalTokenIsGranted(token()), false);
  assert.equal(approvalTokenIsGranted(token({ effective_status: 'request_expired' })), false);
  assert.equal(approvalTokenIsGranted(token({ status: 'denied', effective_status: 'denied', granted: grant })), false);
  for (const [status, effective] of [['approved', 'approved'], ['active', 'active'], ['active', 'expired'], ['revoked', 'revoked']]) {
    assert.equal(approvalTokenIsGranted(token({ status, effective_status: effective, granted: grant })), true, `${status}/${effective}`);
  }
});

test('a use reads as what the token did, and why it was refused', () => {
  assert.equal(
    approvalTokenUseSummary({ action: 'approve', allowed: true, refusal_reason: '', mutation_count: 3 }),
    'approve · 3 mutations',
  );
  assert.equal(approvalTokenUseSummary({ action: 'reject', allowed: true, refusal_reason: '', mutation_count: 1 }), 'reject · 1 mutation');
  assert.equal(approvalTokenUseSummary({ action: 'cancel', allowed: true, refusal_reason: '', mutation_count: 0 }), 'cancel');
  assert.equal(
    approvalTokenUseSummary({ action: 'approve', allowed: false, refusal_reason: 'outside the granted scope', mutation_count: 0 }),
    'approve refused: outside the granted scope',
  );
  assert.equal(approvalTokenUseSummary({ action: 'expired', allowed: false, refusal_reason: '', mutation_count: 0 }), 'expired refused');
});

// --- the actor badge ------------------------------------------------------------

test('a request a token approved carries an unmistakable badge naming the token', () => {
  assert.equal(APPROVAL_TOKEN_ACTOR_PREFIX, 'approval-token:');
  assert.deepEqual(approvalTokenActorBadge('approval-token:abcdefgh23456789'), {
    tokenId: 'abcdefgh23456789',
    label: 'Approved by temporary token abcdefgh23456789',
  });
  assert.deepEqual(approvalTokenActorBadge('approval-token:abc', 'rejected'), {
    tokenId: 'abc',
    label: 'Denied by temporary token abc',
  });
});

test('a human or policy approval has no token badge', () => {
  for (const value of ['', 'api-reviewer:phone', 'policy:inbox-cleanup', 'approval-token:', 'approval-token:  ', ' approval-token:abc', null, undefined]) {
    assert.equal(approvalTokenActorBadge(value), null, String(value));
  }
});

// --- tiers and operation choices --------------------------------------------------

test('an operation the catalog does not classify is treated as explicit opt-in, as the server does', () => {
  assert.equal(delegationTierFor('gmail.archive_threads', TIERS), 'standard');
  assert.equal(delegationTierFor('gmail.send_email', TIERS), 'explicit_opt_in');
  assert.equal(delegationTierFor('brand_new.operation', TIERS), 'explicit_opt_in');
  assert.equal(delegationTierFor('gmail.archive_threads', []), 'explicit_opt_in');
});

test('requested operations including high-risk start pre-checked with Risk Banner active, and unchecking drops confirmed_high_risk', () => {
  const pending = token({
    requested: {
      spec: spec({ operations: ['gmail.archive_threads', 'gmail.send_email'] }),
      high_risk: ['gmail.send_email'],
    },
  });
  const choices = approvalOperationChoices(pending, TIERS);
  assert.deepEqual(
    choices.map((c) => ({ operation: c.operation, highRisk: c.highRisk, defaultSelected: c.defaultSelected })),
    [
      { operation: 'gmail.archive_threads', highRisk: false, defaultSelected: true },
      { operation: 'gmail.send_email', highRisk: true, defaultSelected: true },
    ],
  );
  let draft = initialApprovalDraft(pending, choices);
  assert.deepEqual(draft.operations, ['gmail.archive_threads', 'gmail.send_email']);
  assert.equal(draftHasHighRisk(draft, choices), true);
  assert.deepEqual(buildApprovalDecision(pending, draft, choices), {
    ok: true,
    input: { operations: ['gmail.archive_threads', 'gmail.send_email'], high_risk_operations: [], confirmed_high_risk: true },
  });

  // Unchecking gmail.send_email hides Risk Banner and drops confirmed_high_risk.
  draft = toggleDraftOperation(draft, choices[1]);
  assert.equal(draftHasHighRisk(draft, choices), false);
  assert.deepEqual(buildApprovalDecision(pending, draft, choices), {
    ok: true,
    input: { operations: ['gmail.archive_threads'], high_risk_operations: [] },
  });
});

test('mixed explicit opt-in and escalatable op explicitly sends high_risk_operations: [] when payload toggle is unchecked', () => {
  const pending = token({
    requested: {
      spec: spec({ operations: ['gmail.send_email', 'calendar.create_event'] }),
      high_risk: ['gmail.send_email'],
    },
  });
  const choices = approvalOperationChoices(pending, TIERS);
  const draft = initialApprovalDraft(pending, choices);
  assert.deepEqual(draftHighRiskItems(draft, choices).map((i) => i.operation), ['gmail.send_email']);
  assert.deepEqual(buildApprovalDecision(pending, draft, choices), {
    ok: true,
    input: {
      operations: ['calendar.create_event', 'gmail.send_email'],
      high_risk_operations: [],
      confirmed_high_risk: true,
    },
  });

  // Unchecking a requested payload toggle while keeping gmail.send_email checked also sends high_risk_operations: [].
  const asked = token({
    requested: {
      spec: spec({ operations: ['gmail.send_email', 'calendar.create_event'] }),
      high_risk: ['calendar.create_event', 'gmail.send_email'],
      high_risk_operations: ['calendar.create_event'],
    },
  });
  const askedChoices = approvalOperationChoices(asked, TIERS);
  const cal = askedChoices.find((c) => c.operation === 'calendar.create_event');
  const narrowed = toggleDraftHighRiskPayload(initialApprovalDraft(asked, askedChoices), cal);
  assert.deepEqual(buildApprovalDecision(asked, narrowed, askedChoices), {
    ok: true,
    input: {
      operations: ['calendar.create_event', 'gmail.send_email'],
      high_risk_operations: [],
      confirmed_high_risk: true,
    },
  });
});

test('narrowing drawer starts collapsed by default on the initial draft', () => {
  assert.equal(NARROWING_DRAWER_DEFAULT_OPEN, false);
  for (const pending of [
    token(),
    token({ requested: { spec: spec({ operations: ['gmail.send_email'] }), high_risk: ['gmail.send_email'] } }),
    token({ requested: { spec: spec({ scope: 'providers', providers: ['gmail'] }) } }),
  ]) {
    const choices = approvalOperationChoices(pending, TIERS);
    assert.equal(initialApprovalDraft(pending, choices).narrowOpen, false);
  }
});

test('escalatable standard operations expose escalation_description and emit high_risk_operations cleanly', () => {
  const pending = token({
    requested: {
      spec: spec({ operations: ['calendar.create_event', 'google_drive.create_folder', 'gmail.archive_threads'] }),
      high_risk: ['calendar.create_event'],
      high_risk_operations: ['calendar.create_event'],
    },
  });
  const choices = approvalOperationChoices(pending, TIERS);
  const cal = choices.find((c) => c.operation === 'calendar.create_event');
  const drive = choices.find((c) => c.operation === 'google_drive.create_folder');
  assert.equal(cal.escalatable, true);
  assert.equal(cal.escalationDescription, 'Emailing attendees (send_updates != none)');
  assert.equal(cal.highRiskPayloadRequested, true);
  assert.equal(drive.escalatable, true);
  assert.equal(drive.highRiskPayloadRequested, false);

  let draft = initialApprovalDraft(pending, choices);
  assert.deepEqual(draft.highRiskOperations, ['calendar.create_event']);
  assert.deepEqual(draftHighRiskItems(draft, choices), [
    { operation: 'calendar.create_event', why: 'Emailing attendees (send_updates != none)', kind: 'escalated_payload' },
  ]);
  assert.deepEqual(buildApprovalDecision(pending, draft, choices), {
    ok: true,
    input: {
      operations: ['calendar.create_event', 'gmail.archive_threads', 'google_drive.create_folder'],
      high_risk_operations: ['calendar.create_event'],
      confirmed_high_risk: true,
    },
  });

  // Enabling google_drive.create_folder escalated payload adds it.
  draft = toggleDraftHighRiskPayload(draft, drive);
  assert.deepEqual(buildApprovalDecision(pending, draft, choices).input.high_risk_operations, [
    'calendar.create_event',
    'google_drive.create_folder',
  ]);

  // Unchecking parent op clears its escalated payload toggle too.
  draft = toggleDraftOperation(draft, cal);
  draft = toggleDraftHighRiskPayload(draft, drive);
  assert.equal(draftHasHighRisk(draft, choices), false);
  assert.deepEqual(buildApprovalDecision(pending, draft, choices), {
    ok: true,
    input: { operations: ['gmail.archive_threads', 'google_drive.create_folder'], high_risk_operations: [] },
  });
});

test('auto_approve and exclude_self are mutually exclusive in the draft model', () => {
  const pending = token({
    requested: {
      spec: spec({ operations: ['gmail.archive_threads'] }),
      actions: ['auto_approve', 'approve'],
    },
  });
  const choices = approvalOperationChoices(pending, TIERS);
  let draft = initialApprovalDraft(pending, choices);
  assert.equal(draft.actions.includes('auto_approve'), true);
  assert.equal(draft.excludeSelf, false);

  draft = setDraftExcludeSelf(draft, true);
  assert.equal(draft.excludeSelf, true);
  assert.equal(draft.actions.includes('auto_approve'), false);
  assert.deepEqual(buildApprovalDecision(pending, draft, choices), {
    ok: true,
    input: { operations: ['gmail.archive_threads'], high_risk_operations: [], actions: ['approve'], exclude_self: true },
  });

  draft = toggleDraftAction(draft, 'auto_approve');
  assert.equal(draft.actions.includes('auto_approve'), true);
  assert.equal(draft.excludeSelf, false);
  assert.deepEqual(buildApprovalDecision(pending, draft, choices), {
    ok: true,
    input: { operations: ['gmail.archive_threads'], high_risk_operations: [] },
  });

  // Manually forcing both returns a validation error.
  const both = { ...draft, excludeSelf: true };
  const err = buildApprovalDecision(pending, both, choices);
  assert.equal(err.ok, false);
  assert.match(err.error, /auto_approve and exclude_self/);
});

test('a request-scoped token starts with high-risk operations checked and Risk Banner active', () => {
  const pending = token({ requested: { spec: spec({ scope: 'request', request_id: 'req_1' }) } });
  const target = ['gmail.archive_threads', 'gmail.send_email'];
  const choices = approvalOperationChoices(pending, TIERS, target);
  const draft = initialApprovalDraft(pending, choices);
  assert.equal(draftHasHighRisk(draft, choices), true);
  assert.deepEqual(buildApprovalDecision(pending, draft, choices), {
    ok: true,
    input: { operations: ['gmail.send_email'], confirmed_high_risk: true },
  });

  const unchecked = toggleDraftOperation(draft, choices[1]);
  const blocked = buildApprovalDecision(pending, unchecked, choices);
  assert.equal(blocked.ok, false);
  assert.match(blocked.error, /contains gmail.send_email/);
});

test('a request-scoped target whose payload shares or mails is high risk, with the server reason', () => {
  const pending = token({ requested: { spec: spec({ scope: 'request', request_id: 'req_1' }) } });
  const reason = 'google_drive.create_folder with initial_permissions shares the folder and requires explicit opt-in';
  const targetTiers = [
    { operation: 'google_drive.create_folder', provider: 'google_drive', tier: 'explicit_opt_in', reason },
    { operation: 'gmail.archive_threads', provider: 'gmail', tier: 'standard' },
  ];
  const choices = approvalOperationChoices(pending, TIERS, ['google_drive.create_folder', 'gmail.archive_threads'], targetTiers);
  const folder = choices.find((c) => c.operation === 'google_drive.create_folder');
  assert.equal(folder.highRisk, true);
  assert.equal(folder.defaultSelected, true);
  assert.equal(folder.reason, reason);
  assert.equal(approvalChoiceLabel(folder), `google_drive.create_folder — ${reason}`);
});

test('the exclude_self hint points at naming proposers as the stronger control', () => {
  assert.match(PROPOSER_FILTER_HINT, /proposer_token_ids or proposer_principals/);
  assert.match(PROPOSER_FILTER_HINT, /stronger separation of duties/);
});

test('provider and all-standard scopes have no operation checkboxes', () => {
  assert.deepEqual(approvalOperationChoices(token({ requested: { spec: spec({ scope: 'providers', providers: ['gmail'] }) } }), TIERS), []);
  assert.deepEqual(approvalOperationChoices(token({ requested: { spec: spec({ scope: 'all_standard' }) } }), TIERS, ['gmail.archive_threads']), []);
});

test('ttl choices only ever shorten the requested ttl', () => {
  assert.deepEqual(ttlChoices(3600).map((c) => c.ttl), [null, '15m']);
  assert.equal(ttlChoices(3600)[0].label, 'As asked (1h)');
  assert.deepEqual(ttlChoices(7 * 86400).map((c) => c.ttl), [null, '15m', '1h', '4h', '1d']);
  assert.deepEqual(ttlChoices(60).map((c) => c.ttl), [null]);
});

// --- building the approval ---------------------------------------------------------

function approve(pending, edit = () => {}, target) {
  const choices = approvalOperationChoices(pending, TIERS, target);
  const draft = initialApprovalDraft(pending, choices);
  edit(draft);
  return buildApprovalDecision(pending, draft, choices);
}

test('approving as asked sends the standard operations and nothing it does not need', () => {
  const pending = token();
  const choices = approvalOperationChoices(pending, TIERS);
  const draft = initialApprovalDraft(pending, choices);
  assert.equal(draftIsModified(pending, draft, choices), false);
  assert.deepEqual(buildApprovalDecision(pending, draft, choices), {
    ok: true,
    input: { operations: ['gmail.archive_threads', 'gmail.label_threads'], high_risk_operations: [] },
  });
  draft.ttl = '15m';
  assert.equal(draftIsModified(pending, draft, choices), true);
});

test('a request cannot be approved with zero operations checked', () => {
  const pending = token({ requested: { spec: spec({ operations: ['gmail.send_email'] }), high_risk: ['gmail.send_email'] } });
  const result = approve(pending, (d) => { d.operations = []; });
  assert.equal(result.ok, false);
  assert.match(result.error, /at least one operation/i);
});

test('an operation the agent never asked for cannot be smuggled into the grant', () => {
  const result = approve(token(), (d) => d.operations.push('gmail.delete_label'));
  assert.deepEqual(result, { ok: true, input: { operations: ['gmail.archive_threads', 'gmail.label_threads'], high_risk_operations: [] } });
});

test('actions narrow to a non-empty subset of what was asked', () => {
  assert.deepEqual(approve(token(), (d) => { d.actions = ['approve']; }), {
    ok: true,
    input: { operations: ['gmail.archive_threads', 'gmail.label_threads'], high_risk_operations: [], actions: ['approve'] },
  });
  const none = approve(token(), (d) => { d.actions = []; });
  assert.equal(none.ok, false);
  assert.match(none.error, /action/i);
  assert.deepEqual(approve(token(), (d) => { d.actions = ['approve', 'reject', 'supersede']; }).input.actions, undefined);
});

test('caps may tighten what was asked, never loosen or drop it', () => {
  const capped = token({ requested: { spec: spec({ operations: ['gmail.archive_threads'], max_approvals: 5 }) } });
  assert.equal(initialApprovalDraft(capped, []).maxApprovals, '5');
  assert.equal(initialApprovalDraft(token(), []).maxApprovals, '');
  assert.deepEqual(approve(capped, (d) => { d.maxApprovals = '2'; }).input.max_approvals, 2);
  assert.equal(approve(capped, (d) => { d.maxApprovals = '5'; }).input.max_approvals, undefined);
  for (const bad of ['6', '0', '', '-1', '2.5', 'two']) {
    const result = approve(capped, (d) => { d.maxApprovals = bad; });
    assert.equal(result.ok, false, bad);
    assert.match(result.error, /approvals/i);
  }
  assert.deepEqual(approve(token(), (d) => { d.maxMutations = '50'; d.maxMutationsPerRequest = ' 10 '; }).input, {
    operations: ['gmail.archive_threads', 'gmail.label_threads'],
    high_risk_operations: [],
    max_mutations: 50,
    max_mutations_per_request: 10,
  });
  assert.equal(approve(token(), (d) => { d.maxMutations = '0'; }).input.max_mutations, undefined);
});

test('accounts narrow to a non-empty subset, or may be added when none were asked', () => {
  const scoped = token({ requested: { spec: spec({ operations: ['gmail.archive_threads'], accounts: ['alice@example.com', 'bob@example.com'] }) } });
  assert.deepEqual(initialApprovalDraft(scoped, []).accounts, ['alice@example.com', 'bob@example.com']);
  assert.deepEqual(approve(scoped, (d) => { d.accounts = ['bob@example.com']; }).input.accounts, ['bob@example.com']);
  assert.equal(approve(scoped).input.accounts, undefined);
  const dropped = approve(scoped, (d) => { d.accounts = []; });
  assert.equal(dropped.ok, false);
  assert.match(dropped.error, /account/i);
  assert.deepEqual(
    approve(token(), (d) => { d.extraAccounts = 'alice@example.com, , bob@example.com, alice@example.com'; }).input.accounts,
    ['alice@example.com', 'bob@example.com'],
  );
});

test('providers narrow to a non-empty subset of what was asked', () => {
  const providers = token({ requested: { spec: spec({ scope: 'providers', providers: ['gmail', 'slack'] }) } });
  assert.deepEqual(approve(providers), { ok: true, input: {} });
  assert.deepEqual(approve(providers, (d) => { d.providers = ['slack']; }), { ok: true, input: { providers: ['slack'] } });
  assert.equal(approve(providers, (d) => { d.providers = []; }).ok, false);
  assert.deepEqual(approve(providers, (d) => { d.providers = ['slack', 'calendar']; }), { ok: true, input: { providers: ['slack'] } });
});

test('exclude_self may be added and never dropped', () => {
  assert.equal(approve(token(), (d) => { d.excludeSelf = true; }).input.exclude_self, true);
  const asked = token({ requested: { spec: spec({ operations: ['gmail.archive_threads'], exclude_self: true }) } });
  assert.equal(initialApprovalDraft(asked, []).excludeSelf, true);
  assert.equal(approve(asked).input.exclude_self, undefined);
  assert.equal(approve(asked, (d) => { d.excludeSelf = false; }).input.exclude_self, undefined);
});

test('a shorter ttl and a note ride along', () => {
  assert.deepEqual(approve(token(), (d) => { d.ttl = '15m'; d.note = '  only this morning  '; }).input, {
    operations: ['gmail.archive_threads', 'gmail.label_threads'],
    high_risk_operations: [],
    ttl: '15m',
    note: 'only this morning',
  });
  assert.equal(approve(token(), (d) => { d.note = '   '; }).input.note, undefined);
});

// --- the API client -------------------------------------------------------------------

const CONFIG = { baseUrl: 'https://pdw.example.com', clientName: 'phone', token: 'reviewer-secret' };

async function withFetch(reply, run) {
  const calls = [];
  const original = globalThis.fetch;
  globalThis.fetch = async (url, init) => {
    calls.push({ url, init, body: init.body ? JSON.parse(init.body) : undefined, headers: new Headers(init.headers) });
    return new Response(JSON.stringify(reply), { status: 200, headers: { 'Content-Type': 'application/json' } });
  };
  try {
    const result = await run();
    return { result, calls };
  } finally {
    globalThis.fetch = original;
  }
}

test('list reads the review surface with the reviewer bearer and optional filters', async () => {
  const { result, calls } = await withFetch({ approval_tokens: [token()] }, () => listApprovalTokens(CONFIG));
  assert.equal(result.length, 1);
  assert.equal(calls[0].url, 'https://pdw.example.com/api/mutations/approval-tokens');
  assert.equal(calls[0].headers.get('Authorization'), 'Bearer phone:reviewer-secret');
  assert.equal(calls[0].headers.get('X-PDW-Client'), 'phone');
  const filtered = await withFetch({ approval_tokens: null }, () => listApprovalTokens(CONFIG, { statuses: ['pending', 'active'], limit: 20 }));
  assert.deepEqual(filtered.result, []);
  assert.equal(filtered.calls[0].url, 'https://pdw.example.com/api/mutations/approval-tokens?status=pending%2Cactive&limit=20');
});

test('get reads one token with its uses and the delegation tiers', async () => {
  const { result, calls } = await withFetch(
    { approval_token: token(), uses: null, unclaimed_approved_requests_count: 2, delegation_tiers: TIERS },
    () => getApprovalToken(CONFIG, 'a/b'),
  );
  assert.equal(calls[0].url, 'https://pdw.example.com/api/mutations/approval-tokens/a%2Fb');
  assert.deepEqual(result.uses, []);
  assert.equal(result.unclaimed_approved_requests_count, 2);
  assert.equal(result.delegation_tiers.length, 6);
});

test('approve and deny say they were decided on the phone', async () => {
  const approved = await withFetch({ approval_token: token({ status: 'approved' }) }, () =>
    approveApprovalToken(CONFIG, 'tok1', { operations: ['gmail.archive_threads'], decided_via: 'web' }),
  );
  assert.equal(approved.calls[0].url, 'https://pdw.example.com/api/mutations/approval-tokens/tok1/approve');
  assert.equal(approved.calls[0].init.method, 'POST');
  assert.deepEqual(approved.calls[0].body, { operations: ['gmail.archive_threads'], decided_via: 'phone' });
  assert.equal(approved.result.status, 'approved');

  const denied = await withFetch({ approval_token: token({ status: 'denied' }) }, () => denyApprovalToken(CONFIG, 'tok1', '  too broad '));
  assert.equal(denied.calls[0].url, 'https://pdw.example.com/api/mutations/approval-tokens/tok1/deny');
  assert.deepEqual(denied.calls[0].body, { note: 'too broad', decided_via: 'phone' });
  const bare = await withFetch({ approval_token: token({ status: 'denied' }) }, () => denyApprovalToken(CONFIG, 'tok1'));
  assert.deepEqual(bare.calls[0].body, { decided_via: 'phone' });
});

test('revoke posts the optional reason', async () => {
  const revoked = await withFetch({ approval_token: token({ status: 'revoked' }) }, () => revokeApprovalToken(CONFIG, 'tok1', 'done with it'));
  assert.equal(revoked.calls[0].url, 'https://pdw.example.com/api/mutations/approval-tokens/tok1/revoke');
  assert.deepEqual(revoked.calls[0].body, { reason: 'done with it' });
  const bare = await withFetch({ approval_token: token({ status: 'revoked' }) }, () => revokeApprovalToken(CONFIG, 'tok1', ' '));
  assert.deepEqual(bare.calls[0].body, {});
});

test('a refusal surfaces the server error', async () => {
  const original = globalThis.fetch;
  globalThis.fetch = async () => new Response(JSON.stringify({ error: 'max_approvals may narrow the requested 5, not widen it' }), { status: 400 });
  try {
    await assert.rejects(() => approveApprovalToken(CONFIG, 'tok1', { max_approvals: 9 }), /may narrow the requested 5/);
  } finally {
    globalThis.fetch = original;
  }
});

// The server's own lines (approval_constraints.go) and the phone's agree.
const SHARED = JSON.parse(readFileSync(new URL('../../../app/internal/mutations/testdata/target_lines.json', import.meta.url), 'utf8'));
const TEXTS = 'android_messages.send_message';

function limitDraft(overrides) {
  const asked = token({ requested: { spec: spec(overrides), ttl_seconds: 3600, actions: ['approve'], high_risk: [] } });
  const choices = approvalOperationChoices(asked, SHARED.delegation_tiers);
  return { asked, choices, draft: initialApprovalDraft(asked, choices) };
}

test("approvalTargetLines says who a spec reaches in the server's words", () => {
  for (const c of SHARED.cases) assert.deepEqual(approvalTargetLines(c.spec, SHARED.delegation_tiers), c.lines, c.name);
});

test('a high-risk operation with no constraint says ANY until Zach adds an allowlist', () => {
  const { asked, choices, draft } = limitDraft({ operations: [TEXTS] });
  assert.deepEqual(draftHighRiskItems(draft, choices).map((i) => [i.why, i.unlimited]), [['Send texts to ANY recipient', true]]);
  assert.deepEqual(draftLimitChoices(draft, choices).map((c) => c.operation), [TEXTS]);
  assert.equal(buildApprovalDecision(asked, draft, choices).input.constraints, undefined);

  const limited = setDraftLimit(draft, TEXTS, 'recipient', '+15555550123, +1 555 555 0199');
  const [item] = draftHighRiskItems(limited, choices, { '+15555550123': ['Ada Example'] });
  assert.equal(item.why, 'Send texts, only to +1 555 555 0123 (Ada Example), +1 555 555 0199');
  assert.ok(!item.unlimited);
  assert.equal(draftIsModified(asked, limited, choices), true);
  assert.deepEqual(buildApprovalDecision(asked, limited, choices).input.constraints, { [TEXTS]: { recipient: ['+15555550123', '+1 555 555 0199'] } });
  assert.deepEqual(draftLimitChoices(toggleDraftOperation(limited, choices[0]), choices), []);
});

test('an asked allowlist is kept, can be shortened, and cannot be emptied', () => {
  const { asked, choices, draft } = limitDraft({
    operations: [TEXTS, 'gmail.send_email'],
    constraints: { [TEXTS]: { recipient: ['+15555550123', '+15555550199'] }, 'gmail.send_email': { recipient: ['user@example.com'] } },
  });
  assert.equal(buildApprovalDecision(asked, draft, choices).input.constraints, undefined);
  const shorter = setDraftLimit(draft, TEXTS, 'recipient', '+15555550123');
  assert.deepEqual(buildApprovalDecision(asked, shorter, choices).input.constraints, {
    [TEXTS]: { recipient: ['+15555550123'] },
    'gmail.send_email': { recipient: ['user@example.com'] },
  });
  const emptied = buildApprovalDecision(asked, setDraftLimit(draft, TEXTS, 'recipient', ' '), choices);
  assert.equal(emptied.ok, false);
  assert.match(emptied.error, /recipient was asked for limited to/);
});

test('a request-scoped token never says ANY and offers no allowlist', () => {
  const asked = token({ requested: { spec: spec({ scope: 'request', request_id: 'req_1' }), ttl_seconds: 3600, actions: ['approve'], high_risk: [] } });
  const target = [{ operation: TEXTS, tier: 'explicit_opt_in' }];
  const choices = approvalOperationChoices(asked, SHARED.delegation_tiers, [TEXTS], target);
  const draft = initialApprovalDraft(asked, choices);
  assert.ok(draftHighRiskItems(draft, choices).every((i) => !i.unlimited && !i.why.includes('ANY')));
  assert.deepEqual(draftLimitChoices(draft, choices), []);
});

test('limiting an event update says it emails nobody, not only the value typed', () => {
  const op = 'calendar.update_event';
  const { choices, draft } = limitDraft({ operations: [op], high_risk_operations: [op] });
  assert.equal(draftHighRiskItems(draft, choices)[0].why, 'Update calendar events, emailing ANY attendee');
  const [item] = draftHighRiskItems(setDraftLimit(draft, op, 'attendee', 'user@example.com'), choices);
  assert.match(item.why, /emailing nobody/);
  assert.ok(!item.unlimited);
});
