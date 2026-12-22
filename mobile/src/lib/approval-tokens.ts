// Grouping, copy and the approval payload for temporary mutation approval
// tokens, kept free of React Native so it is testable. The rules mirror the
// server's narrowApprovalGrant (app/internal/mutations/approval_tokens.go): an
// approval may only narrow what the agent asked for, and an explicit opt-in
// (high-risk) operation or escalated payload is granted only when it is named
// and confirmed. The server enforces all of it; this pre-checks what the agent
// asked for so Zach narrows by unchecking, surfaces any checked high-risk
// items in the Risk Banner, and builds a body the server accepts.

import type {
  ApprovalConstraints,
  ApprovalTargetLine,
  ApprovalToken,
  ApprovalTokenAction,
  ApprovalTokenDecisionInput,
  ApprovalTokenSpec,
  ApprovalTokenTargetOperation,
  ApprovalTokenUse,
  DelegationTier,
  DelegationTargets,
  DelegationTierEntry,
} from './api.ts';

// approved_by on a request a token decided (ApprovalTokenActorPrefix).
export const APPROVAL_TOKEN_ACTOR_PREFIX = 'approval-token:';
export const HIGH_RISK_LABEL = 'External / Destructive — opt-in required';
export const AUTO_APPROVE_SUMMARY = "Auto-approves this agent's own matching proposals without further review";
export const NARROWING_DRAWER_DEFAULT_OPEN = false;

export type ApprovalTokenSection = 'pending' | 'active' | 'history';

// Pending asks for a decision; approved (not claimed yet) and active can
// still decide requests; everything else is history.
export function approvalTokenSection(effectiveStatus: string): ApprovalTokenSection {
  if (effectiveStatus === 'pending') return 'pending';
  if (effectiveStatus === 'active' || effectiveStatus === 'approved') return 'active';
  return 'history';
}

export function groupApprovalTokens<T extends Pick<ApprovalToken, 'effective_status'>>(tokens: T[]): Record<ApprovalTokenSection, T[]> {
  const groups: Record<ApprovalTokenSection, T[]> = { pending: [], active: [], history: [] };
  for (const token of tokens) groups[approvalTokenSection(token.effective_status)].push(token);
  return groups;
}

export function approvalTokenCounts(tokens: Pick<ApprovalToken, 'effective_status'>[]): { pending: number; active: number } {
  const groups = groupApprovalTokens(tokens);
  return { pending: groups.pending.length, active: groups.active.length };
}

export function formatDuration(seconds: number): string {
  if (!Number.isFinite(seconds) || seconds < 60) return 'less than a minute';
  const days = Math.floor(seconds / 86400);
  const hours = Math.floor((seconds % 86400) / 3600);
  const minutes = Math.floor((seconds % 3600) / 60);
  if (days) return hours ? `${days}d ${hours}h` : `${days}d`;
  if (hours) return minutes ? `${hours}h ${minutes}m` : `${hours}h`;
  return `${minutes}m`;
}

function secondsUntil(iso: string | null | undefined, now: Date): number | null {
  if (!iso) return null;
  const at = new Date(iso).getTime();
  if (Number.isNaN(at)) return null;
  return Math.floor((at - now.getTime()) / 1000);
}

// What the clock means for a token: how long a request waits for Zach, how
// long a grant lasts, or how it ended.
export function approvalTokenTimeLabel(token: ApprovalToken, now: Date = new Date()): string {
  switch (token.effective_status) {
    case 'pending': {
      const left = secondsUntil(token.request_expires_at, now);
      return left === null || left > 0 ? `Request lapses in ${formatDuration(left ?? 0)}` : 'Request lapsed';
    }
    case 'approved':
    case 'active': {
      const left = secondsUntil(token.expires_at, now);
      if (left !== null && left <= 0) return 'Expired';
      const label = `Expires in ${formatDuration(left ?? 0)}`;
      return token.effective_status === 'approved' ? `${label} · not claimed yet` : label;
    }
    case 'expired':
      return 'Expired';
    case 'request_expired':
      return 'Request lapsed';
    case 'denied':
      return 'Denied';
    case 'withdrawn':
      return 'Withdrawn';
    case 'revoked':
      return 'Revoked';
  }
  return String(token.effective_status).replace(/_/g, ' ');
}

export function approvalScopeSummary(spec: ApprovalTokenSpec): string {
  let base: string;
  switch (spec.scope) {
    case 'request':
      base = `Request ${spec.request_id ?? ''}`.trim();
      break;
    case 'operations':
      base = `Operations: ${(spec.operations ?? []).join(', ')}`;
      break;
    case 'providers':
      base = `Providers: ${(spec.providers ?? []).join(', ')}`;
      break;
    case 'all_standard':
      base = 'All standard operations';
      break;
    default:
      return 'No scope';
  }
  const parts = [base];
  if (spec.accounts?.length) parts.push(`accounts ${spec.accounts.join(', ')}`);
  const proposers = [...(spec.proposer_principals ?? []), ...(spec.proposer_token_ids ?? [])];
  if (proposers.length) parts.push(`proposed by ${proposers.join(', ')}`);
  if (spec.exclude_self) parts.push('not its own proposals');
  return parts.join(' · ');
}

// --- target constraints ---
//
// Who or what an operation reaches, composed as the server's
// ApprovalTargetLines does so the banner follows Zach's edits;
// app/internal/mutations/testdata/target_lines.json holds the two together.

export type TargetNames = Record<string, string[]>;

// displayTargetValue spaces a North American number, and puts a contact's
// name after a value, never instead of it.
export function displayTargetValue(format: string, value: string, names: TargetNames = {}): string {
  const m = format === 'phone' ? /^\+1(\d{3})(\d{3})(\d{4})$/.exec(value) : null;
  const shown = m ? `+1 ${m[1]} ${m[2]} ${m[3]}` : format === 'temp_range' ? `${value}°F` : value;
  const who = names[value] ?? [];
  return who.length ? `${shown} (${who.join(' / ')})` : shown;
}

function targetLine(targets: DelegationTargets, limits: Record<string, string[]>, names: TargetNames): Pick<ApprovalTargetLine, 'kind' | 'text'> {
  const parts = [targets.action];
  let limited = false;
  for (const d of targets.dimensions) {
    const values = limits[d.name] ?? [];
    if (values.length) {
      limited = true;
      parts.push(`${d.only} ${values.map((v) => displayTargetValue(d.format, v, names)).join(', ')}`);
    } else if (d.open) parts.push(d.open);
  }
  if (limited && targets.limited) return { kind: 'none', text: targets.limited };
  return limited ? { kind: 'only', text: parts.join(', ') } : { kind: 'any', text: targets.any };
}

export function approvalTargetLines(spec: ApprovalTokenSpec, tiers: DelegationTierEntry[], names: TargetNames = {}): ApprovalTargetLine[] {
  const constraints = spec.constraints ?? {};
  const named = spec.scope === 'operations';
  const out: ApprovalTargetLine[] = [];
  for (const operation of [...new Set([...(spec.operations ?? []), ...Object.keys(constraints)])].sort()) {
    const entry = tiers.find((t) => t.operation === operation);
    if (!entry?.targets) continue;
    const highRisk = entry.tier === 'explicit_opt_in' || (spec.high_risk_operations ?? []).includes(operation);
    const reachesTarget = highRisk || !entry.targets.none;
    const limits = constraints[operation];
    if (!limits && !(reachesTarget && named)) continue;
    if (!reachesTarget && named) out.push({ operation, kind: 'none', text: entry.targets.none ?? '' });
    else out.push({ operation, ...targetLine(entry.targets, limits ?? {}, names) });
  }
  return [...out.filter((l) => l.kind === 'any'), ...out.filter((l) => l.kind !== 'any')];
}

// Numbers hold spaces, so only commas, semicolons and line breaks separate
// the values of an allowlist field.
export function parseTargets(text: string): string[] {
  return [...new Set(text.split(/[,;\n]+/).map((v) => v.trim()).filter(Boolean))];
}

// Compact chip strings for any non-default constraints in a spec.
export function approvalConstraintChips(spec: ApprovalTokenSpec): string[] {
  const chips: string[] = [];
  if (spec.max_approvals > 0) chips.push(`max ${spec.max_approvals} ${spec.max_approvals === 1 ? 'approval' : 'approvals'}`);
  if (spec.max_mutations > 0) chips.push(`max ${spec.max_mutations} ${spec.max_mutations === 1 ? 'mutation' : 'mutations'}`);
  if (spec.max_mutations_per_request > 0) chips.push(`max ${spec.max_mutations_per_request} per request`);
  for (const account of spec.accounts ?? []) chips.push(`account: ${account}`);
  for (const id of spec.proposer_token_ids ?? []) chips.push(`proposer token: ${id}`);
  for (const principal of spec.proposer_principals ?? []) chips.push(`proposer: ${principal}`);
  if (spec.exclude_self) chips.push('exclude self');
  return chips;
}

// A token is granted once Zach approved it, whatever the clock or a revoke did
// since; before that its caps are what it asks for and nothing has been used.
export function approvalTokenIsGranted(token: Pick<ApprovalToken, 'status' | 'granted'>): boolean {
  return Boolean(token.granted?.spec?.scope) && token.status !== 'pending' && token.status !== 'denied' && token.status !== 'withdrawn';
}

// side picks the caps asked for or the ones granted (with what was used);
// by default, whichever the token has.
export function approvalTokenBudgets(token: ApprovalToken, side?: 'requested' | 'granted'): string[] {
  if ((side ?? (approvalTokenIsGranted(token) ? 'granted' : 'requested')) === 'requested') {
    const spec = token.requested.spec;
    const out = [
      spec.max_approvals > 0 ? `Up to ${spec.max_approvals} approvals` : 'No approval cap',
      spec.max_mutations > 0 ? `Up to ${spec.max_mutations} mutations` : 'No mutation cap',
    ];
    if (spec.max_mutations_per_request > 0) out.push(`At most ${spec.max_mutations_per_request} per request`);
    return out;
  }
  const spec = token.granted.spec;
  const budget = (label: string, used: number, max: number) => (max > 0 ? `${label} ${used} / ${max}` : `${label} ${used} · no cap`);
  const out = [budget('Approvals', token.approvals_used, spec.max_approvals), budget('Mutations', token.mutations_used, spec.max_mutations)];
  if (spec.max_mutations_per_request > 0) out.push(`At most ${spec.max_mutations_per_request} per request`);
  return out;
}

export function approvalTokenIsHighRisk(token: Pick<ApprovalToken, 'requested'> & { granted?: Pick<ApprovalToken['granted'], 'high_risk'> }): boolean {
  return (token.requested.high_risk?.length ?? 0) > 0 || (token.granted?.high_risk?.length ?? 0) > 0;
}

export function approvalTokenHasAutoApprove(token: Pick<ApprovalToken, 'status' | 'requested' | 'granted'>): boolean {
  const side = approvalTokenIsGranted(token) ? token.granted : token.requested;
  return Boolean(side.auto_approve) || (side.actions ?? []).includes('auto_approve');
}

export function approvalTokenUseSummary(use: Pick<ApprovalTokenUse, 'action' | 'allowed' | 'refusal_reason' | 'mutation_count'>): string {
  if (!use.allowed) return use.refusal_reason ? `${use.action} refused: ${use.refusal_reason}` : `${use.action} refused`;
  if (use.mutation_count > 0) return `${use.action} · ${use.mutation_count} mutation${use.mutation_count === 1 ? '' : 's'}`;
  return use.action;
}

// The badge on a mutation request a token decided, so a delegated decision
// never reads as Zach's own.
export function approvalTokenActorBadge(approvedBy: string | null | undefined, status?: string): { tokenId: string; label: string } | null {
  if (!approvedBy || !approvedBy.startsWith(APPROVAL_TOKEN_ACTOR_PREFIX)) return null;
  const tokenId = approvedBy.slice(APPROVAL_TOKEN_ACTOR_PREFIX.length).trim();
  if (!tokenId) return null;
  return { tokenId, label: `${status === 'rejected' ? 'Denied' : 'Approved'} by temporary token ${tokenId}` };
}

// DelegationTierFor: an operation PDW has not classified is explicit opt-in.
export function delegationTierFor(operation: string, tiers: DelegationTierEntry[]): DelegationTier {
  return tiers.find((entry) => entry.operation === operation)?.tier ?? 'explicit_opt_in';
}

export type ApprovalOperationChoice = {
  operation: string;
  highRisk: boolean;
  defaultSelected: boolean;
  // A request-scoped grant decides its whole request: a standard operation
  // there is shown, not chosen.
  locked: boolean;
  // Why a standard operation is high risk here (its payload mails, shares
  // or deletes), from the server.
  reason?: string;
  // Standard operation whose payloads can escalate to explicit opt-in.
  escalatable: boolean;
  escalationDescription?: string;
  highRiskPayloadRequested: boolean;
  highRiskPayloadLocked: boolean;
  // What the operation can be limited to and what was asked. Only a token
  // that names its operations can be limited further (limitable).
  targets?: DelegationTargets;
  askedLimits?: Record<string, string[]>;
  limitable?: boolean;
};

// approvalChoiceLabel is an operation row's text: the operation, and when
// its payload made a standard operation high risk, why (as the web form
// shows it), so the phone says what the opt-in is for.
export function approvalChoiceLabel(choice: Pick<ApprovalOperationChoice, 'operation' | 'reason'>): string {
  return choice.reason ? `${choice.operation} — ${choice.reason}` : choice.operation;
}

// PROPOSER_FILTER_HINT is the separation-of-duties note beside exclude_self:
// it only excludes what the server can tie to the requester, while naming
// proposers is an allow-list.
export const PROPOSER_FILTER_HINT =
  "Exclude self skips proposals by the asking token, its workflow and its issuer's other tokens. When an agent holds more than one credential, naming the proposers (proposer_token_ids or proposer_principals) is the stronger separation of duties.";

// The operations an approval can choose among. Every asked operation starts
// pre-checked so Zach narrows by unchecking; escalatable standard operations
// carry their escalation_description and whether high_risk_operations asked
// for them.
export function approvalOperationChoices(
  token: Pick<ApprovalToken, 'requested'>,
  tiers: DelegationTierEntry[],
  targetOperations: string[] = [],
  targetTiers: ApprovalTokenTargetOperation[] = [],
): ApprovalOperationChoice[] {
  const spec = token.requested.spec;
  let operations: string[];
  if (spec.scope === 'operations') operations = spec.operations ?? [];
  else if (spec.scope === 'request') operations = [...(spec.operations ?? []), ...targetOperations];
  else return [];
  const requestedHighRiskOps = new Set(
    (token.requested.high_risk_operations?.length ? token.requested.high_risk_operations : spec.high_risk_operations) ?? [],
  );
  const escalated = new Map(targetTiers.filter((t) => t.tier !== 'standard').map((t) => [t.operation, t.reason ?? '']));
  return [...new Set(operations.map((op) => op.trim()).filter(Boolean))]
    .sort()
    .map((operation) => {
      const entry = tiers.find((t) => t.operation === operation);
      const tier = entry?.tier ?? 'explicit_opt_in';
      const isEscalatedTarget = escalated.has(operation);
      const highRisk = isEscalatedTarget || tier !== 'standard';
      const escalatable = !highRisk && Boolean(entry?.escalatable);
      const choice: ApprovalOperationChoice = {
        operation,
        highRisk,
        defaultSelected: true,
        locked: spec.scope === 'request' && !highRisk,
        escalatable,
        highRiskPayloadRequested: escalatable && requestedHighRiskOps.has(operation),
        highRiskPayloadLocked: spec.scope !== 'operations',
      };
      const reason = escalated.get(operation);
      if (reason) choice.reason = reason;
      if (entry?.targets) {
        choice.targets = entry.targets;
        choice.askedLimits = spec.constraints?.[operation] ?? {};
        choice.limitable = spec.scope === 'operations';
      }
      if (entry?.escalation_description) choice.escalationDescription = entry.escalation_description;
      return choice;
    });
}

export type ApprovalDraft = {
  narrowOpen: boolean;
  operations: string[];
  highRiskOperations: string[];
  // Allowlist field text: operation -> dimension -> comma-separated values.
  limits: Record<string, Record<string, string>>;
  actions: ApprovalTokenAction[];
  providers: string[];
  // A subset of the accounts asked for, when the agent named any.
  accounts: string[];
  // Comma-separated accounts to limit an any-account request to.
  extraAccounts: string;
  proposerTokenIds: string;
  proposerPrincipals: string;
  excludeSelf: boolean;
  maxApprovals: string;
  maxMutations: string;
  maxMutationsPerRequest: string;
  // null keeps the requested ttl.
  ttl: string | null;
  note: string;
};

const capText = (value: number) => (value > 0 ? String(value) : '');

export function initialApprovalDraft(token: Pick<ApprovalToken, 'requested'>, choices: ApprovalOperationChoice[]): ApprovalDraft {
  const spec = token.requested.spec;
  return {
    narrowOpen: NARROWING_DRAWER_DEFAULT_OPEN,
    operations: choices.filter((c) => c.defaultSelected).map((c) => c.operation),
    highRiskOperations: choices.filter((c) => c.escalatable && c.highRiskPayloadRequested).map((c) => c.operation),
    limits: Object.fromEntries(
      choices.map((c) => [c.operation, Object.fromEntries((c.targets?.dimensions ?? []).map((d) => [d.name, (c.askedLimits?.[d.name] ?? []).join(', ')]))]),
    ),
    actions: [...token.requested.actions],
    providers: [...(spec.providers ?? [])],
    accounts: [...(spec.accounts ?? [])],
    extraAccounts: '',
    proposerTokenIds: (spec.proposer_token_ids ?? []).join(', '),
    proposerPrincipals: (spec.proposer_principals ?? []).join(', '),
    excludeSelf: Boolean(spec.exclude_self),
    maxApprovals: capText(spec.max_approvals),
    maxMutations: capText(spec.max_mutations),
    maxMutationsPerRequest: capText(spec.max_mutations_per_request),
    ttl: null,
    note: '',
  };
}

export type HighRiskBannerItem = {
  operation: string;
  why: string;
  kind: 'explicit_opt_in' | 'escalated_payload';
  // It reaches ANY target.
  unlimited?: boolean;
};

export function setDraftLimit(draft: ApprovalDraft, operation: string, dimension: string, text: string): ApprovalDraft {
  return { ...draft, limits: { ...draft.limits, [operation]: { ...draft.limits[operation], [dimension]: text } } };
}

function draftLimits(draft: ApprovalDraft, operation: string): Record<string, string[]> {
  const out: Record<string, string[]> = {};
  for (const [name, text] of Object.entries(draft.limits[operation] ?? {})) {
    const values = parseTargets(text);
    if (values.length) out[name] = values;
  }
  return out;
}

// The operations whose allowlist Zach can edit now: the picked high-risk
// ones that reach somebody or something.
export function draftLimitChoices(draft: ApprovalDraft, choices: ApprovalOperationChoice[]): ApprovalOperationChoice[] {
  return choices.filter(
    (c) => c.targets && c.limitable && draft.operations.includes(c.operation) && (c.highRisk || draft.highRiskOperations.includes(c.operation)),
  );
}

// Who or what a picked item reaches when it declares targets, and otherwise
// why it is high risk. A request-scoped token reaches one existing request,
// so it is never "ANY".
function highRiskWhy(draft: ApprovalDraft, choice: ApprovalOperationChoice, fallback: string, names: TargetNames): { why: string; unlimited?: boolean } {
  if (!choice.targets) return { why: fallback };
  const line = targetLine(choice.targets, draftLimits(draft, choice.operation), names);
  if (line.kind === 'any') return choice.limitable ? { why: line.text, unlimited: true } : { why: fallback };
  return { why: line.text };
}

export function draftHighRiskItems(draft: ApprovalDraft, choices: ApprovalOperationChoice[], names: TargetNames = {}): HighRiskBannerItem[] {
  const picked = new Set(draft.operations);
  const escalated = new Set(draft.highRiskOperations);
  const out: HighRiskBannerItem[] = [];
  for (const choice of choices) {
    if (!picked.has(choice.operation)) continue;
    if (choice.highRisk) {
      out.push({
        operation: choice.operation,
        ...highRiskWhy(draft, choice, choice.reason || choice.escalationDescription || HIGH_RISK_LABEL, names),
        kind: 'explicit_opt_in',
      });
    } else if (choice.escalatable && escalated.has(choice.operation)) {
      out.push({
        operation: choice.operation,
        ...highRiskWhy(draft, choice, choice.escalationDescription || 'Escalated high-risk payload', names),
        kind: 'escalated_payload',
      });
    }
  }
  return out;
}

export function draftHasHighRisk(draft: ApprovalDraft, choices: ApprovalOperationChoice[]): boolean {
  return draftHighRiskItems(draft, choices).length > 0;
}

export function toggleDraftOperation(draft: ApprovalDraft, choice: ApprovalOperationChoice): ApprovalDraft {
  if (choice.locked) return draft;
  const exists = draft.operations.includes(choice.operation);
  if (exists) {
    return {
      ...draft,
      operations: draft.operations.filter((op) => op !== choice.operation),
      highRiskOperations: draft.highRiskOperations.filter((op) => op !== choice.operation),
    };
  }
  return { ...draft, operations: [...draft.operations, choice.operation] };
}

export function toggleDraftHighRiskPayload(draft: ApprovalDraft, choice: ApprovalOperationChoice): ApprovalDraft {
  if (!choice.escalatable || choice.highRiskPayloadLocked || !draft.operations.includes(choice.operation)) return draft;
  const exists = draft.highRiskOperations.includes(choice.operation);
  return {
    ...draft,
    highRiskOperations: exists
      ? draft.highRiskOperations.filter((op) => op !== choice.operation)
      : [...draft.highRiskOperations, choice.operation],
  };
}

// Mutual exclusion: enabling auto_approve unchecks excludeSelf; enabling
// excludeSelf removes auto_approve.
export function toggleDraftAction(draft: ApprovalDraft, action: ApprovalTokenAction, excludeSelfLocked = false): ApprovalDraft {
  const exists = draft.actions.includes(action);
  if (exists) {
    return { ...draft, actions: draft.actions.filter((a) => a !== action) };
  }
  if (action === 'auto_approve') {
    if (excludeSelfLocked) return draft;
    return { ...draft, actions: [...draft.actions, action], excludeSelf: false };
  }
  return { ...draft, actions: [...draft.actions, action] };
}

export function setDraftExcludeSelf(draft: ApprovalDraft, value: boolean, excludeSelfLocked = false): ApprovalDraft {
  const next = excludeSelfLocked ? true : value;
  if (next) {
    return { ...draft, excludeSelf: true, actions: draft.actions.filter((a) => a !== 'auto_approve') };
  }
  return { ...draft, excludeSelf: false };
}

const sameSet = (a: string[], b: string[]) => a.length === b.length && a.every((v) => b.includes(v));
const uniqueSorted = (values: string[]) => [...new Set(values.map((v) => v.trim()).filter(Boolean))].sort();

const sameLimits = (a: Record<string, string[]>, b: Record<string, string[]>) =>
  [...new Set([...Object.keys(a), ...Object.keys(b)])].every((name) => sameSet(a[name] ?? [], b[name] ?? []));

export function draftIsModified(token: Pick<ApprovalToken, 'requested'>, draft: ApprovalDraft, choices: ApprovalOperationChoice[]): boolean {
  const initial = initialApprovalDraft(token, choices);
  return (
    !sameSet(draft.operations, initial.operations) ||
    !sameSet(draft.highRiskOperations, initial.highRiskOperations) ||
    draft.operations.some((op) => !sameLimits(draftLimits(draft, op), draftLimits(initial, op))) ||
    !sameSet(draft.actions, initial.actions) ||
    !sameSet(draft.providers, initial.providers) ||
    !sameSet(draft.accounts, initial.accounts) ||
    draft.extraAccounts.trim() !== '' ||
    !sameSet(uniqueSorted(draft.proposerTokenIds.split(',')), uniqueSorted(initial.proposerTokenIds.split(','))) ||
    !sameSet(uniqueSorted(draft.proposerPrincipals.split(',')), uniqueSorted(initial.proposerPrincipals.split(','))) ||
    draft.excludeSelf !== initial.excludeSelf ||
    draft.maxApprovals.trim() !== initial.maxApprovals ||
    draft.maxMutations.trim() !== initial.maxMutations ||
    draft.maxMutationsPerRequest.trim() !== initial.maxMutationsPerRequest ||
    draft.ttl !== null ||
    draft.note.trim() !== ''
  );
}

const TTL_OPTIONS: { ttl: string; seconds: number }[] = [
  { ttl: '15m', seconds: 15 * 60 },
  { ttl: '1h', seconds: 3600 },
  { ttl: '4h', seconds: 4 * 3600 },
  { ttl: '1d', seconds: 86400 },
];

// The ttl an approval may pick: as asked, or any preset strictly shorter.
export function ttlChoices(requestedSeconds: number): { label: string; ttl: string | null }[] {
  return [
    { label: `As asked (${formatDuration(requestedSeconds)})`, ttl: null },
    ...TTL_OPTIONS.filter((option) => option.seconds < requestedSeconds).map((option) => ({ label: option.ttl, ttl: option.ttl })),
  ];
}

const CAP_LABELS = {
  max_approvals: 'Max approvals',
  max_mutations: 'Max mutations',
  max_mutations_per_request: 'Max mutations per request',
} as const;

// narrowCap: a cap asked for may tighten (1..asked), never loosen or drop;
// with no cap asked any cap may be added. Returns undefined to keep it.
function narrowCap(name: keyof typeof CAP_LABELS, requested: number, text: string): { value?: number; error?: string } {
  const label = CAP_LABELS[name];
  const raw = text.trim();
  if (!raw) return requested > 0 ? { error: `${label} must stay between 1 and ${requested}` } : {};
  if (!/^\d+$/.test(raw)) return { error: `${label} must be a whole number` };
  const value = Number(raw);
  if (value === requested) return {};
  if (requested > 0 && (value === 0 || value > requested)) return { error: `${label} must stay between 1 and ${requested}` };
  if (value === 0) return {};
  return { value };
}

export type ApprovalDecisionResult = { ok: true; input: ApprovalTokenDecisionInput } | { ok: false; error: string };

// Turns the screen's draft into the approval body: only what narrows the
// request is sent, plus the opt-ins (operations, high_risk_operations,
// confirmed_high_risk).
export function buildApprovalDecision(
  token: Pick<ApprovalToken, 'requested'>,
  draft: ApprovalDraft,
  choices: ApprovalOperationChoice[],
): ApprovalDecisionResult {
  const spec = token.requested.spec;
  const input: ApprovalTokenDecisionInput = {};
  const picked = new Set(draft.operations);
  const escalatedPicked = new Set(draft.highRiskOperations);

  if (spec.scope === 'operations') {
    const selected = choices.filter((c) => picked.has(c.operation));
    if (!selected.length) return { ok: false, error: 'Pick at least one operation to grant.' };
    input.operations = selected.map((c) => c.operation).sort();
    input.high_risk_operations = selected
      .filter((c) => c.escalatable && !c.highRiskPayloadLocked && escalatedPicked.has(c.operation))
      .map((c) => c.operation)
      .sort();
    // The server replaces the constraints as a whole, compares normalized
    // values and refuses a wider list; as asked, nothing is sent.
    const constraints: ApprovalConstraints = {};
    let limitsChanged = false;
    for (const c of selected) {
      if (!c.targets) continue;
      const limits = draftLimits(draft, c.operation);
      const asked = c.askedLimits ?? {};
      for (const [name, values] of Object.entries(asked)) {
        if (values.length && !limits[name]) {
          return { ok: false, error: `${c.operation} ${name} was asked for limited to ${values.join(', ')}: shorten the list, or uncheck the operation.` };
        }
      }
      if (!sameLimits(limits, asked)) limitsChanged = true;
      if (Object.keys(limits).length) constraints[c.operation] = limits;
    }
    if (limitsChanged) input.constraints = constraints;
  } else if (spec.scope === 'request') {
    const missing = choices.filter((c) => c.highRisk && !picked.has(c.operation)).map((c) => c.operation);
    if (missing.length) {
      return { ok: false, error: `The request contains ${missing.join(', ')}: check it to approve, or deny.` };
    }
    const named = choices.filter((c) => c.highRisk && picked.has(c.operation)).map((c) => c.operation).sort();
    if (named.length) input.operations = named;
  } else if (spec.scope === 'providers') {
    const asked = spec.providers ?? [];
    const providers = uniqueSorted(draft.providers).filter((p) => asked.includes(p));
    if (!providers.length) return { ok: false, error: 'Pick at least one provider to grant.' };
    if (!sameSet(providers, asked)) input.providers = providers;
  }
  if (draftHasHighRisk(draft, choices)) {
    input.confirmed_high_risk = true;
  }

  const actions = uniqueSorted(draft.actions).filter((a) => token.requested.actions.includes(a as ApprovalTokenAction)) as ApprovalTokenAction[];
  if (!actions.length) return { ok: false, error: 'Pick at least one action the token may take.' };
  if (actions.includes('auto_approve') && draft.excludeSelf) {
    return { ok: false, error: 'auto_approve and exclude_self cannot both be enabled.' };
  }
  if (!sameSet(actions, token.requested.actions)) input.actions = actions;

  const askedAccounts = spec.accounts ?? [];
  if (askedAccounts.length) {
    const accounts = uniqueSorted(draft.accounts).filter((a) => askedAccounts.includes(a));
    if (!accounts.length) return { ok: false, error: 'Keep at least one account.' };
    if (!sameSet(accounts, askedAccounts)) input.accounts = accounts;
  } else {
    const accounts = uniqueSorted(draft.extraAccounts.split(','));
    if (accounts.length) input.accounts = accounts;
  }

  for (const [key, raw, askedList] of [
    ['proposer_token_ids', draft.proposerTokenIds, spec.proposer_token_ids ?? []],
    ['proposer_principals', draft.proposerPrincipals, spec.proposer_principals ?? []],
  ] as const) {
    const values = uniqueSorted(raw.split(','));
    if (!values.length) {
      if (askedList.length) return { ok: false, error: `${key.replace(/_/g, ' ')} may narrow what was asked, not drop it.` };
      continue;
    }
    if (!sameSet(values, askedList)) {
      if (askedList.length && !values.every((v) => askedList.includes(v))) {
        return { ok: false, error: `${key.replace(/_/g, ' ')} may narrow the requested ${askedList.join(', ')}, not widen it.` };
      }
      input[key] = values;
    }
  }

  if (draft.excludeSelf && !spec.exclude_self) input.exclude_self = true;

  for (const [name, text] of [
    ['max_approvals', draft.maxApprovals],
    ['max_mutations', draft.maxMutations],
    ['max_mutations_per_request', draft.maxMutationsPerRequest],
  ] as const) {
    const cap = narrowCap(name, spec[name], text);
    if (cap.error) return { ok: false, error: cap.error };
    if (cap.value !== undefined) input[name] = cap.value;
  }

  if (draft.ttl) input.ttl = draft.ttl;
  const note = draft.note.trim();
  if (note) input.note = note;
  return { ok: true, input };
}
