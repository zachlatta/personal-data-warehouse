// Grouping, copy and the approval payload for temporary mutation approval
// tokens, kept free of React Native so it is testable. The rules mirror the
// server's narrowApprovalGrant (app/internal/mutations/approval_tokens.go): an
// approval may only narrow what the agent asked for, and an explicit opt-in
// (high-risk) operation is granted only when it is named and confirmed. The
// server enforces all of it; this keeps the screen from offering what the
// server would refuse, and keeps high-risk operations unchecked by default.

import type {
  ApprovalTokenTargetOperation,
  ApprovalToken,
  ApprovalTokenAction,
  ApprovalTokenDecisionInput,
  ApprovalTokenSpec,
  ApprovalTokenUse,
  DelegationTier,
} from './api.ts';

// approved_by on a request a token decided (ApprovalTokenActorPrefix).
export const APPROVAL_TOKEN_ACTOR_PREFIX = 'approval-token:';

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

// A token is granted once Zach approved it, whatever the clock or a revoke did
// since; before that its caps are what it asks for and nothing has been used.
export function approvalTokenIsGranted(token: Pick<ApprovalToken, 'status' | 'granted'>): boolean {
  return Boolean(token.granted?.spec?.scope) && token.status !== 'pending' && token.status !== 'denied';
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

export function approvalTokenIsHighRisk(token: Pick<ApprovalToken, 'requested'>): boolean {
  return (token.requested.high_risk?.length ?? 0) > 0;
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
export function delegationTierFor(operation: string, tiers: { operation: string; tier: DelegationTier }[]): DelegationTier {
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

// The operations an approval can choose among. An operations scope offers
// what the agent named; a request scope offers its target request's
// operations (targetOperations, read by the screen); a providers or
// all-standard scope names no operations.
export function approvalOperationChoices(
  token: Pick<ApprovalToken, 'requested'>,
  tiers: { operation: string; tier: DelegationTier }[],
  targetOperations: string[] = [],
  // The server's per-operation tiers for the target request
  // (detail.target_request.operations): payload-aware, so a standard
  // operation that mails, shares or deletes comes back explicit_opt_in.
  targetTiers: ApprovalTokenTargetOperation[] = [],
): ApprovalOperationChoice[] {
  const spec = token.requested.spec;
  let operations: string[];
  if (spec.scope === 'operations') operations = spec.operations ?? [];
  else if (spec.scope === 'request') operations = [...(spec.operations ?? []), ...targetOperations];
  else return [];
  const asked = new Set(token.requested.high_risk ?? []);
  const escalated = new Map(targetTiers.filter((t) => t.tier !== 'standard').map((t) => [t.operation, t.reason ?? '']));
  return [...new Set(operations.map((op) => op.trim()).filter(Boolean))]
    .sort()
    .map((operation) => {
      const highRisk = asked.has(operation) || escalated.has(operation) || delegationTierFor(operation, tiers) !== 'standard';
      const choice: ApprovalOperationChoice = { operation, highRisk, defaultSelected: !highRisk, locked: spec.scope === 'request' && !highRisk };
      const reason = escalated.get(operation);
      if (reason) choice.reason = reason;
      return choice;
    });
}

export type ApprovalDraft = {
  operations: string[];
  confirmedHighRisk: boolean;
  actions: ApprovalTokenAction[];
  providers: string[];
  // A subset of the accounts asked for, when the agent named any.
  accounts: string[];
  // Comma-separated accounts to limit an any-account request to.
  extraAccounts: string;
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
    operations: choices.filter((c) => c.defaultSelected).map((c) => c.operation),
    confirmedHighRisk: false,
    actions: [...token.requested.actions],
    providers: [...(spec.providers ?? [])],
    accounts: [...(spec.accounts ?? [])],
    extraAccounts: '',
    excludeSelf: Boolean(spec.exclude_self),
    maxApprovals: capText(spec.max_approvals),
    maxMutations: capText(spec.max_mutations),
    maxMutationsPerRequest: capText(spec.max_mutations_per_request),
    ttl: null,
    note: '',
  };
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

const sameSet = (a: string[], b: string[]) => a.length === b.length && a.every((v) => b.includes(v));
const uniqueSorted = (values: string[]) => [...new Set(values.map((v) => v.trim()).filter(Boolean))].sort();

export type ApprovalDecisionResult = { ok: true; input: ApprovalTokenDecisionInput } | { ok: false; error: string };

// Turns the screen's draft into the approval body: only what narrows the
// request is sent, so everything left alone keeps what the agent asked for.
export function buildApprovalDecision(
  token: Pick<ApprovalToken, 'requested'>,
  draft: ApprovalDraft,
  choices: ApprovalOperationChoice[],
): ApprovalDecisionResult {
  const spec = token.requested.spec;
  const input: ApprovalTokenDecisionInput = {};
  const picked = new Set(draft.operations);
  let highRiskNamed = false;

  if (spec.scope === 'operations') {
    const selected = choices.filter((c) => picked.has(c.operation));
    if (!selected.length) return { ok: false, error: 'Pick at least one operation to grant.' };
    highRiskNamed = selected.some((c) => c.highRisk);
    input.operations = selected.map((c) => c.operation).sort();
  } else if (spec.scope === 'request') {
    const named = choices.filter((c) => c.highRisk && picked.has(c.operation)).map((c) => c.operation).sort();
    if (named.length) {
      highRiskNamed = true;
      input.operations = named;
    }
  } else if (spec.scope === 'providers') {
    const asked = spec.providers ?? [];
    const providers = uniqueSorted(draft.providers).filter((p) => asked.includes(p));
    if (!providers.length) return { ok: false, error: 'Pick at least one provider to grant.' };
    if (!sameSet(providers, asked)) input.providers = providers;
  }
  if (highRiskNamed) {
    if (!draft.confirmedHighRisk) return { ok: false, error: 'Confirm the high-risk operations, or uncheck them.' };
    input.confirmed_high_risk = true;
  }

  const actions = uniqueSorted(draft.actions).filter((a) => token.requested.actions.includes(a as ApprovalTokenAction)) as ApprovalTokenAction[];
  if (!actions.length) return { ok: false, error: 'Pick at least one action the token may take.' };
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
