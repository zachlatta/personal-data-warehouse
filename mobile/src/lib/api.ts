import type { AppConfig } from './config';

import type { AndroidChat } from './android-chat.ts';
import type { GmailEmailAttachment } from './mutation-review';
import { requestJson } from './request.ts';
export { ApiError } from './request.ts';

async function request<T>(config: AppConfig, path: string, init: RequestInit = {}, timeoutMs?: number): Promise<T> {
  const headers = new Headers(init.headers);
  headers.set('Authorization', `Bearer ${config.clientName}:${config.token}`);
  headers.set('Accept', 'application/json');
  headers.set('X-PDW-Client', config.clientName);
  if (init.body && !headers.has('Content-Type')) headers.set('Content-Type', 'application/json');
  return requestJson<T>(`${config.baseUrl}${path}`, { ...init, headers }, timeoutMs);
}

// --- timeline ---------------------------------------------------------------

export type Priority = 'self' | 'direct' | 'cc' | 'noise' | 'background' | 'unclassified';
export const PRIORITIES: Priority[] = ['self', 'direct', 'cc', 'noise', 'background'];
// Mobile intentionally opens at attention while CLI/MCP/web remain all-tier
// by default. Chips make that narrower choice visible and let the reader widen
// it; this constant is contract-tested against warehouse_catalog.json.
export const MOBILE_DEFAULT_SEARCH_PRIORITIES: Priority[] = ['self', 'direct', 'cc'];

export function effectiveMobileSearchPriorities(selected: Priority[]): Priority[] | undefined {
  return selected.length === PRIORITIES.length ? undefined : selected;
}

// "Open in its source": url works anywhere a browser does; app_url is a
// native scheme a phone should try first (Slack, Messages, Notes, WhatsApp).
// url is empty when only the Android chat target can open the record (a group
// chat); see src/lib/android-chat.ts and app/internal/deeplink.
export type TimelineDeepLink = { url: string; label: string; app_url?: string; android?: AndroidChat };

export type TimelineItem = {
  adapter: string;
  event_id: string;
  source: string;
  kind: string;
  priority: Priority;
  occurred_at: string;
  end_ts: string | null;
  actor: string;
  title: string;
  snippet: string;
  context: string;
  source_table: string;
  source_pk: Record<string, unknown>;
  metadata: Record<string, unknown>;
  seq: number;
  open?: TimelineDeepLink;
  // Set on rows returned by the context endpoint for the event asked about.
  is_anchor?: boolean;
};

export type TimelinePage = { items: TimelineItem[]; has_more: boolean; next_cursor?: string };

export type TimelineListParams = {
  priorities?: Priority[];
  sources?: string[];
  before?: string;
  // RFC3339 instant to start just below (the API's jump); used for "from now".
  jump?: string;
  limit?: number;
};

export function listTimeline(config: AppConfig, params: TimelineListParams): Promise<TimelinePage> {
  const query = new URLSearchParams();
  if (params.priorities?.length) query.set('priorities', params.priorities.join(','));
  if (params.sources?.length) query.set('sources', params.sources.join(','));
  if (params.before) query.set('before', params.before);
  else if (params.jump) query.set('jump', params.jump);
  if (params.limit) query.set('limit', String(params.limit));
  const suffix = query.toString();
  return request<TimelinePage>(config, `/api/timeline${suffix ? `?${suffix}` : ''}`);
}

export type TimelineMedia = { media_url: string; media_kind: string; mime_type?: string; filename?: string };
export type TimelineChildRows = Record<string, unknown>[] | { error: string };

// The conversation around one event, from timeline.context(): an email's
// thread, a Slack message's thread or its channel, the surrounding chat
// messages, the neighboring turns of a session.
export type TimelineContextPage = { items: TimelineItem[]; before: number; after: number };
export const TIMELINE_CONTEXT_MAX_WINDOW = 50;

export type TimelineItemDetail = {
  item: TimelineItem;
  context?: TimelineContextPage;
  context_error?: string;
  source_row?: Record<string, unknown> | null;
  source_row_error?: string;
  item_media?: TimelineMedia | null;
  children?: Record<string, TimelineChildRows>;
  children_meta?: Record<string, { has_more: boolean; next_offset: number }>;
};

export function getTimelineItem(config: AppConfig, adapter: string, eventId: string): Promise<TimelineItemDetail> {
  const query = new URLSearchParams({ adapter, event_id: eventId });
  return request<TimelineItemDetail>(config, `/api/timeline/item?${query.toString()}`);
}

export function getTimelineContext(
  config: AppConfig,
  adapter: string,
  eventId: string,
  window: { before: number; after: number },
): Promise<TimelineContextPage> {
  const query = new URLSearchParams({ adapter, event_id: eventId, before: String(window.before), after: String(window.after) });
  return request<TimelineContextPage>(config, `/api/timeline/item/context?${query.toString()}`);
}

// --- mutations --------------------------------------------------------------

export type MutationRequestStatus =
  | 'pending_review'
  | 'approved'
  | 'rejected'
  | 'executing'
  // Shown for a claim whose worker never said what happened.
  | 'outcome_unknown'
  | 'executed'
  | 'failed'
  | 'superseded'
  | 'withdrawn';

export type Mutation = {
  // A step's own schedule: when it may run, its deadline, and what is
  // checked right before it runs (thermostat steps only).
  not_before?: string | null;
  not_after?: string | null;
  precondition?: Record<string, unknown> | null;
  id: string;
  request_id: string;
  request_index: number;
  provider: string;
  operation: string;
  account: string;
  status: string;
  title: string;
  reason: string;
  payload: Record<string, unknown>;
  preview: Record<string, unknown>;
  result: Record<string, unknown>;
  error: string;
  created_at: string | null;
  approved_at: string | null;
  executed_at: string | null;
  // The server's reviewer model of a gmail.send_email mutation: delivery
  // mode, variants, each body split into editable part / signature / quote,
  // and the reply thread (app/internal/mutations/email_view.go).
  email?: Record<string, unknown>;
};

export type MutationRequest = {
  id: string;
  status: MutationRequestStatus;
  title: string;
  reason: string;
  // context and result ride only with the detail read (and the alert's copy
  // of it); list rows omit them.
  context?: Record<string, unknown>;
  result?: Record<string, unknown>;
  error: string;
  superseded_by: string;
  // The earlier request this one was proposed to replace (the agent withdrew
  // that one for this); empty when it replaces nothing.
  replaces: string;
  requested_by: string;
  approved_by: string;
  // Set when an agent withdrew the request; the reason is in error.
  withdrawn_by: string;
  withdrawn_at: string | null;
  created_at: string | null;
  updated_at: string | null;
  approved_at: string | null;
  executed_at: string | null;
  observed_at: string | null;
  mutation_count: number;
  // What approving runs now, across every page of the request.
  pending_mutation_count?: number;
  // How many a stopped worker left without an outcome, for the reviewer to close.
  stale_claim_count?: number;
  review_url: string;
  // The detail read carries a page of the request's mutations, in order;
  // mutations_page says which, and where the next one starts.
  mutations?: Mutation[];
  mutations_page?: { offset: number; limit: number; total: number; next_offset: number | null };
  // The mutation policy's decision (decision, label, reasons, policy_id,
  // mode); null when no policy could touch the request.
  policy?: Record<string, unknown> | null;
  // The detail read says whether Undo applies: a thermostat change that ran.
  can_undo?: boolean;
  // ...and whether Cancel does: an approved request with steps still waiting.
  can_cancel?: boolean;
  // Approve now, run later: the earliest a step runs and its deadline.
  not_before?: string | null;
  not_after?: string | null;
  // true on the copy a push alert carries when the request was too big for
  // the 4 KB notification: the header is real, the mutations still need a read.
  partial?: boolean;
};

export async function listMutationRequests(config: AppConfig, statuses?: MutationRequestStatus[], limit?: number): Promise<MutationRequest[]> {
  const params = [statuses?.length ? `status=${statuses.join(',')}` : '', limit ? `limit=${limit}` : ''].filter(Boolean);
  const query = params.length ? `?${params.join('&')}` : '';
  const body = await request<{ requests: MutationRequest[] }>(config, `/api/mutations/requests${query}`);
  return body.requests;
}

// A review names an email's files and their sizes; the bytes, which the JSON
// would repeat several times over, wait for getEmailAttachment.
const LEAN = 'omit=attachment_data';

// A request is read a page of mutations at a time (the server's default is
// the first page); an inbox cleanup of a thousand threads read whole never
// finished loading.
export async function getMutationRequest(config: AppConfig, id: string, page?: { offset: number; limit: number }): Promise<MutationRequest> {
  const query = page ? `&offset=${page.offset}&limit=${page.limit}` : '';
  const body = await request<{ request: MutationRequest }>(config, `/api/mutations/requests/${encodeURIComponent(id)}?${LEAN}${query}`);
  return body.request;
}

// One file of an email, read when the reviewer opens it. variantId is "" for
// an email with one version. A file can take far longer than a screen may.
export async function getEmailAttachment(config: AppConfig, requestId: string, mutationId: string, variantId: string, index: number): Promise<GmailEmailAttachment> {
  const body = await request<{ attachment: GmailEmailAttachment }>(
    config,
    `/api/mutations/requests/${encodeURIComponent(requestId)}/mutations/${encodeURIComponent(mutationId)}/email-attachment?variant=${encodeURIComponent(variantId)}&index=${index}`,
    {},
    300_000,
  );
  return body.attachment;
}

export async function approveMutationRequest(config: AppConfig, id: string): Promise<MutationRequest> {
  const body = await request<{ request: MutationRequest }>(config, `/api/mutations/requests/${encodeURIComponent(id)}/approve?${LEAN}`, {
    method: 'POST',
  });
  return body.request;
}

// Mutation policies (automatic approvals): the kill switch and each policy's
// mode. Reading is open; both writes need this reviewer token.
export type MutationPolicyOverview = {
  auto_approve: boolean;
  auto_approve_forced_off: boolean;
  policies: { id: string; version: number; operation: string; mode: 'off' | 'dry_run' | 'enforce'; unreadable: string }[];
  grants: { id: string; policy_id: string; token_id: string; label: string; active: boolean; expires_at: string | null }[];
};

export async function getMutationPolicies(config: AppConfig): Promise<MutationPolicyOverview> {
  return request<MutationPolicyOverview>(config, '/api/mutations/policies');
}

export async function setMutationPolicyMode(config: AppConfig, id: string, mode: string): Promise<MutationPolicyOverview> {
  return request<MutationPolicyOverview>(config, `/api/mutations/policies/${encodeURIComponent(id)}/mode`, {
    method: 'POST',
    body: JSON.stringify({ mode }),
  });
}

export async function setAutoApprove(config: AppConfig, enabled: boolean): Promise<MutationPolicyOverview> {
  return request<MutationPolicyOverview>(config, '/api/mutations/policies/settings', {
    method: 'POST',
    body: JSON.stringify({ auto_approve: enabled }),
  });
}

// Cancel an approved request before it runs: what has not run never will.
export async function cancelMutationRequest(config: AppConfig, id: string, reason: string): Promise<MutationRequest> {
  const body = await request<{ request: MutationRequest }>(config, `/api/mutations/requests/${encodeURIComponent(id)}/cancel?${LEAN}`, {
    method: 'POST',
    body: JSON.stringify({ reason }),
  });
  return body.request;
}

// Record that nobody knows what a stopped worker did. Nothing is sent or tried again.
export async function closeUnknownMutationRequest(config: AppConfig, id: string): Promise<MutationRequest> {
  const body = await request<{ request: MutationRequest }>(config, `/api/mutations/requests/${encodeURIComponent(id)}/close-unknown?${LEAN}`, {
    method: 'POST',
  });
  return body.request;
}

// Undo puts back what a thermostat request changed: the server proposes the
// inverse from the device state the worker recorded and approves it as this
// reviewer. The answer is the new request.
export async function undoMutationRequest(config: AppConfig, id: string): Promise<MutationRequest> {
  const body = await request<{ request: MutationRequest }>(config, `/api/mutations/requests/${encodeURIComponent(id)}/undo?${LEAN}`, {
    method: 'POST',
  });
  return body.request;
}

export async function rejectMutationRequest(config: AppConfig, id: string, reason: string): Promise<MutationRequest> {
  const body = await request<{ request: MutationRequest }>(config, `/api/mutations/requests/${encodeURIComponent(id)}/reject?${LEAN}`, {
    method: 'POST',
    body: JSON.stringify({ reason }),
  });
  return body.request;
}

export async function removeMutation(config: AppConfig, requestId: string, mutationId: string): Promise<Mutation> {
  const body = await request<{ mutation: Mutation }>(
    config,
    `/api/mutations/requests/${encodeURIComponent(requestId)}/mutations/${encodeURIComponent(mutationId)}/remove?${LEAN}`,
    { method: 'POST' },
  );
  return body.mutation;
}

// Undoes removeMutation: the thread goes back into the still-pending batch.
export async function restoreMutation(config: AppConfig, requestId: string, mutationId: string): Promise<Mutation> {
  const body = await request<{ mutation: Mutation }>(
    config,
    `/api/mutations/requests/${encodeURIComponent(requestId)}/mutations/${encodeURIComponent(mutationId)}/restore?${LEAN}`,
    { method: 'POST' },
  );
  return body.mutation;
}

// The edited email replaces the mutation's message (and, with variants, marks
// the chosen one) before approval; the server normalizes and validates it.
export type UpdateEmailMutationInput = {
  delivery_mode: 'send' | 'draft';
  selected_variant_id: string;
  editor_format?: 'html';
  body_edited?: boolean;
  message: Record<string, unknown>;
};

export async function updateEmailMutation(config: AppConfig, requestId: string, mutationId: string, input: UpdateEmailMutationInput): Promise<Mutation> {
  const body = await request<{ mutation: Mutation }>(
    config,
    `/api/mutations/requests/${encodeURIComponent(requestId)}/mutations/${encodeURIComponent(mutationId)}/update-email?${LEAN}`,
    { method: 'POST', body: JSON.stringify(input) },
  );
  return body.mutation;
}

// The reviewer's edit of a Slack send: the words only. The recipient and the
// thread were validated at proposal time and stay fixed; the server checks the text.
export type UpdateSlackMessageMutationInput = { text: string };

export async function updateSlackMessageMutation(config: AppConfig, requestId: string, mutationId: string, input: UpdateSlackMessageMutationInput): Promise<Mutation> {
  const body = await request<{ mutation: Mutation }>(
    config,
    `/api/mutations/requests/${encodeURIComponent(requestId)}/mutations/${encodeURIComponent(mutationId)}/update-slack-message`,
    { method: 'POST', body: JSON.stringify(input) },
  );
  return body.mutation;
}

// The reviewer's edit of a text (android_messages.send_message): the words
// only. The number was validated at proposal time and stays fixed.
export type UpdateTextMessageMutationInput = { text: string };

export async function updateTextMessageMutation(config: AppConfig, requestId: string, mutationId: string, input: UpdateTextMessageMutationInput): Promise<Mutation> {
  const body = await request<{ mutation: Mutation }>(
    config,
    `/api/mutations/requests/${encodeURIComponent(requestId)}/mutations/${encodeURIComponent(mutationId)}/update-text-message`,
    { method: 'POST', body: JSON.stringify(input) },
  );
  return body.mutation;
}

// --- temporary mutation approval tokens -------------------------------------
//
// An agent asks for a short-lived, scoped credential that decides mutation
// requests on Zach's behalf; he approves (narrowing it), denies or revokes it
// here with the phone's own reviewer token. The wire shapes are
// ApprovalToken.JSON and the admin handler in
// app/internal/mutations/approval_tokens.go and approval_token_api.go.

export type ApprovalTokenScope = 'request' | 'operations' | 'providers' | 'all_standard';
export type ApprovalTokenAction = 'approve' | 'reject' | 'trim' | 'cancel' | 'supersede' | 'auto_approve';
export type ApprovalTokenStatus = 'pending' | 'denied' | 'withdrawn' | 'approved' | 'active' | 'revoked';
export type ApprovalTokenEffectiveStatus = ApprovalTokenStatus | 'request_expired' | 'expired';

export type ApprovalConstraints = Record<string, Record<string, string[]>>;

// Who or what one operation of a token reaches, in the server's words.
export type ApprovalTargetLine = { operation: string; kind: 'any' | 'only' | 'none'; text: string };

// What an operation can be limited to (DelegationTargets).
export type DelegationTargets = {
  action: string;
  any: string;
  none?: string;
  // The whole line under any limit, when a limit means it reaches nobody.
  limited?: string;
  // The dimensions are alternatives: only one may be limited.
  exclusive?: boolean;
  dimensions: { name: string; label: string; only: string; open?: string; format: string; example: string }[];
};

// What a token reaches. A zero cap means no cap.
export type ApprovalTokenSpec = {
  scope: ApprovalTokenScope;
  request_id?: string;
  operations?: string[];
  providers?: string[];
  accounts?: string[];
  proposer_token_ids?: string[];
  proposer_principals?: string[];
  exclude_self?: boolean;
  high_risk_operations?: string[];
  // Which targets an operation may touch: operation -> dimension -> values.
  constraints?: ApprovalConstraints;
  max_approvals: number;
  max_mutations: number;
  max_mutations_per_request: number;
};

export type ApprovalToken = {
  id: string;
  status: ApprovalTokenStatus;
  // The stored status read against the clock.
  effective_status: ApprovalTokenEffectiveStatus;
  active: boolean;
  exhausted: boolean;
  requested_by_client: string;
  requested_by_token_id: string;
  requested_by_principal: string;
  reason: string;
  // high_risk lists the explicit opt-in operations (external communication,
  // sharing, destruction) and requested escalated payloads; null when none.
  requested: {
    spec: ApprovalTokenSpec;
    actions: ApprovalTokenAction[];
    ttl_seconds: number;
    high_risk: string[] | null;
    high_risk_operations?: string[] | null;
    escalatable_high_risk?: string[] | null;
    auto_approve?: boolean;
    target_lines?: ApprovalTargetLine[];
  };
  request_expires_at: string | null;
  granted: {
    spec: ApprovalTokenSpec;
    actions: ApprovalTokenAction[];
    ttl_seconds: number;
    confirmed_high_risk: boolean;
    high_risk: string[] | null;
    auto_approve?: boolean;
    target_lines?: ApprovalTargetLine[];
  };
  decided_at: string | null;
  decided_by: string;
  decided_via: string;
  decision_note: string;
  expires_at: string | null;
  claimed_at: string | null;
  token_prefix: string;
  revoked_at: string | null;
  revoked_by: string;
  revoke_reason: string;
  withdrawn_at?: string | null;
  withdrawn_by?: string;
  withdraw_reason?: string;
  replaces_token_id?: string;
  superseded_by_token_id?: string;
  use_count: number;
  approvals_used: number;
  mutations_used: number;
  last_used_at: string | null;
  created_at: string | null;
  updated_at: string | null;
};

// One attempt the token made, allowed or refused.
export type ApprovalTokenUse = {
  id: string;
  token_id: string;
  request_id: string;
  mutation_id: string;
  action: string;
  allowed: boolean;
  refusal_reason: string;
  client_name: string;
  mutation_count: number;
  created_at: string;
};

export type DelegationTier = 'forbidden' | 'explicit_opt_in' | 'standard';

export type DelegationTierEntry = {
  operation: string;
  provider?: string;
  tier: DelegationTier;
  escalatable?: boolean;
  escalation_description?: string;
  targets?: DelegationTargets;
};

export type ApprovalTokenDetail = {
  approval_token: ApprovalToken;
  uses: ApprovalTokenUse[];
  // This token's approvals no worker has claimed yet: what revoking it now
  // sends back to review.
  unclaimed_approved_requests_count: number;
  delegation_tiers: DelegationTierEntry[];
  // Contact names behind the values the token is limited to.
  target_names?: Record<string, string[]>;
  // A request-scoped token's target: its operations at their payload-aware
  // tier, with why a standard one is explicit opt-in there.
  target_request?: { id: string; exists: boolean; operations: ApprovalTokenTargetOperation[] } | null;
};

export type ApprovalTokenTargetOperation = { operation: string; provider: string; tier: DelegationTier; reason?: string };

// Zach's approval: every field left out keeps what the agent asked for; a
// field sent may only narrow it. An explicit opt-in operation or escalated
// payload is granted only when named and confirmed_high_risk is true.
export type ApprovalTokenDecisionInput = {
  scope?: ApprovalTokenScope;
  request_id?: string;
  operations?: string[];
  high_risk_operations?: string[];
  providers?: string[];
  accounts?: string[];
  proposer_token_ids?: string[];
  proposer_principals?: string[];
  exclude_self?: boolean;
  // Replaces what was asked: each asked limit must still be there, no wider.
  constraints?: ApprovalConstraints;
  max_approvals?: number;
  max_mutations?: number;
  max_mutations_per_request?: number;
  actions?: ApprovalTokenAction[];
  ttl?: string;
  note?: string;
  confirmed_high_risk?: boolean;
  decided_via?: string;
};

const approvalTokensPath = '/api/mutations/approval-tokens';
const approvalTokenPath = (id: string, action?: string) =>
  `${approvalTokensPath}/${encodeURIComponent(id)}${action ? `/${action}` : ''}`;

export async function listApprovalTokens(
  config: AppConfig,
  options: { statuses?: ApprovalTokenStatus[]; limit?: number } = {},
): Promise<ApprovalToken[]> {
  const query = new URLSearchParams();
  if (options.statuses?.length) query.set('status', options.statuses.join(','));
  if (options.limit) query.set('limit', String(options.limit));
  const suffix = query.toString();
  const body = await request<{ approval_tokens: ApprovalToken[] | null }>(config, `${approvalTokensPath}${suffix ? `?${suffix}` : ''}`);
  return body.approval_tokens ?? [];
}

export async function getApprovalToken(config: AppConfig, id: string): Promise<ApprovalTokenDetail> {
  const body = await request<ApprovalTokenDetail>(config, approvalTokenPath(id));
  return { ...body, uses: body.uses ?? [], delegation_tiers: body.delegation_tiers ?? [] };
}

export async function approveApprovalToken(config: AppConfig, id: string, input: ApprovalTokenDecisionInput = {}): Promise<ApprovalToken> {
  const body = await request<{ approval_token: ApprovalToken }>(config, approvalTokenPath(id, 'approve'), {
    method: 'POST',
    body: JSON.stringify({ ...input, decided_via: 'phone' }),
  });
  return body.approval_token;
}

export async function denyApprovalToken(config: AppConfig, id: string, note?: string): Promise<ApprovalToken> {
  const trimmed = note?.trim();
  const body = await request<{ approval_token: ApprovalToken }>(config, approvalTokenPath(id, 'deny'), {
    method: 'POST',
    body: JSON.stringify(trimmed ? { note: trimmed, decided_via: 'phone' } : { decided_via: 'phone' }),
  });
  return body.approval_token;
}

export async function revokeApprovalToken(config: AppConfig, id: string, reason?: string): Promise<ApprovalToken> {
  const trimmed = reason?.trim();
  const body = await request<{ approval_token: ApprovalToken }>(config, approvalTokenPath(id, 'revoke'), {
    method: 'POST',
    body: JSON.stringify(trimmed ? { reason: trimmed } : {}),
  });
  return body.approval_token;
}

// --- push -------------------------------------------------------------------

export type PushDevice = {
  expo_push_token: string;
  client_name: string;
  device_name: string;
  platform: string;
  app_version: string;
  capabilities?: string[];
  disabled_channels?: string[];
  status: string;
  registered_at: string;
};

export async function registerPushDevice(
  config: AppConfig,
  input: {
    expo_push_token: string;
    device_name: string;
    platform: string;
    app_version: string;
    capabilities: string[];
    disabled_channels?: string[];
  },
): Promise<PushDevice> {
  const body = await request<{ device: PushDevice }>(config, '/api/push/register', {
    method: 'POST',
    body: JSON.stringify(input),
  });
  return body.device;
}

export type PushReport = { devices: number; sent: number; failed: number; disabled: number; errors?: string[] };

export type PushAction = {
  id: string;
  title: string;
  destructive: boolean;
  opens_app: boolean;
  text_input?: { placeholder: string; submit_title: string };
};
export type PushCategory = { id: string; actions: PushAction[] };

// The server owns the category list (app/internal/push/categories.go); the
// app registers whatever it publishes so a new button needs no app release.
export async function fetchPushCategories(config: AppConfig): Promise<PushCategory[]> {
  const body = await request<{ categories: PushCategory[] }>(config, '/api/push/categories');
  return body.categories;
}

export async function sendTestPush(config: AppConfig): Promise<PushReport> {
  const body = await request<{ report: PushReport }>(config, '/api/push/test', { method: 'POST' });
  return body.report;
}

// A cheap authenticated probe used by the login screen.
export async function probe(config: AppConfig): Promise<void> {
  await request<unknown>(config, '/api/timeline?limit=1');
}

// --- search (the app's hybrid search tool, POST /api/tools/search) --------

export type SearchMode = 'hybrid' | 'keyword' | 'exact';

export type SearchHit = {
  source: string;
  subsource?: string;
  context?: string;
  who?: string;
  occurred_at: string;
  account?: string;
  ref: string;
  text: string;
  score?: number;
  title?: string;
  source_table?: string;
  source_pk?: Record<string, unknown> | string;
  priority?: Priority;
};

export type SearchResult = {
  query: string;
  mode: string;
  priority_scope: 'all' | 'selected' | 'invalid';
  selected_priorities: Priority[];
  returned_priority_counts: Partial<Record<Priority, number>>;
  hint_codes: string[];
  suggested_priorities: Priority[];
  total_rows: number;
  rows: SearchHit[];
  hint?: string;
  fallback_reason?: string;
  error?: string;
};

export async function search(
  config: AppConfig,
  input: { query: string; mode?: SearchMode; max_results?: number; priorities?: Priority[]; sources?: string[]; since?: string },
): Promise<SearchResult> {
  const body = await request<{ data: SearchResult }>(config, '/api/tools/search', {
    method: 'POST',
    body: JSON.stringify(input),
  });
  const selected = body.data.selected_priorities ?? input.priorities ?? [];
  return {
    ...body.data,
    priority_scope: body.data.priority_scope ?? (selected.length ? 'selected' : 'all'),
    selected_priorities: selected,
    returned_priority_counts: body.data.returned_priority_counts ?? {},
    hint_codes: body.data.hint_codes ?? [],
    suggested_priorities: body.data.suggested_priorities ?? [],
    rows: body.data.rows ?? [],
  };
}

// A search hit's ref is "<adapter>:<event_id>"; the timeline item endpoint
// wants the two halves.
export function splitRef(ref: string): { adapter: string; eventId: string } | null {
  const idx = ref.indexOf(':');
  if (idx <= 0) return null;
  return { adapter: ref.slice(0, idx), eventId: ref.slice(idx + 1) };
}

// --- timeline notifications ------------------------------------------------
//
// One global switch for the direct and scan timeline notifications, separate from
// the OS permission, plus the ledger of everything sent and what became of it.

export type NotificationEvent = {
  id: string;
  source: string;
  priority: string;
  created_at: string;
  actor: string;
  title: string;
  body: string;
  // pending → fanned_out | no_devices | cancelled | muted
  status: string;
  preview?: { title?: string; subtitle?: string; body?: string; icon?: string; route?: string };
  devices: number;
  accepted: number;
  opened: number;
  failed: number;
  suppressed_channel?: number;
  suppressed_device?: number;
  suppressed_read: number;
  suppressed_replied: number;
  // Android deliveries skipped because another app on the phone already
  // posted a notification for the same event.
  suppressed_notified: number;
};

export type NotificationLedger = {
  enabled: boolean;
  status: string;
  last_run_at: string;
  error: string;
  events: NotificationEvent[];
  has_more: boolean;
  next_cursor?: string;
};

export type NotificationDevice = {
  id: string; transport: string; device_name: string; platform: string; app_version: string;
  status: string; registered_at: string; last_open: string | null; last_sent: string | null;
};
export function fetchPushDevices(config: AppConfig): Promise<{devices: NotificationDevice[]}> {
  return request(config, '/api/notifications/devices');
}
export function setPushDeviceStatus(config: AppConfig, id: string, status: 'active' | 'stopped'): Promise<{status: string}> {
  return request(config, '/api/notifications/devices/status', {method: 'POST', body: JSON.stringify({id, status})});
}

export async function fetchNotificationLedger(config: AppConfig, params: { limit?: number; before?: string } = {}): Promise<NotificationLedger> {
  const query = new URLSearchParams();
  if (params.limit) query.set('limit', String(params.limit));
  if (params.before) query.set('before', params.before);
  const suffix = query.toString();
  const body = await request<NotificationLedger>(config, `/api/notifications${suffix ? `?${suffix}` : ''}`);
  return {
    ...body,
    events: (body.events ?? []).map((event) => ({
      ...event,
      suppressed_read: event.suppressed_read ?? 0,
      suppressed_replied: event.suppressed_replied ?? 0,
      suppressed_notified: event.suppressed_notified ?? 0,
    })),
    has_more: body.has_more ?? false,
  };
}

export function setNotificationsEnabled(config: AppConfig, enabled: boolean): Promise<{ enabled: boolean }> {
  return request(config, '/api/notifications/settings', { method: 'POST', body: JSON.stringify({ enabled }) });
}

// --- MCP connections ----------------------------------------------------------
// Remote MCP servers PDW proxies (Skills, Tasks, …). The same management API
// as the web /connections page; credentials never come back from the server.

export type McpConnection = {
  name: string;
  url: string;
  enabled: boolean;
  all_clients: boolean;
  clients: string[] | null;
  status: string;
  tool_count: number;
  version: number;
  authenticated: boolean;
};

export type NewMcpConnection = {
  name: string;
  url: string;
  token: string;
  client_id: string;
  client_secret: string;
  scopes: string[];
  all_clients: boolean;
  clients: string[];
};

export async function fetchConnections(config: AppConfig): Promise<McpConnection[]> {
  const body = await request<{ connections: McpConnection[] | null }>(config, '/api/connections');
  return body.connections ?? [];
}

export function createConnection(config: AppConfig, input: NewMcpConnection): Promise<McpConnection> {
  return request(config, '/api/connections', { method: 'POST', body: JSON.stringify(input) });
}

const connectionPath = (name: string, action: string) => `/api/connections/${encodeURIComponent(name)}/${action}`;

// A one-time link for the system browser: it binds that browser to the OAuth
// flow, and the provider's callback returns to pdw://connections.
export async function beginConnectionAuth(config: AppConfig, name: string): Promise<string> {
  const body = await request<{ start_url?: string }>(config, `${connectionPath(name, 'authorize')}?return=app`, { method: 'POST' });
  // An older server answers with a web-only flow the phone cannot finish.
  if (!body.start_url) throw new Error('This PDW server cannot sign in from the phone yet. Update the server and try again.');
  return body.start_url;
}

export function refreshConnection(config: AppConfig, name: string): Promise<{ ok: boolean }> {
  return request(config, connectionPath(name, 'refresh'), { method: 'POST' });
}

export function changeConnection(
  config: AppConfig,
  connection: McpConnection,
  action: 'enable' | 'disable' | 'remove' | 'access',
  access?: { all_clients: boolean; clients: string[] },
): Promise<{ ok: boolean }> {
  return request(config, connectionPath(connection.name, action), {
    method: 'POST',
    body: JSON.stringify({ version: connection.version, ...access }),
  });
}
