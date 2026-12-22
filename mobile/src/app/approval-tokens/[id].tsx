import { Stack, router, useFocusEffect, useLocalSearchParams } from 'expo-router';
import { useCallback, useState, type ReactNode } from 'react';
import { ActivityIndicator, Alert, KeyboardAvoidingView, Pressable, RefreshControl, ScrollView, StyleSheet, Switch, TextInput, View } from 'react-native';
import { useSafeAreaInsets } from 'react-native-safe-area-context';

import { StatusPill } from '@/components/status-pill';
import { ThemedText } from '@/components/themed-text';
import { ThemedView } from '@/components/themed-view';
import { Palette, Spacing } from '@/constants/theme';
import { useTheme } from '@/hooks/use-theme';
import {
  approveApprovalToken,
  denyApprovalToken,
  getApprovalToken,
  getMutationRequest,
  revokeApprovalToken,
  type ApprovalToken,
  type ApprovalTokenAction,
  type ApprovalTokenDetail,
} from '@/lib/api';
import {
  AUTO_APPROVE_SUMMARY,
  PROPOSER_FILTER_HINT,
  approvalChoiceLabel,
  approvalConstraintChips,
  approvalOperationChoices,
  approvalScopeSummary,
  approvalTargetLines,
  approvalTokenBudgets,
  approvalTokenHasAutoApprove,
  approvalTokenIsGranted,
  approvalTokenIsHighRisk,
  approvalTokenTimeLabel,
  approvalTokenUseSummary,
  buildApprovalDecision,
  draftHighRiskItems,
  draftIsModified,
  draftLimitChoices,
  formatDuration,
  initialApprovalDraft,
  setDraftExcludeSelf,
  setDraftLimit,
  toggleDraftAction,
  toggleDraftHighRiskPayload,
  toggleDraftOperation,
  ttlChoices,
  type ApprovalDraft,
  type ApprovalOperationChoice,
} from '@/lib/approval-tokens';
import { formatWhen } from '@/lib/format';
import { useConfig } from '@/lib/session';

const errorText = (e: unknown) => (e instanceof Error ? e.message : String(e));

// One approval token: who asked and why, what it reaches, and what it did.
// A pending request opens on a summary-first decision card with Approve/Deny
// right below the summary & Risk Banner and a collapsed Narrow/customize
// drawer underneath; an approved or active token is revoked here. Push alerts
// open this screen directly (data.route /approval-tokens/<id>).
export default function ApprovalTokenScreen() {
  const { id } = useLocalSearchParams<{ id: string }>();
  // Keyed by id so a second alert opens a fresh screen, never a stale draft.
  return <ApprovalTokenReview key={id} id={id ?? ''} />;
}

type Loaded = { detail: ApprovalTokenDetail; choices: ApprovalOperationChoice[]; targetError: string | null };

function ApprovalTokenReview({ id }: { id: string }) {
  const config = useConfig();
  const theme = useTheme();
  const insets = useSafeAreaInsets();
  const [loaded, setLoaded] = useState<Loaded | null>(null);
  const [draft, setDraft] = useState<ApprovalDraft | null>(null);
  const [refreshing, setRefreshing] = useState(false);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const load = useCallback(
    async (resetDraft: boolean) => {
      try {
        const detail = await getApprovalToken(config, id);
        const token = detail.approval_token;
        let target: string[] = [];
        let targetError: string | null = null;
        if (token.effective_status === 'pending' && token.requested.spec.scope === 'request' && token.requested.spec.request_id) {
          try {
            const request = await getMutationRequest(config, token.requested.spec.request_id);
            target = (request.mutations ?? []).map((m) => m.operation);
          } catch (e) {
            targetError = errorText(e);
          }
        }
        const choices = approvalOperationChoices(token, detail.delegation_tiers, target, detail.target_request?.operations ?? []);
        setLoaded({ detail, choices, targetError });
        setDraft((current) =>
          token.effective_status !== 'pending' ? null : resetDraft || !current ? initialApprovalDraft(token, choices) : current,
        );
        setError(null);
      } catch (e) {
        setError(errorText(e));
      }
    },
    [config, id],
  );
  const pull = useCallback(async () => {
    setRefreshing(true);
    await load(false);
    setRefreshing(false);
  }, [load]);

  useFocusEffect(
    useCallback(() => {
      void load(false);
    }, [load]),
  );

  const decide = async (run: () => Promise<ApprovalToken>) => {
    setBusy(true);
    try {
      await run();
      await load(true);
    } catch (e) {
      setError(errorText(e));
    } finally {
      setBusy(false);
    }
  };

  if (!loaded) {
    return (
      <ThemedView style={styles.center}>
        <Stack.Screen options={{ title: 'Approval token' }} />
        {error ? (
          <Pressable onPress={() => void load(true)} style={styles.errorBox}>
            <ThemedText style={styles.errorText}>{error} — tap to retry</ThemedText>
          </Pressable>
        ) : (
          <ActivityIndicator />
        )}
      </ThemedView>
    );
  }

  const token = loaded.detail.approval_token;
  const pending = token.effective_status === 'pending';
  const revocable = token.effective_status === 'approved' || token.effective_status === 'active';
  const granted = approvalTokenIsGranted(token);
  const unclaimed = loaded.detail.unclaimed_approved_requests_count ?? 0;

  const approve = () => {
    if (!draft) return;
    const decision = buildApprovalDecision(token, draft, loaded.choices);
    if (!decision.ok) {
      setError(decision.error);
      return;
    }
    void decide(() => approveApprovalToken(config, token.id, decision.input));
  };
  const deny = () => void decide(() => denyApprovalToken(config, token.id, draft?.note));
  const revoke = () =>
    Alert.alert('Revoke this token?', 'It stops deciding requests now. Requests it approved that have not started go back to you for review.', [
      { text: 'Cancel', style: 'cancel' },
      { text: 'Revoke', style: 'destructive', onPress: () => void decide(() => revokeApprovalToken(config, token.id, 'revoked from the phone')) },
    ]);

  return (
    <KeyboardAvoidingView style={styles.flex} behavior="padding">
      <Stack.Screen options={{ title: 'Approval token' }} />
      <ScrollView
        style={{ backgroundColor: theme.background }}
        contentContainerStyle={[styles.content, { paddingBottom: insets.bottom + Spacing.five }]}
        keyboardShouldPersistTaps="handled"
        refreshControl={<RefreshControl refreshing={refreshing} onRefresh={() => void pull()} />}>
        <View style={[styles.hero, { backgroundColor: theme.backgroundElement }]}>
          <View style={styles.row}>
            <StatusPill status={token.effective_status} />
            {approvalTokenHasAutoApprove(token) ? <Tag text="auto-approve" color={theme.accent} /> : null}
            {approvalTokenIsHighRisk(token) ? <Tag text="high-risk" color={Palette.danger} /> : null}
            {token.exhausted ? <Tag text="Cap used up" color={Palette.warning} /> : null}
          </View>
          <ThemedText type="smallBold">{token.requested_by_client || 'unknown agent'} asks to decide requests for you</ThemedText>
          {token.reason ? <ThemedText type="small">{token.reason}</ThemedText> : null}
          <ThemedText type="small" themeColor="textSecondary">
            {[
              formatWhen(token.created_at),
              token.requested_by_principal ? `principal ${token.requested_by_principal}` : '',
              token.requested_by_token_id ? `token ${token.requested_by_token_id}` : '',
            ].filter(Boolean).join(' · ')}
          </ThemedText>
          <ThemedText type="small" themeColor="textSecondary">{approvalTokenTimeLabel(token)}</ThemedText>
        </View>

        {error ? <ThemedText style={styles.errorText}>{error}</ThemedText> : null}

        {pending && draft ? (
          <ApprovalControls token={token} loaded={loaded} draft={draft} onChange={setDraft} busy={busy} onApprove={approve} onDeny={deny} />
        ) : (
          <>
            <Card title={granted ? 'Granted' : 'Asked for'}>
              <ScopeLines detail={loaded.detail} granted={granted} />
            </Card>
            {granted ? (
              <Card title="Asked for">
                <ScopeLines detail={loaded.detail} granted={false} />
              </Card>
            ) : null}
          </>
        )}

        {revocable && unclaimed > 0 ? (
          <View style={[styles.warnBanner, { borderColor: Palette.warning }]}>
            <ThemedText type="small" style={{ color: Palette.warning }}>
              {unclaimed} request{unclaimed === 1 ? '' : 's'} this token approved {unclaimed === 1 ? 'has' : 'have'} not started yet; revoking now sends{' '}
              {unclaimed === 1 ? 'it' : 'them'} back to review.
            </ThemedText>
          </View>
        ) : null}

        {revocable ? (
          <Pressable accessibilityRole="button" disabled={busy} onPress={revoke} style={[styles.button, styles.destructive, busy && styles.disabled]}>
            <ThemedText type="smallBold" style={styles.buttonText}>Revoke</ThemedText>
          </Pressable>
        ) : null}

        <DecisionLines token={token} />

        <Card title={`Audit log${token.use_count ? ` (${token.use_count})` : ''}`}>
          {loaded.detail.uses.length === 0 ? (
            <ThemedText type="small" themeColor="textSecondary">Nothing used yet.</ThemedText>
          ) : (
            loaded.detail.uses.map((use) => {
              const line = (
                <View style={styles.useRow}>
                  <ThemedText type="small" style={!use.allowed ? styles.errorText : undefined}>{approvalTokenUseSummary(use)}</ThemedText>
                  <ThemedText type="small" themeColor="textSecondary">
                    {[formatWhen(use.created_at), use.client_name, use.request_id ? `request ${use.request_id}` : ''].filter(Boolean).join(' · ')}
                    {use.request_id ? ' →' : ''}
                  </ThemedText>
                </View>
              );
              return use.request_id ? (
                <Pressable key={use.id} accessibilityRole="link" onPress={() => router.push({ pathname: '/mutations/[id]', params: { id: use.request_id } })}>
                  {line}
                </Pressable>
              ) : (
                <View key={use.id}>{line}</View>
              );
            })
          )}
        </Card>
      </ScrollView>
    </KeyboardAvoidingView>
  );
}

function ScopeLines({ detail, granted }: { detail: ApprovalTokenDetail; granted: boolean }) {
  const token = detail.approval_token;
  const side = granted ? token.granted : token.requested;
  const highRisk = side.high_risk ?? [];
  return (
    <>
      <ThemedText type="small">{approvalScopeSummary(side.spec)}</ThemedText>
      {approvalTargetLines(side.spec, detail.delegation_tiers, detail.target_names).map((line) => (
        <ThemedText key={line.operation} type="smallBold" style={line.kind === 'any' ? styles.errorText : undefined}>{line.text}</ThemedText>
      ))}
      <ThemedText type="small" themeColor="textSecondary">Actions: {side.actions.join(', ') || 'none'}</ThemedText>
      <ThemedText type="small" themeColor="textSecondary">
        {granted ? `Lasts ${formatDuration(side.ttl_seconds)}` : `For ${formatDuration(side.ttl_seconds)}`}
        {granted && token.expires_at ? ` · until ${formatWhen(token.expires_at)}` : ''}
      </ThemedText>
      {approvalTokenBudgets(token, granted ? 'granted' : 'requested').map((line) => (
        <ThemedText key={line} type="small" themeColor="textSecondary">{line}</ThemedText>
      ))}
      {highRisk.length ? (
        <ThemedText type="small" style={styles.errorText}>
          High risk: {highRisk.join(', ')}{granted && token.granted.confirmed_high_risk ? ' (confirmed)' : ''}
        </ThemedText>
      ) : null}
    </>
  );
}

function DecisionLines({ token }: { token: ApprovalToken }) {
  const lines = [
    token.decided_at ? `${token.status === 'denied' ? 'Denied' : 'Approved'} ${formatWhen(token.decided_at)}${token.decided_by ? ` by ${token.decided_by}` : ''}${token.decided_via ? ` via ${token.decided_via}` : ''}` : '',
    token.decision_note ? `Note: ${token.decision_note}` : '',
    token.withdrawn_at ? `Withdrawn ${formatWhen(token.withdrawn_at)}${token.withdrawn_by ? ` by ${token.withdrawn_by}` : ''}${token.withdraw_reason ? ` · ${token.withdraw_reason}` : ''}` : '',
    token.replaces_token_id ? `Replaces ${token.replaces_token_id}` : '',
    token.superseded_by_token_id ? `Replaced by ${token.superseded_by_token_id}` : '',
    token.claimed_at ? `Claimed ${formatWhen(token.claimed_at)}${token.token_prefix ? ` · ${token.token_prefix}…` : ''}` : '',
    token.last_used_at ? `Last used ${formatWhen(token.last_used_at)}` : '',
    token.revoked_at ? `Revoked ${formatWhen(token.revoked_at)}${token.revoked_by ? ` by ${token.revoked_by}` : ''}${token.revoke_reason ? ` · ${token.revoke_reason}` : ''}` : '',
  ].filter(Boolean);
  if (!lines.length) return null;
  return (
    <View style={styles.decision}>
      {lines.map((line) => <ThemedText key={line} type="small" themeColor="textSecondary">{line}</ThemedText>)}
    </View>
  );
}

function ApprovalControls({
  token,
  loaded,
  draft,
  onChange,
  busy,
  onApprove,
  onDeny,
}: {
  token: ApprovalToken;
  loaded: Loaded;
  draft: ApprovalDraft;
  onChange: (draft: ApprovalDraft) => void;
  busy: boolean;
  onApprove: () => void;
  onDeny: () => void;
}) {
  const theme = useTheme();
  const [narrowOpen, setNarrowOpen] = useState(draft.narrowOpen);
  const spec = token.requested.spec;
  const set = (patch: Partial<ApprovalDraft>) => onChange({ ...draft, ...patch });
  const toggle = <T extends string>(list: T[], value: T): T[] => (list.includes(value) ? list.filter((v) => v !== value) : [...list, value]);
  const highRiskItems = draftHighRiskItems(draft, loaded.choices, loaded.detail.target_names);
  const limitChoices = draftLimitChoices(draft, loaded.choices);
  const modified = draftIsModified(token, draft, loaded.choices);
  const hasAutoApprove = token.requested.actions.includes('auto_approve');
  const otherActions = token.requested.actions.filter((a) => a !== 'auto_approve');
  const chips = approvalConstraintChips(spec);
  const autoApproveChecked = draft.actions.includes('auto_approve');
  const excludeSelfLocked = Boolean(spec.exclude_self);
  const inputStyle = [styles.input, { backgroundColor: theme.backgroundElement, color: theme.text }];

  return (
    <>
      {/* 1. Primary decision card: summary + Risk Banner + Approve / Deny */}
      <Card title="Asked for">
        <ThemedText type="small">{approvalScopeSummary(spec)}</ThemedText>
        {hasAutoApprove ? (
          <View style={styles.autoCallout}>
            <Tag text="auto-approve" color={theme.accent} />
            <ThemedText type="small" style={styles.grow}>{AUTO_APPROVE_SUMMARY}</ThemedText>
          </View>
        ) : null}
        {otherActions.length > 0 || !hasAutoApprove ? (
          <ThemedText type="small" themeColor="textSecondary">
            {hasAutoApprove ? `Also: ${otherActions.join(', ')}` : `Actions: ${token.requested.actions.join(', ') || 'none'}`}
          </ThemedText>
        ) : null}
        <ThemedText type="small" themeColor="textSecondary">TTL: {formatDuration(token.requested.ttl_seconds)}</ThemedText>
        {chips.length > 0 ? (
          <View style={styles.row}>
            {chips.map((chip) => (
              <Tag key={chip} text={chip} color={Palette.neutral} />
            ))}
          </View>
        ) : null}

        {highRiskItems.length > 0 ? (
          <View style={[styles.riskBanner, { borderColor: Palette.danger }]}>
            <ThemedText type="smallBold" style={styles.errorText}>High-risk permissions included</ThemedText>
            {highRiskItems.map((item) => (
              <ThemedText key={`${item.kind}:${item.operation}`} type={item.unlimited ? 'smallBold' : 'small'} style={styles.errorText}>
                • {item.operation} — {item.why}
              </ThemedText>
            ))}
            <ThemedText type="small" themeColor="textSecondary">
              Approving grants these high-risk permissions.{' '}
              {highRiskItems.some((item) => item.unlimited) ? 'Fill in a limit below to allow only named targets, or uncheck any' : 'Uncheck any'} in Narrow / customize below to leave them out.
            </ThemedText>
          </View>
        ) : null}

        {limitChoices.map((choice) => (
          <View key={choice.operation} style={styles.limit}>
            <ThemedText type="smallBold">Limit {choice.operation}</ThemedText>
            {choice.targets?.dimensions.map((dimension) => (
              <View key={dimension.name} style={styles.limit}>
                <ThemedText type="small" themeColor="textSecondary">
                  {dimension.label}{choice.askedLimits?.[dimension.name]?.length ? ' (asked; you can shorten this list)' : ''}
                </ThemedText>
                <TextInput
                  accessibilityLabel={`Allowed ${dimension.label} for ${choice.operation}`}
                  placeholder={`No limit. Allow only, e.g. ${dimension.example}`}
                  placeholderTextColor={theme.textSecondary}
                  autoCapitalize="none"
                  autoCorrect={false}
                  value={draft.limits[choice.operation]?.[dimension.name] ?? ''}
                  onChangeText={(value) => onChange(setDraftLimit(draft, choice.operation, dimension.name, value))}
                  style={inputStyle}
                />
              </View>
            ))}
            {choice.targets?.exclusive ? (
              <ThemedText type="small" themeColor="textSecondary">Fill in one of these: a message goes to one or the other.</ThemedText>
            ) : null}
          </View>
        ))}

        <View style={styles.actions}>
          <Pressable accessibilityRole="button" disabled={busy} onPress={onDeny} style={[styles.button, styles.grow, { backgroundColor: theme.backgroundSelected }, busy && styles.disabled]}>
            <ThemedText type="smallBold">Deny</ThemedText>
          </Pressable>
          <Pressable accessibilityRole="button" disabled={busy} onPress={onApprove} style={[styles.button, styles.grow, { backgroundColor: Palette.success }, busy && styles.disabled]}>
            <ThemedText type="smallBold" style={styles.buttonText}>{busy ? 'Working…' : 'Approve'}</ThemedText>
          </Pressable>
        </View>
      </Card>

      {/* 2. Collapsed "Narrow / customize" disclosure */}
      <Pressable
        accessibilityRole="button"
        accessibilityState={{ expanded: narrowOpen }}
        onPress={() => setNarrowOpen((v) => !v)}
        style={[styles.drawerToggle, { borderColor: theme.surfaceBorder, backgroundColor: theme.backgroundElement }]}>
        <ThemedText type="smallBold" style={styles.grow}>
          {narrowOpen ? '▾ ' : '▸ '}Narrow or customize scope, caps, TTL
        </ThemedText>
        {modified ? <Tag text="modified" color={Palette.warning} /> : null}
      </Pressable>

      {narrowOpen ? (
        <>
          {loaded.choices.length ? (
            <Card title="Operations">
              {loaded.targetError ? (
                <ThemedText type="small" style={styles.errorText}>Could not read the request: {loaded.targetError}</ThemedText>
              ) : null}
              {loaded.choices.map((choice) => {
                const opChecked = choice.locked || draft.operations.includes(choice.operation);
                const payloadChecked = draft.highRiskOperations.includes(choice.operation);
                return (
                  <View key={choice.operation}>
                    <CheckRow
                      label={approvalChoiceLabel(choice)}
                      checked={opChecked}
                      disabled={choice.locked}
                      tag={choice.highRisk ? <Tag text="High risk" color={Palette.danger} /> : choice.locked ? <Tag text="in the request" /> : null}
                      onToggle={() => onChange(toggleDraftOperation(draft, choice))}
                    />
                    {choice.escalatable ? (
                      <View style={styles.subCheck}>
                        <CheckRow
                          label={`Allow high-risk payload: ${choice.escalationDescription || 'Escalated payloads'}`}
                          checked={payloadChecked}
                          disabled={choice.highRiskPayloadLocked || !opChecked}
                          onToggle={() => onChange(toggleDraftHighRiskPayload(draft, choice))}
                        />
                        {choice.highRiskPayloadLocked ? (
                          <ThemedText type="small" themeColor="textSecondary" style={styles.subNote}>
                            Blocked ({spec.scope} scope covers standard payloads only)
                          </ThemedText>
                        ) : !choice.highRiskPayloadRequested ? (
                          <ThemedText type="small" themeColor="textSecondary" style={styles.subNote}>
                            Blocked unless enabled (requested standard payloads only)
                          </ThemedText>
                        ) : null}
                      </View>
                    ) : null}
                  </View>
                );
              })}
            </Card>
          ) : null}

          {spec.scope === 'providers' ? (
            <Card title="Providers">
              <ThemedText type="small" themeColor="textSecondary">
                Providers scope covers standard payloads only and cannot be widened into escalated payloads.
              </ThemedText>
              {(spec.providers ?? []).map((provider) => (
                <CheckRow key={provider} label={provider} checked={draft.providers.includes(provider)} onToggle={() => set({ providers: toggle(draft.providers, provider) })} />
              ))}
            </Card>
          ) : null}

          <Card title="Actions">
            {token.requested.actions.map((action) => {
              const isAuto = action === 'auto_approve';
              const disabled = isAuto && draft.excludeSelf;
              return (
                <View key={action}>
                  <CheckRow
                    label={isAuto ? `auto_approve — ${AUTO_APPROVE_SUMMARY}` : action}
                    checked={draft.actions.includes(action)}
                    disabled={disabled}
                    onToggle={() => onChange(toggleDraftAction(draft, action as ApprovalTokenAction, excludeSelfLocked))}
                  />
                  {isAuto && draft.excludeSelf ? (
                    <ThemedText type="small" themeColor="textSecondary" style={styles.subNote}>
                      Disabled while exclude self is checked.
                    </ThemedText>
                  ) : null}
                </View>
              );
            })}
          </Card>

          <Card title="Lasts">
            <View style={styles.row}>
              {ttlChoices(token.requested.ttl_seconds).map((choice) => {
                const selected = draft.ttl === choice.ttl;
                return (
                  <Pressable
                    key={choice.label}
                    accessibilityRole="button"
                    accessibilityState={{ selected }}
                    onPress={() => set({ ttl: choice.ttl })}
                    style={[styles.chip, { borderColor: theme.surfaceBorder }, selected && { backgroundColor: theme.backgroundSelected }]}>
                    <ThemedText type="small">{choice.label}</ThemedText>
                  </Pressable>
                );
              })}
            </View>
          </Card>

          <Card title="Constraints">
            {spec.accounts?.length ? (
              spec.accounts.map((account) => (
                <CheckRow key={account} label={account} checked={draft.accounts.includes(account)} onToggle={() => set({ accounts: toggle(draft.accounts, account) })} />
              ))
            ) : (
              <TextInput
                accessibilityLabel="Limit to accounts"
                placeholder="Accounts (comma-separated, optional)"
                placeholderTextColor={theme.textSecondary}
                autoCapitalize="none"
                autoCorrect={false}
                value={draft.extraAccounts}
                onChangeText={(value) => set({ extraAccounts: value })}
                style={inputStyle}
              />
            )}
            <CapInput label="Max approvals" value={draft.maxApprovals} asked={spec.max_approvals} onChange={(value) => set({ maxApprovals: value })} />
            <CapInput label="Max mutations" value={draft.maxMutations} asked={spec.max_mutations} onChange={(value) => set({ maxMutations: value })} />
            <CapInput label="Max per request" value={draft.maxMutationsPerRequest} asked={spec.max_mutations_per_request} onChange={(value) => set({ maxMutationsPerRequest: value })} />
            <TextInput
              accessibilityLabel="Proposer token IDs"
              placeholder="Proposer token IDs (comma-separated)"
              placeholderTextColor={theme.textSecondary}
              autoCapitalize="none"
              autoCorrect={false}
              value={draft.proposerTokenIds}
              onChangeText={(value) => set({ proposerTokenIds: value })}
              style={inputStyle}
            />
            <TextInput
              accessibilityLabel="Proposer principals"
              placeholder="Proposer principals (workflow:<id>, bot:<id>, …)"
              placeholderTextColor={theme.textSecondary}
              autoCapitalize="none"
              autoCorrect={false}
              value={draft.proposerPrincipals}
              onChangeText={(value) => set({ proposerPrincipals: value })}
              style={inputStyle}
            />
            <View style={styles.switchRow}>
              <ThemedText type="small" style={styles.grow}>Exclude self (skip requester&apos;s own proposals)</ThemedText>
              <Switch
                accessibilityLabel="Exclude the agent's own proposals"
                value={draft.excludeSelf}
                disabled={excludeSelfLocked || autoApproveChecked}
                onValueChange={(value) => onChange(setDraftExcludeSelf(draft, value, excludeSelfLocked))}
              />
            </View>
            {autoApproveChecked ? (
              <ThemedText type="small" themeColor="textSecondary">
                Disabled while auto_approve is checked (auto_approve only approves this agent&apos;s own proposals).
              </ThemedText>
            ) : null}
            <ThemedText type="small" style={{ color: theme.textSecondary }}>{PROPOSER_FILTER_HINT}</ThemedText>
          </Card>

          <TextInput
            accessibilityLabel="Note"
            placeholder="Decision note (optional)"
            placeholderTextColor={theme.textSecondary}
            value={draft.note}
            onChangeText={(value) => set({ note: value })}
            multiline
            style={inputStyle}
          />
        </>
      ) : null}
    </>
  );
}

function CapInput({ label, value, asked, onChange }: { label: string; value: string; asked: number; onChange: (value: string) => void }) {
  const theme = useTheme();
  return (
    <View style={styles.switchRow}>
      <View style={styles.grow}>
        <ThemedText type="small">{label}</ThemedText>
        <ThemedText type="small" themeColor="textSecondary">{asked > 0 ? `asked ${asked}` : 'no cap asked'}</ThemedText>
      </View>
      <TextInput
        accessibilityLabel={label}
        keyboardType="number-pad"
        placeholder="none"
        placeholderTextColor={theme.textSecondary}
        value={value}
        onChangeText={onChange}
        style={[styles.capInput, { backgroundColor: theme.backgroundElement, color: theme.text }]}
      />
    </View>
  );
}

function CheckRow({ label, checked, disabled, tag, onToggle }: { label: string; checked: boolean; disabled?: boolean; tag?: ReactNode; onToggle: () => void }) {
  const theme = useTheme();
  return (
    <Pressable
      accessibilityRole="checkbox"
      accessibilityState={{ checked, disabled: Boolean(disabled) }}
      disabled={disabled}
      onPress={onToggle}
      style={styles.checkRow}>
      <View style={[styles.box, { borderColor: checked ? theme.accent : theme.textSecondary }, checked && { backgroundColor: theme.accent }, disabled && styles.disabled]}>
        {checked ? <ThemedText style={styles.check}>✓</ThemedText> : null}
      </View>
      <ThemedText type="small" style={styles.grow}>{label}</ThemedText>
      {tag}
    </Pressable>
  );
}

function Tag({ text, color = Palette.neutral }: { text: string; color?: string }) {
  return (
    <View style={[styles.tag, { backgroundColor: `${color}2E` }]}>
      <ThemedText style={[styles.tagText, { color }]}>{text}</ThemedText>
    </View>
  );
}

function Card({ title, children }: { title: string; children: ReactNode }) {
  const theme = useTheme();
  return (
    <View style={[styles.card, { borderColor: theme.surfaceBorder }]}>
      <ThemedText type="smallBold" themeColor="textSecondary">{title}</ThemedText>
      {children}
    </View>
  );
}

const styles = StyleSheet.create({
  flex: { flex: 1 },
  center: { flex: 1, alignItems: 'center', justifyContent: 'center' },
  content: { padding: Spacing.three, gap: Spacing.three },
  hero: { borderRadius: 12, padding: Spacing.three, gap: Spacing.one },
  row: { flexDirection: 'row', alignItems: 'center', gap: Spacing.two, flexWrap: 'wrap' },
  autoCallout: { flexDirection: 'row', alignItems: 'center', gap: Spacing.two, flexWrap: 'wrap' },
  card: { borderWidth: StyleSheet.hairlineWidth, borderRadius: 12, padding: Spacing.three, gap: Spacing.two },
  riskBanner: { borderWidth: 1, borderRadius: 10, padding: Spacing.two, gap: Spacing.one, backgroundColor: '#E5636D18' },
  limit: { gap: Spacing.one },
  warnBanner: { borderWidth: 1, borderRadius: 10, padding: Spacing.two, backgroundColor: '#F59E0B18' },
  drawerToggle: { flexDirection: 'row', alignItems: 'center', gap: Spacing.two, borderWidth: StyleSheet.hairlineWidth, borderRadius: 12, paddingHorizontal: Spacing.three, paddingVertical: 12 },
  subCheck: { paddingLeft: 26, gap: 2 },
  subNote: { paddingLeft: 26 },
  decision: { gap: Spacing.half },
  useRow: { paddingVertical: Spacing.one, gap: Spacing.half },
  checkRow: { flexDirection: 'row', alignItems: 'center', gap: Spacing.two, paddingVertical: 6 },
  box: { width: 20, height: 20, borderRadius: 5, borderWidth: 1.5, alignItems: 'center', justifyContent: 'center' },
  check: { color: '#FFFFFF', fontSize: 13, lineHeight: 16, fontWeight: '700' },
  switchRow: { flexDirection: 'row', alignItems: 'center', gap: Spacing.two },
  grow: { flex: 1 },
  input: { borderRadius: 10, paddingHorizontal: Spacing.three, paddingVertical: 10, fontSize: 15 },
  capInput: { width: 80, borderRadius: 8, paddingHorizontal: Spacing.two, paddingVertical: 6, fontSize: 15, textAlign: 'right' },
  chip: { borderWidth: StyleSheet.hairlineWidth, borderRadius: 999, paddingHorizontal: Spacing.three, paddingVertical: 6 },
  actions: { flexDirection: 'row', gap: Spacing.two },
  button: { borderRadius: 10, paddingVertical: 12, alignItems: 'center' },
  destructive: { backgroundColor: Palette.danger },
  buttonText: { color: '#FFFFFF' },
  disabled: { opacity: 0.5 },
  tag: { borderRadius: 4, paddingHorizontal: 5, paddingVertical: 1 },
  tagText: { fontSize: 11, fontWeight: '500', lineHeight: 15 },
  errorBox: { margin: Spacing.three, padding: Spacing.three, borderRadius: 10, backgroundColor: '#E5636D22' },
  errorText: { color: Palette.danger },
});
