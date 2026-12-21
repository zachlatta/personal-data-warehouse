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
  approvalChoiceLabel,
  approvalOperationChoices,
  PROPOSER_FILTER_HINT,
  approvalScopeSummary,
  approvalTokenBudgets,
  approvalTokenIsGranted,
  approvalTokenIsHighRisk,
  approvalTokenTimeLabel,
  approvalTokenUseSummary,
  buildApprovalDecision,
  formatDuration,
  initialApprovalDraft,
  ttlChoices,
  type ApprovalDraft,
  type ApprovalOperationChoice,
} from '@/lib/approval-tokens';
import { formatWhen } from '@/lib/format';
import { useConfig } from '@/lib/session';

const errorText = (e: unknown) => (e instanceof Error ? e.message : String(e));

// One approval token: who asked and why, what it reaches, and what it did.
// A pending request is narrowed and approved or denied here; an approved or
// active token is revoked here. Push alerts open this screen directly
// (data.route /approval-tokens/<id>).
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
        // A request-scoped grant decides one request: its operations say
        // which high-risk ones the approval has to name.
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
        // The first read starts the draft and a decision resets it; a focus
        // or a pull keeps what is being edited.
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
  // A pull keeps the draft being edited; only a decision resets it.
  const pull = useCallback(async () => {
    setRefreshing(true);
    await load(false);
    setRefreshing(false);
  }, [load]);

  // Mount, and every return from a request the audit log opened.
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
            {approvalTokenIsHighRisk(token) ? <Tag text="High risk asked" color={Palette.danger} /> : null}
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

        <Card title={granted ? 'Granted' : 'Asked for'}>
          <ScopeLines token={token} granted={granted} />
        </Card>
        {granted ? (
          <Card title="Asked for">
            <ScopeLines token={token} granted={false} />
          </Card>
        ) : null}

        {pending && draft ? (
          <ApprovalControls token={token} loaded={loaded} draft={draft} onChange={setDraft} busy={busy} onApprove={approve} onDeny={deny} />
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

function ScopeLines({ token, granted }: { token: ApprovalToken; granted: boolean }) {
  const side = granted ? token.granted : token.requested;
  const highRisk = side.high_risk ?? [];
  return (
    <>
      <ThemedText type="small">{approvalScopeSummary(side.spec)}</ThemedText>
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
  const spec = token.requested.spec;
  const set = (patch: Partial<ApprovalDraft>) => onChange({ ...draft, ...patch });
  const toggle = <T extends string>(list: T[], value: T): T[] => (list.includes(value) ? list.filter((v) => v !== value) : [...list, value]);
  const highRiskChoices = loaded.choices.filter((c) => c.highRisk);
  const highRiskPicked = highRiskChoices.some((c) => draft.operations.includes(c.operation));
  const inputStyle = [styles.input, { backgroundColor: theme.backgroundElement, color: theme.text }];

  return (
    <>
      {loaded.choices.length ? (
        <Card title="Operations">
          {loaded.targetError ? (
            <ThemedText type="small" style={styles.errorText}>Could not read the request: {loaded.targetError}</ThemedText>
          ) : null}
          {loaded.choices.map((choice) => (
            <CheckRow
              key={choice.operation}
              label={approvalChoiceLabel(choice)}
              checked={choice.locked || draft.operations.includes(choice.operation)}
              disabled={choice.locked}
              tag={choice.highRisk ? <Tag text="High risk · opt in" color={Palette.danger} /> : choice.locked ? <Tag text="in the request" /> : null}
              onToggle={() => set({ operations: toggle(draft.operations, choice.operation) })}
            />
          ))}
          {highRiskChoices.length ? (
            <View style={[styles.confirm, { borderColor: highRiskPicked ? Palette.danger : theme.surfaceBorder }]}>
              <ThemedText type="small" style={styles.grow}>
                I understand checked high-risk operations let the agent send, share or delete for me without asking.
              </ThemedText>
              <Switch
                accessibilityLabel="Confirm high-risk operations"
                value={draft.confirmedHighRisk}
                onValueChange={(value) => set({ confirmedHighRisk: value })}
              />
            </View>
          ) : null}
        </Card>
      ) : null}

      {spec.scope === 'providers' ? (
        <Card title="Providers">
          {(spec.providers ?? []).map((provider) => (
            <CheckRow key={provider} label={provider} checked={draft.providers.includes(provider)} onToggle={() => set({ providers: toggle(draft.providers, provider) })} />
          ))}
        </Card>
      ) : null}

      <Card title="Actions">
        {token.requested.actions.map((action) => (
          <CheckRow key={action} label={action} checked={draft.actions.includes(action)} onToggle={() => set({ actions: toggle<ApprovalTokenAction>(draft.actions, action) })} />
        ))}
      </Card>

      <Card title="Accounts">
        {spec.accounts?.length ? (
          spec.accounts.map((account) => (
            <CheckRow key={account} label={account} checked={draft.accounts.includes(account)} onToggle={() => set({ accounts: toggle(draft.accounts, account) })} />
          ))
        ) : (
          <TextInput
            accessibilityLabel="Limit to accounts"
            placeholder="Any account — or limit to a, b"
            placeholderTextColor={theme.textSecondary}
            autoCapitalize="none"
            autoCorrect={false}
            value={draft.extraAccounts}
            onChangeText={(value) => set({ extraAccounts: value })}
            style={inputStyle}
          />
        )}
        <View style={styles.switchRow}>
          <ThemedText type="small" style={styles.grow}>Not its own proposals</ThemedText>
          <Switch
            accessibilityLabel="Exclude the agent's own proposals"
            value={draft.excludeSelf}
            disabled={Boolean(spec.exclude_self)}
            onValueChange={(value) => set({ excludeSelf: value })}
          />
        </View>
        <ThemedText type="small" style={{ color: theme.textSecondary }}>{PROPOSER_FILTER_HINT}</ThemedText>
      </Card>

      <Card title="Caps (blank = no cap)">
        <CapInput label="Max approvals" value={draft.maxApprovals} asked={spec.max_approvals} onChange={(value) => set({ maxApprovals: value })} />
        <CapInput label="Max mutations" value={draft.maxMutations} asked={spec.max_mutations} onChange={(value) => set({ maxMutations: value })} />
        <CapInput label="Max per request" value={draft.maxMutationsPerRequest} asked={spec.max_mutations_per_request} onChange={(value) => set({ maxMutationsPerRequest: value })} />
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

      <TextInput
        accessibilityLabel="Note"
        placeholder="Note (optional)"
        placeholderTextColor={theme.textSecondary}
        value={draft.note}
        onChangeText={(value) => set({ note: value })}
        multiline
        style={inputStyle}
      />

      <View style={styles.actions}>
        <Pressable accessibilityRole="button" disabled={busy} onPress={onDeny} style={[styles.button, styles.grow, { backgroundColor: theme.backgroundSelected }, busy && styles.disabled]}>
          <ThemedText type="smallBold">Deny</ThemedText>
        </Pressable>
        <Pressable accessibilityRole="button" disabled={busy} onPress={onApprove} style={[styles.button, styles.grow, { backgroundColor: Palette.success }, busy && styles.disabled]}>
          <ThemedText type="smallBold" style={styles.buttonText}>{busy ? 'Working…' : 'Approve'}</ThemedText>
        </Pressable>
      </View>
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
  card: { borderWidth: StyleSheet.hairlineWidth, borderRadius: 12, padding: Spacing.three, gap: Spacing.two },
  decision: { gap: Spacing.half },
  useRow: { paddingVertical: Spacing.one, gap: Spacing.half },
  checkRow: { flexDirection: 'row', alignItems: 'center', gap: Spacing.two, paddingVertical: 6 },
  box: { width: 20, height: 20, borderRadius: 5, borderWidth: 1.5, alignItems: 'center', justifyContent: 'center' },
  check: { color: '#FFFFFF', fontSize: 13, lineHeight: 16, fontWeight: '700' },
  confirm: { flexDirection: 'row', alignItems: 'center', gap: Spacing.two, borderWidth: 1, borderRadius: 10, padding: Spacing.two },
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
