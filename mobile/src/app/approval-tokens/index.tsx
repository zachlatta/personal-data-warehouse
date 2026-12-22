import { useRouter } from 'expo-router';
import { useCallback, useState } from 'react';
import { Pressable, RefreshControl, SectionList, StyleSheet } from 'react-native';
import { useSafeAreaInsets } from 'react-native-safe-area-context';

import { InboxRow } from '@/components/inbox-row';
import { STATUS_COLORS } from '@/components/status-pill';
import { ThemedText } from '@/components/themed-text';
import { ThemedView } from '@/components/themed-view';
import { Palette, Spacing } from '@/constants/theme';
import { useLiveRefresh } from '@/hooks/use-live-refresh';
import { useTheme } from '@/hooks/use-theme';
import { listApprovalTokens, type ApprovalToken } from '@/lib/api';
import {
  approvalScopeSummary,
  approvalTokenHasAutoApprove,
  approvalTokenIsGranted,
  approvalTokenIsHighRisk,
  approvalTokenTimeLabel,
  groupApprovalTokens,
} from '@/lib/approval-tokens';
import { formatWhen } from '@/lib/format';
import { useConfig } from '@/lib/session';

// Every token an agent asked for: the ones waiting on Zach, the ones that can
// decide requests now, and the rest.
export default function ApprovalTokensScreen() {
  const config = useConfig();
  const theme = useTheme();
  const router = useRouter();
  const insets = useSafeAreaInsets();
  const [tokens, setTokens] = useState<ApprovalToken[]>([]);
  const [known, setKnown] = useState(false);
  const [refreshing, setRefreshing] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const load = useCallback(
    async (silent = false) => {
      if (!silent) setRefreshing(true);
      try {
        setTokens(await listApprovalTokens(config, { limit: 100 }));
        setKnown(true);
        setError(null);
      } catch (e) {
        if (!silent) setError(e instanceof Error ? e.message : String(e));
      } finally {
        if (!silent) setRefreshing(false);
      }
    },
    [config],
  );

  // Mount, focus (back from a decision), resume and once a minute.
  const live = useLiveRefresh(() => void load(known));
  const pull = useCallback(() => {
    live.loaded();
    void load();
  }, [live, load]);

  const groups = groupApprovalTokens(tokens);
  const sections = [
    { key: 'pending', title: groups.pending.length ? `Waiting for you (${groups.pending.length})` : 'Waiting for you', data: groups.pending, empty: 'No agent is asking for a token.' },
    { key: 'active', title: 'Active', data: groups.active, empty: 'No token can decide requests right now.' },
    { key: 'history', title: 'History', data: groups.history, empty: 'No expired, denied, withdrawn or revoked tokens yet.' },
  ];
  const now = new Date();

  return (
    <ThemedView style={styles.container}>
      {error ? (
        <Pressable onPress={pull} style={styles.errorBox}>
          <ThemedText style={styles.errorText}>{error} — tap to retry</ThemedText>
        </Pressable>
      ) : null}
      <SectionList
        contentContainerStyle={{ paddingBottom: insets.bottom + Spacing.four }}
        sections={sections}
        keyExtractor={(item) => item.id}
        refreshControl={<RefreshControl refreshing={refreshing} onRefresh={pull} />}
        renderSectionHeader={({ section }) => (
          <ThemedView style={styles.sectionHeader}>
            <ThemedText type="smallBold" themeColor="textSecondary">{section.title}</ThemedText>
          </ThemedView>
        )}
        renderSectionFooter={({ section }) =>
          section.data.length === 0 && known && !refreshing ? (
            <ThemedText type="small" themeColor="textSecondary" style={styles.empty}>{section.empty}</ThemedText>
          ) : null
        }
        renderItem={({ item }) => {
          const decided = approvalTokenIsGranted(item);
          const targets = ((decided ? item.granted : item.requested).target_lines ?? []).map((line) => line.text);
          return (
            <InboxRow
              dot={item.effective_status === 'pending' ? theme.unread : undefined}
              sender={item.requested_by_client || item.requested_by_principal || 'unknown agent'}
              time={formatWhen(item.created_at)}
              subject={approvalScopeSummary(decided ? item.granted.spec : item.requested.spec)}
              preview={[...targets, item.reason].filter(Boolean).join(' · ')}
              labels={[
                { text: item.effective_status.replace(/_/g, ' '), color: STATUS_COLORS[item.effective_status] },
                { text: approvalTokenTimeLabel(item, now) },
                ...(approvalTokenHasAutoApprove(item) ? [{ text: 'auto-approve', color: theme.accent }] : []),
                ...(approvalTokenIsHighRisk(item) ? [{ text: 'high-risk', color: Palette.danger }] : []),
              ]}
              onPress={() => router.push({ pathname: '/approval-tokens/[id]', params: { id: item.id } })}
            />
          );
        }}
      />
    </ThemedView>
  );
}

const styles = StyleSheet.create({
  container: { flex: 1 },
  sectionHeader: { paddingLeft: 26, paddingRight: Spacing.three, paddingTop: Spacing.three, paddingBottom: 6 },
  empty: { paddingLeft: 26, paddingRight: Spacing.three, paddingVertical: Spacing.three },
  errorBox: { margin: Spacing.three, padding: Spacing.three, borderRadius: 10, backgroundColor: '#E5636D22' },
  errorText: { color: Palette.danger },
});
