import { useFocusEffect, useRouter } from 'expo-router';
import { useCallback, useEffect, useRef, useState } from 'react';
import { AppState, Pressable, RefreshControl, SectionList, StyleSheet } from 'react-native';

import { ThemedText } from '@/components/themed-text';
import { ThemedView } from '@/components/themed-view';
import { ApprovalTokensRow } from '@/components/approval-tokens-row';
import { InboxRow } from '@/components/inbox-row';
import { PolicySwitches } from '@/components/policy-switches';
import { STATUS_COLORS } from '@/components/status-pill';
import { UndoBar, useDecidedRequestIds } from '@/components/undo-bar';
import { Palette, Spacing } from '@/constants/theme';
import { connectFeedLogger } from '@/features/feed/engagement';
import { ReviewToFeedDoor } from '@/features/feed/review-door-card';
import { useLiveRefresh } from '@/hooks/use-live-refresh';
import { useTheme } from '@/hooks/use-theme';
import { getMutationRequest, listApprovalTokens, listMutationRequests, type MutationRequest } from '@/lib/api';
import { approvalTokenActorBadge, approvalTokenCounts } from '@/lib/approval-tokens';
import type { AppConfig } from '@/lib/config';
import { peekMutationRequests, rememberMutationRequests, subscribeMutationRequests } from '@/lib/mutation-cache';
import { prefetchMutationRequest, prefetchPendingRequests } from '@/lib/review-prefetch';
import { formatWhen } from '@/lib/format';
import { policyBadge } from '@/lib/mutation-review';
import { markReviewOpen } from '@/lib/review-paint';
import { decisions } from '@/lib/undo-decision';
import { useConfig } from '@/lib/session';
import { useTabBarSpace } from '@/hooks/use-tab-bar-space';

// The list's rows carry no messages, so a review opened from it used to wait
// on a spinner for its own read. Superhuman preloads threads before you open
// them: the first few requests waiting on review are read in full as the list
// lands, and any other row as a finger touches it.
function prefetchRequest(config: AppConfig, id: string) {
  prefetchMutationRequest((one) => getMutationRequest(config, one), id);
}

export default function MutationsScreen() {
  const tabSpace = useTabBarSpace();
  const config = useConfig();
  const theme = useTheme();
  const router = useRouter();
  // The last list paints at once; useLiveRefresh below re-reads it.
  const [requests, setRequests] = useState<MutationRequest[]>(() => peekMutationRequests() ?? []);
  // Whether any list has been read yet, so a cold start does not claim
  // "All caught up" before the first read lands.
  const [known, setKnown] = useState(() => peekMutationRequests() !== null);
  const [refreshing, setRefreshing] = useState(false);
  const [error, setError] = useState<string | null>(null);
  // Temporary approval tokens waiting on Zach and active now; null until the
  // first read lands, or when the server does not offer them.
  const [tokenCounts, setTokenCounts] = useState<{ pending: number; active: number } | null>(null);

  // The token counts ride the list's own refresh, but never hold it up or
  // fail it: a failed read keeps the last counts.
  const loadTokenCounts = useCallback(async () => {
    try {
      setTokenCounts(approvalTokenCounts(await listApprovalTokens(config, { statuses: ['pending', 'approved', 'active'], limit: 100 })));
    } catch {
      // Keep what is on screen.
    }
  }, [config]);

  // silent: the lifecycle's re-read (focus, resume, once a minute) keeps the
  // rows on screen with no spinner, and a failure leaves them without a
  // banner when there are rows to show; a pull or a retry tap is not silent.
  const load = useCallback(
    async (silent = false) => {
      if (!silent) setRefreshing(true);
      void loadTokenCounts();
      try {
        const list = rememberMutationRequests(await listMutationRequests(config));
        setRequests(list);
        setKnown(true);
        setError(null);
        prefetchPendingRequests((one) => getMutationRequest(config, one), list);
      } catch (e) {
        if (!silent || peekMutationRequests() === null) setError(e instanceof Error ? e.message : String(e));
      } finally {
        if (!silent) setRefreshing(false);
      }
    },
    [config, loadTokenCounts],
  );

  // Opening the app, coming back to it, or returning to this tab shows what
  // is new without a pull. Before 2026-11-25 this read only on tab focus,
  // which an Android app resumed from the background never fires.
  // Until a list is known (a cold start with an empty cache) the read shows
  // the spinner, so the tab is not two bare headers while it waits.
  const [doorPaint, setDoorPaint] = useState(0);
  const [doorRefresh, setDoorRefresh] = useState(0);
  const focusedRef = useRef(false);
  const hasFocused = useRef(false);
  const lastAppState = useRef(AppState.currentState);

  useFocusEffect(
    useCallback(() => {
      focusedRef.current = true;
      if (hasFocused.current) setDoorPaint((n) => n + 1);
      else hasFocused.current = true;
      return () => {
        focusedRef.current = false;
      };
    }, []),
  );

  useEffect(() => {
    const sub = AppState.addEventListener('change', (state) => {
      const wasActive = lastAppState.current === 'active';
      lastAppState.current = state;
      if (state === 'active' && !wasActive && focusedRef.current) setDoorPaint((n) => n + 1);
    });
    return () => sub.remove();
  }, []);

  const live = useLiveRefresh((why) => {
    if (why === 'periodic') setDoorRefresh((n) => n + 1);
    void load(known);
  });
  const pull = useCallback(() => {
    live.loaded();
    setDoorPaint((n) => n + 1);
    void load();
  }, [live, load]);

  // The list repaints whenever the cache moves: a review decided (so a
  // request just approved is not still under "Needs review" when this tab
  // comes back), an alert received while open, or the badge's pending read.
  // A decision held for undo is not "needs review" any more, though the
  // server has not heard it yet; when it is sent (or undone) it repaints too.
  const decided = useDecidedRequestIds();
  useEffect(() => {
    const repaint = () => {
      const cached = peekMutationRequests();
      if (cached) setRequests(cached.slice());
    };
    const unsubscribeCache = subscribeMutationRequests(repaint);
    const unsubscribeDecisions = decisions.subscribe(repaint);
    return () => {
      unsubscribeCache();
      unsubscribeDecisions();
    };
  }, []);
  useEffect(() => {
    connectFeedLogger(config);
  }, [config]);

  const pending = requests.filter((r) => r.status === 'pending_review' && !decided.includes(r.id));
  const past = requests.filter((r) => r.status !== 'pending_review');
  const sections = [
    { key: 'pending', title: pending.length ? `Needs review (${pending.length})` : 'Needs review', data: pending, empty: 'All caught up. Nothing is waiting on you.' },
    { key: 'past', title: 'Past requests', data: past, empty: 'No approved or denied requests yet.' },
  ];

  return (
    <ThemedView style={styles.container}>
      {error ? (
        <Pressable onPress={pull} style={styles.errorBox}>
          <ThemedText style={styles.errorText}>{error} — tap to retry</ThemedText>
        </Pressable>
      ) : null}
      <SectionList
        contentContainerStyle={{ paddingBottom: tabSpace }}
        sections={sections}
        ListHeaderComponent={tokenCounts ? <ApprovalTokensRow counts={tokenCounts} onPress={() => router.push('/approval-tokens')} /> : null}
        ListFooterComponent={<PolicySwitches config={config} />}
        keyExtractor={(item) => item.id}
        refreshControl={<RefreshControl refreshing={refreshing} onRefresh={pull} />}
        renderSectionHeader={({ section }) => (
          <ThemedView style={styles.sectionHeader}>
            <ThemedText type="smallBold" themeColor="textSecondary">
              {section.title}
            </ThemedText>
          </ThemedView>
        )}
        renderSectionFooter={({ section }) =>
          section.data.length === 0 && known && !refreshing && !error ? (
            <ThemedView>
              <ThemedText type="small" themeColor="textSecondary" style={styles.empty}>
                {section.empty}
              </ThemedText>
              {section.key === 'pending' ? (
                <ReviewToFeedDoor config={config} paintKey={doorPaint} refreshKey={doorRefresh} onOpenFeed={() => router.navigate('/feed')} />
              ) : null}
            </ThemedView>
          ) : null
        }
        renderItem={({ item }) => (
          <InboxRow
            dot={item.status === 'pending_review' ? theme.unread : undefined}
            sender={item.requested_by || 'unknown'}
            time={formatWhen(item.created_at)}
            subject={item.title}
            preview={item.reason}
            labels={[
              { text: item.status.replace(/_/g, ' '), color: STATUS_COLORS[item.status] },
              { text: `${item.mutation_count} mutation${item.mutation_count === 1 ? '' : 's'}` },
              ...policyListLabel(item),
              ...tokenListLabel(item),
            ]}
            onPressIn={() => prefetchRequest(config, item.id)}
            onPress={() => {
              markReviewOpen(item.id, 'list');
              router.push({ pathname: '/mutations/[id]', params: { id: item.id } });
            }}
          />
        )}
      />
      {/* After the list, so the toast draws above the rows it floats over. */}
      <UndoBar bottom={tabSpace + 8} onOpen={(undone) => {
        markReviewOpen(undone.requestId, 'undo');
        router.push({ pathname: '/mutations/[id]', params: { id: undone.requestId } });
      }} />
    </ThemedView>
  );
}

const styles = StyleSheet.create({
  container: { flex: 1 },
  sectionHeader: { paddingLeft: 26, paddingRight: Spacing.three, paddingTop: Spacing.three, paddingBottom: 6 },
  empty: { paddingLeft: 26, paddingRight: Spacing.three, paddingVertical: Spacing.three },
  errorBox: { margin: Spacing.three, padding: Spacing.three, borderRadius: 10, backgroundColor: '#E5636D22' },
  errorText: { color: '#E5636D' },
});

// A list row names only what a policy did or would do; why one did not cover
// a request is detail for the review screen.
function policyListLabel(request: MutationRequest): { text: string }[] {
  const badge = policyBadge(request);
  if (!badge || (badge.decision !== 'would_approve' && badge.decision !== 'approved')) return [];
  return [{ text: badge.decision === 'approved' ? 'auto-approved' : 'would auto-approve' }];
}

// A request a temporary approval token decided says so on its row.
function tokenListLabel(request: MutationRequest): { text: string; color: string }[] {
  return approvalTokenActorBadge(request.approved_by) ? [{ text: 'via temporary token', color: Palette.organize }] : [];
}
