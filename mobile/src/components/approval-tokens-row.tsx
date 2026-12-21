import { Pressable, StyleSheet, View } from 'react-native';

import { ThemedText } from '@/components/themed-text';
import { Palette, Spacing } from '@/constants/theme';
import { useTheme } from '@/hooks/use-theme';

// The Review tab's door to temporary approval tokens: how many agents are
// waiting for one and how many can decide requests right now.
export function ApprovalTokensRow({ counts, onPress }: { counts: { pending: number; active: number }; onPress: () => void }) {
  const theme = useTheme();
  const waiting = counts.pending > 0;
  const summary = [
    waiting ? `${counts.pending} waiting for you` : 'None waiting',
    counts.active ? `${counts.active} active` : 'none active',
  ].join(' · ');
  return (
    <Pressable
      accessibilityRole="button"
      accessibilityLabel={`Approval tokens: ${summary}`}
      onPress={onPress}
      android_ripple={{ color: theme.separator }}
      style={({ pressed }) => [styles.row, { borderBottomColor: theme.separator }, pressed && { backgroundColor: theme.backgroundElement }]}>
      <View style={styles.gutter}>{waiting ? <View style={[styles.dot, { backgroundColor: Palette.warning }]} /> : null}</View>
      <View style={styles.body}>
        <ThemedText type="smallBold">Approval tokens</ThemedText>
        <ThemedText type="small" themeColor="textSecondary" numberOfLines={1}>{summary}</ThemedText>
      </View>
      <ThemedText type="small" themeColor="textSecondary">›</ThemedText>
    </Pressable>
  );
}

const styles = StyleSheet.create({
  row: { flexDirection: 'row', alignItems: 'center', paddingRight: Spacing.three, paddingVertical: 10, borderBottomWidth: StyleSheet.hairlineWidth },
  gutter: { width: 26, alignItems: 'center' },
  dot: { width: 8, height: 8, borderRadius: 4 },
  body: { flex: 1, gap: 1 },
});
