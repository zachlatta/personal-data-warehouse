import { ActivityIndicator, Pressable, StyleSheet, View } from 'react-native';

import { ThemedText } from '@/components/themed-text';
import { Spacing } from '@/constants/theme';
import { useTheme } from '@/hooks/use-theme';
import { staleClaimNotice } from '@/lib/mutation-review';

// Under a request whose worker stopped without saying what happened: what that
// means, and the way to close it. Nothing for any other request.
export function StaleClaimBar({ request, busy, bottomInset, onClose }: { request: { stale_claim_count?: number }; busy: boolean; bottomInset: number; onClose: () => void }) {
  const theme = useTheme();
  const notice = staleClaimNotice(request);
  if (!notice) return null;
  return (
    <View style={[styles.bar, { backgroundColor: theme.background, paddingBottom: Spacing.two + bottomInset }]}>
      <ThemedText type="small" themeColor="textSecondary">{notice}</ThemedText>
      <Pressable accessibilityRole="button" onPress={onClose} disabled={busy} style={[styles.button, { backgroundColor: theme.surface, borderColor: theme.surfaceBorder }, busy && styles.disabled]}>
        {busy ? <ActivityIndicator /> : <ThemedText style={styles.buttonText}>Close as outcome unknown</ThemedText>}
      </Pressable>
    </View>
  );
}

const styles = StyleSheet.create({
  bar: { gap: Spacing.two, paddingHorizontal: 14, paddingTop: Spacing.two },
  button: { minHeight: 48, borderRadius: 12, borderWidth: StyleSheet.hairlineWidth, alignItems: 'center', justifyContent: 'center' },
  buttonText: { fontWeight: '600', fontSize: 16 },
  disabled: { opacity: 0.5 },
});
