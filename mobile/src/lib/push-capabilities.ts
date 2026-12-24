// What this build's native code can render, sent with the push registration
// (push.CapabilityAndroidNativeAlerts in app/internal/push). It comes from
// app.json `extra.pushCapabilities`, which ships with the native build that
// has plugins/with-messaging-notifications.js: the plugin changes the
// fingerprint runtime version, so no older build can receive config that
// claims it. iOS never claims an Android capability.
export function pushCapabilities(extra: unknown, platform: string): string[] {
  const declared = (extra as { pushCapabilities?: unknown } | null | undefined)?.pushCapabilities;
  if (!Array.isArray(declared)) return [];
  return declared.filter((value): value is string => typeof value === 'string' && (platform === 'android' || !value.startsWith('android_')));
}

// Android notification channels turned off in OS settings have importance 0
// (AndroidImportance.NONE). Reporting them on push registration lets the server
// skip sends to disabled channels instead of pushing into silence.
export function disabledAndroidChannels(channels: unknown): string[] {
  if (!Array.isArray(channels)) return [];
  const seen = new Set<string>();
  for (const item of channels) {
    if (!item || typeof item !== 'object') continue;
    const { id, importance } = item as { id?: unknown; importance?: unknown };
    if (typeof id === 'string' && id.trim() !== '' && importance === 0) {
      seen.add(id.trim());
    }
  }
  return Array.from(seen).sort();
}
