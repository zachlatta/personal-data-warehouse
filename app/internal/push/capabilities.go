package push

import (
	"sort"
	"strings"
)

// CapabilityAndroidNativeAlerts is reported by an Android build whose native
// PdwMessagingService (mobile/plugins/with-messaging-notifications.js) draws
// every data-only push: `android_style` as a chat notification, `android_alert`
// as an ordinary one. Only such a device may be sent an alert as data-only: an
// older build receives the same push and shows nothing at all. It replaced
// android_messaging_style, whose builds draw chats only and so must keep
// getting ordinary alerts; that stored value now normalizes away.
const CapabilityAndroidNativeAlerts = "android_native_alerts"

// Per-source Android notification channels created by both mobile/src/lib/push.ts
// and PdwMessagingService (mobile/plugins/with-messaging-notifications.js).
const (
	AndroidMessagesChannelID  = "messages"
	AndroidSlackChannelID     = "slack"
	AndroidWhatsAppChannelID  = "whatsapp"
	AndroidMailChannelID      = "mail"
	AndroidCalendarChannelID  = "calendar"
	AndroidMutationsChannelID = "mutations"
)

var knownCapabilities = map[string]bool{CapabilityAndroidNativeAlerts: true}

var knownAndroidChannels = map[string]bool{
	AndroidChannelID:          true,
	AndroidMessagesChannelID:  true,
	AndroidSlackChannelID:     true,
	AndroidWhatsAppChannelID:  true,
	AndroidMailChannelID:      true,
	AndroidCalendarChannelID:  true,
	AndroidMutationsChannelID: true,
}

// NormalizeDisabledChannels keeps the Android notification channel ids this
// server knows, once each, sorted, so the stored column is stable.
func NormalizeDisabledChannels(values []string) []string {
	seen := map[string]bool{}
	out := []string{}
	for _, value := range values {
		value = strings.TrimSpace(value)
		if knownAndroidChannels[value] && !seen[value] {
			seen[value] = true
			out = append(out, value)
		}
	}
	sort.Strings(out)
	return out
}

// ParseDisabledChannels reads the stored comma-separated disabled-channels column.
func ParseDisabledChannels(stored string) []string {
	return NormalizeDisabledChannels(strings.Split(stored, ","))
}

// HasDisabledChannel reports whether a stored disabled-channels list includes channelID.
func HasDisabledChannel(stored, channelID string) bool {
	channelID = strings.TrimSpace(channelID)
	if channelID == "" {
		return false
	}
	for _, value := range ParseDisabledChannels(stored) {
		if value == channelID {
			return true
		}
	}
	return false
}

// DrawsAlertsNatively reports whether a device must be sent alerts data-only,
// given its platform and stored capability list. It is the one gate both Expo
// senders use.
func DrawsAlertsNatively(platform, capabilities string) bool {
	return platform == "android" && HasCapability(capabilities, CapabilityAndroidNativeAlerts)
}

// NormalizeCapabilities keeps the capabilities this server knows, once each,
// sorted, so the stored column is a stable comma-separated list.
func NormalizeCapabilities(values []string) []string {
	seen := map[string]bool{}
	out := []string{}
	for _, value := range values {
		value = strings.TrimSpace(value)
		if knownCapabilities[value] && !seen[value] {
			seen[value] = true
			out = append(out, value)
		}
	}
	sort.Strings(out)
	return out
}

// ParseCapabilities reads the stored comma-separated column.
func ParseCapabilities(stored string) []string {
	return NormalizeCapabilities(strings.Split(stored, ","))
}

// HasCapability reports whether a stored capability list includes one.
func HasCapability(stored, capability string) bool {
	for _, value := range ParseCapabilities(stored) {
		if value == capability {
			return true
		}
	}
	return false
}
