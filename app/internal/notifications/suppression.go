package notifications

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/push"
)

// alertChannelID returns the Android notification channel id an alert renders
// into, matching PdwNotifications (mobile/plugins/with-messaging-notifications.js).
func alertChannelID(a Alert) string {
	if a.Android != nil {
		if ch := strings.TrimSpace(a.Android.ChannelID); ch != "" {
			return ch
		}
		return push.AndroidMessagesChannelID
	}
	if a.AndroidAlert != nil {
		if ch := strings.TrimSpace(a.AndroidAlert.ChannelID); ch != "" {
			return ch
		}
		return push.AndroidChannelID
	}
	return push.AndroidChannelID
}

// observableChannel reports whether a channel is a per-source timeline channel
// that may be detected as turned off on an Android phone from phone-listener
// evidence. General alerts and approvals (default, mutations) are never
// auto-suppressed by observation.
func observableChannel(channelID string) bool {
	switch channelID {
	case push.AndroidMessagesChannelID,
		push.AndroidSlackChannelID,
		push.AndroidWhatsAppChannelID,
		push.AndroidMailChannelID,
		push.AndroidCalendarChannelID:
		return true
	default:
		return false
	}
}

// channelDisabled reports whether an Android delivery targets a notification
// channel that is turned off on the recipient's phone. It returns
// "channel_disabled" when explicitly reported by the phone app on registration
// (push_devices.disabled_channels), "channel_inferred_off" when proven off by
// recent phone-listener evidence while the listener was actively recording
// around each missed send, or "" when enabled.
func (s *Service) channelDisabled(ctx context.Context, d Delivery) (string, error) {
	if d.Transport != "expo" || !isAndroid(d.Endpoint) {
		return "", nil
	}
	channel := alertChannelID(d.Alert)
	var ep struct{ Token string }
	if json.Unmarshal(d.Endpoint, &ep) != nil || ep.Token == "" {
		return "", nil
	}
	var disabledRaw string
	var channelsUpdatedAt time.Time
	err := s.DB.QueryRowContext(ctx, s.q(`
		SELECT COALESCE(to_jsonb(p)->>'disabled_channels',''),
		       COALESCE(NULLIF(to_jsonb(p)->>'channels_updated_at','')::timestamptz, 'epoch'::timestamptz)
		FROM @push_devices p WHERE p.expo_push_token=$1`), ep.Token).Scan(&disabledRaw, &channelsUpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	if push.HasDisabledChannel(disabledRaw, channel) {
		return "channel_disabled", nil
	}
	if !observableChannel(channel) {
		return "", nil
	}
	phone, known, err := s.phoneOf(ctx, d.DeviceID)
	if err != nil || !known {
		return "", nil
	}
	if s.channelObservedDisabled(ctx, d.DeviceID, phone, channel, channelsUpdatedAt) {
		return "channel_inferred_off", nil
	}
	return "", nil
}

func (s *Service) channelObservedDisabled(ctx context.Context, deviceID string, phone listenerPhone, channel string, since time.Time) bool {
	if !observableChannel(channel) {
		return false
	}
	wctx, cancel := context.WithTimeout(ctx, s.witnessTimeout())
	defer cancel()
	var disabled bool
	if err := s.DB.QueryRowContext(wctx, s.q(channelObservedDisabledSQL), deviceID, phone.account, phone.device, channel, since.UTC()).Scan(&disabled); err != nil {
		slog.Warn("channel disabled observation failed; sending", "channel", channel, "error", err)
		return false
	}
	return disabled
}

// channelObservedDisabledSQL infers that a per-source Android channel is turned
// off on a known phone when the app has not yet reported disabled_channels:
//   - at least 2 of the newest 3 settled provider_accepted sends to that
//     channel within the last 7 days (after channels_updated_at) never appeared
//     on the phone;
//   - for EACH of those missed sends, the phone's notification listener is
//     proven actively recording around that send (a posted notification from
//     any app within 15 minutes before AND within 15 minutes after it), so a
//     listener outage followed by recovery cannot trip the detector;
//   - no PDW notification appeared on that channel since the oldest of those
//     sends, and another PDW channel posted on the same phone after the newest
//     (proving PDW's own push path is live); and
//   - the 7-day look-back acts as an automatic expiry so an inferred-off state
//     cannot stick indefinitely without either fresh confirmation or explicit
//     device-reported disabled_channels. Re-enabling the channel in the app
//     advances channels_updated_at to reset the check immediately.
const channelObservedDisabledSQL = `WITH watermark AS MATERIALIZED (
 SELECT LEAST(
   now() - interval '15 minutes',
   COALESCE((SELECT max(synced_at) FROM @android_notification_events WHERE account=$2 AND device=$3), 'epoch'::timestamptz) - interval '2 minutes',
   COALESCE((SELECT max(event_at) FROM @android_notification_events WHERE account=$2 AND device=$3), 'epoch'::timestamptz) - interval '2 minutes'
 ) AS cutoff_at
),
recent AS MATERIALIZED (
 SELECT d.id, d.accepted_at
 FROM @notification_deliveries d
 CROSS JOIN watermark w
 WHERE d.device_id = $1
   AND d.status = 'provider_accepted'
   AND d.endpoint->>'platform' = 'android'
   AND d.accepted_at > $5
   AND d.accepted_at >= now() - interval '7 days'
   AND d.accepted_at < w.cutoff_at
   AND COALESCE(
         NULLIF(d.payload->'android_style'->>'channel_id', ''),
         NULLIF(d.payload->'android_alert_style'->>'channel_id', ''),
         CASE WHEN d.payload ? 'android_style' THEN 'messages' ELSE 'default' END
       ) = $4
 ORDER BY d.accepted_at DESC
 LIMIT 3
),
scored AS MATERIALIZED (
 SELECT r.id, r.accepted_at,
        EXISTS (
          SELECT 1 FROM @android_notification_events e
          WHERE e.account = $2 AND e.device = $3
            AND e.event_type = 'posted'
            AND e.event_at >= r.accepted_at - interval '15 minutes'
            AND e.event_at <= r.accepted_at
        )
        AND EXISTS (
          SELECT 1 FROM @android_notification_events e
          WHERE e.account = $2 AND e.device = $3
            AND e.event_type = 'posted'
            AND e.event_at > r.accepted_at
            AND e.event_at <= r.accepted_at + interval '15 minutes'
        ) AS listener_live
 FROM recent r
),
stats AS MATERIALIZED (
 SELECT count(*) FILTER (WHERE listener_live) AS live_cnt,
        min(accepted_at) FILTER (WHERE listener_live) AS oldest_at,
        max(accepted_at) FILTER (WHERE listener_live) AS newest_at
 FROM scored
)
SELECT s.live_cnt >= 2
   AND NOT EXISTS (
     SELECT 1 FROM @android_notification_events e
     WHERE e.account = $2 AND e.device = $3
       AND e.package_name = 'com.zachlatta.pdw'
       AND e.event_type IN ('posted', 'active')
       AND e.channel_id = $4
       AND e.event_at >= s.oldest_at - interval '10 seconds'
   )
   AND NOT EXISTS (
     SELECT 1 FROM scored r
     JOIN @android_notification_events e
       ON e.account = $2 AND e.device = $3
      AND e.package_name = 'com.zachlatta.pdw'
      AND e.event_type IN ('posted', 'active')
      AND e.event_at >= r.accepted_at - interval '10 seconds'
      AND e.event_at < r.accepted_at + interval '12 hours'
      AND e.raw_json->'extras'->>'pdw.delivery_id' = r.id
   )
   AND EXISTS (
     SELECT 1 FROM @android_notification_events e
     WHERE e.account = $2 AND e.device = $3
       AND e.package_name = 'com.zachlatta.pdw'
       AND e.event_type IN ('posted', 'active')
       AND e.event_at > s.newest_at
   )
FROM stats s`

// Check the authoritative source immediately before EACH send, not the stale
// timeline snapshot. Missing evidence is not evidence of a read. Query errors
// stop this attempt; they must never turn into an unchecked send.
func (s *Service) suppressionReason(ctx context.Context, d Delivery) (string, error) {
	if reason, err := s.channelDisabled(ctx, d); err != nil {
		return "", err
	} else if reason != "" {
		return reason, nil
	}
	var source, raw string
	if err := s.DB.QueryRowContext(ctx, s.q(`SELECT COALESCE(payload->>'source',''),COALESCE(payload->>'source_pk','{}') FROM @notification_events WHERE id=$1`), d.NotificationID).Scan(&source, &raw); err != nil {
		return "", err
	}
	reason, err := s.sourceSuppression(ctx, source, raw)
	if reason != "" || err != nil || !isAndroid(d.Endpoint) {
		return reason, err
	}
	// The phone's evidence is an optimization, not a safety check: if it
	// cannot be read in time, send rather than hold the alert, and say so on
	// the delivery (errWitnessUnchecked). Each lookup has its own short
	// deadline, so a slow one cannot spend the worker pass's.
	phone, known, err := s.phoneOf(ctx, d.DeviceID)
	if err != nil {
		slog.Warn("phone lookup failed; sending", "notification_id", d.NotificationID, "error", err)
		return "", errWitnessUnchecked
	}
	if !known {
		return "", nil
	}
	wctx, cancel := context.WithTimeout(ctx, s.witnessTimeout())
	defer cancel()
	var shown bool
	if err = s.DB.QueryRowContext(wctx, s.q(phoneWitness), d.NotificationID, phone.account, phone.device).Scan(&shown); err != nil {
		slog.Warn("phone witness check failed; sending", "notification_id", d.NotificationID, "error", err)
		return "", errWitnessUnchecked
	}
	if shown {
		return "already_notified", nil
	}
	return "", nil
}

// DefaultWitnessTimeout bounds each phone lookup (which phone a device is,
// and whether that phone showed the event). Past it the alert is sent.
const DefaultWitnessTimeout = 3 * time.Second

func (s *Service) witnessTimeout() time.Duration {
	if s.WitnessTimeout > 0 {
		return s.WitnessTimeout
	}
	return DefaultWitnessTimeout
}

type listenerPhone struct{ account, device string }

// phoneOf is the listener phone a push device is, if known: see phoneOfDevice.
func (s *Service) phoneOf(ctx context.Context, deviceID string) (listenerPhone, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, s.witnessTimeout())
	defer cancel()
	var p listenerPhone
	err := s.DB.QueryRowContext(ctx, s.q(phoneOfDevice), deviceID).Scan(&p.account, &p.device)
	if errors.Is(err, sql.ErrNoRows) {
		return p, false, nil
	}
	return p, err == nil, err
}

// errWitnessUnchecked means the phone's notifications could not be read: the
// alert is sent anyway, and its delivery's error reads phone_witness_unchecked
// (an accepted delivery, not a failure) so the gap is visible in
// marts_ops.notification_deliveries and not only in the server log.
var errWitnessUnchecked = errors.New("phone_witness_unchecked")

// PhoneWitnessHold is how long an Android delivery waits, from the event (or
// from when it landed, if that was earlier or the event has no time), before
// it is sent, so the source's own app can post its notification and the
// phone's listener can upload it before the witness check runs. A delivery
// PDW fans out later than this is not held at all.
const PhoneWitnessHold = 90 * time.Second

// CalendarWitnessHold is the longer hold for calendar invitations: a mail app's
// invitation email and the phone listener's upload can lag several minutes
// behind calendar sync. Both holds must stay under the pending cap in
// marts_notification_health (notifications.py).
const CalendarWitnessHold = 4 * time.Minute

// phoneWitnessAnchor is the moment the hold and the witness window count
// from: the event, or when it landed if the event is dated later (a calendar
// invite carries the meeting's start) or has no time (the epoch).
const phoneWitnessAnchor = `(CASE WHEN event_ts>'epoch'::timestamptz THEN least(event_ts,landed_at) ELSE landed_at END)`

// phoneWitnessWindow bounds how long after the event another app's
// notification still counts as being about it. A later notification that
// repeats the subject and body is a different event, also when this alert is
// retried or recovered after it appeared.
const phoneWitnessWindow = `interval '10 minutes'`

// phoneAssociationLookback is how far back PDW looks for its own alert on a
// phone to learn which phone a push device is. It bounds the scan for a
// device that has none; a phone that has shown no PDW alert for this long is
// unknown again until it shows one.
const phoneAssociationLookback = `interval '7 days'`

// phoneOfDevice is the listener (account, device) that most recently recorded
// PDW's own alert for a delivery to this push device: the app stamps each
// alert it draws with pdw.delivery_id. No row (a build that does not stamp,
// no listener, nothing shown lately) means the phone is unknown.
//
// The shape is for the planner. PDW's own recent rows are read once, their
// stamp extracted once (unstamped rows drop out there), and each stamp is a
// primary-key probe of the delivery that LATERAL ... LIMIT 1 keeps from being
// flattened into a join; joining the two tables directly let the planner
// rescan deliveries for every PDW row, with raw_json parsed on each pair.
const phoneOfDevice = `WITH stamped AS MATERIALIZED (
 SELECT e.account, e.device, e.event_at, e.raw_json->'extras'->>'pdw.delivery_id' AS delivery_id
 FROM @android_notification_events e
 WHERE e.package_name='com.zachlatta.pdw' AND e.event_type IN ('posted','active')
   AND e.event_at >= now() - ` + phoneAssociationLookback + `
)
SELECT s.account, s.device FROM stamped s
CROSS JOIN LATERAL (SELECT 1 FROM @notification_deliveries o WHERE o.id=s.delivery_id AND o.device_id=$1 LIMIT 1) mine
WHERE COALESCE(s.delivery_id,'')<>''
ORDER BY s.event_at DESC LIMIT 1`

// witnessText is how both sides of a witness comparison are read: lower
// case, invisible format characters (zero-width spaces and joiners, soft
// hyphens, the byte-order mark) dropped, whitespace runs folded to one space,
// trimmed. A newsletter's preview carries zero-width characters that one
// side keeps and the other does not.
func witnessText(expr string) string {
	return `lower(btrim(regexp_replace(regexp_replace(COALESCE(` + expr + `,''),'[\u200b-\u200f\u2060\ufeff\u00ad]','','g'),'\s+',' ','g')))`
}

// chatText is witnessText without a leading list bullet or quote marker,
// for comparing chat messages: the opening "• " of a Slack list item is not
// what tells two messages apart.
func chatText(expr string) string {
	return `regexp_replace(` + witnessText(expr) + `,` + listMarker + `,'')`
}

// listMarker is a leading list bullet or quote marker and the spaces after it.
const listMarker = `'^[•◦▪·*>-]+ *'`

// phoneWitness is true when another app on the recipient's own Android phone
// (never another phone) already posted a notification for this event, from
// base_android_notifications: any package but PDW's own, no group summaries,
// posted from two minutes before the event (ten minutes for calendar, because
// calendar sync polls on a five-minute schedule while mail push arrives in
// seconds) until phoneWitnessWindow after it. It is the same event when the
// notification
//
//   - is a MessagingStyle one carrying a message at the event's millisecond
//     (chat apps stamp each message with its send time) whose sender is the
//     alert's actor or whose text opens like the alert's snippet; the
//     millisecond alone is not enough, since two apps' messages can share one;
//   - carries a message within a minute of the event from the alert's actor
//     that opens with the same 20 characters (at least 10 of them): sender
//     and words together, for when the app's clock and the source's disagree;
//   - was posted after the event, names the actor in its title and opens its
//     text like the snippet (at least 10 characters), MessagingStyle or not;
//   - shows the alert's title (an email's subject) and the alert's text
//     opening, at least 10 characters of it;
//   - shows the alert's title (at least 8 characters) and nothing else, the
//     way a mail app posts a message it has no preview for (or with the
//     subject cut short, keeping at least 20 characters), under a title that
//     names the sender: the actor's address, or a word of three or more
//     characters from its local part ("Alice Example" for
//     alice.example@...). A bare subject from no named sender is not proof
//     it is the same email, and neither is a subject above another body; or
//   - for a calendar invite, shows "Invitation: <title>" (or "Updated
//     invitation: <title>") either from the organizer or, for a non-trivial
//     title (at least 8 characters), with the structured " @ " date suffix
//     ("Invitation: <title> @ ...") used by calendar invite emails even when
//     the organizer's email handle is initials rather than their display name.
//
// Which app it was is deliberately not checked: what counts is that the phone
// already told Zach, so a source whose app does not notify (or is muted, or
// not installed) keeps paging, and a new app needs no list edit. Missing
// evidence (listener down, phone unknown) means the alert is sent.
var phoneWitness = `WITH n AS MATERIALIZED (
 SELECT event_ts, ` + phoneWitnessAnchor + ` AS anchor,
   lower(btrim(COALESCE(payload->>'source',''))) AS source,
   lower(btrim(COALESCE(payload->>'actor',''))) AS actor,
   ARRAY(SELECT t FROM regexp_split_to_table(split_part(lower(btrim(COALESCE(payload->>'actor',''))),'@',1),'[^[:alnum:]]+') t WHERE length(t)>=3) AS actor_names,
   ` + witnessText(`payload->>'title'`) + ` AS title,
   left(` + chatText(`payload->>'snippet'`) + `,20) AS body20,
   left(` + witnessText(`payload->>'snippet'`) + `,30) AS body30
 FROM @notification_events WHERE id=$1)
SELECT EXISTS (
 SELECT 1 FROM n
 JOIN @android_notification_events e ON e.account=$2 AND e.device=$3
   AND e.event_at >= CASE WHEN n.source='calendar' THEN n.anchor - interval '10 minutes' ELSE n.anchor - interval '2 minutes' END
   AND e.event_at < n.anchor + ` + phoneWitnessWindow + `
 CROSS JOIN LATERAL (SELECT ` + witnessText("e.title") + ` AS title, ` + witnessText("e.text") + ` AS text, ` + witnessText("e.big_text") + ` AS big_text) w
 WHERE e.event_type IN ('posted','active') AND e.is_group_summary=0
   AND e.package_name NOT LIKE 'com.zachlatta.pdw%'
   AND (
     (n.event_ts>'epoch'::timestamptz AND jsonb_typeof(e.messages)='array' AND EXISTS (
       SELECT 1 FROM jsonb_array_elements(e.messages) m
       CROSS JOIN LATERAL (SELECT
         abs(CASE WHEN jsonb_typeof(m->'time_ms')='number' THEN (m->>'time_ms')::numeric END - extract(epoch FROM n.event_ts)*1000) AS ms_off,
         lower(btrim(COALESCE(m->>'sender',''))) AS sender,
         left(` + chatText(`m->>'text'`) + `,20) AS body20) mm
       WHERE (mm.ms_off < 2 AND ((n.actor<>'' AND mm.sender=n.actor) OR (n.body20<>'' AND mm.body20=n.body20)))
          OR (mm.ms_off < 60000 AND n.actor<>'' AND length(n.body20)>=10 AND mm.sender=n.actor AND mm.body20=n.body20)))
     OR (n.event_ts>'epoch'::timestamptz AND n.actor<>'' AND length(n.body20)>=10
       AND e.event_at >= n.event_ts - interval '2 seconds'
       AND strpos(w.title, n.actor)>0
       AND (left(regexp_replace(w.text,` + listMarker + `,''),20)=n.body20 OR left(regexp_replace(w.big_text,` + listMarker + `,''),20)=n.body20))
     OR (n.title<>'' AND length(n.body30)>=10
       AND strpos(concat_ws(E'\n',w.title,w.text,w.big_text), n.title)>0
       AND strpos(concat_ws(' ',w.text,w.big_text), n.body30)>0)
     OR (length(n.title)>=8 AND n.actor<>''
       AND (w.text=n.title OR (length(w.text)>=20 AND left(n.title,length(w.text))=w.text))
       AND w.big_text IN ('',w.text,n.title)
       AND (strpos(w.title,n.actor)>0 OR EXISTS (SELECT 1 FROM unnest(n.actor_names) a WHERE strpos(w.title,a)>0)))
     OR (n.source='calendar' AND length(n.title)>=4
       AND (strpos(w.text, 'invitation: '||n.title)>0 OR strpos(w.big_text, 'invitation: '||n.title)>0)
       AND (
         n.actor=''
         OR strpos(w.title,n.actor)>0
         OR EXISTS (SELECT 1 FROM unnest(n.actor_names) a WHERE strpos(w.title,a)>0)
         OR (length(n.title)>=8 AND (strpos(w.text, 'invitation: '||n.title||' @')>0 OR strpos(w.big_text, 'invitation: '||n.title||' @')>0))
       ))
   ))`

// sourceSuppression is Zach's own read or reply in the source, which holds on
// every device.
func (s *Service) sourceSuppression(ctx context.Context, source, raw string) (string, error) {
	switch source {
	case "gmail", "slack", "apple_messages", "android_messages", "whatsapp":
	default:
		return "", nil
	}
	var pk map[string]string
	if err := json.Unmarshal([]byte(raw), &pk); err != nil {
		return "", err
	}
	var query string
	var args []any
	switch source {
	case "gmail":
		query = gmailSuppression
		args = []any{pk["account"], pk["message_id"]}
	case "slack":
		query = slackSuppression
		args = []any{pk["account"], pk["team_id"], pk["conversation_id"], pk["message_ts"]}
	case "apple_messages":
		query = messagesSuppression
		args = []any{pk["account"], pk["message_id"]}
	case "android_messages":
		query = androidMessagesSuppression
		args = []any{pk["account"], pk["device"], pk["message_key"]}
	case "whatsapp":
		query = whatsappSuppression
		args = []any{pk["account"], pk["chat_id"], pk["message_id"]}
	default:
		return "", nil
	}
	for _, a := range args {
		if a == "" {
			return "", nil
		}
	}
	var reason string
	err := s.DB.QueryRowContext(ctx, s.q(query), args...).Scan(&reason)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return reason, err
}

const gmailSuppression = `SELECT CASE
 WHEN NOT ('UNREAD'=ANY(m.label_ids)) THEN 'already_read'
 WHEN m.thread_id<>'' AND EXISTS (
   SELECT 1 FROM @gmail_messages r WHERE r.account=m.account AND r.thread_id=m.thread_id
   AND r.internal_date>m.internal_date AND r.is_deleted=0 AND 'SENT'=ANY(r.label_ids)
 ) THEN 'already_replied' ELSE '' END
 FROM @gmail_messages m WHERE m.account=$1 AND m.message_id=$2`

// A channel read cursor does NOT prove a thread was read. For replies use only
// the parent message's explicit thread cursor. Posting elsewhere in a channel
// or another thread does not suppress this item.
const slackSuppression = `SELECT CASE
 WHEN (CASE WHEN watermark.value ~ '^[0-9]+([.][0-9]+)?$' THEN watermark.value::numeric ELSE 0 END)
   >= (CASE WHEN m.message_ts ~ '^[0-9]+([.][0-9]+)?$' THEN m.message_ts::numeric ELSE NULL END)
 THEN 'already_read'
 WHEN i.user_id<>'' AND EXISTS (
   SELECT 1 FROM @slack_messages r
   WHERE r.account=m.account AND r.team_id=m.team_id AND r.conversation_id=m.conversation_id
   AND r.user_id=i.user_id AND r.is_deleted=0 AND r.bot_id=''
   AND r.subtype IN ('','file_share','me_message','thread_broadcast')
   AND r.message_datetime>m.message_datetime
   AND (r.thread_ts=COALESCE(NULLIF(m.thread_ts,''),m.message_ts)
        OR (c.is_im=1 AND COALESCE(NULLIF(m.thread_ts,''),m.message_ts)=m.message_ts
            AND (r.thread_ts='' OR r.thread_ts=r.message_ts)))
 ) THEN 'already_replied' ELSE '' END
 FROM @slack_messages m
 LEFT JOIN @slack_conversations c ON c.account=m.account AND c.team_id=m.team_id AND c.conversation_id=m.conversation_id
 LEFT JOIN @slack_account_identities i ON i.account=m.account AND i.team_id=m.team_id
 LEFT JOIN @slack_messages p ON p.account=m.account AND p.team_id=m.team_id
   AND p.conversation_id=m.conversation_id AND p.message_ts=m.thread_ts
 CROSS JOIN LATERAL (SELECT CASE WHEN m.thread_ts<>'' AND m.thread_ts<>m.message_ts
   THEN NULLIF(p.raw_json,'')::jsonb->>'last_read'
   ELSE NULLIF(c.raw_json,'')::jsonb->>'last_read' END AS value) watermark
 WHERE m.account=$1 AND m.team_id=$2 AND m.conversation_id=$3 AND m.message_ts=$4`

// is_read on incoming messages is local read state; an outgoing date_read is
// someone else's receipt. A group response must explicitly quote this message.
const messagesSuppression = `SELECT CASE
 WHEN m.is_from_me=0 AND (m.is_read=1 OR m.date_read>'epoch'::timestamptz) THEN 'already_read'
 WHEN EXISTS (
   SELECT 1 FROM @apple_message_chat_messages cm
   JOIN @apple_message_chats c ON c.account=cm.account AND c.chat_id=cm.chat_id
   JOIN @apple_message_chat_messages rm ON rm.account=cm.account AND rm.chat_id=cm.chat_id
     AND rm.message_date>m.message_at
   JOIN @apple_messages r ON r.account=rm.account AND r.message_id=rm.message_id
   WHERE cm.account=m.account AND cm.message_id=m.message_id
     AND r.is_from_me=1 AND r.is_sent=1 AND r.is_deleted=0 AND r.message_at>m.message_at
     AND r.associated_message_type=0 AND r.is_system_message=0 AND r.is_service_message=0
     AND (c.style=45 OR r.reply_to_guid=m.message_id)
 ) THEN 'already_replied' ELSE '' END
 FROM @apple_messages m WHERE m.account=$1 AND m.message_id=$2`

// Google Messages on the Android phone: is_read on an incoming text is the
// phone's own read state (the uploader sends the row again when it changes).
// A later text Zach wrote in a one-to-one chat is a response; in a group it
// must reply to this text. A reaction is not a response. While he is in the
// conversation Google Messages posts no notification, so the phone witness
// has nothing to see and this is what keeps PDW from paging the burst he was
// already reading.
const androidMessagesSuppression = `SELECT CASE
 WHEN m.is_from_me=0 AND m.is_read=1 THEN 'already_read'
 WHEN m.chat_key<>'' AND EXISTS (
   SELECT 1 FROM @android_messages r
   WHERE r.account=m.account AND r.device=m.device AND r.chat_key=m.chat_key
     AND r.is_from_me=1 AND r.is_reaction=0 AND r.message_kind<>'system'
     AND r.message_at>m.message_at
     AND (m.is_group=0 OR r.reply_to_message_key=m.message_key)
 ) THEN 'already_replied' ELSE '' END
 FROM @android_messages m WHERE m.account=$1 AND m.device=$2 AND m.message_key=$3`

// WhatsApp's synced corpus has no verified per-message local read watermark.
// Do not mistake an absent/default unread count or a recipient's receipt for
// the user's read. Direct-chat responses or explicit group quotes are evidence.
const whatsappSuppression = `SELECT CASE WHEN EXISTS (
 SELECT 1 FROM @whatsapp_messages r
 WHERE r.account=m.account AND r.chat_id=m.chat_id AND r.message_at>m.message_at
   AND r.is_from_me=1 AND r.is_deleted=0 AND r.message_kind IN ('text','image','video','voice','audio','document','sticker','contact','location','live_location','poll')
   AND (r.quoted_message_id=m.message_id
        OR m.chat_id LIKE '%@s.whatsapp.net' OR m.chat_id LIKE '%@lid')
 ) THEN 'already_replied' ELSE '' END
 FROM @whatsapp_messages m WHERE m.account=$1 AND m.chat_id=$2 AND m.message_id=$3`
