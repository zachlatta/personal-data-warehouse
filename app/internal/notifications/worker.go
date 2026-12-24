// Package notifications drains a transactional, insert-only timeline outbox.
// Python owns outbox DDL; push owns registry initialization at service startup.
// Transport acceptance is NOT device display.
package notifications

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/deeplink"
	"github.com/zachlatta/personal-data-warehouse/app/internal/pgpool"
	"github.com/zachlatta/personal-data-warehouse/app/internal/push"
	"github.com/zachlatta/personal-data-warehouse/app/internal/warehouse"
)

type Alert struct {
	Title          string         `json:"title"`
	Subtitle       string         `json:"subtitle"`
	Body           string         `json:"body"`
	Icon           string         `json:"icon"`
	Route          string         `json:"route"`
	Open           *deeplink.Link `json:"open,omitempty"`
	ThreadID       string         `json:"thread_id"`
	NotificationID string         `json:"notification_id"`
	DeliveryID     string         `json:"delivery_id"`
	OpenProof      string         `json:"open_proof"`
	// Category, Kind and RequestID are set for an alert about a mutation
	// request (a policy outcome): the action buttons the phone draws and the
	// request they act on. Quiet makes it passive, with no sound. A timeline
	// alert leaves them empty.
	Category  string `json:"category,omitempty"`
	Kind      string `json:"kind,omitempty"`
	RequestID string `json:"request_id,omitempty"`
	Quiet     bool   `json:"quiet,omitempty"`
	// OccurredAtMs is the real-world event timestamp in Unix milliseconds,
	// populated from the outbox's event_ts so Android shows when the event
	// happened rather than when the delayed push arrived.
	OccurredAtMs int64 `json:"occurred_at_ms,omitempty"`
	// Android is set for chat alerts (messages, WhatsApp, Slack). An Android
	// device that reports push.CapabilityAndroidNativeAlerts is sent it as a
	// data-only push its native code draws as a conversation; every other
	// device gets the ordinary alert and ignores it.
	Android *AndroidStyle `json:"android_style,omitempty"`
	// AndroidAlert carries native Android styling for non-chat alerts (Gmail,
	// Calendar, Drive, Scans, mutation outcomes): per-source channel, accent
	// color, category, sender avatar, email subject, content image, and
	// per-source grouping. Ignored by iOS and web push.
	AndroidAlert *AndroidAlertStyle `json:"android_alert_style,omitempty"`
}

// AndroidStyle is what NotificationCompat.MessagingStyle needs and the plain
// alert does not carry. Its JSON is the contract with PdwMessagingService
// (mobile/plugins/with-messaging-notifications.js).
type AndroidStyle struct {
	// Source names the app the message came from ("Messages", "Slack"); the
	// phone shows it in the notification header, where Expo's dropped
	// subtitle used to carry it.
	Source    string `json:"source"`
	SourceKey string `json:"source_key,omitempty"`
	ChannelID string `json:"channel_id,omitempty"`
	Color     string `json:"color,omitempty"`
	GroupKey  string `json:"group_key,omitempty"`
	// ConversationID is the alert's thread id: one notification, and one
	// conversation shortcut, per chat.
	ConversationID    string `json:"conversation_id"`
	ConversationTitle string `json:"conversation_title,omitempty"`
	Group             bool   `json:"group"`
	SenderName        string `json:"sender_name"`
	SenderKey         string `json:"sender_key"`
	// AvatarURL is an authenticated https photo of the sender, or empty for an initial.
	AvatarURL      string `json:"avatar_url,omitempty"`
	AvatarCacheKey string `json:"avatar_cache_key,omitempty"`
	// ImageURL + ImageMimeType attach an inline image to the MessagingStyle
	// message via FileProvider, just like native messaging apps.
	ImageURL      string `json:"image_url,omitempty"`
	ImageMimeType string `json:"image_mime_type,omitempty"`
	OccurredAtMs  int64  `json:"occurred_at_ms,omitempty"`
	// EventID keeps a redelivered message from being added to a chat twice.
	EventID string `json:"event_id"`
}

// AndroidAlertStyle carries native Android presentation for non-chat alerts
// (email, calendar, drive, scans, mutations) under data.android_alert.
type AndroidAlertStyle struct {
	Source         string `json:"source,omitempty"`
	SourceKey      string `json:"source_key,omitempty"`
	ChannelID      string `json:"channel_id,omitempty"`
	Color          string `json:"color,omitempty"`
	Category       string `json:"category,omitempty"`
	GroupKey       string `json:"group_key,omitempty"`
	GroupTitle     string `json:"group_title,omitempty"`
	Subject        string `json:"subject,omitempty"`
	AvatarURL      string `json:"avatar_url,omitempty"`
	AvatarName     string `json:"avatar_name,omitempty"`
	AvatarCacheKey string `json:"avatar_cache_key,omitempty"`
	ImageURL       string `json:"image_url,omitempty"`
	OccurredAtMs   int64  `json:"occurred_at_ms,omitempty"`
}

// MutationAdapter is the outbox adapter of mutation alerts (policy outcomes,
// app/internal/mutations/policy_outcomes.go). They are not part of the
// timeline-notification experiment: they deliver whether or not its switch
// (ops.notification_state, id 'timeline') is on, switching it off never
// cancels them, and the timeline notifications page does not list them.
const MutationAdapter = "mutation_policy"

// timelineGate is the per-row condition an outbox event (aliased n) must meet:
// the experiment switch is on, or it is a mutation alert.
const timelineGate = `(n.adapter = '` + MutationAdapter + `' OR EXISTS (SELECT 1 FROM @notification_state WHERE id='timeline' AND enabled=1))`

// deliveryGate is the same for a delivery row (its notification_id column).
var deliveryGate = deliveryGateFor("notification_id")

func deliveryGateFor(notificationID string) string {
	return `(EXISTS (SELECT 1 FROM @notification_events n WHERE n.id = ` + notificationID + ` AND n.adapter = '` + MutationAdapter + `') OR EXISTS (SELECT 1 FROM @notification_state WHERE id='timeline' AND enabled=1))`
}

func (s *Service) isMutationAlert(ctx context.Context, tx *sql.Tx, notificationID string) (bool, error) {
	var mutation bool
	err := tx.QueryRowContext(ctx, s.q(`SELECT EXISTS (SELECT 1 FROM @notification_events WHERE id=$1 AND adapter='`+MutationAdapter+`')`), notificationID).Scan(&mutation)
	return mutation, err
}

type Delivery struct {
	ID, NotificationID, DeviceID, Transport, Status, LeaseID, TicketID string
	Endpoint                                                           json.RawMessage
	Alert                                                              Alert
	Attempts                                                           int
	AcceptedAt                                                         time.Time
}

type Result struct {
	Status, TicketID, Error string
	Disable                 bool
}
type Sender interface {
	Send(context.Context, Delivery) Result
	Receipt(context.Context, Delivery) Result
}

type Service struct {
	DB        *sql.DB
	Secret    []byte
	PublicKey string
	Sender    Sender
	Render    func(map[string]any) Alert
	// WitnessTimeout bounds each phone lookup; zero is DefaultWitnessTimeout.
	WitnessTimeout time.Duration
	// Expand is overridden only by integration tests with isolated schemas.
	Expand func(string) string
}

func New(databaseURL string, secret []byte, sender Sender, render func(map[string]any) Alert) (*Service, error) {
	return newWithExpansion(databaseURL, secret, sender, render, nil)
}

// Tests supply their isolated schemas before initialization touches the registry.
func newWithExpansion(databaseURL string, secret []byte, sender Sender, render func(map[string]any) Alert, expand func(string) string) (*Service, error) {
	db, err := pgpool.Open(databaseURL, pgpool.PoolNotifications)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := push.Ensure(ctx, db, expand); err != nil {
		db.Close()
		return nil, err
	}
	if err := ensureMutes(ctx, db, expand); err != nil {
		db.Close()
		return nil, err
	}
	return &Service{DB: db, Secret: secret, Sender: sender, Render: render, Expand: expand}, nil
}
func (s *Service) Close() error { return s.DB.Close() }
func (s *Service) q(query string) string {
	if s.Expand != nil {
		return s.Expand(query)
	}
	return warehouse.ExpandRelations(query)
}
func deviceID(value string) string {
	h := sha256.Sum256([]byte(value))
	return hex.EncodeToString(h[:])
}
func (s *Service) openProof(id string) string {
	h := hmac.New(sha256.New, s.Secret)
	h.Write([]byte("notification-open-v1:" + id))
	return hex.EncodeToString(h.Sum(nil))
}
func (s *Service) validProof(id, proof string) bool {
	return len(s.Secret) > 0 && hmac.Equal([]byte(s.openProof(id)), []byte(proof))
}
func retryDelay(attempt int) time.Duration {
	return time.Duration(10*(1<<min(max(attempt-1, 0), 5))) * time.Second
}

// Run stops with the HTTP process, and does not silently activate the experiment.
func (s *Service) Run(ctx context.Context) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		runCtx, cancel := context.WithTimeout(ctx, 45*time.Second)
		err := s.Tick(runCtx)
		cancel()
		if err != nil && ctx.Err() == nil {
			slog.Error("timeline notification worker failed", "error", err)
			c, done := context.WithTimeout(ctx, 5*time.Second)
			// Do not persist raw driver/provider errors, which can contain endpoints.
			_, _ = s.DB.ExecContext(c, s.q(`UPDATE @notification_state SET status='error', error='worker failed; inspect server logs', last_run_at=now() WHERE id='timeline'`))
			done()
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (s *Service) Tick(ctx context.Context) error {
	// Mutation alerts (MutationAdapter) are not part of the timeline
	// experiment: the fan-out and claim below gate each row on the switch
	// (timelineGate) unless it is one, so they run whether or not it is on.
	// Device quieting runs every tick for the same reason: a mutation alert
	// must not reach a dormant device either.
	{
		if err := s.quietDevices(ctx); err != nil {
			return err
		}
		// A process can die after its final send but before storing the verdict.
		// Bound crash recovery too; do not create an infinite retrying lease.
		_, err := s.DB.ExecContext(ctx, s.q(`UPDATE @notification_deliveries SET status='unknown',error='send attempts exhausted after interrupted worker',updated_at=now() WHERE status='sending' AND lease_until<now() AND attempt_count>=6`))
		if err != nil {
			return err
		}
		for range 100 {
			ok, err := s.fanout(ctx)
			if err != nil {
				return err
			}
			if !ok {
				break
			}
		}
		for range 100 {
			d, err := s.claim(ctx, false)
			if errors.Is(err, sql.ErrNoRows) {
				break
			}
			if err != nil {
				return err
			}
			active, err := s.deliveryActive(ctx, d)
			if err != nil {
				return err
			}
			result := Result{Status: "cancelled", Error: "device disabled or experiment paused"}
			if !active {
				var status string
				err := s.DB.QueryRowContext(ctx, s.q(devicesSQL+`SELECT status FROM devices WHERE id=$1`), d.DeviceID).Scan(&status)
				if err != nil && !errors.Is(err, sql.ErrNoRows) {
					return err
				}
				if status == "dormant" || status == "stopped" {
					result = Result{Status: "suppressed", Error: "device_" + status}
				}
			}
			if active {
				// A mute set after fan-out still holds work already queued.
				if muted, err := s.deliveryMuted(ctx, d); err != nil {
					return err
				} else if muted {
					if err = s.settle(ctx, d, Result{Status: "suppressed", Error: "source_muted"}, false); err != nil {
						return err
					}
					if _, err = s.DB.ExecContext(ctx, s.q(`UPDATE @notification_events SET status='muted' WHERE id=$1 AND status='fanned_out'`), d.NotificationID); err != nil {
						return err
					}
					continue
				}
				reason, err := s.suppressionReason(ctx, d)
				unchecked := errors.Is(err, errWitnessUnchecked)
				if err != nil && !unchecked {
					return err
				}
				if reason != "" {
					result = Result{Status: "suppressed", Error: reason}
				} else {
					result = s.Sender.Send(ctx, d)
					if unchecked && result.Error == "" {
						result.Error = errWitnessUnchecked.Error()
					}
				}
			}
			if err = s.settle(ctx, d, result, false); err != nil {
				return err
			}
		}
	}
	// Receipt checks remain useful while paused, and never send another alert.
	for range 50 {
		d, err := s.claim(ctx, true)
		if errors.Is(err, sql.ErrNoRows) {
			break
		}
		if err != nil {
			return err
		}
		result := s.Sender.Receipt(ctx, d)
		if result.Status == "waiting" && time.Since(d.AcceptedAt) > 23*time.Hour {
			result = Result{Status: "unknown", Error: "Expo receipt unavailable after 23 hours"}
		}
		if err = s.settle(ctx, d, result, true); err != nil {
			return err
		}
	}
	_, err := s.DB.ExecContext(ctx, s.q(`UPDATE @notification_state SET last_run_at=now(), status=CASE WHEN enabled=1 THEN 'ok' ELSE 'paused' END, error='' WHERE id='timeline'`))
	return err
}

// fanout commits the fixed recipient set atomically with the outbox verdict.
func (s *Service) fanout(ctx context.Context) (bool, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	// Serialize with the switch, which a timeline event waits on; a mutation
	// alert does not.
	if _, err = tx.ExecContext(ctx, s.q(`SELECT 1 FROM @notification_state WHERE id='timeline' FOR SHARE`)); err != nil {
		return false, err
	}
	var id string
	var eventTS time.Time
	var payload []byte
	var phoneHoldUntil time.Time
	var muted bool
	err = tx.QueryRowContext(ctx, s.q(`SELECT id,event_ts,payload,greatest(now(),`+phoneWitnessAnchor+`+(CASE WHEN n.source='calendar' THEN $2::interval ELSE $1::interval END)),`+sourceMuted+` FROM @notification_events n WHERE status='pending' AND `+timelineGate+` ORDER BY created_at,id LIMIT 1 FOR UPDATE SKIP LOCKED`), interval(PhoneWitnessHold), interval(CalendarWitnessHold)).Scan(&id, &eventTS, &payload, &phoneHoldUntil, &muted)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if muted {
		// A muted source's event reaches no device and is not replayed when
		// the mute ends (mutes.go).
		if _, err = tx.ExecContext(ctx, s.q(`UPDATE @notification_events SET status='muted' WHERE id=$1`), id); err != nil {
			return false, err
		}
		return true, tx.Commit()
	}
	var row map[string]any
	if err = json.Unmarshal(payload, &row); err != nil {
		return false, err
	}
	alert := s.Render(row)
	alert.NotificationID = id
	if eventTS.UnixMilli() > 0 && alert.OccurredAtMs == 0 {
		alert.OccurredAtMs = eventTS.UnixMilli()
		if alert.Android != nil && alert.Android.OccurredAtMs == 0 {
			style := *alert.Android
			style.OccurredAtMs = alert.OccurredAtMs
			alert.Android = &style
		}
		if alert.AndroidAlert != nil && alert.AndroidAlert.OccurredAtMs == 0 {
			style := *alert.AndroidAlert
			style.OccurredAtMs = alert.OccurredAtMs
			alert.AndroidAlert = &style
		}
	}
	// capabilities and disabled_channels are read through to_jsonb so a fan-out
	// that runs before either ensure path has added a column degrades cleanly
	// instead of failing (the Go app deploys before the Python ensure runs).
	rows, err := tx.QueryContext(ctx, s.q(`SELECT 'expo', expo_push_token, jsonb_build_object('token',expo_push_token,'platform',platform,'capabilities',COALESCE(to_jsonb(d)->>'capabilities','')),status,COALESCE(to_jsonb(d)->>'disabled_channels',''),COALESCE(NULLIF(to_jsonb(d)->>'channels_updated_at','')::timestamptz,'epoch'::timestamptz) FROM @push_devices d WHERE status IN ('active','dormant','stopped')
 UNION ALL SELECT 'web', id, subscription,status,'','epoch'::timestamptz FROM @web_push_devices WHERE status IN ('active','dormant','stopped')`))
	if err != nil {
		return false, err
	}
	type target struct {
		transport, id, status, disabledChannels string
		channelsUpdatedAt                       time.Time
		endpoint                                []byte
	}
	var targets []target
	for rows.Next() {
		var d target
		if err = rows.Scan(&d.transport, &d.id, &d.endpoint, &d.status, &d.disabledChannels, &d.channelsUpdatedAt); err != nil {
			rows.Close()
			return false, err
		}
		targets = append(targets, d)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return false, err
	}
	channel := alertChannelID(alert)
	activeTargets := 0
	for _, d := range targets {
		if d.status == "active" {
			activeTargets++
		}
		var deliveryID string
		if err = tx.QueryRowContext(ctx, `SELECT gen_random_uuid()::text`).Scan(&deliveryID); err != nil {
			return false, err
		}
		alert.DeliveryID = deliveryID
		alert.OpenProof = s.openProof(deliveryID)
		raw, err := json.Marshal(alert)
		if err != nil {
			return false, err
		}
		status, reason := "pending", ""
		if d.status != "active" {
			status, reason = "suppressed", "device_"+d.status
			raw = []byte(`{}`)
			d.endpoint = []byte(`{}`)
		} else if isAndroid(d.endpoint) && push.HasDisabledChannel(d.disabledChannels, channel) {
			status, reason = "suppressed", "channel_disabled"
		}
		// An Android delivery waits for the phone's own apps to post and
		// upload their notification for this event (see suppression.go).
		// A quieted device's row or an already-disabled channel is settled
		// without waiting.
		var notBefore any
		if status == "pending" && isAndroid(d.endpoint) {
			// Hold only a device whose phone is known: with no phone there is
			// no evidence to wait for. A failed lookup holds nothing either.
			devID := deviceID(d.transport + ":" + d.id)
			if phone, known, err := s.phoneOf(ctx, devID); err != nil {
				slog.Warn("phone lookup failed at fan-out; not holding", "notification_id", id, "error", err)
			} else if known {
				if s.channelObservedDisabled(ctx, devID, phone, channel, d.channelsUpdatedAt) {
					status, reason = "suppressed", "channel_inferred_off"
				} else {
					notBefore = phoneHoldUntil
				}
			}
		}
		_, err = tx.ExecContext(ctx, s.q(`INSERT INTO @notification_deliveries (id,notification_id,device_id,transport,endpoint,payload,status,error,next_attempt_at) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,COALESCE($9::timestamptz,now())) ON CONFLICT (notification_id,device_id) DO NOTHING`), deliveryID, id, deviceID(d.transport+":"+d.id), d.transport, d.endpoint, raw, status, reason, notBefore)
		if err != nil {
			return false, err
		}
	}
	status := "fanned_out"
	if activeTargets == 0 {
		status = "no_devices"
	}
	preview, err := json.Marshal(map[string]string{"title": alert.Title, "subtitle": alert.Subtitle, "body": alert.Body, "icon": alert.Icon, "route": alert.Route})
	if err != nil {
		return false, err
	}
	_, err = tx.ExecContext(ctx, s.q(`UPDATE @notification_events SET status=$2,payload=jsonb_set(payload,'{presentation}',$3::jsonb) WHERE id=$1`), id, status, preview)
	if err != nil {
		return false, err
	}
	return true, tx.Commit()
}

func (s *Service) claim(ctx context.Context, receipt bool) (Delivery, error) {
	predicate := `status IN ('pending','retry','sending') AND next_attempt_at<=now() AND lease_until<now() AND ` + deliveryGate
	status := "sending"
	if receipt {
		predicate = `status='accepted' AND transport='expo' AND ticket_id<>'' AND next_attempt_at<=now() AND lease_until<now()`
		status = "accepted"
	}
	query := `WITH candidate AS (SELECT id FROM @notification_deliveries WHERE ` + predicate + ` ORDER BY next_attempt_at,id LIMIT 1 FOR UPDATE SKIP LOCKED)
 UPDATE @notification_deliveries d SET status=$1,lease_id=gen_random_uuid()::text,lease_until=now()+interval '2 minutes',updated_at=now(),
 attempt_count=attempt_count+CASE WHEN $2 THEN 0 ELSE 1 END FROM candidate c WHERE d.id=c.id
 RETURNING d.id,d.notification_id,d.device_id,d.transport,d.endpoint,d.payload,d.attempt_count,d.lease_id,d.ticket_id,d.accepted_at`
	var d Delivery
	var payload []byte
	err := s.DB.QueryRowContext(ctx, s.q(query), status, receipt).Scan(&d.ID, &d.NotificationID, &d.DeviceID, &d.Transport, &d.Endpoint, &payload, &d.Attempts, &d.LeaseID, &d.TicketID, &d.AcceptedAt)
	if err != nil {
		return d, err
	}
	err = json.Unmarshal(payload, &d.Alert)
	return d, err
}

func (s *Service) finish(ctx context.Context, d Delivery, r Result, receipt bool) error {
	delay := 15 * time.Minute
	if r.Status == "retry" {
		delay = retryDelay(d.Attempts)
		if d.Attempts >= 6 {
			r.Status = "failed"
		}
	}
	if r.Status == "waiting" {
		r.Status = "accepted"
	}
	switch r.Status {
	case "accepted", "provider_accepted", "failed", "retry", "unknown", "cancelled", "suppressed":
	default:
		return fmt.Errorf("invalid notification transport verdict %q", r.Status)
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if r.Status == "retry" {
		// A receipt can reject an earlier accepted push after the user paused.
		// Do not resurrect that alert on resume; serialize with the pause switch.
		var enabled bool
		if err = tx.QueryRowContext(ctx, s.q(`SELECT enabled=1 FROM @notification_state WHERE id='timeline' FOR SHARE`)).Scan(&enabled); err != nil {
			return err
		}
		mutation, err := s.isMutationAlert(ctx, tx, d.NotificationID)
		if err != nil {
			return err
		}
		if !enabled && !mutation {
			r.Status = "cancelled"
		}
	}
	// A receipt with nothing to say keeps the send's note (phone_witness_unchecked).
	res, err := tx.ExecContext(ctx, s.q(`UPDATE @notification_deliveries SET status=$3,error=CASE WHEN $6 AND $4='' THEN error ELSE $4 END,
 ticket_id=CASE WHEN $5<>'' THEN $5 ELSE ticket_id END,
 accepted_at=CASE WHEN $3 IN ('accepted','provider_accepted') AND accepted_at='epoch'::timestamptz THEN now() ELSE accepted_at END,
 receipt_at=CASE WHEN $6 AND $3 NOT IN ('accepted','unknown') THEN now() ELSE receipt_at END,
 updated_at=now(),next_attempt_at=now()+$7::interval,lease_until='epoch',lease_id=''
 WHERE id=$1 AND lease_id=$2`), d.ID, d.LeaseID, r.Status, r.Error, r.TicketID, receipt, interval(delay))
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return errors.New("notification delivery lease lost")
	}
	if r.Status == "suppressed" && (r.Error == "device_dormant" || r.Error == "device_stopped") {
		// A stop can land after fanout fixed its recipients. Once every delivery
		// was skipped for device status, expose the same loss as an empty fanout.
		_, err = tx.ExecContext(ctx, s.q(`UPDATE @notification_events n SET status='no_devices'
 WHERE n.id=$1 AND n.status='fanned_out' AND NOT EXISTS (
 SELECT 1 FROM @notification_deliveries d WHERE d.notification_id=n.id
 AND (d.status<>'suppressed' OR d.error NOT IN ('device_dormant','device_stopped')))`), d.NotificationID)
		if err != nil {
			return err
		}
	}
	if r.Disable {
		if d.Transport == "expo" {
			var e struct{ Token string }
			_ = json.Unmarshal(d.Endpoint, &e)
			_, err = tx.ExecContext(ctx, s.q(`UPDATE @push_devices SET status=CASE WHEN status='stopped' THEN status ELSE 'disabled' END,error=$2,updated_at=now() WHERE expo_push_token=$1`), e.Token, r.Error)
		} else {
			_, err = tx.ExecContext(ctx, s.q(`UPDATE @web_push_devices SET status=CASE WHEN status='stopped' THEN status ELSE 'disabled' END,error=$2,updated_at=now() WHERE subscription->>'endpoint'=$1`), endpointURL(d.Endpoint), r.Error)
		}
		if err != nil {
			return err
		}
	}
	return tx.Commit()
}

func interval(d time.Duration) string { return fmt.Sprintf("%f seconds", d.Seconds()) }

func isAndroid(endpoint []byte) bool {
	var e struct{ Platform string }
	_ = json.Unmarshal(endpoint, &e)
	return e.Platform == "android"
}

func endpointURL(raw []byte) string {
	var e struct{ Endpoint string }
	_ = json.Unmarshal(raw, &e)
	return e.Endpoint
}

// Honor a device retirement for work that was queued before it was disabled.
func (s *Service) deliveryActive(ctx context.Context, d Delivery) (bool, error) {
	var active bool
	var query string
	var key string
	if d.Transport == "expo" {
		var endpoint struct{ Token string }
		_ = json.Unmarshal(d.Endpoint, &endpoint)
		key = endpoint.Token
		query = `SELECT EXISTS(SELECT 1 FROM @push_devices WHERE expo_push_token=$1 AND status='active') AND ` + deliveryGateFor("$2")
	} else {
		key = endpointURL(d.Endpoint)
		query = `SELECT EXISTS(SELECT 1 FROM @web_push_devices WHERE subscription->>'endpoint'=$1 AND status='active') AND ` + deliveryGateFor("$2")
	}
	err := s.DB.QueryRowContext(ctx, s.q(query), key, d.NotificationID).Scan(&active)
	return active, err
}

// Store the result even if the parent tick expired during a provider response;
// abandoning an already accepted ticket needlessly causes a duplicate retry.
func (s *Service) settle(parent context.Context, d Delivery, r Result, receipt bool) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), 5*time.Second)
	defer cancel()
	return s.finish(ctx, d, r, receipt)
}
