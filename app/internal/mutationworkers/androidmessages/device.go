// Package androidmessages applies approved android_messages.send_message
// mutations: one text, as Zach, from Google Messages on his Pixel, to one
// number or to one group conversation with two or more numbers.
//
// SMS and RCS have no server API, and the Pixel is the only thing that can
// send as Zach. The work is split in two:
//
//   - On porygon, `pdw mutations android-messages` is the resident queue
//     worker (the same queue package the Apple workers use). It claims
//     approved rows and, for each, runs the device half on the phone over its
//     root SSH login, handing it the request on stdin.
//   - On the phone, `pdw mutations android-messages-device send` (the pdw
//     binary of the pdw-android-messages Magisk module) does the send itself:
//     it starts Google Messages' own no-UI send service, the one the dialer
//     uses for "reply with a message" (RESPOND_VIA_MESSAGE to
//     NoConfirmationSmsSendService). That needs no screen and works while the
//     phone is locked, and Messages sends over RCS or SMS exactly as when
//     Zach taps send. A group text puts every member in the one smsto: URI,
//     comma-separated (the only separator Messages splits on); Messages then
//     sends to the conversation with exactly those members, starting it if
//     needed (an RCS group when every member can join one, else group MMS).
//
// Messages has no idempotency key, and a text cannot be unsent, so the rule
// every branch serves is "one approval sends one message": before sending, the
// phone looks in Messages' database (bugle_db, read-only) for an outgoing
// message with the same text to the same number (or the same group members)
// since the approval, and
// treats a match as the send having already happened. A failure that may have
// sent (a dropped SSH session) is retryable only because of that check.
package androidmessages

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/uploaders/common"
)

const (
	// DefaultDatabasePath is Google Messages' database on the phone.
	DefaultDatabasePath = "/data/data/com.google.android.apps.messaging/databases/bugle_db"

	// SendService is Messages' background send service. Its intent filter
	// is RESPOND_VIA_MESSAGE on sms:/smsto:, guarded by
	// SEND_RESPOND_VIA_MESSAGE, which root holds.
	SendService      = "com.google.android.apps.messaging/.shared.NoConfirmationSmsSendService"
	SendAction       = "android.intent.action.RESPOND_VIA_MESSAGE"
	SendTextExtraKey = "android.intent.extra.TEXT"
)

// Outcomes the device reports. The porygon half maps them onto queue
// statuses.
const (
	OutcomeSent        = "sent"
	OutcomeAlreadySent = "already_sent"
	// OutcomeFailed: Messages recorded the message as failed. Not retried:
	// the failed copy is in the conversation, and a retry would put a second
	// copy beside it if Messages later re-sends it.
	OutcomeFailed = "failed"
	// OutcomeRetry: nothing was sent (the database could not be read, or the
	// send service refused), so the next attempt may try again.
	OutcomeRetry = "retry"
	// OutcomeRefused: the request itself is wrong; nothing was sent.
	OutcomeRefused = "refused"
)

var (
	// verifyWait bounds how long the device waits for Messages to finish a
	// send. Messages writes the row as it queues the send and updates its
	// status when the network answers; RCS answers in a second or two.
	verifyWait = 30 * time.Second
	verifyPoll = time.Second
)

// DeviceRequest is what the queue worker sends the phone, as JSON on stdin.
// A one-to-one text names Recipient; a group text names Recipients and
// leaves Recipient empty, so a phone binary from before group texts refuses
// it (sending nothing) rather than texting one member.
type DeviceRequest struct {
	MutationID string    `json:"mutation_id"`
	Recipient  string    `json:"recipient"`
	Recipients []string  `json:"recipients,omitempty"`
	Text       string    `json:"text"`
	Since      time.Time `json:"since"`
}

// SentMessage is one outgoing row of bugle_db.
type SentMessage struct {
	BugleID   int64  `json:"bugle_id"`
	Protocol  string `json:"protocol"`
	Status    int64  `json:"status"`
	State     string `json:"state"`
	SentAt    string `json:"sent_at,omitempty"`
	ErrorCode int64  `json:"error_code,omitempty"`
}

// DeviceResult is what the phone prints, as JSON on stdout.
type DeviceResult struct {
	Outcome  string       `json:"outcome"`
	Error    string       `json:"error,omitempty"`
	Message  *SentMessage `json:"message,omitempty"`
	Verified bool         `json:"verified"`
	Note     string       `json:"note,omitempty"`
}

// Messages' message_status for an outgoing message (below 100; 100 and up
// are incoming messages and conversation events).
func outgoingState(status int64) string {
	switch status {
	case 1:
		return "sent"
	case 2:
		return "delivered"
	case 8, 9:
		return "failed"
	default:
		return "sending"
	}
}

// Bugle is the slice of Messages' database the device reads.
type Bugle interface {
	// FindSent returns the newest outgoing message with this text (ignoring
	// surrounding whitespace), queued at or after since, in the one-to-one
	// conversation with the number when recipients has one, or in a group
	// conversation with exactly these members when it has several.
	FindSent(recipients []string, text string, since time.Time) (SentMessage, bool, error)
}

// Device sends one text through Google Messages.
type Device struct {
	Bugle Bugle
	// SendText asks Messages to send to one number or one group; nil uses
	// the RESPOND_VIA_MESSAGE service through `am`.
	SendText func(recipients []string, text string) error
	Now      func() time.Time
	Sleep    func(time.Duration)
}

// Send applies one request. It never panics on bad input: every problem is
// a result the queue worker can record.
func (d *Device) Send(request DeviceRequest) DeviceResult {
	if d.Now == nil {
		d.Now = time.Now
	}
	if d.Sleep == nil {
		d.Sleep = time.Sleep
	}
	if d.SendText == nil {
		d.SendText = amSendText
	}
	recipients, err := requestRecipients(request)
	if err != nil {
		return DeviceResult{Outcome: OutcomeRefused, Error: err.Error()}
	}
	text := strings.TrimSpace(request.Text)
	if text == "" {
		return DeviceResult{Outcome: OutcomeRefused, Error: "the request has no text"}
	}
	since := request.Since
	if since.IsZero() {
		since = d.Now().Add(-24 * time.Hour)
	}
	if existing, found, err := d.Bugle.FindSent(recipients, text, since); err != nil {
		return DeviceResult{Outcome: OutcomeRetry, Error: fmt.Sprintf("could not read Messages' database to check for an earlier send, so nothing was sent: %v", err)}
	} else if found {
		return DeviceResult{Outcome: OutcomeAlreadySent, Message: &existing, Verified: true}
	}

	started := d.Now()
	if err := d.SendText(recipients, request.Text); err != nil {
		return DeviceResult{Outcome: OutcomeRetry, Error: fmt.Sprintf("Messages' send service refused the request, so nothing was sent: %v", err)}
	}

	deadline := started.Add(verifyWait)
	var latest *SentMessage
	for {
		sent, found, err := d.Bugle.FindSent(recipients, text, started.Add(-time.Minute))
		if err == nil && found {
			latest = &sent
			switch sent.State {
			case "failed":
				return DeviceResult{Outcome: OutcomeFailed, Message: latest, Verified: true,
					Error: fmt.Sprintf("Messages marked the text failed (status %d, error %d); open Messages on the Pixel to retry or delete it", sent.Status, sent.ErrorCode)}
			case "sent", "delivered":
				return DeviceResult{Outcome: OutcomeSent, Message: latest, Verified: true}
			}
		}
		if !d.Now().Before(deadline) {
			break
		}
		d.Sleep(verifyPoll)
	}
	if latest != nil {
		// Queued in Messages, which keeps trying on its own (no signal, the
		// recipient's RCS is slow). Sending again would make a second copy.
		return DeviceResult{Outcome: OutcomeSent, Message: latest, Verified: false,
			Note: fmt.Sprintf("Messages queued the text but had not finished sending it after %ds; it keeps trying on its own", int(verifyWait.Seconds()))}
	}
	return DeviceResult{Outcome: OutcomeSent, Verified: false,
		Note: fmt.Sprintf("Messages accepted the send but the text did not appear in its database within %ds", int(verifyWait.Seconds()))}
}

// requestRecipients is who a request sends to: its one Recipient, or its
// group's Recipients.
func requestRecipients(request DeviceRequest) ([]string, error) {
	if len(request.Recipients) == 0 {
		recipient, err := NormalizeRecipient(request.Recipient)
		if err != nil {
			return nil, err
		}
		return []string{recipient}, nil
	}
	if strings.TrimSpace(request.Recipient) != "" {
		return nil, errors.New("the request names both a recipient and group recipients")
	}
	return NormalizeGroup(request.Recipients)
}

// NormalizeGroup is a group text's members in E.164 form, in order. A group
// is two or more distinct numbers; anything else is refused, never narrowed
// to a one-to-one text.
func NormalizeGroup(values []string) ([]string, error) {
	if len(values) < 2 {
		return nil, fmt.Errorf("a group text needs at least two numbers, got %d", len(values))
	}
	out := make([]string, 0, len(values))
	seen := map[string]bool{}
	for _, value := range values {
		number, err := NormalizeRecipient(value)
		if err != nil {
			return nil, err
		}
		if seen[number] {
			return nil, fmt.Errorf("the group lists %s twice", number)
		}
		seen[number] = true
		out = append(out, number)
	}
	return out, nil
}

// NormalizeRecipient is the E.164 number Messages keys a conversation by. A
// bare ten-digit number is read as +1; anything else must carry its country
// code. It refuses rather than guesses.
func NormalizeRecipient(value string) (string, error) {
	phone := strings.TrimPrefix(strings.TrimSpace(value), "tel:")
	phone = strings.NewReplacer(" ", "", "(", "", ")", "", ".", "", "-", "").Replace(phone)
	if !strings.HasPrefix(phone, "+") {
		switch {
		case len(phone) == 10 && allDigits(phone):
			phone = "+1" + phone
		case len(phone) == 11 && strings.HasPrefix(phone, "1") && allDigits(phone):
			phone = "+" + phone
		default:
			return "", fmt.Errorf("recipient %q is not an E.164 phone number", value)
		}
	}
	if len(phone) < 8 || len(phone) > 16 || phone[1] == '0' || !allDigits(phone[1:]) {
		return "", fmt.Errorf("recipient %q is not an E.164 phone number", value)
	}
	return phone, nil
}

func allDigits(value string) bool {
	for _, r := range value {
		if r < '0' || r > '9' {
			return false
		}
	}
	return value != ""
}

// smstoURI is the send intent's data: every member, comma-separated. Google
// Messages splits the recipient list on commas only (not semicolons).
func smstoURI(recipients []string) string {
	return "smsto:" + strings.Join(recipients, ",")
}

// amSendText starts Messages' send service as root. The text travels as an
// argv element, never through a shell.
func amSendText(recipients []string, text string) error {
	am := "am"
	if _, err := exec.LookPath(am); err != nil {
		am = "/system/bin/am"
	}
	out, err := exec.Command(am, "startservice", "--user", "0",
		"-a", SendAction,
		"-d", smstoURI(recipients),
		"--es", SendTextExtraKey, text,
		"-n", SendService,
	).CombinedOutput()
	output := strings.TrimSpace(string(out))
	if err != nil {
		return fmt.Errorf("%v: %s", err, output)
	}
	// am exits 0 even when the service could not be started.
	if strings.Contains(output, "Error:") || strings.Contains(output, "Not allowed") {
		return errors.New(output)
	}
	return nil
}

// BugleDB reads the live bugle_db, opened read-only for every query so each
// one sees what Messages has written since.
type BugleDB struct {
	Path string
}

// The conversation is the one-to-one chat with the number: Messages puts the
// other party's number on the conversation row (for a note-to-self as well),
// and lists them as its only participant.
const findSentQuery = `
SELECT
  m._id,
  COALESCE(m.message_protocol, -1),
  COALESCE(m.message_status, -1),
  COALESCE(m.sent_timestamp, 0),
  COALESCE(m.sms_error_code, 0)
FROM messages m
JOIN conversations c ON c._id = m.conversation_id
JOIN parts p ON p.message_id = m._id
WHERE m.received_timestamp >= ?1
  AND m.message_status >= 0 AND m.message_status < 100
  AND COALESCE(c.rcs_group_id, '') = ''
  AND c.participant_count <= 1
  AND (
    c.participant_normalized_destination = ?2
    OR EXISTS (
      SELECT 1 FROM conversation_participants cp
      JOIN participants pp ON pp._id = cp.participant_id
      WHERE cp.conversation_id = c._id AND pp.normalized_destination = ?2
    )
  )
  AND trim(p.text, ' ' || char(9) || char(10) || char(13)) = ?3
ORDER BY m._id DESC
LIMIT 1`

// The conversation is a group (MMS or RCS) whose participants are exactly
// these numbers: Messages lists the other members, never Zach himself, so the
// member count and the matching member count both equal the group's size.
// It is found by its members, not by an id, so a send that started a new
// group is found as surely as one into an existing group.
const findSentInGroupQuery = `
SELECT
  m._id,
  COALESCE(m.message_protocol, -1),
  COALESCE(m.message_status, -1),
  COALESCE(m.sent_timestamp, 0),
  COALESCE(m.sms_error_code, 0)
FROM messages m
JOIN conversations c ON c._id = m.conversation_id
JOIN parts p ON p.message_id = m._id
WHERE m.received_timestamp >= ?1
  AND m.message_status >= 0 AND m.message_status < 100
  AND (
    SELECT count(*) FROM conversation_participants cp
    WHERE cp.conversation_id = c._id
  ) = ?4
  AND (
    SELECT count(DISTINCT pp.normalized_destination) FROM conversation_participants cp
    JOIN participants pp ON pp._id = cp.participant_id
    WHERE cp.conversation_id = c._id
      AND pp.normalized_destination IN (SELECT value FROM json_each(?2))
  ) = ?4
  AND trim(p.text, ' ' || char(9) || char(10) || char(13)) = ?3
ORDER BY m._id DESC
LIMIT 1`

// FindSent implements Bugle.
func (b BugleDB) FindSent(recipients []string, text string, since time.Time) (SentMessage, bool, error) {
	if len(recipients) == 0 {
		return SentMessage{}, false, errors.New("no recipients to look for")
	}
	path := b.Path
	if path == "" {
		path = DefaultDatabasePath
	}
	// Opening the database when Messages has not (no -wal/-shm beside it)
	// would have root create them, owned by root, and lock Messages out of
	// its own database.
	for _, suffix := range []string{"-wal", "-shm"} {
		if _, err := os.Stat(path + suffix); err != nil {
			return SentMessage{}, false, fmt.Errorf("%s%s is absent (Messages has not opened its database; is the phone unlocked since boot?)", path, suffix)
		}
	}
	db, err := common.OpenSQLiteReadOnly(path)
	if err != nil {
		return SentMessage{}, false, err
	}
	defer db.Close()
	var id, protocol, status, sentMS, errorCode int64
	query, args := findSentQuery, []any{since.UnixMilli(), recipients[0], strings.TrimSpace(text)}
	if len(recipients) > 1 {
		members, err := json.Marshal(recipients)
		if err != nil {
			return SentMessage{}, false, err
		}
		query, args = findSentInGroupQuery, []any{since.UnixMilli(), string(members), strings.TrimSpace(text), len(recipients)}
	}
	err = db.QueryRow(query, args...).Scan(&id, &protocol, &status, &sentMS, &errorCode)
	if errors.Is(err, sql.ErrNoRows) {
		return SentMessage{}, false, nil
	}
	if err != nil {
		return SentMessage{}, false, err
	}
	message := SentMessage{BugleID: id, Protocol: protocolName(protocol), Status: status, State: outgoingState(status)}
	if errorCode > 0 {
		// Messages stores -1 (or 0) for "no error".
		message.ErrorCode = errorCode
	}
	if sentMS > 0 {
		message.SentAt = time.UnixMilli(sentMS).UTC().Format(time.RFC3339)
	}
	return message, true, nil
}

func protocolName(protocol int64) string {
	switch protocol {
	case 0:
		return "sms"
	case 1:
		return "mms"
	case 3:
		return "rcs"
	}
	return fmt.Sprintf("protocol_%d", protocol)
}
