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
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/uploaders/common"
)

const (
	// DefaultDatabasePath is Google Messages' database on the phone.
	DefaultDatabasePath = "/data/data/com.google.android.apps.messaging/databases/bugle_db"

	// DefaultMediaScratchDir is the cache directory behind Google Messages'
	// MediaScratchFileProvider, which BugleAttachmentSecurityFilter explicitly
	// allows for NoConfirmationSmsSendService EXTRA_STREAM attachments.
	DefaultMediaScratchDir = "/data/data/com.google.android.apps.messaging/cache/mediascratchspace"

	// MediaScratchProviderAuthority is the ContentProvider authority serving
	// files from DefaultMediaScratchDir.
	MediaScratchProviderAuthority = "com.google.android.apps.messaging.shared.datamodel.MediaScratchFileProvider"

	// SendService is Messages' background send service. Its intent filter
	// is RESPOND_VIA_MESSAGE on sms:/smsto:, guarded by
	// SEND_RESPOND_VIA_MESSAGE, which root holds.
	SendService        = "com.google.android.apps.messaging/.shared.NoConfirmationSmsSendService"
	SendAction         = "android.intent.action.RESPOND_VIA_MESSAGE"
	SendTextExtraKey   = "android.intent.extra.TEXT"
	SendStreamExtraKey = "android.intent.extra.STREAM"

	// MaxAttachmentBytes bounds one staged media attachment (20 MiB decoded).
	MaxAttachmentBytes = 20 << 20
	// MaxAttachments bounds attachments per single send intent.
	MaxAttachments = 1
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
	// text send. Messages writes the row as it queues the send and updates its
	// status when the network answers; RCS answers in a second or two.
	verifyWait = 30 * time.Second
	// verifyWaitMedia bounds verification for media sends (photos/videos),
	// which upload to RCS/MMS before flipping to sent/delivered.
	verifyWaitMedia = 60 * time.Second
	verifyPoll      = time.Second
)

// DeviceAttachment is one media file (photo, video, audio, document) to send
// alongside or instead of text.
type DeviceAttachment struct {
	Filename    string `json:"filename"`
	ContentType string `json:"content_type"`
	DataBase64  string `json:"data_base64"`
	SizeBytes   int64  `json:"size_bytes,omitempty"`
	SHA256      string `json:"sha256,omitempty"`
}

// StagedAttachment is a file written into Messages' MediaScratchFileProvider
// directory and ready to pass via EXTRA_STREAM.
type StagedAttachment struct {
	ContentURI  string
	ContentType string
	FilePath    string
}

// DeviceRequest is what the queue worker sends the phone, as JSON on stdin.
// A one-to-one text names Recipient; a group text names Recipients and
// leaves Recipient empty, so a phone binary from before group texts refuses
// it (sending nothing) rather than texting one member.
type DeviceRequest struct {
	MutationID  string             `json:"mutation_id"`
	Recipient   string             `json:"recipient"`
	Recipients  []string           `json:"recipients,omitempty"`
	Text        string             `json:"text"`
	Attachments []DeviceAttachment `json:"attachments,omitempty"`
	Since       time.Time          `json:"since"`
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
	// FindSent returns the newest outgoing message matching text (ignoring
	// surrounding whitespace) and optional media contentType, queued at or
	// after since, in the one-to-one conversation with the number when
	// recipients has one, or in a group conversation with exactly these
	// members when it has several.
	FindSent(recipients []string, text string, contentType string, since time.Time) (SentMessage, bool, error)
}

// Device sends one text or media message through Google Messages.
type Device struct {
	Bugle Bugle
	// ScratchDir is Messages' MediaScratchFileProvider directory; empty uses
	// DefaultMediaScratchDir.
	ScratchDir string
	// SendMessage asks Messages to send to one number or one group with
	// optional text and optional staged attachment; nil uses the
	// RESPOND_VIA_MESSAGE service through `am`.
	SendMessage func(recipients []string, text string, attachment *StagedAttachment) error
	Now         func() time.Time
	Sleep       func(time.Duration)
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
	if d.SendMessage == nil {
		d.SendMessage = amSendMessage
	}
	recipients, err := requestRecipients(request)
	if err != nil {
		return DeviceResult{Outcome: OutcomeRefused, Error: err.Error()}
	}
	if len(request.Attachments) > MaxAttachments {
		return DeviceResult{Outcome: OutcomeRefused, Error: fmt.Sprintf("at most %d attachment per message is supported, got %d", MaxAttachments, len(request.Attachments))}
	}
	text := strings.TrimSpace(request.Text)
	if text == "" && len(request.Attachments) == 0 {
		return DeviceResult{Outcome: OutcomeRefused, Error: "the request has no text or attachments"}
	}
	var contentType string
	var decodedBytes []byte
	if len(request.Attachments) == 1 {
		att := request.Attachments[0]
		ct, data, err := decodeDeviceAttachment(att)
		if err != nil {
			return DeviceResult{Outcome: OutcomeRefused, Error: err.Error()}
		}
		contentType = ct
		decodedBytes = data
	}
	since := request.Since
	if since.IsZero() {
		since = d.Now().Add(-24 * time.Hour)
	}
	if existing, found, err := d.Bugle.FindSent(recipients, text, contentType, since); err != nil {
		return DeviceResult{Outcome: OutcomeRetry, Error: fmt.Sprintf("could not read Messages' database to check for an earlier send, so nothing was sent: %v", err)}
	} else if found {
		return DeviceResult{Outcome: OutcomeAlreadySent, Message: &existing, Verified: true}
	}

	var staged *StagedAttachment
	if len(request.Attachments) == 1 {
		scratchDir := d.ScratchDir
		if scratchDir == "" {
			scratchDir = DefaultMediaScratchDir
		}
		s, err := stageAttachmentFile(scratchDir, request.MutationID, request.Attachments[0], contentType, decodedBytes, d.Now())
		if err != nil {
			return DeviceResult{Outcome: OutcomeRetry, Error: fmt.Sprintf("could not stage attachment for Google Messages, so nothing was sent: %v", err)}
		}
		staged = &s
	}

	started := d.Now()
	if err := d.SendMessage(recipients, request.Text, staged); err != nil {
		if staged != nil {
			_ = os.Remove(staged.FilePath)
		}
		return DeviceResult{Outcome: OutcomeRetry, Error: fmt.Sprintf("Messages' send service refused the request, so nothing was sent: %v", err)}
	}

	wait := verifyWait
	if staged != nil {
		wait = verifyWaitMedia
	}
	deadline := started.Add(wait)
	var latest *SentMessage
	for {
		sent, found, err := d.Bugle.FindSent(recipients, text, contentType, started.Add(-time.Minute))
		if err == nil && found {
			latest = &sent
			switch sent.State {
			case "failed":
				return DeviceResult{Outcome: OutcomeFailed, Message: latest, Verified: true,
					Error: fmt.Sprintf("Messages marked the message failed (status %d, error %d); open Messages on the Pixel to retry or delete it", sent.Status, sent.ErrorCode)}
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
		// recipient's RCS is slow, or a large video is still uploading).
		// Sending again would make a second copy.
		return DeviceResult{Outcome: OutcomeSent, Message: latest, Verified: false,
			Note: fmt.Sprintf("Messages queued the message but had not finished sending it after %ds; it keeps trying on its own", int(wait.Seconds()))}
	}
	return DeviceResult{Outcome: OutcomeSent, Verified: false,
		Note: fmt.Sprintf("Messages accepted the send but the message did not appear in its database within %ds", int(wait.Seconds()))}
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

// decodeDeviceAttachment validates and decodes one DeviceAttachment.
func decodeDeviceAttachment(att DeviceAttachment) (string, []byte, error) {
	ct := strings.ToLower(strings.TrimSpace(att.ContentType))
	if ct == "" || !strings.Contains(ct, "/") || strings.ContainsAny(ct, "; \t\r\n") || strings.HasPrefix(ct, "multipart/") {
		return "", nil, fmt.Errorf("attachment has invalid content_type %q", att.ContentType)
	}
	if strings.TrimSpace(att.DataBase64) == "" {
		return "", nil, errors.New("attachment has no data_base64")
	}
	if len(att.DataBase64) > base64.StdEncoding.EncodedLen(MaxAttachmentBytes) {
		return "", nil, fmt.Errorf("attachment exceeds %d bytes", MaxAttachmentBytes)
	}
	data, err := base64.StdEncoding.Strict().DecodeString(att.DataBase64)
	if err != nil {
		return "", nil, fmt.Errorf("attachment data_base64 is invalid: %v", err)
	}
	if len(data) == 0 {
		return "", nil, errors.New("attachment is empty")
	}
	if len(data) > MaxAttachmentBytes {
		return "", nil, fmt.Errorf("attachment exceeds %d bytes", MaxAttachmentBytes)
	}
	if att.SHA256 != "" {
		sum := sha256.Sum256(data)
		if got := hex.EncodeToString(sum[:]); !strings.EqualFold(got, strings.TrimSpace(att.SHA256)) {
			return "", nil, fmt.Errorf("attachment sha256 mismatch: got %s, want %s", got, att.SHA256)
		}
	}
	return ct, data, nil
}

var mediaExtensionsByContentType = map[string]string{
	"image/jpeg":      "jpg",
	"image/jpg":       "jpg",
	"image/png":       "png",
	"image/gif":       "gif",
	"image/webp":      "webp",
	"image/heic":      "heic",
	"image/heif":      "heif",
	"image/bmp":       "bmp",
	"video/mp4":       "mp4",
	"video/3gpp":      "3gp",
	"video/quicktime": "mov",
	"video/webm":      "webm",
	"audio/amr":       "amr",
	"audio/mp4":       "m4a",
	"audio/aac":       "aac",
	"audio/mpeg":      "mp3",
	"audio/ogg":       "ogg",
	"audio/wav":       "wav",
	"audio/x-wav":     "wav",
	"text/x-vcard":    "vcf",
	"text/vcard":      "vcf",
	"application/pdf": "pdf",
	"application/zip": "zip",
}

func attachmentExtension(filename, contentType string) string {
	if ext := strings.TrimPrefix(strings.ToLower(filepath.Ext(filename)), "."); ext != "" && len(ext) <= 10 && isAlnum(ext) {
		return ext
	}
	if ext, ok := mediaExtensionsByContentType[strings.ToLower(strings.TrimSpace(contentType))]; ok {
		return ext
	}
	return "bin"
}

func isAlnum(s string) bool {
	for _, r := range s {
		if !((r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9')) {
			return false
		}
	}
	return s != ""
}

func sanitizeScratchToken(s string) string {
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' {
			b.WriteRune(r)
		}
	}
	out := strings.Trim(b.String(), "-")
	if len(out) > 36 {
		out = out[:36]
	}
	if out == "" {
		return "msg"
	}
	return out
}

// stageAttachmentFile writes the attachment into Google Messages'
// MediaScratchFileProvider directory with a path matching Messages' strict
// [A-Za-z0-9-] validator, matching the directory's UID/GID and SELinux label.
// Stale pdw-* files older than 24h are pruned best-effort.
func stageAttachmentFile(scratchDir, mutationID string, att DeviceAttachment, contentType string, data []byte, now time.Time) (StagedAttachment, error) {
	info, err := os.Stat(scratchDir)
	if err != nil {
		return StagedAttachment{}, fmt.Errorf("stat %s: %w", scratchDir, err)
	}
	if !info.IsDir() {
		return StagedAttachment{}, fmt.Errorf("%s is not a directory", scratchDir)
	}
	pruneStaleScratchFiles(scratchDir, now.Add(-24*time.Hour))

	var randBytes [6]byte
	if _, err := rand.Read(randBytes[:]); err != nil {
		return StagedAttachment{}, err
	}
	id := "pdw-" + sanitizeScratchToken(mutationID) + "-" + hex.EncodeToString(randBytes[:])
	ext := attachmentExtension(att.Filename, contentType)
	filePath := filepath.Join(scratchDir, id+"."+ext)
	if err := os.WriteFile(filePath, data, 0o640); err != nil {
		return StagedAttachment{}, err
	}
	if err := matchOwnership(scratchDir, filePath); err != nil {
		_ = os.Remove(filePath)
		return StagedAttachment{}, fmt.Errorf("chown %s: %w", filePath, err)
	}
	if err := copyFileSecurityContext(scratchDir, filePath); err != nil {
		_ = os.Remove(filePath)
		return StagedAttachment{}, fmt.Errorf("selinux context %s: %w", filePath, err)
	}
	uri := fmt.Sprintf("content://%s/%s?ext=%s", MediaScratchProviderAuthority, id, ext)
	return StagedAttachment{
		ContentURI:  uri,
		ContentType: contentType,
		FilePath:    filePath,
	}, nil
}

func pruneStaleScratchFiles(scratchDir string, cutoff time.Time) {
	entries, err := os.ReadDir(scratchDir)
	if err != nil {
		return
	}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasPrefix(entry.Name(), "pdw-") {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			continue
		}
		if info.ModTime().Before(cutoff) {
			_ = os.Remove(filepath.Join(scratchDir, entry.Name()))
		}
	}
}

// amSendMessageArgs constructs the `am startservice` arguments for one text
// or media send. Exported for unit testing via package-internal tests.
func amSendMessageArgs(recipients []string, text string, attachment *StagedAttachment) []string {
	args := []string{
		"startservice", "--user", "0",
		"-a", SendAction,
		"-d", smstoURI(recipients),
	}
	if attachment != nil {
		args = append(args,
			"-t", attachment.ContentType,
			"--eu", SendStreamExtraKey, attachment.ContentURI,
		)
	}
	if strings.TrimSpace(text) != "" {
		args = append(args, "--es", SendTextExtraKey, text)
	}
	args = append(args, "-n", SendService)
	return args
}

// amSendMessage starts Messages' send service as root. The text and media URI
// travel as argv elements, never through a shell.
func amSendMessage(recipients []string, text string, attachment *StagedAttachment) error {
	am := "am"
	if _, err := exec.LookPath(am); err != nil {
		am = "/system/bin/am"
	}
	out, err := exec.Command(am, amSendMessageArgs(recipients, text, attachment)...).CombinedOutput()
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

// mediaContentTypeFamily returns a LIKE pattern for media families that Google
// Messages may transcode on send (e.g. image/png -> image/jpeg,
// video/quicktime -> video/mp4), or "" for types that must match exactly.
func mediaContentTypeFamily(contentType string) string {
	ct := strings.ToLower(strings.TrimSpace(contentType))
	switch {
	case strings.HasPrefix(ct, "image/"):
		return "image/%"
	case strings.HasPrefix(ct, "video/"):
		return "video/%"
	case strings.HasPrefix(ct, "audio/"):
		return "audio/%"
	default:
		return ""
	}
}

// rcsSplitCaptionWindowMS bounds how far apart the caption row and media row
// of a split-row RCS captioned send may be in bugle_db. Over RCS, Google
// Messages writes the caption as its own outgoing text row followed ~16-31 ms
// later by the media row; 5 seconds gives ample headroom without pairing
// unrelated messages.
const rcsSplitCaptionWindowMS int64 = 5_000

const findSentMediaBase = `
SELECT
  m._id,
  COALESCE(m.message_protocol, -1),
  COALESCE(m.message_status, -1),
  COALESCE(m.sent_timestamp, 0),
  COALESCE(m.sms_error_code, 0)
FROM messages m
JOIN conversations c ON c._id = m.conversation_id
WHERE m.received_timestamp >= ?1
  AND m.message_status >= 0 AND m.message_status < 100
`

const findSentOneToOneConvFilter = `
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
`

const findSentGroupConvFilter = `
  AND (
    SELECT count(*) FROM conversation_participants cp
    WHERE cp.conversation_id = c._id
  ) = ?3
  AND (
    SELECT count(DISTINCT pp.normalized_destination) FROM conversation_participants cp
    JOIN participants pp ON pp._id = cp.participant_id
    WHERE cp.conversation_id = c._id
      AND pp.normalized_destination IN (SELECT value FROM json_each(?2))
  ) = ?3
`

// FindSent implements Bugle.
func (b BugleDB) FindSent(recipients []string, text string, contentType string, since time.Time) (SentMessage, bool, error) {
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
	trimmedText := strings.TrimSpace(text)
	ct := strings.ToLower(strings.TrimSpace(contentType))
	var id, protocol, status, sentMS, errorCode int64
	var query string
	var args []any
	if ct == "" {
		query, args = findSentQuery, []any{since.UnixMilli(), recipients[0], trimmedText}
		if len(recipients) > 1 {
			members, err := json.Marshal(recipients)
			if err != nil {
				return SentMessage{}, false, err
			}
			query, args = findSentInGroupQuery, []any{since.UnixMilli(), string(members), trimmedText, len(recipients)}
		}
	} else {
		var sb strings.Builder
		sb.WriteString(findSentMediaBase)
		if len(recipients) == 1 {
			sb.WriteString(findSentOneToOneConvFilter)
			args = []any{since.UnixMilli(), recipients[0]}
		} else {
			members, err := json.Marshal(recipients)
			if err != nil {
				return SentMessage{}, false, err
			}
			sb.WriteString(findSentGroupConvFilter)
			args = []any{since.UnixMilli(), string(members), len(recipients)}
		}
		ctPos := len(args) + 1
		famPos := len(args) + 2
		args = append(args, ct, mediaContentTypeFamily(ct))
		fmt.Fprintf(&sb, `
  AND EXISTS (
    SELECT 1 FROM parts pm
    WHERE pm.message_id = m._id
      AND COALESCE(pm.content_type, '') <> ''
      AND lower(pm.content_type) NOT LIKE 'text/plain%%'
      AND (lower(pm.content_type) = ?%d OR (?%d <> '' AND lower(pm.content_type) LIKE ?%d))
  )
`, ctPos, famPos, famPos)
		if trimmedText != "" {
			textPos := len(args) + 1
			winPos := len(args) + 2
			args = append(args, trimmedText, rcsSplitCaptionWindowMS)
			// Match either single-row captioned media (MMS: text + media parts
			// on the same message row) or split-row captioned media (RCS:
			// Google Messages writes the caption as its own outgoing text row
			// and the attachment as a separate media-only row within a few
			// milliseconds in the same conversation).
			fmt.Fprintf(&sb, `
  AND (
    EXISTS (
      SELECT 1 FROM parts pt
      WHERE pt.message_id = m._id
        AND trim(COALESCE(pt.text, ''), ' ' || char(9) || char(10) || char(13)) = ?%d
    )
    OR (
      NOT EXISTS (
        SELECT 1 FROM parts pt
        WHERE pt.message_id = m._id
          AND trim(COALESCE(pt.text, ''), ' ' || char(9) || char(10) || char(13)) <> ''
      )
      AND EXISTS (
        SELECT 1 FROM messages mt
        JOIN parts pt ON pt.message_id = mt._id
        WHERE mt.conversation_id = m.conversation_id
          AND mt._id <> m._id
          AND mt.received_timestamp >= ?1
          AND mt.message_status >= 0 AND mt.message_status < 100
          AND abs(mt.received_timestamp - m.received_timestamp) <= ?%d
          AND trim(COALESCE(pt.text, ''), ' ' || char(9) || char(10) || char(13)) = ?%d
          AND NOT EXISTS (
            SELECT 1 FROM parts ptm
            WHERE ptm.message_id = mt._id
              AND COALESCE(ptm.content_type, '') <> ''
              AND lower(ptm.content_type) NOT LIKE 'text/plain%%'
          )
      )
    )
  )
`, textPos, winPos, textPos)
		} else {
			sb.WriteString(`
  AND NOT EXISTS (
    SELECT 1 FROM parts pt
    WHERE pt.message_id = m._id
      AND trim(COALESCE(pt.text, ''), ' ' || char(9) || char(10) || char(13)) <> ''
  )
`)
		}
		sb.WriteString("ORDER BY m._id DESC\nLIMIT 1")
		query = sb.String()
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
