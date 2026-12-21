package androidmessages

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/mutationworkers/queue"
	"github.com/zachlatta/personal-data-warehouse/app/internal/uploaders/common"
)

// fakeBugle returns found rows in order (then the last repeats); a zero
// BugleID is "not found".
type fakeBugle struct {
	rows         []SentMessage
	calls        int
	err          error
	sinces       []time.Time
	texts        []string
	contentTypes []string
	asked        [][]string
}

func (f *fakeBugle) FindSent(recipients []string, text string, contentType string, since time.Time) (SentMessage, bool, error) {
	f.calls++
	f.asked = append(f.asked, recipients)
	f.sinces = append(f.sinces, since)
	f.texts = append(f.texts, text)
	f.contentTypes = append(f.contentTypes, contentType)
	if f.err != nil {
		return SentMessage{}, false, f.err
	}
	index := min(f.calls-1, len(f.rows)-1)
	if index < 0 || f.rows[index].BugleID == 0 {
		return SentMessage{}, false, nil
	}
	return f.rows[index], true, nil
}

type deviceHarness struct {
	bugle      *fakeBugle
	scratchDir string
	sends      []string
	staged     []*StagedAttachment
	sendErr    error
}

func (h *deviceHarness) device() *Device {
	clock := time.Date(2026, 10, 24, 22, 0, 0, 0, time.UTC)
	return &Device{
		Bugle:      h.bugle,
		ScratchDir: h.scratchDir,
		SendMessage: func(recipients []string, text string, attachment *StagedAttachment) error {
			h.sends = append(h.sends, strings.Join(recipients, ",")+"|"+text)
			h.staged = append(h.staged, attachment)
			return h.sendErr
		},
		Now:   func() time.Time { return clock },
		Sleep: func(d time.Duration) { clock = clock.Add(d) },
	}
}

var approved = time.Date(2026, 10, 24, 21, 59, 0, 0, time.UTC)

func request(text string) DeviceRequest {
	return DeviceRequest{MutationID: "m1", Recipient: "+13105550123", Text: text, Since: approved}
}

func TestDeviceSendsOnceAndWaitsForMessagesToFinish(t *testing.T) {
	sending := SentMessage{BugleID: 7, Protocol: "rcs", Status: 5, State: "sending"}
	sent := SentMessage{BugleID: 7, Protocol: "rcs", Status: 2, State: "delivered"}
	h := &deviceHarness{bugle: &fakeBugle{rows: []SentMessage{{}, sending, sent}}}
	result := h.device().Send(request("On my way\n"))
	if result.Outcome != OutcomeSent || !result.Verified || result.Message.BugleID != 7 || result.Message.Protocol != "rcs" {
		t.Fatalf("result = %+v", result)
	}
	if len(h.sends) != 1 || h.sends[0] != "+13105550123|On my way\n" {
		t.Fatalf("sends = %q", h.sends)
	}
	if !h.bugle.sinces[0].Equal(approved) {
		t.Fatalf("the duplicate check looked back to %v, want the approval", h.bugle.sinces[0])
	}
	if h.bugle.texts[0] != "On my way" {
		t.Fatalf("the duplicate check compared %q, want the trimmed text", h.bugle.texts[0])
	}
}

func TestDeviceDoesNotSendWhatMessagesAlreadyHolds(t *testing.T) {
	h := &deviceHarness{bugle: &fakeBugle{rows: []SentMessage{{BugleID: 3, Protocol: "sms", Status: 1, State: "sent"}}}}
	result := h.device().Send(request("hi"))
	if result.Outcome != OutcomeAlreadySent || len(h.sends) != 0 {
		t.Fatalf("result = %+v, sends = %q", result, h.sends)
	}
}

func TestDeviceSendsNothingWhenItCannotCheckFirst(t *testing.T) {
	h := &deviceHarness{bugle: &fakeBugle{err: errors.New("bugle_db-wal is absent")}}
	result := h.device().Send(request("hi"))
	if result.Outcome != OutcomeRetry || len(h.sends) != 0 || !strings.Contains(result.Error, "nothing was sent") {
		t.Fatalf("result = %+v, sends = %q", result, h.sends)
	}
}

func TestDeviceReportsAFailedSendTerminally(t *testing.T) {
	h := &deviceHarness{bugle: &fakeBugle{rows: []SentMessage{{}, {BugleID: 9, Protocol: "sms", Status: 8, State: "failed", ErrorCode: 1}}}}
	result := h.device().Send(request("hi"))
	if result.Outcome != OutcomeFailed || !strings.Contains(result.Error, "failed") {
		t.Fatalf("result = %+v", result)
	}
}

func TestDeviceLeavesASlowSendToMessages(t *testing.T) {
	h := &deviceHarness{bugle: &fakeBugle{rows: []SentMessage{{}, {BugleID: 9, Protocol: "rcs", Status: 5, State: "sending"}}}}
	result := h.device().Send(request("hi"))
	if result.Outcome != OutcomeSent || result.Verified || !strings.Contains(result.Note, "keeps trying") || len(h.sends) != 1 {
		t.Fatalf("result = %+v, sends = %q", result, h.sends)
	}
}

func TestDeviceRetriesWhenTheSendServiceRefuses(t *testing.T) {
	h := &deviceHarness{bugle: &fakeBugle{rows: []SentMessage{{}}}, sendErr: errors.New("Error: Not found; no service started.")}
	if result := h.device().Send(request("hi")); result.Outcome != OutcomeRetry {
		t.Fatalf("result = %+v", result)
	}
}

func TestDeviceRefusesABadRequest(t *testing.T) {
	for _, bad := range []DeviceRequest{{Recipient: "Ada", Text: "hi"}, {Recipient: "+13105550123", Text: "  "}} {
		h := &deviceHarness{bugle: &fakeBugle{}}
		if result := h.device().Send(bad); result.Outcome != OutcomeRefused || len(h.sends) != 0 {
			t.Fatalf("%+v: result = %+v", bad, result)
		}
	}
}

func TestNormalizeRecipient(t *testing.T) {
	for input, want := range map[string]string{"(310) 555-0123": "+13105550123", "13105550123": "+13105550123", "+447700900123": "+447700900123", "tel:+13105550123": "+13105550123"} {
		if got, err := NormalizeRecipient(input); err != nil || got != want {
			t.Fatalf("NormalizeRecipient(%q) = %q, %v", input, got, err)
		}
	}
	for _, bad := range []string{"", "someone@example.com", "5550123", "+0123456789", "447700900123"} {
		if got, err := NormalizeRecipient(bad); err == nil {
			t.Fatalf("NormalizeRecipient(%q) = %q, want an error", bad, got)
		}
	}
}

// seedBugle builds the slice of Messages' schema FindSent reads, in WAL mode
// with a writer left open (as Messages keeps it).
func seedBugle(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "bugle_db")
	db, err := common.OpenSQLite(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	ms := approved.UnixMilli()
	statements := []string{
		`PRAGMA journal_mode=WAL`,
		`CREATE TABLE conversations (_id INTEGER PRIMARY KEY, participant_count INT, participant_normalized_destination TEXT, rcs_group_id TEXT)`,
		`CREATE TABLE participants (_id INTEGER PRIMARY KEY, normalized_destination TEXT)`,
		`CREATE TABLE conversation_participants (conversation_id INT, participant_id INT)`,
		`CREATE TABLE messages (_id INTEGER PRIMARY KEY, conversation_id INT, message_protocol INT, message_status INT, sent_timestamp INT, received_timestamp INT, sms_error_code INT)`,
		`CREATE TABLE parts (_id INTEGER PRIMARY KEY, message_id INT, content_type TEXT, text TEXT)`,
		`INSERT INTO participants VALUES (1, '+13105550123'), (2, '+13105550199'), (3, '+13105550100')`,
		// 1: one-to-one with +13105550123; 2: a group with them in it; 3: a
		// one-to-one keyed only through its participant row; 4: a group MMS
		// of all three (no RCS group id).
		`INSERT INTO conversations VALUES (1, 1, '+13105550123', NULL), (2, 2, NULL, 'rcs-group-1'), (3, 1, NULL, ''), (4, 3, NULL, NULL)`,
		`INSERT INTO conversation_participants VALUES (1, 1), (2, 1), (2, 2), (3, 2), (4, 1), (4, 2), (4, 3)`,
	}
	for _, statement := range statements {
		if _, err := db.Exec(statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
	partID := 1
	insert := func(id, conversation, status int, at int64, text string) {
		if _, err := db.Exec(`INSERT INTO messages VALUES (?, ?, 3, ?, ?, ?, 0)`, id, conversation, status, at, at); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(`INSERT INTO parts VALUES (?, ?, 'text/plain', ?)`, partID, id, text); err != nil {
			t.Fatal(err)
		}
		partID++
	}
	insertMediaProtocol := func(id, conversation, protocol, status int, at int64, contentType, text string) {
		if _, err := db.Exec(`INSERT INTO messages VALUES (?, ?, ?, ?, ?, ?, 0)`, id, conversation, protocol, status, at, at); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(`INSERT INTO parts VALUES (?, ?, ?, '')`, partID, id, contentType); err != nil {
			t.Fatal(err)
		}
		partID++
		if text != "" {
			if _, err := db.Exec(`INSERT INTO parts VALUES (?, ?, 'text/plain', ?)`, partID, id, text); err != nil {
				t.Fatal(err)
			}
			partID++
		}
	}
	insert(1, 1, 2, ms-48*3600*1000, "hi")   // before the window
	insert(2, 1, 100, ms+60_000, "hi")       // incoming
	insert(3, 2, 2, ms+120_000, "hi")        // the group
	insert(4, 1, 2, ms+180_000, "hi\n")      // the send
	insert(5, 3, 1, ms+240_000, " see you ") // keyed through participants
	insert(6, 4, 1, ms+300_000, "hi")        // the three-person group
	// Single-row MMS captioned video (protocol 1 = mms).
	insertMediaProtocol(7, 1, 1, 2, ms+360_000, "video/mp4", "mms caption")
	// Captionless RCS photo (in conv 3, participant-keyed) and PDF (in conv 1).
	insertMediaProtocol(8, 3, 3, 2, ms+420_000, "image/jpeg", "")
	insertMediaProtocol(9, 1, 3, 2, ms+480_000, "application/pdf", "")
	// Split-row RCS captioned video in 1:1 (caption row 25ms before media row).
	insert(10, 1, 2, ms+540_000, "watch this")
	insertMediaProtocol(11, 1, 3, 2, ms+540_025, "video/mp4", "")
	// Split-row RCS captioned video in group (caption row 20ms before media row).
	insert(12, 2, 1, ms+600_000, "group clip")
	insertMediaProtocol(13, 2, 3, 1, ms+600_020, "video/mp4", "")
	// Split-row RCS captioned photo where caption row lands 20ms after media row.
	insertMediaProtocol(14, 1, 3, 2, ms+660_000, "image/png", "")
	insert(15, 1, 2, ms+660_020, "after caption")
	// Out-of-window caption (30s before media row): must NOT pair.
	insert(16, 1, 2, ms+720_000, "too early caption")
	insertMediaProtocol(17, 1, 3, 2, ms+750_000, "audio/mp4", "")
	// Incoming text 20ms before outgoing media row: must NOT pair as outgoing caption.
	insert(18, 3, 100, ms+780_000, "incoming text")
	insertMediaProtocol(19, 3, 3, 2, ms+780_020, "video/mp4", "")
	return path
}

func TestBugleFindSentMatchesOnlyTheOneToOneOutgoingCopy(t *testing.T) {
	bugle := BugleDB{Path: seedBugle(t)}
	sent, found, err := bugle.FindSent([]string{"+13105550123"}, "hi", "", approved)
	if err != nil || !found || sent.BugleID != 4 || sent.State != "delivered" || sent.Protocol != "rcs" {
		t.Fatalf("FindSent = %+v %v %v", sent, found, err)
	}
	if other, found, _ := bugle.FindSent([]string{"+13105550199"}, "see you", "", approved); !found || other.BugleID != 5 || other.State != "sent" {
		t.Fatalf("participant-keyed FindSent = %+v %v", other, found)
	}
	if _, found, _ := bugle.FindSent([]string{"+13105550123"}, "something else", "", approved); found {
		t.Fatal("different text must not match")
	}
	if _, found, _ := bugle.FindSent([]string{"+13105550123"}, "hi", "", approved.Add(5*time.Minute)); found {
		t.Fatal("a send before the window must not match")
	}
	if _, found, _ := bugle.FindSent([]string{"+13105550199"}, "hi", "", approved); found {
		t.Fatal("a group message must not count as a one-to-one send")
	}
}

func TestBugleFindSentMatchesMediaWithAndWithoutCaption(t *testing.T) {
	bugle := BugleDB{Path: seedBugle(t)}

	// Split-row RCS video + caption in 1:1 (caption 25ms before media row;
	// also matches transcoded video/quicktime -> video/mp4).
	rcsSplit, found, err := bugle.FindSent([]string{"+13105550123"}, "watch this", "video/quicktime", approved)
	if err != nil || !found || rcsSplit.BugleID != 11 || rcsSplit.Protocol != "rcs" {
		t.Fatalf("split-row RCS video+caption FindSent = %+v %v %v", rcsSplit, found, err)
	}

	// Split-row RCS photo + caption where caption lands 20ms after media row.
	afterSplit, found, err := bugle.FindSent([]string{"+13105550123"}, "after caption", "image/jpeg", approved)
	if err != nil || !found || afterSplit.BugleID != 14 || afterSplit.Protocol != "rcs" {
		t.Fatalf("split-row RCS caption-after-media FindSent = %+v %v %v", afterSplit, found, err)
	}

	// Single-row MMS video + caption in 1:1.
	mmsSingle, found, err := bugle.FindSent([]string{"+13105550123"}, "mms caption", "video/mp4", approved)
	if err != nil || !found || mmsSingle.BugleID != 7 || mmsSingle.Protocol != "mms" {
		t.Fatalf("single-row MMS video+caption FindSent = %+v %v %v", mmsSingle, found, err)
	}

	// Non-matching caption must NOT match any media row.
	if _, found, _ := bugle.FindSent([]string{"+13105550123"}, "wrong caption", "video/mp4", approved); found {
		t.Fatal("wrong caption must not match")
	}

	// Out-of-window caption (30s before media row) must NOT pair.
	if _, found, _ := bugle.FindSent([]string{"+13105550123"}, "too early caption", "audio/mp4", approved); found {
		t.Fatal("out-of-window caption must not match")
	}

	// Incoming text row near an outgoing media row must NOT satisfy a captioned send.
	if _, found, _ := bugle.FindSent([]string{"+13105550199"}, "incoming text", "video/mp4", approved); found {
		t.Fatal("incoming text row must not pair as an outgoing caption")
	}

	// Captionless RCS photo matches image/png via image/* family, and does NOT match an unrelated caption.
	photo, found, err := bugle.FindSent([]string{"+13105550199"}, "", "image/png", approved)
	if err != nil || !found || photo.BugleID != 8 || photo.Protocol != "rcs" {
		t.Fatalf("captionless RCS photo FindSent = %+v %v %v", photo, found, err)
	}
	if _, found, _ := bugle.FindSent([]string{"+13105550199"}, "watch this", "image/jpeg", approved); found {
		t.Fatal("captionless photo must not match a captioned query")
	}

	// Non-image/video/audio types require exact MIME match.
	pdf, found, err := bugle.FindSent([]string{"+13105550123"}, "", "application/pdf", approved)
	if err != nil || !found || pdf.BugleID != 9 {
		t.Fatalf("pdf FindSent = %+v %v %v", pdf, found, err)
	}
	if _, found, _ := bugle.FindSent([]string{"+13105550123"}, "", "application/zip", approved); found {
		t.Fatal("application/zip must not match application/pdf")
	}

	// Split-row RCS group video + caption.
	grp, found, err := bugle.FindSent([]string{"+13105550199", "+13105550123"}, "group clip", "video/mp4", approved)
	if err != nil || !found || grp.BugleID != 13 || grp.Protocol != "rcs" {
		t.Fatalf("split-row RCS group video FindSent = %+v %v %v", grp, found, err)
	}
}

func TestBugleFindSentMatchesAGroupByItsExactMembers(t *testing.T) {
	bugle := BugleDB{Path: seedBugle(t)}
	sent, found, err := bugle.FindSent([]string{"+13105550199", "+13105550123"}, "hi", "", approved)
	if err != nil || !found || sent.BugleID != 3 {
		t.Fatalf("two-member group FindSent = %+v %v %v; want the RCS group's copy in any member order", sent, found, err)
	}
	three, found, err := bugle.FindSent([]string{"+13105550100", "+13105550123", "+13105550199"}, "hi", "", approved)
	if err != nil || !found || three.BugleID != 6 || three.State != "sent" {
		t.Fatalf("three-member group FindSent = %+v %v %v", three, found, err)
	}
	if _, found, _ := bugle.FindSent([]string{"+13105550123", "+13105550100"}, "hi", "", approved); found {
		t.Fatal("a group with an extra member must not count as this group's send")
	}
	if _, found, _ := bugle.FindSent([]string{"+13105550123", "+13105550199"}, "hi", "", approved.Add(3*time.Minute)); found {
		t.Fatal("a group send before the window must not match")
	}
}

func TestBugleRefusesADatabaseMessagesHasNotOpened(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bugle_db")
	db, err := common.OpenSQLite(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE messages (_id INTEGER PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	db.Close()
	if _, _, err := (BugleDB{Path: path}).FindSent([]string{"+13105550123"}, "hi", "", approved); err == nil || !strings.Contains(err.Error(), "-wal") {
		t.Fatalf("err = %v", err)
	}
}

func mutation(recipient, text string) queue.Mutation {
	return queue.Mutation{ID: "m1", Provider: Provider, Operation: SendMessageOperation, Account: "you@example.com",
		ApprovedAt: approved, Payload: map[string]any{"recipient": recipient, "text": text}}
}

func fakeTransport(result any, err error, requests *[]DeviceRequest) Transport {
	return func(body []byte) ([]byte, error) {
		var request DeviceRequest
		_ = json.Unmarshal(body, &request)
		*requests = append(*requests, request)
		if text, ok := result.(string); ok {
			return []byte(text), err
		}
		out, _ := json.Marshal(result)
		return out, err
	}
}

func TestExecutorMapsTheDeviceResult(t *testing.T) {
	message := &SentMessage{BugleID: 7, Protocol: "rcs", Status: 2, State: "delivered"}
	cases := []struct {
		result DeviceResult
		status string
	}{
		{DeviceResult{Outcome: OutcomeSent, Message: message, Verified: true}, queue.StatusSucceeded},
		{DeviceResult{Outcome: OutcomeAlreadySent, Message: message, Verified: true}, queue.StatusSucceeded},
		{DeviceResult{Outcome: OutcomeFailed, Message: message, Error: "failed"}, queue.StatusFailedTerminal},
		{DeviceResult{Outcome: OutcomeRefused, Error: "bad"}, queue.StatusFailedTerminal},
		{DeviceResult{Outcome: OutcomeRetry, Error: "locked"}, queue.StatusFailedRetryable},
	}
	for _, tc := range cases {
		var requests []DeviceRequest
		got := NewExecutor(fakeTransport(tc.result, nil, &requests)).Execute(mutation("(310) 555-0123", "hi"))
		if got.Status != tc.status {
			t.Fatalf("%s: status = %s (%+v)", tc.result.Outcome, got.Status, got)
		}
		if len(requests) != 1 || requests[0].Recipient != "+13105550123" || requests[0].Text != "hi" || !requests[0].Since.Equal(approved.Add(-time.Minute)) {
			t.Fatalf("request = %+v", requests)
		}
		if tc.result.Outcome == OutcomeAlreadySent && got.ResultJSON["already_sent"] != true {
			t.Fatalf("already-sent result = %+v", got.ResultJSON)
		}
		if tc.result.Message != nil && got.ResultJSON["protocol"] != "rcs" {
			t.Fatalf("result JSON = %+v", got.ResultJSON)
		}
	}
}

func TestAnUnreachablePhoneIsRetryable(t *testing.T) {
	var requests []DeviceRequest
	got := NewExecutor(fakeTransport("", errors.New("ssh: connect to host pichu port 22: Operation timed out"), &requests)).Execute(mutation("+13105550123", "hi"))
	if got.Status != queue.StatusFailedRetryable || !strings.Contains(got.Error, "checks Messages for an earlier send") {
		t.Fatalf("result = %+v", got)
	}
}

func TestTheAllowlistRefusesAnyoneElseBeforeThePhoneIsAsked(t *testing.T) {
	var requests []DeviceRequest
	executor := NewExecutor(fakeTransport(DeviceResult{Outcome: OutcomeSent}, nil, &requests)).WithAllowedRecipients([]string{"+13105550199"})
	if got := executor.Execute(mutation("+13105550123", "hi")); got.Status != queue.StatusFailedTerminal || len(requests) != 0 {
		t.Fatalf("result = %+v, requests = %d", got, len(requests))
	}
	if got := executor.Execute(mutation("+13105550199", "hi")); got.Status != queue.StatusSucceeded {
		t.Fatalf("allowed recipient result = %+v", got)
	}
	closed := NewExecutor(fakeTransport(DeviceResult{Outcome: OutcomeSent}, nil, &requests)).WithAllowedRecipients([]string{"nobody"})
	if got := closed.Execute(mutation("+13105550199", "hi")); got.Status != queue.StatusFailedTerminal {
		t.Fatalf("a malformed allowlist must fail closed: %+v", got)
	}
}

func TestUnknownOperationsAreDeferredNotBurned(t *testing.T) {
	var requests []DeviceRequest
	m := mutation("+13105550123", "hi")
	m.Operation = "android_messages.unsend"
	if got := NewExecutor(fakeTransport(DeviceResult{Outcome: OutcomeSent}, nil, &requests)).Execute(m); got.Status != queue.StatusFailedRetryable || len(requests) != 0 {
		t.Fatalf("result = %+v", got)
	}
}

func groupRequest(text string) DeviceRequest {
	return DeviceRequest{MutationID: "m1", Recipients: []string{"(310) 555-0123", "+13105550199"}, Text: text, Since: approved}
}

func TestDeviceSendsAGroupTextToEveryMemberAtOnce(t *testing.T) {
	sent := SentMessage{BugleID: 8, Protocol: "rcs", Status: 1, State: "sent"}
	h := &deviceHarness{bugle: &fakeBugle{rows: []SentMessage{{}, sent}}}
	result := h.device().Send(groupRequest("Meet each other"))
	if result.Outcome != OutcomeSent || !result.Verified || result.Message.BugleID != 8 {
		t.Fatalf("result = %+v", result)
	}
	if len(h.sends) != 1 || h.sends[0] != "+13105550123,+13105550199|Meet each other" {
		t.Fatalf("sends = %q; want one send to both members", h.sends)
	}
	for _, asked := range h.bugle.asked {
		if strings.Join(asked, ",") != "+13105550123,+13105550199" {
			t.Fatalf("the duplicate check asked about %q, want the whole group", asked)
		}
	}
}

func TestDeviceDoesNotResendAGroupTextMessagesAlreadyHolds(t *testing.T) {
	h := &deviceHarness{bugle: &fakeBugle{rows: []SentMessage{{BugleID: 3, Protocol: "mms", Status: 1, State: "sent"}}}}
	if result := h.device().Send(groupRequest("hi")); result.Outcome != OutcomeAlreadySent || len(h.sends) != 0 {
		t.Fatalf("result = %+v, sends = %q", result, h.sends)
	}
}

func TestDeviceRefusesAnAmbiguousGroup(t *testing.T) {
	for _, bad := range []DeviceRequest{
		{Recipients: []string{"+13105550123"}, Text: "hi"},
		{Recipients: []string{"+13105550123", "310-555-0123"}, Text: "hi"},
		{Recipients: []string{"+13105550123", "Ada"}, Text: "hi"},
		{Recipient: "+13105550100", Recipients: []string{"+13105550123", "+13105550199"}, Text: "hi"},
	} {
		h := &deviceHarness{bugle: &fakeBugle{}}
		if result := h.device().Send(bad); result.Outcome != OutcomeRefused || len(h.sends) != 0 {
			t.Fatalf("%+v: result = %+v", bad, result)
		}
	}
}

func TestSmstoURIJoinsGroupMembersWithCommas(t *testing.T) {
	// Google Messages splits the smsto: recipient list on commas only.
	if got := smstoURI([]string{"+13105550123", "+13105550199"}); got != "smsto:+13105550123,+13105550199" {
		t.Fatalf("smstoURI = %q", got)
	}
	if got := smstoURI([]string{"+13105550123"}); got != "smsto:+13105550123" {
		t.Fatalf("smstoURI = %q", got)
	}
}

func groupMutation(recipients []any, text string) queue.Mutation {
	return queue.Mutation{ID: "m1", Provider: Provider, Operation: SendMessageOperation, Account: "you@example.com",
		ApprovedAt: approved, Payload: map[string]any{"recipients": recipients, "text": text}}
}

func TestExecutorSendsAGroupTextAsOneRequest(t *testing.T) {
	var requests []DeviceRequest
	message := &SentMessage{BugleID: 8, Protocol: "rcs", Status: 1, State: "sent"}
	got := NewExecutor(fakeTransport(DeviceResult{Outcome: OutcomeSent, Message: message, Verified: true}, nil, &requests)).
		Execute(groupMutation([]any{"(310) 555-0123", "+13105550199"}, "hi all"))
	if got.Status != queue.StatusSucceeded {
		t.Fatalf("result = %+v", got)
	}
	if len(requests) != 1 || strings.Join(requests[0].Recipients, ",") != "+13105550123,+13105550199" || requests[0].Text != "hi all" {
		t.Fatalf("request = %+v", requests)
	}
	// An older phone binary reads only "recipient": leaving it empty makes
	// that binary refuse the group (nothing sent) instead of texting one member.
	if requests[0].Recipient != "" {
		t.Fatalf("a group request must not name a single recipient: %+v", requests[0])
	}
	if members, _ := got.ResultJSON["recipients"].([]string); len(members) != 2 {
		t.Fatalf("result JSON = %+v", got.ResultJSON)
	}
}

func TestExecutorRefusesABadGroupBeforeThePhoneIsAsked(t *testing.T) {
	for _, recipients := range [][]any{{"+13105550123"}, {"+13105550123", "310-555-0123"}, {"+13105550123", "Ada"}, {}} {
		var requests []DeviceRequest
		got := NewExecutor(fakeTransport(DeviceResult{Outcome: OutcomeSent}, nil, &requests)).Execute(groupMutation(recipients, "hi"))
		if got.Status != queue.StatusFailedTerminal || len(requests) != 0 {
			t.Fatalf("%v: result = %+v, requests = %d", recipients, got, len(requests))
		}
	}
	var requests []DeviceRequest
	both := groupMutation([]any{"+13105550123", "+13105550199"}, "hi")
	both.Payload["recipient"] = "+13105550100"
	if got := NewExecutor(fakeTransport(DeviceResult{Outcome: OutcomeSent}, nil, &requests)).Execute(both); got.Status != queue.StatusFailedTerminal || len(requests) != 0 {
		t.Fatalf("recipient and recipients together: result = %+v", got)
	}
}

func TestTheAllowlistCoversEveryGroupMember(t *testing.T) {
	var requests []DeviceRequest
	executor := NewExecutor(fakeTransport(DeviceResult{Outcome: OutcomeSent}, nil, &requests)).WithAllowedRecipients([]string{"+13105550123", "+13105550199"})
	if got := executor.Execute(groupMutation([]any{"+13105550123", "+13105550100"}, "hi")); got.Status != queue.StatusFailedTerminal || len(requests) != 0 {
		t.Fatalf("a group with one member outside the allowlist: result = %+v", got)
	}
	if got := executor.Execute(groupMutation([]any{"+13105550123", "+13105550199"}, "hi")); got.Status != queue.StatusSucceeded {
		t.Fatalf("an allowed group: result = %+v", got)
	}
}

func TestDeviceStagesAndSendsVideoAttachment(t *testing.T) {
	scratch := t.TempDir()
	// Seed one stale pdw-* file to confirm pruning.
	stale := filepath.Join(scratch, "pdw-old-file.mp4")
	if err := os.WriteFile(stale, []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}
	oldTime := time.Date(2026, 10, 20, 0, 0, 0, 0, time.UTC)
	_ = os.Chtimes(stale, oldTime, oldTime)

	videoBytes := []byte("fake-mp4-bytes")
	sum := sha256.Sum256(videoBytes)
	req := DeviceRequest{
		MutationID: "mut_123",
		Recipient:  "+15550100100",
		Text:       "Check this out",
		Attachments: []DeviceAttachment{{
			Filename:    "clip.mp4",
			ContentType: "video/mp4",
			DataBase64:  base64.StdEncoding.EncodeToString(videoBytes),
			SHA256:      hex.EncodeToString(sum[:]),
		}},
		Since: approved,
	}
	sent := SentMessage{BugleID: 42, Protocol: "rcs", Status: 2, State: "delivered"}
	h := &deviceHarness{bugle: &fakeBugle{rows: []SentMessage{{}, sent}}, scratchDir: scratch}
	result := h.device().Send(req)
	if result.Outcome != OutcomeSent || !result.Verified || result.Message.BugleID != 42 {
		t.Fatalf("result = %+v", result)
	}
	if len(h.staged) != 1 || h.staged[0] == nil {
		t.Fatalf("expected one staged attachment, got %#v", h.staged)
	}
	st := h.staged[0]
	if !strings.HasPrefix(st.ContentURI, "content://"+MediaScratchProviderAuthority+"/pdw-") || !strings.HasSuffix(st.ContentURI, "?ext=mp4") {
		t.Fatalf("unexpected ContentURI = %q", st.ContentURI)
	}
	gotBytes, err := os.ReadFile(st.FilePath)
	if err != nil || !bytes.Equal(gotBytes, videoBytes) {
		t.Fatalf("staged file bytes mismatch: err=%v len=%d", err, len(gotBytes))
	}
	if _, err := os.Stat(stale); !os.IsNotExist(err) {
		t.Fatalf("stale scratch file should have been pruned")
	}
	if len(h.bugle.contentTypes) < 2 || h.bugle.contentTypes[0] != "video/mp4" {
		t.Fatalf("FindSent contentTypes = %q", h.bugle.contentTypes)
	}
}

func TestDeviceSendsPhotoOnlyWithoutCaption(t *testing.T) {
	scratch := t.TempDir()
	imgBytes := []byte("fake-jpeg")
	req := DeviceRequest{
		MutationID: "mut-img",
		Recipient:  "+15550100100",
		Attachments: []DeviceAttachment{{
			Filename:    "pic.jpg",
			ContentType: "image/jpeg",
			DataBase64:  base64.StdEncoding.EncodeToString(imgBytes),
		}},
		Since: approved,
	}
	sent := SentMessage{BugleID: 43, Protocol: "rcs", Status: 1, State: "sent"}
	h := &deviceHarness{bugle: &fakeBugle{rows: []SentMessage{{}, sent}}, scratchDir: scratch}
	result := h.device().Send(req)
	if result.Outcome != OutcomeSent || !result.Verified {
		t.Fatalf("result = %+v", result)
	}
	if len(h.staged) != 1 || h.staged[0] == nil || h.staged[0].ContentType != "image/jpeg" {
		t.Fatalf("staged = %#v", h.staged)
	}
}

func TestAmSendMessageArgs(t *testing.T) {
	// Text only.
	gotText := amSendMessageArgs([]string{"+15550100100"}, "hello", nil)
	wantText := []string{
		"startservice", "--user", "0",
		"-a", SendAction,
		"-d", "smsto:+15550100100",
		"--es", SendTextExtraKey, "hello",
		"-n", SendService,
	}
	if !reflect.DeepEqual(gotText, wantText) {
		t.Fatalf("text-only args = %#v, want %#v", gotText, wantText)
	}

	// Video + caption.
	att := &StagedAttachment{
		ContentURI:  "content://com.google.android.apps.messaging.shared.datamodel.MediaScratchFileProvider/pdw-1?ext=mp4",
		ContentType: "video/mp4",
	}
	gotBoth := amSendMessageArgs([]string{"+15550100100", "+15550100101"}, "look", att)
	wantBoth := []string{
		"startservice", "--user", "0",
		"-a", SendAction,
		"-d", "smsto:+15550100100,+15550100101",
		"-t", "video/mp4",
		"--eu", SendStreamExtraKey, att.ContentURI,
		"--es", SendTextExtraKey, "look",
		"-n", SendService,
	}
	if !reflect.DeepEqual(gotBoth, wantBoth) {
		t.Fatalf("video+caption args = %#v, want %#v", gotBoth, wantBoth)
	}

	// Attachment only (no caption) omits EXTRA_TEXT.
	gotOnly := amSendMessageArgs([]string{"+15550100100"}, "", att)
	wantOnly := []string{
		"startservice", "--user", "0",
		"-a", SendAction,
		"-d", "smsto:+15550100100",
		"-t", "video/mp4",
		"--eu", SendStreamExtraKey, att.ContentURI,
		"-n", SendService,
	}
	if !reflect.DeepEqual(gotOnly, wantOnly) {
		t.Fatalf("attachment-only args = %#v, want %#v", gotOnly, wantOnly)
	}
}

func TestExecutorSendsAttachmentAndValidatesHash(t *testing.T) {
	raw := []byte("video-bytes")
	sum := sha256.Sum256(raw)
	b64 := base64.StdEncoding.EncodeToString(raw)
	hash := hex.EncodeToString(sum[:])

	var requests []DeviceRequest
	msg := &SentMessage{BugleID: 99, Protocol: "rcs", Status: 2, State: "delivered"}
	m := queue.Mutation{
		ID: "m-vid", Provider: Provider, Operation: SendMessageOperation, Account: "you@example.com",
		ApprovedAt: approved,
		Payload: map[string]any{
			"recipient": "+15550100100",
			"text":      "",
			"attachments": []any{map[string]any{
				"filename":     "clip.mp4",
				"content_type": "video/mp4",
				"data_base64":  b64,
				"size_bytes":   len(raw),
				"sha256":       hash,
			}},
		},
	}
	got := NewExecutor(fakeTransport(DeviceResult{Outcome: OutcomeSent, Message: msg, Verified: true}, nil, &requests)).Execute(m)
	if got.Status != queue.StatusSucceeded || got.ResultJSON["attachment_count"] != 1 {
		t.Fatalf("result = %+v", got)
	}
	if len(requests) != 1 || len(requests[0].Attachments) != 1 || requests[0].Attachments[0].ContentType != "video/mp4" {
		t.Fatalf("requests = %+v", requests)
	}

	// Corrupted sha256 fails terminal before contacting the phone.
	var badRequests []DeviceRequest
	m.Payload["attachments"].([]any)[0].(map[string]any)["sha256"] = strings.Repeat("0", 64)
	bad := NewExecutor(fakeTransport(DeviceResult{Outcome: OutcomeSent}, nil, &badRequests)).Execute(m)
	if bad.Status != queue.StatusFailedTerminal || len(badRequests) != 0 {
		t.Fatalf("bad hash result = %+v, requests = %d", bad, len(badRequests))
	}
}
