package androidmessages

import (
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/mutationworkers/queue"
	"github.com/zachlatta/personal-data-warehouse/app/internal/uploaders/common"
)

// fakeBugle returns found rows in order (then the last repeats); a zero
// BugleID is "not found".
type fakeBugle struct {
	rows   []SentMessage
	calls  int
	err    error
	sinces []time.Time
	texts  []string
	asked  [][]string
}

func (f *fakeBugle) FindSent(recipients []string, text string, since time.Time) (SentMessage, bool, error) {
	f.calls++
	f.asked = append(f.asked, recipients)
	f.sinces = append(f.sinces, since)
	f.texts = append(f.texts, text)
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
	bugle   *fakeBugle
	sends   []string
	sendErr error
}

func (h *deviceHarness) device() *Device {
	clock := time.Date(2026, 10, 24, 22, 0, 0, 0, time.UTC)
	return &Device{
		Bugle: h.bugle,
		SendText: func(recipients []string, text string) error {
			h.sends = append(h.sends, strings.Join(recipients, ",")+"|"+text)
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
		`CREATE TABLE parts (_id INTEGER PRIMARY KEY, message_id INT, text TEXT)`,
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
	insert := func(id, conversation, status int, at int64, text string) {
		if _, err := db.Exec(`INSERT INTO messages VALUES (?, ?, 3, ?, ?, ?, 0)`, id, conversation, status, at, at); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(`INSERT INTO parts VALUES (?, ?, ?)`, id, id, text); err != nil {
			t.Fatal(err)
		}
	}
	insert(1, 1, 2, ms-48*3600*1000, "hi")   // before the window
	insert(2, 1, 100, ms+60_000, "hi")       // incoming
	insert(3, 2, 2, ms+120_000, "hi")        // the group
	insert(4, 1, 2, ms+180_000, "hi\n")      // the send
	insert(5, 3, 1, ms+240_000, " see you ") // keyed through participants
	insert(6, 4, 1, ms+300_000, "hi")        // the three-person group
	return path
}

func TestBugleFindSentMatchesOnlyTheOneToOneOutgoingCopy(t *testing.T) {
	bugle := BugleDB{Path: seedBugle(t)}
	sent, found, err := bugle.FindSent([]string{"+13105550123"}, "hi", approved)
	if err != nil || !found || sent.BugleID != 4 || sent.State != "delivered" || sent.Protocol != "rcs" {
		t.Fatalf("FindSent = %+v %v %v", sent, found, err)
	}
	if other, found, _ := bugle.FindSent([]string{"+13105550199"}, "see you", approved); !found || other.BugleID != 5 || other.State != "sent" {
		t.Fatalf("participant-keyed FindSent = %+v %v", other, found)
	}
	if _, found, _ := bugle.FindSent([]string{"+13105550123"}, "something else", approved); found {
		t.Fatal("different text must not match")
	}
	if _, found, _ := bugle.FindSent([]string{"+13105550123"}, "hi", approved.Add(5*time.Minute)); found {
		t.Fatal("a send before the window must not match")
	}
	if _, found, _ := bugle.FindSent([]string{"+13105550199"}, "hi", approved); found {
		t.Fatal("a group message must not count as a one-to-one send")
	}
}

func TestBugleFindSentMatchesAGroupByItsExactMembers(t *testing.T) {
	bugle := BugleDB{Path: seedBugle(t)}
	sent, found, err := bugle.FindSent([]string{"+13105550199", "+13105550123"}, "hi", approved)
	if err != nil || !found || sent.BugleID != 3 {
		t.Fatalf("two-member group FindSent = %+v %v %v; want the RCS group's copy in any member order", sent, found, err)
	}
	three, found, err := bugle.FindSent([]string{"+13105550100", "+13105550123", "+13105550199"}, "hi", approved)
	if err != nil || !found || three.BugleID != 6 || three.State != "sent" {
		t.Fatalf("three-member group FindSent = %+v %v %v", three, found, err)
	}
	if _, found, _ := bugle.FindSent([]string{"+13105550123", "+13105550100"}, "hi", approved); found {
		t.Fatal("a group with an extra member must not count as this group's send")
	}
	if _, found, _ := bugle.FindSent([]string{"+13105550123", "+13105550199"}, "hi", approved.Add(3*time.Minute)); found {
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
	if _, _, err := (BugleDB{Path: path}).FindSent([]string{"+13105550123"}, "hi", approved); err == nil || !strings.Contains(err.Error(), "-wal") {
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
