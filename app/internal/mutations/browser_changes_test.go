package mutations

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/tool"
)

const browserTestSession = "00000000-0000-4000-8000-000000000001"

type memoryBrowserStore struct {
	Store
	saved []browserChange
}

func (m *memoryBrowserStore) RecordBrowserChange(_ context.Context, change browserChange) (BrowserChangeRecord, error) {
	m.saved = append(m.saved, change)
	return BrowserChangeRecord{ID: "bch_1", SessionID: change.SessionID}, nil
}

func browserService(store Store) *Service {
	return NewService(store, Config{
		Now:            func() time.Time { return time.Date(2030, 1, 2, 12, 0, 0, 0, time.UTC) },
		ContainsSecret: func(s string) bool { return strings.Contains(s, "SECRET") },
	})
}

func validBrowserChange() RecordBrowserChangeInput {
	return RecordBrowserChangeInput{
		SessionID: browserTestSession, Site: "Portal.Example.com", Action: "Changed the delivery date to 2030-02-03 for $35",
		PermissionKind: "message", PermissionRef: "bot_message:12 gmail:00000000000000aa",
	}
}

func TestRecordBrowserChangeKeepsTheFieldsAndTakesNoApproverFromTheCaller(t *testing.T) {
	t.Parallel()
	store := &memoryBrowserStore{}
	if _, err := browserService(store).RecordBrowserChange(context.Background(), validBrowserChange()); err != nil {
		t.Fatalf("record: %v", err)
	}
	got := store.saved[0]
	if got.Site != "portal.example.com" || got.PermissionRef != "bot_message:12 gmail:00000000000000aa" || got.atStated {
		t.Fatalf("stored %#v", got)
	}
	if got.recordedBy != defaultRequestedBy {
		t.Fatalf("recorded_by = %q; it must come from the authenticated call", got.recordedBy)
	}
}

func TestRecordBrowserChangeRefusesContentSecretsAndMissingPermission(t *testing.T) {
	t.Parallel()
	cases := map[string]func(*RecordBrowserChangeInput){
		"no session":              func(in *RecordBrowserChangeInput) { in.SessionID = "" },
		"url as site":             func(in *RecordBrowserChangeInput) { in.Site = "https://portal.example.com/a?token=b" },
		"path in site":            func(in *RecordBrowserChangeInput) { in.Site = "portal.example.com/a" },
		"no action":               func(in *RecordBrowserChangeInput) { in.Action = " " },
		"long action":             func(in *RecordBrowserChangeInput) { in.Action = strings.Repeat("a", 201) },
		"page text":               func(in *RecordBrowserChangeInput) { in.Action = "Saved\nOrder summary" },
		"html":                    func(in *RecordBrowserChangeInput) { in.Action = "Saved <b>it</b>" },
		"link":                    func(in *RecordBrowserChangeInput) { in.Action = "Saved https://portal.example.com/x" },
		"schemeless link":         func(in *RecordBrowserChangeInput) { in.Note = "see portal.example.com/s/abc" },
		"one-time code":           func(in *RecordBrowserChangeInput) { in.Action = "Entered 123456" },
		"number beside a date":    func(in *RecordBrowserChangeInput) { in.Note = "2030-01-01 123456" },
		"spaced number":           func(in *RecordBrowserChangeInput) { in.Note = "ends 12-34 56 78" },
		"secret in action":        func(in *RecordBrowserChangeInput) { in.Action = "Used SECRET" },
		"secret in ref":           func(in *RecordBrowserChangeInput) { in.PermissionRef = "SECRET" },
		"secret in note":          func(in *RecordBrowserChangeInput) { in.Note = "SECRET" },
		"no permission kind":      func(in *RecordBrowserChangeInput) { in.PermissionKind = "" },
		"unknown kind":            func(in *RecordBrowserChangeInput) { in.PermissionKind = "approved" },
		"no permission ref":       func(in *RecordBrowserChangeInput) { in.PermissionRef = "" },
		"quoted ref":              func(in *RecordBrowserChangeInput) { in.PermissionRef = `"yes, do it"` },
		"ref with no id":          func(in *RecordBrowserChangeInput) { in.PermissionRef = "bot_message:" },
		"one ref of two empty":    func(in *RecordBrowserChangeInput) { in.PermissionRef = "bot_message: gmail:00000000000000aa" },
		"last ref empty":          func(in *RecordBrowserChangeInput) { in.PermissionRef = "bot_message:12 approval:" },
		"ref of punctuation":      func(in *RecordBrowserChangeInput) { in.PermissionRef = "slack:-" },
		"nested ref with no id":   func(in *RecordBrowserChangeInput) { in.PermissionRef = "slack:C0EXAMPLE:" },
		"unclear with empty ref":  func(in *RecordBrowserChangeInput) { in.PermissionKind, in.PermissionRef = "unclear", "email:" },
		"none with a ref":         func(in *RecordBrowserChangeInput) { in.PermissionKind = "none" },
		"unclear without a ref":   func(in *RecordBrowserChangeInput) { in.PermissionKind, in.PermissionRef = "unclear", "" },
		"future":                  func(in *RecordBrowserChangeInput) { in.ChangedAt = "2030-01-02T13:00:00Z" },
		"time without a zone":     func(in *RecordBrowserChangeInput) { in.ChangedAt = "2030-01-02T11:00:00" },
		"no_change with a change": func(in *RecordBrowserChangeInput) { in.NoChange = true },
	}
	for name, edit := range cases {
		t.Run(name, func(t *testing.T) {
			store := &memoryBrowserStore{}
			in := validBrowserChange()
			edit(&in)
			_, err := browserService(store).RecordBrowserChange(context.Background(), in)
			var invalid *tool.InvalidInputError
			if !errors.As(agentFacingError(err), &invalid) || len(store.saved) != 0 {
				t.Fatalf("err = %v, saved %d; want a refusal the agent can read", err, len(store.saved))
			}
		})
	}
}

func TestRecordBrowserChangeAllowsAnHonestGapAndANoChangeRecord(t *testing.T) {
	t.Parallel()
	store := &memoryBrowserStore{}
	service := browserService(store)
	gap := validBrowserChange()
	gap.PermissionKind, gap.PermissionRef, gap.Note = "none", "", "Clicked the wrong button"
	dated := validBrowserChange()
	dated.Note = "Undone at 2030-01-01T10:20:30Z"
	unclear := validBrowserChange()
	unclear.PermissionKind, unclear.PermissionRef = "unclear", "bot_message:12345"
	bare := validBrowserChange()
	bare.PermissionKind, bare.PermissionRef = "schedule", "00000000-0000-4000-8000-000000000002 slack:C0EXAMPLE:1700000000.000100"
	for _, in := range []RecordBrowserChangeInput{gap, dated, {SessionID: browserTestSession, NoChange: true}, unclear, bare} {
		if _, err := service.RecordBrowserChange(context.Background(), in); err != nil {
			t.Fatalf("record %#v: %v", in, err)
		}
	}
	if len(store.saved) != 5 || !store.saved[2].NoChange {
		t.Fatalf("saved %#v", store.saved)
	}
}

// An agent whose id lookup came back empty needs to hear which ref is empty, and
// that a change with no permission is still recorded.
func TestRecordBrowserChangeNamesTheEmptyRefAndTheHonestWayOut(t *testing.T) {
	t.Parallel()
	in := validBrowserChange()
	in.PermissionRef = "gmail:00000000000000aa bot_message:"
	_, err := browserService(&memoryBrowserStore{}).RecordBrowserChange(context.Background(), in)
	for _, want := range []string{`"bot_message:"`, "permission_kind none"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("err = %v; want it to name %s", err, want)
		}
	}
}

func TestRecordBrowserChangeStoresNothingWithoutTheSecretCheck(t *testing.T) {
	t.Parallel()
	store := &memoryBrowserStore{}
	if _, err := NewService(store, Config{}).RecordBrowserChange(context.Background(), validBrowserChange()); err == nil || len(store.saved) != 0 {
		t.Fatalf("err = %v, saved %d; an unwired check must fail closed", err, len(store.saved))
	}
}

func TestPostgresRecordBrowserChangeAppendsOnceAndStaysOutOfTheMutationQueue(t *testing.T) {
	store := testStore(t)
	ctx := context.Background()
	service := browserService(store)
	count := func(relation, where string) (n int) {
		t.Helper()
		if err := queryRowContext(ctx, store.db, "SELECT count(*) FROM "+relation+" "+where).Scan(&n); err != nil {
			t.Fatalf("count: %v", err)
		}
		return n
	}
	in := validBrowserChange()
	in.SessionID = fmt.Sprintf("session-%d", time.Now().UnixNano())
	mine := "WHERE session_id = '" + in.SessionID + "'"
	mutations, requests := count("@upstream_mutations", ""), count("@upstream_mutation_requests", "")

	first, err := service.RecordBrowserChange(ctx, in)
	if err != nil || first.AlreadyRecorded {
		t.Fatalf("first = %#v, %v", first, err)
	}
	again, err := service.RecordBrowserChange(ctx, in)
	if err != nil || !again.AlreadyRecorded || again.ID != first.ID {
		t.Fatalf("retry = %#v, %v; want the first record", again, err)
	}
	for _, at := range []string{"2030-01-01T00:00:00Z", "2030-01-01T00:00:00Z", "2030-01-01T09:00:00Z"} {
		in.ChangedAt = at
		if _, err := service.RecordBrowserChange(ctx, in); err != nil {
			t.Fatalf("at %s: %v", at, err)
		}
	}
	if got := count("@upstream_mutation_browser_changes", mine); got != 3 {
		t.Fatalf("records = %d, want 3 (two repeats stored nothing)", got)
	}
	if count("@upstream_mutations", "") != mutations || count("@upstream_mutation_requests", "") != requests {
		t.Fatal("a browser record must never enter the tables the mutation worker claims from")
	}
	// The table refuses the wrong shape from any writer.
	for _, bad := range []string{
		"'https://portal.example.com', 'Saved', 'message', 'bot_message:1'",
		"'portal.example.com', 'Saved <b>', 'message', 'bot_message:1'",
		"'portal.example.com', 'Saved', 'approved', 'bot_message:1'",
		"'portal.example.com', 'Saved', 'message', ''",
	} {
		if _, err := execContext(ctx, store.db, `INSERT INTO @upstream_mutation_browser_changes
			(id, session_id, changed_at, site, action, permission_kind, permission_ref) VALUES ('bad', 'session-x', now(), `+bad+`)`); err == nil {
			t.Fatalf("the CHECK accepted %s", bad)
		}
	}
}
