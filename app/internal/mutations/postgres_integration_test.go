package mutations

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/warehouse"
)

// testStore opens a real Postgres when PDW_TEST_POSTGRES_URL points at a
// throwaway database, and skips otherwise. Every other test in this package
// runs against a fake store, so without this the store's SQL — the half of the
// mutation system that actually touches the warehouse — has no coverage at all.
func testStore(t *testing.T) *PostgresStore {
	t.Helper()
	url := strings.TrimSpace(os.Getenv("PDW_TEST_POSTGRES_URL"))
	if url == "" {
		t.Skip("PDW_TEST_POSTGRES_URL is not set")
	}
	store, err := NewPostgresStore(url, 30*time.Second)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if err := store.EnsureTables(context.Background()); err != nil {
		t.Fatalf("ensure tables: %v", err)
	}
	return store
}

// editAsRead edits a request as a reviewer who has just read it.
func editAsRead(store *PostgresStore, requestID, mutationID string, fields map[string]any) (Mutation, error) {
	request, err := store.GetRequest(context.Background(), requestID, MutationPage{Limit: 1})
	if err != nil {
		return Mutation{}, err
	}
	return store.EditMutation(context.Background(), requestID, mutationID, EditMutationInput{ExpectedRevision: request.Revision, Fields: fields}, "app:web")
}

// seedRequest makes every run's request unique. CreateRequest deduplicates by
// content hash, so a fixed title would silently reuse the previous run's row
// and make these tests pass or fail depending on how often they had been run.
func seedRequest(t *testing.T, store *PostgresStore, label string) Request {
	t.Helper()
	title := fmt.Sprintf("%s %s %d", t.Name(), label, time.Now().UnixNano())
	request, err := store.CreateRequest(context.Background(), CreateRequestInput{
		Title:       title,
		Reason:      "integration test",
		RequestedBy: "test",
		Mutations: []MutationInput{{
			Type:    GooglePeopleContactsOperation,
			Account: "zach@example.test",
			Operations: []map[string]any{{
				"op":            "delete_contact",
				"resource_name": "people/" + strings.ReplaceAll(title, " ", "-"),
				"etag":          "etag-" + title,
			}},
		}},
	})
	if err != nil {
		t.Fatalf("create request %q: %v", title, err)
	}
	return request
}

func setRequestStatus(t *testing.T, store *PostgresStore, id string, status string) {
	t.Helper()
	if _, err := execContext(context.Background(), store.db, `UPDATE @upstream_mutation_requests SET status = $2 WHERE id = $1`, id, status); err != nil {
		t.Fatalf("set status: %v", err)
	}
}

func TestSupersedeRequestPersistsTheLinkAndEvent(t *testing.T) {
	store := testStore(t)
	ctx := context.Background()
	old := seedRequest(t, store, "old request")
	replacement := seedRequest(t, store, "replacement request")
	setRequestStatus(t, store, old.ID, "failed_terminal")

	updated, err := store.SupersedeRequest(ctx, old.ID, replacement.ID, "web-ui")
	if err != nil {
		t.Fatalf("SupersedeRequest: %v", err)
	}
	if updated.SupersededBy != replacement.ID {
		t.Fatalf("SupersededBy = %q", updated.SupersededBy)
	}
	// The failure is history, not something to paper over.
	if updated.Status != "failed_terminal" {
		t.Fatalf("status = %q; superseding must not rewrite the outcome", updated.Status)
	}

	// It has to survive a fresh read, since the review UI re-reads on every page.
	reread, err := store.GetRequest(ctx, old.ID, AllMutations)
	if err != nil {
		t.Fatalf("GetRequest: %v", err)
	}
	if reread.SupersededBy != replacement.ID {
		t.Fatalf("reread SupersededBy = %q", reread.SupersededBy)
	}

	var eventCount int
	if err := queryRowContext(ctx, store.db, `
		SELECT count(*) FROM @upstream_mutation_request_events
		WHERE request_id = $1 AND event_type = 'superseded' AND event_json ->> 'superseded_by' = $2
	`, old.ID, replacement.ID).Scan(&eventCount); err != nil {
		t.Fatalf("count events: %v", err)
	}
	if eventCount != 1 {
		t.Fatalf("superseded event count = %d", eventCount)
	}
}

func TestSupersedeRequestRefusesALiveRequest(t *testing.T) {
	store := testStore(t)
	ctx := context.Background()
	pending := seedRequest(t, store, "pending request")
	replacement := seedRequest(t, store, "another replacement")

	if _, err := store.SupersedeRequest(ctx, pending.ID, replacement.ID, "web-ui"); err == nil {
		t.Fatal("superseded a pending request")
	} else if !strings.Contains(err.Error(), "pending_review") {
		t.Fatalf("error = %v", err)
	}
}

func TestSupersedeRequestRefusesAMissingReplacement(t *testing.T) {
	store := testStore(t)
	ctx := context.Background()
	old := seedRequest(t, store, "orphan request")
	setRequestStatus(t, store, old.ID, "failed_terminal")

	if _, err := store.SupersedeRequest(ctx, old.ID, "req_does_not_exist", "web-ui"); err == nil {
		t.Fatal("superseded by a request that does not exist")
	} else if !strings.Contains(err.Error(), "does not exist") {
		t.Fatalf("error = %v", err)
	}
}

// The contacts preview enrichment is the reason the failed request rendered a
// blank diff. It only works if the SQL against the synced contact card runs.
func TestCreateRequestFillsContactPreviewFromTheSyncedCard(t *testing.T) {
	store := testStore(t)
	ctx := context.Background()
	if _, err := store.db.ExecContext(ctx, "CREATE SCHEMA IF NOT EXISTS "+warehouse.QuoteIdent(warehouse.SchemaOf("contact_cards"))); err != nil {
		t.Skipf("cannot create the contacts schema in this database: %v", err)
	}
	if _, err := execContext(ctx, store.db, `
		CREATE TABLE IF NOT EXISTS @contact_cards (
			source text, account text, source_kind text, address_book_id text,
			card_id text, etag text, is_deleted int, raw_json jsonb
		)
	`); err != nil {
		t.Skipf("cannot create contact_cards in this database: %v", err)
	}
	if _, err := execContext(ctx, store.db, `DELETE FROM @contact_cards WHERE card_id = 'people/preview'`); err != nil {
		t.Fatalf("clear card: %v", err)
	}
	if _, err := execContext(ctx, store.db, `
		INSERT INTO @contact_cards (source, account, source_kind, address_book_id, card_id, etag, is_deleted, raw_json)
		VALUES ('google_people', 'zach@example.test', 'google_contacts', 'people/me', 'people/preview', 'etag-live', 0,
		        '{"names":[{"displayName":"Before Name"}]}'::jsonb)
	`); err != nil {
		t.Fatalf("insert card: %v", err)
	}

	request, err := store.CreateRequest(ctx, CreateRequestInput{
		Title:       "preview enrichment",
		Reason:      "integration test",
		RequestedBy: "test",
		Mutations: []MutationInput{{
			Type:    GooglePeopleContactsOperation,
			Account: "zach@example.test",
			Operations: []map[string]any{{
				"op":            "update_contact",
				"resource_name": "people/preview",
				"etag":          "etag-live",
				"person":        map[string]any{"names": []any{map[string]any{"displayName": "After Name"}}},
			}},
		}},
	})
	if err != nil {
		t.Fatalf("CreateRequest: %v", err)
	}
	if len(request.Mutations) != 1 {
		t.Fatalf("mutations = %d", len(request.Mutations))
	}
	previews := mapSliceFromAny(request.Mutations[0].Preview["operations"])
	if len(previews) != 1 {
		t.Fatalf("preview operations = %#v", request.Mutations[0].Preview["operations"])
	}
	before := mapFromAny(previews[0]["before"])
	if len(before) == 0 {
		t.Fatalf("preview has no before state: %#v", previews[0])
	}
	if previews[0]["etag_is_current"] != true {
		t.Fatalf("etag_is_current = %#v", previews[0]["etag_is_current"])
	}
}

func ensureCalendarEventsForReview(t *testing.T, store *PostgresStore) {
	t.Helper()
	ctx := t.Context()
	if _, err := store.db.ExecContext(ctx, "CREATE SCHEMA IF NOT EXISTS "+warehouse.QuoteIdent(warehouse.SchemaOf("calendar_events"))); err != nil {
		t.Skipf("cannot create the calendar schema in this database: %v", err)
	}
	if _, err := execContext(ctx, store.db, `
		CREATE TABLE IF NOT EXISTS @calendar_events (
			account text, calendar_id text, event_id text, recurring_event_id text DEFAULT '', status text, is_deleted bigint,
			summary text, description text, location text, creator_email text, organizer_email text,
			start_at timestamptz, end_at timestamptz, start_date text, end_date text, is_all_day bigint,
			html_link text, attendees_json text, reminders_json text, recurrence text[], event_type text,
			raw_json text, updated_at timestamptz, synced_at timestamptz, sync_version bigint DEFAULT 0,
			PRIMARY KEY (account, calendar_id, event_id)
		)
	`); err != nil {
		t.Skipf("cannot create calendar_events in this database: %v", err)
	}
}

func TestCalendarDeletionPrimaryAliases(t *testing.T) {
	store := testStore(t)
	ensureCalendarEventsForReview(t, store)
	ctx := t.Context()
	account := fmt.Sprintf("owner-%d@example.com", time.Now().UnixNano())
	other := "other-" + account
	if _, err := execContext(ctx, store.db, `
		INSERT INTO @calendar_events (account, calendar_id, event_id, summary, sync_version)
		VALUES ($1, $1, 'by-address', 'Stored by address', 1),
		       ($1, 'primary', 'by-key', 'Stored by key', 1),
		       ($1, upper($1), 'mixed', 'Mixed case', 1),
		       ($1, $2, 'by-key', 'Secondary calendar', 2),
		       ($2, 'primary', 'by-key', 'Other account', 3),
		       ($2, 'primary', 'absent', 'Other account only', 1),
		       ($1, $2, 'absent', 'Secondary only', 1)
	`, account, other); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct{ calendar, event, want string }{
		{"primary", "by-address", "Stored by address"},
		{account, "by-key", "Stored by key"},
		{strings.ToUpper(account), "by-key", "Stored by key"},
		{"primary", "mixed", "Mixed case"},
		{other, "by-key", "Secondary calendar"},
		{other, "by-address", ""},
		{account, "absent", ""},
		{"primary", "absent", ""},
	} {
		ms := []Mutation{{Operation: CalendarDeleteEventOperation, Account: account,
			Payload: map[string]any{"calendar_id": tc.calendar, "event_id": tc.event}}}
		store.hydrateCalendarDeletions(ctx, ms)
		got := mapFromAny(ms[0].Preview["calendar_copy"])
		wantState := "found"
		if tc.want == "" {
			wantState = "missing"
		}
		if got["state"] != wantState || stringFromAny(got["summary"]) != tc.want {
			t.Errorf("calendar %q event %q: got %v %q, want %s %q", tc.calendar, tc.event, got["state"], stringFromAny(got["summary"]), wantState, tc.want)
		}
	}
}

func TestCalendarDeletionPreviewOnRead(t *testing.T) {
	store := testStore(t)
	ctx := t.Context()
	ensureCalendarEventsForReview(t, store)
	account := fmt.Sprintf("calendar-%d@example.com", time.Now().UnixNano())
	const occurrence = "workshop_20320209T200000Z"
	changes := []MutationInput{}
	for _, id := range []string{occurrence, "missing", "past", "series"} {
		changes = append(changes, MutationInput{Type: CalendarDeleteEventOperation, Account: account, CalendarID: "primary", EventID: id})
	}
	r, err := store.CreateRequest(ctx, CreateRequestInput{Title: "Example changes", Reason: "test", RequestedBy: "test", Mutations: changes})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := execContext(ctx, store.db, `
		INSERT INTO @calendar_events (account, calendar_id, event_id, recurring_event_id, status, is_deleted,
			summary, raw_json, synced_at, sync_version)
		VALUES ($1, $1, $2, 'workshop', 'confirmed', 0, 'Example meeting',
			'{"start":{"dateTime":"2032-02-09T12:00:00","timeZone":"America/Los_Angeles"},"end":{"dateTime":"2032-02-09T13:00:00","timeZone":"America/Los_Angeles"},"attendees":[{"email":"guest@example.com"}],"description":"unrelated"}', now() - interval '8 minutes', 2),
			($1, 'primary', 'workshop', '', 'confirmed', 0, 'Master', '{}', now(), 1),
			($1, 'other', 'missing', '', 'confirmed', 0, 'Other calendar', '{}', now(), 1),
			($1, 'primary', 'past', '', 'cancelled', 1, '', '{}', now(), 1),
			($1, 'primary', 'series', '', 'confirmed', 0, 'Example series', '{"recurrence":["RRULE:FREQ=DAILY"],"start":{"date":"2032-04-05"}}', now(), 1)
	`, account, occurrence); err != nil {
		t.Fatal(err)
	}
	get := func() []Mutation {
		t.Helper()
		read, err := store.GetRequest(ctx, r.ID, AllMutations)
		if err != nil || len(read.Mutations) != len(changes) {
			t.Fatalf("read %d changes: %v", len(read.Mutations), err)
		}
		return read.Mutations
	}
	ms := get()
	for i, state := range []string{"found", "missing", "cancelled", "found"} {
		m := ms[i]
		copy := mapFromAny(m.Preview["calendar_copy"])
		if copy["state"] != state || !reflect.DeepEqual(m.Payload, r.Mutations[i].Payload) {
			t.Errorf("change %d: copy=%v payload=%v", i, copy, m.Payload)
		}
	}
	copy := mapFromAny(ms[0].Preview["calendar_copy"])
	if copy["summary"] != "Example meeting" || copy["occurrence"] != true || stringFromAny(copy["synced_at"]) == "" || copy["description"] != nil ||
		mapFromAny(copy["start"])["timeZone"] != "America/Los_Angeles" || mapFromAny(copy["end"])["dateTime"] != "2032-02-09T13:00:00" ||
		len(mapSliceFromAny(copy["attendees"])) != 1 {
		t.Errorf("occurrence details = %v", copy)
	}
	if mapFromAny(ms[3].Preview["calendar_copy"])["recurrence"] == nil {
		t.Error("series scope missing")
	}

	tx, err := store.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := execContext(ctx, tx, "LOCK TABLE @calendar_events IN ACCESS EXCLUSIVE MODE"); err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	blocked := get()
	if elapsed := time.Since(started); elapsed > 2*time.Second || mapFromAny(blocked[0].Preview["calendar_copy"])["state"] != "unavailable" {
		t.Errorf("locked source: %v after %v", blocked[0].Preview, elapsed)
	}
}

// Calendar availability is hydrated on every read rather than frozen at
// proposal time. That makes an already-pending request reflect a meeting that
// landed later, and it upgrades old requests that predate the day view.
func TestGetRequestHydratesCalendarCreateWithTheOwnersWholeDay(t *testing.T) {
	store := testStore(t)
	ctx := context.Background()
	ensureCalendarEventsForReview(t, store)
	account := fmt.Sprintf("calendar-preview-%d@example.test", time.Now().UnixNano())
	if _, err := execContext(ctx, store.db, `
		INSERT INTO @calendar_events (
			account, calendar_id, event_id, status, is_deleted, summary, description, location,
			creator_email, organizer_email, start_at, end_at, start_date, end_date, is_all_day,
			html_link, attendees_json, reminders_json, recurrence, event_type, raw_json, updated_at, synced_at
		) VALUES
			($1, 'primary', 'morning', 'confirmed', 0, 'Morning run', '', '', $1, $1,
			 '2026-09-19 11:30:00+00', '2026-09-19 12:15:00+00', '', '', 0, '', '[]', '{}', ARRAY[]::text[], 'default', '{}', now(), '2026-09-02 20:45:00+00'),
			($1, 'work', 'overlap', 'confirmed', 0, 'Breakfast with Ada', 'Planning over coffee', 'Example Square', 'ada@example.test', 'ada@example.test',
			 '2026-09-19 13:30:00+00', '2026-09-19 14:30:00+00', '', '', 0,
			 'https://calendar.google.com/calendar/event?eid=abc',
			 '[{"email":"zach@example.test","self":true,"responseStatus":"accepted"},{"email":"ada@example.test","displayName":"Ada Lovelace","organizer":true,"responseStatus":"accepted"}]',
			 '{"useDefault":true}', ARRAY[]::text[], 'default',
			 '{"transparency":"opaque","hangoutLink":"https://meet.google.com/abc-defg-hij"}', now(), '2026-09-02 20:46:00+00'),
			($1, 'primary', 'cancelled', 'cancelled', 1, 'Cancelled thing', '', '', $1, $1,
			 '2026-09-19 13:00:00+00', '2026-09-19 14:00:00+00', '', '', 0, '', '[]', '{}', ARRAY[]::text[], 'default', '{}', now(), now()),
			-- All-day start_at is normalized to UTC midnight. A timestamp-only
			-- overlap would wrongly pull this Sep 20 event into Sep 19 in New York.
			($1, 'primary', 'tomorrow-all-day', 'confirmed', 0, 'Tomorrow', '', '', $1, $1,
			 '2026-09-20 00:00:00+00', '2026-09-21 00:00:00+00', '2026-09-20', '2026-09-21', 1, '', '[]', '{}', ARRAY[]::text[], 'default', '{}', now(), now())
	`, account); err != nil {
		t.Fatalf("seed calendar: %v", err)
	}
	if _, err := execContext(ctx, store.db, `
		INSERT INTO @calendar_events (
			account, calendar_id, event_id, recurring_event_id, status, is_deleted, summary,
			description, location, creator_email, organizer_email,
			start_at, end_at, start_date, end_date, is_all_day, attendees_json,
			reminders_json, recurrence, event_type, raw_json, html_link, updated_at, synced_at
		) VALUES
			($1, 'primary', 'series', '', 'confirmed', 0, 'Weekly planning',
			 '', '', $1, $1, '2026-09-19 15:00:00+00', '2026-09-19 15:30:00+00', '', '', 0,
			 '[]', '{}', ARRAY['RRULE:FREQ=WEEKLY'], 'default', '{}', '', now(), now()),
			($1, 'primary', 'series_20260919', 'series', 'confirmed', 0, 'Weekly planning',
			 '', '', $1, $1, '2026-09-19 15:00:00+00', '2026-09-19 15:30:00+00', '', '', 0,
			 '[]', '{}', ARRAY[]::text[], 'default', '{}', '', now(), now())
	`, account); err != nil {
		t.Fatalf("seed recurring calendar event: %v", err)
	}

	created, err := store.CreateRequest(ctx, CreateRequestInput{
		Title: "Add chess", Reason: "integration test", RequestedBy: "test",
		Mutations: []MutationInput{{
			Type: CalendarCreateEventOperation, Account: account, CalendarID: "primary", SendUpdates: "all",
			Event: map[string]any{
				"summary": "Chess at Example Hall",
				"start":   map[string]any{"dateTime": "2026-09-19T09:00:00", "timeZone": "America/New_York"},
				"end":     map[string]any{"dateTime": "2026-09-19T11:00:00", "timeZone": "America/New_York"},
			},
		}},
	})
	if err != nil {
		t.Fatalf("CreateRequest: %v", err)
	}
	if len(created.Mutations) != 1 {
		t.Fatalf("mutations = %#v", created.Mutations)
	}
	day := mapFromAny(created.Mutations[0].Preview["calendar_day"])
	if len(day) == 0 {
		targets := calendarDayPreviewTargets(created.Mutations)
		_, loadErr := store.loadCalendarDayPreviewRows(ctx, targets)
		t.Fatalf("calendar day was not hydrated (targets=%#v, query error=%v)", targets, loadErr)
	}
	if day["proposed_start_at"] != "2026-09-19T09:00:00-04:00" {
		t.Fatalf("proposal time = %#v", day["proposed_start_at"])
	}
	events := mapSliceFromAny(day["events"])
	if len(events) != 3 {
		t.Fatalf("events = %#v", events)
	}
	if events[0]["event_id"] != "morning" || events[1]["event_id"] != "overlap" || events[2]["event_id"] != "series_20260919" {
		t.Fatalf("day order = %#v", events)
	}
	if mapSliceFromAny(events[1]["attendees"])[1]["displayName"] != "Ada Lovelace" {
		t.Fatalf("invite details = %#v", events[1]["attendees"])
	}
	if events[1]["conference_link"] != "https://meet.google.com/abc-defg-hij" {
		t.Fatalf("conference link = %#v", events[1]["conference_link"])
	}
}

// seedSlackPreviewSchema creates just enough of the Slack source layer for the
// preview queries to run: the columns they read, under the catalog's own
// schema names.
func seedSlackPreviewSchema(t *testing.T, store *PostgresStore) {
	t.Helper()
	ctx := context.Background()
	for _, logical := range []string{"slack_messages", "slack_conversations", "slack_account_identities", "slack_users", "slack_teams"} {
		if _, err := store.db.ExecContext(ctx, "CREATE SCHEMA IF NOT EXISTS "+warehouse.QuoteIdent(warehouse.SchemaOf(logical))); err != nil {
			t.Skipf("cannot create Slack schema in this database: %v", err)
		}
	}
	for _, statement := range []string{
		`CREATE TABLE IF NOT EXISTS @slack_conversations (
			account text, team_id text, conversation_id text, conversation_type text,
			name text, raw_json text, PRIMARY KEY (account, team_id, conversation_id)
		)`,
		`CREATE TABLE IF NOT EXISTS @slack_account_identities (
			account text, team_id text, user_id text, PRIMARY KEY (account, team_id)
		)`,
		`CREATE TABLE IF NOT EXISTS @slack_users (
			account text, team_id text, user_id text, display_name text, real_name text, name text,
			raw_json text,
			PRIMARY KEY (account, team_id, user_id)
		)`,
		`CREATE TABLE IF NOT EXISTS @slack_teams (
			account text, team_id text, team_name text, domain text,
			PRIMARY KEY (account, team_id)
		)`,
		`CREATE TABLE IF NOT EXISTS @slack_messages (
			account text, team_id text, conversation_id text, message_ts text,
			message_datetime timestamptz, thread_ts text, parent_message_ts text,
			user_id text, bot_id text, username text, text text,
			is_thread_parent bigint, is_thread_reply bigint, reply_count bigint, is_deleted bigint,
			PRIMARY KEY (account, team_id, conversation_id, message_ts)
		)`,
	} {
		if _, err := execContext(ctx, store.db, statement); err != nil {
			t.Skipf("cannot create Slack source table in this database: %v", err)
		}
	}
}

func TestCreateRequestFillsSlackMarkReadPreviewWithConversationContext(t *testing.T) {
	store := testStore(t)
	ctx := context.Background()
	seedSlackPreviewSchema(t, store)

	account := fmt.Sprintf("slack-preview-%d", time.Now().UnixNano())
	for _, statement := range []string{
		`INSERT INTO @slack_account_identities (account, team_id, user_id) VALUES ($1, 'T1', 'U-ME')`,
		`INSERT INTO @slack_users (account, team_id, user_id, display_name, real_name, name, raw_json)
		 VALUES ($1, 'T1', 'U-ME', 'Zach', 'Zach Lata', 'zach', '{}'),
		        ($1, 'T1', 'U-MARCUS', 'Marcus', 'Marcus', 'marcus', '{"profile":{"image_192":"https://avatars.example.test/marcus_192.png"}}')`,
		`INSERT INTO @slack_teams (account, team_id, team_name, domain) VALUES ($1, 'T1', 'Example', 'example')`,
		`INSERT INTO @slack_conversations (account, team_id, conversation_id, conversation_type, name, raw_json)
		 VALUES ($1, 'T1', 'D1', 'im', '', '{"user":"U-MARCUS","last_read":"1593473500.000100","unread_count_display":2}')`,
		`INSERT INTO @slack_messages (
			account, team_id, conversation_id, message_ts, message_datetime, thread_ts,
			parent_message_ts, user_id, bot_id, username, text,
			is_thread_parent, is_thread_reply, reply_count, is_deleted
		 ) VALUES
			($1, 'T1', 'D1', '1593473500.000100', '2026-08-29 14:00:00+00', '1593473500.000100', '', 'U-ME', '', '', 'Did you see this?', 0, 0, 0, 0),
			($1, 'T1', 'D1', '1593473566.000200', '2026-08-29 14:01:00+00', '1593473566.000200', '', 'U-MARCUS', '', '', 'Yep — all handled.', 0, 0, 0, 0),
			($1, 'T1', 'D1', '1593473600.000300', '2026-08-29 14:02:00+00', '1593473600.000300', '', 'U-MARCUS', '', '', 'One more thing.', 0, 0, 0, 0)`,
	} {
		if _, err := execContext(ctx, store.db, statement, account); err != nil {
			t.Fatalf("seed Slack context: %v", err)
		}
	}

	request, err := store.CreateRequest(ctx, CreateRequestInput{
		Title: "Mark Marcus read", Reason: "integration test", RequestedBy: "test",
		Mutations: []MutationInput{{
			Type: SlackMarkConversationReadOperation, Account: account,
			ConversationID: "D1", MessageTS: "1593473566.000200",
		}},
	})
	if err != nil {
		t.Fatalf("CreateRequest: %v", err)
	}
	preview := mapFromAny(request.Mutations[0].Preview["slack_read"])
	if preview["conversation_name"] != "Marcus" || preview["current_unread_count"] != float64(2) {
		t.Fatalf("Slack conversation preview = %#v", preview)
	}
	messages := mapSliceFromAny(preview["messages"])
	if len(messages) != 3 || messages[1]["is_target"] != true || messages[1]["actor_name"] != "Marcus" {
		t.Fatalf("Slack context messages = %#v", messages)
	}
	// Every message carries the face and the link that let a reviewer answer
	// it in Slack instead of approving it unread.
	if messages[1]["avatar_url"] != "https://avatars.example.test/marcus_192.png" {
		t.Fatalf("target avatar = %#v", messages[1]["avatar_url"])
	}
	target := previewLinkURL(messages[1]["open"])
	if target != "https://example.slack.com/archives/D1/p1593473566000200" {
		t.Fatalf("target permalink = %q", target)
	}
	if previewLinkURL(preview["open"]) != target {
		t.Fatalf("conversation link = %#v", preview["open"])
	}
	if preview["avatar_url"] != "https://avatars.example.test/marcus_192.png" {
		t.Fatalf("conversation avatar = %#v", preview["avatar_url"])
	}
}

// A batch is snapshotted, proposed and reviewed minutes apart, and a bot's
// auto-post deleted in between is still where the read boundary lands. The
// reviewer sees the live messages around it and that the target is gone,
// rather than a bare row with no context.
func TestSlackMarkReadPreviewShowsATargetDeletedSinceTheSnapshot(t *testing.T) {
	store := testStore(t)
	ctx := context.Background()
	seedSlackPreviewSchema(t, store)

	account := fmt.Sprintf("slack-preview-deleted-%d", time.Now().UnixNano())
	for _, statement := range []string{
		`INSERT INTO @slack_teams (account, team_id, team_name, domain) VALUES ($1, 'T1', 'Example', 'example')`,
		`INSERT INTO @slack_conversations (account, team_id, conversation_id, conversation_type, name, raw_json)
		 VALUES ($1, 'T1', 'C1', 'channel', 'help', '{"last_read":"1593473500.000100"}')`,
		`INSERT INTO @slack_messages (
			account, team_id, conversation_id, message_ts, message_datetime, thread_ts,
			parent_message_ts, user_id, bot_id, username, text,
			is_thread_parent, is_thread_reply, reply_count, is_deleted
		 ) VALUES
			($1, 'T1', 'C1', '1593473500.000100', '2026-08-29 14:00:00+00', '1593473500.000100', '', 'U-A', '', '', 'A question', 0, 0, 0, 0),
			($1, 'T1', 'C1', '1593473566.000200', '2026-08-29 14:01:00+00', '1593473566.000200', '', '', '', '', '', 0, 0, 0, 1)`,
	} {
		if _, err := execContext(ctx, store.db, statement, account); err != nil {
			t.Fatalf("seed Slack context: %v", err)
		}
	}

	request, err := store.CreateRequest(ctx, CreateRequestInput{
		Title: "Mark help read", Reason: "integration test", RequestedBy: "test",
		Mutations: []MutationInput{{
			Type: SlackMarkConversationReadOperation, Account: account,
			ConversationID: "C1", MessageTS: "1593473566.000200",
		}},
	})
	if err != nil {
		t.Fatalf("CreateRequest: %v", err)
	}
	preview := mapFromAny(request.Mutations[0].Preview["slack_read"])
	if preview["conversation_name"] != "help" || preview["target_deleted"] != true {
		t.Fatalf("Slack preview for a deleted target = %#v", preview)
	}
	messages := mapSliceFromAny(preview["messages"])
	if len(messages) != 1 || messages[0]["text"] != "A question" || messages[0]["position"] != "before" {
		t.Fatalf("Slack context around a deleted target = %#v", messages)
	}
}

// A request proposed before links and faces existed has to get them on read:
// the Slack conversation context is snapshotted at proposal time and never
// re-read, so a batch already sitting in the queue would otherwise show
// neither, forever. This is the case that reached production.
func TestGetRequestHydratesAnOlderSlackSnapshotWithLinksAndFaces(t *testing.T) {
	store := testStore(t)
	ctx := context.Background()
	seedSlackPreviewSchema(t, store)

	account := fmt.Sprintf("slack-hydrate-%d", time.Now().UnixNano())
	for _, statement := range []string{
		`INSERT INTO @slack_account_identities (account, team_id, user_id) VALUES ($1, 'T1', 'U-ME')`,
		`INSERT INTO @slack_users (account, team_id, user_id, display_name, real_name, name, raw_json)
		 VALUES ($1, 'T1', 'U-MARCUS', 'Marcus', 'Marcus', 'marcus', '{"profile":{"image_192":"https://avatars.example.test/marcus_192.png"}}')`,
		`INSERT INTO @slack_teams (account, team_id, team_name, domain) VALUES ($1, 'T1', 'Example', 'example')`,
		`INSERT INTO @slack_conversations (account, team_id, conversation_id, conversation_type, name, raw_json)
		 VALUES ($1, 'T1', 'D1', 'im', '', '{"user":"U-MARCUS"}')`,
		`INSERT INTO @slack_messages (
			account, team_id, conversation_id, message_ts, message_datetime, thread_ts,
			parent_message_ts, user_id, bot_id, username, text,
			is_thread_parent, is_thread_reply, reply_count, is_deleted
		 ) VALUES ($1, 'T1', 'D1', '1593473566.000200', '2026-08-29 14:01:00+00', '1593473566.000200', '', 'U-MARCUS', '', '', 'All handled.', 0, 0, 0, 0)`,
	} {
		if _, err := execContext(ctx, store.db, statement, account); err != nil {
			t.Fatalf("seed Slack context: %v", err)
		}
	}

	created, err := store.CreateRequest(ctx, CreateRequestInput{
		Title: "Mark it read", Reason: "integration test", RequestedBy: "test",
		Mutations: []MutationInput{{
			Type: SlackMarkConversationReadOperation, Account: account,
			ConversationID: "D1", MessageTS: "1593473566.000200",
		}},
	})
	if err != nil {
		t.Fatalf("CreateRequest: %v", err)
	}

	// Roll the stored preview back to the shape a request proposed before
	// this feature carries: context, but no link, face or workspace domain.
	if _, err := execContext(ctx, store.db, `
		UPDATE @upstream_mutations
		   SET preview_json = preview_json #- '{slack_read,open}' #- '{slack_read,avatar_url}'
		                        #- '{slack_read,team_domain}' #- '{slack_read,messages,0,open}'
		                        #- '{slack_read,messages,0,avatar_url}'
		 WHERE request_id = $1`, created.ID); err != nil {
		t.Fatalf("age the stored preview: %v", err)
	}

	got, err := store.GetRequest(ctx, created.ID, AllMutations)
	if err != nil {
		t.Fatalf("GetRequest: %v", err)
	}
	slackRead := mapFromAny(got.Mutations[0].Preview["slack_read"])
	if slackRead["team_domain"] != "example" {
		t.Fatalf("team_domain = %#v", slackRead["team_domain"])
	}
	want := "https://example.slack.com/archives/D1/p1593473566000200"
	if url := previewLinkURL(slackRead["open"]); url != want {
		t.Fatalf("conversation link = %q, want %q", url, want)
	}
	messages := mapSliceFromAny(slackRead["messages"])
	if len(messages) != 1 {
		t.Fatalf("messages = %#v", messages)
	}
	if url := previewLinkURL(messages[0]["open"]); url != want {
		t.Fatalf("message link = %q, want %q", url, want)
	}
	if messages[0]["avatar_url"] != "https://avatars.example.test/marcus_192.png" {
		t.Fatalf("message avatar = %#v", messages[0]["avatar_url"])
	}
	if slackRead["avatar_url"] != "https://avatars.example.test/marcus_192.png" {
		t.Fatalf("row avatar = %#v", slackRead["avatar_url"])
	}
}

// The threaded branch is a different query with its own column list, and a
// reply's permalink is the one that has to name its thread — without it Slack
// opens the channel at the parent and the reply is nowhere on screen.
func TestSlackMarkReadPreviewLinksAReplyToItsThread(t *testing.T) {
	store := testStore(t)
	ctx := context.Background()
	seedSlackPreviewSchema(t, store)

	account := fmt.Sprintf("slack-thread-%d", time.Now().UnixNano())
	for _, statement := range []string{
		`INSERT INTO @slack_account_identities (account, team_id, user_id) VALUES ($1, 'T1', 'U-ME')`,
		`INSERT INTO @slack_users (account, team_id, user_id, display_name, real_name, name, raw_json)
		 VALUES ($1, 'T1', 'U-MARCUS', 'Marcus', 'Marcus', 'marcus', '{"profile":{"image_72":"https://avatars.example.test/marcus_72.png"}}')`,
		`INSERT INTO @slack_teams (account, team_id, team_name, domain) VALUES ($1, 'T1', 'Example', 'example')`,
		`INSERT INTO @slack_conversations (account, team_id, conversation_id, conversation_type, name, raw_json)
		 VALUES ($1, 'T1', 'C1', 'public_channel', 'general', '{"last_read":"1593473500.000100","unread_count_display":1}')`,
		`INSERT INTO @slack_messages (
			account, team_id, conversation_id, message_ts, message_datetime, thread_ts,
			parent_message_ts, user_id, bot_id, username, text,
			is_thread_parent, is_thread_reply, reply_count, is_deleted
		 ) VALUES
			($1, 'T1', 'C1', '1593473500.000100', '2026-08-29 14:00:00+00', '1593473500.000100', '', 'U-ME', '', '', 'Kicking this off.', 1, 0, 1, 0),
			($1, 'T1', 'C1', '1593473566.000200', '2026-08-29 14:01:00+00', '1593473500.000100', '1593473500.000100', 'U-MARCUS', '', '', 'On it.', 0, 1, 0, 0)`,
	} {
		if _, err := execContext(ctx, store.db, statement, account); err != nil {
			t.Fatalf("seed Slack thread: %v", err)
		}
	}

	request, err := store.CreateRequest(ctx, CreateRequestInput{
		Title: "Mark the reply read", Reason: "integration test", RequestedBy: "test",
		Mutations: []MutationInput{{
			Type: SlackMarkConversationReadOperation, Account: account,
			ConversationID: "C1", MessageTS: "1593473566.000200",
		}},
	})
	if err != nil {
		t.Fatalf("CreateRequest: %v", err)
	}
	preview := mapFromAny(request.Mutations[0].Preview["slack_read"])
	if preview["context_kind"] != "thread" {
		t.Fatalf("context_kind = %#v", preview["context_kind"])
	}
	messages := mapSliceFromAny(preview["messages"])
	if len(messages) != 2 {
		t.Fatalf("thread messages = %#v", messages)
	}
	reply := messages[1]
	if reply["is_target"] != true || reply["avatar_url"] != "https://avatars.example.test/marcus_72.png" {
		t.Fatalf("reply = %#v", reply)
	}
	want := "https://example.slack.com/archives/C1/p1593473566000200?thread_ts=1593473500.000100&cid=C1"
	if got := previewLinkURL(reply["open"]); got != want {
		t.Fatalf("reply permalink = %q, want %q", got, want)
	}
}

func TestGetRequestReadsOnePageOfMutationsAndCountsTheWhole(t *testing.T) {
	store := testStore(t)
	ctx := context.Background()
	title := fmt.Sprintf("%s %d", t.Name(), time.Now().UnixNano())
	operations := []map[string]any{}
	for i := 0; i < 5; i++ {
		operations = append(operations, map[string]any{
			"op":            "delete_contact",
			"resource_name": fmt.Sprintf("people/%s-%d", strings.ReplaceAll(title, " ", "-"), i),
			"etag":          fmt.Sprintf("etag-%d", i),
		})
	}
	created, err := store.CreateRequest(ctx, CreateRequestInput{
		Title: title, Reason: "integration test", RequestedBy: "test",
		Context: map[string]any{"source": "test"},
		Mutations: []MutationInput{{
			Type: GooglePeopleContactsOperation, Account: "zach@example.test", Operations: operations,
		}},
	})
	if err != nil {
		t.Fatalf("create request: %v", err)
	}
	if len(created.Mutations) != 5 {
		t.Fatalf("a proposal reads back every mutation, got %d", len(created.Mutations))
	}
	if _, err := store.RemoveMutation(ctx, created.ID, created.Mutations[0].ID, 0, "web-ui"); err != nil {
		t.Fatalf("remove mutation: %v", err)
	}

	page, err := store.GetRequest(ctx, created.ID, MutationPage{Offset: 2, Limit: 2})
	if err != nil {
		t.Fatalf("get page: %v", err)
	}
	if len(page.Mutations) != 2 || page.Mutations[0].ID != created.Mutations[2].ID || page.Mutations[1].ID != created.Mutations[3].ID {
		t.Fatalf("page = %+v, want mutations 2 and 3 in request order", page.Mutations)
	}
	if page.MutationCount != 5 || page.PendingMutationCount != 4 {
		t.Fatalf("counts must cover the whole request: total %d pending %d", page.MutationCount, page.PendingMutationCount)
	}
	if page.Context["source"] != "test" {
		t.Fatalf("the request carries its context: %#v", page.Context)
	}
	for _, mutation := range page.Mutations {
		if _, has := mutation.Preview["context"]; has {
			t.Fatalf("mutation preview repeats the request context: %#v", mutation.Preview)
		}
	}

	approved, err := store.ApproveRequest(ctx, created.ID, "web-ui")
	if err != nil {
		t.Fatalf("approve: %v", err)
	}
	if approved.Status != "approved" || approved.PendingMutationCount != 0 || approved.Mutations != nil {
		t.Fatalf("approve answers with the header alone: status %q pending %d mutations %d", approved.Status, approved.PendingMutationCount, len(approved.Mutations))
	}
}

// A thread kept in the inbox is one tap on the phone, so taking it back must be
// one tap too: restore puts a mutation removed during review back into the
// request it was dropped from, and only that kind of drop.
func TestRestoreMutationUndoesARemovalDuringReview(t *testing.T) {
	store := testStore(t)
	ctx := context.Background()
	title := fmt.Sprintf("%s %d", t.Name(), time.Now().UnixNano())
	operations := []map[string]any{}
	for i := 0; i < 3; i++ {
		operations = append(operations, map[string]any{
			"op":            "delete_contact",
			"resource_name": fmt.Sprintf("people/%s-%d", strings.ReplaceAll(title, " ", "-"), i),
			"etag":          fmt.Sprintf("etag-%d", i),
		})
	}
	created, err := store.CreateRequest(ctx, CreateRequestInput{
		Title: title, Reason: "integration test", RequestedBy: "test",
		Mutations: []MutationInput{{Type: GooglePeopleContactsOperation, Account: "zach@example.test", Operations: operations}},
	})
	if err != nil {
		t.Fatalf("create request: %v", err)
	}
	target := created.Mutations[1].ID

	if _, err := store.RestoreMutation(ctx, created.ID, target, 0, "app:test"); err == nil {
		t.Fatal("a mutation that was never removed has nothing to restore")
	}
	if _, err := store.RemoveMutation(ctx, created.ID, target, 0, "app:test"); err != nil {
		t.Fatalf("remove: %v", err)
	}
	restored, err := store.RestoreMutation(ctx, created.ID, target, 0, "app:test")
	if err != nil {
		t.Fatalf("restore: %v", err)
	}
	if restored.Status != "pending_review" || restored.Error != "" {
		t.Fatalf("restored mutation = status %q error %q, want pending_review and no error", restored.Status, restored.Error)
	}
	page, err := store.GetRequest(ctx, created.ID, MutationPage{Limit: 10})
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if page.PendingMutationCount != 3 {
		t.Fatalf("pending count after restore = %d, want 3", page.PendingMutationCount)
	}
	if page.Revision <= created.Revision+1 {
		t.Fatalf("remove and restore each move the revision: %d -> %d", created.Revision, page.Revision)
	}

	if _, err := store.RemoveMutation(ctx, created.ID, target, 0, "app:test"); err != nil {
		t.Fatalf("remove again: %v", err)
	}
	if _, err := store.RejectRequest(ctx, created.ID, "app:test", ""); err != nil {
		t.Fatalf("reject: %v", err)
	}
	if _, err := store.RestoreMutation(ctx, created.ID, target, 0, "app:test"); err == nil {
		t.Fatal("a decided request cannot take a mutation back")
	}
}

func TestCreateRequestSkipsQuotedSignatureInNewestSentMessageAndFallsBack(t *testing.T) {
	store := testStore(t)
	ctx := context.Background()
	if _, err := store.db.ExecContext(ctx, "CREATE SCHEMA IF NOT EXISTS "+warehouse.QuoteIdent(warehouse.SchemaOf("gmail_messages"))); err != nil {
		t.Skipf("cannot create gmail schema in this database: %v", err)
	}
	if _, err := execContext(ctx, store.db, `
		CREATE TABLE IF NOT EXISTS @gmail_messages (
			account text, message_id text, thread_id text, internal_date timestamptz,
			label_ids text[], is_deleted bigint, body_html text, body_text text,
			from_address text, rfc822_message_id text, references_header text, in_reply_to_header text,
			PRIMARY KEY (account, message_id)
		)
	`); err != nil {
		t.Skipf("cannot create gmail_messages in this database: %v", err)
	}

	account := fmt.Sprintf("sig-fallback-%d@example.test", time.Now().UnixNano())
	ownSigHTML := `<div dir="ltr" class="gmail_signature"><div>--<br>Zach Latta<br><a href="https://hackclub.com">Hack Club</a></div></div>`
	otherSigHTML := `<div dir="ltr" class="gmail_signature"><div>--<br>Quoted Sender</div></div>`

	olderHTML := `<div dir="ltr"><div>Earlier reply</div><div><br></div>` + ownSigHTML + `</div>`
	newestQuotedOnlyHTML := `<div dir="ltr"><div>Quick reply without my own sig</div><br><div class="gmail_quote"><blockquote class="gmail_quote"><div>Question</div>` + otherSigHTML + `</blockquote></div></div>`

	if _, err := execContext(ctx, store.db, `
		INSERT INTO @gmail_messages (account, message_id, thread_id, internal_date, label_ids, is_deleted, body_html, body_text)
		VALUES
			($1, 'msg-older', 'thread-1', '2026-09-24 18:00:00+00', ARRAY['SENT'], 0, $2, 'Earlier reply'),
			($1, 'msg-newest-quoted', 'thread-2', '2026-09-24 21:00:00+00', ARRAY['SENT'], 0, $3, 'Quick reply')
	`, account, olderHTML, newestQuotedOnlyHTML); err != nil {
		t.Fatalf("seed gmail_messages: %v", err)
	}

	created, err := store.CreateRequest(ctx, CreateRequestInput{
		Title:       "Send with fallback signature",
		Reason:      "integration test",
		RequestedBy: "test",
		Mutations: []MutationInput{{
			Type:         GmailSendEmailOperation,
			Account:      account,
			DeliveryMode: "send",
			Message: map[string]any{
				"to":        []string{"recipient@example.test"},
				"subject":   "Hello",
				"body_text": "Checking in.",
			},
		}},
	})
	if err != nil {
		t.Fatalf("CreateRequest: %v", err)
	}
	if len(created.Mutations) != 1 {
		t.Fatalf("mutations = %d", len(created.Mutations))
	}
	message := mapFromAny(created.Mutations[0].Payload["message"])
	bodyHTML := stringFromAny(message["body_html"])
	if !strings.Contains(bodyHTML, ownSigHTML) {
		t.Fatalf("body_html did not include fallback signature: %q", bodyHTML)
	}
	if strings.Contains(bodyHTML, "Quoted Sender") {
		t.Fatalf("body_html leaked quoted sender signature: %q", bodyHTML)
	}
	bodyText := stringFromAny(message["body_text"])
	if bodyText != "Checking in.\n\n--\nZach Latta\nHack Club\n" {
		t.Fatalf("body_text = %q", bodyText)
	}
}

// seedCleanContactPointsFixture exposes a test-scoped view at
// @clean_contact_points (which is a view in the real warehouse catalog, never
// a table) backed by a per-test table, and drops both in t.Cleanup so the
// shared test database is never left with a table masking the mart view. The
// view is created plainly, never replaced, so a database that already has one
// fails the test here and keeps it: only the view this call created is dropped.
func seedCleanContactPointsFixture(t *testing.T, store *PostgresStore, suffix int64) string {
	t.Helper()
	ctx := context.Background()
	schema := warehouse.QuoteIdent(warehouse.SchemaOf("clean_contact_points"))
	if _, err := store.db.ExecContext(ctx, "CREATE SCHEMA IF NOT EXISTS "+schema); err != nil {
		t.Fatalf("cannot create contacts schema in this database: %v", err)
	}
	backingTable := schema + "." + warehouse.QuoteIdent(fmt.Sprintf("test_contact_points_%d", suffix))
	if _, err := store.db.ExecContext(ctx, fmt.Sprintf(`
		CREATE TABLE %s (
			point_type text,
			normalized_value text,
			display_name text,
			source_updated_at timestamptz
		)
	`, backingTable)); err != nil {
		t.Fatalf("cannot create backing contact_points table in this database: %v", err)
	}
	t.Cleanup(func() {
		_, _ = store.db.ExecContext(context.Background(), "DROP TABLE IF EXISTS "+backingTable)
	})
	if _, err := execContext(ctx, store.db, fmt.Sprintf(`
		CREATE VIEW @clean_contact_points AS
		SELECT point_type, normalized_value, display_name, source_updated_at
		FROM %s
	`, backingTable)); err != nil {
		t.Fatalf("cannot create clean_contact_points view in this database: %v", err)
	}
	t.Cleanup(func() {
		_, _ = execContext(context.Background(), store.db, `DROP VIEW IF EXISTS @clean_contact_points`)
	})
	return backingTable
}

func TestCreateRequestAndUpdateEmailResolveDisplayNames(t *testing.T) {
	store := testStore(t)
	ctx := context.Background()
	suffix := time.Now().UnixNano()
	contactPointsTable := seedCleanContactPointsFixture(t, store, suffix)
	if _, err := store.db.ExecContext(ctx, "CREATE SCHEMA IF NOT EXISTS "+warehouse.QuoteIdent(warehouse.SchemaOf("gmail_messages"))); err != nil {
		t.Fatalf("cannot create gmail schema in this database: %v", err)
	}
	if _, err := execContext(ctx, store.db, `
		CREATE TABLE IF NOT EXISTS @gmail_messages (
			account text, message_id text, thread_id text, internal_date timestamptz,
			label_ids text[], is_deleted bigint, body_html text, body_text text,
			from_address text, payload_json text, rfc822_message_id text, references_header text, in_reply_to_header text,
			PRIMARY KEY (account, message_id)
		)
	`); err != nil {
		t.Fatalf("cannot create gmail_messages in this database: %v", err)
	}
	_, _ = execContext(ctx, store.db, `ALTER TABLE @gmail_messages ADD COLUMN IF NOT EXISTS payload_json text`)

	sender := fmt.Sprintf("sender-%d@example.test", suffix)
	contactOnly := fmt.Sprintf("contact-%d@example.test", suffix)
	bothSources := fmt.Sprintf("both-%d@example.test", suffix)
	gmailOnly := fmt.Sprintf("gmail-%d@example.test", suffix)
	addedLater := fmt.Sprintf("later-%d@example.test", suffix)
	unknown := fmt.Sprintf("unknown-%d@example.test", suffix)
	t.Cleanup(func() {
		_, _ = execContext(context.Background(), store.db, `DELETE FROM @gmail_messages WHERE account = $1`, sender)
	})

	if _, err := store.db.ExecContext(ctx, fmt.Sprintf(`
		INSERT INTO %s (point_type, normalized_value, display_name, source_updated_at)
		VALUES
			('email', $1, 'Ada Example', '2026-10-01 00:00:00+00'),
			('email', $2, 'Contact Person', '2026-10-02 00:00:00+00'),
			('email', $3, 'Preferred Contact', '2026-10-03 00:00:00+00'),
			('email', $4, 'Later, Person', '2026-10-04 00:00:00+00')
	`, contactPointsTable), sender, contactOnly, bothSources, addedLater); err != nil {
		t.Fatalf("seed clean_contact_points: %v", err)
	}
	if _, err := execContext(ctx, store.db, `
		INSERT INTO @gmail_messages (account, message_id, thread_id, internal_date, label_ids, is_deleted, from_address, payload_json)
		VALUES
			($1, $2, 't-1', '2026-10-05 00:00:00+00', ARRAY['INBOX'], 0, $3, $4),
			($1, $5, 't-2', '2026-10-06 00:00:00+00', ARRAY['INBOX'], 0, $6, $7)
	`,
		sender,
		fmt.Sprintf("msg-both-%d", suffix), bothSources, fmt.Sprintf(`{"headers":[{"name":"From","value":"Stale Bot <%s>"}]}`, bothSources),
		fmt.Sprintf("msg-gmail-%d", suffix), gmailOnly, fmt.Sprintf(`{"headers":[{"name":"From","value":"Gmail Person <%s>"}]}`, gmailOnly),
	); err != nil {
		t.Fatalf("seed gmail_messages: %v", err)
	}

	created, err := store.CreateRequest(ctx, CreateRequestInput{
		Title:       "Send with resolved names",
		Reason:      "integration test",
		RequestedBy: "test",
		Mutations: []MutationInput{{
			Type:         GmailSendEmailOperation,
			Account:      sender,
			DeliveryMode: "send",
			Message: map[string]any{
				"to":        []string{contactOnly, "Explicit Name <" + gmailOnly + ">"},
				"cc":        []string{bothSources, gmailOnly, unknown},
				"subject":   "Hello",
				"body_text": "Checking in.",
			},
		}},
	})
	if err != nil {
		t.Fatalf("CreateRequest: %v", err)
	}
	msg := mapFromAny(created.Mutations[0].Payload["message"])
	if got := stringFromAny(msg["from"]); got != "Ada Example <"+sender+">" {
		t.Fatalf("from = %q", got)
	}
	wantTo := []string{"Contact Person <" + contactOnly + ">", "Explicit Name <" + gmailOnly + ">"}
	if !reflect.DeepEqual(stringSliceFromAny(msg["to"]), wantTo) {
		t.Fatalf("to = %#v, want %#v", msg["to"], wantTo)
	}
	wantCC := []string{"Preferred Contact <" + bothSources + ">", "Gmail Person <" + gmailOnly + ">", unknown}
	if !reflect.DeepEqual(stringSliceFromAny(msg["cc"]), wantCC) {
		t.Fatalf("cc = %#v, want %#v", msg["cc"], wantCC)
	}

	updated, err := editAsRead(store, created.ID, created.Mutations[0].ID, map[string]any{
		"message.to": []string{"Edited Name <" + contactOnly + ">"},
		"message.cc": []string{addedLater},
	})
	if err != nil {
		t.Fatalf("EditMutation: %v", err)
	}
	updatedMsg := mapFromAny(updated.Payload["message"])
	if got := stringFromAny(updatedMsg["from"]); got != "Ada Example <"+sender+">" {
		t.Fatalf("updated from = %q", got)
	}
	if got := stringSliceFromAny(updatedMsg["to"]); !reflect.DeepEqual(got, []string{"Edited Name <" + contactOnly + ">"}) {
		t.Fatalf("updated to = %#v", got)
	}
	if got := stringSliceFromAny(updatedMsg["cc"]); !reflect.DeepEqual(got, []string{`"Later, Person" <` + addedLater + ">"}) {
		t.Fatalf("updated cc = %#v", got)
	}
}

func TestCreateRequestHandlesGroupSharedSendersAndConflictingContacts(t *testing.T) {
	store := testStore(t)
	ctx := context.Background()
	suffix := time.Now().UnixNano()
	contactPointsTable := seedCleanContactPointsFixture(t, store, suffix)
	if _, err := store.db.ExecContext(ctx, "CREATE SCHEMA IF NOT EXISTS "+warehouse.QuoteIdent(warehouse.SchemaOf("gmail_messages"))); err != nil {
		t.Fatalf("cannot create gmail schema in this database: %v", err)
	}
	if _, err := execContext(ctx, store.db, `
		CREATE TABLE IF NOT EXISTS @gmail_messages (
			account text, message_id text, thread_id text, internal_date timestamptz,
			label_ids text[], is_deleted bigint, body_html text, body_text text,
			from_address text, payload_json text, rfc822_message_id text, references_header text, in_reply_to_header text,
			PRIMARY KEY (account, message_id)
		)
	`); err != nil {
		t.Fatalf("cannot create gmail_messages in this database: %v", err)
	}
	_, _ = execContext(ctx, store.db, `ALTER TABLE @gmail_messages ADD COLUMN IF NOT EXISTS payload_json text`)

	sender := fmt.Sprintf("sender-edge-%d@example.test", suffix)
	groupAddr := fmt.Sprintf("support-group-%d@example.test", suffix)
	sharedAddr := fmt.Sprintf("notifications-%d@example.test", suffix)
	conflictFallback := fmt.Sprintf("conflict-fb-%d@example.test", suffix)
	conflictBare := fmt.Sprintf("conflict-bare-%d@example.test", suffix)
	t.Cleanup(func() {
		_, _ = execContext(context.Background(), store.db, `DELETE FROM @gmail_messages WHERE account = $1`, sender)
	})

	if _, err := store.db.ExecContext(ctx, fmt.Sprintf(`
		INSERT INTO %s (point_type, normalized_value, display_name, source_updated_at)
		VALUES
			('email', $1, 'Ada Example', '2026-10-01 00:00:00+00'),
			('email', $2, 'Old Card Name', '2026-10-05 00:00:02+00'),
			('email', $2, 'New Card Name', '2026-10-05 00:00:01+00'),
			('email', $3, 'Stale Person', '2026-10-05 00:00:02+00'),
			('email', $3, 'Other Person', '2026-10-05 00:00:01+00')
	`, contactPointsTable), sender, conflictFallback, conflictBare); err != nil {
		t.Fatalf("seed clean_contact_points: %v", err)
	}
	if _, err := execContext(ctx, store.db, `
		INSERT INTO @gmail_messages (account, message_id, thread_id, internal_date, label_ids, is_deleted, from_address, payload_json)
		VALUES
			($1, $2, 't-g1', '2026-10-06 00:00:00+00', ARRAY['INBOX'], 0, $3, $4),
			($1, $5, 't-g2', '2026-10-05 00:00:00+00', ARRAY['INBOX'], 0, $3, $6),
			($1, $7, 't-s1', '2026-10-06 00:00:00+00', ARRAY['INBOX'], 0, $8, $9),
			($1, $10, 't-s2', '2026-10-05 00:00:00+00', ARRAY['INBOX'], 0, $8, $11),
			($1, $12, 't-c1', '2026-10-06 00:00:00+00', ARRAY['INBOX'], 0, $13, $14),
			($1, $15, 't-c2', '2026-10-05 00:00:00+00', ARRAY['INBOX'], 0, $13, $16),
			($1, $17, 't-b1', '2026-10-06 00:00:00+00', ARRAY['INBOX'], 0, $18, $19),
			($1, $20, 't-b2', '2026-10-05 00:00:00+00', ARRAY['INBOX'], 0, $18, $21)
	`,
		sender,
		fmt.Sprintf("msg-g1-%d", suffix), groupAddr, fmt.Sprintf(`{"headers":[{"name":"From","value":"Alice  via Support Group <%s>"}]}`, groupAddr),
		fmt.Sprintf("msg-g2-%d", suffix), fmt.Sprintf(`{"headers":[{"name":"From","value":"Bob via Support Group <%s>"}]}`, groupAddr),
		fmt.Sprintf("msg-s1-%d", suffix), sharedAddr, fmt.Sprintf(`{"headers":[{"name":"From","value":"Alice Example <%s>"}]}`, sharedAddr),
		fmt.Sprintf("msg-s2-%d", suffix), fmt.Sprintf(`{"headers":[{"name":"From","value":"Bob Example <%s>"}]}`, sharedAddr),
		fmt.Sprintf("msg-c1-%d", suffix), conflictFallback, fmt.Sprintf(`{"headers":[{"name":"From","value":"Consistent Gmail Name <%s>"}]}`, conflictFallback),
		fmt.Sprintf("msg-c2-%d", suffix), fmt.Sprintf(`{"headers":[{"name":"From","value":"Consistent Gmail Name <%s>"}]}`, conflictFallback),
		fmt.Sprintf("msg-b1-%d", suffix), conflictBare, fmt.Sprintf(`{"headers":[{"name":"From","value":"Alias One <%s>"}]}`, conflictBare),
		fmt.Sprintf("msg-b2-%d", suffix), fmt.Sprintf(`{"headers":[{"name":"From","value":"Alias Two <%s>"}]}`, conflictBare),
	); err != nil {
		t.Fatalf("seed gmail_messages: %v", err)
	}

	created, err := store.CreateRequest(ctx, CreateRequestInput{
		Title:       "Edge cases",
		Reason:      "integration test",
		RequestedBy: "test",
		Mutations: []MutationInput{{
			Type:         GmailSendEmailOperation,
			Account:      sender,
			DeliveryMode: "send",
			Message: map[string]any{
				"to":        []string{groupAddr, sharedAddr},
				"cc":        []string{conflictFallback, conflictBare},
				"subject":   "Checking edge cases",
				"body_text": "Hello.",
			},
		}},
	})
	if err != nil {
		t.Fatalf("CreateRequest: %v", err)
	}
	msg := mapFromAny(created.Mutations[0].Payload["message"])
	wantTo := []string{"Support Group <" + groupAddr + ">", sharedAddr}
	if !reflect.DeepEqual(stringSliceFromAny(msg["to"]), wantTo) {
		t.Fatalf("to = %#v, want %#v", msg["to"], wantTo)
	}
	wantCC := []string{"Consistent Gmail Name <" + conflictFallback + ">", conflictBare}
	if !reflect.DeepEqual(stringSliceFromAny(msg["cc"]), wantCC) {
		t.Fatalf("cc = %#v, want %#v", msg["cc"], wantCC)
	}
}

// A group text's review reads the Pixel's group conversation with exactly
// its members out of base_android_messages: an RCS group's chat_key is its
// group id, so the members are matched on the participants list, whatever
// order the proposal named them in, and a group with one more member is a
// different conversation.
func TestGetRequestHydratesAGroupTextWithTheGroupsLatestMessages(t *testing.T) {
	store := testStore(t)
	ctx := context.Background()
	suffix := time.Now().UnixNano()
	account := fmt.Sprintf("group-%d@example.test", suffix)
	if _, err := store.db.ExecContext(ctx, "CREATE SCHEMA IF NOT EXISTS "+warehouse.QuoteIdent(warehouse.SchemaOf("android_messages"))); err != nil {
		t.Fatalf("create android messages schema: %v", err)
	}
	if _, err := execContext(ctx, store.db, `
		CREATE TABLE IF NOT EXISTS @android_messages (
			account text, chat_key text, participants jsonb, participant_count bigint, is_group bigint,
			protocol_name text, is_from_me bigint, sender_address text, message_at timestamptz, body_text text
		)
	`); err != nil {
		t.Fatalf("create android messages table: %v", err)
	}
	t.Cleanup(func() {
		_, _ = execContext(context.Background(), store.db, `DELETE FROM @android_messages WHERE account = $1`, account)
	})
	backing := seedCleanContactPointsFixture(t, store, suffix)
	if _, err := store.db.ExecContext(ctx, fmt.Sprintf(`INSERT INTO %s VALUES ('phone', '13105550123', 'Ada Lovelace', now())`, backing)); err != nil {
		t.Fatalf("seed contact point: %v", err)
	}
	pair := `[{"address":"+13105550199"},{"address":"+13105550123"}]`
	trio := `[{"address":"+13105550123"},{"address":"+13105550199"},{"address":"+13105550100"}]`
	for _, row := range []struct {
		participants string
		count        int
		fromMe       int
		sender, body string
		at           string
	}{
		{pair, 2, 0, "+13105550123", "the pair's newest", "2026-12-01T12:00:00Z"},
		{pair, 2, 1, "", "the pair's older", "2026-11-30T12:00:00Z"},
		{trio, 3, 0, "+13105550100", "the trio's", "2026-12-02T12:00:00Z"},
	} {
		if _, err := execContext(ctx, store.db, `
			INSERT INTO @android_messages (account, chat_key, participants, participant_count, is_group, protocol_name, is_from_me, sender_address, message_at, body_text)
			VALUES ($1, 'rcs-group:fixture', $2::jsonb, $3, 1, 'rcs', $4, $5, $6::timestamptz, $7)
		`, account, row.participants, row.count, row.fromMe, row.sender, row.at, row.body); err != nil {
			t.Fatalf("seed group message: %v", err)
		}
	}
	request, err := store.CreateRequest(ctx, CreateRequestInput{
		Title: fmt.Sprintf("group text %d", suffix), Reason: "integration test", RequestedBy: "test",
		Mutations: []MutationInput{{
			Type: AndroidMessagesSendMessageOperation, Account: account,
			Recipients: []string{"+13105550123", "+13105550199"}, RecipientsRaw: []any{"+13105550123", "+13105550199"},
			Text: "Meet each other",
		}},
	})
	if err != nil {
		t.Fatalf("CreateRequest: %v", err)
	}
	read, err := store.GetRequest(ctx, request.ID, AllMutations)
	if err != nil {
		t.Fatalf("GetRequest: %v", err)
	}
	message := mapFromAny(read.Mutations[0].Preview["text_message"])
	recent := mapSliceFromAny(message["recent_messages"])
	if len(recent) != 2 || recent[0]["text"] != "the pair's newest" || recent[0]["sender"] != "+13105550123" || recent[1]["is_from_me"] != true {
		t.Fatalf("recent group messages = %#v", message["recent_messages"])
	}
	members := mapSliceFromAny(message["members"])
	if len(members) != 2 || members[0]["recipient_name"] != "Ada Lovelace" || members[1]["recipient"] != "+13105550199" {
		t.Fatalf("members = %#v", message["members"])
	}
	warnings := strings.Join(stringSliceFromAny(message["warnings"]), "\n")
	if strings.Contains(warnings, "new group") || !strings.Contains(warnings, "+13105550199 is not on any contact card") {
		t.Fatalf("warnings = %q", warnings)
	}
}

// TestTextReviewPreviewsNameTheCardTheMessagesMartResolves keys a recipient
// the way marts_contacts.contact_points does: ten digits after an explicit
// "+" stay an international number (a US 1 in front would name a different
// card or none), and both text reviews read the same key.
func TestTextReviewPreviewsNameTheCardTheMessagesMartResolves(t *testing.T) {
	store := testStore(t)
	ctx := context.Background()
	suffix := time.Now().UnixNano()
	contactPointsTable := seedCleanContactPointsFixture(t, store, suffix)
	if _, err := store.db.ExecContext(ctx, fmt.Sprintf(`
		INSERT INTO %s (point_type, normalized_value, display_name, source_updated_at)
		VALUES
			('phone', '4930123456', 'International Card', '2026-10-01 00:00:00+00'),
			('phone', '14930123456', 'Wrong Country Card', '2026-10-01 00:00:00+00'),
			('email', '4930123456', 'Not A Phone', '2026-10-01 00:00:00+00')
	`, contactPointsTable)); err != nil {
		t.Fatalf("seed clean_contact_points: %v", err)
	}
	const recipient = "+4930123456"
	account := fmt.Sprintf("texts-%d@example.test", suffix)

	send := Mutation{Provider: AndroidMessagesProvider, Operation: AndroidMessagesSendMessageOperation, Account: account,
		Payload: map[string]any{"recipient": recipient, "text": "hi"}}
	out := store.hydrateAndroidMessagesPreviews(ctx, []Mutation{send})
	message := mapFromAny(out[0].Preview["text_message"])
	if got := stringSliceFromAny(message["recipient_names"]); !reflect.DeepEqual(got, []string{"International Card"}) {
		t.Fatalf("send review names = %#v, want the international card only", message["recipient_names"])
	}

	read := Mutation{Provider: AppleMessagesProvider, Operation: AppleMessagesMarkReadOperation, Account: account,
		Payload: map[string]any{"chat": recipient}}
	out = store.hydrateAppleMessagesMarkReadPreviews(ctx, []Mutation{read})
	view := mapFromAny(out[0].Preview["mark_read"])
	if got := stringSliceFromAny(view["chat_names"]); !reflect.DeepEqual(got, []string{"International Card"}) {
		t.Fatalf("mark-read review names = %#v, want the international card only", view["chat_names"])
	}
}

// TestTextMessageAttachmentBytesStayOutOfReviewResponses: the bytes of a
// proposed photo or video live only in the stored payload and the signed
// attachment URL, never in a review read or the response to a caption edit.
func TestTextMessageAttachmentBytesStayOutOfReviewResponses(t *testing.T) {
	store := testStore(t)
	ctx := context.Background()
	account := fmt.Sprintf("media-%d@example.test", time.Now().UnixNano())
	encoded := base64.StdEncoding.EncodeToString([]byte("fake-mp4-video-payload"))
	request, err := store.CreateRequest(ctx, CreateRequestInput{
		Title: "send a clip " + account, Reason: "integration test", RequestedBy: "test",
		Mutations: []MutationInput{{
			Type: AndroidMessagesSendMessageOperation, Account: account, Recipient: "+13105550123", Text: "Look",
			AttachmentsRaw: []any{map[string]any{"filename": "clip.mp4", "content_type": "video/mp4", "data_base64": encoded}},
		}},
	})
	if err != nil {
		t.Fatalf("CreateRequest: %v", err)
	}
	mutationID := request.Mutations[0].ID
	noBytes := func(label string, mutation Mutation) {
		t.Helper()
		attachments := mapSliceFromAny(mutation.Payload["attachments"])
		if len(attachments) != 1 || attachments[0]["filename"] != "clip.mp4" {
			t.Fatalf("%s: attachments = %#v", label, attachments)
		}
		if _, leaked := attachments[0]["data_base64"]; leaked {
			t.Fatalf("%s carries the attachment bytes", label)
		}
	}
	read, err := store.GetRequest(ctx, request.ID, AllMutations)
	if err != nil {
		t.Fatalf("GetRequest: %v", err)
	}
	noBytes("GetRequest", read.Mutations[0])

	edited, err := editAsRead(store, request.ID, mutationID, map[string]any{"text": ""})
	if err != nil {
		t.Fatalf("EditMutation: %v", err)
	}
	if edited.Payload["text"] != "" {
		t.Fatalf("edited text = %#v", edited.Payload["text"])
	}
	noBytes("the caption edit response", edited)

	file, err := store.GetTextMessageAttachment(ctx, request.ID, mutationID, 0)
	if err != nil {
		t.Fatalf("GetTextMessageAttachment after the edit: %v", err)
	}
	if string(file.Data) != "fake-mp4-video-payload" || file.ContentType != "video/mp4" {
		t.Fatalf("attachment = %q %q", file.ContentType, file.Data)
	}
	if _, err := store.GetTextMessageAttachment(ctx, request.ID, mutationID, 1); !errors.Is(err, ErrTextMessageAttachmentMissing) {
		t.Fatalf("index 1 err = %v, want ErrTextMessageAttachmentMissing", err)
	}
}

// Leaving a change out and putting it back are of the version the reviewer saw,
// under the lock an edit and an approval take. Each is a new version, recorded
// with who did it, and what is left out does not run.
func TestLeavingAChangeOutIsOfTheVersionOnShow(t *testing.T) {
	store := testStore(t)
	ctx := context.Background()
	const actor = "app:inline"
	title := fmt.Sprintf("%s %d", t.Name(), time.Now().UnixNano())
	operations := []map[string]any{}
	for i := 0; i < 3; i++ {
		operations = append(operations, map[string]any{"op": "delete_contact", "resource_name": fmt.Sprintf("people/%s-%d", title, i), "etag": "etag"})
	}
	request, err := store.CreateRequest(ctx, CreateRequestInput{Title: title, Reason: "integration test", RequestedBy: "test",
		Mutations: []MutationInput{{Type: GooglePeopleContactsOperation, Account: "user@example.com", Operations: operations}}})
	if err != nil {
		t.Fatal(err)
	}
	a, b, c := request.Mutations[0].ID, request.Mutations[1].ID, request.Mutations[2].ID
	at := request.Revision

	if _, err := store.RemoveMutation(ctx, request.ID, a, at+1, actor); !isStale(err) {
		t.Errorf("of another version: %v", err)
	}
	// Two reviewers of one version: one of them has not seen the other's change.
	errs := make(chan error, 2)
	for _, id := range []string{a, b} {
		go func() { _, err := store.RemoveMutation(ctx, request.ID, id, at, actor); errs <- err }()
	}
	first, second := <-errs, <-errs
	if (first == nil) == (second == nil) || (!isStale(first) && !isStale(second)) {
		t.Fatalf("both of one version: %v, %v", first, second)
	}
	now := reread(t, store, request.ID)
	if now.Revision != at+1 || now.PendingMutationCount != 2 {
		t.Fatalf("revision %d with %d to run", now.Revision, now.PendingMutationCount)
	}
	out, in := a, b
	if now.Mutations[1].Status != StatusPendingReview {
		out, in = b, a
	}
	if _, err := store.RestoreMutation(ctx, request.ID, out, at, actor); !isStale(err) {
		t.Errorf("put back in an older version: %v", err)
	}
	if _, err := store.ApproveRequestAt(ctx, request.ID, actor, at); !isStale(err) {
		t.Errorf("approved a version nobody saw: %v", err)
	}
	if _, err := store.RemoveMutation(ctx, request.ID, in, at+1, actor); err != nil {
		t.Fatal(err)
	}
	if _, err := store.RemoveMutation(ctx, request.ID, c, at+2, actor); err == nil || !strings.Contains(err.Error(), "deny the request instead") {
		t.Errorf("the last change: %v", err)
	}
	if _, err := store.RestoreMutation(ctx, request.ID, in, at+2, actor); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ApproveRequestAt(ctx, request.ID, actor, at+3); err != nil {
		t.Fatal(err)
	}
	if _, status := queuedPayload(t, store, out); status != "rejected" {
		t.Errorf("a change that was left out is %s after the approval", status)
	}
	for _, id := range []string{in, c} {
		if _, status := queuedPayload(t, store, id); status != "approved" {
			t.Errorf("a change that was kept is %s after the approval", status)
		}
	}
	if _, err := store.RestoreMutation(ctx, request.ID, out, 0, actor); err == nil {
		t.Error("a change was put back in an approved request")
	}
	var trail string
	if err := queryRowContext(ctx, store.db, `
		SELECT string_agg(event_type || ' ' || (event_json->>'revision') || ' ' || actor_id, ', ' ORDER BY event_index)
		FROM @upstream_mutation_request_events WHERE request_id = $1 AND event_type LIKE 'mutation_%'`, request.ID).Scan(&trail); err != nil {
		t.Fatal(err)
	}
	if want := fmt.Sprintf("mutation_removed %d app:inline, mutation_removed %d app:inline, mutation_restored %d app:inline", at+1, at+2, at+3); trail != want {
		t.Errorf("the trail is %q, want %q", trail, want)
	}
}
