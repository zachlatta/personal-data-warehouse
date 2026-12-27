package queue

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/zachlatta/personal-data-warehouse/app/internal/mutations"
	"github.com/zachlatta/personal-data-warehouse/app/internal/warehouse"
)

// testStores opens the app's own mutation store (to propose and approve a
// request the way the review UI does) and the worker's store against a real
// Postgres when PDW_TEST_POSTGRES_URL points at a throwaway database, and
// skips otherwise. Every other test in this package runs against a fake, so
// without this the claim / reclaim / complete / fail SQL — the half that
// actually touches the warehouse — has no coverage at all.
func testStores(t *testing.T) (*mutations.PostgresStore, *PostgresStore) {
	t.Helper()
	url := strings.TrimSpace(os.Getenv("PDW_TEST_POSTGRES_URL"))
	if url == "" {
		t.Skip("PDW_TEST_POSTGRES_URL is not set")
	}
	ctx := context.Background()
	app, err := mutations.NewPostgresStore(url, 30*time.Second)
	if err != nil {
		t.Fatalf("open app store: %v", err)
	}
	t.Cleanup(func() { _ = app.Close() })
	worker, err := OpenPostgres(ctx, url, 30*time.Second)
	if err != nil {
		t.Fatalf("open worker store: %v", err)
	}
	t.Cleanup(func() { _ = worker.Close() })
	if err := worker.EnsureTables(ctx); err != nil {
		t.Fatalf("ensure tables: %v", err)
	}
	return app, worker
}

// impatientWorker is worker with connections on which every wait for a lock is an
// error.
func impatientWorker(t *testing.T, worker *PostgresStore) *PostgresStore {
	t.Helper()
	config, err := pgx.ParseConfig(worker.url)
	if err != nil {
		t.Fatal(err)
	}
	config.RuntimeParams["lock_timeout"] = "1ms"
	impatient := *worker
	impatient.db = stdlib.OpenDB(*config)
	t.Cleanup(func() { _ = impatient.Close() })
	return &impatient
}

// approvedRequest proposes one apple_notes / apple_contacts request with the
// given mutations and approves it, returning the approved mutation ids in
// request order. Titles carry the test name and a nanosecond stamp because
// CreateRequest deduplicates by content hash.
func approvedRequest(t *testing.T, app *mutations.PostgresStore, label string, inputs ...mutations.MutationInput) mutations.Request {
	t.Helper()
	ctx := context.Background()
	title := fmt.Sprintf("%s %s %d", t.Name(), label, time.Now().UnixNano())
	for i := range inputs {
		if inputs[i].Account == "" {
			inputs[i].Account = "zach@example.test"
		}
		if inputs[i].NoteID == "" && inputs[i].Type == mutations.AppleNotesUpdateNoteOperation {
			inputs[i].NoteID = "x-coredata://STORE/ICNote/p" + fmt.Sprint(time.Now().UnixNano()%100000)
		}
	}
	request, err := app.CreateRequest(ctx, mutations.CreateRequestInput{
		Title: title, Reason: "integration test", RequestedBy: "test", Mutations: inputs,
	})
	if err != nil {
		t.Fatalf("create request: %v", err)
	}
	request, err = app.ApproveRequest(ctx, request.ID, "test-reviewer")
	if err != nil {
		t.Fatalf("approve request: %v", err)
	}
	if request.Status != "approved" {
		t.Fatalf("request status after approval %q", request.Status)
	}
	return request
}

type mutationRow struct {
	Status       string
	ClaimedBy    string
	ClaimedAt    time.Time
	AttemptCount int64
	Error        string
	Result       map[string]any
	ExecutedAt   time.Time
}

func readMutation(t *testing.T, store *PostgresStore, id string) mutationRow {
	t.Helper()
	var row mutationRow
	var result string
	err := store.db.QueryRow(expand(`SELECT status, claimed_by, claimed_at, attempt_count, error, result_json::text, executed_at FROM @upstream_mutations WHERE id = $1`), id).
		Scan(&row.Status, &row.ClaimedBy, &row.ClaimedAt, &row.AttemptCount, &row.Error, &result, &row.ExecutedAt)
	if err != nil {
		t.Fatalf("read mutation %s: %v", id, err)
	}
	row.Result = decodeJSONMap(result)
	return row
}

func readEvents(t *testing.T, store *PostgresStore, id string) []map[string]any {
	t.Helper()
	rows, err := store.db.Query(expand(`SELECT event_index, event_type, actor_type, actor_id, event_json::text FROM @upstream_mutation_events WHERE mutation_id = $1 ORDER BY event_index`), id)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []map[string]any
	for rows.Next() {
		var index int64
		var eventType, actorType, actorID, payload string
		if err := rows.Scan(&index, &eventType, &actorType, &actorID, &payload); err != nil {
			t.Fatal(err)
		}
		out = append(out, map[string]any{"index": index, "type": eventType, "actor_type": actorType, "actor_id": actorID, "json": decodeJSONMap(payload)})
	}
	return out
}

func requestStatus(t *testing.T, store *PostgresStore, id string) (string, map[string]any) {
	t.Helper()
	var status, result string
	if err := store.db.QueryRow(expand(`SELECT status, result_json::text FROM @upstream_mutation_requests WHERE id = $1`), id).Scan(&status, &result); err != nil {
		t.Fatal(err)
	}
	return status, decodeJSONMap(result)
}

func TestIntegrationClaimApprovedTakesOnlyTheProviderInApprovalOrder(t *testing.T) {
	app, worker := testStores(t)
	ctx := context.Background()
	notes := approvedRequest(t, app, "notes", mutations.MutationInput{Type: mutations.AppleNotesCreateNoteOperation, Body: "hello", Folder: "PDW Agent"})
	contacts := approvedRequest(t, app, "contacts", mutations.MutationInput{Type: mutations.AppleContactsCreateContactOperation, Contact: map[string]any{"given_name": "Ann"}})
	actor := "mac:test-host:apple_notes_mutation_worker"

	claimed, err := worker.ClaimApproved(ctx, 50, actor, []string{"apple_notes"})
	if err != nil {
		t.Fatal(err)
	}
	var mine *Mutation
	for i := range claimed {
		if claimed[i].Provider != "apple_notes" {
			t.Fatalf("claimed a foreign provider row: %+v", claimed[i])
		}
		if claimed[i].RequestID == contacts.ID {
			t.Fatal("claimed the apple_contacts request")
		}
		if claimed[i].RequestID == notes.ID {
			mine = &claimed[i]
		}
	}
	if mine == nil {
		t.Fatalf("our approved note was not claimed; claimed %d rows", len(claimed))
	}
	if mine.Operation != mutations.AppleNotesCreateNoteOperation || mine.Status != "executing" || mine.AttemptCount != 1 || mine.Account != "zach@example.test" {
		t.Fatalf("claimed row %+v", *mine)
	}
	if mine.Payload["body"] != "hello" || mine.Payload["folder"] != "PDW Agent" {
		t.Fatalf("payload %v", mine.Payload)
	}
	row := readMutation(t, worker, mine.ID)
	if row.Status != "executing" || row.ClaimedBy != actor || row.AttemptCount != 1 || time.Since(row.ClaimedAt) > time.Minute {
		t.Fatalf("row %+v", row)
	}
	events := readEvents(t, worker, mine.ID)
	last := events[len(events)-1]
	if last["type"] != "claimed" || last["actor_type"] != "dagster" || last["actor_id"] != actor || last["json"].(map[string]any)["attempt_count"] != float64(1) {
		t.Fatalf("last event %v", last)
	}
	if status, _ := requestStatus(t, worker, notes.ID); status != "executing" {
		t.Fatalf("request status %q", status)
	}
	// A second claim finds nothing left for the provider on this request.
	again, err := worker.ClaimApproved(ctx, 50, actor, []string{"apple_notes"})
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range again {
		if m.ID == mine.ID {
			t.Fatal("an executing row was claimed twice")
		}
	}
	// limit <= 0 claims nothing at all.
	if none, err := worker.ClaimApproved(ctx, 0, actor, []string{"apple_contacts"}); err != nil || len(none) != 0 {
		t.Fatalf("limit 0: %v %v", none, err)
	}
	// Clean up the contacts row so a later test is not confused by it.
	if _, err := worker.ClaimApproved(ctx, 50, "mac:test-host:apple_contacts_mutation_worker", []string{"apple_contacts"}); err != nil {
		t.Fatal(err)
	}
}

func TestIntegrationCompleteAndFailWriteTheResultAndRollUpTheRequest(t *testing.T) {
	app, worker := testStores(t)
	ctx := context.Background()
	request := approvedRequest(t, app, "pair",
		mutations.MutationInput{Type: mutations.AppleNotesUpdateNoteOperation, AppendBody: "one"},
		mutations.MutationInput{Type: mutations.AppleNotesUpdateNoteOperation, AppendBody: "two"},
	)
	actor := "mac:test-host:apple_notes_mutation_worker"
	claimed, err := worker.ClaimApproved(ctx, 50, actor, []string{"apple_notes"})
	if err != nil {
		t.Fatal(err)
	}
	var ours []Mutation
	for _, m := range claimed {
		if m.RequestID == request.ID {
			ours = append(ours, m)
		}
	}
	if len(ours) != 2 {
		t.Fatalf("claimed %d of our rows", len(ours))
	}

	result := map[string]any{"note_id": "x-coredata://A/ICNote/p1", "action": "update", "previous_body": "<div>old</div>"}
	if err := worker.Complete(ctx, ours[0].ID, result, actor); err != nil {
		t.Fatal(err)
	}
	row := readMutation(t, worker, ours[0].ID)
	if row.Status != "succeeded" || row.Error != "" || row.Result["previous_body"] != "<div>old</div>" || time.Since(row.ExecutedAt) > time.Minute {
		t.Fatalf("completed row %+v", row)
	}
	events := readEvents(t, worker, ours[0].ID)
	last := events[len(events)-1]
	if last["type"] != "executed" || last["actor_id"] != actor || last["json"].(map[string]any)["note_id"] != "x-coredata://A/ICNote/p1" {
		t.Fatalf("executed event %v", last)
	}
	// One succeeded, one still executing: the request reads executing.
	if status, _ := requestStatus(t, worker, request.ID); status != "executing" {
		t.Fatalf("request status %q", status)
	}

	if err := worker.Fail(ctx, ours[1].ID, "bogus", "x", nil, actor); err == nil || !strings.Contains(err.Error(), "unsupported failure status") {
		t.Fatalf("bogus status err %v", err)
	}
	if err := worker.Fail(ctx, ours[1].ID, StatusBlockedMissingCredentials, "Automation permission for Notes.app is not granted", map[string]any{"k": "v"}, actor); err != nil {
		t.Fatal(err)
	}
	row = readMutation(t, worker, ours[1].ID)
	if row.Status != StatusBlockedMissingCredentials || !strings.Contains(row.Error, "Automation") || row.Result["k"] != "v" {
		t.Fatalf("failed row %+v", row)
	}
	events = readEvents(t, worker, ours[1].ID)
	last = events[len(events)-1]
	eventJSON := last["json"].(map[string]any)
	if last["type"] != "failed" || eventJSON["status"] != StatusBlockedMissingCredentials || eventJSON["result"].(map[string]any)["k"] != "v" || !strings.Contains(eventJSON["error"].(string), "Automation") {
		t.Fatalf("failed event %v", last)
	}
	for i := 1; i < len(events); i++ {
		if events[i]["index"].(int64) != events[i-1]["index"].(int64)+1 {
			t.Fatalf("event indexes are not contiguous: %v", events)
		}
	}
	status, requestResult := requestStatus(t, worker, request.ID)
	if status != StatusBlockedMissingCredentials {
		t.Fatalf("request status %q", status)
	}
	statuses := requestResult["mutation_statuses"].(map[string]any)
	if statuses[ours[0].ID] != "succeeded" || statuses[ours[1].ID] != StatusBlockedMissingCredentials {
		t.Fatalf("mutation_statuses %v", statuses)
	}

	// A retryable failure goes back to the claimable pool and, once it
	// succeeds too, the request reads succeeded.
	if err := worker.Fail(ctx, ours[1].ID, StatusFailedRetryable, "busy", nil, actor); err != nil {
		t.Fatal(err)
	}
	// Once its retry backoff has passed it is claimable again.
	failedAt := time.Now().UTC()
	worker.now = func() time.Time { return failedAt.Add(RetryBackoff(1) + time.Minute) }
	reclaimed, err := worker.ClaimApproved(ctx, 50, actor, []string{"apple_notes"})
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, m := range reclaimed {
		if m.ID == ours[1].ID {
			found = true
			if m.AttemptCount != 2 {
				t.Fatalf("attempt_count %d", m.AttemptCount)
			}
		}
	}
	if !found {
		t.Fatal("failed_retryable row was not claimable again")
	}
	if err := worker.Complete(ctx, ours[1].ID, map[string]any{}, actor); err != nil {
		t.Fatal(err)
	}
	if status, _ := requestStatus(t, worker, request.ID); status != "succeeded" {
		t.Fatalf("request status %q", status)
	}
	got, err := app.GetRequest(ctx, request.ID, mutations.AllMutations)
	if err != nil || got.Status != "succeeded" {
		t.Fatalf("app sees %q err %v", got.Status, err)
	}
}

func TestIntegrationReclaimResetsOnlyStaleIdempotentClaims(t *testing.T) {
	app, worker := testStores(t)
	ctx := context.Background()
	request := approvedRequest(t, app, "reclaim",
		mutations.MutationInput{Type: mutations.AppleNotesUpdateNoteOperation, AppendBody: "stale update"},
		mutations.MutationInput{Type: mutations.AppleNotesCreateNoteOperation, Body: "stale create"},
		mutations.MutationInput{Type: mutations.AppleNotesUpdateNoteOperation, AppendBody: "fresh update"},
	)
	actor := "mac:old-host:apple_notes_mutation_worker"
	claimed, err := worker.ClaimApproved(ctx, 50, actor, []string{"apple_notes"})
	if err != nil {
		t.Fatal(err)
	}
	byOp := map[string][]Mutation{}
	for _, m := range claimed {
		if m.RequestID == request.ID {
			byOp[m.Operation] = append(byOp[m.Operation], m)
		}
	}
	if len(byOp[mutations.AppleNotesUpdateNoteOperation]) != 2 || len(byOp[mutations.AppleNotesCreateNoteOperation]) != 1 {
		t.Fatalf("claimed %v", byOp)
	}
	var staleUpdate, freshUpdate Mutation
	for _, m := range byOp[mutations.AppleNotesUpdateNoteOperation] {
		if m.Payload["append_body"] == "stale update" {
			staleUpdate = m
		} else {
			freshUpdate = m
		}
	}
	staleCreate := byOp[mutations.AppleNotesCreateNoteOperation][0]
	// Age two of the claims past the reclaim window.
	old := time.Now().UTC().Add(-2 * time.Hour)
	for _, id := range []string{staleUpdate.ID, staleCreate.ID} {
		if _, err := worker.db.Exec(expand(`UPDATE @upstream_mutations SET claimed_at = $1 WHERE id = $2`), old, id); err != nil {
			t.Fatal(err)
		}
	}

	idempotent := []Operation{{Provider: "apple_notes", Operation: mutations.AppleNotesUpdateNoteOperation}}
	if n, err := worker.ReclaimStaleExecuting(ctx, time.Hour, nil, "x"); err != nil || n != 0 {
		t.Fatalf("no idempotent operations: %d %v", n, err)
	}
	n, err := worker.ReclaimStaleExecuting(ctx, time.Hour, idempotent, "mac:new-host:apple_notes_mutation_worker")
	if err != nil {
		t.Fatal(err)
	}
	if n < 1 {
		t.Fatalf("reclaimed %d", n)
	}
	row := readMutation(t, worker, staleUpdate.ID)
	if row.Status != "approved" || row.ClaimedBy != "" || !row.ClaimedAt.Equal(Epoch) || row.AttemptCount != 1 {
		t.Fatalf("stale update after reclaim %+v", row)
	}
	events := readEvents(t, worker, staleUpdate.ID)
	last := events[len(events)-1]
	eventJSON := last["json"].(map[string]any)
	if last["type"] != "reclaimed" || last["actor_id"] != "mac:new-host:apple_notes_mutation_worker" ||
		eventJSON["previous_claimed_by"] != actor || eventJSON["attempt_count"] != float64(1) || eventJSON["stale_after_seconds"] != float64(3600) {
		t.Fatalf("reclaimed event %v", last)
	}
	// A stale create is NOT reclaimed: replaying it makes a second note.
	if row := readMutation(t, worker, staleCreate.ID); row.Status != "executing" || row.ClaimedBy != actor {
		t.Fatalf("stale create must stay executing: %+v", row)
	}
	// A fresh update is not stale yet.
	if row := readMutation(t, worker, freshUpdate.ID); row.Status != "executing" || row.ClaimedBy != actor {
		t.Fatalf("fresh update must stay executing: %+v", row)
	}
	// The reclaimed row is claimable again, at the head of the queue by its
	// original approved_at, and its attempt count keeps growing.
	again, err := worker.ClaimApproved(ctx, 50, "mac:new-host:apple_notes_mutation_worker", []string{"apple_notes"})
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, m := range again {
		if m.ID == staleUpdate.ID {
			found = true
			if m.AttemptCount != 2 {
				t.Fatalf("attempt_count %d", m.AttemptCount)
			}
		}
	}
	if !found {
		t.Fatal("reclaimed row was not claimable")
	}
}

func TestIntegrationProcessEndToEndThroughTheRealStore(t *testing.T) {
	app, worker := testStores(t)
	ctx := context.Background()
	request := approvedRequest(t, app, "process",
		mutations.MutationInput{Type: mutations.AppleContactsUpdateContactOperation, CardID: "8537DF38-BF0D-4468-9061-D2D41468E05A:ABPerson", Contact: map[string]any{"organization": "Acme"}},
	)
	var seen []Mutation
	executor := ExecutorFunc(func(m Mutation) Result {
		seen = append(seen, m)
		if m.RequestID != request.ID {
			return Result{Status: StatusFailedRetryable, Error: "not mine"}
		}
		return Result{Status: StatusSucceeded, ResultJSON: map[string]any{"card_id": "8537DF38-BF0D-4468-9061-D2D41468E05A:ABPerson", "action": "update", "changed": true}}
	})
	summary, err := Process(ctx, Options{
		Store:      worker,
		Executor:   executor,
		Lock:       alwaysAcquire,
		Provider:   "apple_contacts",
		Idempotent: []Operation{{Provider: "apple_contacts", Operation: mutations.AppleContactsUpdateContactOperation}},
		ClaimedBy:  "mac:test-host:apple_contacts_mutation_worker",
	})
	if err != nil {
		t.Fatal(err)
	}
	if summary.Claimed < 1 || summary.Succeeded < 1 {
		t.Fatalf("summary %+v", summary)
	}
	var mine *Mutation
	for i := range seen {
		if seen[i].RequestID == request.ID {
			mine = &seen[i]
		}
		if seen[i].Provider != "apple_contacts" {
			t.Fatalf("executor saw a foreign provider %+v", seen[i])
		}
	}
	if mine == nil || mine.Payload["card_id"] != "8537DF38-BF0D-4468-9061-D2D41468E05A:ABPerson" {
		t.Fatalf("executor did not see our row: %+v", seen)
	}
	got, err := app.GetRequest(ctx, request.ID, mutations.AllMutations)
	if err != nil || got.Status != "succeeded" || len(got.Mutations) != 1 || got.Mutations[0].Status != "succeeded" {
		t.Fatalf("request %+v err %v", got, err)
	}
	payload, _ := json.Marshal(got.Mutations[0].Result)
	if !strings.Contains(string(payload), `"changed":true`) {
		t.Fatalf("result %s", payload)
	}
}

func TestIntegrationAppleContactsMergedCardTargetReadsTheNewestSucceededMerge(t *testing.T) {
	app, worker := testStores(t)
	ctx := context.Background()
	stamp := fmt.Sprintf("%012X", time.Now().UnixNano()%0xFFFFFFFFFFFF)
	gone := "AF0D7001-E8F8-4772-AE89-" + stamp + ":ABPerson"
	kept := "AACADB21-739D-4B5F-A14E-" + stamp + ":ABPerson"
	elsewhere := "0EBE0000-739D-4B5F-A14E-" + stamp + ":ABPerson"
	// A merge is only proposed for cards that share an email, so the three
	// synthetic cards do. The card table is the warehouse's; a throwaway
	// database gets the columns the proposal check reads.
	if _, err := worker.db.ExecContext(ctx, "CREATE SCHEMA IF NOT EXISTS "+warehouse.QuoteIdent(warehouse.SchemaOf("apple_contact_cards"))); err != nil {
		t.Fatalf("create contacts schema: %v", err)
	}
	if _, err := worker.db.ExecContext(ctx, expand(`
		CREATE TABLE IF NOT EXISTS @apple_contact_cards (
			source text, account text, source_kind text, address_book_id text, card_id text,
			display_name text NOT NULL DEFAULT '', given_name text NOT NULL DEFAULT '', family_name text NOT NULL DEFAULT '',
			organization text NOT NULL DEFAULT '', job_title text NOT NULL DEFAULT '', notes text NOT NULL DEFAULT '',
			emails jsonb NOT NULL DEFAULT '[]', phones jsonb NOT NULL DEFAULT '[]', urls jsonb NOT NULL DEFAULT '[]',
			addresses jsonb NOT NULL DEFAULT '[]', nicknames jsonb NOT NULL DEFAULT '[]', dates jsonb NOT NULL DEFAULT '{}',
			photos jsonb NOT NULL DEFAULT '[]', raw_json jsonb NOT NULL DEFAULT '{}',
			is_deleted bigint NOT NULL DEFAULT 0, source_updated_at timestamptz NOT NULL DEFAULT now(),
			PRIMARY KEY (source, account, source_kind, address_book_id, card_id)
		)`)); err != nil {
		t.Fatalf("create card table: %v", err)
	}
	email := `[{"value":"synthetic-` + stamp + `@example.com"}]`
	for _, cardID := range []string{gone, kept, elsewhere} {
		if _, err := worker.db.ExecContext(ctx, expand(`
			INSERT INTO @apple_contact_cards (source, account, source_kind, address_book_id, card_id, given_name, emails)
			VALUES ('apple_contacts', 'owner@example.test', 'apple_contacts', 'synthetic-book', $1, 'Test', $2::jsonb)`), cardID, email); err != nil {
			t.Fatalf("seed card: %v", err)
		}
	}
	request := approvedRequest(t, app, "merge",
		mutations.MutationInput{Type: mutations.AppleContactsMergeContactsOperation, KeepCardID: kept, MergeCardIDs: []string{gone}},
		// A merge that never ran says nothing about where the card went.
		mutations.MutationInput{Type: mutations.AppleContactsMergeContactsOperation, KeepCardID: elsewhere, MergeCardIDs: []string{gone}},
	)
	actor := "mac:test-host:apple_contacts_mutation_worker"
	claimed, err := worker.ClaimApproved(ctx, 500, actor, []string{"apple_contacts"})
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range claimed {
		if m.RequestID != request.ID {
			continue
		}
		if m.Payload["keep_card_id"] == kept {
			err = worker.Complete(ctx, m.ID, map[string]any{"action": "merge"}, actor)
		} else {
			err = worker.Fail(ctx, m.ID, StatusFailedTerminal, "nope", nil, actor)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	for cardID, want := range map[string]string{gone: kept, kept: "", "": "", "  ": ""} {
		got, err := worker.AppleContactsMergedCardTarget(ctx, cardID)
		if err != nil || got != want {
			t.Fatalf("target(%q) = %q, %v; want %q", cardID, got, err, want)
		}
	}
}

func TestIntegrationARetryableFailureWaitsOutItsBackoffBeforeItIsClaimedAgain(t *testing.T) {
	// The resident worker drains until a claim comes back empty, and a
	// failed_retryable row used to be claimable the instant it failed: with
	// Contacts.app not running that was ~1 attempt a second for days (82,828
	// attempts on one create, 1.28M failures in a fortnight).
	app, worker := testStores(t)
	ctx := context.Background()
	request := approvedRequest(t, app, "backoff",
		mutations.MutationInput{Type: mutations.AppleContactsUpdateContactOperation, CardID: "8537DF38-BF0D-4468-9061-D2D41468E05A:ABPerson", Contact: map[string]any{"organization": "Acme"}},
	)
	actor := "mac:test-host:apple_contacts_mutation_worker"
	base := time.Now().UTC()
	worker.now = func() time.Time { return base }
	claimOurs := func() []Mutation {
		t.Helper()
		claimed, err := worker.ClaimApproved(ctx, 500, actor, []string{"apple_contacts"})
		if err != nil {
			t.Fatal(err)
		}
		var ours []Mutation
		for _, m := range claimed {
			if m.RequestID == request.ID {
				ours = append(ours, m)
			} else if err := worker.Fail(ctx, m.ID, StatusFailedRetryable, "not mine", nil, actor); err != nil {
				t.Fatal(err)
			}
		}
		return ours
	}
	ours := claimOurs()
	if len(ours) != 1 {
		t.Fatalf("claimed %d of our rows", len(ours))
	}
	id := ours[0].ID
	if err := worker.Fail(ctx, id, StatusFailedRetryable, "Application isn't running. (-600)", nil, actor); err != nil {
		t.Fatal(err)
	}
	if got := claimOurs(); len(got) != 0 {
		t.Fatalf("a row that just failed was re-claimed at once: %+v", got)
	}
	worker.now = func() time.Time { return base.Add(RetryBackoff(1) + time.Second) }
	ours = claimOurs()
	if len(ours) != 1 || ours[0].ID != id || ours[0].AttemptCount != 2 {
		t.Fatalf("after the backoff the row must be claimed again: %+v", ours)
	}
}

// Device types are never auto-approvable, and the device queue cannot re-check
// a policy at claim the way the cloud worker does, so a row a policy approved
// is never claimed here, whatever wrote it.
func TestIntegrationADeviceWorkerNeverClaimsAPolicyApprovedRow(t *testing.T) {
	app, worker := testStores(t)
	ctx := context.Background()
	note := approvedRequest(t, app, "policy note", mutations.MutationInput{Type: mutations.AppleNotesCreateNoteOperation, Body: "hello", Folder: "PDW Agent"})
	if _, err := worker.db.ExecContext(ctx, expand(`UPDATE @upstream_mutations SET approved_by = 'policy:anything@1' WHERE request_id = $1`), note.ID); err != nil {
		t.Fatal(err)
	}
	claimed, err := worker.ClaimApproved(ctx, 500, "mac:test:apple_notes_mutation_worker", []string{"apple_notes"})
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range claimed {
		if m.RequestID == note.ID {
			t.Fatal("the device queue claimed a policy-approved row")
		}
	}
}

// A device request whose other step was cancelled finishes as succeeded when
// its last live step completes, instead of staying "executing".
func TestIntegrationADeviceRequestWithACancelledStepFinishes(t *testing.T) {
	app, worker := testStores(t)
	ctx := context.Background()
	request := approvedRequest(t, app, "two notes",
		mutations.MutationInput{Type: mutations.AppleNotesCreateNoteOperation, Body: "one", Folder: "PDW Agent"},
		mutations.MutationInput{Type: mutations.AppleNotesCreateNoteOperation, Body: "two", Folder: "PDW Agent"})
	if _, err := worker.db.ExecContext(ctx, expand(`UPDATE @upstream_mutations SET status = 'cancelled' WHERE request_id = $1 AND request_index = 1`), request.ID); err != nil {
		t.Fatal(err)
	}
	claimed, err := worker.ClaimApproved(ctx, 500, "mac:test:apple_notes_mutation_worker", []string{"apple_notes"})
	if err != nil {
		t.Fatal(err)
	}
	var mine string
	for _, m := range claimed {
		if m.RequestID == request.ID {
			mine = m.ID
		}
	}
	if mine == "" {
		t.Fatal("the live step was not claimed")
	}
	if err := worker.Complete(ctx, mine, map[string]any{"ok": true}, "mac:test"); err != nil {
		t.Fatal(err)
	}
	if status, _ := requestStatus(t, worker, request.ID); status != "succeeded" {
		t.Fatalf("request status %q, want succeeded", status)
	}
}

// tokenApprovedRequest proposes and approves a request, then marks it (the
// request and every mutation) as approved by a fresh approval token, revoked
// or live, and returns the request and the token id.
func tokenApprovedRequest(t *testing.T, app *mutations.PostgresStore, worker *PostgresStore, label string, revoked bool, inputs ...mutations.MutationInput) (mutations.Request, string) {
	t.Helper()
	ctx := context.Background()
	request := approvedRequest(t, app, label, inputs...)
	tokenID := fmt.Sprintf("tok%013d", time.Now().UnixNano()%1e13)
	revokedAt := "1970-01-01 00:00:00+00"
	if revoked {
		revokedAt = time.Now().UTC().Format(time.RFC3339Nano)
	}
	if _, err := worker.db.ExecContext(ctx, expand(`
		INSERT INTO @mutation_approval_tokens (id, status, requested_scope, requested_ttl_seconds, request_expires_at, token_prefix, revoked_at, expires_at)
		VALUES ($1, 'active', 'all_standard', 3600, now() + interval '1 day', 'pdwat_' || $1, $2::timestamptz, now() + interval '1 hour')`), tokenID, revokedAt); err != nil {
		t.Fatal(err)
	}
	for _, table := range []string{"@upstream_mutations", "@upstream_mutation_requests"} {
		column := "request_id"
		if table == "@upstream_mutation_requests" {
			column = "id"
		}
		if _, err := worker.db.ExecContext(ctx, expand(`UPDATE `+table+` SET approved_by = $1 WHERE `+column+` = $2`), mutations.ApprovalTokenActorPrefix+tokenID, request.ID); err != nil {
			t.Fatal(err)
		}
	}
	return request, tokenID
}

// A request an approval token approved is claimed only while the token is
// unrevoked: a revoke committed before the claim sends the request back to
// Zach's review (the cloud worker's twin, upstream_mutation_policy.py).
func TestIntegrationADeviceWorkerBouncesARequestWhoseApprovalTokenWasRevoked(t *testing.T) {
	app, worker := testStores(t)
	ctx := context.Background()
	asToken := func(label string, revoked bool) (mutations.Request, string) {
		return tokenApprovedRequest(t, app, worker, label, revoked, mutations.MutationInput{Type: mutations.AppleNotesCreateNoteOperation, Body: "hello", Folder: "PDW Agent"})
	}
	revokedRequest, revokedToken := asToken("revoked", true)
	liveRequest, _ := asToken("live", false)
	claimed, err := worker.ClaimApproved(ctx, 500, "mac:test:apple_notes_mutation_worker", []string{"apple_notes"})
	if err != nil {
		t.Fatal(err)
	}
	sawLive := false
	for _, m := range claimed {
		if m.RequestID == revokedRequest.ID {
			t.Fatal("the device queue claimed a row a revoked approval token approved")
		}
		if m.RequestID == liveRequest.ID {
			sawLive = true
		}
	}
	if !sawLive {
		t.Fatal("the device queue did not claim a row a live approval token approved")
	}
	status, _ := requestStatus(t, worker, revokedRequest.ID)
	if status != "pending_review" {
		t.Fatalf("revoked request status %q, want pending_review", status)
	}
	var approvedBy, requestError string
	if err := worker.db.QueryRowContext(ctx, expand(`SELECT approved_by, error FROM @upstream_mutation_requests WHERE id = $1`), revokedRequest.ID).Scan(&approvedBy, &requestError); err != nil {
		t.Fatal(err)
	}
	if approvedBy != "" || requestError != "approval token pdwat_"+revokedToken+" was revoked before execution" {
		t.Fatalf("approved_by %q error %q", approvedBy, requestError)
	}
	var mutationStatus string
	if err := worker.db.QueryRowContext(ctx, expand(`SELECT status FROM @upstream_mutations WHERE request_id = $1`), revokedRequest.ID).Scan(&mutationStatus); err != nil {
		t.Fatal(err)
	}
	if mutationStatus != "pending_review" {
		t.Fatalf("revoked mutation status %q", mutationStatus)
	}
}

// A request an auto_approve token approved as it was proposed is the same
// kind of approval as one the token approved on its surface: revoking the
// token before a worker claims it sends the request back to Zach's review.
func TestIntegrationARevokedAutoApproveTokenBouncesWhatItApprovedOnProposal(t *testing.T) {
	app, worker := testStores(t)
	ctx := context.Background()
	stamp := fmt.Sprintf("%013d", time.Now().UnixNano()%1e13)
	tokenID, agent := "tok"+stamp, "agent_auto_"+stamp
	if _, err := worker.db.ExecContext(ctx, expand(`
		INSERT INTO @mutation_approval_tokens (id, status, requested_by_token_id, requested_scope, requested_ttl_seconds, request_expires_at,
			granted_scope, granted_spec_json, granted_actions_json, token_prefix, expires_at, claimed_at)
		VALUES ($1, 'active', $2, 'operations', 3600, now() + interval '1 day',
			'operations', $3::jsonb, $4::jsonb, 'pdwat_' || $1, now() + interval '1 hour', now())`),
		tokenID, agent, `{"scope":"operations","operations":["`+mutations.AppleNotesCreateNoteOperation+`"]}`, `["`+mutations.ApprovalActionAutoApprove+`"]`); err != nil {
		t.Fatal(err)
	}
	request, err := app.CreateRequest(ctx, mutations.CreateRequestInput{
		Title: t.Name() + " " + stamp, Reason: "integration test", RequestedBy: "codex", RequestedByTokenID: agent,
		Mutations: []mutations.MutationInput{{Type: mutations.AppleNotesCreateNoteOperation, Account: "zach@example.test", Body: "hello", Folder: "PDW Agent"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if request.Status != "approved" || request.ApprovedBy != mutations.ApprovalTokenActorPrefix+tokenID {
		t.Fatalf("proposed under an auto_approve token: %s by %q", request.Status, request.ApprovedBy)
	}
	if _, err := app.RevokeApprovalToken(ctx, tokenID, "reviewer:test", "done", time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	if claimedRequests(t, ctx, worker)[request.ID] {
		t.Fatal("the device queue claimed what a revoked auto_approve token approved")
	}
	if status, _ := requestStatus(t, worker, request.ID); status != "pending_review" {
		t.Fatalf("request status %q, want pending_review", status)
	}
	if statuses := mutationStatuses(t, worker, request.ID); len(statuses) != 1 || statuses[0] != "pending_review" {
		t.Fatalf("mutation statuses %v", statuses)
	}
}

// claimedRequests runs one claim pass over apple_notes and reports which
// requests it claimed a mutation of.
func claimedRequests(t *testing.T, ctx context.Context, worker *PostgresStore) map[string]bool {
	t.Helper()
	claimed, err := worker.ClaimApproved(ctx, 500, "mac:test:apple_notes_mutation_worker", []string{"apple_notes"})
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	out := map[string]bool{}
	for _, m := range claimed {
		out[m.RequestID] = true
	}
	return out
}

func mutationStatuses(t *testing.T, worker *PostgresStore, requestID string) []string {
	t.Helper()
	rows, err := worker.db.Query(expand(`SELECT status FROM @upstream_mutations WHERE request_id = $1 ORDER BY request_index, id`), requestID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var status string
		if err := rows.Scan(&status); err != nil {
			t.Fatal(err)
		}
		out = append(out, status)
	}
	return out
}

// A busy token lock (a revoke or review in flight, or anything else holding
// it) skips only that token's requests for this pass: the claim never waits
// on it, so Zach's own approvals in the same batch run at once.
func TestIntegrationABusyApprovalTokenLockSkipsOnlyThatTokensRequests(t *testing.T) {
	app, worker := testStores(t)
	ctx := context.Background()
	note := mutations.MutationInput{Type: mutations.AppleNotesCreateNoteOperation, Body: "hello", Folder: "PDW Agent"}
	tokenRequest, tokenID := tokenApprovedRequest(t, app, worker, "busy token", false, note)
	human := approvedRequest(t, app, "human", note)

	holder, err := worker.db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer holder.Close()
	if _, err := holder.ExecContext(ctx, `SELECT pg_advisory_lock(hashtextextended($1, 0))`, approvalTokenLockPrefix+tokenID); err != nil {
		t.Fatal(err)
	}
	locked := true
	defer func() {
		if locked {
			_, _ = holder.ExecContext(context.Background(), `SELECT pg_advisory_unlock_all()`)
		}
	}()

	// Postgres refuses this worker any wait for a lock, so its claim succeeds only
	// if it never asks for one, however slowly the machine runs it.
	got := claimedRequests(t, ctx, impatientWorker(t, worker))
	if !got[human.ID] {
		t.Fatal("a human-approved request was not claimed beside a busy token")
	}
	if got[tokenRequest.ID] {
		t.Fatal("a request was claimed while its token's lock was held")
	}
	if statuses := mutationStatuses(t, worker, tokenRequest.ID); len(statuses) != 1 || statuses[0] != "approved" {
		t.Fatalf("the skipped request's mutations are %v, want still approved", statuses)
	}

	if _, err := holder.ExecContext(ctx, `SELECT pg_advisory_unlock_all()`); err != nil {
		t.Fatal(err)
	}
	locked = false
	if got := claimedRequests(t, ctx, worker); !got[tokenRequest.ID] {
		t.Fatal("the token's request was not claimed once its lock was free")
	}
}

// PDW_APPROVAL_TOKENS_ENABLED=0 stops the device worker claiming anything a
// token approved; the rows stay approved (not bounced) and run once it is
// back on. Zach's own approvals are unaffected.
func TestIntegrationTheApprovalTokenKillSwitchLeavesTokenRequestsUnclaimed(t *testing.T) {
	app, worker := testStores(t)
	ctx := context.Background()
	note := mutations.MutationInput{Type: mutations.AppleNotesCreateNoteOperation, Body: "hello", Folder: "PDW Agent"}
	tokenRequest, _ := tokenApprovedRequest(t, app, worker, "switched off", false, note)
	human := approvedRequest(t, app, "human", note)

	for _, off := range []string{"0", "false", "OFF"} {
		t.Setenv(mutations.ApprovalTokensEnabledEnv, off)
		got := claimedRequests(t, ctx, worker)
		if got[tokenRequest.ID] {
			t.Fatalf("%s=%s: the device worker claimed a token-approved request", mutations.ApprovalTokensEnabledEnv, off)
		}
		if off == "0" && !got[human.ID] {
			t.Fatal("the kill switch stopped a human-approved request")
		}
	}
	if statuses := mutationStatuses(t, worker, tokenRequest.ID); len(statuses) != 1 || statuses[0] != "approved" {
		t.Fatalf("token request mutations %v, want still approved", statuses)
	}
	t.Setenv(mutations.ApprovalTokensEnabledEnv, "1")
	if got := claimedRequests(t, ctx, worker); !got[tokenRequest.ID] {
		t.Fatal("the token's request was not claimed once the switch was back on")
	}
}

// Bouncing a revoked token's request touches every one of its rows, but the
// claim only locked the claimable ones. Cancel and review lock a request's
// rows in (request_index, id) order; a worker holding M1 that then waited on
// M0 deadlocked against a cancel holding M0 and waiting on M1 (40P01). The
// bounce now takes the whole request NOWAIT and leaves it to the next pass.
func TestIntegrationBouncingARevokedRequestNeverDeadlocksAgainstACancel(t *testing.T) {
	app, worker := testStores(t)
	ctx := context.Background()
	note := mutations.MutationInput{Type: mutations.AppleNotesCreateNoteOperation, Body: "hello", Folder: "PDW Agent"}
	request, _ := tokenApprovedRequest(t, app, worker, "two steps", true, note, note)
	var ids []string
	rows, err := worker.db.QueryContext(ctx, expand(`SELECT id FROM @upstream_mutations WHERE request_id = $1 ORDER BY request_index, id`), request.ID)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	rows.Close()
	if len(ids) != 2 {
		t.Fatalf("want two mutations, got %v", ids)
	}
	// M0 is not claimable yet, so the claim locks only M1.
	if _, err := worker.db.ExecContext(ctx, expand(`UPDATE @upstream_mutations SET not_before = now() + interval '1 hour' WHERE id = $1`), ids[0]); err != nil {
		t.Fatal(err)
	}

	cancelTx, err := worker.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer cancelTx.Rollback() //nolint:errcheck
	if _, err := cancelTx.ExecContext(ctx, expand(`SELECT id FROM @upstream_mutations WHERE id = $1 FOR UPDATE`), ids[0]); err != nil {
		t.Fatal(err)
	}

	type result struct {
		claimed []Mutation
		err     error
	}
	done := make(chan result, 1)
	claimCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	go func() {
		claimed, err := worker.ClaimApproved(claimCtx, 500, "mac:test:apple_notes_mutation_worker", []string{"apple_notes"})
		done <- result{claimed, err}
	}()
	var res result
	finished := false
	// The claim ends by itself; one that waited for M0 would deadlock below. A
	// pause instead could end before a busy machine has let the claim start.
	for blocked := false; !finished && !blocked; {
		select {
		case res = <-done:
			finished = true
		case <-time.After(5 * time.Millisecond):
			if err := worker.db.QueryRowContext(claimCtx, `
				SELECT EXISTS (SELECT 1 FROM pg_stat_activity
				 WHERE datname = current_database() AND wait_event_type = 'Lock')`).Scan(&blocked); err != nil {
				t.Fatal(err)
			}
		}
	}
	// The cancel now asks for M1, in (request_index, id) order.
	lockCtx, lockCancel := context.WithTimeout(ctx, 10*time.Second)
	defer lockCancel()
	_, cancelErr := cancelTx.ExecContext(lockCtx, expand(`SELECT id FROM @upstream_mutations WHERE id = $1 FOR UPDATE`), ids[1])
	if !finished {
		res = <-done
	}
	for name, err := range map[string]error{"worker": res.err, "cancel": cancelErr} {
		if err != nil {
			t.Fatalf("%s failed (a deadlock is 40P01): %v", name, err)
		}
	}
	for _, m := range res.claimed {
		if m.RequestID == request.ID {
			t.Fatal("a mutation a revoked token approved was claimed")
		}
	}
	if err := cancelTx.Rollback(); err != nil {
		t.Fatal(err)
	}
	// With nothing in the way, the next pass sends the whole request back.
	claimedRequests(t, ctx, worker)
	if status, _ := requestStatus(t, worker, request.ID); status != "pending_review" {
		t.Fatalf("request status %q after the retry, want pending_review", status)
	}
	if statuses := mutationStatuses(t, worker, request.ID); len(statuses) != 2 || statuses[0] != "pending_review" || statuses[1] != "pending_review" {
		t.Fatalf("mutations %v, want both pending_review", statuses)
	}
}

func TestIntegrationALateFailureNeverQueuesAClosedRowAgain(t *testing.T) {
	app, worker := testStores(t)
	ctx := context.Background()
	request := approvedRequest(t, app, "closed", mutations.MutationInput{Type: mutations.AppleNotesCreateNoteOperation, Body: "hello"})
	stored, err := app.GetRequest(ctx, request.ID, mutations.AllMutations)
	if err != nil {
		t.Fatal(err)
	}
	id := stored.Mutations[0].ID
	const actor = "mac:test:worker"
	if _, err := worker.db.Exec(expand(`UPDATE @upstream_mutations SET status = 'executing', claimed_by = $2, claimed_at = now() - interval '20 minutes' WHERE id = $1`), id, actor); err != nil {
		t.Fatal(err)
	}
	if _, err := app.CloseUnknown(ctx, request.ID, "app:test"); err != nil {
		t.Fatal(err)
	}
	if err := worker.Fail(ctx, id, StatusFailedRetryable, "busy", nil, actor); err != nil {
		t.Fatal(err)
	}
	row := readMutation(t, worker, id)
	if row.Status != StatusFailedTerminal || !strings.Contains(row.Error, "outcome is unknown") {
		t.Fatalf("row %+v", row)
	}
	if events := readEvents(t, worker, id); events[len(events)-1]["type"] != "late_failure_ignored" {
		t.Fatalf("events %+v", events)
	}
	// What did happen is worth more than not knowing.
	if err := worker.Complete(ctx, id, map[string]any{}, actor); err != nil {
		t.Fatal(err)
	}
	if row := readMutation(t, worker, id); row.Status != StatusSucceeded {
		t.Fatalf("a late success left %s", row.Status)
	}
}

func TestIntegrationAWorkerThatDiesLeavesTheOtherRowsWaiting(t *testing.T) {
	app, worker := testStores(t)
	ctx := context.Background()
	const provider = "example_device"
	create := func() mutations.MutationInput {
		return mutations.MutationInput{Type: mutations.AppleNotesCreateNoteOperation, Body: fmt.Sprint(time.Now().UnixNano())}
	}
	request := approvedRequest(t, app, "dies", create(), create(), create())
	// A provider of its own, so other tests' rows stay out of this queue.
	if _, err := worker.db.Exec(expand(`UPDATE @upstream_mutations SET provider = $2 WHERE request_id = $1`), request.ID, provider); err != nil {
		t.Fatal(err)
	}
	opts := Options{Store: worker, Lock: alwaysAcquire, Provider: provider, ClaimedBy: "mac:test:worker"}
	opts.Executor = ExecutorFunc(func(Mutation) Result { runtime.Goexit(); return Result{} })
	died(t, opts)

	counts := func() map[string]int {
		out := map[string]int{}
		for _, status := range mutationStatuses(t, worker, request.ID) {
			out[status]++
		}
		return out
	}
	if got := counts(); got["executing"] != 1 || got["approved"] != 2 {
		t.Fatalf("after the death: %v", got)
	}
	opts.Executor = ExecutorFunc(func(Mutation) Result { return Result{Status: StatusSucceeded} })
	if summary, err := Process(ctx, opts); err != nil || summary.Succeeded != 2 {
		t.Fatalf("next pass: %+v, %v", summary, err)
	}
	if got := counts(); got["executing"] != 1 || got["succeeded"] != 2 {
		t.Fatalf("after the next pass: %v", got)
	}
}

func TestIntegrationAResultPostgresRefusesDoesNotStopTheNextRow(t *testing.T) {
	app, worker := testStores(t)
	const provider = "example_refusing_device"
	create := func(body string) mutations.MutationInput {
		return mutations.MutationInput{Type: mutations.AppleNotesCreateNoteOperation, Body: body}
	}
	request := approvedRequest(t, app, "refused", create("one"), create("two"))
	if _, err := worker.db.Exec(expand(`UPDATE @upstream_mutations SET provider = $2 WHERE request_id = $1`), request.ID, provider); err != nil {
		t.Fatal(err)
	}
	ran := 0
	summary, err := Process(context.Background(), Options{Store: worker, Lock: alwaysAcquire, Provider: provider, ClaimedBy: "mac:test:worker",
		Executor: ExecutorFunc(func(Mutation) Result {
			ran++
			// Postgres stores no NUL in jsonb.
			return Result{Status: StatusSucceeded, ResultJSON: map[string]any{"text": "a\x00b"}}
		})})
	if err != nil || ran != 2 || summary.Succeeded != 2 {
		t.Fatalf("ran %d, summary %+v, err %v", ran, summary, err)
	}
}

func TestIntegrationARowPastItsDeadlineIsStillFailedWhenNothingElseWaits(t *testing.T) {
	app, worker := testStores(t)
	const provider = "example_late_device"
	request := approvedRequest(t, app, "late", mutations.MutationInput{Type: mutations.AppleNotesCreateNoteOperation, Body: "late"})
	if _, err := worker.db.Exec(expand(`UPDATE @upstream_mutations SET provider = $2, not_after = now() - interval '1 minute' WHERE request_id = $1`), request.ID, provider); err != nil {
		t.Fatal(err)
	}
	summary, err := Process(context.Background(), Options{Store: worker, Lock: alwaysAcquire, Provider: provider, ClaimedBy: "mac:test:worker",
		Executor: ExecutorFunc(func(Mutation) Result { t.Error("ran past its deadline"); return Result{} })})
	if err != nil || summary.Claimed != 0 {
		t.Fatalf("summary %+v, err %v", summary, err)
	}
	if got := mutationStatuses(t, worker, request.ID); got[0] != StatusFailedTerminal {
		t.Fatalf("statuses %v", got)
	}
}
