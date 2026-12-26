package mutations

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/warehouse"
)

// seedOrganizedWarehouse gives the store what the kinds in organizedKinds are
// checked against: labels, a filter, contacts, cards and Drive files. An
// account of its own per test keeps the tests apart.
func seedOrganizedWarehouse(t *testing.T, store *PostgresStore, account string) {
	t.Helper()
	ctx := context.Background()
	run := func(statement string, args ...any) {
		t.Helper()
		if _, err := execContext(ctx, store.db, statement, args...); err != nil {
			t.Fatal(err)
		}
	}
	for _, table := range []string{"gmail_messages", "gmail_labels", "google_drive_files", "apple_contact_cards", "contact_cards"} {
		run("CREATE SCHEMA IF NOT EXISTS " + warehouse.QuoteIdent(warehouse.SchemaOf(table)))
	}
	for _, statement := range []string{
		`CREATE TABLE IF NOT EXISTS @gmail_labels (account text, label_id text, name text, label_type text, background_color text DEFAULT '', text_color text DEFAULT '',
			label_list_visibility text DEFAULT '', message_list_visibility text DEFAULT '', is_deleted bigint DEFAULT 0)`,
		`CREATE TABLE IF NOT EXISTS @gmail_filters (account text, filter_id text, criteria_json jsonb, action_json jsonb, is_deleted bigint DEFAULT 0)`,
		`CREATE TABLE IF NOT EXISTS @google_drive_files (account text, file_id text, name text, mime_type text, trashed bigint DEFAULT 0)`,
		`CREATE TABLE IF NOT EXISTS @contact_cards (source text, account text, source_kind text, address_book_id text, card_id text, etag text, is_deleted int, raw_json jsonb)`,
		`CREATE TABLE IF NOT EXISTS @apple_contact_cards (card_id text, display_name text, given_name text, family_name text, organization text, job_title text, emails jsonb, phones jsonb,
			urls jsonb, addresses jsonb, nicknames jsonb, dates jsonb, photos jsonb, notes text, source_updated_at timestamptz, is_deleted bigint DEFAULT 0, raw_json jsonb DEFAULT '{}')`,
		// The queue package's tests share this database and make the same table,
		// keyed on these four columns. Whichever package runs first defines it, so
		// they are added here and filled below.
		`ALTER TABLE @apple_contact_cards ADD COLUMN IF NOT EXISTS source text, ADD COLUMN IF NOT EXISTS account text,
			ADD COLUMN IF NOT EXISTS source_kind text, ADD COLUMN IF NOT EXISTS address_book_id text`,
		`DELETE FROM @apple_contact_cards`,
		// Other tests make this table with fewer columns, whichever runs first.
		`CREATE TABLE IF NOT EXISTS @gmail_messages (account text, message_id text, thread_id text, internal_date timestamptz, label_ids text[], is_deleted bigint, body_html text, body_text text,
			from_address text, payload_json text, rfc822_message_id text, references_header text, in_reply_to_header text, PRIMARY KEY (account, message_id))`,
		`ALTER TABLE @gmail_messages ADD COLUMN IF NOT EXISTS subject text, ADD COLUMN IF NOT EXISTS snippet text, ADD COLUMN IF NOT EXISTS payload_json text, ADD COLUMN IF NOT EXISTS size_estimate bigint,
			ADD COLUMN IF NOT EXISTS to_addresses text[], ADD COLUMN IF NOT EXISTS cc_addresses text[], ADD COLUMN IF NOT EXISTS bcc_addresses text[],
			ADD COLUMN IF NOT EXISTS body_markdown text, ADD COLUMN IF NOT EXISTS body_markdown_full text, ADD COLUMN IF NOT EXISTS body_markdown_clean text`,
	} {
		run(statement)
	}
	run(`INSERT INTO @gmail_labels (account, label_id, name, label_type) VALUES ($1, 'Label_7', 'Example Label', 'user'), ($1, 'Label_8', 'Second Label', 'user'), ($1, 'UNREAD', 'UNREAD', 'system')`, account)
	run(`INSERT INTO @gmail_filters (account, filter_id, criteria_json, action_json) VALUES ($1, 'filter-1', '{"from":"old@example.com"}', '{"removeLabelIds":["INBOX"]}')`, account)
	run(`INSERT INTO @google_drive_files (account, file_id, name, mime_type) VALUES ($1, 'folder-1', 'Example folder', 'application/vnd.google-apps.folder'), ($1, 'file-1', 'Example file', 'text/plain')`, account)
	run(`INSERT INTO @contact_cards VALUES ('google_people', $1, 'google_contacts', 'people/me', 'people/example', 'etag-1', 0, '{"names":[{"displayName":"Alex Rivera"}]}')`, account)
	run(`INSERT INTO @apple_contact_cards (source, account, source_kind, address_book_id, card_id, given_name, emails) VALUES
		('apple_contacts', 'owner@example.test', 'apple_contacts', 'synthetic-book', $1, 'Alex', '[{"value":"alex@example.com"}]'),
		('apple_contacts', 'owner@example.test', 'apple_contacts', 'synthetic-book', $2, 'Alex', '[{"value":"alex@example.com"}]')`, appleCard, otherAppleCard)
}

func organizedStore(t *testing.T) (*PostgresStore, string) {
	t.Helper()
	store := testStore(t)
	account := fmt.Sprintf("kinds-%d@example.com", time.Now().UnixNano())
	seedOrganizedWarehouse(t, store, account)
	store.stageUploads = func(_ context.Context, ms []storedMutation) error {
		for i := range ms {
			if ms[i].Operation == GoogleDriveUploadFileOperation {
				delete(ms[i].Payload, "data_base64")
				ms[i].Payload["staging_key"] = "pending/sha256/example/upload-1"
			}
		}
		return nil
	}
	return store, account
}

// queuedPayload is what a worker is handed: the stored row, and whether it may
// run yet.
func queuedPayload(t *testing.T, store *PostgresStore, mutationID string) (payload, status string) {
	t.Helper()
	if err := queryRowContext(context.Background(), store.db, `SELECT payload_json::text, status FROM @upstream_mutations WHERE id = $1`, mutationID).Scan(&payload, &status); err != nil {
		t.Fatal(err)
	}
	return payload, status
}

// Every label, filter, contact, note and Drive request goes the whole way
// through the queue: read with its form, refused when an edit is wrong, names
// something fixed or is of an older version, saved, and then approved or
// rejected as it was last shown. What a worker is handed is what was on show.
func TestEveryLabelContactNoteAndDriveKindThroughTheQueue(t *testing.T) {
	store, account := organizedStore(t)
	service := NewService(store, Config{BaseURL: "https://pdw.example.com"})
	ctx := context.Background()
	shown := func(t *testing.T, id string) (Request, map[string]any) {
		t.Helper()
		request := reread(t, store, id)
		return request, service.reviewJSON(request)["mutations"].([]map[string]any)[0]
	}
	for _, k := range organizedKinds() {
		t.Run(k.name, func(t *testing.T) {
			propose := func() Request {
				t.Helper()
				raw := k.proposal()
				raw["account"] = account
				request, _ := seedKind(t, store, k.kind, raw)
				return request
			}
			request := propose()
			id := request.Mutations[0].ID
			_, card := shown(t, request.ID)
			if fields, _ := card["edit"].(map[string]any)["fields"].([]editField); len(fields) == 0 {
				t.Fatalf("no form: %v", card["edit"])
			}
			proposed, _ := queuedPayload(t, store, id)

			_, err := edit(store, request, request.Revision, k.wrong)
			if status, field := refusal(t, err); status != http.StatusUnprocessableEntity || field != k.wrongField {
				t.Errorf("a wrong value: %d blaming %q: %v", status, field, err)
			}
			_, err = edit(store, request, request.Revision, map[string]any{k.fixed: "another"})
			if status, field := refusal(t, err); status != http.StatusBadRequest || field != k.fixed {
				t.Errorf("a fixed field: %d blaming %q: %v", status, field, err)
			}
			if _, err := edit(store, request, request.Revision+1, k.fields); !isStale(err) {
				t.Errorf("a revision nobody saw: %v", err)
			}
			if now, status := queuedPayload(t, store, id); now != proposed || status != StatusPendingReview || reread(t, store, request.ID).Revision != request.Revision {
				t.Fatalf("a refused edit was stored: %s %s", status, now)
			}

			if _, err := edit(store, request, request.Revision, k.fields); err != nil {
				t.Fatal(err)
			}
			if _, err := edit(store, request, request.Revision, k.fields); !isStale(err) {
				t.Errorf("a second edit of the first version: %v", err)
			}
			if _, err := store.ApproveRequestAt(ctx, request.ID, "app:web", request.Revision); err == nil {
				t.Fatal("the version before the edit was approved")
			}
			now, card := shown(t, request.ID)
			k.holds(t, "the review", card["payload"].(map[string]any))
			if now.Status != StatusPendingReview || now.Revision != request.Revision+1 {
				t.Errorf("after the edit it is %s at %d", now.Status, now.Revision)
			}
			if _, err := store.ApproveRequestAt(ctx, request.ID, "app:web", now.Revision); err != nil {
				t.Fatal(err)
			}
			queued, status := queuedPayload(t, store, id)
			var payload map[string]any
			_ = json.Unmarshal([]byte(queued), &payload)
			if status != "approved" || !jsonEqual(payload, card["payload"]) {
				t.Errorf("%s: a worker is handed\n%s\nand the review showed\n%v", status, queued, card["payload"])
			}

			// The same request again, edited and turned down.
			request = propose()
			if _, err := edit(store, request, request.Revision, k.fields); err != nil {
				t.Fatal(err)
			}
			if _, err := store.RejectRequest(ctx, request.ID, "app:web", "an example"); err != nil {
				t.Fatal(err)
			}
			if _, status := queuedPayload(t, store, request.Mutations[0].ID); status != "rejected" {
				t.Errorf("rejected, it is %s", status)
			}
		})
	}
}

// The review after an edit is of the edited change: the mailbox and the cards
// are read again, and what was snapshotted for the worker is not.
func TestAnEditedReviewIsWrittenAgainFromTheWarehouse(t *testing.T) {
	store, account := organizedStore(t)
	about := func(t *testing.T, kind string, raw, fields map[string]any) map[string]any {
		t.Helper()
		raw["account"], raw["reason"] = account, "an example"
		request, _ := seedKind(t, store, kind, raw)
		if _, err := edit(store, request, request.Revision, fields); err != nil {
			t.Fatal(err)
		}
		return reread(t, store, request.ID).Mutations[0].Preview
	}
	label := mapFromAny(about(t, GmailUpdateLabelOperation, map[string]any{"label": "Example Label", "new_name": "Example Renamed"}, map[string]any{"new_name": "Example Other", "label_list_visibility": "labelHide"})["gmail_label"])
	if changes := strings.Join(stringSliceFromAny(label["changes"]), "; "); !strings.Contains(changes, `"Example Label" → "Example Other"`) || !strings.Contains(changes, "labelHide") {
		t.Errorf("the label's changes read %q", changes)
	}
	filter := mapFromAny(about(t, GmailReplaceFilterOperation, map[string]any{"filter_id": "filter-1", "criteria": map[string]any{"from": "new@example.com"}, "action": map[string]any{"star": true}}, map[string]any{"action.trash": true})["gmail_filter"])
	if rule, previous := mapFromAny(filter["rule"])["text"], mapFromAny(filter["previous_rule"])["text"]; rule != "From new@example.com → star, delete it" || previous != "From old@example.com → skip inbox" {
		t.Errorf("the filter reads %q, and was %q", rule, previous)
	}
	contact := mapSliceFromAny(about(t, GooglePeopleContactsOperation, map[string]any{"operations": rows(map[string]any{"op": "update_contact", "resource_name": "people/example", "etag": "etag-1",
		"person": map[string]any{"nicknames": rows(map[string]any{"value": "Al"}), "emailAddresses": rows(map[string]any{"value": "alex@example.com"})}})},
		map[string]any{"operations.0.person.emailAddresses": rows(map[string]any{"value": "alexis@example.com"})})["operations"])
	if len(contact) != 1 || contact[0]["etag_is_current"] != true || firstText(contact[0]["after"], "emailAddresses") != "alexis@example.com" || mapFromAny(contact[0]["before"])["etag"] != "etag-1" {
		t.Errorf("the contact reads %v", contact)
	}
	merge := mapFromAny(about(t, AppleContactsMergeContactsOperation, map[string]any{"keep_card_id": appleCard, "merge_card_ids": []any{otherAppleCard}}, map[string]any{"contact.given_name": "Alexis"})["contact"])
	if mapFromAny(merge["merge_check"])["ok"] != true || mapFromAny(merge["contact"])["given_name"] != "Alexis" {
		t.Errorf("the merge reads %v", merge)
	}
}

func firstText(person any, field string) string {
	for _, row := range mapSliceFromAny(mapFromAny(person)[field]) {
		return stringFromAny(row["value"])
	}
	return ""
}

// What the reviewer was shown of Gmail or a card still has to be so: an edit of
// a change that could no longer run is refused, and says why.
func TestAnEditIsRefusedWhenWhatItWasWrittenAgainstHasMoved(t *testing.T) {
	store, account := organizedStore(t)
	for name, tc := range map[string]struct {
		kind        string
		raw, fields map[string]any
		moved       string
	}{
		"a renamed label": {GmailUpdateLabelOperation, map[string]any{"label": "Example Label", "new_name": "Example Renamed"}, map[string]any{"new_name": "Example Other"},
			`UPDATE @gmail_labels SET name = 'Example Moved' WHERE label_id = 'Label_7'`},
		"a changed filter": {GmailReplaceFilterOperation, map[string]any{"filter_id": "filter-1", "criteria": map[string]any{"from": "new@example.com"}, "action": map[string]any{"star": true}}, map[string]any{"action.trash": true},
			`UPDATE @gmail_filters SET action_json = '{"addLabelIds":["STARRED"]}' WHERE filter_id = 'filter-1'`},
		"a card that is gone": {AppleContactsMergeContactsOperation, map[string]any{"keep_card_id": appleCard, "merge_card_ids": []any{otherAppleCard}}, map[string]any{"contact.nickname": "Al"},
			`UPDATE @apple_contact_cards SET is_deleted = 1 WHERE given_name = 'Alex'`},
	} {
		t.Run(name, func(t *testing.T) {
			tc.raw["account"], tc.raw["reason"] = account, "an example"
			request, _ := seedKind(t, store, tc.kind, tc.raw)
			before, _ := queuedPayload(t, store, request.Mutations[0].ID)
			if _, err := execContext(context.Background(), store.db, tc.moved); err != nil {
				t.Fatal(err)
			}
			_, err := edit(store, request, request.Revision, tc.fields)
			if status, _ := refusal(t, err); status != http.StatusConflict {
				t.Errorf("%d: %v", status, err)
			}
			if after, _ := queuedPayload(t, store, request.Mutations[0].ID); after != before {
				t.Error("a refused edit was stored")
			}
		})
	}
}

// The request's other changes are read with the one that is edited.
func TestALabelRenameIsCheckedAgainstTheFiltersOfItsRequest(t *testing.T) {
	store, account := organizedStore(t)
	inputs := []MutationInput{}
	for i, raw := range []map[string]any{
		{"type": GmailCreateLabelOperation, "name": "Example New"},
		{"type": GmailCreateFilterOperation, "title": "File the examples", "criteria": map[string]any{"from": "shop@example.com"}, "action": map[string]any{"add_labels": []any{"Example New"}}},
	} {
		raw["account"], raw["reason"] = account, "an example"
		input, err := mutationInputFromMap(raw, i)
		if err != nil {
			t.Fatal(err)
		}
		inputs = append(inputs, input)
	}
	request, err := store.CreateRequest(context.Background(), CreateRequestInput{Title: account, Reason: "an example", RequestedBy: "test", Mutations: inputs})
	if err != nil {
		t.Fatal(err)
	}
	_, err = edit(store, request, request.Revision, map[string]any{"name": "Example Other"})
	if status, field := refusal(t, err); status != 422 || field != "name" || !strings.Contains(err.Error(), "File the examples") {
		t.Fatalf("%d blaming %q: %v", status, field, err)
	}
	// The filter itself may still be edited, and names the label that is to be made.
	if _, err := store.EditMutation(context.Background(), request.ID, request.Mutations[1].ID, EditMutationInput{ExpectedRevision: request.Revision, Fields: map[string]any{"action.star": true}}, "app:web"); err != nil {
		t.Fatal(err)
	}
	// Once the filter is taken out of the request, the label is free again.
	if _, err := store.RemoveMutation(context.Background(), request.ID, request.Mutations[1].ID, 0, "app:web"); err != nil {
		t.Fatal(err)
	}
	if _, err := edit(store, request, reread(t, store, request.ID).Revision, map[string]any{"name": "Example Other"}); err != nil {
		t.Errorf("with no filter left: %v", err)
	}
	// A label no one has made is refused as it is typed, not when it runs.
	thread, _ := seedKind(t, store, GmailModifyThreadLabelsOperation, map[string]any{"account": account, "reason": "an example", "thread_ids": []any{"thread-1"}, "add_labels": []any{"Example Label"}})
	_, err = edit(store, thread, thread.Revision, map[string]any{"add_labels": []any{"Example Missing"}})
	if status, field := refusal(t, err); status != 422 || field != "add_labels" {
		t.Errorf("an unknown label: %d blaming %q: %v", status, field, err)
	}
}

// A token's limits are judged on what is stored when it approves: an edit that
// takes a filter past them is refused to the token.
func TestATokenCannotApproveAFilterEditedPastItsLimits(t *testing.T) {
	e := newApprovalEnv(t)
	account := fmt.Sprintf("kinds-%d@example.com", time.Now().UnixNano())
	seedOrganizedWarehouse(t, e.store, account)
	_, raw := e.grant(map[string]any{"scope": "operations", "operations": []string{GmailCreateFilterOperation}, "actions": []string{ApprovalActionApprove}, "ttl": "1h", "reason": "an example", "max_approvals": 5},
		map[string]any{"operations": []string{GmailCreateFilterOperation}})
	for name, tc := range map[string]struct {
		fields map[string]any
		want   int
	}{
		"within":  {map[string]any{"action.star": true}, http.StatusOK},
		"past it": {map[string]any{"action.trash": true}, http.StatusForbidden},
	} {
		request, _ := seedKind(t, e.store, GmailCreateFilterOperation, map[string]any{"account": account, "reason": name, "criteria": map[string]any{"from": "shop@example.com"}, "action": map[string]any{"skip_inbox": true}})
		if _, err := edit(e.store, request, request.Revision, tc.fields); err != nil {
			t.Fatal(err)
		}
		if status, body := e.approveWith(raw, request.ID, nil); status != tc.want {
			t.Errorf("%s: %d %v", name, status, body)
		}
	}
}
