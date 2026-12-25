package mutations

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

// seedKind files one waiting request of a kind through the real queue.
func seedKind(t *testing.T, store *PostgresStore, kind string, raw map[string]any) (Request, CreateRequestInput) {
	t.Helper()
	raw = cloneJSONMap(raw)
	raw["type"] = kind
	mutation, err := mutationInputFromMap(raw, 0)
	if err != nil {
		t.Fatal(err)
	}
	input := CreateRequestInput{
		Title: fmt.Sprintf("%s %d", t.Name(), time.Now().UnixNano()), Reason: "integration test", RequestedBy: "test", Mutations: []MutationInput{mutation},
	}
	request, err := store.CreateRequest(context.Background(), input)
	if err != nil {
		t.Fatalf("create %s: %v", kind, err)
	}
	return request, input
}

func edit(store *PostgresStore, request Request, revision int64, fields map[string]any) (Mutation, error) {
	return store.EditMutation(context.Background(), request.ID, request.Mutations[0].ID, EditMutationInput{ExpectedRevision: revision, Fields: fields}, "app:web")
}

func isStale(err error) bool {
	var state *RequestStateError
	return errors.As(err, &state)
}

func reread(t *testing.T, store *PostgresStore, id string) Request {
	t.Helper()
	request, err := store.GetRequest(context.Background(), id, MutationPage{})
	if err != nil {
		t.Fatal(err)
	}
	return request
}

// What an edit writes: the payload, the preview and one revision on each, with
// the event trail naming what changed. It decides nothing, drops the verdict a
// policy gave the earlier content, and a re-proposal of the same thing says a
// reviewer has changed it instead of filing it again.
func TestAnEditIsStoredWithItsTrail(t *testing.T) {
	store := testStore(t)
	ctx := context.Background()
	request, input := seedKind(t, store, CalendarCreateEventOperation, eventExample)
	if _, err := execContext(ctx, store.db, `UPDATE @upstream_mutation_requests SET context_json = '{"note":"kept","policy":{"decision":"held"}}'::jsonb WHERE id = $1`, request.ID); err != nil {
		t.Fatal(err)
	}
	was := request.Revision

	same, err := edit(store, request, was, map[string]any{"event.summary": "Example lunch"})
	if err != nil || same.Payload == nil || reread(t, store, request.ID).Revision != was {
		t.Fatalf("an edit that changes nothing: %v, revision %d", err, reread(t, store, request.ID).Revision)
	}
	if _, err := edit(store, request, was, map[string]any{"event.summary": "Example dinner"}); err != nil {
		t.Fatal(err)
	}

	now := reread(t, store, request.ID)
	event := mapFromAny(now.Mutations[0].Payload["event"])
	if now.Status != StatusPendingReview || now.Revision != was+1 || now.Mutations[0].Revision != request.Mutations[0].Revision+1 {
		t.Errorf("%s at %d", now.Status, now.Revision)
	}
	if event["summary"] != "Example dinner" || event["colorId"] != "5" || !strings.Contains(now.Mutations[0].Title, "Example dinner") {
		t.Errorf("stored %v titled %q", event, now.Mutations[0].Title)
	}
	if now.Context["policy"] != nil || now.Context["note"] != "kept" || now.Policy != nil {
		t.Errorf("context %v, policy %v", now.Context, now.Policy)
	}
	var changes, fields string
	if err := queryRowContext(ctx, store.db, `SELECT event_json->'changes' FROM @upstream_mutation_events WHERE mutation_id = $1 AND event_type = 'edited'`, request.Mutations[0].ID).Scan(&changes); err != nil {
		t.Fatal(err)
	}
	if err := queryRowContext(ctx, store.db, `SELECT event_json->>'fields' FROM @upstream_mutation_request_events WHERE request_id = $1 AND event_type = 'mutation_edited'`, request.ID).Scan(&fields); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(changes, "Example lunch") || !strings.Contains(changes, "Example dinner") || fields != `["event.summary"]` {
		t.Errorf("the trail says %s and %s", changes, fields)
	}

	again, err := store.CreateRequest(ctx, input)
	if err != nil || again.ID != request.ID || !again.reviewerEdited || again.Revision != was+1 {
		t.Errorf("proposed again: %v, %s edited %v at %d", err, again.ID, again.reviewerEdited, again.Revision)
	}
}

// Of two writes that both saw the same revision, one is taken.
func TestTwoWritesOfOneRevisionCannotBothWin(t *testing.T) {
	store := testStore(t)
	for name, other := range map[string]func(Request) error{
		"an edit": func(r Request) error {
			_, err := edit(store, r, r.Revision, map[string]any{"event.summary": "Theirs"})
			return err
		},
		"an approval": func(r Request) error {
			_, err := store.ApproveRequestAt(context.Background(), r.ID, "app:phone", r.Revision)
			return err
		},
		"a withdrawal": func(r Request) error {
			_, err := store.WithdrawRequest(context.Background(), r.ID, WithdrawInput{Reason: "an example", Actor: r.RequestedBy, ExpectedRevision: r.Revision})
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			for range 6 {
				request, _ := seedKind(t, store, CalendarCreateEventOperation, eventExample)
				var mine, theirs error
				var both sync.WaitGroup
				both.Add(2)
				go func() {
					defer both.Done()
					_, mine = edit(store, request, request.Revision, map[string]any{"event.summary": "Mine"})
				}()
				go func() { defer both.Done(); theirs = other(request) }()
				both.Wait()
				if (mine == nil) == (theirs == nil) {
					t.Fatalf("mine: %v; theirs: %v", mine, theirs)
				}
				if mine != nil && !isStale(mine) {
					t.Fatalf("mine was refused for another reason: %v", mine)
				}
				summary := mapFromAny(reread(t, store, request.ID).Mutations[0].Payload["event"])["summary"]
				if (summary == "Mine") != (mine == nil) {
					t.Fatalf("stored %v, mine: %v", summary, mine)
				}
			}
		})
	}
}

// An edit is refused, and nothing written, over a version the reviewer has not
// seen, without a revision, after a decision, or by anyone who is not reviewing.
func TestEditsTheQueueRefuses(t *testing.T) {
	store := testStore(t)
	ctx := context.Background()
	request, _ := seedKind(t, store, CalendarCreateEventOperation, eventExample)
	fields := map[string]any{"event.summary": "Never"}
	if _, err := edit(store, request, request.Revision+1, fields); !isStale(err) {
		t.Errorf("a later revision: %v", err)
	}
	var refused *EditError
	if _, err := edit(store, request, 0, fields); !errors.As(err, &refused) || refused.HTTPStatus != 400 {
		t.Errorf("no revision: %v", err)
	}
	for _, actor := range []string{"", "app:", "approval-token:abc", "agent", "policy:example"} {
		_, err := store.EditMutation(ctx, request.ID, request.Mutations[0].ID, EditMutationInput{ExpectedRevision: request.Revision, Fields: fields}, actor)
		if !errors.As(err, &refused) || refused.HTTPStatus != 403 {
			t.Errorf("%q: %v", actor, err)
		}
	}
	if _, err := store.EditMutation(ctx, request.ID, "mut-none", EditMutationInput{ExpectedRevision: request.Revision, Fields: fields}, "app:web"); !errors.Is(err, ErrNotFound) {
		t.Errorf("an unknown change: %v", err)
	}
	setRequestStatus(t, store, request.ID, "approved")
	if _, err := edit(store, request, request.Revision, fields); !isStale(err) {
		t.Errorf("after the approval: %v", err)
	}
	if raw, _ := json.Marshal(reread(t, store, request.ID).Mutations[0].Payload); strings.Contains(string(raw), "Never") {
		t.Error("a refused edit was stored")
	}
}

// A print request's file stays in the queue: the answer to an edit, the review
// after it and what the edit adds to the trail hold none of its bytes, and what prints is unchanged.
func TestEditingAPrintoutKeepsItsBytesInTheQueue(t *testing.T) {
	store := testStore(t)
	request, _ := seedKind(t, store, PrinterPrintDocumentOperation, map[string]any{"filename": "packet.pdf", "data_base64": samplePDF, "content_type": "application/pdf", "page_count": 1, "copies": 1, "reason": t.Name() + time.Now().String()})
	before, err := store.GetPrintDocument(context.Background(), request.ID, request.Mutations[0].ID)
	if err != nil {
		t.Fatal(err)
	}
	answer, err := edit(store, request, request.Revision, map[string]any{"copies": 2.0, "sides": PrintShortEdge})
	if err != nil {
		t.Fatal(err)
	}
	var trail string
	if err := queryRowContext(context.Background(), store.db, `SELECT string_agg(event_json::text, '') FROM @upstream_mutation_events WHERE mutation_id = $1 AND event_type LIKE '%edited'`, request.Mutations[0].ID).Scan(&trail); err != nil {
		t.Fatal(err)
	}
	review := reread(t, store, request.ID)
	for name, held := range map[string]any{"the answer": answer, "the review": review, "the edit's trail": trail} {
		if raw, _ := json.Marshal(held); strings.Contains(string(raw), samplePDF) {
			t.Errorf("%s holds the file's bytes", name)
		}
	}
	after, err := store.GetPrintDocument(context.Background(), request.ID, request.Mutations[0].ID)
	if err != nil || string(after.Data) != string(before.Data) {
		t.Errorf("another file would print: %v", err)
	}
	if got := mapFromAny(review.Mutations[0].Preview["print_document"]); !jsonEqual(got["copies"], 2) || got["sides"] != PrintShortEdge {
		t.Errorf("the review shows %v", got)
	}
}
