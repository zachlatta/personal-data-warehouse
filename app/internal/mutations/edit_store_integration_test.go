package mutations

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"
)

// seedKind files one waiting request of a kind through the real queue, with a
// context when one is given.
func seedKind(t *testing.T, store *PostgresStore, kind string, raw map[string]any, about ...map[string]any) (Request, CreateRequestInput) {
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
	if len(about) > 0 {
		input.Context = about[0]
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

// Who edited is stored as the review surface named them, on the request's trail
// and the change's, down to the grant of a review sign-in.
func TestAnEditIsStoredUnderItsActor(t *testing.T) {
	store := testStore(t)
	ctx := context.Background()
	const actor = inlineReviewActor + ":grant:example"
	request, _ := seedKind(t, store, CalendarCreateEventOperation, eventExample)
	in := EditMutationInput{ExpectedRevision: request.Revision, Fields: map[string]any{"event.summary": "Example dinner"}}
	if _, err := store.EditMutation(ctx, request.ID, request.Mutations[0].ID, in, actor); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ApproveRequestAt(ctx, request.ID, actor, request.Revision+1); err != nil {
		t.Fatal(err)
	}
	var edited, change, approved string
	if err := queryRowContext(ctx, store.db, `
		SELECT (SELECT actor_id FROM @upstream_mutation_request_events WHERE request_id = $1 AND event_type = 'mutation_edited'),
		       (SELECT actor_id FROM @upstream_mutation_events WHERE mutation_id = $2 AND event_type = 'edited'),
		       (SELECT actor_id FROM @upstream_mutation_request_events WHERE request_id = $1 AND event_type = 'approved')
	`, request.ID, request.Mutations[0].ID).Scan(&edited, &change, &approved); err != nil {
		t.Fatal(err)
	}
	if edited != actor || change != actor || approved != actor {
		t.Errorf("edited by %q and %q, approved by %q", edited, change, approved)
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

// thermostatColumns are what the queue holds for a thermostat change: the rows
// themselves, since a review writes the preview again from the device as it is.
type thermostatColumns struct {
	title, payload, preview, schedule string
	revision                          int64
}

func readThermostatColumns(t *testing.T, store *PostgresStore, request Request) thermostatColumns {
	t.Helper()
	var got thermostatColumns
	if err := queryRowContext(context.Background(), store.db, `
		SELECT m.title, m.payload_json::text, m.preview_json::text, m.revision,
		       concat_ws(' ', m.not_before, m.not_after, m.precondition_json, r.not_before, r.not_after)
		FROM @upstream_mutations m JOIN @upstream_mutation_requests r ON r.id = m.request_id
		WHERE m.id = $1
	`, request.Mutations[0].ID).Scan(&got.title, &got.payload, &got.preview, &got.revision, &got.schedule); err != nil {
		t.Fatal(err)
	}
	return got
}

// A thermostat edit is checked against the device the warehouse has, through
// the queue's own lookup: its limits hold, the review is written again from it,
// and when the change may run stays as proposed.
func TestAThermostatEditIsCheckedAgainstTheDevice(t *testing.T) {
	store := testStore(t)
	device := fmt.Sprintf("edited-%d", time.Now().UnixNano())
	seedThermostatDevice(t, store, device) // heat 45 to 85, cool 60 to 90
	notAfter := time.Now().Add(24 * time.Hour).UTC().Truncate(time.Second)
	propose := func(title string) Request {
		t.Helper()
		raw := map[string]any{"device_id": device, "heat_setpoint": 68.0, "hold": "temporary", "reason": "an example",
			"not_after": notAfter.Format(time.RFC3339), "precondition": map[string]any{"kind": "not_home", "within_minutes": 120}}
		if title != "" {
			raw["title"] = title
		}
		request, _ := seedKind(t, store, ResideoSetThermostatOperation, raw, map[string]any{"note": "an example"})
		return request
	}

	t.Run("limits", func(t *testing.T) {
		request := propose("")
		before := readThermostatColumns(t, store, request)
		// Each is a temperature PDW takes in general, and this device does not.
		for name, tc := range map[string]struct {
			fields       map[string]any
			field, limit string
		}{
			"heat too low":  {map[string]any{"heat_setpoint": 44.5}, "heat_setpoint", "45 to 85"},
			"heat too high": {map[string]any{"heat_setpoint": 85.5}, "heat_setpoint", "45 to 85"},
			"cool too low":  {map[string]any{"heat_setpoint": 50.0, "cool_setpoint": 59.5}, "cool_setpoint", "60 to 90"},
			"cool too high": {map[string]any{"cool_setpoint": 90.5}, "cool_setpoint", "60 to 90"},
		} {
			_, err := edit(store, request, request.Revision, tc.fields)
			var refused *EditError
			if !errors.As(err, &refused) || refused.HTTPStatus != http.StatusUnprocessableEntity || !strings.Contains(refused.Fields[tc.field], tc.limit) {
				t.Errorf("%s: %v", name, err)
			}
		}
		if after := readThermostatColumns(t, store, request); after != before {
			t.Errorf("a refused edit was stored: %+v", after)
		}
		// The limits themselves are allowed.
		if _, err := edit(store, request, request.Revision, map[string]any{"heat_setpoint": 45.0, "cool_setpoint": 90.0}); err != nil {
			t.Errorf("the device's own limits: %v", err)
		}
	})

	t.Run("saved", func(t *testing.T) {
		request := propose("")
		before := readThermostatColumns(t, store, request)
		if !strings.Contains(before.title, "heat to 68° (temporary hold)") {
			t.Fatalf("proposed as %q", before.title)
		}
		// The device has moved since the proposal: the review must say so.
		if _, err := execContext(context.Background(), store.db, `UPDATE @resideo_thermostats SET indoor_temperature = 63.5 WHERE device_id = $1`, device); err != nil {
			t.Fatal(err)
		}
		answer, err := edit(store, request, request.Revision, map[string]any{"heat_setpoint": 67.5, "cool_setpoint": 75.5, "hold": "permanent"})
		if err != nil {
			t.Fatal(err)
		}
		after := readThermostatColumns(t, store, request)
		wantTitle := "Set the thermostat: heat to 67.5°, cool to 75.5° (permanent hold)"
		if after.title != wantTitle || answer.Title != wantTitle || after.revision != before.revision+1 {
			t.Errorf("title %q, answered %q, revision %d after %d", after.title, answer.Title, after.revision, before.revision)
		}
		var payload, stored map[string]any
		if json.Unmarshal([]byte(after.payload), &payload) != nil || json.Unmarshal([]byte(after.preview), &stored) != nil {
			t.Fatalf("unreadable: %+v", after)
		}
		if want := map[string]any{"device_id": device, "heat_setpoint": 67.5, "cool_setpoint": 75.5, "hold": "permanent"}; !jsonEqual(payload, want) {
			t.Errorf("payload %v, want %v", payload, want)
		}
		for name, whole := range map[string]map[string]any{"stored": stored, "answered": answer.Preview, "reviewed": reread(t, store, request.ID).Mutations[0].Preview} {
			preview := mapFromAny(whole["thermostat"])
			if !jsonEqual(preview["heat_setpoint"], 67.5) || !jsonEqual(preview["cool_setpoint"], 75.5) || preview["hold"] != "permanent" ||
				!strings.Contains(stringFromAny(preview["effect"]), "until something changes it again") {
				t.Errorf("the %s preview is of another change: %v", name, preview)
			}
			if !jsonEqual(mapFromAny(preview["current"])["indoor_temperature"], 63.5) || !jsonEqual(mapFromAny(preview["limits"])["max_heat"], 85) {
				t.Errorf("the %s preview is not of the device as it is: %v", name, preview)
			}
		}
		if stored["thermostat"].(map[string]any)["edited"] != true {
			t.Error("the stored preview does not say it was edited")
		}

		if !strings.Contains(before.schedule, "not_home") || !request.Mutations[0].NotAfter.Equal(notAfter) {
			t.Fatalf("proposed with another schedule: %s", before.schedule)
		}
		if after.schedule != before.schedule {
			t.Errorf("the edit moved the schedule or the precondition:\n%s\n%s", before.schedule, after.schedule)
		}
	})

	t.Run("a written title", func(t *testing.T) {
		request := propose("Example, warm the hallway")
		if _, err := edit(store, request, request.Revision, map[string]any{"heat_setpoint": 70.0}); err != nil {
			t.Fatal(err)
		}
		if got := readThermostatColumns(t, store, request).title; got != "Example, warm the hallway" {
			t.Errorf("the edit replaced a written title with %q", got)
		}
	})

	t.Run("a device that is gone", func(t *testing.T) {
		request := propose("")
		before := readThermostatColumns(t, store, request)
		if _, err := execContext(context.Background(), store.db, `DELETE FROM @resideo_thermostats WHERE device_id = $1`, device); err != nil {
			t.Fatal(err)
		}
		_, err := edit(store, request, request.Revision, map[string]any{"heat_setpoint": 70.0})
		var refused *EditError
		if !errors.As(err, &refused) || refused.HTTPStatus != http.StatusConflict || !refused.Precondition {
			t.Errorf("want a 409 precondition, got %v", err)
		}
		if after := readThermostatColumns(t, store, request); after != before {
			t.Errorf("a refused edit was stored: %+v", after)
		}
	})
}
