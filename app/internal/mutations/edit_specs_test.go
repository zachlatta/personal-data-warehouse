package mutations

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"slices"
	"strings"
	"testing"
	"time"
)

// Every kind PDW can store has made its decision about editing: fields, or a
// reason there is nothing to edit. A new kind fails here until it has one.
func TestEveryMutationKindHasAnEditSpec(t *testing.T) {
	t.Parallel()
	kinds := append(supportedMutationTypes(), storedOnlyKinds...)
	for _, kind := range kinds {
		spec, has := editSpecs[kind]
		switch {
		case !has:
			t.Errorf("%s has no editSpec: give it fields, or a reason there is nothing to edit", kind)
		case (spec.Nothing != "") == (spec.Fields != nil):
			t.Errorf("%s must have either fields or a reason there are none", kind)
		case spec.Nothing == "" && (spec.Apply == nil || spec.Preview == "" || len(spec.Fixed) == 0):
			t.Errorf("%s cannot be applied, or does not say what is fixed", kind)
		}
	}
	for kind := range editSpecs {
		if !slices.Contains(kinds, kind) {
			t.Errorf("editSpecs has %s, which nothing stores", kind)
		}
	}
}

// storedOnlyKinds are stored but not offered to an agent by propose_mutation:
// an older name, a retired sender, and the login share PDW files itself.
var storedOnlyKinds = []string{ContactsBatchMutationOperation, AppleMessagesSendMessageOperation, OnePasswordGetCredentialOperation}

const samplePDF = "JVBERi0xLjQKMSAwIG9iago8PCAvVHlwZSAvQ2F0YWxvZyA+PgplbmRvYmoKdHJhaWxlcgo8PD4+CiUlRU9GCg=="

// storedKind is a waiting mutation of one kind as the queue holds it: its
// documented example, or raw, through the proposer's own normalizer and through
// JSON.
func storedKind(t *testing.T, kind string, raw map[string]any) Mutation {
	t.Helper()
	if raw == nil {
		for _, entry := range MutationHelp().Mutations {
			if entry.Type == kind || (kind == ContactsBatchMutationOperation && entry.Type == GooglePeopleContactsOperation) {
				raw = cloneMap(entry.Example)
			}
		}
	}
	if kind == PrinterPrintDocumentOperation {
		raw["data_base64"] = samplePDF
	}
	if raw == nil {
		raw = map[string]any{}
	}
	raw["type"] = kind
	encoded, _ := json.Marshal(raw)
	raw = map[string]any{}
	_ = json.Unmarshal(encoded, &raw)
	if kind == "example.unknown" {
		return Mutation{ID: "mut-1", RequestID: "req-1", Status: StatusPendingReview, Revision: 1, Operation: kind, Payload: raw, Preview: map[string]any{}}
	}
	input, err := mutationInputFromMap(raw, 0)
	if err != nil {
		t.Fatalf("%s: %v", kind, err)
	}
	if input.Reason == "" {
		input.Reason = "an example"
	}
	stored, err := normalizeForStorage(CreateRequestInput{Title: "Example", Reason: "an example", Mutations: []MutationInput{input}})
	if err != nil || len(stored) == 0 {
		t.Fatalf("%s: %v", kind, err)
	}
	// What the queue adds from the warehouse as it files one.
	for key, value := range warehouseAdds[kind] {
		stored[0].Payload[key] = value
	}
	if kind == GoogleDriveUploadFileOperation {
		delete(stored[0].Payload, "data_base64")
	}
	m := Mutation{ID: "mut-1", RequestID: "req-1", Status: StatusPendingReview, Revision: 1,
		Provider: stored[0].Provider, Operation: stored[0].Operation, Account: stored[0].Account, Title: stored[0].Title, Reason: stored[0].Reason}
	for from, to := range map[*map[string]any]*map[string]any{&stored[0].Payload: &m.Payload, &stored[0].Preview: &m.Preview} {
		encoded, _ := json.Marshal(*from)
		if err := json.Unmarshal(encoded, to); err != nil {
			t.Fatal(err)
		}
	}
	return m
}

const (
	appleCard      = "00000000-0000-4000-8000-0000000000A1:ABPerson"
	otherAppleCard = "00000000-0000-4000-8000-0000000000A2:ABPerson"
)

var warehouseAdds = map[string]map[string]any{
	GmailUpdateLabelOperation:           {"label_id": "Label_7", "expected_name": "Example Label"},
	GmailReplaceFilterOperation:         {"expected_filter": map[string]any{"criteria": map[string]any{"from": "old@example.com"}, "action": map[string]any{"removeLabelIds": []any{"INBOX"}}}},
	GoogleDriveUploadFileOperation:      {"staging_key": "pending/sha256/example/upload-1"},
	AppleContactsMergeContactsOperation: {"evidence": []any{map[string]any{"card_id": otherAppleCard, "emails": []any{"alex@example.com"}}}},
}

// Every field of a stored payload is a field the kind can edit, one it fixes,
// or one named here. A payload that gains a field gets a decision with it.
func TestEditSpecsCoverStoredPayloads(t *testing.T) {
	t.Parallel()
	unedited := map[string][]string{
		// Google's own keys: one with no field here is kept as proposed.
		CalendarCreateEventOperation:   {"event"},
		CalendarUpdateEventOperation:   {"patch"},
		GooglePeopleContactsOperation:  {"operations.0.person"},
		ContactsBatchMutationOperation: {"operations.0.person"},
	}
	for kind, spec := range editSpecs {
		if spec.Nothing != "" {
			continue
		}
		t.Run(kind, func(t *testing.T) {
			m := storedKind(t, kind, nil)
			paths := unedited[kind]
			for _, field := range spec.Fields(m) {
				paths = append(paths, field.Path)
			}
			for _, fixed := range spec.Fixed {
				paths = append(paths, fixed.Path)
			}
			for key, value := range m.Payload {
				covered := func(path string) bool {
					return slices.ContainsFunc(paths, func(p string) bool { return p == path || strings.HasPrefix(path, p+".") })
				}
				if covered(key) {
					continue
				}
				if operations := mapSliceFromAny(value); key == "operations" && len(operations) == 1 {
					key, value = "operations.0", operations[0]
				}
				object, _ := value.(map[string]any)
				if len(object) == 0 {
					t.Errorf("%s is neither editable nor fixed", key)
				}
				for name := range object {
					if !covered(key + "." + name) {
						t.Errorf("%s.%s is neither editable nor fixed", key, name)
					}
				}
			}
			descriptor := editDescriptor(m)
			for _, field := range descriptor["fields"].([]editField) {
				if field.Label == "" || field.Widget == "" || field.Widget == widgetHidden {
					t.Errorf("a card cannot draw %+v", field)
				}
			}
			if encoded, _ := json.Marshal(descriptor); strings.Contains(string(encoded), samplePDF) {
				t.Error("the editor carries the file's bytes")
			}
		})
	}
	// A kind that is not editable says why.
	for _, kind := range supportedMutationTypes() {
		descriptor := editDescriptor(Mutation{Operation: kind, Payload: map[string]any{}, Preview: map[string]any{}})
		if nothing, _ := descriptor["nothing"].(string); (nothing != "") == (editSpecs[kind].Fields != nil && len(spec(kind, map[string]any{})) > 0) {
			t.Errorf("%s: %v", kind, descriptor)
		}
	}
}

func spec(kind string, payload map[string]any) []editField {
	return editSpecs[kind].Fields(Mutation{Operation: kind, Payload: payload, Preview: map[string]any{}})
}

func asIs(_ context.Context, m Mutation) (Mutation, error) { return m, nil }

var eventExample = map[string]any{
	"account": "user@example.com", "calendar_id": "primary", "send_updates": "all",
	"event": map[string]any{
		"summary": "Example lunch", "location": "Room 1", "colorId": "5",
		"start":     map[string]any{"dateTime": "2027-01-05T12:00:00-05:00", "timeZone": "America/New_York"},
		"end":       map[string]any{"dateTime": "2027-01-05T13:00:00-05:00", "timeZone": "America/New_York"},
		"attendees": []any{map[string]any{"email": "alex@example.com", "responseStatus": "accepted", "comment": "kept"}, map[string]any{"email": "jordan@example.com"}},
	},
}

func purgeExample(display any) map[string]any {
	raw := map[string]any{"device": "laptop", "captured_at": "2027-01-05T14:03:00Z", "reason": "an example"}
	if display != nil {
		raw["display_index"] = display
	}
	return raw
}

// The form offers the displays the moment has, and says what each choice
// deletes, before it is saved.
func TestAPurgeOffersOnlyTheDisplaysOfItsMoment(t *testing.T) {
	t.Parallel()
	m := storedKind(t, ScreenTimelapsePurgeMomentOperation, purgeExample(2))
	m.Preview = map[string]any{"screen_timelapse_purge": map[string]any{"available_displays": []any{1.0, 2.0}}}
	field := editSpecs[m.Operation].Fields(m)[0]
	values := []string{}
	for _, option := range field.Options {
		values = append(values, option.Value)
		if note := field.Notes[option.Value]; !strings.Contains(note, "cannot be undone") {
			t.Errorf("%s says %q", option.Value, note)
		}
	}
	if !slices.Equal(values, []string{"all", "1", "2"}) || field.Value != "2" {
		t.Errorf("offers %v with %v", values, field.Value)
	}
	if note := field.Notes["2"]; !strings.Contains(note, "display 2 only and keeps display 1") {
		t.Errorf("display 2 says %q", note)
	}
	_, _, err := ApplyEdit(context.Background(), m, EditMutationInput{Fields: map[string]any{"display_index": "3"}}, asIs)
	if status, path := refusal(t, err); status != 422 || path != "display_index" {
		t.Errorf("a display it does not have: %v", err)
	}
}

func patchExample(patch map[string]any) map[string]any {
	return map[string]any{"account": "user@example.com", "calendar_id": "primary", "event_id": "event-1", "expected_etag": "\"1\"", "send_updates": "none", "patch": patch}
}

// What each kind's editor stores for an edit it takes. want is by path; a nil
// is a field that must be gone.
func TestEditsAreStoredByEachKindsRules(t *testing.T) {
	t.Parallel()
	newYork := func(at string) map[string]any { return map[string]any{"dateTime": at, "timeZone": "America/New_York"} }
	for name, tc := range map[string]struct {
		kind   string
		raw    map[string]any
		fields map[string]any
		want   map[string]any
		title  string
	}{
		"printer": {PrinterPrintDocumentOperation, nil,
			map[string]any{"copies": 3.0, "sides": PrintShortEdge, "filename": "packet.pdf"},
			map[string]any{"copies": 3.0, "sides": PrintShortEdge, "filename": "packet.pdf", "data_base64": samplePDF}, "packet.pdf"},
		"thermostat": {ResideoSetThermostatOperation, map[string]any{"device_id": "d1", "heat_setpoint": 68, "reason": "an example"},
			map[string]any{"heat_setpoint": nil, "cool_setpoint": 74.5, "hold": "permanent"},
			map[string]any{"heat_setpoint": nil, "cool_setpoint": 74.5, "hold": "permanent", "device_id": "d1"}, "74.5"},
		"create": {CalendarCreateEventOperation, eventExample,
			map[string]any{"event.summary": "Example dinner", "event.start": newYork("2027-01-05T18:00"), "event.end": newYork("2027-01-05T19:30"), "event.location": "", "send_updates": "none"},
			map[string]any{"event.summary": "Example dinner", "event.start.dateTime": "2027-01-05T18:00:00", "event.location": nil, "event.colorId": "5", "send_updates": "none"}, "Example dinner"},
		"create, all day": {CalendarCreateEventOperation, eventExample,
			map[string]any{"event.start": map[string]any{"date": "2027-01-05"}, "event.end": map[string]any{"date": "2027-01-07"}},
			map[string]any{"event.start.date": "2027-01-05", "event.start.dateTime": nil, "event.start.timeZone": nil, "event.end.date": "2027-01-07"}, ""},
		"guests": {CalendarCreateEventOperation, eventExample,
			map[string]any{"event.attendees": []any{map[string]any{"email": "ALEX@example.com"}, map[string]any{"email": "new@example.com", "optional": true}}},
			map[string]any{"event.attendees": []any{
				map[string]any{"email": "alex@example.com", "responseStatus": "accepted", "comment": "kept"},
				map[string]any{"email": "new@example.com", "optional": true},
			}}, ""},
		"update": {CalendarUpdateEventOperation, patchExample(map[string]any{"summary": "Moved", "location": "Room 2"}),
			map[string]any{"patch.location": nil, "patch.summary": "Moved again"},
			map[string]any{"patch.location": nil, "patch.summary": "Moved again", "event_id": "event-1", "expected_etag": "\"1\""}, "Moved again"},
		"update, clearing": {CalendarUpdateEventOperation, patchExample(map[string]any{"summary": "Moved", "location": "Room 2"}),
			map[string]any{"patch.location": ""}, map[string]any{"patch.location": "", "patch.summary": "Moved"}, ""},
		"delete": {CalendarDeleteEventOperation, map[string]any{"account": "user@example.com", "calendar_id": "primary", "event_id": "event-1"},
			map[string]any{"send_updates": "none"}, map[string]any{"send_updates": "none", "event_id": "event-1"}, ""},
		"purge, one display": {ScreenTimelapsePurgeMomentOperation, purgeExample(nil),
			map[string]any{"display_index": "2"}, map[string]any{"display_index": 2, "device": "laptop", "captured_at": "2027-01-05T14:03:00Z", "reason": "an example"}, "(display 2)"},
		"purge, every display": {ScreenTimelapsePurgeMomentOperation, purgeExample(2),
			map[string]any{"display_index": "all"}, map[string]any{"display_index": nil, "device": "laptop"}, "(every display)"},
	} {
		t.Run(name, func(t *testing.T) {
			var raw map[string]any
			if tc.raw != nil {
				raw = cloneJSONMap(tc.raw)
			}
			before := storedKind(t, tc.kind, raw)
			original, _ := json.Marshal(before.Payload)
			after, changes, err := ApplyEdit(context.Background(), before, EditMutationInput{Fields: tc.fields}, asIs)
			if err != nil || len(changes) == 0 {
				t.Fatalf("%v, %d changes", err, len(changes))
			}
			for path, want := range tc.want {
				got, has := valueAtPath(after.Payload, path)
				encodedGot, _ := json.Marshal(got)
				encodedWant, _ := json.Marshal(want)
				if (want == nil) == has || (want != nil && string(encodedGot) != string(encodedWant)) {
					t.Errorf("%s = %s (there: %v), want %s", path, encodedGot, has, encodedWant)
				}
			}
			if !strings.Contains(after.Title, tc.title) {
				t.Errorf("title %q does not say %q", after.Title, tc.title)
			}
			if section, _ := after.Preview[editSpecs[tc.kind].Preview].(map[string]any); section["edited"] != true {
				t.Errorf("the preview does not say it was edited: %v", after.Preview)
			}
			if now, _ := json.Marshal(before.Payload); string(now) != string(original) {
				t.Error("the edit changed the mutation it was given")
			}
			if encoded, _ := json.Marshal(changes); strings.Contains(string(encoded), samplePDF) {
				t.Error("the audit trail holds the file's bytes")
			}
			// The same edit again changes nothing, so it writes nothing.
			again := map[string]any{}
			for path, value := range tc.fields {
				if _, has := valueAtPath(after.Payload, path); has && value != nil {
					again[path] = value
				}
			}
			if _, changes, err := ApplyEdit(context.Background(), after, EditMutationInput{Fields: again}, asIs); err != nil || len(changes) != 0 {
				t.Errorf("the same edit again: %v, %v", err, changes)
			}
			// A title its proposer wrote stays.
			before.Title = "A title of my own"
			if after, _, _ := ApplyEdit(context.Background(), before, EditMutationInput{Fields: tc.fields}, asIs); after.Title != "A title of my own" {
				t.Errorf("the edit replaced a written title with %q", after.Title)
			}
		})
	}
}

// What each editor refuses, and which field it blames.
func TestEditsThatAreRefused(t *testing.T) {
	t.Parallel()
	timed := func(at string) map[string]any { return map[string]any{"dateTime": at, "timeZone": "America/New_York"} }
	thermostat := map[string]any{"device_id": "d1", "heat_setpoint": 68, "cool_setpoint": 74, "reason": "an example"}
	onlyStart := patchExample(map[string]any{"start": timed("2027-01-05T12:00:00")})
	for name, tc := range map[string]struct {
		kind   string
		raw    map[string]any
		fields map[string]any
		status int
		field  string
	}{
		"no such display":        {ScreenTimelapsePurgeMomentOperation, purgeExample(nil), map[string]any{"display_index": "0"}, 422, "display_index"},
		"no display":             {ScreenTimelapsePurgeMomentOperation, purgeExample(2), map[string]any{"display_index": nil}, 422, "display_index"},
		"another moment":         {ScreenTimelapsePurgeMomentOperation, purgeExample(nil), map[string]any{"captured_at": "2027-01-05T14:04:00Z"}, 400, "captured_at"},
		"no copies":              {PrinterPrintDocumentOperation, nil, map[string]any{"copies": 0.0}, 422, "copies"},
		"half a copy":            {PrinterPrintDocumentOperation, nil, map[string]any{"copies": 1.5}, 422, "copies"},
		"too many copies":        {PrinterPrintDocumentOperation, nil, map[string]any{"copies": float64(maxPrintCopies + 1)}, 422, "copies"},
		"unknown sides":          {PrinterPrintDocumentOperation, nil, map[string]any{"sides": "three-sided"}, 422, "sides"},
		"a path as a name":       {PrinterPrintDocumentOperation, nil, map[string]any{"filename": "../x.pdf"}, 422, "filename"},
		"a blank name":           {PrinterPrintDocumentOperation, nil, map[string]any{"filename": " "}, 422, "filename"},
		"another file":           {PrinterPrintDocumentOperation, nil, map[string]any{"data_base64": samplePDF}, 400, "data_base64"},
		"another hash":           {PrinterPrintDocumentOperation, nil, map[string]any{"sha256": "x"}, 400, "sha256"},
		"too hot":                {ResideoSetThermostatOperation, thermostat, map[string]any{"heat_setpoint": 200.0}, 422, "heat_setpoint"},
		"a quarter degree":       {ResideoSetThermostatOperation, thermostat, map[string]any{"heat_setpoint": 68.25}, 422, "heat_setpoint"},
		"heat over cool":         {ResideoSetThermostatOperation, thermostat, map[string]any{"heat_setpoint": 76.0}, 422, "heat_setpoint"},
		"neither":                {ResideoSetThermostatOperation, thermostat, map[string]any{"heat_setpoint": nil, "cool_setpoint": nil}, 422, "heat_setpoint"},
		"an unknown hold":        {ResideoSetThermostatOperation, thermostat, map[string]any{"hold": "forever"}, 422, "hold"},
		"another thermostat":     {ResideoSetThermostatOperation, thermostat, map[string]any{"device_id": "d2"}, 400, "device_id"},
		"no title":               {CalendarCreateEventOperation, eventExample, map[string]any{"event.summary": "  "}, 422, "event.summary"},
		"ends before it starts":  {CalendarCreateEventOperation, eventExample, map[string]any{"event.end": timed("2027-01-05T11:00")}, 422, "event.end"},
		"half all-day":           {CalendarCreateEventOperation, eventExample, map[string]any{"event.end": map[string]any{"date": "2027-01-06"}}, 422, "event.end"},
		"an unknown time zone":   {CalendarCreateEventOperation, eventExample, map[string]any{"event.start": map[string]any{"dateTime": "2027-01-05T11:00", "timeZone": "Mars/Base"}}, 422, "event.start"},
		"no time zone":           {CalendarCreateEventOperation, eventExample, map[string]any{"event.start": map[string]any{"dateTime": "2027-01-05T11:00"}}, 422, "event.start"},
		"a guest with no @":      {CalendarCreateEventOperation, eventExample, map[string]any{"event.attendees": []any{map[string]any{"email": "alex"}}}, 422, "event.attendees"},
		"an unknown visibility":  {CalendarCreateEventOperation, eventExample, map[string]any{"event.visibility": "secret"}, 422, "event.visibility"},
		"unknown guest emails":   {CalendarDeleteEventOperation, map[string]any{"account": "user@example.com", "calendar_id": "primary", "event_id": "event-1"}, map[string]any{"send_updates": "some"}, 422, "send_updates"},
		"another event":          {CalendarDeleteEventOperation, map[string]any{"account": "user@example.com", "calendar_id": "primary", "event_id": "event-1"}, map[string]any{"event_id": "event-2"}, 400, "event_id"},
		"another calendar":       {CalendarCreateEventOperation, eventExample, map[string]any{"calendar_id": "other"}, 400, "calendar_id"},
		"a wider patch":          {CalendarUpdateEventOperation, patchExample(map[string]any{"summary": "Moved"}), map[string]any{"patch.location": "Room 3"}, 400, "patch.location"},
		"an empty patch":         {CalendarUpdateEventOperation, patchExample(map[string]any{"summary": "Moved"}), map[string]any{"patch.summary": nil}, 422, ""},
		"half a patch all-day":   {CalendarUpdateEventOperation, onlyStart, map[string]any{"patch.start": map[string]any{"date": "2027-01-05"}}, 422, "patch.start"},
		"another conversation":   {SlackSendMessageOperation, nil, map[string]any{"conversation_id": "D2"}, 400, "conversation_id"},
		"the channel broadcast":  {SlackSendMessageOperation, nil, map[string]any{"reply_broadcast": true}, 400, "reply_broadcast"},
		"no words":               {SlackSendMessageOperation, nil, map[string]any{"text": " "}, 422, "text"},
		"another number":         {AndroidMessagesSendMessageOperation, nil, map[string]any{"recipient": "+15555550199"}, 400, "recipient"},
		"another email thread":   {GmailSendEmailOperation, nil, map[string]any{"message.reply_to_thread_id": "t2"}, 400, "message.reply_to_thread_id"},
		"other email headers":    {GmailSendEmailOperation, nil, map[string]any{"message.references": []any{"<a@example.com>"}}, 400, "message.references"},
		"half an email body":     {GmailSendEmailOperation, nil, map[string]any{"message.body_text": "x"}, 400, "message.body_html"},
		"no email recipient":     {GmailSendEmailOperation, nil, map[string]any{"message.to": []any{}, "message.cc": []any{}, "message.bcc": []any{}}, 422, "message.to"},
		"an unknown send mode":   {GmailSendEmailOperation, nil, map[string]any{"delivery_mode": "later"}, 422, "delivery_mode"},
		"nothing to edit":        {GmailArchiveOperation, nil, map[string]any{"thread_ids": []any{"t2"}}, 422, ""},
		"an unknown kind":        {"example.unknown", nil, map[string]any{"name": "Other"}, 422, ""},
		"a whole-payload update": {ResideoSetThermostatOperation, thermostat, map[string]any{"payload": map[string]any{}}, 400, "payload"},
	} {
		t.Run(name, func(t *testing.T) {
			var raw map[string]any
			if tc.raw != nil {
				raw = cloneJSONMap(tc.raw)
			}
			before := storedKind(t, tc.kind, raw)
			_, changes, err := ApplyEdit(context.Background(), before, EditMutationInput{Fields: tc.fields}, asIs)
			var refused *EditError
			if !errors.As(err, &refused) || refused.HTTPStatus != tc.status || len(changes) != 0 {
				t.Fatalf("got %#v and %v, want a %d", err, changes, tc.status)
			}
			blamed := refused.Field
			for path := range refused.Fields {
				blamed = path
			}
			if blamed != tc.field || refused.Message == "" {
				t.Errorf("blames %q (%s), want %q", blamed, refused.Message, tc.field)
			}
		})
	}
}

// A draft stays a draft, and a send stays a send, in what is stored, what is
// shown and what it is called, when only the subject is edited.
func TestASubjectOnlyEditKeepsHowAnEmailIsDelivered(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"draft", "send"} {
		before := storedKind(t, GmailSendEmailOperation, map[string]any{
			"account": "user@example.com", "delivery_mode": mode,
			"message": map[string]any{"to": []any{"alex@example.com"}, "subject": "Example", "body_text": "Hello", "reply_to_thread_id": "thread-1"},
		})
		before.Title = gmailEmailRequestTitle(mode, mapFromAny(before.Payload["message"]))
		after, changes, err := ApplyEdit(context.Background(), before, EditMutationInput{Fields: map[string]any{"message.subject": "Edited"}}, asIs)
		if err != nil || len(changes) != 1 || changes[0].Field != "message.subject" {
			t.Fatalf("%s: %v %v", mode, err, changes)
		}
		message := mapFromAny(after.Payload["message"])
		if after.Payload["delivery_mode"] != mode || message["subject"] != "Edited" || message["body_text"] != mapFromAny(before.Payload["message"])["body_text"] || message["reply_to_thread_id"] != "thread-1" {
			t.Errorf("%s: %v", mode, after.Payload)
		}
		if view := mapFromAny(mutationJSON(after)["email"]); view["delivery_mode"] != mode {
			t.Errorf("%s is shown as %v", mode, view["delivery_mode"])
		}
		if after.Title != gmailEmailRequestTitle(mode, message) || after.Title == before.Title {
			t.Errorf("%s is called %q", mode, after.Title)
		}
	}
}

// An edit leaves when a change may run, and on what condition, alone.
func TestAnEditKeepsTheScheduleAndThePrecondition(t *testing.T) {
	t.Parallel()
	before := storedKind(t, ResideoSetThermostatOperation, map[string]any{"device_id": "d1", "heat_setpoint": 68, "reason": "an example"})
	before.NotBefore, before.NotAfter = time.Unix(1_800_000_000, 0), time.Unix(1_800_003_600, 0)
	before.Precondition = map[string]any{"type": "not_home"}
	after, _, err := ApplyEdit(context.Background(), before, EditMutationInput{Fields: map[string]any{"heat_setpoint": 66.0}}, asIs)
	if err != nil || !after.NotBefore.Equal(before.NotBefore) || !after.NotAfter.Equal(before.NotAfter) || !jsonEqual(after.Precondition, before.Precondition) {
		t.Fatalf("%v: %v %v %v", err, after.NotBefore, after.NotAfter, after.Precondition)
	}
	if _, _, err := ApplyEdit(context.Background(), before, EditMutationInput{Fields: map[string]any{"heat_setpoint": 66.0}}, nil); err == nil {
		t.Error("a thermostat edit was taken without reading the thermostat")
	}
}

// Editors go only to a review that can use them: not on a decided request, and
// not in what an approval token or a push alert reads.
func TestOnlyAWaitingReviewCarriesEditors(t *testing.T) {
	t.Parallel()
	m := storedKind(t, SlackSendMessageOperation, nil)
	service := NewService(newAPIFakeStore(), Config{BaseURL: "https://pdw.example.com"})
	request := Request{ID: "req-1", Status: StatusPendingReview, Mutations: []Mutation{m}}
	if row := service.reviewJSON(request)["mutations"].([]map[string]any)[0]; row["edit"] == nil {
		t.Error("a waiting review has no editor")
	}
	if row := service.requestJSON(request, true)["mutations"].([]map[string]any)[0]; row["edit"] != nil {
		t.Error("what the other readers get has an editor")
	}
	request.Status, request.Mutations[0].Status = "approved", "approved"
	if row := service.reviewJSON(request)["mutations"].([]map[string]any)[0]; row["edit"] != nil {
		t.Error("a decided request has an editor")
	}
}

// editedFixture is what the queue holds after an edit of each kind a worker
// carries out. tests/test_edited_mutations.py hands the same file to the real
// Python executors, and the Mac's workers read it in their own tests, so an
// editor cannot store what its worker does not take.
// UPDATE_EDITED_MUTATIONS=1 writes it again.
const editedFixture = "../../../tests/fixtures/edited_mutations.json"

func TestEditedPayloadsAreTheOnesTheWorkersAreTestedWith(t *testing.T) {
	t.Parallel()
	newYork := func(at string) map[string]any { return map[string]any{"dateTime": at, "timeZone": "America/New_York"} }
	got := map[string]any{}
	for name, tc := range map[string]struct {
		kind   string
		raw    map[string]any
		fields map[string]any
	}{
		"email draft": {GmailSendEmailOperation, map[string]any{"account": "user@example.com", "delivery_mode": "draft", "message": map[string]any{
			"to": []any{"alex@example.com"}, "subject": "Example", "body_text": "First draft"}},
			map[string]any{"message.subject": "Example, edited", "message.cc": []any{"jordan@example.com"}}},
		"slack": {SlackSendMessageOperation, map[string]any{"account": "example", "conversation_id": "C1", "text": "First draft"}, map[string]any{"text": "Edited words"}},
		"event": {CalendarCreateEventOperation, eventExample, map[string]any{"event.summary": "Example dinner", "event.location": "",
			"event.start": newYork("2027-01-05T18:00"), "event.end": newYork("2027-01-05T19:30"), "event.attendees": []any{map[string]any{"email": "sam@example.com"}}}},
		"all-day event": {CalendarCreateEventOperation, eventExample, map[string]any{"event.start": map[string]any{"date": "2027-01-05"}, "event.end": map[string]any{"date": "2027-01-07"}}},
		"event change": {CalendarUpdateEventOperation, patchExample(map[string]any{"summary": "Moved", "location": "Room 2", "description": "Example"}),
			map[string]any{"patch.location": nil, "patch.description": "", "send_updates": "all"}},
		"event deletion": {CalendarDeleteEventOperation, map[string]any{"account": "user@example.com", "calendar_id": "primary", "event_id": "event-1"}, map[string]any{"send_updates": "none"}},
		"thermostat": {ResideoSetThermostatOperation, map[string]any{"device_id": "device-1", "heat_setpoint": 68, "reason": "an example"},
			map[string]any{"heat_setpoint": nil, "cool_setpoint": 74.5, "hold": "permanent"}},
	} {
		raw, _ := json.Marshal(tc.raw)
		var copied map[string]any
		_ = json.Unmarshal(raw, &copied)
		after, _, err := ApplyEdit(context.Background(), storedKind(t, tc.kind, copied), EditMutationInput{Fields: tc.fields}, asIs)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		got[name] = map[string]any{"provider": after.Provider, "operation": after.Operation, "payload_json": after.Payload}
	}
	for _, k := range organizedKinds() {
		after, _, err := ApplyEdit(context.Background(), storedKind(t, k.kind, k.proposal()), EditMutationInput{Fields: k.fields}, asIs)
		if err != nil {
			t.Fatalf("%s: %v", k.name, err)
		}
		got[k.name] = map[string]any{"provider": after.Provider, "operation": after.Operation, "payload_json": after.Payload}
	}
	encoded, _ := json.MarshalIndent(got, "", "  ")
	encoded = append(encoded, '\n')
	if os.Getenv("UPDATE_EDITED_MUTATIONS") != "" {
		if err := os.WriteFile(editedFixture, encoded, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if want, err := os.ReadFile(editedFixture); err != nil || string(want) != string(encoded) {
		t.Fatalf("%s is not what the editors store (%v). Now:\n%s", editedFixture, err, encoded)
	}
}
