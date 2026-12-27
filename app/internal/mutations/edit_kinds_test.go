package mutations

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
)

// organizedKind is one edit of a label, filter, contact, note or Drive request:
// as proposed, what a reviewer changes, and what is stored then. wrong is a
// value the form refuses and fixed a field no edit may name.
type organizedKind struct {
	name, kind  string
	raw, fields map[string]any
	want        map[string]any // by path; nil is a field that must be gone
	title       string         // in the title PDW writes
	wrong       map[string]any
	wrongField  string
	fixed       string
}

const kindsAccount = "user@example.com"

func rows(items ...map[string]any) []any {
	out := make([]any, len(items))
	for i, item := range items {
		out[i] = item
	}
	return out
}

func organizedKinds() []organizedKind {
	entry := func(value, label string) map[string]any { return map[string]any{"value": value, "label": label} }
	typed := func(value, label string) map[string]any { return map[string]any{"value": value, "type": label} }
	shared := func(email, role string, notify bool) map[string]any {
		return map[string]any{"permission_type": "user", "email_address": email, "role": role, "send_notification_email": notify}
	}
	return []organizedKind{
		{"conversation labels", GmailModifyThreadLabelsOperation,
			map[string]any{"thread_ids": []any{"thread-1"}, "add_labels": []any{"Example Label"}, "create_and_add_labels": []any{"Example New"}, "remove_labels": []any{"UNREAD"}},
			map[string]any{"add_labels": []any{"Second Label", " ", "Second Label"}, "create_and_add_labels": []any{}},
			map[string]any{"add_labels": []any{"Second Label"}, "remove_labels": []any{"UNREAD"}, "thread_ids": []any{"thread-1"}}, "",
			map[string]any{"add_labels": []any{"unread"}}, "add_labels", "thread_ids"},
		{"filter", GmailCreateFilterOperation,
			map[string]any{"criteria": map[string]any{"from": "shop@example.com", "has_attachment": true}, "action": map[string]any{"skip_inbox": true, "add_labels": []any{"Example Label"}}},
			map[string]any{"criteria.from": "store@example.com", "criteria.has_attachment": false, "criteria.size": 1048576.0, "criteria.size_comparison": "larger", "action.skip_inbox": false, "action.mark_read": true, "action.category": "updates", "action.add_labels": []any{"Second Label"}},
			map[string]any{"criteria": map[string]any{"from": "store@example.com", "size": 1048576, "size_comparison": "larger"}, "action": map[string]any{"mark_read": true, "category": "updates", "add_labels": []any{"Second Label"}}},
			"From store@example.com, Larger than 1 MB → mark read",
			map[string]any{"criteria.from": "", "criteria.has_attachment": false}, "", "action.forward"},
		{"replaced filter", GmailReplaceFilterOperation,
			map[string]any{"filter_id": "filter-1", "criteria": map[string]any{"from": "old@example.com"}, "action": map[string]any{"skip_inbox": true, "mark_read": true}},
			map[string]any{"criteria.subject": "Example", "action.mark_read": false},
			map[string]any{"filter_id": "filter-1", "criteria": map[string]any{"from": "old@example.com", "subject": "Example"}, "action": map[string]any{"skip_inbox": true},
				"expected_filter": map[string]any{"action": map[string]any{"removeLabelIds": []any{"INBOX"}}, "criteria": map[string]any{"from": "old@example.com"}}},
			`Subject has "Example"`,
			map[string]any{"criteria.size": 10.0}, "criteria.size", "expected_filter"},
		{"label", GmailCreateLabelOperation,
			map[string]any{"name": "Example Receipts", "color": map[string]any{"background_color": "#16a766", "text_color": "#ffffff"}},
			map[string]any{"name": " Example/Receipts ", "color": nil, "label_list_visibility": "labelShowIfUnread", "message_list_visibility": "hide"},
			map[string]any{"name": "Example/Receipts", "color": nil, "label_list_visibility": "labelShowIfUnread", "message_list_visibility": "hide"}, "Example/Receipts",
			map[string]any{"color": map[string]any{"background_color": "#123456", "text_color": "#ffffff"}}, "color", "account"},
		{"changed label", GmailUpdateLabelOperation,
			map[string]any{"label": "Example Label", "new_name": "Example Renamed"},
			map[string]any{"new_name": "", "color": map[string]any{"background_color": "#16A766", "text_color": "#ffffff"}},
			map[string]any{"label": "Example Label", "label_id": "Label_7", "expected_name": "Example Label", "new_name": nil, "color": map[string]any{"background_color": "#16a766", "text_color": "#ffffff"}}, `Update Gmail label "Example Label"`,
			map[string]any{"new_name": "Inbox"}, "new_name", "expected_name"},
		{"new Google contact", GooglePeopleContactsOperation,
			map[string]any{"operations": rows(map[string]any{"op": "create_contact", "client_op_id": "example-1", "person": map[string]any{
				"names": rows(map[string]any{"givenName": "Alex", "familyName": "Rivera", "displayName": "Alex Rivera"}), "relations": rows(map[string]any{"person": "Sam"}),
				"phoneNumbers": rows(map[string]any{"value": "+1 555 555 0101", "canonicalForm": "+15555550101", "type": "mobile"})}})},
			map[string]any{"operations.0.person.names": rows(map[string]any{"givenName": "Alexis", "familyName": "Rivera", "displayName": "Alex Rivera"}),
				"operations.0.person.phoneNumbers":   rows(map[string]any{"value": "+1 555 555 0102", "canonicalForm": "+15555550101", "type": "mobile"}),
				"operations.0.person.emailAddresses": rows(typed("alex@example.com", "work"), typed(" ", "")),
				"operations.0.person.birthdays":      "05-04", "operations.0.person.biographies": "Met at an example"},
			map[string]any{"operations.0.client_op_id": "example-1", "operations.0.person": map[string]any{
				"names": rows(map[string]any{"givenName": "Alexis", "familyName": "Rivera", "displayName": "Alexis Rivera"}), "relations": rows(map[string]any{"person": "Sam"}),
				"phoneNumbers": rows(typed("+1 555 555 0102", "mobile")), "emailAddresses": rows(typed("alex@example.com", "work")),
				"birthdays": rows(map[string]any{"date": map[string]any{"month": 5, "day": 4}}), "biographies": rows(map[string]any{"value": "Met at an example"})}}, "",
			map[string]any{"operations.0.person.emailAddresses": rows(typed("alex", ""))}, "operations.0.person.emailAddresses", "operations.0.op"},
		{"changed Google contact", ContactsBatchMutationOperation,
			map[string]any{"operations": rows(map[string]any{"op": "update_contact", "client_op_id": "example-2", "resource_name": "people/example", "etag": "etag-1",
				"update_person_fields": []any{"emailAddresses", "organizations", "nicknames", "biographies"},
				"person": map[string]any{"emailAddresses": rows(map[string]any{"value": "alex@example.com", "type": "home", "metadata": map[string]any{"primary": true}}, typed("old@example.com", "")),
					"organizations": rows(map[string]any{"name": "Example Co", "title": "Lead"}), "nicknames": rows(map[string]any{"value": "Al"})}})},
			map[string]any{"operations.0.person.emailAddresses": rows(map[string]any{"value": "alexis@example.com", "type": "home", "metadata": map[string]any{"primary": true}}, typed("sam@example.com", "work")),
				"operations.0.person.organizations": []any{}, "operations.0.clear_person_fields": []any{}},
			map[string]any{"operations.0": map[string]any{"op": "update_contact", "client_op_id": "example-2", "resource_name": "people/example", "expected_etag": "etag-1",
				"update_person_fields": []any{"emailAddresses", "nicknames"},
				"person": map[string]any{"resourceName": "people/example", "etag": "etag-1", "nicknames": rows(map[string]any{"value": "Al"}),
					"emailAddresses": rows(map[string]any{"value": "alexis@example.com", "type": "home", "metadata": map[string]any{"primary": true}}, typed("sam@example.com", "work"))}}}, "",
			map[string]any{"operations.0.person.emailAddresses": rows(map[string]any{"value": "alex@example.com", "metadata": map[string]any{"primary": false}})}, "operations.0.person.emailAddresses", "operations.0.expected_etag"},
		{"new note", AppleNotesCreateNoteOperation,
			map[string]any{"name": "Example note", "folder": "Example Folder", "body": "First line"},
			map[string]any{"name": "Edited note", "folder": "Other Folder", "body": "First line\nSecond line"},
			map[string]any{"name": "Edited note", "folder": "Other Folder", "body": "First line\nSecond line", "append_body": ""}, "Edited note",
			map[string]any{"body": "  "}, "body", "append_body"},
		{"added to a note", AppleNotesUpdateNoteOperation,
			map[string]any{"note_id": "x-coredata://EXAMPLE/ICNote/p1", "append_body": "One more line"},
			map[string]any{"append_body": "Two more lines"},
			map[string]any{"note_id": "x-coredata://EXAMPLE/ICNote/p1", "append_body": "Two more lines", "body": "", "name": ""}, "",
			map[string]any{"append_body": ""}, "append_body", "body"},
		{"replaced note", AppleNotesUpdateNoteOperation,
			map[string]any{"note_id": "x-coredata://EXAMPLE/ICNote/p1", "body": "All of it", "name": "Example note"},
			map[string]any{"body": "All of it, edited", "name": ""},
			map[string]any{"note_id": "x-coredata://EXAMPLE/ICNote/p1", "body": "All of it, edited", "append_body": "", "name": ""}, "Update note x-coredata",
			map[string]any{"body": 3.0}, "body", "append_body"},
		{"new card", AppleContactsCreateContactOperation,
			map[string]any{"contact": map[string]any{"given_name": "Alex", "job_title": "Lead", "emails": rows(entry("alex@example.com", "home"))}},
			map[string]any{"contact.given_name": "Alexis", "contact.job_title": "", "contact.emails": rows(entry("alexis@example.com", "work")), "contact.note": "Example"},
			map[string]any{"contact": map[string]any{"given_name": "Alexis", "emails": rows(entry("alexis@example.com", "work")), "note": "Example"}}, "Alexis",
			map[string]any{"contact.given_name": ""}, "", "contact.append_note"},
		{"changed card", AppleContactsUpdateContactOperation,
			map[string]any{"card_id": appleCard, "contact": map[string]any{"organization": "Example Co", "phones": rows(entry("+1 555 555 0101", "mobile"))}, "remove": map[string]any{"emails": []any{"old@example.com", "alex@example.com"}}},
			map[string]any{"contact.organization": "", "contact.family_name": "Rivera", "contact.phones": rows(entry("+1 555 555 0102", "mobile")), "contact.append_note": "Example", "remove.emails": []any{"old@example.com"}},
			map[string]any{"card_id": appleCard, "contact": map[string]any{"family_name": "Rivera", "phones": rows(entry("+1 555 555 0102", "mobile")), "append_note": "Example"}, "remove": map[string]any{"emails": []any{"old@example.com"}}}, "Update contact: Rivera",
			map[string]any{"remove.emails": []any{"another@example.com"}}, "remove.emails", "contact.note"},
		{"merged cards", AppleContactsMergeContactsOperation,
			map[string]any{"keep_card_id": appleCard, "merge_card_ids": []any{otherAppleCard}, "contact": map[string]any{"nickname": "Al"}},
			map[string]any{"contact.nickname": "Lex", "contact.urls": rows(entry("https://example.com", "home"))},
			map[string]any{"keep_card_id": appleCard, "merge_card_ids": []any{otherAppleCard}, "contact": map[string]any{"nickname": "Lex", "urls": rows(entry("https://example.com", "home"))},
				"evidence": rows(map[string]any{"card_id": otherAppleCard, "emails": []any{"alex@example.com"}, "phones": []any{}})}, "Merge 2 contact cards",
			map[string]any{"contact.phones": rows(entry("555", ""))}, "contact.phones", "evidence"},
		{"upload", GoogleDriveUploadFileOperation,
			map[string]any{"name": "report.txt", "parent_id": "folder-1", "mime_type": "text/plain", "data_base64": "aGVsbG8="},
			map[string]any{"name": "Example report.txt"},
			map[string]any{"name": "Example report.txt", "parent_id": "folder-1", "mime_type": "text/plain", "size_bytes": 5, "staging_key": "pending/sha256/example/upload-1",
				"sha256": "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824", "data_base64": nil}, "",
			map[string]any{"name": "a/b.txt"}, "name", "staging_key"},
		{"folder", GoogleDriveCreateFolderOperation,
			map[string]any{"name": "Example", "parent_id": "folder-1", "initial_permissions": rows(shared("alex@example.com", "writer", true), shared("jordan@example.com", "reader", true))},
			map[string]any{"name": "Example folder", "initial_permissions": rows(shared("alex@example.com", "reader", false))},
			map[string]any{"name": "Example folder", "parent_id": "folder-1", "initial_permissions": rows(shared("alex@example.com", "reader", false))}, "",
			map[string]any{"initial_permissions": rows(shared("sam@example.com", "reader", false))}, "initial_permissions", "parent_id"},
		{"share", GoogleDriveAddPermissionOperation,
			map[string]any{"file_id": "file-1", "permission_type": "user", "email_address": "alex@example.com", "role": "writer", "send_notification_email": true},
			map[string]any{"role": "commenter", "send_notification_email": false},
			map[string]any{"file_id": "file-1", "permission_type": "user", "email_address": "alex@example.com", "role": "commenter", "send_notification_email": false}, "",
			map[string]any{"role": "owner"}, "role", "email_address"},
		{"access", GoogleDriveUpdatePermissionOperation,
			map[string]any{"file_id": "file-1", "permission_id": "permission-1", "permission_type": "user", "email_address": "alex@example.com", "expected_role": "reader", "role": "writer"},
			map[string]any{"role": "commenter"},
			map[string]any{"file_id": "file-1", "permission_id": "permission-1", "permission_type": "user", "email_address": "alex@example.com", "expected_role": "reader", "role": "commenter"}, "",
			map[string]any{"role": "reader"}, "role", "expected_role"},
	}
}

func (k organizedKind) proposal() map[string]any {
	raw := cloneJSONMap(k.raw)
	raw["account"], raw["reason"] = kindsAccount, "an example"
	return raw
}

// holds fails unless payload has what the edit was to store, and nothing where
// it was to store nothing.
func (k organizedKind) holds(t *testing.T, where string, payload map[string]any) {
	t.Helper()
	for path, want := range k.want {
		got, has := valueAtPath(payload, path)
		a, _ := json.Marshal(got)
		b, _ := json.Marshal(want)
		if !jsonEqual(got, want) || (want == nil && has) {
			t.Errorf("%s holds %s = %s, want %s", where, path, a, b)
		}
	}
}

func refusal(t *testing.T, err error) (int, string) {
	t.Helper()
	var refused *EditError
	if !errors.As(err, &refused) || refused.Message == "" {
		t.Fatalf("not refused as an edit: %#v", err)
	}
	blamed := refused.Field
	for path := range refused.Fields {
		blamed = path
	}
	return refused.HTTPStatus, blamed
}

func TestLabelContactNoteAndDriveEditsAreStoredByTheirRules(t *testing.T) {
	t.Parallel()
	seen := map[string]bool{}
	for _, k := range organizedKinds() {
		seen[k.kind] = true
		t.Run(k.name, func(t *testing.T) {
			before := storedKind(t, k.kind, k.proposal())
			// Merged into the row, never written over it: a key no form knows
			// is still there after the edit.
			// Drive takes no such key in the first place.
			if before.Provider != GoogleDriveProvider {
				before.Payload["kept"] = "as proposed"
			}
			original, _ := json.Marshal(before)
			after, changes, err := ApplyEdit(context.Background(), before, EditMutationInput{Fields: k.fields}, asIs)
			if err != nil || len(changes) == 0 {
				t.Fatalf("%v, %v", err, changes)
			}
			k.holds(t, "the payload", after.Payload)
			if after.Payload["kept"] != before.Payload["kept"] {
				t.Error("the edit dropped what it does not know")
			}
			if !strings.Contains(after.Title, k.title) {
				t.Errorf("title %q does not say %q", after.Title, k.title)
			}
			if mapFromAny(after.Preview[editSpecs[k.kind].Preview])["edited"] != true {
				t.Errorf("the preview does not say it was edited: %v", after.Preview)
			}
			if now, _ := json.Marshal(before); string(now) != string(original) {
				t.Error("the edit changed the mutation it was given")
			}
			before.Title = "A title of my own"
			if after, _, _ := ApplyEdit(context.Background(), before, EditMutationInput{Fields: k.fields}, asIs); after.Title != "A title of my own" {
				t.Errorf("the edit replaced a written title with %q", after.Title)
			}

			// A form that is saved as it was opened changes nothing.
			same := map[string]any{}
			for _, field := range editSpecs[k.kind].Fields(before) {
				if value, has := valueAtPath(before.Payload, field.Path); has && field.Widget != widgetText && field.Widget != widgetTextarea {
					same[field.Path] = value
				} else if field.Value != nil {
					same[field.Path] = field.Value
				}
			}
			if _, changes, err := ApplyEdit(context.Background(), before, EditMutationInput{Fields: same}, asIs); err != nil || len(changes) != 0 {
				t.Errorf("saved as it was: %v, %v", err, changes)
			}

			_, _, err = ApplyEdit(context.Background(), before, EditMutationInput{Fields: k.wrong}, asIs)
			if status, field := refusal(t, err); status != 422 || field != k.wrongField {
				t.Errorf("a wrong value: %d blaming %q (%v), want %q", status, field, err, k.wrongField)
			}
			for _, path := range []string{k.fixed, "account"} {
				_, _, err = ApplyEdit(context.Background(), before, EditMutationInput{Fields: map[string]any{path: "another"}}, asIs)
				if status, field := refusal(t, err); status != 400 || field != path || !strings.Contains(err.Error(), "cannot be edited: ") {
					t.Errorf("%s: %d blaming %q: %v", path, status, field, err)
				}
			}
			if editSpecs[k.kind].Lookup {
				if _, _, err := ApplyEdit(context.Background(), before, EditMutationInput{Fields: k.fields}, nil); err == nil {
					t.Error("an edit that needs the warehouse was taken without it")
				}
			}
		})
	}
	if len(seen) != 16 {
		t.Errorf("%d kinds, want all 16", len(seen))
	}
}

// What a form offers follows what was proposed: how a note is written, a
// contact that is deleted, the people a file is shared with.
func TestAFormOffersOnlyWhatTheChangeHolds(t *testing.T) {
	t.Parallel()
	paths := func(kind string, raw map[string]any) []string {
		out := []string{}
		descriptor := editDescriptor(storedKind(t, kind, raw))
		fields, _ := descriptor["fields"].([]editField)
		for _, field := range fields {
			out = append(out, field.Path)
		}
		if len(out) == 0 && descriptor["nothing"] == "" {
			t.Errorf("%s has neither a form nor a reason", kind)
		}
		return out
	}
	note := func(more map[string]any) map[string]any {
		more["account"], more["note_id"] = kindsAccount, "x-coredata://EXAMPLE/ICNote/p1"
		return more
	}
	contact := func(op map[string]any) map[string]any {
		op["resource_name"], op["etag"] = "people/example", "etag-1"
		return map[string]any{"account": kindsAccount, "operations": rows(op)}
	}
	for name, tc := range map[string]struct {
		kind string
		raw  map[string]any
		want []string
	}{
		"a new title":        {AppleNotesUpdateNoteOperation, note(map[string]any{"name": "Example"}), []string{"name"}},
		"an added line":      {AppleNotesUpdateNoteOperation, note(map[string]any{"append_body": "Example"}), []string{"name", "append_body"}},
		"a replaced note":    {AppleNotesUpdateNoteOperation, note(map[string]any{"body": "Example"}), []string{"name", "body"}},
		"a deleted contact":  {GooglePeopleContactsOperation, contact(map[string]any{"op": "delete_contact"}), []string{}},
		"a contact's emails": {GooglePeopleContactsOperation, contact(map[string]any{"op": "update_contact", "person": map[string]any{"emailAddresses": rows(map[string]any{"value": "alex@example.com"})}}), []string{"operations.0.person.emailAddresses"}},
		"a field Google is not asked to change": {GooglePeopleContactsOperation, contact(map[string]any{"op": "update_contact", "update_person_fields": []any{"emailAddresses"},
			"person": map[string]any{"emailAddresses": rows(map[string]any{"value": "alex@example.com"}), "phoneNumbers": rows(map[string]any{"value": "+1 555 555 0101"})}}), []string{"operations.0.person.emailAddresses"}},
		"an open link": {GoogleDriveAddPermissionOperation, map[string]any{"account": kindsAccount, "file_id": "file-1", "permission_type": "anyone", "role": "reader", "send_notification_email": false},
			[]string{"role"}},
		"an unshared folder": {GoogleDriveCreateFolderOperation, map[string]any{"account": kindsAccount, "name": "Example", "parent_id": "folder-1"}, []string{"name"}},
	} {
		if got := paths(tc.kind, tc.raw); !slices.Equal(got, tc.want) {
			t.Errorf("%s offers %q, want %q", name, got, tc.want)
		}
	}
	// Emptying a contact's only field leaves nothing to do.
	m := storedKind(t, GooglePeopleContactsOperation, contact(map[string]any{"op": "update_contact", "person": map[string]any{"emailAddresses": rows(map[string]any{"value": "alex@example.com"})}}))
	if _, _, err := ApplyEdit(context.Background(), m, EditMutationInput{Fields: map[string]any{"operations.0.person.emailAddresses": []any{}}}, asIs); err == nil || !strings.Contains(err.Error(), "nothing to change") {
		t.Errorf("an empty change: %v", err)
	}
	if fields := editSpecs[GooglePeopleContactsOperation].Fields(m); !strings.Contains(fields[0].Warning, "whole list") {
		t.Errorf("the form does not say the whole list is sent: %q", fields[0].Warning)
	}
}

// Google replaces each field a change names whole, so a part left blank is gone
// from the contact, and the form says so. Only a field left wholly blank stays
// the contact's own.
func TestAContactsFormSaysWhatABlankPartDoes(t *testing.T) {
	t.Parallel()
	person := map[string]any{"names": rows(map[string]any{"givenName": "Alex", "middleName": "Q", "familyName": "Rivera"}), "organizations": rows(map[string]any{"name": "Example Co", "title": "Lead"}),
		"emailAddresses": rows(map[string]any{"value": "alex@example.com", "type": "work"}), "biographies": rows(map[string]any{"value": "Example"})}
	before := storedKind(t, GooglePeopleContactsOperation, map[string]any{"account": kindsAccount, "operations": rows(map[string]any{"op": "update_contact", "resource_name": "people/example", "etag": "etag-1", "person": person})})
	for _, field := range editSpecs[before.Operation].Fields(before) {
		if len(field.Columns) > 1 && (!strings.Contains(field.Warning, "left blank") || !strings.Contains(field.Warning, "taken off") || !strings.Contains(field.Warning, "leave the contact's own")) {
			t.Errorf("%s does not say what a blank part does: %q", field.Path, field.Warning)
		}
		if len(field.Columns) == 0 && !strings.Contains(field.Warning, googleBlankWarning) {
			t.Errorf("%s does not say what a blank does: %q", field.Path, field.Warning)
		}
	}
	after, _, err := ApplyEdit(context.Background(), before, EditMutationInput{Fields: map[string]any{
		"operations.0.person.names":         rows(map[string]any{"givenName": "Alex", "middleName": "", "familyName": "Rivera"}),
		"operations.0.person.organizations": rows(map[string]any{"name": "Example Co", "title": " "}),
	}}, asIs)
	if err != nil {
		t.Fatal(err)
	}
	for path, want := range map[string]any{
		"operations.0.person.names":         rows(map[string]any{"givenName": "Alex", "familyName": "Rivera", "displayName": "Alex Rivera"}),
		"operations.0.person.organizations": rows(map[string]any{"name": "Example Co"}),
		"operations.0.update_person_fields": []any{"biographies", "emailAddresses", "names", "organizations"},
	} {
		if got, _ := valueAtPath(after.Payload, path); !jsonEqual(got, want) {
			t.Errorf("%s = %v, want %v", path, got, want)
		}
	}
	// Every part blank: the name is no longer part of the change.
	after, _, err = ApplyEdit(context.Background(), before, EditMutationInput{Fields: map[string]any{"operations.0.person.names": rows(map[string]any{"givenName": "", "middleName": "", "familyName": ""})}}, asIs)
	if err != nil {
		t.Fatal(err)
	}
	if mask, _ := valueAtPath(after.Payload, "operations.0.update_person_fields"); slices.Contains(stringSliceFromAny(mask), "names") {
		t.Errorf("a wholly blank name is still sent: %v", mask)
	}
}

// A row goes back as it is stored, with only its columns changed: a key no form
// shows is not saved, even an empty one.
func TestAnEditedRowKeepsOnlyWhatIsStoredAndItsColumns(t *testing.T) {
	t.Parallel()
	field := editField{Path: "emails", Label: "Emails", Add: true, Columns: typedColumns("Email")}
	metadata := map[string]any{"primary": true}
	stored := rows(map[string]any{"value": "alex@example.com", "metadata": metadata}, map[string]any{"value": "sam@example.com"})
	edited, err := editRows(stored, rows(
		map[string]any{"value": "alexis@example.com", "metadata": metadata, "anything": nil},
		map[string]any{"value": "sam@example.com", "anything": ""},
	), field)
	if err != nil {
		t.Fatal(err)
	}
	got, _ := json.Marshal([]map[string]any{edited[0].Row, edited[1].Row})
	if want := `[{"metadata":{"primary":true},"value":"alexis@example.com"},{"value":"sam@example.com"}]`; string(got) != want {
		t.Errorf("stored %s, want %s", got, want)
	}
	if !edited[0].Changed || edited[1].Changed {
		t.Errorf("changed: %v %v", edited[0].Changed, edited[1].Changed)
	}
	if _, err := editRows(stored, rows(stored[0].(map[string]any), stored[1].(map[string]any), map[string]any{"value": "new@example.com", "anything": nil}), field); err == nil {
		t.Error("a new row with an unknown key was taken")
	}
}

// The database cannot hold a NUL, so an edit with one is refused as wrong
// rather than failing as it is saved.
func TestATextWithANULIsRefused(t *testing.T) {
	t.Parallel()
	note := storedKind(t, AppleNotesCreateNoteOperation, map[string]any{"account": kindsAccount, "body": "Example"})
	labels := storedKind(t, GmailModifyThreadLabelsOperation, map[string]any{"account": kindsAccount, "thread_ids": []any{"thread-1"}, "add_labels": []any{"Example Label"}})
	for path, tc := range map[string]struct {
		m     Mutation
		value any
	}{"body": {note, "Exam\x00ple"}, "add_labels": {labels, []any{"Example", "La\x00bel"}}} {
		_, _, err := ApplyEdit(context.Background(), tc.m, EditMutationInput{Fields: map[string]any{path: tc.value}}, asIs)
		if err == nil {
			t.Errorf("%s was taken", path)
			continue
		}
		if status, field := refusal(t, err); status != 422 || field != path {
			t.Errorf("%s: %d blaming %q: %v", path, status, field, err)
		}
	}
}

// A label or filter is judged with the rest of its request: nothing it leaves
// behind may name a label that no longer arrives, and the refusal says which.
func TestALabelOrFilterEditIsCheckedAgainstTheRestOfItsRequest(t *testing.T) {
	t.Parallel()
	mailbox := gmailMailbox{labels: []gmailLabelRow{{ID: "Label_7", Name: "Example Label", Type: "user"}}}
	change := func(kind, title string, payload map[string]any) Mutation {
		return Mutation{Operation: kind, Provider: "gmail", Account: kindsAccount, Title: title, Payload: payload}
	}
	filter := func(title, key, label string) Mutation {
		return change(GmailCreateFilterOperation, title, map[string]any{"criteria": map[string]any{"from": title + "@example.com"}, "action": map[string]any{key: []any{label}}})
	}
	newLabel := func(name string) Mutation {
		return change(GmailCreateLabelOperation, "the label", map[string]any{"name": name})
	}
	rename := func(name string) Mutation {
		return change(GmailUpdateLabelOperation, "the rename", map[string]any{"label_id": "Label_7", "expected_name": "Example Label", "new_name": name})
	}
	remove := change(GmailDeleteLabelOperation, "the deletion", map[string]any{"label": "Example Label", "label_id": "Label_7", "expected_name": "Example Label"})
	threadGets := func(key, label string) Mutation {
		return change(GmailModifyThreadLabelsOperation, "the thread", map[string]any{key: []any{label}})
	}
	thread := change(GmailModifyThreadLabelsOperation, "the thread", map[string]any{"add_labels": []any{"Example New"}})
	for name, tc := range map[string]struct {
		before, after Mutation
		others        []Mutation
		says          string // "" is taken
	}{
		"a new label its filter uses":           {newLabel("Example New"), newLabel("Example Other"), []Mutation{filter("the filter", "add_labels", "example new")}, "the filter"},
		"a new label a conversation gets":       {newLabel("Example New"), newLabel("Example Other"), []Mutation{thread}, "the thread"},
		"a new label nothing uses":              {newLabel("Example New"), newLabel("Example Other"), []Mutation{filter("the filter", "add_labels", "Example Label")}, ""},
		"another case of the same name":         {newLabel("Example New"), newLabel("EXAMPLE NEW"), []Mutation{filter("the filter", "add_labels", "Example New")}, ""},
		"a rename of a label a filter uses":     {rename(""), rename("Example Other"), []Mutation{filter("the filter", "add_labels", "Example Label")}, "the filter"},
		"a rename put back":                     {rename("Example Other"), rename(""), []Mutation{filter("the filter", "add_labels", "Example Label")}, ""},
		"a name another change takes":           {newLabel("Example New"), newLabel("Example Other"), []Mutation{rename("example other")}, "the rename"},
		"a filter that made another's label":    {filter("the first", "create_and_add_labels", "Example New"), filter("the first", "add_labels", "Example Label"), []Mutation{filter("the filter", "remove_labels", "Example New")}, "the filter"},
		"a filter naming a label being renamed": {filter("the first", "add_labels", "UNREAD"), filter("the first", "add_labels", "example label"), []Mutation{rename("Example Other")}, "the rename"},
		"a filter making what a rename makes":   {filter("the first", "add_labels", "UNREAD"), filter("the first", "create_and_add_labels", "Example Other"), []Mutation{rename("Example Other")}, "the rename"},
		"a thread naming a label being renamed": {threadGets("remove_labels", "UNREAD"), threadGets("remove_labels", "Example Label"), []Mutation{rename("Example Other")}, "the rename"},
		"a label that only changes its color":   {filter("the first", "add_labels", "UNREAD"), filter("the first", "add_labels", "Example Label"), []Mutation{rename("")}, ""},
		"a filter naming a label being deleted": {filter("the first", "add_labels", "UNREAD"), filter("the first", "add_labels", "example label"), []Mutation{remove}, "the deletion"},
		"a filter naming it by its id":          {filter("the first", "add_labels", "UNREAD"), filter("the first", "remove_labels", "Label_7"), []Mutation{remove}, "the deletion"},
		"a filter making it again":              {filter("the first", "add_labels", "UNREAD"), filter("the first", "create_and_add_labels", "Example Label"), []Mutation{remove}, "the deletion"},
		"a thread naming a label being deleted": {threadGets("add_labels", "UNREAD"), threadGets("add_labels", "Example Label"), []Mutation{remove}, "the deletion"},
		"a thread that named it as proposed":    {threadGets("add_labels", "Example Label"), change(GmailModifyThreadLabelsOperation, "the thread", map[string]any{"add_labels": []any{"Example Label"}, "remove_labels": []any{"UNREAD"}}), []Mutation{remove}, ""},
		"a filter that named it as proposed":    {filter("the first", "add_labels", "Example Label"), filter("the second", "add_labels", "Example Label"), []Mutation{rename("Example Other")}, ""},
		"a rename to what a filter makes":       {rename("Example Other"), rename("Example New"), []Mutation{filter("the filter", "create_and_add_labels", "Example New")}, "the filter"},
		"a filter another change already makes": {filter("the first", "add_labels", "Example Label"), filter("the filter", "add_labels", "Example Label"), []Mutation{filter("the filter", "create_and_add_labels", "EXAMPLE LABEL")}, "the filter"},
	} {
		err := checkGmailSiblings(tc.after, tc.before, tc.others, mailbox)
		switch {
		case tc.says == "" && err != nil:
			t.Errorf("%s: %v", name, err)
		case tc.says != "" && (err == nil || !strings.Contains(err.Error(), tc.says)):
			t.Errorf("%s: %v, want it to name %q", name, err, tc.says)
		}
	}
}
