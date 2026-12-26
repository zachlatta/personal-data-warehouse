package mutations

import (
	"context"
	"fmt"
	"net/http"
	"net/mail"
	"slices"
	"strings"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/contactmerge"
)

// Editing a contact, in Google or on an Apple card. Which contact it is, and
// what it looked like when the change was proposed, never move. A field left
// wholly blank is not part of the change. Google replaces each field that is
// sent whole, so a part left blank in one is gone from the contact.

const contactVersionReason = "it is the version of the contact this change was written against"

// --- Google -----------------------------------------------------------------

const (
	googleContactOp     = "operations.0."
	googleContactPerson = googleContactOp + "person."
	googleListWarning   = "This is the contact's whole list: anything not on it, or left blank in it, is taken off. Empty the list to leave the contact's own."
	googleNameWarning   = "This is the contact's whole name: a part left blank is taken off. Empty every part to leave the contact's own."
	googleBlankWarning  = "Blank leaves the contact's own."
)

func typedColumns(value string) []editColumn {
	return []editColumn{{Key: "value", Label: value, Widget: widgetText}, {Key: "type", Label: "Label", Widget: widgetText}}
}

// googleContactFields are the parts of a Google contact a form can show, in the
// order it shows them. Any other part of a proposed contact stays as proposed.
var googleContactFields = []editField{
	{Path: "names", Label: "Name", Widget: widgetRows, Columns: []editColumn{{Key: "givenName", Label: "First", Widget: widgetText}, {Key: "middleName", Label: "Middle", Widget: widgetText}, {Key: "familyName", Label: "Last", Widget: widgetText}}},
	{Path: "emailAddresses", Label: "Emails", Widget: widgetRows, Add: true, Columns: typedColumns("Email")},
	{Path: "phoneNumbers", Label: "Phones", Widget: widgetRows, Add: true, Columns: typedColumns("Phone")},
	{Path: "organizations", Label: "Work", Widget: widgetRows, Add: true, Columns: []editColumn{{Key: "name", Label: "Organization", Widget: widgetText}, {Key: "title", Label: "Job title", Widget: widgetText}, {Key: "department", Label: "Department", Widget: widgetText}}},
	{Path: "addresses", Label: "Addresses", Widget: widgetRows, Add: true, Columns: []editColumn{
		{Key: "streetAddress", Label: "Street", Widget: widgetText}, {Key: "extendedAddress", Label: "Apartment", Widget: widgetText}, {Key: "city", Label: "City", Widget: widgetText},
		{Key: "region", Label: "State", Widget: widgetText}, {Key: "postalCode", Label: "Postal code", Widget: widgetText}, {Key: "country", Label: "Country", Widget: widgetText}, {Key: "type", Label: "Label", Widget: widgetText}}},
	{Path: "urls", Label: "Websites", Widget: widgetRows, Add: true, Columns: typedColumns("Address")},
	{Path: "birthdays", Label: "Birthday", Widget: widgetText},
	{Path: "biographies", Label: "Notes", Widget: widgetTextarea},
}

// googleDerivedKeys are what Google works out from a row's own parts. In a row
// that changed they would still say what it was, on the card if nowhere else.
var googleDerivedKeys = []string{"displayNameLastFirst", "unstructuredName", "canonicalForm", "formattedType", "formattedValue"}

var googleContactEditSpec = editSpec{
	// The change itself is previewed as a list, which holds no mark of its own.
	Preview: "edit", Lookup: true,
	Fixed: []fixedField{
		fixedAccount,
		{Path: googleContactOp + "op", Reason: "adding, changing and deleting a contact are different requests"},
		{Path: googleContactOp + "client_op_id", Reason: "it is this change's own name"},
		{Path: googleContactOp + "resource_name", Reason: fixedTargetReason},
		{Path: googleContactOp + "expected_etag", Reason: contactVersionReason},
		{Path: googleContactOp + "update_person_fields", Reason: "it follows the fields this change holds", derived: true},
		{Path: googleContactPerson + "resourceName", Reason: fixedTargetReason},
		{Path: googleContactPerson + "etag", Reason: contactVersionReason},
	},
	Fields: googleContactEditFields,
	Apply:  applyGoogleContactEdit,
}

// googleContactOperation is the one operation a stored change holds.
func googleContactOperation(m Mutation) map[string]any {
	operations := mapSliceFromAny(m.Payload["operations"])
	if len(operations) != 1 {
		return map[string]any{} // from before each was a change of its own
	}
	return operations[0]
}

func googleContactEditFields(m Mutation) []editField {
	operation := googleContactOperation(m)
	op, person := stringFromAny(operation["op"]), mapFromAny(operation["person"])
	if op != "create_contact" && op != "update_contact" {
		return nil
	}
	update, fields := op == "update_contact", []editField{}
	mask := stringSliceFromAny(operation["update_person_fields"])
	for _, field := range googleContactFields {
		value, present := person[field.Path]
		// Another field would replace what the contact has, unseen; one the
		// change does not ask Google for would not be written at all.
		if update && (!present || !slices.Contains(mask, field.Path)) {
			continue
		}
		key := field.Path
		field.Path, field.Value = googleContactPerson+key, value
		if update {
			field.Warning = googleBlankWarning
			if field.Add {
				field.Warning = googleListWarning
			}
		}
		switch key {
		case "names":
			field.Columns, field.Add = googleNameColumns(value, field.Columns), payloadListLen(value) == 0
			if update {
				field.Warning = googleNameWarning
			}
		case "birthdays", "biographies":
			if payloadListLen(value) > 1 {
				continue // one line cannot show them all
			}
			field.Value = googleSingleText(key, value)
			if key == "birthdays" {
				field.Warning = strings.TrimSpace("As YYYY-MM-DD, or MM-DD without the year. " + field.Warning)
			}
		}
		fields = append(fields, field)
	}
	if clears := stringSliceFromAny(operation["clear_person_fields"]); len(clears) > 0 {
		fields = append(fields, editField{Path: googleContactOp + "clear_person_fields", Label: "Clears", Widget: widgetRows, Value: clears, Warning: "What the contact has in these fields is deleted. Take one out to leave the contact's own."})
	}
	return fields
}

// googleNameColumns offers a name as it was written: in parts, or whole.
func googleNameColumns(value any, parts []editColumn) []editColumn {
	for _, name := range mapSliceFromAny(value) {
		if stringFromAny(name["unstructuredName"]) != "" && stringFromAny(name["givenName"]) == "" && stringFromAny(name["familyName"]) == "" {
			return []editColumn{{Key: "unstructuredName", Label: "Full name", Widget: widgetText}}
		}
	}
	return parts
}

// googleSingleText is a birthday or the notes as one line or one box of text.
func googleSingleText(key string, value any) string {
	row := map[string]any{}
	if rows := mapSliceFromAny(value); len(rows) > 0 {
		row = rows[0]
	}
	if key == "biographies" {
		return stringFromAny(row["value"])
	}
	date := mapFromAny(row["date"])
	month, day, year := int64FromAny(date["month"]), int64FromAny(date["day"]), int64FromAny(date["year"])
	switch {
	case month == 0 || day == 0:
		return stringFromAny(row["text"])
	case year == 0:
		return fmt.Sprintf("%02d-%02d", month, day)
	}
	return fmt.Sprintf("%04d-%02d-%02d", year, month, day)
}

func applyGoogleContactEdit(m Mutation, fields map[string]any) (map[string]any, map[string]any, error) {
	operation := googleContactOperation(m)
	person, mask := mapFromAny(operation["person"]), stringSliceFromAny(operation["update_person_fields"])
	offered := map[string]editField{}
	for _, field := range googleContactEditFields(m) {
		offered[field.Path] = field
	}
	for path, value := range fields {
		if path == googleContactOp+"clear_person_fields" {
			kept, err := editTexts(operation["clear_person_fields"], value, offered[path])
			if err != nil {
				return nil, nil, err
			}
			mask = slices.DeleteFunc(mask, func(field string) bool {
				return slices.Contains(stringSliceFromAny(operation["clear_person_fields"]), field) && !slices.Contains(kept, field)
			})
			continue
		}
		key := strings.TrimPrefix(path, googleContactPerson)
		rows, err := editGooglePersonField(key, person[key], value, offered[path])
		if err != nil {
			return nil, nil, err
		}
		if len(rows) > 0 {
			person[key] = rows
			continue
		}
		delete(person, key)
		mask = slices.DeleteFunc(mask, func(field string) bool { return field == key })
	}
	update := stringFromAny(operation["op"]) == "update_contact"
	if len(mask) == 0 && update {
		return nil, nil, invalidEdit("", "This would leave nothing to change on the contact. Reject the request instead.")
	}
	next := cloneMap(operation)
	next["person"] = person
	if update {
		next["update_person_fields"] = mask
	}
	checked, err := normalizeContactOperation(next, 0)
	if err != nil {
		return nil, nil, invalidEdit("", "This contact would hold nothing. Reject the request instead.")
	}
	// Only what an edit decides goes back: the rest of the row is as stored.
	operation["person"] = person
	if update {
		operation["update_person_fields"] = checked["update_person_fields"]
		delete(operation, "clear_person_fields")
		if clears, ok := checked["clear_person_fields"]; ok {
			operation["clear_person_fields"] = clears
		}
	}
	payload := m.Payload
	payload["operations"] = []any{operation}

	was := map[string]any{}
	if rows := mapSliceFromAny(m.Preview["operations"]); len(rows) > 0 {
		was = rows[0]
	}
	view := contactOperationPreview(operation, int(int64FromAny(was["op_index"])))
	for _, key := range []string{"before", "contact_found", "current_etag", "etag_is_current"} {
		if kept, ok := was[key]; ok {
			view[key] = kept
		}
	}
	m.Preview["operations"] = []any{view}
	return payload, m.Preview, nil
}

// editGooglePersonField is one field of a contact after an edit, or nothing
// when it was emptied.
func editGooglePersonField(key string, stored, value any, field editField) ([]any, error) {
	if key == "birthdays" || key == "biographies" {
		return editGoogleSingle(key, stored, value, field)
	}
	rows, err := editRows(stored, value, field)
	if err != nil {
		return nil, err
	}
	out := []any{}
	for _, row := range rows {
		if row.Changed {
			if text := stringFromAny(row.Row["value"]); text == "" && field.Columns[0].Key == "value" {
				return nil, invalidEdit(field.Path, field.Label+": enter the "+strings.ToLower(field.Columns[0].Label)+", or take the row out.")
			}
			if key == "emailAddresses" {
				if text := stringFromAny(row.Row["value"]); !isEmailAddress(text) {
					return nil, invalidEdit(field.Path, "Not an email address: "+text)
				}
			}
			for _, derived := range googleDerivedKeys {
				if !slices.ContainsFunc(field.Columns, func(column editColumn) bool { return column.Key == derived }) {
					delete(row.Row, derived)
				}
			}
			if key == "names" {
				row.Row["displayName"] = googleDisplayName(row.Row)
			}
		}
		out = append(out, row.Row)
	}
	return out, nil
}

func isEmailAddress(text string) bool {
	parsed, err := mail.ParseAddress(text)
	return err == nil && parsed != nil && parsed.Address == text
}

func googleDisplayName(name map[string]any) string {
	if whole := stringFromAny(name["unstructuredName"]); whole != "" {
		return whole
	}
	parts := []string{}
	for _, key := range []string{"honorificPrefix", "givenName", "middleName", "familyName", "honorificSuffix"} {
		if part := stringFromAny(name[key]); part != "" {
			parts = append(parts, part)
		}
	}
	return strings.Join(parts, " ")
}

func editGoogleSingle(key string, stored, value any, field editField) ([]any, error) {
	text, isText := value.(string)
	if !isText && value != nil {
		return nil, invalidEdit(field.Path, field.Label+" must be text.")
	}
	row := map[string]any{}
	if rows := mapSliceFromAny(stored); len(rows) > 0 {
		row = rows[0]
	}
	if strings.TrimSpace(text) == "" {
		return nil, nil
	}
	if text == googleSingleText(key, stored) {
		return []any{row}, nil
	}
	if key == "biographies" {
		row["value"] = text
		return []any{row}, nil
	}
	text = strings.TrimSpace(text)
	date := map[string]any{}
	at, err := time.Parse("2006-01-02", text)
	if err == nil {
		date["year"] = at.Year()
	} else if at, err = time.Parse("2006-01-02", "2000-"+text); err != nil {
		return nil, invalidEdit(field.Path, "Enter the birthday as YYYY-MM-DD, or MM-DD without the year.")
	}
	date["month"], date["day"] = int(at.Month()), at.Day()
	delete(row, "text")
	row["date"] = date
	return []any{row}, nil
}

// lookupEditedGoogleContact shows the edited change beside the contact as it is
// now. Without the warehouse it stays beside what the proposal saw.
func (s *PostgresStore) lookupEditedGoogleContact(ctx context.Context, m Mutation) Mutation {
	operations := mapSliceFromAny(m.Preview["operations"])
	s.enrichContactPreviews(ctx, []storedMutation{{Provider: m.Provider, Operation: m.Operation, Account: m.Account, Payload: m.Payload, Preview: map[string]any{"operations": operations}}})
	m.Preview["operations"] = operations
	return m
}

// --- Apple ------------------------------------------------------------------

const (
	appleBlankWarning  = "Blank leaves the card's own."
	appleAddWarning    = "These are added to what the card has."
	appleRemoveWarning = "These are taken off the card. Take one out of this list to keep it on the card."
)

var appleEntryColumns = map[string][]editColumn{
	"emails": {{Key: "value", Label: "Email", Widget: widgetText}, {Key: "label", Label: "Label", Widget: widgetText}},
	"phones": {{Key: "value", Label: "Phone", Widget: widgetText}, {Key: "label", Label: "Label", Widget: widgetText}},
	"urls":   {{Key: "value", Label: "Address", Widget: widgetText}, {Key: "label", Label: "Label", Widget: widgetText}},
}

var createAppleContactEditSpec = appleContactEditSpec(AppleContactsCreateContactOperation, []fixedField{
	fixedAccount,
	{Path: "contact.append_note", Reason: "a new card has no note to add to"},
})

var updateAppleContactEditSpec = appleContactEditSpec(AppleContactsUpdateContactOperation, []fixedField{
	fixedAccount,
	{Path: "card_id", Reason: fixedTargetReason},
	{Path: "remove", Reason: "something else to take off the card has to be proposed", derived: true},
	{Path: "contact.note", Reason: noteModeReason},
	{Path: "contact.append_note", Reason: noteModeReason},
})

var mergeAppleContactsEditSpec = appleContactEditSpec(AppleContactsMergeContactsOperation, []fixedField{
	fixedAccount,
	{Path: "keep_card_id", Reason: "it is the card that stays; reject the request if it is wrong"},
	{Path: "merge_card_ids", Reason: "these are the cards that are deleted; reject the request if one is wrong"},
	{Path: "evidence", Reason: "it is what showed that these cards are one person"},
	{Path: "contact.note", Reason: noteModeReason},
	{Path: "contact.append_note", Reason: noteModeReason},
})

func appleContactEditSpec(operation string, fixed []fixedField) editSpec {
	input := func(payload map[string]any) MutationInput {
		return MutationInput{
			Type: operation, CardID: stringFromAny(payload["card_id"]), KeepCardID: stringFromAny(payload["keep_card_id"]),
			MergeCardIDs: stringSliceFromAny(payload["merge_card_ids"]),
			Contact:      cloneJSONMap(mapFromAny(payload["contact"])), Remove: cloneJSONMap(mapFromAny(payload["remove"])),
		}
	}
	return editSpec{
		Preview: "contact", Fixed: fixed, Lookup: operation == AppleContactsMergeContactsOperation,
		Fields:       func(m Mutation) []editField { return appleContactFields(operation, m) },
		DefaultTitle: func(payload map[string]any) string { return appleContactsTitle(input(payload)) },
		Apply: func(m Mutation, edited map[string]any) (map[string]any, map[string]any, error) {
			payload := m.Payload
			sections := map[string]map[string]any{"contact": mapFromAny(payload["contact"]), "remove": mapFromAny(payload["remove"])}
			for _, field := range appleContactFields(operation, m) {
				value, ok := edited[field.Path]
				if !ok {
					continue
				}
				section, key, _ := strings.Cut(field.Path, ".")
				next, err := editAppleContactField(sections[section][key], value, field)
				if err != nil {
					return nil, nil, err
				}
				if text, isText := next.(string); (isText && strings.TrimSpace(text) == "") || (!isText && payloadListLen(next) == 0) {
					delete(sections[section], key)
					continue
				}
				sections[section][key] = next
			}
			payload["contact"] = sections["contact"]
			if _, has := payload["remove"]; has {
				payload["remove"] = sections["remove"]
			}
			in := input(payload)
			if err := validateAppleContactsMutation(in); err != nil {
				return nil, nil, invalidEdit(errorPath(err, sortedPaths(edited)), sentence(err))
			}
			// The proposal's own form of it, as the Mac reads it.
			contact, _ := normalizeAppleContact(in.Contact)
			payload["contact"] = contact
			view := appleContactsPreview(in)
			if kept, ok := mapFromAny(m.Preview["contact"])["merge_check"]; ok {
				view["merge_check"] = kept
			}
			m.Preview["contact"] = view
			return payload, m.Preview, nil
		},
	}
}

func appleContactFields(operation string, m Mutation) []editField {
	contact, remove := mapFromAny(m.Payload["contact"]), mapFromAny(m.Payload["remove"])
	create := operation == AppleContactsCreateContactOperation
	fields := []editField{}
	add := func(field editField, warning string) {
		section, key, _ := strings.Cut(field.Path, ".")
		field.Value = map[string]map[string]any{"contact": contact, "remove": remove}[section][key]
		if !create {
			field.Warning = warning
		}
		fields = append(fields, field)
	}
	for _, scalar := range [][2]string{{"given_name", "First name"}, {"middle_name", "Middle name"}, {"family_name", "Last name"}, {"nickname", "Nickname"}, {"organization", "Organization"}, {"job_title", "Job title"}, {"department", "Department"}} {
		add(editField{Path: "contact." + scalar[0], Label: scalar[1], Widget: widgetText}, appleBlankWarning)
	}
	lists := [][2]string{{"emails", "Emails"}, {"phones", "Phones"}, {"urls", "Websites"}}
	for _, list := range lists {
		add(editField{Path: "contact." + list[0], Label: list[1], Widget: widgetRows, Add: true, Columns: appleEntryColumns[list[0]]}, appleAddWarning)
	}
	for _, list := range lists {
		if payloadListLen(remove[list[0]]) > 0 {
			add(editField{Path: "remove." + list[0], Label: "Remove " + strings.ToLower(list[1]), Widget: widgetRows}, appleRemoveWarning)
		}
	}
	if create || strings.TrimSpace(stringFromAny(contact["note"])) != "" {
		add(editField{Path: "contact.note", Label: "Note", Widget: widgetTextarea}, noteReplaceWarning+" "+appleBlankWarning)
	} else {
		add(editField{Path: "contact.append_note", Label: "Add to note", Widget: widgetTextarea}, noteAppendWarning)
	}
	return fields
}

func editAppleContactField(stored, value any, field editField) (any, error) {
	switch {
	case field.Widget != widgetRows:
		text, isText := value.(string)
		if !isText && value != nil {
			return nil, invalidEdit(field.Path, field.Label+" must be text.")
		}
		return text, nil
	case len(field.Columns) == 0:
		return editTexts(stored, value, field)
	}
	rows, err := editRows(stored, value, field)
	if err != nil {
		return nil, err
	}
	out := []any{}
	for _, row := range rows {
		if stringFromAny(row.Row["value"]) == "" {
			return nil, invalidEdit(field.Path, field.Label+": enter the "+strings.ToLower(field.Columns[0].Label)+", or take the row out.")
		}
		out = append(out, row.Row)
	}
	return out, nil
}

// lookupEditedAppleMerge applies the merge rule to the edited names, over the
// cards as they are now and the evidence recorded when it was proposed.
func (s *PostgresStore) lookupEditedAppleMerge(ctx context.Context, m Mutation) (Mutation, error) {
	cards, err := s.loadAppleContactsCards(ctx, append([]string{stringFromAny(m.Payload["keep_card_id"])}, stringSliceFromAny(m.Payload["merge_card_ids"])...))
	if err != nil {
		return Mutation{}, fmt.Errorf("read the cards to merge: %w", err)
	}
	check, err := appleContactsMergeCheck(m.Payload, cards, contactmerge.EvidenceFromPayload(m.Payload["evidence"]))
	if err != nil {
		return Mutation{}, &EditError{HTTPStatus: http.StatusConflict, Precondition: true, Message: "PDW no longer has every card of this merge, so it cannot be checked."}
	}
	if !check.OK() {
		return Mutation{}, invalidEdit("", "This merge would stop: "+strings.Join(check.Problems, "; ")+".")
	}
	view := mapFromAny(m.Preview["contact"])
	view["merge_check"] = check.Map()
	m.Preview["contact"] = view
	return m, nil
}
