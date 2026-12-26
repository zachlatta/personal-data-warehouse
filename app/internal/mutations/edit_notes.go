package mutations

import "strings"

// Editing an Apple note. Whether it is replaced or added to was proposed and
// stays: the two differ in whether the note's own words survive.

const (
	noteModeReason     = "whether the note is replaced or added to stays as proposed; reject the request if it is wrong"
	noteReplaceWarning = "This takes the place of everything in the note."
	noteAppendWarning  = "This is added after what the note already says."
)

var createNoteEditSpec = appleNoteEditSpec(AppleNotesCreateNoteOperation, []fixedField{
	fixedAccount,
	{Path: "append_body", Reason: "a new note has nothing to add to"},
}, func(m Mutation) []editField {
	return []editField{
		{Path: "name", Label: "Title", Widget: widgetText, Value: m.Payload["name"]},
		{Path: "folder", Label: "Folder", Widget: widgetText, Value: m.Payload["folder"], Required: true},
		{Path: "body", Label: "Note", Widget: widgetTextarea, Value: m.Payload["body"], Required: true},
	}
})

var updateNoteEditSpec = appleNoteEditSpec(AppleNotesUpdateNoteOperation, []fixedField{
	fixedAccount,
	{Path: "note_id", Reason: fixedTargetReason},
	{Path: "folder", Reason: "a change to a note does not move it"},
	{Path: "body", Reason: noteModeReason},
	{Path: "append_body", Reason: noteModeReason},
}, func(m Mutation) []editField {
	fields := []editField{{Path: "name", Label: "Title", Widget: widgetText, Value: m.Payload["name"], Warning: "Blank keeps the note's title."}}
	for _, body := range [][3]string{{"append_body", "Add to note", noteAppendWarning}, {"body", "Note", noteReplaceWarning}} {
		if text := stringFromAny(m.Payload[body[0]]); strings.TrimSpace(text) != "" {
			return append(fields, editField{Path: body[0], Label: body[1], Widget: widgetTextarea, Value: text, Required: true, Warning: body[2]})
		}
	}
	return fields
})

func appleNoteEditSpec(operation string, fixed []fixedField, fields func(Mutation) []editField) editSpec {
	input := func(payload map[string]any) MutationInput {
		text := func(key string) string { return stringFromAny(payload[key]) }
		return MutationInput{Type: operation, NoteID: text("note_id"), Folder: text("folder"), Name: text("name"), Body: text("body"), AppendBody: text("append_body")}
	}
	return editSpec{
		Preview: "note", Fixed: fixed, Fields: fields,
		DefaultTitle: func(payload map[string]any) string { return appleNotesTitle(input(payload)) },
		Apply: func(m Mutation, edited map[string]any) (map[string]any, map[string]any, error) {
			payload := m.Payload
			for path := range edited {
				text, err := editText(edited, path, "This", 0)
				if err != nil {
					return nil, nil, err
				}
				if path == "name" || path == "folder" {
					text = strings.TrimSpace(text)
				}
				if path != "name" && strings.TrimSpace(text) == "" {
					return nil, nil, invalidEdit(path, "This must not be blank. Reject the request to leave the note alone.")
				}
				payload[path] = text
			}
			if err := validateAppleNotesMutation(input(payload)); err != nil {
				return nil, nil, invalidEdit(sortedPaths(edited)[0], "This change "+err.Error()+".")
			}
			m.Preview["note"] = appleNotesPreview(input(payload))
			return payload, m.Preview, nil
		},
	}
}
