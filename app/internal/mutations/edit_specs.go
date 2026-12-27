package mutations

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/mail"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

// What a reviewer may change on a pending request, per kind.
//
// Every kind PDW can store has an editSpec: one with fields, or one whose
// Nothing says why there is nothing sensible to change. edit_specs_test.go
// holds the registry to that, so a new kind cannot ship without a decision.
//
// The review surfaces draw their form from the descriptor (editDescriptor),
// so a kind whose fields use the existing widgets needs no client change.

// Widgets a client draws. The message kinds have their own composers
// (editSpec.Composer) and use widgetText or widgetHidden here.
const (
	widgetText      = "text"
	widgetTextarea  = "textarea"
	widgetNumber    = "number"
	widgetSelect    = "select"
	widgetDateTime  = "datetime"
	widgetAttendees = "attendees"
	widgetCheckbox  = "checkbox"
	widgetColor     = "color"
	widgetRows      = "rows"
	widgetHidden    = "hidden"
	// widgetFixed is a column of a row that is shown and cannot be changed.
	widgetFixed = "fixed"
)

type editOption struct {
	Value string `json:"value"`
	Label string `json:"label"`
}

// editField is one thing a reviewer may change. Path is where it lives in the
// stored payload, and its name in an edit's fields.
type editField struct {
	Path      string       `json:"path"`
	Label     string       `json:"label"`
	Widget    string       `json:"widget"`
	Value     any          `json:"value,omitempty"`
	Options   []editOption `json:"options,omitempty"`
	Min       *float64     `json:"min,omitempty"`
	Max       *float64     `json:"max,omitempty"`
	Step      *float64     `json:"step,omitempty"`
	MaxLength int          `json:"max_length,omitempty"`
	Unit      string       `json:"unit,omitempty"`
	Required  bool         `json:"required,omitempty"`
	// Clearable accepts null, which takes the field out of the payload;
	// ClearLabel says what that means for this kind.
	Clearable  bool   `json:"clearable,omitempty"`
	ClearLabel string `json:"clear_label,omitempty"`
	Warning    string `json:"warning,omitempty"`
	// Notes says what an option of a select does, by its value, while it is
	// chosen.
	Notes map[string]string `json:"notes,omitempty"`
	// End marks a datetime that ends a range: an all-day end is stored as the
	// day after the last one.
	End bool `json:"end,omitempty"`
	// Timed marks a datetime that is never a whole day, nor one end of an event
	// with another.
	Timed bool `json:"timed,omitempty"`
	// Columns are the parts of each row of a list; a list with none is of plain
	// texts. Add lets a reviewer add rows.
	Columns []editColumn `json:"columns,omitempty"`
	Add     bool         `json:"add,omitempty"`
}

// editColumn is one part of a row: Key is its name in the stored object.
type editColumn struct {
	Key     string       `json:"key"`
	Label   string       `json:"label"`
	Widget  string       `json:"widget"`
	Options []editOption `json:"options,omitempty"`
}

// fixedField is a stored field no edit may change, and why.
type fixedField struct {
	Path   string `json:"path"`
	Reason string `json:"reason"`
	// derived marks a value PDW computes from other stored fields, so an edit
	// may recompute it but never accept it.
	derived bool
	// filled marks a value PDW may add where an old request has none.
	filled bool
}

type editSpec struct {
	// Nothing is set, and the rest empty, when a kind has nothing sensible to
	// edit. It is shown on the card.
	Nothing string
	// Composer marks the three message kinds, which are edited in the message
	// itself rather than in a form.
	Composer bool
	Fields   func(Mutation) []editField
	Fixed    []fixedField
	// Preview is the preview section the kind keeps its review in.
	Preview string
	// DefaultTitle is the title a payload gets when its proposer wrote none.
	// Nil when the title does not depend on anything editable.
	DefaultTitle func(payload map[string]any) string
	// Base is the payload an edit is applied to, when that is not simply the
	// stored one (an email whose edit picks another version).
	Base func(payload, fields map[string]any) map[string]any
	// Check judges the fields together, before anything is applied.
	Check func(fields map[string]any) error
	// Apply returns the payload and preview after an edit. m is a copy it may
	// change. fields holds only accepted paths whose value differs.
	Apply func(m Mutation, fields map[string]any) (payload, preview map[string]any, err error)
	// Lookup marks a kind that must be finished with an EditLookup.
	Lookup bool
	// Siblings marks a kind whose lookup needs the request's other changes.
	Siblings bool
	// Judged marks a kind a save judges again: the review shows the new verdict
	// before it offers to approve, so a save and an approval are never one press.
	Judged bool
}

// editSpecs is keyed by the stored operation.
var editSpecs = map[string]editSpec{
	GmailSendEmailOperation:             gmailSendEmailEditSpec,
	SlackSendMessageOperation:           slackSendMessageEditSpec,
	AndroidMessagesSendMessageOperation: androidSendMessageEditSpec,
	CalendarCreateEventOperation:        calendarCreateEditSpec,
	CalendarUpdateEventOperation:        calendarUpdateEditSpec,
	CalendarDeleteEventOperation:        calendarDeleteEditSpec,
	PrinterPrintDocumentOperation:       printDocumentEditSpec,
	ResideoSetThermostatOperation:       thermostatEditSpec,

	GmailModifyThreadLabelsOperation: threadLabelsEditSpec,
	GmailCreateFilterOperation:       createFilterEditSpec,
	GmailReplaceFilterOperation:      replaceFilterEditSpec,
	GmailCreateLabelOperation:        createLabelEditSpec,
	GmailUpdateLabelOperation:        updateLabelEditSpec,

	GooglePeopleContactsOperation:       googleContactEditSpec,
	ContactsBatchMutationOperation:      googleContactEditSpec,
	AppleContactsCreateContactOperation: createAppleContactEditSpec,
	AppleContactsUpdateContactOperation: updateAppleContactEditSpec,
	AppleContactsMergeContactsOperation: mergeAppleContactsEditSpec,
	AppleNotesCreateNoteOperation:       createNoteEditSpec,
	AppleNotesUpdateNoteOperation:       updateNoteEditSpec,

	GoogleDriveUploadFileOperation:       driveUploadEditSpec,
	GoogleDriveCreateFolderOperation:     driveFolderEditSpec,
	GoogleDriveAddPermissionOperation:    driveShareEditSpec,
	GoogleDriveUpdatePermissionOperation: driveRoleEditSpec,

	GmailArchiveOperation:               {Nothing: "Nothing to edit: this only archives the conversation shown. Leave it out of the request to keep it in the inbox."},
	GmailUnarchiveOperation:             {Nothing: "Nothing to edit: this only moves the conversation shown back to the inbox. Leave it out of the request to keep it archived."},
	GmailDeleteFilterOperation:          {Nothing: "Nothing to edit: this deletes the filter shown, exactly as it is now."},
	GmailDeleteLabelOperation:           {Nothing: "Nothing to edit: this deletes the label shown, exactly as it is now."},
	SlackMarkConversationReadOperation:  {Nothing: "Nothing to edit: this only marks the conversation shown as read, up to the message shown."},
	AppleMessagesMarkReadOperation:      {Nothing: "Nothing to edit: this only marks the conversation shown as read."},
	ScreenTimelapsePurgeMomentOperation: screenPurgeEditSpec,
	GoogleDriveRemovePermissionOperation: {
		Nothing: "Nothing to edit: this only removes the access shown.",
	},
	PolicyChangeOperation:             policyChangeEditSpec,
	OnePasswordGetCredentialOperation: {Nothing: "Nothing to edit: this only shares the login shown."},
	AppleMessagesSendMessageOperation: {Nothing: "Nothing to edit: PDW no longer sends iMessages, so this request cannot run."},
}

const unknownKindReason = "Nothing to edit: PDW does not know this kind of change."

// EditMutationInput is a reviewer's edit. Fields holds only what changed, by
// path: a missing path is unchanged, and null removes a clearable field.
type EditMutationInput struct {
	// ExpectedRevision is the request's revision the reviewer saw.
	ExpectedRevision int64
	Fields           map[string]any
	// operation, when set, is the only kind this edit may touch: an old
	// build's route names one.
	operation string
}

// EditError refuses an edit for what it says. A request that changed or was
// decided is a *RequestStateError instead.
type EditError struct {
	HTTPStatus int
	Message    string
	// Field is the path that may not be edited (400).
	Field string
	// Fields says what is wrong with each value (422).
	Fields map[string]string
	// Precondition marks a warehouse that no longer has what the request
	// needs (409).
	Precondition bool
}

func (e *EditError) Error() string { return e.Message }

func (e *EditError) body() map[string]any {
	body := map[string]any{"error": e.Message}
	if e.Field != "" {
		body["field"] = e.Field
	}
	if len(e.Fields) > 0 {
		body["field_errors"] = e.Fields
	}
	if e.Precondition {
		body["precondition"] = true
	}
	return body
}

func badEditField(path, message string) error {
	return &EditError{HTTPStatus: http.StatusBadRequest, Message: message, Field: path}
}

func invalidEdit(path, message string) error {
	fields := map[string]string{}
	if path != "" {
		fields[path] = message
	}
	return &EditError{HTTPStatus: http.StatusUnprocessableEntity, Message: message, Fields: fields}
}

// EditChange is one field of an edit as the audit trail keeps it.
type EditChange struct {
	Field  string `json:"field"`
	Before any    `json:"before"`
	After  any    `json:"after"`
}

// EditLookup finishes an edited mutation with what only the warehouse knows:
// an email's names, signature and thread, a thermostat's limits and state.
type EditLookup func(context.Context, Mutation) (Mutation, error)

// ApplyEdit returns m with the edit applied by its kind's own rules, and what
// changed. No change returns m as it was and no changes. It writes nothing.
func ApplyEdit(ctx context.Context, m Mutation, in EditMutationInput, lookup EditLookup) (Mutation, []EditChange, error) {
	fields := in.Fields
	if in.operation != "" && in.operation != m.Operation {
		return Mutation{}, nil, invalidEdit("", "cannot edit mutation with operation "+m.Operation)
	}
	spec, err := editSpecFor(m.Operation)
	if err != nil {
		return Mutation{}, nil, err
	}
	allowed := map[string]editField{}
	for _, field := range spec.Fields(m) {
		allowed[field.Path] = field
	}
	for _, path := range sortedPaths(fields) {
		field, ok := allowed[path]
		if !ok {
			return Mutation{}, nil, badEditField(path, refusedFieldMessage(spec, path))
		}
		if fields[path] == nil && !field.Clearable {
			return Mutation{}, nil, invalidEdit(path, field.Label+" cannot be removed.")
		}
		if holdsNUL(fields[path]) {
			return Mutation{}, nil, invalidEdit(path, field.Label+" holds a character that cannot be stored (NUL).")
		}
	}

	if spec.Check != nil {
		if err := spec.Check(fields); err != nil {
			return Mutation{}, nil, err
		}
	}

	base := cloneJSONMap(m.Payload)
	if spec.Base != nil {
		base = spec.Base(base, fields)
	}
	changed, removed := map[string]any{}, false
	for path, value := range fields {
		current, had := valueAtPath(base, path)
		if value == nil && had {
			// Taking a field out is a change even when it was blank: a blank
			// in a calendar patch clears the event's own value.
			changed[path], removed = nil, true
		} else if !jsonEqual(current, value) {
			changed[path] = value
		}
	}
	if len(changed) == 0 && !baseMoved(m.Payload, base) {
		return m, nil, nil
	}

	copied := m
	copied.Payload, copied.Preview = cloneJSONMap(base), cloneJSONMap(m.Preview)
	payload, preview, err := spec.Apply(copied, changed)
	if err != nil {
		return Mutation{}, nil, asEditError(err)
	}
	edited := m
	edited.Payload, edited.Preview = payload, preview
	if !removed && jsonEqual(m.Payload, edited.Payload) {
		return m, nil, nil
	}
	if spec.DefaultTitle != nil && m.Title == spec.DefaultTitle(m.Payload) {
		edited.Title = spec.DefaultTitle(edited.Payload)
	}
	if lookup != nil {
		if edited, err = lookup(ctx, edited); err != nil {
			return Mutation{}, nil, asEditError(err)
		}
	} else if spec.Lookup {
		return Mutation{}, nil, errors.New("cannot check this change: the warehouse is not connected")
	}
	if err := fixedFieldsUnchanged(spec, allowed, base, edited.Payload); err != nil {
		return Mutation{}, nil, err
	}
	section := cloneMap(mapFromAny(edited.Preview[spec.Preview]))
	section["edited"] = true
	if edited.Preview == nil {
		edited.Preview = map[string]any{}
	}
	edited.Preview[spec.Preview] = section

	changes := []EditChange{}
	for _, path := range sortedPaths(fields) {
		if allowed[path].Widget == widgetHidden {
			continue
		}
		before, _ := valueAtPath(m.Payload, path)
		after, _ := valueAtPath(edited.Payload, path)
		if value, ok := changed[path]; !jsonEqual(before, after) || (ok && value == nil) {
			changes = append(changes, EditChange{Field: path, Before: withoutFileBytes(before), After: withoutFileBytes(after)})
		}
	}
	return edited, changes, nil
}

func editSpecFor(operation string) (editSpec, error) {
	spec, ok := editSpecs[operation]
	switch {
	case !ok:
		return editSpec{}, invalidEdit("", unknownKindReason)
	case spec.Nothing != "":
		return editSpec{}, invalidEdit("", spec.Nothing)
	}
	return spec, nil
}

func refusedFieldMessage(spec editSpec, path string) string {
	for _, fixed := range spec.Fixed {
		if path == fixed.Path || strings.HasPrefix(path, fixed.Path+".") {
			return path + " cannot be edited: " + fixed.Reason
		}
	}
	return path + " is not a field that can be edited on this request"
}

// asEditError makes a kind's own validation error a 422. Anything the
// warehouse failed at stays what it is.
func asEditError(err error) error {
	var editErr *EditError
	var inputErr *proposalInputError
	switch {
	case errors.As(err, &editErr):
		return err
	case errors.As(err, &inputErr):
		return invalidEdit("", err.Error())
	}
	return err
}

// fixedFieldsUnchanged is the net under every Apply: a fixed field that moved
// is a bug in the spec, and the edit is refused rather than stored.
// A path this request offers is not fixed on it: a note is replaced or added
// to, and only the one that was proposed can be edited.
func fixedFieldsUnchanged(spec editSpec, offered map[string]editField, before, after map[string]any) error {
	for _, fixed := range spec.Fixed {
		if _, ok := offered[fixed.Path]; ok || fixed.derived {
			continue
		}
		was, had := valueAtPath(before, fixed.Path)
		is, has := valueAtPath(after, fixed.Path)
		if !had && fixed.filled {
			continue
		}
		if had != has || !jsonEqual(was, is) {
			return fmt.Errorf("this edit would have changed %s, which is fixed; nothing was saved", fixed.Path)
		}
	}
	return nil
}

// baseMoved reports an edit that is itself a choice of another base, such as
// another version of an email, even when no field differs from it.
func baseMoved(payload, base map[string]any) bool { return !jsonEqual(payload, base) }

// editDescriptor is what a review surface needs to draw a mutation's editor:
// its fields with their values, what is fixed and why, or why there is
// nothing to edit.
func editDescriptor(m Mutation) map[string]any {
	spec, ok := editSpecs[m.Operation]
	if !ok {
		return map[string]any{"nothing": unknownKindReason}
	}
	if spec.Nothing != "" {
		return map[string]any{"nothing": spec.Nothing}
	}
	fields, offered := []editField{}, map[string]bool{}
	for _, field := range spec.Fields(m) {
		offered[field.Path] = true
		if field.Widget != widgetHidden {
			fields = append(fields, field)
		}
	}
	if len(fields) == 0 {
		return map[string]any{"nothing": "Nothing in this change can be edited here. To change it, ask for a corrected request."}
	}
	fixed := []fixedField{}
	for _, field := range spec.Fixed {
		if value, ok := valueAtPath(m.Payload, field.Path); ok && !jsonEqual(value, nil) && !field.derived && !offered[field.Path] {
			fixed = append(fixed, field)
		}
	}
	out := map[string]any{"fields": fields, "fixed": fixed}
	if spec.Composer {
		out["composer"] = true
	}
	if spec.Judged {
		out["judged"] = true
	}
	return out
}

// attachEditDescriptors adds each pending mutation's editor to a review
// answer. It is not in mutationJSON, which also builds the push alert (4 KB
// in all) and what an approval token reads, where nothing can be edited.
func attachEditDescriptors(item map[string]any, request Request) {
	rows, ok := item["mutations"].([]map[string]any)
	if !ok || request.Status != StatusPendingReview {
		return
	}
	for i, m := range request.Mutations {
		if i < len(rows) && m.Status == StatusPendingReview {
			rows[i]["edit"] = editDescriptor(m)
		}
	}
}

// --- values -----------------------------------------------------------------

// valueAtPath reads a dotted path of object keys and list indexes.
func valueAtPath(value any, path string) (any, bool) {
	for _, key := range strings.Split(path, ".") {
		if list, isList := value.([]any); isList {
			index, err := strconv.Atoi(key)
			if err != nil || index < 0 || index >= len(list) {
				return nil, false
			}
			value = list[index]
			continue
		}
		object, ok := value.(map[string]any)
		if !ok {
			return nil, false
		}
		if value, ok = object[key]; !ok {
			return nil, false
		}
	}
	return value, true
}

func cloneJSONMap(value map[string]any) map[string]any {
	if value == nil {
		return map[string]any{}
	}
	return cloneJSON(value).(map[string]any)
}

// cloneJSON copies a value down to its strings, which are shared: a stored PDF
// is not copied to change the number of copies.
func cloneJSON(value any) any {
	switch v := value.(type) {
	case map[string]any:
		out := make(map[string]any, len(v))
		for key, item := range v {
			out[key] = cloneJSON(item)
		}
		return out
	case []any:
		out := make([]any, len(v))
		for i, item := range v {
			out[i] = cloneJSON(item)
		}
		return out
	case []map[string]any:
		out := make([]any, len(v))
		for i, item := range v {
			out[i] = cloneJSON(item)
		}
		return out
	case []string:
		out := make([]any, len(v))
		for i, item := range v {
			out[i] = item
		}
		return out
	default:
		return value
	}
}

// jsonEqual compares two values as JSON, whatever Go types they are in. A
// missing value, null, "" and an empty list are the same: nothing.
func jsonEqual(a, b any) bool {
	a, b = plainJSON(a), plainJSON(b)
	switch x := a.(type) {
	case nil:
		return b == nil
	case map[string]any:
		y, ok := b.(map[string]any)
		if !ok {
			return false
		}
		for key := range x {
			if !jsonEqual(x[key], y[key]) {
				return false
			}
		}
		for key := range y {
			if _, seen := x[key]; !seen && !jsonEqual(nil, y[key]) {
				return false
			}
		}
		return true
	case []any:
		y, ok := b.([]any)
		if !ok || len(x) != len(y) {
			return false
		}
		for i := range x {
			if !jsonEqual(x[i], y[i]) {
				return false
			}
		}
		return true
	default:
		switch b.(type) {
		case map[string]any, []any:
			return false
		}
		return a == b
	}
}

func plainJSON(value any) any {
	switch v := value.(type) {
	case string:
		if v == "" {
			return nil
		}
	case int:
		return float64(v)
	case int64:
		return float64(v)
	case json.Number:
		if f, err := v.Float64(); err == nil {
			return f
		}
	case []string, []map[string]any:
		return plainJSON(cloneJSON(v))
	case []any:
		if len(v) == 0 {
			return nil
		}
	}
	return value
}

// withoutFileBytes replaces each file's bytes in an audit value with its size,
// which with its name and hash still says which file it was.
func withoutFileBytes(value any) any {
	switch v := cloneJSON(value).(type) {
	case map[string]any:
		for key, item := range v {
			encoded, ok := item.(string)
			if key != "data_base64" || !ok {
				v[key] = withoutFileBytes(item)
				continue
			}
			delete(v, key)
			v["size_bytes"] = decodedSize(encoded)
			if data, err := base64.StdEncoding.DecodeString(encoded); err == nil {
				sum := sha256.Sum256(data)
				v["sha256"] = hex.EncodeToString(sum[:])
			}
		}
		return v
	case []any:
		for i := range v {
			v[i] = withoutFileBytes(v[i])
		}
		return v
	default:
		return v
	}
}

// holdsNUL reports a NUL in any text of an edited value. Postgres takes none.
func holdsNUL(value any) bool {
	switch v := cloneJSON(value).(type) {
	case string:
		return strings.ContainsRune(v, 0)
	case []any:
		return slices.ContainsFunc(v, holdsNUL)
	case map[string]any:
		for key, item := range v {
			if strings.ContainsRune(key, 0) || holdsNUL(item) {
				return true
			}
		}
	}
	return false
}

func sortedPaths(fields map[string]any) []string {
	keys := make([]string, 0, len(fields))
	for key := range fields {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func number(value float64) *float64 { return &value }

// editText reads an edited text value.
func editText(fields map[string]any, path, label string, maxLength int) (string, error) {
	text, ok := fields[path].(string)
	if !ok {
		return "", invalidEdit(path, label+" must be text.")
	}
	if count := utf8.RuneCountInString(text); maxLength > 0 && count > maxLength {
		return "", invalidEdit(path, fmt.Sprintf("%s is %d characters; the most is %d.", label, count, maxLength))
	}
	return text, nil
}

// editChoice reads an edited select value.
func editChoice(fields map[string]any, path, label string, options []editOption) (string, error) {
	choice, _ := fields[path].(string)
	labels := []string{}
	for _, option := range options {
		if option.Value == choice {
			return choice, nil
		}
		labels = append(labels, option.Label)
	}
	return "", invalidEdit(path, label+" must be one of: "+strings.Join(labels, ", ")+".")
}

// editTexts reads an edited list of plain texts, without blanks and repeats.
// Unless the field takes new ones, each must be one the change already has.
func editTexts(stored, value any, field editField) ([]string, error) {
	items, ok := cloneJSON(value).([]any)
	if !ok && value != nil {
		return nil, invalidEdit(field.Path, field.Label+" must be a list of texts.")
	}
	had, out := stringSliceFromAny(stored), []string{}
	for _, item := range items {
		text, isText := item.(string)
		if !isText {
			return nil, invalidEdit(field.Path, field.Label+" must be a list of texts.")
		}
		text = strings.TrimSpace(text)
		if text == "" || slices.Contains(out, text) {
			continue
		}
		if !field.Add && !slices.Contains(had, text) {
			return nil, invalidEdit(field.Path, field.Label+": nothing can be added here, only taken out. "+text+" was not in this change.")
		}
		out = append(out, text)
	}
	return out, nil
}

// editedRow is one row of an edited list of objects.
type editedRow struct {
	Row map[string]any
	// Changed says the row is new, or differs in a column from the stored one.
	Changed bool
}

// editRows reads an edited list of objects. A reviewer changes the columns of
// a row; whatever else it holds has to be what one of the stored rows holds,
// so nothing arrives that no form shows. Blank columns are left out, and a row
// with nothing in any column is dropped.
func editRows(stored, value any, field editField) ([]editedRow, error) {
	items, ok := cloneJSON(value).([]any)
	if !ok && value != nil {
		return nil, invalidEdit(field.Path, field.Label+" must be a list.")
	}
	editable := map[string]editColumn{}
	for _, column := range field.Columns {
		if column.Widget != widgetFixed {
			editable[column.Key] = column
		}
	}
	rest := func(row map[string]any) map[string]any {
		out := map[string]any{}
		for key, item := range row {
			if _, ok := editable[key]; !ok {
				out[key] = item
			}
		}
		return out
	}
	left, out := mapSliceFromAny(cloneJSON(stored)), []editedRow{}
	for _, item := range items {
		row, isRow := item.(map[string]any)
		if !isRow {
			return nil, invalidEdit(field.Path, field.Label+" must be a list of rows.")
		}
		empty := true
		for key, column := range editable {
			if column.Widget == widgetCheckbox {
				ticked, isBool := row[key].(bool)
				if !isBool {
					return nil, invalidEdit(field.Path, field.Label+": "+column.Label+" must be true or false.")
				}
				empty = empty && !ticked
				continue
			}
			text, isText := row[key].(string)
			if !isText && row[key] != nil {
				return nil, invalidEdit(field.Path, field.Label+": "+column.Label+" must be text.")
			}
			if text = strings.TrimSpace(text); text == "" {
				delete(row, key)
				continue
			}
			row[key], empty = text, false
			if column.Widget == widgetSelect {
				if _, err := editChoice(map[string]any{field.Path: text}, field.Path, column.Label, column.Options); err != nil {
					return nil, err
				}
			}
		}
		if empty {
			continue
		}
		// The stored row it is: the same one if there is one, otherwise the
		// first that differs only in what can be edited.
		same := slices.IndexFunc(left, func(was map[string]any) bool { return jsonEqual(was, row) })
		from := same
		if from < 0 {
			from = slices.IndexFunc(left, func(was map[string]any) bool { return jsonEqual(rest(was), rest(row)) })
		}
		switch {
		case from >= 0 && left != nil:
			// Only the columns are taken from the edit: the rest of the row is
			// the stored one's own.
			kept := left[from]
			left = slices.Delete(left, from, from+1)
			for key := range editable {
				if value, ok := row[key]; ok {
					kept[key] = value
				} else {
					delete(kept, key)
				}
			}
			row = kept
		case len(rest(row)) > 0 || !field.Add:
			return nil, invalidEdit(field.Path, field.Label+": a row can be changed or taken out here. Another one needs a new request.")
		}
		out = append(out, editedRow{Row: row, Changed: same < 0})
	}
	return out, nil
}

// errorPath is the edited field a kind's own validation error names, or "".
func errorPath(err error, paths []string) string {
	named := ""
	for _, path := range paths {
		if len(path) > len(named) && strings.Contains(err.Error(), path) {
			named = path
		}
	}
	return named
}

// sentence is a validator's message as a form shows it.
func sentence(err error) string {
	text := strings.TrimSuffix(strings.TrimPrefix(err.Error(), "mutation 0: "), ".")
	return strings.ToUpper(text[:1]) + text[1:] + "."
}

// isEmailAddress reports whether text is one bare address, with no name.
func isEmailAddress(text string) bool {
	parsed, err := mail.ParseAddress(text)
	return err == nil && parsed != nil && parsed.Address == text
}

// --- messages ---------------------------------------------------------------

// Fields every kind fixes: what a request acts on was checked when it was
// proposed, so a wrong target is a request to reject, not to redirect.
const fixedTargetReason = "it was checked when this was proposed; reject the request if it is wrong"

var fixedAccount = fixedField{Path: "account", Reason: fixedTargetReason}

var slackSendMessageEditSpec = editSpec{
	Composer: true,
	Preview:  "slack_message",
	Fields: func(Mutation) []editField {
		return []editField{{Path: "text", Label: "Message", Widget: widgetTextarea, MaxLength: slackMessageTextMaxLength, Required: true}}
	},
	Fixed: []fixedField{
		{Path: "conversation_id", Reason: fixedTargetReason},
		{Path: "user_id", Reason: fixedTargetReason},
		{Path: "thread_ts", Reason: fixedTargetReason},
		{Path: "reply_broadcast", Reason: "it decides who sees the message; reject the request if it is wrong"},
	},
	Apply: func(m Mutation, fields map[string]any) (map[string]any, map[string]any, error) {
		text, err := editText(fields, "text", "The message", 0)
		if err != nil {
			return nil, nil, err
		}
		payload, preview, err := updatedSlackMessagePayload(m, UpdateSlackMessageMutationInput{Text: text})
		if err != nil {
			return nil, nil, invalidEdit("text", err.Error())
		}
		return payload, preview, nil
	},
}

var androidSendMessageEditSpec = editSpec{
	Composer: true,
	Preview:  "text_message",
	Fields: func(Mutation) []editField {
		return []editField{{Path: "text", Label: "Message", Widget: widgetTextarea, MaxLength: androidMessagesTextLimit}}
	},
	Fixed: []fixedField{
		{Path: "recipient", Reason: fixedTargetReason},
		{Path: "recipients", Reason: fixedTargetReason},
		{Path: "attachments", Reason: "the files are sent as they were proposed"},
	},
	Apply: func(m Mutation, fields map[string]any) (map[string]any, map[string]any, error) {
		text, err := editText(fields, "text", "The message", 0)
		if err != nil {
			return nil, nil, err
		}
		payload, preview, err := updatedTextMessagePayload(m, UpdateTextMessageMutationInput{Text: text})
		if err != nil {
			return nil, nil, invalidEdit("text", err.Error())
		}
		return payload, preview, nil
	},
}

const emailThreadReason = "PDW works out the thread from the message this answers"

var gmailSendEmailEditSpec = editSpec{
	Composer: true,
	Preview:  "email",
	Fields: func(m Mutation) []editField {
		fields := []editField{
			{Path: "delivery_mode", Label: "Send or draft", Widget: widgetSelect, Value: gmailEmailDeliveryMode(m, nil), Options: []editOption{{"send", "Send"}, {"draft", "Save as draft"}}},
			{Path: "message.to", Label: "To", Widget: widgetText},
			{Path: "message.cc", Label: "Cc", Widget: widgetText},
			{Path: "message.bcc", Label: "Bcc", Widget: widgetText},
			{Path: "message.subject", Label: "Subject", Widget: widgetText, Required: true},
			{Path: "message.body_text", Label: "Message", Widget: widgetTextarea},
			{Path: "message.body_html", Label: "Message", Widget: widgetTextarea},
			{Path: "message.attachments", Label: "Attachments", Widget: widgetText},
			{Path: "editor_format", Label: "Editor format", Widget: widgetHidden},
			{Path: "body_edited", Label: "Body edited", Widget: widgetHidden},
		}
		if len(normalizeStoredEmailVariants(m.Payload["variants"])) > 0 {
			fields = append(fields, editField{Path: "selected_variant_id", Label: "Version", Widget: widgetText})
		}
		return fields
	},
	Fixed: []fixedField{
		{Path: "message.reply_to_thread_id", Reason: emailThreadReason, filled: true},
		{Path: "message.reply_to_message_id", Reason: emailThreadReason, derived: true},
		{Path: "message.in_reply_to", Reason: emailThreadReason, derived: true},
		{Path: "message.references", Reason: emailThreadReason, derived: true},
		{Path: "message.forward_message_id", Reason: "the message being forwarded was checked when this was proposed"},
		{Path: "message.from", Reason: "it follows the account that sends", derived: true},
		{Path: "variants", Reason: "edit the version you choose instead", derived: true},
	},
	DefaultTitle: func(payload map[string]any) string {
		mode, _ := normalizeDeliveryMode(stringFromAny(payload["delivery_mode"]))
		return gmailEmailRequestTitle(mode, mapFromAny(payload["message"]))
	},
	// Picking another version starts from that version's own message.
	Base: func(payload, fields map[string]any) map[string]any {
		chosen, _ := fields["selected_variant_id"].(string)
		for _, variant := range normalizeStoredEmailVariants(payload["variants"]) {
			if chosen != "" && stringFromAny(variant["id"]) == chosen {
				payload["message"], payload["selected_variant_id"] = cloneJSONMap(mapFromAny(variant["message"])), chosen
			}
		}
		return payload
	},
	// The HTML and the plain text are two forms of one message: with one of
	// them alone, the other would still say what was there before.
	Check: func(fields map[string]any) error {
		_, html := fields["message.body_html"]
		_, text := fields["message.body_text"]
		if html != text {
			return badEditField("message.body_html", "a changed message needs both message.body_html and message.body_text")
		}
		return nil
	},
	Apply: applyEmailEdit,
	// The names, signature and thread come from the warehouse, but an email
	// without them is still the email that was typed.
}

func applyEmailEdit(m Mutation, fields map[string]any) (map[string]any, map[string]any, error) {
	in := UpdateGmailEmailMutationInput{Message: map[string]any{}, DeliveryMode: stringFromAny(m.Payload["delivery_mode"])}
	if raw, ok := fields["delivery_mode"]; ok {
		mode, _ := raw.(string)
		if mode != "send" && mode != "draft" {
			return nil, nil, invalidEdit("delivery_mode", "delivery_mode must be send or draft")
		}
		in.DeliveryMode = mode
	}
	if raw, ok := fields["selected_variant_id"]; ok {
		in.SelectedVariantID = strings.TrimSpace(stringFromAny(raw))
	}
	for _, key := range []string{"to", "cc", "bcc"} {
		if raw, ok := fields["message."+key]; ok {
			in.Message[key] = addressListFromAny(raw)
		}
	}
	if raw, ok := fields["message.subject"]; ok {
		in.Message["subject"] = strings.TrimSpace(stringFromAny(raw))
	}
	if raw, ok := fields["message.attachments"]; ok {
		in.Message["attachments"] = raw
	}
	in.EditorFormat = strings.ToLower(strings.TrimSpace(stringFromAny(fields["editor_format"])))
	if edited, ok := fields["body_edited"].(bool); ok {
		in.BodyEdited = &edited
	}
	for _, key := range []string{"body_text", "body_html"} {
		if raw, ok := fields["message."+key]; ok {
			text, isText := raw.(string)
			if !isText {
				return nil, nil, invalidEdit("message."+key, "The message must be text.")
			}
			in.Message[key] = text
		}
	}
	payload, preview, err := updatedGmailEmailPayload(m, in)
	if err != nil {
		return nil, nil, invalidEdit(emailErrorField(err), err.Error())
	}
	return payload, preview, nil
}

// emailErrorField is the part of an email a validation error is about.
func emailErrorField(err error) string {
	message := err.Error()
	for _, about := range []struct{ word, path string }{
		{"recipient", "message.to"}, {"subject", "message.subject"}, {"attachment", "message.attachments"},
		{"variant", "selected_variant_id"}, {"delivery_mode", "delivery_mode"},
	} {
		if strings.Contains(message, about.word) {
			return about.path
		}
	}
	return "message.body_html"
}

// --- lookups ----------------------------------------------------------------

// editLookup is the EditLookup of the real queue. It reads the warehouse by
// fields no edit can change, so it runs before any row is locked.
// others are the request's other waiting changes, for a kind that is checked
// against them (editSpec.Siblings).
func (s *PostgresStore) editLookup(ctx context.Context, m Mutation, before Mutation, others []Mutation) (Mutation, error) {
	switch m.Operation {
	case PolicyChangeOperation:
		return s.lookupEditedPolicyChange(ctx, m, others)
	case ScreenTimelapsePurgeMomentOperation:
		return s.lookupEditedScreenPurge(ctx, m)
	case GmailModifyThreadLabelsOperation, GmailCreateFilterOperation, GmailReplaceFilterOperation, GmailCreateLabelOperation, GmailUpdateLabelOperation:
		return s.lookupEditedGmailLabels(ctx, m, before, others)
	case ContactsBatchMutationOperation:
		return s.lookupEditedGoogleContact(ctx, m), nil
	case AppleContactsMergeContactsOperation:
		return s.lookupEditedAppleMerge(ctx, m)
	case GmailSendEmailOperation:
		return s.lookupEditedEmail(ctx, m)
	case ResideoSetThermostatOperation:
		change, ok := thermostatChangeFromPayload(m.Payload)
		if !ok {
			return Mutation{}, invalidEdit("", "This request does not hold a readable thermostat change.")
		}
		row, found, err := s.thermostatRow(ctx, change.DeviceID)
		if err != nil {
			return Mutation{}, fmt.Errorf("read the thermostat: %w", err)
		}
		if !found {
			return Mutation{}, &EditError{HTTPStatus: http.StatusConflict, Message: "PDW no longer has this thermostat, so the change cannot be checked.", Precondition: true}
		}
		if err := thermostatChangeWithinLimits(change, row); err != nil {
			field := "heat_setpoint"
			if strings.HasPrefix(err.Error(), "cool_setpoint") {
				field = "cool_setpoint"
			}
			return Mutation{}, invalidEdit(field, err.Error())
		}
		m.Preview["thermostat"] = thermostatPreview(change, &row, time.Now())
	}
	return m, nil
}

func (s *PostgresStore) lookupEditedEmail(ctx context.Context, m Mutation) (Mutation, error) {
	enriched := s.enrichGmailEmailAddresses(ctx, []storedMutation{{
		Provider: m.Provider, Operation: m.Operation, Account: m.Account,
		Title: m.Title, Reason: m.Reason, Payload: m.Payload, Preview: m.Preview,
	}})
	enriched = s.enrichGmailEmailSignatures(ctx, enriched)
	enriched, err := s.enrichGmailEmailReplies(ctx, enriched)
	if err != nil {
		return Mutation{}, err
	}
	if enriched, err = s.enrichGmailEmailForwards(ctx, enriched); err != nil {
		return Mutation{}, err
	}
	m.Payload, m.Preview = enriched[0].Payload, enriched[0].Preview
	return m, nil
}
