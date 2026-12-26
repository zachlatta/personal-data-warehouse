package mutations

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"sort"
	"strings"
)

// Editing Gmail labels and filters. An edit goes through the proposal's own
// normalizers and the same checks against the synced mailbox, and is judged
// with the request's other changes, which may name the labels it creates. What
// the reviewer was shown of Gmail as it is (expected_filter, expected_name)
// stays as stored: when the mailbox has moved on, the edit is refused.

const (
	gmailLabelTrashWarning  = "Adding TRASH or SPAM deletes or hides the conversation."
	gmailLabelCreateWarning = "Made if there is no label of that name."
	gmailSnapshotReason     = "it is what Gmail held when this was proposed, and nothing runs if that has changed"
	gmailDefaultLabel       = "Gmail's default"
	gmailLabelUnchanged     = "Leave as it is"
)

var (
	gmailLabelListOptions   = []editOption{{"labelShow", "Show"}, {"labelShowIfUnread", "Show if unread"}, {"labelHide", "Hide"}}
	gmailMessageListOptions = []editOption{{"show", "Show"}, {"hide", "Hide"}}
	gmailCategoryOptions    = []editOption{{"primary", "Primary"}, {"social", "Social"}, {"updates", "Updates"}, {"forums", "Forums"}, {"promotions", "Promotions"}}
	gmailSizeOptions        = []editOption{{"larger", "Larger than"}, {"smaller", "Smaller than"}}
	gmailColorOptions       = func() []editOption {
		out := make([]editOption, 0, len(gmailLabelColorPalette))
		for color := range gmailLabelColorPalette {
			out = append(out, editOption{Value: color, Label: color})
		}
		sort.Slice(out, func(i, j int) bool { return out[i].Value < out[j].Value })
		return out
	}()
)

// --- a conversation's labels ------------------------------------------------

var threadLabelsEditSpec = editSpec{
	Preview: "label_changes", Lookup: true, Siblings: true,
	Fixed: []fixedField{fixedAccount, {Path: "thread_ids", Reason: fixedTargetReason}},
	Fields: func(m Mutation) []editField {
		return []editField{
			{Path: "add_labels", Label: "Add labels", Widget: widgetRows, Add: true, Value: m.Payload["add_labels"], Warning: gmailLabelTrashWarning},
			{Path: "create_and_add_labels", Label: "Create and add", Widget: widgetRows, Add: true, Value: m.Payload["create_and_add_labels"], Warning: gmailLabelCreateWarning},
			{Path: "remove_labels", Label: "Remove labels", Widget: widgetRows, Add: true, Value: m.Payload["remove_labels"]},
		}
	},
	Apply: func(m Mutation, fields map[string]any) (map[string]any, map[string]any, error) {
		payload := m.Payload
		lists := map[string][]string{}
		for _, path := range []string{"add_labels", "create_and_add_labels", "remove_labels"} {
			lists[path] = stringSliceFromAny(payload[path])
			if value, ok := fields[path]; ok {
				names, err := editTexts(payload[path], value, editField{Path: path, Label: "Labels", Add: true})
				if err != nil {
					return nil, nil, err
				}
				lists[path], payload[path] = names, names
			}
		}
		if err := validateGmailLabelChanges(lists["add_labels"], lists["create_and_add_labels"], lists["remove_labels"]); err != nil {
			return nil, nil, invalidEdit(sortedPaths(fields)[0], "This change "+err.Error()+".")
		}
		m.Preview["label_changes"] = map[string]any{"add": lists["add_labels"], "create_and_add": lists["create_and_add_labels"], "remove": lists["remove_labels"]}
		return payload, m.Preview, nil
	},
}

// --- filters ----------------------------------------------------------------

var gmailFilterFixed = []fixedField{
	fixedAccount,
	{Path: "filter_id", Reason: fixedTargetReason},
	{Path: "expected_filter", Reason: gmailSnapshotReason},
	{Path: "action.forward", Reason: "PDW does not make filters that send mail elsewhere"},
}

var (
	createFilterEditSpec  = gmailFilterEditSpec(GmailCreateFilterOperation)
	replaceFilterEditSpec = gmailFilterEditSpec(GmailReplaceFilterOperation)
)

func gmailFilterEditSpec(operation string) editSpec {
	return editSpec{
		Preview: "gmail_filter", Lookup: true, Siblings: true,
		Fixed:        gmailFilterFixed,
		Fields:       gmailFilterFields,
		DefaultTitle: func(payload map[string]any) string { return gmailSettingsTitle(operation, payload) },
		Apply: func(m Mutation, fields map[string]any) (map[string]any, map[string]any, error) {
			return applyGmailFilterEdit(operation, m, fields)
		},
	}
}

func gmailFilterFields(m Mutation) []editField {
	criteria, action := mapFromAny(m.Payload["criteria"]), mapFromAny(m.Payload["action"])
	fields := []editField{}
	add := func(section string, stored map[string]any, key string, field editField) {
		field.Path, field.Value = section+"."+key, stored[key]
		if field.Widget == widgetCheckbox {
			field.Value = stored[key] == true
		}
		fields = append(fields, field)
	}
	for _, text := range [][2]string{{"from", "From"}, {"to", "To"}, {"subject", "Subject"}, {"query", "Has the words"}, {"negated_query", "Doesn't have"}} {
		add("criteria", criteria, text[0], editField{Label: text[1], Widget: widgetText, MaxLength: gmailCriterionMaxLength})
	}
	add("criteria", criteria, "has_attachment", editField{Label: "Has attachment", Widget: widgetCheckbox})
	add("criteria", criteria, "exclude_chats", editField{Label: "Not chats", Widget: widgetCheckbox})
	add("criteria", criteria, "size_comparison", editField{Label: "Size", Widget: widgetSelect, Options: gmailSizeOptions, Clearable: true, ClearLabel: "Any size"})
	add("criteria", criteria, "size", editField{Label: "Size in bytes", Widget: widgetNumber, Min: number(1), Max: number(1 << 40), Step: number(1), Clearable: true, ClearLabel: "Any size"})
	for _, flag := range [][3]string{{"skip_inbox", "Skip inbox"}, {"mark_read", "Mark read"}, {"star", "Star"}, {"mark_important", "Important"}, {"never_important", "Never important"}, {"never_spam", "Never spam"},
		{"trash", "Delete it", "New mail this matches goes straight to Trash."}} {
		add("action", action, flag[0], editField{Label: flag[1], Widget: widgetCheckbox, Warning: flag[2]})
	}
	add("action", action, "category", editField{Label: "Category", Widget: widgetSelect, Options: gmailCategoryOptions, Clearable: true, ClearLabel: "None"})
	add("action", action, "add_labels", editField{Label: "Add labels", Widget: widgetRows, Add: true})
	add("action", action, "create_and_add_labels", editField{Label: "Create and add", Widget: widgetRows, Add: true, Warning: gmailLabelCreateWarning})
	add("action", action, "remove_labels", editField{Label: "Remove labels", Widget: widgetRows, Add: true})
	return fields
}

func applyGmailFilterEdit(operation string, m Mutation, fields map[string]any) (map[string]any, map[string]any, error) {
	payload := m.Payload
	criteria, action := mapFromAny(payload["criteria"]), mapFromAny(payload["action"])
	for path, value := range fields {
		name, key, _ := strings.Cut(path, ".")
		section := criteria
		if name == "action" {
			section = action
		}
		text, isText := value.(string)
		if value == nil || value == false || (isText && strings.TrimSpace(text) == "") {
			delete(section, key)
			continue
		}
		if strings.HasSuffix(key, "_labels") {
			names, err := editTexts(section[key], value, editField{Path: path, Label: "Labels", Add: true})
			if err != nil {
				return nil, nil, err
			}
			value = names
		}
		section[key] = value
	}
	// Either half of "any size" takes the size out.
	for path, other := range map[string]string{"criteria.size": "size_comparison", "criteria.size_comparison": "size"} {
		_, otherEdited := fields["criteria."+other]
		if value, edited := fields[path]; edited && value == nil && !otherEdited {
			delete(criteria, other)
		}
	}
	refuse := func(err error) error { return invalidEdit(errorPath(err, sortedPaths(fields)), sentence(err)) }
	criteria, err := normalizeGmailFilterCriteria(criteria)
	if err != nil {
		return nil, nil, refuse(err)
	}
	action, err = normalizeGmailFilterAction(action)
	if err != nil {
		return nil, nil, refuse(err)
	}
	payload["criteria"], payload["action"] = criteria, action
	return payload, gmailSettingsEditedPreview(operation, m.Preview, payload), nil
}

// gmailSettingsEditedPreview writes the review again from an edited payload,
// keeping what the proposal read from the mailbox.
func gmailSettingsEditedPreview(operation string, preview, payload map[string]any) map[string]any {
	for section, value := range gmailSettingsPreview(operation, payload) {
		was, now := mapFromAny(preview[section]), mapFromAny(value)
		for _, key := range []string{"previous_rule", "label_id", "current", "nested_label_count", "filter_count"} {
			if kept, ok := was[key]; ok {
				now[key] = kept
			}
		}
		preview[section] = now
	}
	return preview
}

// --- labels -----------------------------------------------------------------

var createLabelEditSpec = editSpec{
	Preview: "gmail_label", Lookup: true, Siblings: true,
	Fixed: []fixedField{fixedAccount},
	Fields: func(m Mutation) []editField {
		return append([]editField{{Path: "name", Label: "Name", Widget: widgetText, Value: m.Payload["name"], Required: true, MaxLength: gmailLabelNameMaxLength}},
			gmailLabelAppearanceFields(m, gmailDefaultLabel)...)
	},
	DefaultTitle: func(payload map[string]any) string { return gmailSettingsTitle(GmailCreateLabelOperation, payload) },
	Apply: func(m Mutation, fields map[string]any) (map[string]any, map[string]any, error) {
		return applyGmailLabelEdit(GmailCreateLabelOperation, "name", m, fields)
	},
}

var updateLabelEditSpec = editSpec{
	Preview: "gmail_label", Lookup: true, Siblings: true,
	Fixed: []fixedField{
		fixedAccount,
		{Path: "label", Reason: fixedTargetReason},
		{Path: "label_id", Reason: fixedTargetReason},
		{Path: "expected_name", Reason: gmailSnapshotReason},
	},
	Fields: func(m Mutation) []editField {
		return append([]editField{{Path: "new_name", Label: "New name", Widget: widgetText, Value: m.Payload["new_name"], MaxLength: gmailLabelNameMaxLength, Warning: "Blank keeps the label's name."}},
			gmailLabelAppearanceFields(m, gmailLabelUnchanged)...)
	},
	DefaultTitle: func(payload map[string]any) string { return gmailSettingsTitle(GmailUpdateLabelOperation, payload) },
	Apply: func(m Mutation, fields map[string]any) (map[string]any, map[string]any, error) {
		return applyGmailLabelEdit(GmailUpdateLabelOperation, "new_name", m, fields)
	},
}

func gmailLabelAppearanceFields(m Mutation, none string) []editField {
	return []editField{
		{Path: "color", Label: "Color", Widget: widgetColor, Value: m.Payload["color"], Options: gmailColorOptions, Clearable: true, ClearLabel: none},
		{Path: "label_list_visibility", Label: "In label list", Widget: widgetSelect, Value: m.Payload["label_list_visibility"], Options: gmailLabelListOptions, Clearable: true, ClearLabel: none},
		{Path: "message_list_visibility", Label: "In message list", Widget: widgetSelect, Value: m.Payload["message_list_visibility"], Options: gmailMessageListOptions, Clearable: true, ClearLabel: none},
	}
}

func applyGmailLabelEdit(operation, nameKey string, m Mutation, fields map[string]any) (map[string]any, map[string]any, error) {
	payload := m.Payload
	for path, value := range fields {
		if value == nil {
			delete(payload, path)
			continue
		}
		payload[path] = value
	}
	if _, ok := fields[nameKey]; ok {
		name, err := editText(fields, nameKey, "The name", 0)
		if err != nil {
			return nil, nil, err
		}
		if name = strings.TrimSpace(name); name == "" && operation == GmailUpdateLabelOperation {
			delete(payload, nameKey)
		} else if err := validateGmailLabelName(name, nameKey); err != nil {
			return nil, nil, invalidEdit(nameKey, sentence(err))
		} else {
			payload[nameKey] = name
		}
	}
	for path, options := range map[string][]editOption{"label_list_visibility": gmailLabelListOptions, "message_list_visibility": gmailMessageListOptions} {
		if value, ok := fields[path]; ok && value != nil {
			if _, err := editChoice(fields, path, "This", options); err != nil {
				return nil, nil, err
			}
		}
	}
	appearance, err := normalizeGmailLabelAppearance(payload)
	if err != nil {
		return nil, nil, invalidEdit("color", sentence(err))
	}
	for key, value := range appearance {
		payload[key] = value
	}
	if operation == GmailUpdateLabelOperation && len(appearance) == 0 && payload[nameKey] == nil {
		return nil, nil, invalidEdit("", "This would leave nothing to change on the label. Reject the request instead.")
	}
	return payload, gmailSettingsEditedPreview(operation, m.Preview, payload), nil
}

// sentence is a validator's message as a form shows it.
func sentence(err error) string {
	text := strings.TrimSuffix(strings.TrimPrefix(err.Error(), "mutation 0: "), ".")
	return strings.ToUpper(text[:1]) + text[1:] + "."
}

// --- against the mailbox and the rest of the request ------------------------

// lookupEditedGmailLabels finishes an edit of a label, a filter or a
// conversation's labels. before is the change as it was stored.
func (s *PostgresStore) lookupEditedGmailLabels(ctx context.Context, m, before Mutation, others []Mutation) (Mutation, error) {
	mailbox, err := s.loadGmailMailbox(ctx, m.Account)
	if err != nil {
		return Mutation{}, fmt.Errorf("read the Gmail labels and filters: %w", err)
	}
	if err := checkGmailSiblings(m, before, others, mailbox); err != nil {
		return Mutation{}, err
	}
	created := gmailLabelsMadeBy(append(slices.Clone(others), m))
	if m.Operation == GmailModifyThreadLabelsOperation {
		// An unknown label is only found out when the change runs, so one that
		// arrives with an edit is refused here.
		for _, path := range []string{"add_labels", "remove_labels"} {
			had := stringSliceFromAny(before.Payload[path])
			for _, name := range stringSliceFromAny(m.Payload[path]) {
				if len(mailbox.labels) > 0 && !slices.Contains(had, name) && !gmailLabelExists(name, mailbox, created) {
					return Mutation{}, invalidEdit(path, fmt.Sprintf("There is no label %q on %s.", name, m.Account))
				}
			}
		}
		return m, nil
	}

	stored := storedMutation{Provider: m.Provider, Operation: m.Operation, Account: m.Account, Payload: cloneMap(m.Payload), Preview: m.Preview}
	switch m.Operation {
	case GmailUpdateLabelOperation:
		live, ok := mailbox.labelByID(stringFromAny(m.Payload["label_id"]))
		if !ok || live.Name != stringFromAny(m.Payload["expected_name"]) {
			return Mutation{}, gmailMovedOn("label")
		}
		stored.Payload["label"] = live.ID // the label itself, whatever it is called
	case GmailReplaceFilterOperation:
		live, ok := mailbox.filterByID(stringFromAny(m.Payload["filter_id"]))
		expected := mapFromAny(m.Payload["expected_filter"])
		if !ok || gmailFilterKey(live.Criteria, live.Action) != gmailFilterKey(mapFromAny(expected["criteria"]), mapFromAny(expected["action"])) {
			return Mutation{}, gmailMovedOn("filter")
		}
	}
	if err := s.enrichGmailSettingsMutation(ctx, 0, &stored, mailbox, created); err != nil {
		field := errorPath(err, []string{"action.add_labels", "action.remove_labels"})
		if field == "" && strings.Contains(err.Error(), "already") {
			field = map[string]string{GmailCreateLabelOperation: "name", GmailUpdateLabelOperation: "new_name"}[m.Operation]
		}
		return Mutation{}, invalidEdit(field, sentence(err))
	}
	m.Preview = stored.Preview // the payload's snapshot stays as it was reviewed
	return m, nil
}

func gmailMovedOn(what string) error {
	return &EditError{HTTPStatus: http.StatusConflict, Precondition: true,
		Message: "This " + what + " has changed in Gmail since this was proposed, so the change would not run. Reject it, or ask for a new request."}
}

func gmailLabelExists(name string, mailbox gmailMailbox, created map[string]bool) bool {
	_, err := mailbox.resolveLabel(name)
	return !errors.Is(err, errNoGmailLabel) || created[strings.ToLower(name)]
}

// gmailLabelsMadeBy is every label name these changes create, in lower case.
func gmailLabelsMadeBy(changes []Mutation) map[string]bool {
	out := map[string]bool{}
	for _, m := range changes {
		if m.Operation == GmailCreateLabelOperation {
			out[strings.ToLower(stringFromAny(m.Payload["name"]))] = true
		}
		for _, name := range gmailLabelsNamed(m)["create_and_add_labels"] {
			out[strings.ToLower(name)] = true
		}
	}
	return out
}

// gmailLabelsNamed is the labels a filter or a conversation's change names, by
// what it does with them.
func gmailLabelsNamed(m Mutation) map[string][]string {
	lists := m.Payload
	switch m.Operation {
	case GmailCreateFilterOperation, GmailReplaceFilterOperation:
		lists = mapFromAny(m.Payload["action"])
	case GmailModifyThreadLabelsOperation:
	default:
		return nil
	}
	out := map[string][]string{}
	for _, key := range []string{"add_labels", "create_and_add_labels", "remove_labels"} {
		out[key] = stringSliceFromAny(lists[key])
	}
	return out
}

// checkGmailSiblings refuses an edit that would break, or repeat, another
// change of the same request, and names it.
func checkGmailSiblings(m, before Mutation, others []Mutation, mailbox gmailMailbox) error {
	nameKey := map[string]string{GmailCreateLabelOperation: "name", GmailUpdateLabelOperation: "new_name"}[m.Operation]
	// What the label is called now, what it would have been, and will be.
	now := stringFromAny(before.Payload["expected_name"])
	was, name := orText(stringFromAny(before.Payload[nameKey]), now), orText(stringFromAny(m.Payload[nameKey]), now)
	renamed := nameKey != "" && !strings.EqualFold(name, was)
	made := gmailLabelsMadeBy(append(slices.Clone(others), before))
	makes := gmailLabelsMadeBy(append(slices.Clone(others), m))
	for _, other := range others {
		if err := checkGmailNamesNoMovedLabel(m, before, other); err != nil {
			return err
		}
		if renamed {
			for _, key := range []string{"name", "new_name"} {
				if isGmailSettingsOperation(other.Operation) && strings.EqualFold(stringFromAny(other.Payload[key]), name) {
					return invalidEdit(nameKey, fmt.Sprintf("Another change in this request already uses the name %q: %s.", name, other.Title))
				}
			}
		}
		for key, labels := range gmailLabelsNamed(other) {
			for _, label := range labels {
				uses := renamed && !strings.EqualFold(label, name) && (strings.EqualFold(label, was) || strings.EqualFold(label, now))
				// The other way round: it would make a label of the new name.
				clashes := renamed && now != "" && key == "create_and_add_labels" && strings.EqualFold(label, name) && !strings.EqualFold(label, now)
				orphaned := key != "create_and_add_labels" && gmailLabelExists(label, mailbox, made) && !gmailLabelExists(label, mailbox, makes)
				if uses {
					return invalidEdit(nameKey, fmt.Sprintf("Another change in this request uses the label %q, so it cannot be renamed here: %s.", label, other.Title))
				}
				if clashes {
					return invalidEdit(nameKey, fmt.Sprintf("Another change in this request makes the label %q, so this one cannot take that name: %s.", label, other.Title))
				}
				if orphaned {
					return invalidEdit("", fmt.Sprintf("Another change in this request needs the label %q that this one creates: %s.", label, other.Title))
				}
			}
		}
		if isGmailFilterOperation(m.Operation) && other.Operation != GmailDeleteFilterOperation && isGmailFilterOperation(other.Operation) &&
			gmailRuleKey(m) == gmailRuleKey(other) && gmailRuleKey(m) != gmailRuleKey(before) {
			return invalidEdit("", "Another change in this request already makes this filter: "+other.Title+".")
		}
	}
	return nil
}

// checkGmailNamesNoMovedLabel refuses an edit that has a filter or a
// conversation name a label which other, a change of the same request, renames
// or deletes: what the name finds depends on which of them runs first.
func checkGmailNamesNoMovedLabel(m, before, other Mutation) error {
	from, to := stringFromAny(other.Payload["expected_name"]), stringFromAny(other.Payload["new_name"])
	gone := []string{from, to}
	does := fmt.Sprintf("renames the label %q to %q", from, to)
	switch {
	case other.Operation == GmailDeleteLabelOperation:
		gone, does = []string{from, stringFromAny(other.Payload["label_id"])}, fmt.Sprintf("deletes the label %q", from)
	case other.Operation != GmailUpdateLabelOperation || to == "" || strings.EqualFold(from, to):
		return nil
	}
	had := gmailLabelsNamed(before)
	for key, labels := range gmailLabelsNamed(m) {
		for _, label := range labels {
			if slices.Contains(had[key], label) || !slices.ContainsFunc(gone, func(name string) bool { return strings.EqualFold(label, name) }) {
				continue
			}
			path := key
			if isGmailFilterOperation(m.Operation) {
				path = "action." + key
			}
			return invalidEdit(path, "Another change in this request "+does+", so this one cannot name it: "+other.Title+".")
		}
	}
	return nil
}

func orText(value, fallback string) string {
	if value == "" {
		return fallback
	}
	return value
}

// gmailRuleKey is what a proposed filter does, whatever order its labels are
// in. Its labels may not exist yet, so they are compared by name.
func gmailRuleKey(m Mutation) string {
	action := cloneMap(mapFromAny(m.Payload["action"]))
	adds := append(stringSliceFromAny(action["add_labels"]), stringSliceFromAny(action["create_and_add_labels"])...)
	removes := stringSliceFromAny(action["remove_labels"])
	for _, key := range []string{"add_labels", "create_and_add_labels", "remove_labels"} {
		delete(action, key)
	}
	for _, names := range [][]string{adds, removes} {
		for i := range names {
			names[i] = strings.ToLower(names[i])
		}
	}
	return gmailFilterKey(mapFromAny(m.Payload["criteria"]), map[string]any{"addLabelIds": adds, "removeLabelIds": removes}) + "|" + gmailFilterKey(action, nil)
}
