package mutations

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Editing a proposed policy change. A policy decides what runs without a
// reviewer, so an edit has no rules of its own: the edited spec goes through
// the proposal's validator (policyChangeFromInput) and is judged from the start
// against the policies as they are (reviewPolicyChange), and the card shows that
// verdict. The request stays waiting even when the change now only narrows.

var (
	policyModeOptions = []editOption{{PolicyModeOff, "Off"}, {PolicyModeDryRun, "Dry run: only says what it would approve"}, {PolicyModeEnforce, "On: approves by itself"}}

	policyMatchColumns = []editColumn{{Key: "min", Label: "At least", Widget: widgetText}, {Key: "max", Label: "At most", Widget: widgetText},
		{Key: "in", Label: "One of", Widget: widgetText}, {Key: "absent", Label: "Must not be set", Widget: widgetCheckbox}}
	policyDenyColumns = []editColumn{{Key: "below", Label: "Below", Widget: widgetText}, {Key: "above", Label: "Above", Widget: widgetText}, {Key: "in", Label: "One of", Widget: widgetText}}

	policyLimitFields = []struct {
		key, label string
		step       float64
	}{
		{"max_per_day", "Changes a day", 1}, {"max_per_hour", "Changes an hour", 1}, {"min_interval_minutes", "Minutes between changes", 1},
		{"input_max_age_minutes", "Oldest reading, in minutes", 1}, {"pause_after_manual_change_hours", "Hours off after a change by hand", 0.25},
	}
)

const policyTargetReason = "which policy, kind of change or grantee this is about was reviewed as proposed; reject the request if it is wrong"

var policyChangeEditSpec = editSpec{
	Preview:  "policy_change",
	Lookup:   true,
	Siblings: true,
	Judged:   true,
	Fields: func(m Mutation) []editField {
		switch stringFromAny(m.Payload["action"]) {
		case policyActionPut:
			return policyFields(mapFromAny(m.Payload["policy"]))
		case policyActionSetMode:
			return []editField{{Path: "mode", Label: "Mode", Widget: widgetSelect, Value: m.Payload["mode"], Options: policyModeOptions, Required: true}}
		case policyActionGrant:
			grant := mapFromAny(m.Payload["grant"])
			return []editField{
				{Path: "grant.label", Label: "Label", Widget: widgetText, Value: grant["label"], MaxLength: 200},
				{Path: "grant.expires_at", Label: "Ends", Widget: widgetDateTime, Value: specTimeValue(grant["expires_at"]), Timed: true, Required: true},
			}
		}
		return nil
	},
	Fixed: []fixedField{
		{Path: "action", Reason: policyTargetReason}, {Path: "policy_id", Reason: policyTargetReason}, {Path: "grant_id", Reason: policyTargetReason},
		{Path: "enabled", Reason: policyTargetReason}, {Path: "policy.id", Reason: policyTargetReason}, {Path: "policy.operation", Reason: policyTargetReason},
		{Path: "policy.account", Reason: policyTargetReason}, {Path: "grant.id", Reason: policyTargetReason}, {Path: "grant.policy_id", Reason: policyTargetReason},
		{Path: "grant.token_id", Reason: policyTargetReason}, {Path: "grant.principal", Reason: policyTargetReason},
	},
	Apply: applyPolicyEdit,
}

func policyFields(policy map[string]any) []editField {
	settings := []editOption{}
	for _, name := range sortedKeys(policyFieldsFor(stringFromAny(policy["operation"]))) {
		settings = append(settings, editOption{name, name})
	}
	rules := func(path, label, warning string, columns []editColumn) editField {
		return editField{Path: "policy." + path, Label: label, Widget: widgetRows, Value: policyRuleRows(policy[path], columns), Warning: warning, Add: true,
			Columns: append([]editColumn{{Key: "field", Label: "Setting", Widget: widgetSelect, Options: settings}}, columns...)}
	}
	fields := []editField{
		{Path: "policy.mode", Label: "Mode", Widget: widgetSelect, Value: policy["mode"], Options: policyModeOptions, Required: true},
		rules("match", "Applies when", "Every rule has to hold. Separate several values with commas.", policyMatchColumns),
		rules("deny", "Refused when", "Any one of these refuses a proposal.", policyDenyColumns),
	}
	limits := mapFromAny(policy["limits"])
	for _, limit := range policyLimitFields {
		fields = append(fields, editField{Path: "policy.limits." + limit.key, Label: limit.label, Widget: widgetNumber, Value: limits[limit.key],
			Min: number(limit.step), Max: number(100000), Step: number(limit.step), Clearable: true, ClearLabel: "No limit"})
	}
	return append(fields,
		editField{Path: "policy.valid_from", Label: "Starts", Widget: widgetDateTime, Value: specTimeValue(policy["valid_from"]), Timed: true, Clearable: true, ClearLabel: "Not set"},
		editField{Path: "policy.valid_until", Label: "Ends", Widget: widgetDateTime, Value: specTimeValue(policy["valid_until"]), Timed: true, Clearable: true, ClearLabel: "Not set"})
}

// applyPolicyEdit puts the edited values in the stored spec and hands it to the
// proposal's validator, whose canonical payload is what is stored.
func applyPolicyEdit(m Mutation, fields map[string]any) (map[string]any, map[string]any, error) {
	for _, path := range sortedPaths(fields) {
		value, err := policyEditValue(path, fields[path])
		if err != nil {
			return nil, nil, invalidEdit(path, sentence(err))
		}
		at, key := m.Payload, path
		if cut := strings.LastIndex(path, "."); cut >= 0 {
			key = path[cut+1:]
			for _, step := range strings.Split(path[:cut], ".") {
				next, ok := at[step].(map[string]any)
				if !ok {
					next = map[string]any{}
					at[step] = next
				}
				at = next
			}
		}
		if value == nil {
			delete(at, key)
		} else {
			at[key] = value
		}
	}
	payload, err := policyChangeFromInput(MutationInput{Raw: m.Payload, Account: m.Account, Reason: m.Reason})
	if err != nil {
		return nil, nil, invalidEdit(policyErrorPath(err, fields), sentence(err))
	}
	return payload, m.Preview, nil
}

// policyErrorPath is the edited field a validator's error is about.
func policyErrorPath(err error, fields map[string]any) string {
	paths := sortedPaths(fields)
	if len(paths) == 1 {
		return paths[0]
	}
	for _, path := range paths {
		if strings.Contains(err.Error(), path[strings.LastIndex(path, ".")+1:]) {
			return path
		}
	}
	return ""
}

// policyEditValue is an edited value as a spec holds it, nil for one taken out.
func policyEditValue(path string, value any) (any, error) {
	switch {
	case value == nil:
		return nil, nil
	case path == "policy.match":
		return policyRules(value, policyMatchColumns)
	case path == "policy.deny":
		return policyRules(value, policyDenyColumns)
	case strings.HasPrefix(path, "policy.limits."):
		// Zero would read as no limit, which has a choice of its own.
		amount, ok := numberValue(value)
		if path == "policy.limits.pause_after_manual_change_hours" {
			if !ok || amount <= 0 {
				return nil, fmt.Errorf("enter a number above 0, or choose No limit")
			}
		} else if !ok || amount <= 0 || amount != math.Trunc(amount) {
			return nil, fmt.Errorf("enter a whole number of at least 1, or choose No limit")
		}
		return amount, nil
	case strings.HasPrefix(path, "policy.valid_") || path == "grant.expires_at":
		boundary := mapFromAny(value)
		zone, err := time.LoadLocation(stringFromAny(boundary["timeZone"]))
		if err != nil || stringFromAny(boundary["timeZone"]) == "" {
			return nil, fmt.Errorf("enter a time zone, such as America/New_York")
		}
		at, err := time.ParseInLocation("2006-01-02T15:04", stringFromAny(boundary["dateTime"]), zone)
		if err != nil {
			return nil, fmt.Errorf("enter a date and a time")
		}
		return at.UTC().Format(time.RFC3339), nil
	}
	text, ok := value.(string)
	if !ok {
		return nil, fmt.Errorf("this must be text")
	}
	return text, nil
}

// specTimeValue is a spec's time as the form shows it.
func specTimeValue(value any) any {
	at, err := parseSpecTime(value, "")
	if err != nil || at.IsZero() {
		return nil
	}
	return map[string]any{"all_day": false, "date_time": at.Format("2006-01-02T15:04"), "time_zone": "UTC"}
}

// policyRuleRows is a spec's rules as rows of a form, a row for each setting. A
// list of values is shown as JSON without its brackets, so that the text "70"
// and the number 70 stay apart.
func policyRuleRows(rules any, columns []editColumn) []any {
	rows, byName := []any{}, mapFromAny(rules)
	for _, name := range sortedPaths(byName) {
		rule, row := mapFromAny(byName[name]), map[string]any{"field": name}
		for _, column := range columns {
			switch value := rule[column.Key]; {
			case value == nil:
			case column.Widget == widgetCheckbox:
				row[column.Key] = value == true
			default:
				encoded, _ := json.Marshal(value)
				row[column.Key] = strings.TrimSuffix(strings.TrimPrefix(string(encoded), "["), "]")
			}
		}
		rows = append(rows, row)
	}
	return rows
}

// policyRules reads the rows back. What a rule may say is the validator's to
// judge; nothing is dropped here, because a rule that goes missing widens.
func policyRules(value any, columns []editColumn) (map[string]any, error) {
	rows, ok := value.([]any)
	if !ok {
		return nil, fmt.Errorf("the rules must be a list")
	}
	rules := map[string]any{}
	for _, item := range rows {
		row := mapFromAny(item)
		name, _ := row["field"].(string)
		if name == "" {
			return nil, fmt.Errorf("choose the setting of every rule")
		}
		if rules[name] != nil {
			return nil, fmt.Errorf("%s has two rules; put them in one", name)
		}
		rule := map[string]any{}
		for _, key := range sortedPaths(row) {
			if key == "field" {
				continue
			}
			known := slices.ContainsFunc(columns, func(column editColumn) bool { return column.Key == key })
			switch cell := row[key].(type) {
			case bool:
				if !known || key != "absent" {
					return nil, fmt.Errorf("%s has no rule %q", name, key)
				}
				if cell {
					rule[key] = true
				}
			case string:
				if !known || key == "absent" {
					return nil, fmt.Errorf("%s has no rule %q", name, key)
				}
				read, err := policyRuleValue(key, strings.TrimSpace(cell))
				if err != nil {
					return nil, fmt.Errorf("%s: %w", name, err)
				}
				if read != nil {
					rule[key] = read
				}
			default:
				return nil, fmt.Errorf("%s: %s must be text", name, key)
			}
		}
		if len(rule) == 0 {
			return nil, fmt.Errorf("%s has an empty rule: fill it in or take it out", name)
		}
		rules[name] = rule
	}
	return rules, nil
}

func policyRuleValue(key, text string) (any, error) {
	if text == "" {
		return nil, nil
	}
	if key != "in" {
		amount, err := strconv.ParseFloat(text, 64)
		if err != nil || math.IsNaN(amount) || math.IsInf(amount, 0) {
			return nil, fmt.Errorf("%q is not a number", text)
		}
		return amount, nil
	}
	values := []any{}
	if json.Unmarshal([]byte("["+text+"]"), &values) != nil {
		// Typed plainly: what reads as a number or true is one, the rest is text.
		values = values[:0]
		for _, part := range strings.Split(text, ",") {
			var one any
			if part = strings.TrimSpace(part); json.Unmarshal([]byte(part), &one) != nil {
				one = part
			}
			values = append(values, one)
		}
	}
	for _, one := range values {
		switch one.(type) {
		case string, float64, bool:
			if one == "" {
				return nil, fmt.Errorf("one of the values is blank")
			}
		default:
			return nil, fmt.Errorf("%q is not a list of values", text)
		}
	}
	return values, nil
}

// lookupEditedPolicyChange judges an edited change as its proposal was: against
// the state as it is now, with the policies that earlier changes of the request
// make.
func (s *PostgresStore) lookupEditedPolicyChange(ctx context.Context, m Mutation, others []Mutation) (Mutation, error) {
	madeHere := map[string]bool{}
	for _, other := range others {
		if other.RequestIndex < m.RequestIndex && stringFromAny(other.Payload["action"]) == policyActionPut {
			madeHere[stringFromAny(mapFromAny(other.Payload["policy"])["id"])] = true
		}
	}
	review, err := reviewPolicyChange(ctx, s.db, m.Payload, madeHere)
	if err != nil {
		return Mutation{}, err
	}
	m.Preview = review.preview()
	return m, nil
}
