package mutations

// Target constraints: which recipients, conversations, files or attendees an
// approval token's operations may touch. A constraint is keyed by operation,
// then by target dimension, and lists the allowed values:
//
//	{"android_messages.send_message": {"recipient": ["+15555550123"]}}
//
// constrainedOperations is the one registry of what can be constrained.
// Validation, enforcement, the CLI, the catalog JSON and every review surface
// read it; a new dimension is one entry here plus its tests. Dimensions of an
// operation are ANDed, and every target a payload names must be allowed. A
// target that is missing, malformed or cannot be read is refused, and so is
// every mutation when a stored constraint is not one this code understands:
// a constraint only ever restricts, and never by being ignored.

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/mail"
	"slices"
	"sort"
	"strings"
)

// ApprovalConstraints is operation -> dimension -> allowed values.
type ApprovalConstraints map[string]map[string][]string

const maxApprovalConstraintValues = 50

// Value formats: how a surface prints a dimension's values, and which
// contact card names one.
const (
	constraintFormatPhone     = "phone"
	constraintFormatEmail     = "email"
	constraintFormatID        = "id"
	constraintFormatTempRange = "temp_range"
)

// targetDimension is one kind of target an operation's payload names.
type targetDimension struct {
	Name  string
	Label string
	// Only opens the plain-words limit ("only to" +15555550123).
	Only string
	// Open says the dimension is unlimited while another one is limited; ""
	// when the limit on the other already refuses it.
	Open    string
	Format  string
	Example string
	// normalize is the exact form values are compared in, for an allowed
	// value and for a payload's target alike.
	normalize func(string) (string, error)
	// targets is every target the payload names, unnormalized. applies is
	// false when the payload reaches nobody on this dimension (an event that
	// emails no attendee). An error means it cannot be told, and is refused.
	targets func(payload map[string]any) (targets []string, applies bool, err error)
}

// constrainedOperation is an operation whose targets a grant can limit.
type constrainedOperation struct {
	// Action opens every line about it: "Send texts".
	Action string
	// Any is the whole line with no constraint at all.
	Any string
	// None is the line of an operation whose escalated payloads the grant
	// does not confirm, so it reaches no target.
	None string
	// Limited is the whole line under any constraint, for an operation whose
	// payload cannot show everyone it reaches: a constraint then refuses
	// every payload that reaches anybody. "" lists the allowed values.
	Limited string
	// Exclusive marks dimensions that are alternatives: a payload names one
	// of them, so constraining two would allow nothing.
	Exclusive  bool
	Dimensions []targetDimension
}

func (o constrainedOperation) dimension(name string) (targetDimension, bool) {
	for _, d := range o.Dimensions {
		if d.Name == name {
			return d, true
		}
	}
	return targetDimension{}, false
}

func (o constrainedOperation) dimensionNames() string {
	names := make([]string, 0, len(o.Dimensions))
	for _, d := range o.Dimensions {
		names = append(names, d.Name)
	}
	return strings.Join(names, ", ")
}

func eventAttendeeOperation(action, unlimited, none, limited string, targets func(map[string]any) ([]string, bool, error)) constrainedOperation {
	return constrainedOperation{Action: action, Any: unlimited, None: none, Limited: limited, Dimensions: []targetDimension{{
		Name: "attendee", Label: "Attendee", Only: "emailing only", Format: constraintFormatEmail, Example: "user@example.com",
		normalize: normalizeConstraintEmail,
		targets:   targets,
	}}}
}

var constrainedOperations = map[string]constrainedOperation{
	AndroidMessagesSendMessageOperation: {
		Action: "Send texts", Any: "Send texts to ANY recipient",
		Dimensions: []targetDimension{{
			Name: "recipient", Label: "Recipient", Only: "only to", Format: constraintFormatPhone, Example: "+15555550123",
			normalize: normalizeAndroidMessagesRecipient, targets: textRecipientTargets,
		}},
	},
	AppleMessagesSendMessageOperation: {
		Action: "Send iMessages", Any: "Send iMessages to ANY recipient",
		Dimensions: []targetDimension{{
			Name: "recipient", Label: "Recipient", Only: "only to", Format: constraintFormatPhone, Example: "+15555550123",
			normalize: normalizeAppleMessagesRecipient, targets: textRecipientTargets,
		}},
	},
	GmailSendEmailOperation: {
		Action: "Send email", Any: "Send email to ANY recipient",
		Dimensions: []targetDimension{{
			Name: "recipient", Label: "Recipient", Only: "only to", Format: constraintFormatEmail, Example: "user@example.com",
			normalize: normalizeConstraintEmail, targets: emailRecipientTargets,
		}},
	},
	SlackSendMessageOperation: {
		Action: "Send Slack messages", Any: "Send Slack messages to ANY channel or person", Exclusive: true,
		Dimensions: []targetDimension{
			{
				Name: "conversation", Label: "Conversation ID", Only: "only in", Format: constraintFormatID, Example: "C0123456789",
				normalize: func(v string) (string, error) {
					if v = strings.TrimSpace(v); !slackConversationIDPattern.MatchString(v) {
						return "", fmt.Errorf("%q is not a Slack C, D or G conversation ID", v)
					}
					return v, nil
				},
				targets: alternativeTarget("conversation_id", "user_id"),
			},
			{
				Name: "user", Label: "User ID", Only: "only to", Format: constraintFormatID, Example: "U0123456789",
				normalize: func(v string) (string, error) {
					if v = strings.TrimSpace(v); !slackUserIDPattern.MatchString(v) {
						return "", fmt.Errorf("%q is not a Slack U or W user ID", v)
					}
					return v, nil
				},
				targets: alternativeTarget("user_id", "conversation_id"),
			},
		},
	},
	GoogleDriveAddPermissionOperation: {
		Action: "Share Drive files", Any: "Share ANY Drive file with ANYONE",
		Dimensions: []targetDimension{
			{
				Name: "file", Label: "File ID", Only: "only file", Open: "ANY file", Format: constraintFormatID, Example: "example-file-id",
				normalize: func(v string) (string, error) {
					if v = strings.TrimSpace(v); !driveID.MatchString(v) {
						return "", fmt.Errorf("%q is not a Drive file ID", v)
					}
					return v, nil
				},
				targets: func(payload map[string]any) ([]string, bool, error) {
					id, err := payloadString(payload, "file_id")
					return []string{id}, true, err
				},
			},
			{
				Name: "grantee", Label: "Shared with", Only: "only with", Open: "with ANYONE", Format: constraintFormatEmail, Example: "user@example.com",
				normalize: normalizeConstraintEmail, targets: driveGranteeTargets,
			},
		},
	},
	CalendarCreateEventOperation: eventAttendeeOperation("Create calendar events", "Create calendar events that email ANY attendee", "Create calendar events, emailing nobody", "", newEventAttendeeTargets),
	CalendarUpdateEventOperation: eventAttendeeOperation("Update calendar events", "Update calendar events, emailing ANY attendee", "Update calendar events, emailing nobody",
		"Update calendar events, emailing nobody (an update can email guests outside any allowlist)", updatedEventAttendeeTargets),
	ResideoSetThermostatOperation: {
		Action: "Set the thermostat", Any: "Set the thermostat to ANY temperature",
		Dimensions: []targetDimension{
			{
				Name: "device", Label: "Device ID", Only: "only device", Format: constraintFormatID, Example: "THERMOSTAT01",
				normalize: func(v string) (string, error) {
					v = strings.TrimSpace(v)
					if v == "" || len(v) > 128 || strings.ContainsAny(v, " \t\r\n,;") {
						return "", fmt.Errorf("%q is not a thermostat device ID", v)
					}
					return v, nil
				},
				targets: func(payload map[string]any) ([]string, bool, error) {
					id, err := payloadString(payload, "device_id")
					return []string{id}, true, err
				},
			},
			{
				Name: "temperature", Label: "Temperature range (°F)", Only: "temperature", Format: constraintFormatTempRange, Example: "55-72",
				normalize: normalizeThermostatTempRange,
				targets:   thermostatSetpointTargets,
			},
		},
	},
}

// unconstrainedOptIn lists the explicit opt-in operations that deliberately
// declare no target dimension, and why. A parity test holds every explicit
// opt-in operation to one list or the other.
var unconstrainedOptIn = map[string]string{
	GoogleDriveUpdatePermissionOperation: "changes one existing share, named by an opaque permission ID",
	GoogleDriveRemovePermissionOperation: "removes one existing share, named by an opaque permission ID",
	GmailDeleteFilterOperation:           "deletes Zach's own setting; it reaches nobody else",
	GmailDeleteLabelOperation:            "deletes Zach's own label; it reaches nobody else",
	CalendarDeleteEventOperation:         "the payload names the event, not the attendees a deletion would email",
	ScreenTimelapsePurgeMomentOperation:  "deletes Zach's own recording; it reaches nobody else",
}

// parseThermostatTempRange parses a temperature range such as "55-72",
// "55..72" or "55.5-72.5°F" into inclusive bounds in degrees Fahrenheit.
func parseThermostatTempRange(raw string) (float64, float64, string, error) {
	cleaned := strings.TrimSpace(raw)
	cleaned = strings.TrimSuffix(cleaned, "°F")
	cleaned = strings.TrimSuffix(cleaned, "°f")
	cleaned = strings.TrimSuffix(cleaned, "°")
	cleaned = strings.TrimSuffix(cleaned, "F")
	cleaned = strings.TrimSuffix(cleaned, "f")
	cleaned = strings.TrimSpace(cleaned)
	var parts []string
	switch {
	case strings.Contains(cleaned, ".."):
		parts = strings.Split(cleaned, "..")
	case strings.Contains(cleaned, "–"):
		parts = strings.Split(cleaned, "–")
	default:
		parts = strings.Split(cleaned, "-")
	}
	if len(parts) != 2 {
		return 0, 0, "", fmt.Errorf("%q is not a temperature range (want MIN-MAX, e.g. 55-72)", raw)
	}
	lo, err := thermostatDegrees(strings.TrimSpace(parts[0]), "min temperature")
	if err != nil || lo == nil {
		return 0, 0, "", fmt.Errorf("%q: %v", raw, err)
	}
	hi, err := thermostatDegrees(strings.TrimSpace(parts[1]), "max temperature")
	if err != nil || hi == nil {
		return 0, 0, "", fmt.Errorf("%q: %v", raw, err)
	}
	if *lo > *hi {
		return 0, 0, "", fmt.Errorf("%q has min temperature %g above max %g", raw, *lo, *hi)
	}
	return *lo, *hi, fmt.Sprintf("%g-%g", *lo, *hi), nil
}

func normalizeThermostatTempRange(raw string) (string, error) {
	_, _, canonical, err := parseThermostatTempRange(raw)
	return canonical, err
}

func thermostatSetpointTargets(payload map[string]any) ([]string, bool, error) {
	change, ok := thermostatChangeFromPayload(payload)
	if !ok || (change.Heat == nil && change.Cool == nil) {
		return nil, true, errors.New("thermostat payload has no readable temperature setpoint")
	}
	var out []string
	if change.Heat != nil {
		out = append(out, fmt.Sprintf("%g", *change.Heat))
	}
	if change.Cool != nil {
		out = append(out, fmt.Sprintf("%g", *change.Cool))
	}
	return out, true, nil
}

func thermostatTempRangeRefusal(allowedRange string, payload map[string]any) string {
	lo, hi, canonical, err := parseThermostatTempRange(allowedRange)
	if err != nil {
		return fmt.Sprintf("unreadable temperature range %q: %v", allowedRange, err)
	}
	change, ok := thermostatChangeFromPayload(payload)
	if !ok || (change.Heat == nil && change.Cool == nil) {
		return "thermostat payload has no readable temperature setpoint"
	}
	var outside []string
	if change.Heat != nil && (*change.Heat < lo || *change.Heat > hi) {
		outside = append(outside, fmt.Sprintf("heat_setpoint %g°F is outside %s°F", *change.Heat, canonical))
	}
	if change.Cool != nil && (*change.Cool < lo || *change.Cool > hi) {
		outside = append(outside, fmt.Sprintf("cool_setpoint %g°F is outside %s°F", *change.Cool, canonical))
	}
	return strings.Join(outside, "; ")
}

// normalizeConstraintEmail is the lowercased address of one mailbox, without
// its display name. It is strict where the send path is lenient: an entry
// that could carry a second address is refused, not read as its last one.
func normalizeConstraintEmail(value string) (string, error) {
	value = strings.TrimSpace(value)
	parsed, err := mail.ParseAddress(value)
	if err != nil || strings.Count(value, "@") != 1 {
		return "", fmt.Errorf("%q is not one email address", value)
	}
	return strings.ToLower(parsed.Address), nil
}

func payloadString(payload map[string]any, key string) (string, error) {
	value, ok := payload[key].(string)
	if !ok || strings.TrimSpace(value) == "" {
		return "", fmt.Errorf("the payload has no %s", key)
	}
	return value, nil
}

// payloadStrings reads a list of strings, decoded or in memory. An absent or
// null list is empty; anything else that is not all strings is an error.
func payloadStrings(value any, key string) ([]string, error) {
	switch items := value.(type) {
	case nil:
		return nil, nil
	case []string:
		return items, nil
	case []any:
		out := make([]string, 0, len(items))
		for _, item := range items {
			text, ok := item.(string)
			if !ok {
				return nil, fmt.Errorf("%s has an entry that is not text", key)
			}
			out = append(out, text)
		}
		return out, nil
	}
	return nil, fmt.Errorf("%s is not a list", key)
}

// textRecipientTargets is a text's one recipient or every member of its group.
func textRecipientTargets(payload map[string]any) ([]string, bool, error) {
	_, group := payload["recipients"]
	if !group {
		one, err := payloadString(payload, "recipient")
		return []string{one}, true, err
	}
	if _, single := payload["recipient"]; single {
		return nil, true, errors.New("the payload names both recipient and recipients")
	}
	members, err := payloadStrings(payload["recipients"], "recipients")
	return members, true, err
}

// emailRecipientTargets is to, cc and bcc of the message and of every
// variant, whichever is selected.
func emailRecipientTargets(payload map[string]any) ([]string, bool, error) {
	var out []string
	add := func(value any, what string) error {
		message, ok := value.(map[string]any)
		if !ok {
			return fmt.Errorf("the %s cannot be read", what)
		}
		found := 0
		for _, field := range []string{"to", "cc", "bcc"} {
			addresses, err := payloadStrings(message[field], field)
			if err != nil {
				return fmt.Errorf("%s: %w", what, err)
			}
			found += len(addresses)
			out = append(out, addresses...)
		}
		if found == 0 {
			return fmt.Errorf("the %s has no recipient", what)
		}
		return nil
	}
	if err := add(payload["message"], "message"); err != nil {
		return nil, true, err
	}
	variants, err := payloadObjects(payload["variants"], "variants")
	if err != nil {
		return nil, true, err
	}
	for i, variant := range variants {
		if err := add(variant["message"], fmt.Sprintf("variant %d", i+1)); err != nil {
			return nil, true, err
		}
	}
	return out, true, nil
}

// payloadObjects reads a list of objects, decoded or in memory.
func payloadObjects(value any, key string) ([]map[string]any, error) {
	switch items := value.(type) {
	case nil:
		return nil, nil
	case []map[string]any:
		return items, nil
	case []any:
		out := make([]map[string]any, 0, len(items))
		for _, item := range items {
			object, ok := item.(map[string]any)
			if !ok {
				return nil, fmt.Errorf("%s has an entry that is not an object", key)
			}
			out = append(out, object)
		}
		return out, nil
	}
	return nil, fmt.Errorf("%s is not a list", key)
}

// alternativeTarget reads key, refusing a payload that names other instead
// or as well.
func alternativeTarget(key, other string) func(map[string]any) ([]string, bool, error) {
	return func(payload map[string]any) ([]string, bool, error) {
		if value, present := payload[other]; present && value != nil && value != "" {
			return nil, true, fmt.Errorf("the payload names %s %v", other, value)
		}
		id, err := payloadString(payload, key)
		return []string{id}, true, err
	}
}

// driveGranteeTargets is the person or group shared with. A domain or anyone
// share has no one grantee, so it never passes.
func driveGranteeTargets(payload map[string]any) ([]string, bool, error) {
	kind, _ := payload["permission_type"].(string)
	if kind != "user" && kind != "group" {
		return nil, true, fmt.Errorf("the payload shares with permission_type %q, not one user or group", kind)
	}
	if domain, present := payload["domain"]; present && domain != nil && domain != "" {
		return nil, true, fmt.Errorf("the payload also names domain %v", domain)
	}
	email, err := payloadString(payload, "email_address")
	return []string{email}, true, err
}

// calendarEmails says whether an event payload emails anyone: every
// send_updates but none, the empty one included.
func calendarEmails(payload map[string]any) (bool, error) {
	raw := ""
	if value := payload["send_updates"]; value != nil {
		text, ok := value.(string)
		if !ok {
			return false, errors.New("send_updates cannot be read")
		}
		raw = text
	}
	mode, err := normalizeCalendarSendUpdates(raw)
	return mode != "none", err
}

// updatedEventAttendeeTargets refuses every update that emails. Google also
// emails the guests already on the event, those the update drops included,
// and the payload does not name them: a listed attendee proves nothing.
func updatedEventAttendeeTargets(payload map[string]any) ([]string, bool, error) {
	emails, err := calendarEmails(payload)
	if err != nil || !emails {
		return nil, err != nil, err
	}
	return nil, true, errors.New("an update can email guests already on the event, whom the payload does not name; use send_updates none")
}

// newEventAttendeeTargets is everyone a new event emails: its attendees
// unless send_updates is none.
func newEventAttendeeTargets(payload map[string]any) ([]string, bool, error) {
	emails, err := calendarEmails(payload)
	if err != nil || !emails {
		return nil, err != nil, err
	}
	var out []string
	for _, holder := range []any{payload, payload["event"]} {
		object, ok := holder.(map[string]any)
		if !ok {
			if holder == nil {
				continue
			}
			return nil, true, errors.New("the event cannot be read")
		}
		attendees, err := payloadObjects(object["attendees"], "attendees")
		if err != nil {
			return nil, true, err
		}
		for _, attendee := range attendees {
			email, err := payloadString(attendee, "email")
			if err != nil {
				return nil, true, errors.New("an attendee has no email")
			}
			out = append(out, email)
		}
	}
	return out, len(out) > 0, nil
}

// normalizeApprovalConstraints checks constraints against the registry and
// returns them normalized. nil is no constraint; an empty object or list is
// an error, so nothing that looks like a limit is quietly none.
func normalizeApprovalConstraints(c ApprovalConstraints) (ApprovalConstraints, error) {
	if c == nil {
		return nil, nil
	}
	if len(c) == 0 {
		return nil, badApprovalInput("constraints names no operation: leave it out, or name an operation, a dimension and the allowed values")
	}
	out := ApprovalConstraints{}
	for _, op := range slices.Sorted(maps.Keys(c)) {
		declared, ok := constrainedOperations[op]
		if !ok {
			return nil, badApprovalInput("%s takes no target constraint; constraints are for %s", op, strings.Join(slices.Sorted(maps.Keys(constrainedOperations)), ", "))
		}
		dims := c[op]
		if len(dims) == 0 {
			return nil, badApprovalInput("constraints for %s names no dimension; it has %s", op, declared.dimensionNames())
		}
		if declared.Exclusive && len(dims) > 1 {
			return nil, badApprovalInput("constraints for %s may use one of %s: a mutation names only one, so together they would allow nothing", op, declared.dimensionNames())
		}
		out[op] = map[string][]string{}
		for _, name := range slices.Sorted(maps.Keys(dims)) {
			dimension, ok := declared.dimension(name)
			if !ok {
				return nil, badApprovalInput("%s has no constraint dimension %q; it has %s", op, name, declared.dimensionNames())
			}
			if len(dims[name]) == 0 {
				return nil, badApprovalInput("constraints for %s %s lists no allowed value", op, name)
			}
			if dimension.Format == constraintFormatTempRange && len(dims[name]) > 1 {
				return nil, badApprovalInput("constraints for %s %s takes one range (MIN-MAX), not %d", op, name, len(dims[name]))
			}
			if len(dims[name]) > maxApprovalConstraintValues {
				return nil, badApprovalInput("constraints for %s %s lists %d values; at most %d", op, name, len(dims[name]), maxApprovalConstraintValues)
			}
			values := make([]string, 0, len(dims[name]))
			for _, raw := range dims[name] {
				value, err := dimension.normalize(raw)
				if err != nil {
					return nil, badApprovalInput("constraints for %s %s: %v", op, name, err)
				}
				values = append(values, value)
			}
			out[op][name] = normalizedList(values)
		}
	}
	return out, nil
}

// constraintRefusal is why the constraints do not allow one mutation, or "".
func constraintRefusal(c ApprovalConstraints, operation string, payload map[string]any) string {
	if c == nil {
		return ""
	}
	// Judged as a whole, so one entry this code cannot read voids the grant.
	known, err := normalizeApprovalConstraints(c)
	if err != nil {
		return "this grant carries a target constraint PDW does not understand, so it allows nothing: " + err.Error()
	}
	var reasons []string
	for _, dimension := range constrainedOperations[operation].Dimensions {
		allowed, constrained := known[operation][dimension.Name]
		if !constrained {
			continue
		}
		if dimension.Format == constraintFormatTempRange {
			if len(allowed) != 1 {
				reasons = append(reasons, fmt.Sprintf("%s %s constraint must be one range", operation, dimension.Name))
				continue
			}
			if why := thermostatTempRangeRefusal(allowed[0], payload); why != "" {
				reasons = append(reasons, fmt.Sprintf("%s %s: %s", operation, dimension.Name, why))
			}
			continue
		}
		targets, applies, err := dimension.targets(payload)
		if err == nil && !applies {
			continue
		}
		if err == nil && len(targets) == 0 {
			err = errors.New("the payload names none")
		}
		if err != nil {
			reasons = append(reasons, fmt.Sprintf("%s %s cannot be matched to the ones this grant allows: %v", operation, dimension.Name, err))
			continue
		}
		var outside []string
		for _, target := range targets {
			value, err := dimension.normalize(target)
			if err != nil {
				outside = append(outside, fmt.Sprintf("%q (malformed)", target))
			} else if !slices.Contains(allowed, value) {
				outside = append(outside, value)
			}
		}
		if len(outside) > 0 {
			reasons = append(reasons, fmt.Sprintf("%s %s %s is not one this grant allows", operation, dimension.Name, strings.Join(normalizedList(outside), ", ")))
		}
	}
	return strings.Join(reasons, "; ")
}

// narrowConstraints applies Zach's constraints to the ones asked for: he may
// add a limit or shorten a list, never widen or drop one. kept says whether
// the grant still reaches an operation; the constraint of one it no longer
// reaches goes with it.
func narrowConstraints(requested, override ApprovalConstraints, kept func(string) bool) (ApprovalConstraints, error) {
	asked := ApprovalConstraints{}
	for op, dims := range requested {
		if kept(op) {
			asked[op] = dims
		}
	}
	if override == nil {
		if len(asked) == 0 {
			return nil, nil
		}
		return asked, nil
	}
	granted, err := normalizeApprovalConstraints(override)
	if err != nil {
		return nil, err
	}
	for _, op := range slices.Sorted(maps.Keys(asked)) {
		declared := constrainedOperations[op]
		for _, name := range slices.Sorted(maps.Keys(asked[op])) {
			values, ok := granted[op][name]
			if !ok {
				return nil, badApprovalInput("constraints: %s was asked for limited to %s %s, and an approval cannot drop that limit", op, name, strings.Join(asked[op][name], ", "))
			}
			dimension, _ := declared.dimension(name)
			if dimension.Format == constraintFormatTempRange {
				askedLo, askedHi, _, aerr := parseThermostatTempRange(asked[op][name][0])
				grantedLo, grantedHi, _, gerr := parseThermostatTempRange(values[0])
				if aerr != nil || gerr != nil || grantedLo < askedLo || grantedHi > askedHi {
					return nil, badApprovalInput("constraints: %s %s may narrow the requested %s, not widen it", op, name, strings.Join(asked[op][name], ", "))
				}
				continue
			}
			if !subsetOf(values, asked[op][name]) {
				return nil, badApprovalInput("constraints: %s %s may narrow the requested %s, not widen it", op, name, strings.Join(asked[op][name], ", "))
			}
		}
	}
	return granted, nil
}

// Plain words.

// Kinds of target line.
const (
	targetLineAny  = "any"
	targetLineOnly = "only"
	targetLineNone = "none"
)

// ApprovalTargetLine says in plain words who or what one operation of a
// token reaches: "Send texts, only to +1 555 555 0123" (only), "Send texts
// to ANY recipient" (any), or that it reaches nobody (none).
type ApprovalTargetLine struct {
	Operation string `json:"operation"`
	Kind      string `json:"kind"`
	Text      string `json:"text"`
}

// displayConstraintValue spaces a North American number; anything else is
// shown exactly as it is compared.
func displayConstraintValue(format, value string) string {
	if format == constraintFormatPhone && len(value) == 12 && strings.HasPrefix(value, "+1") {
		return "+1 " + value[2:5] + " " + value[5:8] + " " + value[8:]
	}
	if format == constraintFormatTempRange {
		return value + "°F"
	}
	return value
}

func (o constrainedOperation) line(dims map[string][]string) string {
	parts := []string{o.Action}
	for _, d := range o.Dimensions {
		values := dims[d.Name]
		if len(values) == 0 {
			if d.Open != "" {
				parts = append(parts, d.Open)
			}
			continue
		}
		shown := make([]string, 0, len(values))
		for _, value := range values {
			shown = append(shown, displayConstraintValue(d.Format, value))
		}
		parts = append(parts, d.Only+" "+strings.Join(shown, ", "))
	}
	return strings.Join(parts, ", ")
}

// ApprovalTargetLines is a line for every operation spec limits, and for
// every high-risk operation it could limit and does not. Unlimited ones come
// first. A request-scoped token reaches one existing request, so it is never
// "ANY". The web and phone forms compose the same lines while Zach edits
// (approval_token_view.js, approval-tokens.ts); testdata/target_lines.json
// holds the three together.
func ApprovalTargetLines(spec ApprovalTokenSpec) []ApprovalTargetLine {
	named := append(slices.Clone(spec.Operations), slices.Collect(maps.Keys(spec.Constraints))...)
	out := []ApprovalTargetLine{}
	for _, op := range normalizedList(named) {
		declared, ok := constrainedOperations[op]
		if !ok {
			continue
		}
		dims := spec.Constraints[op]
		highRisk := DelegationTierFor(op) == DelegationExplicitOptIn || slices.Contains(spec.HighRiskOperations, op)
		reachesTarget := highRisk || declared.None == ""
		switch {
		case len(dims) == 0 && reachesTarget && spec.Scope == ApprovalScopeOperations:
			out = append(out, ApprovalTargetLine{Operation: op, Kind: targetLineAny, Text: declared.Any})
		case len(dims) == 0:
		case !reachesTarget && spec.Scope == ApprovalScopeOperations:
			out = append(out, ApprovalTargetLine{Operation: op, Kind: targetLineNone, Text: declared.None})
		case declared.Limited != "":
			out = append(out, ApprovalTargetLine{Operation: op, Kind: targetLineNone, Text: declared.Limited})
		default:
			out = append(out, ApprovalTargetLine{Operation: op, Kind: targetLineOnly, Text: declared.line(dims)})
		}
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].Kind == targetLineAny && out[j].Kind != targetLineAny })
	return out
}

// targetLineTexts is the text of spec's lines of these kinds.
func targetLineTexts(spec ApprovalTokenSpec, kinds ...string) []string {
	out := []string{}
	for _, line := range ApprovalTargetLines(spec) {
		if slices.Contains(kinds, line.Kind) {
			out = append(out, line.Text)
		}
	}
	return out
}

// Catalog.

// DelegationTargets is a catalog entry's constrainable targets.
type DelegationTargets struct {
	Action     string                `json:"action"`
	Any        string                `json:"any"`
	None       string                `json:"none,omitempty"`
	Limited    string                `json:"limited,omitempty"`
	Exclusive  bool                  `json:"exclusive,omitempty"`
	Dimensions []DelegationDimension `json:"dimensions"`
}

// DelegationDimension is one target dimension as the catalog serves it.
type DelegationDimension struct {
	Name    string `json:"name"`
	Label   string `json:"label"`
	Only    string `json:"only"`
	Open    string `json:"open,omitempty"`
	Format  string `json:"format"`
	Example string `json:"example"`
}

// delegationTargets is an operation's catalog entry, nil when it has none.
func delegationTargets(operation string) *DelegationTargets {
	declared, ok := constrainedOperations[operation]
	if !ok {
		return nil
	}
	out := &DelegationTargets{Action: declared.Action, Any: declared.Any, None: declared.None, Limited: declared.Limited, Exclusive: declared.Exclusive}
	for _, d := range declared.Dimensions {
		out.Dimensions = append(out.Dimensions, DelegationDimension{Name: d.Name, Label: d.Label, Only: d.Only, Open: d.Open, Format: d.Format, Example: d.Example})
	}
	return out
}

// constraintValuesByFormat collects the values of specs whose dimensions
// have one of the contact formats, for naming the people behind them.
func constraintValuesByFormat(specs ...ApprovalTokenSpec) (phones, emails []string) {
	for _, spec := range specs {
		for op, dims := range spec.Constraints {
			for name, values := range dims {
				dimension, _ := constrainedOperations[op].dimension(name)
				for _, value := range values {
					switch {
					case dimension.Format != constraintFormatPhone && dimension.Format != constraintFormatEmail:
					case strings.Contains(value, "@"):
						emails = append(emails, value)
					default:
						phones = append(phones, value)
					}
				}
			}
		}
	}
	return normalizedList(phones), normalizedList(emails)
}

// Storage.

// constrainedScopePrefix marks the scope of a stored spec that carries
// constraints. A PDW build that predates them ignores the constraints field,
// and would treat the grant as unlimited; it does not know this scope, so it
// lets the token reach nothing and refuses to approve the request. Rolling
// back therefore fails closed, and rolling forward again restores the grant.
// Only the stored JSON carries the mark: decodeApprovalSpec removes it.
const constrainedScopePrefix = "constrained:"

func encodeApprovalSpec(spec ApprovalTokenSpec) string {
	if spec.Constraints != nil {
		spec.Scope = constrainedScopePrefix + spec.Scope
	}
	return mustJSON(spec)
}

// decodeApprovalSpec reads a stored spec. One that cannot be read in full is
// the zero spec, which has no scope and reaches nothing.
func decodeApprovalSpec(raw []byte) ApprovalTokenSpec {
	var spec ApprovalTokenSpec
	if err := json.Unmarshal(raw, &spec); err != nil {
		return ApprovalTokenSpec{}
	}
	scope, marked := strings.CutPrefix(spec.Scope, constrainedScopePrefix)
	if marked != (len(spec.Constraints) > 0) {
		return ApprovalTokenSpec{}
	}
	if marked {
		// A later build may add a limit beside constraints; not knowing it
		// is not a reason to ignore it.
		if err := decodeStrictBytes(string(raw), &spec); err != nil {
			return ApprovalTokenSpec{}
		}
		spec.Scope = scope
	}
	return spec
}
