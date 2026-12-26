package mutations

import (
	"strings"
	"time"
)

// Editing a calendar change. The worker sends the stored event or patch to
// Google as it is, so an edit touches only the keys it names: everything else
// in the event, known to PDW or not, stays as proposed.

var (
	calendarSendUpdatesOptions = []editOption{{"all", "Email everyone"}, {"externalOnly", "Email only guests outside the organization"}, {"none", "Email no one"}}
	calendarAvailability       = []editOption{{"opaque", "Busy"}, {"transparent", "Free"}}
	calendarVisibility         = []editOption{{"default", "Calendar default"}, {"public", "Public"}, {"private", "Private"}, {"confidential", "Confidential"}}
)

const (
	calendarGuestsWarning    = "Guests you add or remove are emailed when this is approved, unless Guest emails is set to Email no one."
	calendarGuestListWarning = "This is the event's whole guest list: anyone not on it is taken off the event. Guests are emailed when this is approved, unless Guest emails is set to Email no one."
)

// calendarTextLimits are Google Calendar's own limits.
var calendarTextLimits = map[string]int{"summary": 1024, "location": 1024, "description": 8192}

var calendarFixed = []fixedField{
	{Path: "calendar_id", Reason: fixedTargetReason},
	{Path: "event_id", Reason: fixedTargetReason},
	{Path: "expected_etag", Reason: "it is the version of the event this change was written against"},
}

var calendarCreateEditSpec = editSpec{
	Preview:      "event",
	Fixed:        calendarFixed,
	Fields:       func(m Mutation) []editField { return calendarEventFields(m, "event") },
	DefaultTitle: func(p map[string]any) string { return calendarEventTitle("Create event", mapFromAny(p["event"])) },
	Apply: func(m Mutation, fields map[string]any) (map[string]any, map[string]any, error) {
		return applyCalendarEdit(m, fields, "event", "create")
	},
}

var calendarUpdateEditSpec = editSpec{
	Preview:      "event",
	Fixed:        calendarFixed,
	Fields:       func(m Mutation) []editField { return calendarEventFields(m, "patch") },
	DefaultTitle: func(p map[string]any) string { return calendarEventTitle("Update event", mapFromAny(p["patch"])) },
	Apply: func(m Mutation, fields map[string]any) (map[string]any, map[string]any, error) {
		return applyCalendarEdit(m, fields, "patch", "update")
	},
}

var calendarDeleteEditSpec = editSpec{
	Preview: "event",
	Fixed:   calendarFixed,
	Fields:  func(m Mutation) []editField { return []editField{calendarSendUpdatesField(m)} },
	Apply: func(m Mutation, fields map[string]any) (map[string]any, map[string]any, error) {
		return applyCalendarEdit(m, fields, "", "delete")
	},
}

func calendarSendUpdatesField(m Mutation) editField {
	mode, err := normalizeCalendarSendUpdates(stringFromAny(m.Payload["send_updates"]))
	if err != nil {
		mode = stringFromAny(m.Payload["send_updates"])
	}
	return editField{Path: "send_updates", Label: "Guest emails", Widget: widgetSelect, Options: calendarSendUpdatesOptions, Value: mode, Required: true}
}

// calendarEventFields is the form for an event (create) or a patch (update). A
// patch offers only the keys it already has: an edit corrects the change that
// was proposed, and never makes it a wider one.
func calendarEventFields(m Mutation, section string) []editField {
	event := mapFromAny(m.Payload[section])
	patch := section == "patch"
	zone := calendarEventTimeZone(event)
	fields := []editField{}
	add := func(key string, field editField) {
		value, present := event[key]
		if patch {
			if !present {
				return
			}
			field.Clearable, field.ClearLabel = true, "Leave the event's own"
		}
		field.Path = section + "." + key
		if field.Value == nil {
			field.Value = value
		}
		if field.Value == nil && patch && (field.Widget == widgetText || field.Widget == widgetTextarea) {
			field.Value = "" // null clears the event's own, as a blank does
		}
		fields = append(fields, field)
	}
	add("summary", editField{Label: "Title", Widget: widgetText, Required: true, MaxLength: calendarTextLimits["summary"]})
	add("start", editField{Label: "Starts", Widget: widgetDateTime, Required: true, Value: calendarBoundaryValue(event["start"], zone)})
	add("end", editField{Label: "Ends", Widget: widgetDateTime, Required: true, End: true, Value: calendarBoundaryValue(event["end"], zone)})
	add("location", editField{Label: "Location", Widget: widgetText, Clearable: true, MaxLength: calendarTextLimits["location"]})
	add("description", editField{Label: "Description", Widget: widgetTextarea, Clearable: true, MaxLength: calendarTextLimits["description"]})
	guestWarning := calendarGuestsWarning
	if patch {
		guestWarning = calendarGuestListWarning
	}
	guests := calendarAttendeesPreview(event["attendees"])
	if guests == nil {
		guests = []map[string]any{}
	}
	add("attendees", editField{Label: "Guests", Widget: widgetAttendees, Clearable: true, Value: guests, Warning: guestWarning})
	add("transparency", editField{Label: "Show as", Widget: widgetSelect, Clearable: true, ClearLabel: "Not set", Options: calendarAvailability})
	add("visibility", editField{Label: "Visibility", Widget: widgetSelect, Clearable: true, ClearLabel: "Not set", Options: calendarVisibility})
	return append(fields, calendarSendUpdatesField(m))
}

// calendarBoundaryValue is a stored start or end as a form shows it: a wall
// clock time in a named zone, or a date.
func calendarBoundaryValue(value any, zone string) map[string]any {
	boundary := mapFromAny(value)
	own := strings.TrimSpace(stringFromAny(boundary["timeZone"]))
	location, err := time.LoadLocation(own)
	switch {
	case own != "" && own != "Local" && err == nil:
		zone = own
	case stringFromAny(boundary["dateTime"]) != "":
		// A clock without a zone stays unassigned until the reviewer
		// supplies one. An explicit offset can safely be shown in UTC.
		location, zone = time.UTC, ""
		if _, err := time.Parse(time.RFC3339, stringFromAny(boundary["dateTime"])); err == nil {
			zone = "UTC"
		}
	default:
		location = calendarPreviewLocation(zone)
	}
	at, date, allDay, ok := parseCalendarPreviewBoundary(value, location)
	switch {
	case !ok:
		return map[string]any{"all_day": false, "date_time": "", "time_zone": zone}
	case allDay:
		return map[string]any{"all_day": true, "date": date, "time_zone": zone}
	}
	return map[string]any{"all_day": false, "date_time": at.In(location).Format("2006-01-02T15:04"), "time_zone": zone}
}

func applyCalendarEdit(m Mutation, fields map[string]any, section, operation string) (map[string]any, map[string]any, error) {
	payload := m.Payload
	if _, ok := fields["send_updates"]; ok {
		mode, err := editChoice(fields, "send_updates", "Guest emails", calendarSendUpdatesOptions)
		if err != nil {
			return nil, nil, err
		}
		payload["send_updates"] = mode
	}
	event := map[string]any{}
	if section != "" {
		event = mapFromAny(payload[section])
		if err := editCalendarEvent(event, fields, section); err != nil {
			return nil, nil, err
		}
		if len(event) == 0 {
			return nil, nil, invalidEdit("", "This would leave nothing to change on the event. Reject the request instead.")
		}
		payload[section] = event
	}
	sendUpdates, err := normalizeCalendarSendUpdates(stringFromAny(payload["send_updates"]))
	if err != nil {
		return nil, nil, invalidEdit("send_updates", err.Error())
	}
	preview := m.Preview
	preview["event"] = calendarEventPreview(event, operation, stringFromAny(payload["calendar_id"]), sendUpdates, stringFromAny(payload["event_id"]), stringFromAny(payload["expected_etag"]))
	return payload, preview, nil
}

func editCalendarEvent(event, fields map[string]any, section string) error {
	patch := section == "patch"
	for _, path := range sortedPaths(fields) {
		key, ok := strings.CutPrefix(path, section+".")
		if !ok {
			continue
		}
		if fields[path] == nil {
			delete(event, key)
			continue
		}
		switch key {
		case "summary", "location", "description":
			text, err := editText(fields, path, map[string]string{"summary": "The title", "location": "The location", "description": "The description"}[key], calendarTextLimits[key])
			if err != nil {
				return err
			}
			if key == "summary" && strings.TrimSpace(text) == "" {
				return invalidEdit(path, "The title must not be blank.")
			}
			// Blank in a patch clears the event's own value; a new event has
			// nothing to clear.
			if text == "" && !patch {
				delete(event, key)
				continue
			}
			event[key] = text
		case "transparency", "visibility":
			options, label := calendarAvailability, "Show as"
			if key == "visibility" {
				options, label = calendarVisibility, "Visibility"
			}
			choice, err := editChoice(fields, path, label, options)
			if err != nil {
				return err
			}
			event[key] = choice
		case "attendees":
			guests, err := editCalendarGuests(event[key], fields[path], path)
			if err != nil {
				return err
			}
			event[key] = guests
		case "start", "end":
			boundary, err := editCalendarBoundary(event[key], fields[path], path, patch)
			if err != nil {
				return err
			}
			event[key] = boundary
		}
	}
	_, startEdited := fields[section+".start"]
	_, endEdited := fields[section+".end"]
	if startEdited || endEdited {
		return checkCalendarRange(event, section, startEdited)
	}
	return nil
}

// editCalendarBoundary merges a new time into a stored start or end. The value
// is Google's own shape: {"date"} or {"dateTime", "timeZone"}.
func editCalendarBoundary(stored, value any, path string, patch bool) (map[string]any, error) {
	next, ok := value.(map[string]any)
	if !ok {
		return nil, invalidEdit(path, "The time must be a date, or a date and time with a time zone.")
	}
	for key := range next {
		if key != "date" && key != "dateTime" && key != "timeZone" {
			return nil, invalidEdit(path, "The time must be a date, or a date and time with a time zone.")
		}
	}
	date := strings.TrimSpace(stringFromAny(next["date"]))
	dateTime := strings.TrimSpace(stringFromAny(next["dateTime"]))
	zone := strings.TrimSpace(stringFromAny(next["timeZone"]))
	if (date == "") == (dateTime == "") {
		return nil, invalidEdit(path, "Enter a date, or a date and time.")
	}
	out := mapFromAny(stored)
	_, _, wasAllDay, wasReadable := parseCalendarPreviewBoundary(stored, time.UTC)
	set := func(key string, value any) {
		if value != nil {
			out[key] = value
			return
		}
		cleared, had := out[key]
		delete(out, key)
		// Google merges a patch into the event, so the other shape has to be
		// cleared by name.
		if patch && ((had && cleared == nil) || (wasReadable && wasAllDay != (date != ""))) {
			out[key] = nil
		}
	}
	if date != "" {
		if _, err := time.Parse("2006-01-02", date); err != nil {
			return nil, invalidEdit(path, "Enter the date as YYYY-MM-DD.")
		}
		set("date", date)
		set("dateTime", nil)
		set("timeZone", nil)
		return out, nil
	}
	location := time.UTC
	if zone != "" {
		loaded, err := time.LoadLocation(zone)
		if err != nil || zone == "Local" {
			return nil, invalidEdit(path, "Unknown time zone "+zone+". Use a name such as America/New_York.")
		}
		location = loaded
	} else if _, err := time.Parse(time.RFC3339, dateTime); err != nil {
		return nil, invalidEdit(path, "The time needs a time zone, such as America/New_York.")
	}
	if len(dateTime) == len("2006-01-02T15:04") {
		dateTime += ":00"
	}
	if _, _, _, ok := parseCalendarPreviewBoundary(map[string]any{"dateTime": dateTime}, location); !ok {
		return nil, invalidEdit(path, "Enter the date and time as YYYY-MM-DDTHH:MM.")
	}
	set("dateTime", dateTime)
	if zone != "" {
		set("timeZone", zone)
	} else {
		delete(out, "timeZone")
	}
	set("date", nil)
	return out, nil
}

// checkCalendarRange judges the start and end together, as they would be sent.
func checkCalendarRange(event map[string]any, section string, startEdited bool) error {
	path := section + ".end"
	if startEdited {
		if _, hasEnd := event["end"]; !hasEnd {
			path = section + ".start"
		}
	}
	location := calendarPreviewLocation(calendarEventTimeZone(event))
	start, _, startAllDay, startOK := parseCalendarPreviewBoundary(event["start"], location)
	end, _, endAllDay, endOK := parseCalendarPreviewBoundary(event["end"], location)
	_, hasStart := event["start"]
	_, hasEnd := event["end"]
	if section == "patch" && hasStart != hasEnd {
		// The other time is on the event itself, which PDW does not hold here.
		// It must stay the shape it was proposed in: Google refuses a mix.
		return mixedPatchBoundary(event, path)
	}
	switch {
	case !hasStart && !hasEnd:
		return nil
	case !startOK:
		return invalidEdit(section+".start", "Enter when the event starts.")
	case !endOK:
		return invalidEdit(section+".end", "Enter when the event ends.")
	case startAllDay != endAllDay:
		return invalidEdit(path, "The start and the end must both be all-day, or both have a time.")
	case !end.After(start):
		return invalidEdit(section+".end", "The event must end after it starts.")
	}
	return nil
}

func mixedPatchBoundary(event map[string]any, path string) error {
	for _, key := range []string{"start", "end"} {
		boundary := mapFromAny(event[key])
		_, clearsDate := boundary["date"]
		_, clearsTime := boundary["dateTime"]
		if clearsDate && clearsTime {
			return invalidEdit(path, "This change holds only one of the two times, so it cannot switch between all-day and timed.")
		}
	}
	return nil
}

// editCalendarGuests merges an edited guest list into the stored one by email:
// a guest who stays keeps everything the event says about them.
func editCalendarGuests(stored, value any, path string) ([]any, error) {
	list, ok := cloneJSON(value).([]any)
	if !ok {
		return nil, invalidEdit(path, "Guests must be a list of email addresses.")
	}
	known := map[string]map[string]any{}
	for _, guest := range mapSliceFromAny(stored) {
		known[strings.ToLower(strings.TrimSpace(stringFromAny(guest["email"])))] = guest
	}
	guests, seen := []any{}, map[string]bool{}
	for _, item := range list {
		next, isObject := item.(map[string]any)
		if !isObject {
			next = map[string]any{"email": item}
		}
		email, _ := next["email"].(string)
		email = strings.TrimSpace(email)
		key := strings.ToLower(email)
		if !isEmailAddress(email) {
			return nil, invalidEdit(path, "Not an email address: "+email)
		}
		if seen[key] {
			continue
		}
		seen[key] = true
		if guest, ok := known[key]; ok {
			guests = append(guests, guest)
			continue
		}
		guest := map[string]any{"email": email}
		if name := strings.TrimSpace(stringFromAny(next["displayName"])); name != "" {
			guest["displayName"] = name
		}
		if optional, _ := next["optional"].(bool); optional {
			guest["optional"] = true
		}
		guests = append(guests, guest)
	}
	return guests, nil
}
