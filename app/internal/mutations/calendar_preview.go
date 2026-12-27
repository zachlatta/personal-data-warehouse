package mutations

import (
	"context"
	"encoding/json"
	"strings"
	"time"
)

func calendarEventPreview(event map[string]any, operation string, calendarID string, sendUpdates string, eventID string, expectedEtag string) map[string]any {
	out := map[string]any{
		"operation":    operation,
		"calendar_id":  calendarID,
		"send_updates": sendUpdates,
	}
	if eventID != "" {
		out["event_id"] = eventID
	}
	if expectedEtag != "" {
		out["expected_etag"] = expectedEtag
	}
	for _, key := range []string{
		"summary", "description", "location", "start", "end",
		"attendees", "recurrence", "reminders", "transparency",
		"visibility", "status", "color_id", "colorId",
	} {
		if value, ok := event[key]; ok {
			out[key] = value
		}
	}
	if attendees := calendarAttendeesPreview(event["attendees"]); attendees != nil {
		out["attendees"] = attendees
	}
	return out
}

func calendarAttendeesPreview(value any) []map[string]any {
	rawList, ok := value.([]any)
	if !ok {
		// Already typed?
		if typed, isTyped := value.([]map[string]any); isTyped {
			out := make([]map[string]any, 0, len(typed))
			for _, item := range typed {
				if entry := calendarAttendeeEntry(item); entry != nil {
					out = append(out, entry)
				}
			}
			return out
		}
		return nil
	}
	out := make([]map[string]any, 0, len(rawList))
	for _, raw := range rawList {
		item, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		if entry := calendarAttendeeEntry(item); entry != nil {
			out = append(out, entry)
		}
	}
	return out
}

func calendarAttendeeEntry(item map[string]any) map[string]any {
	email := strings.TrimSpace(stringFromAny(item["email"]))
	if email == "" {
		return nil
	}
	entry := map[string]any{"email": email}
	if name := strings.TrimSpace(stringFromAny(item["displayName"])); name != "" {
		entry["displayName"] = name
	}
	if status := strings.TrimSpace(stringFromAny(item["responseStatus"])); status != "" {
		entry["responseStatus"] = status
	}
	if optional, ok := item["optional"].(bool); ok && optional {
		entry["optional"] = true
	}
	if organizer, ok := item["organizer"].(bool); ok && organizer {
		entry["organizer"] = true
	}
	if self, ok := item["self"].(bool); ok && self {
		entry["self"] = true
	}
	if resource, ok := item["resource"].(bool); ok && resource {
		entry["resource"] = true
	}
	if comment := strings.TrimSpace(stringFromAny(item["comment"])); comment != "" {
		entry["comment"] = comment
	}
	if additionalGuests := intFromPreviewAny(item["additionalGuests"]); additionalGuests > 0 {
		entry["additionalGuests"] = additionalGuests
	}
	return entry
}

// Expanded occurrences have their own event_id. Never substitute the series
// master, even when an occurrence has not been synced yet. All changes on
// the page share one timeout, including time spent waiting for a connection.
func (s *PostgresStore) hydrateCalendarDeletions(ctx context.Context, mutations []Mutation) {
	var targets []map[string]any
	for i, m := range mutations {
		if m.Operation != CalendarDeleteEventOperation {
			continue
		}
		mutations[i].Preview = emptyMap(m.Preview)
		mutations[i].Preview["calendar_copy"] = map[string]any{"state": "unavailable"}
		targets = append(targets, map[string]any{
			"idx": i, "account": m.Account, "calendar_id": normalizeCalendarID(stringFromAny(m.Payload["calendar_id"])),
			"event_id": m.Payload["event_id"],
		})
	}
	if len(targets) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
	defer cancel()
	raw, err := json.Marshal(targets)
	if err != nil {
		return
	}
	rows, err := queryContext(ctx, s.db, `
		SELECT t.idx, e.event_id IS NOT NULL, COALESCE(e.status = 'cancelled' OR e.is_deleted = 1, false),
		       COALESCE(e.summary, ''), COALESCE(e.recurring_event_id <> '', false),
		       COALESCE(e.synced_at, 'epoch'), COALESCE(e.raw_json, '{}')
		FROM jsonb_to_recordset($1::jsonb) AS t(idx int, account text, calendar_id text, event_id text)
		LEFT JOIN LATERAL (
			SELECT event_id, status, is_deleted, summary, recurring_event_id, synced_at, raw_json FROM @calendar_events c
			WHERE c.account = t.account AND c.event_id = t.event_id AND
			  (c.calendar_id = t.calendar_id OR
			   ((t.calendar_id = 'primary' OR lower(t.calendar_id) = lower(t.account)) AND
			    (c.calendar_id = 'primary' OR lower(c.calendar_id) = lower(t.account))))
			ORDER BY c.sync_version DESC, (c.calendar_id = t.calendar_id) DESC LIMIT 1
		) e ON true`, string(raw))
	if err != nil {
		return
	}
	defer rows.Close()
	copies := make(map[int]map[string]any)
	for rows.Next() {
		var index int
		var found, cancelled, occurrence bool
		var title, event string
		var synced time.Time
		if err := rows.Scan(&index, &found, &cancelled, &title, &occurrence, &synced, &event); err != nil {
			return
		}
		stored := map[string]any{"state": "missing"}
		if found {
			stored = map[string]any{"state": "found", "summary": title, "occurrence": occurrence, "synced_at": nullableTime(synced)}
			if cancelled {
				stored["state"] = "cancelled"
			}
			invite := decodeJSONMap([]byte(event))
			for _, key := range []string{"start", "end", "recurrence", "attendeesOmitted"} {
				stored[key] = invite[key]
			}
			stored["attendees"] = calendarAttendeesPreview(invite["attendees"])
		}
		copies[index] = stored
	}
	if rows.Err() == nil {
		for index, stored := range copies {
			mutations[index].Preview["calendar_copy"] = stored
		}
	}
}
