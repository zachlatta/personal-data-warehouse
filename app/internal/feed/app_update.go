package feed

import (
	"context"
	"database/sql"
	"encoding/hex"
	"errors"
	"strings"
	"time"
)

// PhoneApp is what the phone ran when last seen: the OTA update, when
// that update was published, and the native runtime under it. An OTA reaches
// only a build with the same runtime, so a stale update beside a runtime that
// differs from the newest publish means the phone is stranded until a new
// build is installed; a successful publish alone does not show that.
type PhoneApp struct {
	Device            string     `json:"device"`
	SeenAt            time.Time  `json:"seen_at"`
	UpdateID          string     `json:"update_id"`
	UpdatePublishedAt *time.Time `json:"update_published_at"`
	UpdateAgeDays     *float64   `json:"update_age_days"`
	Channel           string     `json:"channel"`
	RuntimeVersion    string     `json:"runtime_version"`
}

// UpdatePublishedAt reads an EAS update id's publish time. The ids are UUIDv7:
// the first 48 bits are Unix milliseconds. Anything else ("embedded", "web",
// another UUID version) has no time.
func UpdatePublishedAt(id string) (time.Time, bool) {
	raw, err := hex.DecodeString(strings.ReplaceAll(strings.TrimSpace(id), "-", ""))
	if err != nil || len(raw) != 16 || raw[6]>>4 != 7 {
		return time.Time{}, false
	}
	var ms int64
	for _, b := range raw[:6] {
		ms = ms<<8 | int64(b)
	}
	return time.UnixMilli(ms).UTC(), true
}

// phoneApp reads the newest event from a real phone that names its update: a
// session_start (a Feed-tab sitting) or an offline_prefetch (the offline sync
// that runs on an open of any tab; most opens never load the Feed tab, and
// prefetches from before the update was added to them name none). Not the
// web page (whose update_id is "web") and not an emulator or simulator, the
// same exclusion the sessions mart makes. It is the phone's current state, so
// it is not limited to the stats window; SeenAt is that event's time.
func (s *Store) phoneApp(ctx context.Context) (*PhoneApp, error) {
	var app PhoneApp
	err := s.DB.QueryRowContext(ctx, s.q(`
		SELECT device, occurred_at, COALESCE(metadata->>'update_id', ''), COALESCE(metadata->>'channel', ''),
		       COALESCE(metadata->>'runtime_version', '')
		FROM @feed_events
		WHERE (event_type = 'session_start' OR (event_type = 'ui' AND metadata->>'action' = 'offline_prefetch'))
		  AND COALESCE(metadata->>'update_id', '') NOT IN ('', 'web')
		  AND client_name NOT ILIKE '%emulator%' AND client_name NOT ILIKE '%simulator%'
		  AND device NOT ILIKE 'sdk_gphone%'
		ORDER BY occurred_at DESC LIMIT 1`)).Scan(&app.Device, &app.SeenAt, &app.UpdateID, &app.Channel, &app.RuntimeVersion)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	app.SeenAt = app.SeenAt.UTC()
	if published, ok := UpdatePublishedAt(app.UpdateID); ok {
		age := s.now().Sub(published).Hours() / 24
		app.UpdatePublishedAt, app.UpdateAgeDays = &published, &age
	}
	return &app, nil
}
