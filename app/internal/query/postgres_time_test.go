package query

import (
	"testing"
	"time"
)

// A timestamp without time zone has no zone, so it must not be rendered with a
// "Z". An agent that runs `start_at at time zone 'America/Denver'` and
// gets 09:17 back as "2025-07-01T09:17:00Z" converts it to the zone a second
// time and reports the wrong hour.
func TestNormalizeValueKeepsWallClockTimestampsZoneless(t *testing.T) {
	t.Parallel()
	denver := time.Date(2025, 7, 1, 9, 17, 0, 0, time.UTC)
	cases := []struct {
		dbType string
		value  time.Time
		want   string
	}{
		{"TIMESTAMP", denver, "2025-07-01T09:17:00"},
		{"TIMESTAMP", time.Date(2025, 7, 1, 9, 17, 0, 500000000, time.UTC), "2025-07-01T09:17:00.5"},
		{"DATE", time.Date(2025, 7, 1, 0, 0, 0, 0, time.UTC), "2025-07-01"},
		{"TIMESTAMPTZ", time.Date(2025, 7, 1, 9, 17, 0, 0, time.FixedZone("MDT", -6*3600)), "2025-07-01T15:17:00Z"},
		{"", denver, "2025-07-01T09:17:00Z"},
	}
	for _, tc := range cases {
		if got := normalizeValue(tc.value, tc.dbType); got != tc.want {
			t.Errorf("normalizeValue(%v, %q) = %v, want %v", tc.value, tc.dbType, got, tc.want)
		}
	}
}
