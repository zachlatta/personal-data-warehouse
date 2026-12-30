package intelwatch

import (
	"fmt"
	"strings"
	"time"
	_ "time/tzdata" // The container image has no zoneinfo of its own.

	"github.com/zachlatta/personal-data-warehouse/app/internal/push"
)

// alertZone is the zone every time in an alert is written in, with its name.
var alertZone = mustLoadZone("America/New_York")

func mustLoadZone(name string) *time.Location {
	zone, err := time.LoadLocation(name)
	if err != nil {
		panic(err) // Unreachable: time/tzdata is embedded.
	}
	return zone
}

// notification writes the push for an alert. title replaces the usual title
// (the test pair's); the body then says it is a test too.
func notification(name string, alert Alert, now time.Time, title string) push.Notification {
	since := clock(alert.Since, now)
	n := push.Notification{
		Title:    "Intelligence is not answering",
		Body:     fmt.Sprintf("No answer since %s. Bots and home checks may be stopped.", since),
		ThreadID: "intelligence-watch",
		// The same alert sent twice (the provider took it but its answer was
		// lost) replaces itself on the phone instead of showing twice.
		CollapseID:        fmt.Sprintf("%s-%s-%d", name, alert.Kind, alert.Since.Unix()),
		InterruptionLevel: push.InterruptionTimeSensitive,
	}
	if alert.Kind == AlertRecovered {
		n.Title = "Intelligence is answering again"
		n.Body = fmt.Sprintf("It has answered since %s. Before that it did not answer for %s, from %s.",
			clock(alert.Until, now), duration(alert.Until.Sub(alert.Since)), since)
	}
	if title != "" {
		n.Body = "This is only a test. A real alert says: " + n.Title + ". " + n.Body
		n.Title = title
	}
	return n
}

// clock writes a time as Zach reads it, with the date when it is not today.
func clock(t, now time.Time) string {
	t, now = t.In(alertZone), now.In(alertZone)
	if t.Format(time.DateOnly) == now.Format(time.DateOnly) {
		return t.Format("3:04 PM MST")
	}
	return t.Format("3:04 PM MST on Jan 2")
}

func duration(d time.Duration) string {
	minutes := int(d.Round(time.Minute) / time.Minute)
	if minutes < 1 {
		return "less than a minute"
	}
	var parts []string
	for _, unit := range []struct {
		minutes int
		name    string
	}{{24 * 60, "day"}, {60, "hour"}, {1, "minute"}} {
		count := minutes / unit.minutes
		minutes %= unit.minutes
		if count == 1 {
			parts = append(parts, "1 "+unit.name)
		} else if count > 1 {
			parts = append(parts, fmt.Sprintf("%d %ss", count, unit.name))
		}
	}
	return strings.Join(parts, " ")
}
