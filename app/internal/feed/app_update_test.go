package feed

import (
	"context"
	"testing"
	"time"
)

// The update the phone was stranded on: published by the mobile-update run of
// 2026-11-26 (06:47 UTC start).
func TestUpdatePublishedAtDecodesTheUUIDv7Time(t *testing.T) {
	got, ok := UpdatePublishedAt("01a2169f-1199-78c5-8264-49f44a526533")
	want := time.Date(2026, 11, 26, 6, 50, 53, 209_000_000, time.UTC)
	if !ok || !got.Equal(want) {
		t.Fatalf("got %v %v, want %v", got, ok, want)
	}
	if got.Format(time.DateTime) != "2026-11-26 06:50:53" {
		t.Fatalf("formatted %s", got.Format(time.DateTime))
	}
}

func TestUpdatePublishedAtRefusesWhatIsNotAUUIDv7(t *testing.T) {
	for _, id := range []string{"", "embedded", "web", "01a2169f", "d5c0f0de-4b1a-4c2e-9f3a-0a1b2c3d4e5f"} {
		if got, ok := UpdatePublishedAt(id); ok {
			t.Fatalf("%q decoded to %v", id, got)
		}
	}
}

// An app open on Review or Timeline sends no session_start, but its offline
// sync does say which update it runs. The phone's app is read from its newest
// event of either kind, so an OTA that arrives shows on the next open of any
// tab rather than on the next Feed-tab sitting days later. A prefetch from an
// update too old to say which one it is does not hide the last that did.
func TestPostgresFeedStatsTakesThePhonesUpdateFromAnOpenWithoutAFeedSitting(t *testing.T) {
	store, now := postgresStore(t)
	ctx := context.Background()
	older := map[string]any{"update_id": "01a2169f-1199-78c5-8264-49f44a526533", "channel": "preview",
		"runtime_version": "334fac3b1bc811654debffce6ec0ea6d42239c6d"}
	newer := map[string]any{"action": "offline_prefetch", "trigger": "foreground",
		"update_id": "01a2c7e0-6b3f-7a4d-9e1c-2f3a4b5c6d7e", "channel": "preview", "runtime_version": "9f0e1d2c"}
	events := []Event{
		{EventID: "pu-start", Type: "session_start", SessionID: "pu-start", OccurredAt: now.Add(10 * time.Minute), Metadata: older},
		{EventID: "pu-prefetch", Type: "ui", OccurredAt: now.Add(20 * time.Minute), Metadata: newer},
		{EventID: "pu-unnamed", Type: "ui", OccurredAt: now.Add(30 * time.Minute),
			Metadata: map[string]any{"action": "offline_prefetch", "cards": 81}},
	}
	if _, _, err := store.RecordEvents(ctx, events, "pixel", "Pixel Test"); err != nil {
		t.Fatal(err)
	}
	defer store.DB.Exec(store.q("DELETE FROM @feed_events WHERE event_id LIKE 'pu-%'"))

	stats, err := store.Stats(ctx, StatsQuery{Since: now.Add(-24 * time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	got := stats.PhoneApp
	if got == nil || got.Device != "Pixel Test" || got.UpdateID != newer["update_id"] || got.Channel != "preview" ||
		got.RuntimeVersion != newer["runtime_version"] || !got.SeenAt.Equal(now.Add(20*time.Minute)) {
		t.Fatalf("phone app: %+v", got)
	}
	published, _ := UpdatePublishedAt(newer["update_id"].(string))
	if got.UpdatePublishedAt == nil || !got.UpdatePublishedAt.Equal(published) {
		t.Fatalf("publish time: %v, want %v", got.UpdatePublishedAt, published)
	}
}
