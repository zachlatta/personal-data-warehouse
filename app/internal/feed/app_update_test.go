package feed

import (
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
