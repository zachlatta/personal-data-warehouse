package server

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/config"
	"github.com/zachlatta/personal-data-warehouse/app/internal/push"
)

type refusingNotifier struct{ t *testing.T }

func (n refusingNotifier) Notify(context.Context, push.Notification) (push.Report, error) {
	n.t.Error("a push was sent")
	return push.Report{}, nil
}

// unreachableDevices is a real Postgres registry whose every query would fail.
func unreachableDevices(t *testing.T) *push.PostgresStore {
	t.Helper()
	store, err := push.NewPostgresStore("postgres://user@127.0.0.1:1/postgres", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func TestTheIntelligenceWatchIsOffWithoutItsSetting(t *testing.T) {
	cfg, err := config.LoadFromEnv(func(name string) string {
		return map[string]string{
			"POSTGRES_DATABASE_URL":      "postgres://user@127.0.0.1:1/postgres",
			"PDW_SECRET_TOKEN":           strings.Repeat("x", 32),
			"PDW_INTELLIGENCE_WATCH_URL": "  ",
		}[name]
	})
	if err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	// The context never ends: had a loop started, waiting for it would hang.
	startIntelligenceWatch(context.Background(), cfg.IntelligenceWatchURL, unreachableDevices(t), refusingNotifier{t}, slog.New(slog.NewTextHandler(&logs, nil)))()
	if logs.Len() != 0 {
		t.Fatalf("an unset watch logged: %s", &logs)
	}
}

func TestAMisconfiguredIntelligenceWatchDoesNotStopTheApp(t *testing.T) {
	for name, c := range map[string]struct {
		url     string
		devices push.Store
	}{
		"bad URL":     {"monitor.example.com", unreachableDevices(t)},
		"no database": {"https://monitor.example.com/readyz", push.NewMemoryStore()},
	} {
		var logs bytes.Buffer
		startIntelligenceWatch(context.Background(), c.url, c.devices, refusingNotifier{t}, slog.New(slog.NewTextHandler(&logs, nil)))()
		if !strings.Contains(logs.String(), "it is off") {
			t.Errorf("%s: logs = %s", name, &logs)
		}
	}
}

func TestTheIntelligenceWatchStartsWithItsSettingAndStopsWithTheApp(t *testing.T) {
	var logs bytes.Buffer
	ctx, stop := context.WithCancel(context.Background())
	stop() // Already stopping: the loop starts, checks nothing and ends.
	startIntelligenceWatch(ctx, "https://example.invalid/readyz", unreachableDevices(t), refusingNotifier{t}, slog.New(slog.NewTextHandler(&logs, nil)))()
	for _, want := range []string{"intelligence watch started", "intelligence watch stopped"} {
		if !strings.Contains(logs.String(), want) {
			t.Errorf("logs lack %q: %s", want, &logs)
		}
	}
}
