package server

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/config"
	"github.com/zachlatta/personal-data-warehouse/app/internal/intelwatch"
	"github.com/zachlatta/personal-data-warehouse/app/internal/push"
)

// IntelligenceWatchTestCommand is the pdw-mcp argument that sends the
// "TEST, nothing is down" pair (docs/agents/mutations-and-app/intelligence-watch.md) and exits.
const IntelligenceWatchTestCommand = "test-intelligence-watch"

const (
	intelligenceWatchTestInterval = time.Second
	intelligenceWatchTestTimeout  = 2 * time.Minute
)

// startIntelligenceWatch runs the watch until ctx ends and returns a function
// that waits for it to stop. It starts nothing without the URL setting, and no
// problem with the watch keeps the rest of the app from starting.
func startIntelligenceWatch(ctx context.Context, watchURL string, devices push.Store, notifier intelwatch.Notifier, logger *slog.Logger) func() {
	if ctx == nil || watchURL == "" {
		return func() {}
	}
	// The alert state must be shared by every copy of the app, so the
	// in-memory device registry's process cannot run the watch.
	registry, ok := devices.(*push.PostgresStore)
	if !ok {
		logger.Error("intelligence watch needs the application database; it is off")
		return func() {}
	}
	watcher, err := intelwatch.New(intelwatch.Options{
		Name: "intelligence", URL: watchURL, Notifier: notifier, Logger: logger,
		Store: intelwatch.NewPostgresStoreWithDB(registry.DB()),
	})
	if err != nil {
		logger.Error("intelligence watch could not start; it is off", "error", err.Error())
		return func() {}
	}
	done := make(chan struct{})
	go func() { defer close(done); watcher.Run(ctx) }()
	return func() { <-done }
}

// SendIntelligenceWatchTest pushes the test pair to every registered phone,
// through the same watcher and notifier the app runs.
func SendIntelligenceWatchTest(ctx context.Context, cfg config.Config, logger *slog.Logger) error {
	if cfg.PostgresDatabaseURL == "" {
		return errors.New("the test needs the application database (POSTGRES_DATABASE_URL)")
	}
	devices, err := push.NewPostgresStore(cfg.PostgresDatabaseURL, cfg.QueryTimeout)
	if err != nil {
		return err
	}
	defer func() { _ = devices.Close() }()
	notifier := push.NewNotifier(devices, push.NewExpoClient(cfg.ExpoAccessToken), time.Now, logger)
	ctx, cancel := context.WithTimeout(ctx, intelligenceWatchTestTimeout)
	defer cancel()
	return intelwatch.SendTestPair(ctx, intelwatch.NewPostgresStoreWithDB(devices.DB()), notifier, logger, intelligenceWatchTestInterval)
}
