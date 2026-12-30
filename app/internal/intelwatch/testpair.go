package intelwatch

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sync/atomic"
	"time"
)

const (
	// TestTitle is the title of both pushes of a test pair.
	TestTitle = "TEST, nothing is down"
	testName  = "test"
)

// SendTestPair sends one down and one recovery push, both titled TestTitle,
// through a real Watcher. It watches a throwaway server on this machine that
// refuses until the down push is delivered, and keeps its state in a row of
// its own, so the real watch is not touched. It returns once both pushes
// reached a phone, or with ctx's error.
func SendTestPair(ctx context.Context, store Store, notifier Notifier, logger *slog.Logger, interval time.Duration) error {
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		return fmt.Errorf("start the throwaway target: %w", err)
	}
	var answering atomic.Bool
	target := &http.Server{ReadHeaderTimeout: checkTimeout, Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if !answering.Load() {
			http.Error(w, "stopped for a test", http.StatusServiceUnavailable)
			return
		}
		_, _ = fmt.Fprintln(w, readyBody)
	})}
	go func() { _ = target.Serve(listener) }()
	defer func() { _ = target.Close() }()

	watchCtx, stop := context.WithCancel(ctx)
	defer stop()
	var recovered bool
	watcher, err := New(Options{
		Name: testName, URL: "http://" + listener.Addr().String() + "/readyz", Title: TestTitle,
		Store: store, Notifier: notifier, Logger: logger,
		Interval: interval, Threshold: 3 * interval,
		OnDelivered: func(alert Alert) {
			if alert.Kind == AlertDown {
				answering.Store(true)
				return
			}
			recovered = true
			stop()
		},
	})
	if err != nil {
		return err
	}
	// An interrupted test may have left its row behind.
	if err := store.Reset(ctx, testName); err != nil {
		return fmt.Errorf("reset the test state: %w", err)
	}
	watcher.Run(watchCtx)

	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), storeTimeout)
	defer cancel()
	resetErr := store.Reset(cleanup, testName)
	if !recovered {
		return errors.Join(fmt.Errorf("the test pair was not delivered: %w", context.Cause(watchCtx)), resetErr)
	}
	return resetErr
}
