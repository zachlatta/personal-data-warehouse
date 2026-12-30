// Package intelwatch alerts Zach's phone when Intelligence stops answering.
//
// Intelligence cannot send its own alert while it is down, so PDW watches it
// from outside: once a minute it reads the readiness endpoint named by
// PDW_INTELLIGENCE_WATCH_URL and, after about five minutes without a good
// answer, sends one push through the app's own notifier, and one more when it
// answers again. The state lives in Postgres, so neither a restart nor a
// second copy of the app repeats an alert. See docs/agents/mutations-and-app/intelligence-watch.md.
package intelwatch

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"runtime/debug"
	"strings"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/push"
)

const (
	DefaultInterval  = time.Minute
	DefaultThreshold = 5 * time.Minute

	checkTimeout  = 10 * time.Second
	storeTimeout  = 10 * time.Second
	pushTimeout   = 30 * time.Second
	sendLease     = 2 * time.Minute
	goodLogEvery  = time.Hour
	readyBody     = "leading"
	maxReadyBytes = 1024
)

// Notifier is the part of *push.Notifier the watch uses.
type Notifier interface {
	Notify(ctx context.Context, notification push.Notification) (push.Report, error)
}

// Options configure a Watcher. Name, URL, Store and Notifier are required.
type Options struct {
	// Name keys the shared state; the test pair uses its own.
	Name string
	URL  string
	// Title replaces every alert's title (the test pair's).
	Title    string
	Store    Store
	Notifier Notifier

	Interval  time.Duration
	Threshold time.Duration
	Client    *http.Client
	Now       func() time.Time
	Logger    *slog.Logger
	// OnDelivered runs after an alert reached a phone and was recorded.
	OnDelivered func(Alert)
}

// Watcher checks one readiness endpoint.
type Watcher struct {
	Options
	host string

	// Owned by the goroutine that runs the checks.
	lastGoodLog time.Time
	// unrecorded is an alert that reached a phone but could not be written
	// down. It is recorded before anything else, never sent again.
	unrecorded *Alert
}

func New(options Options) (*Watcher, error) {
	target, err := url.Parse(options.URL)
	if err != nil || (target.Scheme != "http" && target.Scheme != "https") || target.Host == "" {
		// The parse error quotes the URL, which may hold a credential.
		return nil, errors.New("the watched URL must be an absolute http or https URL")
	}
	if options.Name == "" || options.Store == nil || options.Notifier == nil {
		return nil, errors.New("a watch needs a name, a store and a notifier")
	}
	if options.Interval <= 0 {
		options.Interval = DefaultInterval
	}
	if options.Threshold <= 0 {
		options.Threshold = DefaultThreshold
	}
	if options.Now == nil {
		options.Now = time.Now
	}
	if options.Logger == nil {
		options.Logger = slog.Default()
	}
	if options.Client == nil {
		options.Client = newClient()
	}
	options.Logger = options.Logger.With("component", "intelligence_watch", "watch", options.Name)
	return &Watcher{Options: options, host: target.Host}, nil
}

func newClient() *http.Client {
	transport := &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		// Each check connects afresh, as a new client of Intelligence would.
		DisableKeepAlives: true,
	}
	return &http.Client{
		Timeout:   checkTimeout,
		Transport: transport,
		// A redirect is not a good answer, and is not followed to another host.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

// Run checks at once and then every interval, until ctx ends. Nothing that
// goes wrong in a check leaves this function.
func (w *Watcher) Run(ctx context.Context) {
	w.Logger.Info("intelligence watch started", "host", w.host, "interval", w.Interval, "threshold", w.Threshold)
	ticker := time.NewTicker(w.Interval)
	defer ticker.Stop()
	for {
		w.guardedStep(ctx)
		select {
		case <-ctx.Done():
			w.Logger.Info("intelligence watch stopped")
			return
		case <-ticker.C:
		}
	}
}

func (w *Watcher) guardedStep(ctx context.Context) {
	defer func() {
		if cause := recover(); cause != nil {
			w.Logger.Error("intelligence watch check panicked; the next one still runs", "panic", fmt.Sprint(cause), "stack", string(debug.Stack()))
		}
	}()
	if err := w.step(ctx); err != nil {
		w.Logger.Error("intelligence watch check failed; the next one still runs", "error", err.Error())
	}
}

// step is one check: read the endpoint, record the answer, send what is due.
func (w *Watcher) step(ctx context.Context) error {
	// Postgres keeps microseconds; the outage's start is compared later.
	at := w.Now().UTC().Truncate(time.Microsecond)
	failure := w.check(ctx)
	if ctx.Err() != nil {
		return nil // The app is stopping: a cut-off check says nothing.
	}
	// From here on a shutdown must not cut a push from its record.
	ctx = context.WithoutCancel(ctx)

	if w.unrecorded != nil {
		if err := w.record(ctx, *w.unrecorded); err != nil {
			return err
		}
	}
	rules := Rules{Threshold: w.Threshold, MaxGap: 3 * w.Interval, Lease: sendLease}
	var out Outcome
	if err := w.update(ctx, func(s State) State {
		s, out = advance(s, at, failure == nil, rules)
		return s
	}); err != nil {
		return fmt.Errorf("record the check: %w", err)
	}
	w.logCheck(at, failure, out)
	if out.Due == nil {
		return nil
	}
	return w.send(ctx, *out.Due)
}

func (w *Watcher) logCheck(at time.Time, failure error, out Outcome) {
	switch {
	case failure != nil && out.Started:
		w.Logger.Warn("intelligence stopped answering", "reason", failure.Error(), "alert_after", w.Threshold)
	case out.Ended:
		w.Logger.Info("intelligence answers again", "failing_since", out.EndedSince, "failed_for", at.Sub(out.EndedSince), "never_alerted", out.Unalerted)
	}
	if failure == nil && (w.lastGoodLog.IsZero() || at.Sub(w.lastGoodLog) >= goodLogEvery) {
		w.lastGoodLog = at
		w.Logger.Info("intelligence watch got a good answer")
	}
}

// send pushes a claimed alert. One that reached no phone is given back, so the
// next check sends it again.
func (w *Watcher) send(ctx context.Context, alert Alert) error {
	pushCtx, cancel := context.WithTimeout(ctx, pushTimeout)
	defer cancel()
	report, err := w.Notifier.Notify(pushCtx, notification(w.Name, alert, w.Now(), w.Title))
	if err == nil && report.Sent == 0 {
		err = fmt.Errorf("no phone took it (%d devices)", report.Devices)
	}
	if err != nil {
		if rerr := w.update(ctx, released); rerr != nil {
			err = errors.Join(err, rerr) // The claim runs out by itself.
		}
		return fmt.Errorf("send the %s alert, will retry: %w", alert.Kind, err)
	}
	w.Logger.Info("intelligence alert sent", "alert", string(alert.Kind), "failing_since", alert.Since, "phones", report.Sent)
	return w.record(ctx, alert)
}

func (w *Watcher) record(ctx context.Context, alert Alert) error {
	w.unrecorded = &alert
	if err := w.update(ctx, func(s State) State { return delivered(s, alert) }); err != nil {
		return fmt.Errorf("record the sent %s alert: %w", alert.Kind, err)
	}
	w.unrecorded = nil
	if w.OnDelivered != nil {
		w.OnDelivered(alert)
	}
	return nil
}

func (w *Watcher) update(ctx context.Context, change func(State) State) error {
	ctx, cancel := context.WithTimeout(ctx, storeTimeout)
	defer cancel()
	return w.Store.Update(ctx, w.Name, change)
}

// check returns nil for a good answer (HTTP 200 with the body "leading") and
// otherwise why it was not one, without the URL.
func (w *Watcher) check(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, checkTimeout)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, w.URL, nil)
	if err != nil {
		return errors.New("the watched URL is not usable")
	}
	response, err := w.Client.Do(request)
	if err != nil {
		return withoutURL(err)
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("HTTP %d", response.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, maxReadyBytes))
	if err != nil {
		return withoutURL(err)
	}
	if strings.TrimSpace(string(body)) != readyBody {
		return fmt.Errorf("HTTP 200, but the body is not %q", readyBody)
	}
	return nil
}

func withoutURL(err error) error {
	var wrapped *url.Error
	if errors.As(err, &wrapped) {
		return wrapped.Err
	}
	return err
}
