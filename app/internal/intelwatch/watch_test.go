package intelwatch

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"

	"github.com/zachlatta/personal-data-warehouse/app/internal/push"
)

const testURL = "https://monitor.example.com/readyz"

// target is the fake endpoint. It never opens a socket.
type target struct {
	mu     sync.Mutex
	status int
	body   string
	err    error
	calls  int
}

func (f *target) set(status int, body string, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.status, f.body, f.err = status, body, err
}
func (f *target) up()   { f.set(200, "leading\n", nil) }
func (f *target) down() { f.set(0, "", errors.New("connection refused")) }

func (f *target) RoundTrip(*http.Request) (*http.Response, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.err != nil {
		return nil, f.err
	}
	return &http.Response{StatusCode: f.status, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(f.body))}, nil
}

// phone is the fake notifier.
type phone struct {
	mu      sync.Mutex
	got     []push.Notification
	tries   int
	devices int
	err     error
	before  func()
}

func (p *phone) Notify(_ context.Context, n push.Notification) (push.Report, error) {
	if p.before != nil {
		p.before()
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.tries++
	if p.err != nil {
		return push.Report{Devices: p.devices}, p.err
	}
	if p.devices > 0 {
		p.got = append(p.got, n)
	}
	return push.Report{Devices: p.devices, Sent: p.devices}, nil
}

func (p *phone) titles() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []string
	for _, n := range p.got {
		out = append(out, n.Title)
	}
	return strings.Join(out, " | ")
}

// memoryStore serializes like the row lock does.
type memoryStore struct {
	mu   sync.Mutex
	rows map[string]State
	err  error
}

func newMemoryStore() *memoryStore { return &memoryStore{rows: map[string]State{}} }

func (m *memoryStore) Update(_ context.Context, name string, change func(State) State) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.err != nil {
		return m.err
	}
	m.rows[name] = change(m.rows[name])
	return nil
}

func (m *memoryStore) Reset(_ context.Context, name string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.rows, name)
	return nil
}

func (m *memoryStore) fail(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.err = err
}

// rig drives watchers by hand: a fake clock, no sleeping.
type rig struct {
	t      *testing.T
	now    time.Time
	target *target
	phone  *phone
	store  Store
	logs   *bytes.Buffer
}

func newRig(t *testing.T, store Store) *rig {
	r := &rig{t: t, now: time.Date(2030, 1, 15, 19, 15, 0, 0, time.UTC), target: &target{}, phone: &phone{devices: 1}, store: store, logs: &bytes.Buffer{}}
	r.target.up()
	return r
}

func (r *rig) watcher() *Watcher { return r.watcherOn(r.store) }

func (r *rig) watcherOn(store Store) *Watcher {
	r.t.Helper()
	w, err := New(Options{
		Name: "intelligence", URL: testURL, Store: store, Notifier: r.phone,
		Client: &http.Client{Transport: r.target}, Now: func() time.Time { return r.now },
		Logger: slog.New(slog.NewTextHandler(r.logs, nil)),
	})
	if err != nil {
		r.t.Fatal(err)
	}
	return w
}

// minutes runs one check per minute on each watcher in turn.
func (r *rig) minutes(n int, watchers ...*Watcher) {
	for range n {
		for _, w := range watchers {
			w.guardedStep(context.Background())
		}
		r.now = r.now.Add(time.Minute)
	}
}

func (r *rig) wantTitles(want string) {
	r.t.Helper()
	if got := r.phone.titles(); got != want {
		r.t.Fatalf("pushes = %q, want %q\n%s", got, want, r.logs)
	}
}

const (
	downTitle = "Intelligence is not answering"
	upTitle   = "Intelligence is answering again"
	pair      = downTitle + " | " + upTitle
)

func TestAShortFailureAlertsNobody(t *testing.T) {
	r := newRig(t, newMemoryStore())
	w := r.watcher()
	r.minutes(3, w)
	r.target.down()
	r.minutes(5, w) // Failing for four minutes at the last check.
	r.target.up()
	r.minutes(10, w)
	r.wantTitles("")
	// Two short failures do not add up.
	r.target.down()
	r.minutes(4, w)
	r.target.up()
	r.minutes(1, w)
	r.wantTitles("")
}

func TestALongFailureAlertsOnceAndSoDoesItsEnd(t *testing.T) {
	r := newRig(t, newMemoryStore())
	w := r.watcher()
	r.minutes(1, w)
	r.target.down()
	r.minutes(5, w)
	r.wantTitles("")
	r.minutes(1, w)
	r.wantTitles(downTitle)
	r.minutes(120, w)
	r.wantTitles(downTitle)
	r.target.up()
	r.minutes(60, w)
	r.wantTitles(pair)
	// The next outage is a new one.
	r.target.down()
	r.minutes(20, w)
	r.target.up()
	r.minutes(5, w)
	r.wantTitles(pair + " | " + pair)
}

func TestARestartRepeatsNothingAndLosesNothing(t *testing.T) {
	r := newRig(t, newMemoryStore())
	r.target.down()
	r.minutes(3, r.watcher())
	r.minutes(3, r.watcher()) // Restarted before the alert was due: still counted.
	r.wantTitles(downTitle)
	for range 5 {
		r.minutes(4, r.watcher())
	}
	r.wantTitles(downTitle)
	r.now = r.now.Add(3 * time.Hour) // PDW itself was off for a while.
	r.minutes(2, r.watcher())
	r.wantTitles(downTitle)
	r.target.up()
	r.minutes(2, r.watcher())
	r.minutes(2, r.watcher())
	r.wantTitles(pair)
}

func TestFailuresOnBothSidesOfALongPauseAreNotConsecutive(t *testing.T) {
	r := newRig(t, newMemoryStore())
	r.target.down()
	r.minutes(1, r.watcher())
	r.now = r.now.Add(2 * time.Hour)
	w := r.watcher()
	r.minutes(5, w)
	r.wantTitles("")
	r.minutes(1, w)
	r.wantTitles(downTitle)
}

func TestTwoCopiesAlertOnce(t *testing.T) {
	r := newRig(t, newMemoryStore())
	first, second := r.watcher(), r.watcher()
	// The second copy checks while the first is still sending.
	busy := false
	r.phone.before = func() {
		if !busy {
			busy = true
			second.guardedStep(context.Background())
			busy = false
		}
	}
	r.target.down()
	r.minutes(20, first, second)
	r.wantTitles(downTitle)
	r.target.up()
	r.minutes(20, second, first)
	r.wantTitles(pair)
	if r.phone.tries != 2 {
		t.Fatalf("tries = %d, want 2", r.phone.tries)
	}
}

func TestAnOlderCheckDoesNotOverwriteANewerOne(t *testing.T) {
	rules := Rules{Threshold: DefaultThreshold, MaxGap: 3 * time.Minute, Lease: sendLease}
	now := time.Date(2030, 1, 15, 12, 0, 0, 0, time.UTC)
	good, _ := advance(State{}, now, true, rules)
	if after, out := advance(good, now.Add(-10*time.Second), false, rules); after != good || out.Started {
		t.Fatalf("a stale failure was recorded: %+v", after)
	}
	// A clock that had jumped far ahead must not silence the watch.
	if after, out := advance(good, now.Add(-24*time.Hour), false, rules); !out.Started || after.FailingSince.IsZero() {
		t.Fatalf("a failure after a clock jump was dropped: %+v", after)
	}
}

func TestAPushThatReachesNoPhoneIsRetried(t *testing.T) {
	for name, broken := range map[string]func(*phone){
		"provider error": func(p *phone) { p.err = errors.New("expo push returned HTTP 500") },
		"no devices":     func(p *phone) { p.devices = 0 },
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, newMemoryStore())
			w := r.watcher()
			fix := func() { r.phone.err, r.phone.devices = nil, 1 }

			broken(r.phone)
			r.target.down()
			start := r.now
			r.minutes(8, w)
			if r.phone.tries != 3 {
				t.Fatalf("tries = %d, want one a minute since the fifth", r.phone.tries)
			}
			r.wantTitles("")
			fix()
			r.minutes(5, w)
			r.wantTitles(downTitle)
			if want := clock(start, start); !strings.Contains(r.phone.got[0].Body, want) {
				t.Fatalf("a retried alert lost the outage's start %s: %s", want, r.phone.got[0].Body)
			}

			broken(r.phone)
			r.target.up()
			recovered := r.now
			r.minutes(4, w)
			r.wantTitles(downTitle)
			fix()
			r.minutes(5, w)
			r.wantTitles(pair)
			if want := clock(recovered, recovered); !strings.Contains(r.phone.got[1].Body, "answered since "+want) {
				t.Fatalf("a retried recovery lost its time %s: %s", want, r.phone.got[1].Body)
			}
		})
	}
}

func TestAnOutageThatNobodyWasToldAboutEndsQuietly(t *testing.T) {
	r := newRig(t, newMemoryStore())
	w := r.watcher()
	r.phone.devices = 0
	r.target.down()
	r.minutes(10, w)
	r.target.up()
	r.phone.devices = 1
	r.minutes(10, w)
	r.wantTitles("")
	if !strings.Contains(r.logs.String(), "never_alerted=true") {
		t.Fatalf("the log does not say the outage was never alerted:\n%s", r.logs)
	}
}

func TestANewOutageReplacesAnUndeliveredRecovery(t *testing.T) {
	r := newRig(t, newMemoryStore())
	w := r.watcher()
	r.target.down()
	r.minutes(6, w)
	r.target.up()
	r.phone.devices = 0
	r.minutes(3, w)
	r.target.down()
	r.phone.devices = 1
	r.minutes(6, w)
	r.wantTitles(downTitle + " | " + downTitle)
	r.target.up()
	r.minutes(6, w)
	r.wantTitles(downTitle + " | " + pair)
}

func TestASentAlertThatCouldNotBeRecordedIsNotSentAgain(t *testing.T) {
	store := newMemoryStore()
	r := newRig(t, store)
	w := r.watcher()
	r.target.down()
	r.minutes(5, w)
	r.phone.before = func() { store.fail(errors.New("database is restarting")) }
	r.minutes(5, w)
	r.phone.before = nil
	store.fail(nil)
	r.minutes(10, w)
	r.wantTitles(downTitle)
	r.target.up()
	r.minutes(3, w)
	r.wantTitles(pair)
}

func TestOnlyA200SayingLeadingIsAGoodAnswer(t *testing.T) {
	r := newRig(t, newMemoryStore())
	w := r.watcher()
	for _, c := range []struct {
		status int
		body   string
		err    error
		good   bool
	}{
		{200, "leading", nil, true},
		{200, " leading\r\n", nil, true},
		{200, "", nil, false},
		{200, "not leading", nil, false},
		{200, "<html>Sign in</html>", nil, false},
		{503, "leading", nil, false},
		{302, "leading", nil, false},
		{0, "", context.DeadlineExceeded, false},
	} {
		r.target.set(c.status, c.body, c.err)
		err := w.check(context.Background())
		if (err == nil) != c.good {
			t.Errorf("%d %q %v: got %v, want good=%t", c.status, c.body, c.err, err, c.good)
		}
		if err != nil && strings.Contains(err.Error(), "example.com") {
			t.Errorf("the reason holds the URL: %v", err)
		}
	}
}

func TestAlertsAreTimeSensitiveAndNameZachsTimeZone(t *testing.T) {
	since := time.Date(2030, 1, 15, 19, 15, 0, 0, time.UTC)
	down := Alert{Kind: AlertDown, Since: since}
	up := Alert{Kind: AlertRecovered, Since: since, Until: since.Add(65 * time.Minute)}
	for _, c := range []struct {
		name  string
		alert Alert
		now   time.Time
		title string
		body  string
	}{
		{"down", down, since.Add(5 * time.Minute), downTitle, "No answer since 2:15 PM EST. Bots and home checks may be stopped."},
		{"down, sent the next day", down, since.Add(24 * time.Hour), downTitle, "No answer since 2:15 PM EST on Jan 15. Bots and home checks may be stopped."},
		{"up", up, up.Until, upTitle, "It has answered since 3:20 PM EST. Before that it did not answer for 1 hour 5 minutes, from 2:15 PM EST."},
	} {
		n := notification("intelligence", c.alert, c.now, "")
		if n.Title != c.title || n.Body != c.body {
			t.Errorf("%s: %q / %q", c.name, n.Title, n.Body)
		}
	}
	summer := time.Date(2030, 7, 1, 16, 0, 0, 0, time.UTC)
	if got := clock(summer, summer); got != "12:00 PM EDT" {
		t.Errorf("summer time = %q", got)
	}

	// The message Expo gets for an iPhone, through the real notifier.
	devices := push.NewMemoryStore()
	if _, err := devices.Register(context.Background(), push.Device{ExpoPushToken: "ExponentPushToken[fixture]", Platform: "ios"}, since); err != nil {
		t.Fatal(err)
	}
	expo := &expoFake{}
	report, err := push.NewNotifier(devices, expo, nil, nil).Notify(context.Background(), notification("intelligence", down, since, ""))
	if err != nil || report.Sent != 1 {
		t.Fatalf("report %+v, error %v", report, err)
	}
	wire, err := json.Marshal(expo.got[0])
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`"interruptionLevel":"time-sensitive"`, `"priority":"high"`, `"channelId":"default"`, `"sound":"default"`} {
		if !strings.Contains(string(wire), want) {
			t.Errorf("Expo message lacks %s: %s", want, wire)
		}
	}
	// APNs refuses a collapse id over 64 bytes.
	if id := notification("intelligence", up, since, "").CollapseID; len(id) > 64 {
		t.Errorf("collapse id %q is %d bytes", id, len(id))
	}
}

type expoFake struct{ got []push.Message }

func (e *expoFake) Send(_ context.Context, messages []push.Message) ([]push.Ticket, error) {
	e.got = append(e.got, messages...)
	tickets := make([]push.Ticket, len(messages))
	for i := range tickets {
		tickets[i].Status = "ok"
	}
	return tickets, nil
}

// Run itself, on synctest's clock: cadence, logs, and that a panic is survived.
func TestRunLogsItsStartTransitionsAndAnHourlyGoodAnswer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, newMemoryStore())
		w := r.watcher()
		w.Now = time.Now
		ctx, stop := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() { defer close(done); w.Run(ctx) }()

		time.Sleep(2*time.Hour + 30*time.Second)
		synctest.Wait()
		if r.target.calls != 121 {
			t.Errorf("checks in two hours = %d, want 121", r.target.calls)
		}
		logs := r.logs.String()
		if !strings.Contains(logs, "intelligence watch started") || !strings.Contains(logs, "interval=1m0s threshold=5m0s") {
			t.Errorf("no start line:\n%s", logs)
		}
		if n := strings.Count(logs, "got a good answer"); n != 3 {
			t.Errorf("good-answer lines in two hours = %d, want 3 (start, 1 h, 2 h)", n)
		}

		r.phone.before = func() { panic("boom") }
		r.target.down()
		time.Sleep(6 * time.Minute)
		synctest.Wait()
		r.phone.before = nil
		time.Sleep(5 * time.Minute)
		synctest.Wait()
		r.target.up()
		time.Sleep(time.Minute)
		synctest.Wait()
		stop()
		<-done
		r.wantTitles(pair)
		logs = r.logs.String()
		for _, want := range []string{"intelligence stopped answering", `reason="connection refused"`, "check panicked", "alert=down", "intelligence answers again", "alert=recovered", "watch stopped"} {
			if !strings.Contains(logs, want) {
				t.Errorf("logs lack %q", want)
			}
		}
		if strings.Contains(logs, "/readyz") {
			t.Errorf("the logs hold the full URL")
		}
	})
}

func TestAStoppingAppRecordsNoFailure(t *testing.T) {
	store := newMemoryStore()
	r := newRig(t, store)
	r.target.down()
	ctx, stop := context.WithCancel(context.Background())
	stop()
	r.watcher().guardedStep(ctx)
	if len(store.rows) != 0 {
		t.Fatalf("a check cut off by shutdown was recorded: %+v", store.rows)
	}
}

func TestNewRefusesAURLWithoutQuotingIt(t *testing.T) {
	for _, bad := range []string{"", "monitor.example.com/readyz", "ftp://example.invalid", "https://user:hunter2@example.invalid:bad/"} {
		_, err := New(Options{Name: "x", URL: bad, Store: newMemoryStore(), Notifier: &phone{}})
		if err == nil || strings.Contains(err.Error(), "hunter2") {
			t.Errorf("%q: %v", bad, err)
		}
	}
}

func TestTheTestPairUsesTheSameWatcherAndLeavesTheRealStateAlone(t *testing.T) {
	store := newMemoryStore()
	real := State{FailingSince: time.Unix(1_900_000_000, 0).UTC()}
	store.rows["intelligence"] = real
	store.rows[testName] = State{AlertedSince: time.Unix(1, 0)} // An interrupted test's.
	p := &phone{devices: 1}
	logs := &bytes.Buffer{}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := SendTestPair(ctx, store, p, slog.New(slog.NewTextHandler(logs, nil)), time.Millisecond); err != nil {
		t.Fatalf("%v\n%s", err, logs)
	}
	if got := p.titles(); got != TestTitle+" | "+TestTitle || TestTitle != "TEST, nothing is down" {
		t.Fatalf("titles = %q", got)
	}
	if !strings.Contains(p.got[0].Body, "only a test") || !strings.Contains(p.got[0].Body, downTitle) || !strings.Contains(p.got[1].Body, upTitle) {
		t.Fatalf("bodies = %q, %q", p.got[0].Body, p.got[1].Body)
	}
	if p.got[0].InterruptionLevel != push.InterruptionTimeSensitive {
		t.Fatalf("interruption level = %q", p.got[0].InterruptionLevel)
	}
	if len(store.rows) != 1 || store.rows["intelligence"] != real {
		t.Fatalf("rows after the test = %+v", store.rows)
	}
}

func TestATestPairThatReachesNoPhoneFails(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	err := SendTestPair(ctx, newMemoryStore(), &phone{}, slog.New(slog.DiscardHandler), time.Millisecond)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v", err)
	}
}

// Two copies, each with its own connection, check at the same moment for a
// whole outage against real Postgres. tests/test_intelligence_watch.py runs it.
func TestPostgresTwoCopiesAlertOnce(t *testing.T) {
	url, table := os.Getenv("PDW_INTELWATCH_TEST_URL"), os.Getenv("PDW_INTELWATCH_TEST_TABLE")
	if url == "" || table == "" {
		t.Skip("run through tests/test_intelligence_watch.py for managed Postgres")
	}
	open := func() *PostgresStore {
		db, err := sql.Open("pgx", url)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		db.SetMaxOpenConns(1) // As the shared push pool.
		store := NewPostgresStoreWithDB(db)
		store.Expand = func(q string) string { return strings.ReplaceAll(q, "@intelligence_watch_state", table) }
		return store
	}
	r := newRig(t, open())
	r.logs = nil
	copies := func() []*Watcher {
		var out []*Watcher
		for range 2 {
			w := r.watcherOn(open())
			w.Logger = slog.New(slog.NewTextHandler(t.Output(), nil))
			out = append(out, w)
		}
		return out
	}
	together := func(minutes int, watchers []*Watcher) {
		for range minutes {
			var wg sync.WaitGroup
			for _, w := range watchers {
				wg.Go(func() { w.guardedStep(context.Background()) })
			}
			wg.Wait()
			r.now = r.now.Add(time.Minute)
		}
	}
	for range 3 {
		r.phone.got = nil
		r.target.down()
		together(4, copies())
		r.phone.devices = 0
		together(4, copies()) // Restarted, and no phone is registered.
		r.wantTitles("")
		r.phone.devices = 1
		together(6, copies())
		r.wantTitles(downTitle)
		r.target.up()
		together(4, copies())
		r.wantTitles(pair)
	}
	if err := r.store.Reset(context.Background(), "intelligence"); err != nil {
		t.Fatal(err)
	}
}
