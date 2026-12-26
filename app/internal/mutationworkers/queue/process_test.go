package queue

import (
	"context"
	"errors"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// fakeStore is the Python tests' _FakeWarehouse: it records every call and
// hands back the canned claimable rows.
type fakeStore struct {
	claimable    []Mutation
	claimErr     error
	ensured      int
	reclaimCalls [][]Operation
	reclaimActor string
	reclaimAfter time.Duration
	listCalls    []listCall
	claimCalls   []claimCall
	executing    []string
	completed    []completion
	failed       []failure
	closed       int
	// gone rows stopped waiting between the listing and their turn; refuse
	// answers a call for a row ("claim:id", "complete:id", "fail:id") with an
	// error every time, blip only the first time.
	gone         map[string]bool
	refuse, blip map[string]error
}

func (f *fakeStore) problem(call string) error {
	if err := f.blip[call]; err != nil {
		delete(f.blip, call)
		return err
	}
	return f.refuse[call]
}

type listCall struct {
	limit     int
	providers []string
}
type claimCall struct {
	limit     int
	claimedBy string
	providers []string
}
type completion struct {
	id     string
	result map[string]any
	actor  string
}
type failure struct {
	id, status, err string
	result          map[string]any
	actor           string
}

func (f *fakeStore) EnsureTables(context.Context) error { f.ensured++; return nil }
func (f *fakeStore) ReclaimStaleExecuting(_ context.Context, staleAfter time.Duration, idempotent []Operation, actorID string) (int, error) {
	f.reclaimCalls = append(f.reclaimCalls, idempotent)
	f.reclaimActor = actorID
	f.reclaimAfter = staleAfter
	return 0, nil
}
func (f *fakeStore) Approved(_ context.Context, limit int, providers []string) ([]string, error) {
	f.listCalls = append(f.listCalls, listCall{limit, providers})
	var ids []string
	for _, m := range f.claimable {
		ids = append(ids, m.ID)
	}
	return ids, f.claimErr
}
func (f *fakeStore) ClaimApproved(_ context.Context, limit int, claimedBy string, providers []string, ids ...string) ([]Mutation, error) {
	f.claimCalls = append(f.claimCalls, claimCall{limit, claimedBy, providers})
	at := slices.IndexFunc(f.claimable, func(m Mutation) bool { return slices.Contains(ids, m.ID) })
	if at < 0 || f.gone[f.claimable[at].ID] {
		return nil, nil
	}
	m := f.claimable[at]
	if err := f.problem("claim:" + m.ID); err != nil {
		return nil, err
	}
	f.claimable = slices.Delete(slices.Clone(f.claimable), at, at+1)
	f.executing = append(f.executing, m.ID)
	return []Mutation{m}, nil
}
func (f *fakeStore) Complete(_ context.Context, id string, result map[string]any, actor string) error {
	if err := f.problem("complete:" + id); err != nil {
		return err
	}
	f.completed = append(f.completed, completion{id, result, actor})
	return nil
}
func (f *fakeStore) Fail(_ context.Context, id, status, errText string, result map[string]any, actor string) error {
	if err := f.problem("fail:" + id); err != nil {
		return err
	}
	f.failed = append(f.failed, failure{id, status, errText, result, actor})
	return nil
}
func (f *fakeStore) Close() error { f.closed++; return nil }

type fakeExecutor struct {
	results []Result
	seen    []Mutation
}

func (f *fakeExecutor) Execute(m Mutation) Result {
	f.seen = append(f.seen, m)
	r := f.results[0]
	f.results = f.results[1:]
	return r
}

var alwaysAcquire = LockFunc(func(context.Context) (func(), bool, error) { return func() {}, true, nil })

func notesOptions(store Store, executor Executor) Options {
	return Options{
		Store:      store,
		Executor:   executor,
		Lock:       alwaysAcquire,
		Provider:   "apple_notes",
		Idempotent: []Operation{{Provider: "apple_notes", Operation: "apple_notes.update_note"}},
		ClaimedBy:  "mac:test:apple_notes_mutation_worker",
	}
}

func TestTheWorkerClaimsOnlyItsProviderWithTheDefaults(t *testing.T) {
	store := &fakeStore{}
	opts := notesOptions(store, &fakeExecutor{})
	opts.EnsureTables = true
	summary, err := Process(context.Background(), opts)
	if err != nil {
		t.Fatal(err)
	}
	if summary != (Summary{}) {
		t.Fatalf("summary %+v", summary)
	}
	if store.ensured != 1 {
		t.Fatalf("ensured %d", store.ensured)
	}
	if want := []listCall{{DefaultBatchSize, []string{"apple_notes"}}}; !reflect.DeepEqual(store.listCalls, want) {
		t.Fatalf("list calls %+v", store.listCalls)
	}
	if len(store.claimCalls) != 0 {
		t.Fatalf("claimed from an empty queue: %+v", store.claimCalls)
	}
	if store.reclaimAfter != DefaultReclaimAfter || store.reclaimActor != "mac:test:apple_notes_mutation_worker" {
		t.Fatalf("reclaim after %v actor %q", store.reclaimAfter, store.reclaimActor)
	}
}

func TestACreateIsNeverReclaimedBecauseReplayingItDuplicatesTheNote(t *testing.T) {
	store := &fakeStore{}
	if _, err := Process(context.Background(), notesOptions(store, &fakeExecutor{})); err != nil {
		t.Fatal(err)
	}
	if len(store.reclaimCalls) != 1 {
		t.Fatalf("reclaim calls %v", store.reclaimCalls)
	}
	reclaimable := store.reclaimCalls[0]
	if !reflect.DeepEqual(reclaimable, []Operation{{"apple_notes", "apple_notes.update_note"}}) {
		t.Fatalf("reclaimable %v", reclaimable)
	}
	for _, op := range reclaimable {
		if op.Operation == "apple_notes.create_note" {
			t.Fatal("create_note must not be reclaimable")
		}
	}
}

func TestASuccessfulMutationIsCompletedWithItsResult(t *testing.T) {
	store := &fakeStore{claimable: []Mutation{{ID: "mut-1", Provider: "apple_notes"}}}
	executor := &fakeExecutor{results: []Result{{Status: StatusSucceeded, ResultJSON: map[string]any{"note_id": "x-coredata://A/ICNote/p1"}}}}

	summary, err := Process(context.Background(), notesOptions(store, executor))
	if err != nil {
		t.Fatal(err)
	}
	if summary != (Summary{Claimed: 1, Succeeded: 1}) {
		t.Fatalf("summary %+v", summary)
	}
	want := []completion{{"mut-1", map[string]any{"note_id": "x-coredata://A/ICNote/p1"}, "mac:test:apple_notes_mutation_worker"}}
	if !reflect.DeepEqual(store.completed, want) || len(store.failed) != 0 {
		t.Fatalf("completed %+v failed %+v", store.completed, store.failed)
	}
	if len(executor.seen) != 1 || executor.seen[0].ID != "mut-1" {
		t.Fatalf("executor saw %+v", executor.seen)
	}
}

func TestABlockedAutomationGrantIsRecordedAsBlockedNotFailed(t *testing.T) {
	store := &fakeStore{claimable: []Mutation{{ID: "mut-2", Provider: "apple_notes"}}}
	executor := &fakeExecutor{results: []Result{{Status: StatusBlockedMissingCredentials, Error: "Automation permission"}}}

	summary, err := Process(context.Background(), notesOptions(store, executor))
	if err != nil {
		t.Fatal(err)
	}
	if summary.BlockedMissingCredentials != 1 || summary.Claimed != 1 {
		t.Fatalf("summary %+v", summary)
	}
	if len(store.failed) != 1 || store.failed[0].status != StatusBlockedMissingCredentials || store.failed[0].err != "Automation permission" || store.failed[0].actor != "mac:test:apple_notes_mutation_worker" {
		t.Fatalf("failed %+v", store.failed)
	}
}

func TestEveryOutcomeIsCountedAndWrittenInClaimOrder(t *testing.T) {
	// The Contacts worker test: two rows, one succeeds, one is terminal.
	store := &fakeStore{claimable: []Mutation{{ID: "m1"}, {ID: "m2"}, {ID: "m3"}}}
	executor := &fakeExecutor{results: []Result{
		{Status: StatusSucceeded, ResultJSON: map[string]any{"card_id": "x"}},
		{Status: StatusFailedTerminal, Error: "gone"},
		{Status: StatusFailedRetryable, Error: "busy", ResultJSON: map[string]any{"k": "v"}},
	}}
	opts := notesOptions(store, executor)
	opts.Provider = "apple_contacts"
	opts.Idempotent = []Operation{{"apple_contacts", "apple_contacts.update_contact"}}
	opts.ReclaimAfter = time.Minute
	opts.Limit = 7

	summary, err := Process(context.Background(), opts)
	if err != nil {
		t.Fatal(err)
	}
	if summary != (Summary{Claimed: 3, Succeeded: 1, FailedTerminal: 1, FailedRetryable: 1}) {
		t.Fatalf("summary %+v", summary)
	}
	if want := []listCall{{7, []string{"apple_contacts"}}}; !reflect.DeepEqual(store.listCalls, want) {
		t.Fatalf("list %+v", store.listCalls)
	}
	for _, call := range store.claimCalls {
		if !reflect.DeepEqual(call, claimCall{1, opts.ClaimedBy, []string{"apple_contacts"}}) {
			t.Fatalf("claim %+v", call)
		}
	}
	if !reflect.DeepEqual(store.reclaimCalls, [][]Operation{{{"apple_contacts", "apple_contacts.update_contact"}}}) || store.reclaimAfter != time.Minute {
		t.Fatalf("reclaim %v after %v", store.reclaimCalls, store.reclaimAfter)
	}
	if !reflect.DeepEqual(store.completed, []completion{{"m1", map[string]any{"card_id": "x"}, opts.ClaimedBy}}) {
		t.Fatalf("completed %+v", store.completed)
	}
	if !reflect.DeepEqual(store.failed, []failure{
		{"m2", StatusFailedTerminal, "gone", nil, opts.ClaimedBy},
		{"m3", StatusFailedRetryable, "busy", map[string]any{"k": "v"}, opts.ClaimedBy},
	}) {
		t.Fatalf("failed %+v", store.failed)
	}
	if summary.Describe("Apple Contacts") != "Apple Contacts mutations: claimed=3 succeeded=1 retryable=1 terminal=1 blocked=0" {
		t.Fatalf("describe %q", summary.Describe("Apple Contacts"))
	}
}

func TestALostLockReportsASkipRatherThanAnEmptySuccess(t *testing.T) {
	store := &fakeStore{}
	opts := notesOptions(store, &fakeExecutor{})
	opts.Lock = LockFunc(func(context.Context) (func(), bool, error) { return nil, false, nil })
	opts.EnsureTables = true

	summary, err := Process(context.Background(), opts)
	if err != nil {
		t.Fatal(err)
	}
	if summary != (Summary{SkippedDueToLock: true}) {
		t.Fatalf("summary %+v", summary)
	}
	if len(store.listCalls) != 0 || len(store.claimCalls) != 0 || len(store.reclaimCalls) != 0 || store.ensured != 0 {
		t.Fatalf("a skipped pass must touch nothing: %+v", store)
	}
	if summary.Describe("Apple Notes") != "Apple Notes mutations skipped: another worker holds the lock" {
		t.Fatalf("describe %q", summary.Describe("Apple Notes"))
	}
}

func TestTheLockIsReleasedAndErrorsPropagate(t *testing.T) {
	released := 0
	store := &fakeStore{claimErr: errors.New("boom")}
	opts := notesOptions(store, &fakeExecutor{})
	opts.Lock = LockFunc(func(context.Context) (func(), bool, error) { return func() { released++ }, true, nil })
	if _, err := Process(context.Background(), opts); err == nil || err.Error() != "boom" {
		t.Fatalf("err %v", err)
	}
	if released != 1 {
		t.Fatalf("released %d", released)
	}
	opts.Lock = LockFunc(func(context.Context) (func(), bool, error) { return nil, false, errors.New("lock db down") })
	if _, err := Process(context.Background(), opts); err == nil || err.Error() != "lock db down" {
		t.Fatalf("err %v", err)
	}
	if _, err := Process(context.Background(), Options{}); err == nil {
		t.Fatal("missing deps must be an error")
	}
}

func TestRetryBackoffDoublesAndIsCapped(t *testing.T) {
	cases := map[int64]time.Duration{0: 10 * time.Second, 1: 10 * time.Second, 2: 20 * time.Second, 4: 80 * time.Second, 7: 640 * time.Second, 8: 15 * time.Minute, 82828: 15 * time.Minute}
	for attempts, want := range cases {
		if got := RetryBackoff(attempts); got != want {
			t.Fatalf("RetryBackoff(%d) = %s, want %s", attempts, got, want)
		}
	}
}

func TestARowClosedBeforeItsTurnIsNeverRun(t *testing.T) {
	store := &fakeStore{claimable: []Mutation{{ID: "closed"}, {ID: "waiting"}}, gone: map[string]bool{"closed": true}}
	executor := &fakeExecutor{results: []Result{{Status: StatusSucceeded}}}
	if _, err := Process(context.Background(), notesOptions(store, executor)); err != nil {
		t.Fatal(err)
	}
	if len(executor.seen) != 1 || executor.seen[0].ID != "waiting" || len(store.failed) != 0 {
		t.Fatalf("ran %+v, failed %+v", executor.seen, store.failed)
	}
}

// died is a worker that stops for good in the middle of a write: Process never
// gets to handle it, as it would not with the process gone.
func died(t *testing.T, opts Options) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = Process(context.Background(), opts)
	}()
	<-done
}

func TestAWorkerThatDiesStrandsOnlyTheWriteItWasMaking(t *testing.T) {
	store := &fakeStore{claimable: []Mutation{{ID: "dying"}, {ID: "next"}, {ID: "last"}}}
	died(t, notesOptions(store, ExecutorFunc(func(Mutation) Result { runtime.Goexit(); return Result{} })))
	if !reflect.DeepEqual(store.executing, []string{"dying"}) {
		t.Fatalf("left executing: %v", store.executing)
	}
}

func shrinkRetries(t *testing.T) {
	before := recordRetryDelays
	recordRetryDelays = []time.Duration{0, 0}
	t.Cleanup(func() { recordRetryDelays = before })
}

func TestARowTheStoreRefusesNeverStopsTheOthers(t *testing.T) {
	shrinkRetries(t)
	refusal := &pgconn.PgError{Code: "22P05", Message: "refused"}
	away := errors.New("connection reset")
	for name, c := range map[string]struct {
		call    string
		problem error
		result  Result
		ran     []string
	}{
		"claim":                   {"claim:bad", refusal, Result{}, []string{"good", "last"}},
		"complete, refused":       {"complete:bad", refusal, Result{Status: StatusSucceeded}, []string{"bad", "good", "last"}},
		"complete, database away": {"complete:bad", away, Result{Status: StatusSucceeded}, []string{"bad", "good", "last"}},
		"fail, refused":           {"fail:bad", refusal, Result{Status: StatusFailedTerminal, Error: "x"}, []string{"bad", "good", "last"}},
		"fail, database away":     {"fail:bad", away, Result{Status: StatusFailedRetryable, Error: "x"}, []string{"bad", "good", "last"}},
	} {
		t.Run(name, func(t *testing.T) {
			store := &fakeStore{claimable: []Mutation{{ID: "bad"}, {ID: "good"}, {ID: "last"}}, refuse: map[string]error{c.call: c.problem}}
			var ran []string
			summary, err := Process(context.Background(), notesOptions(store, ExecutorFunc(func(m Mutation) Result {
				ran = append(ran, m.ID)
				if m.ID == "bad" {
					return c.result
				}
				return Result{Status: StatusSucceeded}
			})))
			if !errors.Is(err, c.problem) || !strings.Contains(err.Error(), "bad") {
				t.Fatalf("err %v", err)
			}
			if !reflect.DeepEqual(ran, c.ran) || summary.Succeeded != 2 || len(store.completed) != 2 || len(store.failed) != 0 {
				t.Fatalf("ran %v, summary %+v, completed %+v, failed %+v", ran, summary, store.completed, store.failed)
			}
		})
	}
}

func TestAnOutcomeIsStoredOnceTheDatabaseIsBack(t *testing.T) {
	shrinkRetries(t)
	store := &fakeStore{claimable: []Mutation{{ID: "m1"}}, blip: map[string]error{"complete:m1": errors.New("connection reset")}}
	executor := &fakeExecutor{results: []Result{{Status: StatusSucceeded}}}
	summary, err := Process(context.Background(), notesOptions(store, executor))
	if err != nil || summary.Succeeded != 1 || len(executor.seen) != 1 {
		t.Fatalf("summary %+v, err %v, ran %d times", summary, err, len(executor.seen))
	}
}

func TestAResultTheDatabaseRefusesIsStoredWithoutItsDetail(t *testing.T) {
	refusal := &pgconn.PgError{Code: "22P05"}
	repeatable := Mutation{ID: "m", Provider: "apple_notes", Operation: "apple_notes.update_note"}
	for name, c := range map[string]struct {
		mutation Mutation
		result   Result
		status   string
		unknown  bool
	}{
		"a retry could make it twice": {Mutation{ID: "m"}, Result{Status: StatusFailedRetryable}, StatusFailedTerminal, true},
		"a retry is safe":             {repeatable, Result{Status: StatusFailedRetryable}, StatusFailedRetryable, false},
		"already unknown":             {Mutation{ID: "m"}, OutcomeUnknown("may have", nil), StatusFailedTerminal, true},
		"certainly failed":            {Mutation{ID: "m"}, Result{Status: StatusFailedTerminal}, StatusFailedTerminal, false},
	} {
		store := &fakeStore{claimable: []Mutation{c.mutation}, blip: map[string]error{"fail:m": refusal}}
		if _, err := Process(context.Background(), notesOptions(store, &fakeExecutor{results: []Result{c.result}})); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if got := store.failed[0]; got.status != c.status || (got.result["outcome"] == "unknown") != c.unknown {
			t.Errorf("%s: stored %+v", name, got)
		}
	}
}

func TestAPanicIsThatMutationsOutcome(t *testing.T) {
	store := &fakeStore{claimable: []Mutation{
		{ID: "send", Provider: "android_messages", Operation: "android_messages.send_message"},
		{ID: "edit", Provider: "apple_notes", Operation: "apple_notes.update_note"},
		{ID: "after"},
	}}
	summary, err := Process(context.Background(), notesOptions(store, ExecutorFunc(func(m Mutation) Result {
		if m.ID != "after" {
			panic("private detail")
		}
		return Result{Status: StatusSucceeded}
	})))
	if err != nil || summary != (Summary{Claimed: 3, Succeeded: 1, FailedTerminal: 1, FailedRetryable: 1}) {
		t.Fatalf("summary %+v, err %v", summary, err)
	}
	send, edit := store.failed[0], store.failed[1]
	if send.status != StatusFailedTerminal || send.result["outcome"] != "unknown" || !strings.Contains(send.err, "may have been sent") || strings.Contains(send.err, "private") {
		t.Fatalf("send %+v", send)
	}
	if edit.status != StatusFailedRetryable || edit.result["outcome"] != nil {
		t.Fatalf("edit %+v", edit)
	}
}
