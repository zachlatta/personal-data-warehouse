package queue

import (
	"context"
	"errors"
	"fmt"
	"os"
	"runtime/debug"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// DefaultBatchSize and DefaultReclaimAfter mirror the Python worker
// constants: writes are serialized through one app on one Mac, so a stuck
// claim should return to the queue quickly.
const (
	DefaultBatchSize    = 25
	DefaultReclaimAfter = 600 * time.Second
)

// recordRetryDelays are the waits before each new try to store what a mutation
// did: a write that happened must not be lost to a blip. A var so tests can
// shrink it.
var recordRetryDelays = []time.Duration{500 * time.Millisecond, 2 * time.Second, 5 * time.Second}

// Options configures one processing pass.
type Options struct {
	Store        Store
	Executor     Executor
	Lock         Lock
	Provider     string
	Idempotent   []Operation
	Limit        int
	ClaimedBy    string
	ReclaimAfter time.Duration
	EnsureTables bool
}

// Process is process_apple_{notes,contacts}_mutations: under the worker lock,
// reclaim stale idempotent claims, then claim, execute and record the
// provider's approved rows one at a time, so a worker that dies strands at most
// the write it was making. No row stops the others: what could not be stored
// is in the returned error once the rest have run. A lost lock is reported as a
// skip rather than an empty success.
func Process(ctx context.Context, opts Options) (Summary, error) {
	if opts.Store == nil || opts.Executor == nil || opts.Lock == nil {
		return Summary{}, fmt.Errorf("queue.Process needs a store, an executor and a lock")
	}
	if opts.Limit <= 0 {
		opts.Limit = DefaultBatchSize
	}
	if opts.ReclaimAfter <= 0 {
		opts.ReclaimAfter = DefaultReclaimAfter
	}
	release, acquired, err := opts.Lock.Acquire(ctx)
	if err != nil {
		return Summary{}, err
	}
	if !acquired {
		return Summary{SkippedDueToLock: true}, nil
	}
	defer release()

	if opts.EnsureTables {
		if err := opts.Store.EnsureTables(ctx); err != nil {
			return Summary{}, err
		}
	}
	if _, err := opts.Store.ReclaimStaleExecuting(ctx, opts.ReclaimAfter, opts.Idempotent, opts.ClaimedBy); err != nil {
		return Summary{}, err
	}
	providers := []string{opts.Provider}
	waiting, err := opts.Store.Approved(ctx, opts.Limit, providers)
	if err != nil {
		return Summary{}, err
	}
	var summary Summary
	var problems []error
	for _, id := range waiting {
		if ctx.Err() != nil {
			problems = append(problems, ctx.Err())
			break
		}
		claimed, err := opts.Store.ClaimApproved(ctx, 1, opts.ClaimedBy, providers, id)
		if err != nil {
			problems = append(problems, fmt.Errorf("claim %s: %w", id, err))
			if !refused(err) {
				break // The database is gone, so no other row can be claimed either.
			}
			continue
		}
		for _, mutation := range claimed {
			summary.Claimed++
			if err := opts.run(ctx, mutation, &summary); err != nil {
				problems = append(problems, fmt.Errorf("record %s: %w", mutation.ID, err))
			}
		}
	}
	return summary, errors.Join(problems...)
}

// run executes one claimed mutation and stores what came of it. An error means
// the outcome could not be stored: the row stays executing, so it is neither
// called failed nor sent again.
func (opts Options) run(ctx context.Context, mutation Mutation, summary *Summary) error {
	repeatable := slices.Contains(opts.Idempotent, Operation{Provider: mutation.Provider, Operation: mutation.Operation})
	result := execute(opts.Executor, mutation, repeatable)
	switch result.Status {
	case StatusSucceeded, StatusFailedRetryable, StatusFailedTerminal, StatusBlockedMissingCredentials:
	default:
		result = OutcomeUnknown(fmt.Sprintf("The worker does not know the status %q its executor gave, so this may have been sent or applied. Check before proposing it again.", result.Status), result.ResultJSON)
	}
	// Told to stop, the worker still says what it did.
	ctx = context.WithoutCancel(ctx)
	err := opts.store(ctx, mutation.ID, result)
	if refused(err) {
		result = withoutDetail(result, repeatable)
		err = opts.store(ctx, mutation.ID, result)
	}
	if err != nil {
		summary.Unrecorded++
		return err
	}
	switch result.Status {
	case StatusSucceeded:
		summary.Succeeded++
	case StatusFailedRetryable:
		summary.FailedRetryable++
	case StatusFailedTerminal:
		summary.FailedTerminal++
	case StatusBlockedMissingCredentials:
		summary.BlockedMissingCredentials++
	}
	return nil
}

// execute turns a panic into the mutation's own outcome.
func execute(executor Executor, mutation Mutation, repeatable bool) (result Result) {
	defer func() {
		cause := recover()
		if cause == nil {
			return
		}
		fmt.Fprintf(os.Stderr, "mutation %s panicked (%T)\n%s", mutation.ID, cause, debug.Stack())
		if repeatable {
			result = Result{Status: StatusFailedRetryable, Error: "The worker crashed on this; running it again is safe, so it will be."}
			return
		}
		result = OutcomeUnknown("This may have been sent or applied: the worker crashed on it. PDW will not try again. Check before proposing it again.", nil)
	}()
	return executor.Execute(mutation)
}

// store records a result, again after a pause while the database is away.
func (opts Options) store(ctx context.Context, id string, result Result) error {
	write := func() error {
		if result.Status == StatusSucceeded {
			return opts.Store.Complete(ctx, id, result.ResultJSON, opts.ClaimedBy)
		}
		return opts.Store.Fail(ctx, id, result.Status, result.Error, result.ResultJSON, opts.ClaimedBy)
	}
	err := write()
	for _, delay := range recordRetryDelays {
		if err == nil || refused(err) {
			break
		}
		time.Sleep(delay)
		err = write()
	}
	return err
}

// refused reports whether the database answered and said no, rather than being away.
func refused(err error) bool {
	var answer *pgconn.PgError
	// Class 57P is the server shutting down; 08 is a lost connection.
	return errors.As(err, &answer) && !strings.HasPrefix(answer.Code, "57P") && !strings.HasPrefix(answer.Code, "08")
}

// withoutDetail is the outcome to store when the database refuses the
// executor's own words for it.
func withoutDetail(result Result, repeatable bool) Result {
	const note = "PDW could not store the full result."
	switch {
	case result.Status == StatusSucceeded:
		return Result{Status: StatusSucceeded, ResultJSON: map[string]any{"result_not_stored": note}}
	case result.ResultJSON["outcome"] == "unknown", result.Status != StatusFailedTerminal && !repeatable:
		return OutcomeUnknown("This may have been sent or applied, and PDW could not store what the worker said about it. Check before proposing it again.", nil)
	}
	return Result{Status: result.Status, Error: note}
}

// Hostname is socket.gethostname() for the claimed_by actor id.
func Hostname() string {
	name, err := os.Hostname()
	if err != nil || name == "" {
		return "unknown"
	}
	return name
}
