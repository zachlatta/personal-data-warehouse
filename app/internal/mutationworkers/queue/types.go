// Package queue is the Mac-side half of the reviewed-mutation queue: claiming
// approved rows from ops.upstream_mutation_operations for a local-only
// provider (Apple Notes, Apple Contacts), running them through an app-specific
// executor, and writing the outcome back. It is the Go twin of the Python
// personal_data_warehouse_apple_{notes,contacts}.mutation_worker modules and
// of the warehouse methods they called.
package queue

import (
	"context"
	"fmt"
	"time"
)

// Failure statuses fail_upstream_mutation accepts. Anything else is a bug in
// the executor, not a row state.
const (
	StatusSucceeded                 = "succeeded"
	StatusFailedRetryable           = "failed_retryable"
	StatusFailedTerminal            = "failed_terminal"
	StatusBlockedMissingCredentials = "blocked_missing_credentials"
)

// ClaimableStatuses mirrors UPSTREAM_MUTATION_CLAIMABLE_STATUSES.
var ClaimableStatuses = []string{"approved", "failed_retryable"}

// A failed_retryable row is claimable again only RetryBackoff(attempt_count)
// after it failed: RetryBackoffBase doubling per attempt, capped at
// RetryBackoffMax. Without it the resident worker's drain loop re-claimed a
// row the instant it failed, ~1 attempt a second for as long as the app was
// down.
const (
	RetryBackoffBase = 10 * time.Second
	RetryBackoffMax  = 15 * time.Minute
)

// RetryBackoff is the wait after a row's attempts-th failed attempt.
func RetryBackoff(attempts int64) time.Duration {
	if attempts < 1 {
		attempts = 1
	}
	wait := RetryBackoffBase
	for i := int64(1); i < attempts; i++ {
		wait *= 2
		if wait >= RetryBackoffMax {
			return RetryBackoffMax
		}
	}
	return wait
}

// Mutation is one claimed row of ops.upstream_mutation_operations.
type Mutation struct {
	ID           string
	RequestID    string
	Provider     string
	Operation    string
	Account      string
	Status       string
	AttemptCount int64
	Payload      map[string]any
	// ApprovedAt is when a human approved the row (zero when the ledger holds
	// none). An executor whose upstream has no idempotency key looks for its
	// own earlier send no further back than this.
	ApprovedAt time.Time
}

// Result is what an executor reports for one mutation.
type Result struct {
	Status     string
	Error      string
	ResultJSON map[string]any
}

// OutcomeUnknown is the terminal result of a write that may have happened: the
// review shows it as unknown, never as failed.
func OutcomeUnknown(message string, result map[string]any) Result {
	marked := map[string]any{"outcome": "unknown"}
	for key, value := range result {
		if key != "outcome" {
			marked[key] = value
		}
	}
	return Result{Status: StatusFailedTerminal, Error: message, ResultJSON: marked}
}

// Executor applies one claimed mutation through the local app.
type Executor interface {
	Execute(mutation Mutation) Result
}

// ExecutorFunc adapts a function to Executor.
type ExecutorFunc func(mutation Mutation) Result

// Execute implements Executor.
func (f ExecutorFunc) Execute(mutation Mutation) Result { return f(mutation) }

// Operation names a (provider, operation) pair, used for the reclaim
// allow-list of idempotent operations.
type Operation struct {
	Provider  string
	Operation string
}

// Store is the queue's persistence, behind an interface so the worker can be
// unit-tested with a fake. The real implementation is PostgresStore.
type Store interface {
	EnsureTables(ctx context.Context) error
	// ReclaimStaleExecuting resets `executing` rows claimed before now-staleAfter
	// back to `approved`, for the listed idempotent operations only. Only safe
	// while holding the provider's worker lock.
	ReclaimStaleExecuting(ctx context.Context, staleAfter time.Duration, idempotent []Operation, actorID string) (int, error)
	// Approved lists up to limit rows a pass would claim now, in order, claiming none.
	Approved(ctx context.Context, limit int, providers []string) ([]string, error)
	// ClaimApproved claims up to limit rows for the given providers; with ids,
	// only those of them that are still waiting.
	ClaimApproved(ctx context.Context, limit int, claimedBy string, providers []string, ids ...string) ([]Mutation, error)
	Complete(ctx context.Context, mutationID string, resultJSON map[string]any, actorID string) error
	Fail(ctx context.Context, mutationID string, status string, errorText string, resultJSON map[string]any, actorID string) error
	Close() error
}

// Summary is the outcome of one processing pass.
type Summary struct {
	Claimed                   int
	Succeeded                 int
	FailedRetryable           int
	FailedTerminal            int
	BlockedMissingCredentials int
	// Unrecorded ran, but the store would not take the outcome.
	Unrecorded       int
	SkippedDueToLock bool
}

// Describe renders the summary the way the Python worker logged it, with the
// provider's display name (e.g. "Apple Notes").
func (s Summary) Describe(displayName string) string {
	if s.SkippedDueToLock {
		return fmt.Sprintf("%s mutations skipped: another worker holds the lock", displayName)
	}
	text := fmt.Sprintf("%s mutations: claimed=%d succeeded=%d retryable=%d terminal=%d blocked=%d",
		displayName, s.Claimed, s.Succeeded, s.FailedRetryable, s.FailedTerminal, s.BlockedMissingCredentials)
	if s.Unrecorded > 0 {
		text += fmt.Sprintf(" unrecorded=%d", s.Unrecorded)
	}
	return text
}

// Epoch is the warehouse-wide "absent" timestamp sentinel.
var Epoch = time.Date(1970, 1, 1, 0, 0, 0, 0, time.UTC)
