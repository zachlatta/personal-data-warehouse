package mutations

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// A worker claims a mutation, writes, then records what happened. One that
// dies in between leaves the row executing, and a send is never run again on
// its own, since the first may have gone out. After OutcomeUnknownAfter the
// review says so in place of "executing", and a reviewer can close it.
// Closing records that nobody knows; it runs, approves and queues nothing.

// OutcomeUnknownAfter is how long a claim may go without an outcome. The
// workers take a repeatable claim back after the same time
// (DEFAULT_UPSTREAM_MUTATION_RECLAIM_AFTER_SECONDS in defs/upstream_mutations.py).
const OutcomeUnknownAfter = 15 * time.Minute

// StatusOutcomeUnknown is what the review shows. It is never stored: the row
// is executing until it is closed, then failed_terminal with
// result_json.outcome "unknown". A worker writes that mark too, on whatever a
// write whose answer it lost ends as.
const StatusOutcomeUnknown = "outcome_unknown"

const (
	// staleClaimSQL picks claims with no outcome from a mutation alias "mutation".
	staleClaimSQL = `mutation.status = 'executing' AND mutation.claimed_at > 'epoch'::timestamptz
		AND mutation.claimed_at < now() - interval '15 minutes'`
	// unknownOutcomeSQL picks the ones a worker or a reviewer recorded as unknown.
	unknownOutcomeSQL = `mutation.status IN ('failed_terminal', 'failed_retryable', 'blocked_missing_credentials')
		AND mutation.result_json->>'outcome' = 'unknown'`
)

var failedStatuses = map[string]bool{"failed_terminal": true, "failed_retryable": true, "blocked_missing_credentials": true}

const closedUnknownError = "The outcome is unknown: the worker stopped without saying what happened, so this may have been sent or applied. " +
	"PDW will not try again. Check the account before proposing it again."

// shownStatus is the mutation's status as the review shows it.
func (m Mutation) shownStatus(now time.Time) string {
	stale := m.Status == "executing" && m.ClaimedAt.Unix() > 0 && now.Sub(m.ClaimedAt) > OutcomeUnknownAfter
	if stale || (failedStatuses[m.Status] && stringFromAny(m.Result["outcome"]) == "unknown") {
		return StatusOutcomeUnknown
	}
	return m.Status
}

// shownStatus is the request's status as the review shows it.
func (r Request) shownStatus() string {
	if (r.Status == "executing" && r.StaleClaimCount > 0) || (failedStatuses[r.Status] && r.UnknownOutcomeCount > 0) {
		return StatusOutcomeUnknown
	}
	return r.Status
}

type closeUnknownStore interface {
	CloseUnknown(ctx context.Context, id, actor string) (Request, error)
}

// CloseUnknown ends every claim of the request that has gone without an
// outcome for OutcomeUnknownAfter. Only the review API calls it, behind its
// reviewer check: no tool, inline link, review sign-in or approval token
// reaches it.
func (s *Service) CloseUnknown(ctx context.Context, id, actor string) (Request, error) {
	store, ok := s.store.(closeUnknownStore)
	if !ok {
		return Request{}, errors.New("closing needs the Postgres store")
	}
	return store.CloseUnknown(ctx, id, actor)
}

func (s *PostgresStore) CloseUnknown(ctx context.Context, id, actor string) (Request, error) {
	ctx, cancel := s.withTimeout(ctx)
	defer cancel()
	if err := s.EnsureTables(ctx); err != nil {
		return Request{}, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Request{}, err
	}
	defer func() { _ = tx.Rollback() }()
	status, err := requestStatusForUpdate(ctx, tx, id)
	if err != nil {
		return Request{}, err
	}
	if err := writeCloseUnknown(ctx, tx, id, status, humanActor(actor), time.Now().UTC()); err != nil {
		return Request{}, err
	}
	if err := tx.Commit(); err != nil {
		return Request{}, err
	}
	return s.getRequest(ctx, id)
}

// writeCloseUnknown closes a locked request's stale claims. A worker that
// recorded an outcome first, or claimed a row again, keeps its row.
func writeCloseUnknown(ctx context.Context, tx *sql.Tx, id, status string, actor reviewActor, now time.Time) error {
	rows, err := queryContext(ctx, tx, `
		UPDATE @upstream_mutations AS mutation
		   SET status = 'failed_terminal', error = $2, updated_at = $3,
		       result_json = COALESCE(mutation.result_json, '{}'::jsonb) || '{"outcome": "unknown"}'::jsonb
		 WHERE mutation.request_id = $1 AND `+staleClaimSQL+`
		RETURNING mutation.id, mutation.claimed_by, mutation.claimed_at, mutation.attempt_count
	`, id, closedUnknownError+" Closed by "+actor.ID+".", now)
	if err != nil {
		return err
	}
	type claim struct {
		id, by   string
		at       time.Time
		attempts int64
	}
	var closed []claim
	for rows.Next() {
		var c claim
		if err := rows.Scan(&c.id, &c.by, &c.at, &c.attempts); err != nil {
			rows.Close()
			return err
		}
		closed = append(closed, c)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	if len(closed) == 0 {
		return &RequestStateError{RequestID: id, Status: status, Message: fmt.Sprintf(
			"nothing in request %s (status %s) has run for %d minutes without an outcome, so there is nothing to close", id, status, int(OutcomeUnknownAfter.Minutes()))}
	}
	ids := make([]string, 0, len(closed))
	for _, c := range closed {
		ids = append(ids, c.id)
		if err := appendMutationEvent(ctx, tx, c.id, "stale_claim_closed", actor.Type, actor.ID, actor.event(map[string]any{
			"request_id": id, "status": "failed_terminal", "verdict": StatusOutcomeUnknown,
			"previous_claimed_by": c.by, "previous_claimed_at": c.at.UTC().Format(time.RFC3339), "attempt_count": c.attempts,
		})); err != nil {
			return err
		}
	}
	if err := appendRequestEvent(ctx, tx, id, "stale_claims_closed", actor.Type, actor.ID, actor.event(map[string]any{"closed_mutation_ids": ids})); err != nil {
		return err
	}
	return rollUpRequest(ctx, tx, id, status, nil, now)
}
