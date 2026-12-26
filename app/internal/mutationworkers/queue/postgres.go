package queue

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/zachlatta/personal-data-warehouse/app/internal/mutations"
	"github.com/zachlatta/personal-data-warehouse/app/internal/pgpool"
	"github.com/zachlatta/personal-data-warehouse/app/internal/warehouse"
)

// PostgresStore reproduces the Python warehouse's claim / reclaim / complete /
// fail methods over ops.upstream_mutation_operations, statement for statement.
// Relation names are resolved through the catalog's @logical_id markers.
type PostgresStore struct {
	db      *sql.DB
	url     string
	timeout time.Duration
	now     func() time.Time
}

// NormalizePostgresURL mirrors config.normalize_postgres_url: the Python
// psycopg2 dialect spellings are accepted and rewritten to postgresql://.
func NormalizePostgresURL(value string) string {
	normalized := strings.TrimSpace(value)
	switch {
	case normalized == "":
		return ""
	case strings.HasPrefix(normalized, "postgres://"):
		return "postgresql://" + strings.TrimPrefix(normalized, "postgres://")
	case strings.HasPrefix(normalized, "postgresql+psycopg2://"):
		return "postgresql://" + strings.TrimPrefix(normalized, "postgresql+psycopg2://")
	}
	return normalized
}

// OpenPostgres connects and pings.
func OpenPostgres(ctx context.Context, databaseURL string, timeout time.Duration) (*PostgresStore, error) {
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	databaseURL = NormalizePostgresURL(databaseURL)
	if databaseURL == "" {
		return nil, errors.New("POSTGRES_DATABASE_URL must be set")
	}
	db, err := pgpool.Open(databaseURL, pgpool.PoolMutationWorker)
	if err != nil {
		return nil, err
	}
	pingCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if err := db.PingContext(pingCtx); err != nil {
		_ = db.Close()
		return nil, err
	}
	return &PostgresStore{db: db, url: databaseURL, timeout: timeout, now: func() time.Time { return time.Now().UTC() }}, nil
}

// Close releases the pool.
func (s *PostgresStore) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}

// EnsureTables provisions the mutation tables through the app's own store,
// which owns their DDL, so the two ensure paths cannot disagree.
func (s *PostgresStore) EnsureTables(ctx context.Context) error {
	store, err := mutations.NewPostgresStore(s.url, s.timeout)
	if err != nil {
		return err
	}
	defer store.Close()
	return store.EnsureTables(ctx)
}

func (s *PostgresStore) withTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, s.timeout)
}

func expand(statement string) string { return warehouse.ExpandRelations(statement) }

// ReclaimStaleExecuting implements Store.
func (s *PostgresStore) ReclaimStaleExecuting(ctx context.Context, staleAfter time.Duration, idempotent []Operation, actorID string) (int, error) {
	if len(idempotent) == 0 {
		return 0, nil
	}
	ctx, cancel := s.withTimeout(ctx)
	defer cancel()
	now := s.now()
	cutoff := now.Add(-staleAfter)
	providers := make([]string, 0, len(idempotent))
	operations := make([]string, 0, len(idempotent))
	for _, op := range idempotent {
		providers = append(providers, op.Provider)
		operations = append(operations, op.Operation)
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback() //nolint:errcheck
	rows, err := tx.QueryContext(ctx, expand(`
		WITH candidates AS (
			SELECT id, request_id, claimed_by, attempt_count
			FROM @upstream_mutations
			WHERE status = 'executing'
			  AND claimed_at < $1
			  AND (provider, operation) IN (
			      SELECT * FROM UNNEST($2::text[], $3::text[])
			  )
			FOR UPDATE SKIP LOCKED
		)
		UPDATE @upstream_mutations AS mutation
		   SET status = 'approved',
		       claimed_by = '',
		       claimed_at = '1970-01-01 00:00:00+00'::timestamptz,
		       updated_at = $4
		  FROM candidates
		 WHERE mutation.id = candidates.id
		RETURNING
			mutation.id,
			mutation.request_id,
			candidates.claimed_by AS previous_claimed_by,
			candidates.attempt_count
	`), cutoff, providers, operations, now)
	if err != nil {
		return 0, err
	}
	type reclaimed struct {
		id, requestID, previousClaimedBy string
		attemptCount                     int64
	}
	var reclaimedRows []reclaimed
	for rows.Next() {
		var r reclaimed
		if err := rows.Scan(&r.id, &r.requestID, &r.previousClaimedBy, &r.attemptCount); err != nil {
			rows.Close()
			return 0, err
		}
		reclaimedRows = append(reclaimedRows, r)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}
	requestIDs := map[string]bool{}
	for _, r := range reclaimedRows {
		if err := appendEvent(ctx, tx, r.id, "reclaimed", "dagster", actorID, map[string]any{
			"previous_claimed_by": r.previousClaimedBy,
			"attempt_count":       r.attemptCount,
			"stale_after_seconds": int64(staleAfter / time.Second),
		}, now); err != nil {
			return 0, err
		}
		if r.requestID != "" {
			requestIDs[r.requestID] = true
		}
	}
	if err := s.refreshRequests(ctx, tx, requestIDs); err != nil {
		return 0, err
	}
	return len(reclaimedRows), tx.Commit()
}

// claimableFilter is what makes a row this queue's to run now, for a statement
// whose arguments so far are args, and args with its own appended.
//
// A failed_retryable row waits out RetryBackoff(attempt_count) from its
// failure (updated_at) before it is claimable again.
// Approve now, run later (mutations/schedule.go): a step is not claimed before
// not_before.
// A row a policy approved is never claimed here: device types are never
// auto-approvable, and this queue does not re-check a policy at claim the way
// the cloud worker does (upstream_mutation_policy.py).
func claimableFilter(args []any, now time.Time) (string, []any) {
	n := len(args)
	args = append(args, now, RetryBackoffBase.Seconds(), RetryBackoffMax.Seconds())
	filter := `approved_by NOT LIKE 'policy:%'`
	// The kill switch (PDW_APPROVAL_TOKENS_ENABLED=0) also stops execution:
	// what a token approved stays approved, unclaimed, until it is back on.
	if !mutations.ApprovalTokensEnabled() {
		filter += ` AND approved_by NOT LIKE '` + approvalTokenActorPrefix + `%'`
	}
	return filter + fmt.Sprintf(`
		  AND not_before <= $%d::timestamptz
		  AND (
		      status <> 'failed_retryable'
		      OR updated_at <= $%d::timestamptz - make_interval(secs => LEAST(
		          $%d::double precision,
		          $%d::double precision * power(2, LEAST(GREATEST(attempt_count, 1), 20) - 1)
		      ))
		  )`, n+1, n+1, n+3, n+2), args
}

// Approved implements Store. A row past its deadline is listed too: claiming
// is what fails it.
func (s *PostgresStore) Approved(ctx context.Context, limit int, providers []string) ([]string, error) {
	ctx, cancel := s.withTimeout(ctx)
	defer cancel()
	filter, args := claimableFilter([]any{ClaimableStatuses, providers, limit}, s.now())
	rows, err := s.db.QueryContext(ctx, expand(`
		SELECT id FROM @upstream_mutations
		WHERE status = ANY($1) AND provider = ANY($2)
		  AND ((`+filter+`) OR (not_after > '1970-01-01 00:00:00+00'::timestamptz AND not_after < $4))
		ORDER BY approved_at ASC, created_at ASC, id ASC
		LIMIT $3`), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

// ClaimApproved implements Store.
func (s *PostgresStore) ClaimApproved(ctx context.Context, limit int, claimedBy string, providers []string, ids ...string) ([]Mutation, error) {
	if limit <= 0 {
		return nil, nil
	}
	ctx, cancel := s.withTimeout(ctx)
	defer cancel()
	now := s.now()
	included := make([]string, 0, len(providers))
	for _, provider := range providers {
		if strings.TrimSpace(provider) != "" {
			included = append(included, provider)
		}
	}
	providerFilter := ""
	args := []any{ClaimableStatuses}
	if len(included) > 0 {
		providerFilter = "AND provider = ANY($2)"
		args = append(args, included)
	}
	if len(ids) > 0 {
		args = append(args, ids)
		providerFilter += fmt.Sprintf(" AND id = ANY($%d)", len(args))
	}
	args = append(args, limit)
	limitArg := len(args)
	filter, args := claimableFilter(args, now)
	// A step past its not_after is failed below, not run.
	selectCandidates := fmt.Sprintf(`
		SELECT id, request_id, approved_by, operation, payload_json::text
		FROM @upstream_mutations
		WHERE status = ANY($1)
		  %s
		  AND %s
		  AND (not_after <= '1970-01-01 00:00:00+00'::timestamptz OR not_after >= $%d::timestamptz)
		ORDER BY approved_at ASC, created_at ASC, id ASC
		FOR UPDATE SKIP LOCKED
		LIMIT $%d`, providerFilter, filter, limitArg+1, limitArg)
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback() //nolint:errcheck
	if err := s.expireScheduled(ctx, tx, included, claimedBy, now); err != nil {
		return nil, err
	}
	candidates, err := selectClaimCandidates(ctx, tx, selectCandidates, args)
	if err != nil {
		return nil, err
	}
	// Claim-time revocation check (the cloud worker's twin,
	// upstream_mutation_policy.py): a request an approval token approved is
	// claimed only while that token is unrevoked, read under the token's
	// advisory lock, so a revoke committed first always wins. A token whose
	// lock is busy is skipped for this pass, never waited on.
	tokens, err := checkApprovalTokens(ctx, tx, candidates)
	if err != nil {
		return nil, err
	}
	bounced := map[string]string{}
	skipped := map[string]bool{}
	guardFailed := map[string]struct{ requestID, reason string }{}
	// Lock all distinct recipients of token-approved automatic text candidates
	// in sorted order before evaluating per-mutation guards (matches proposal
	// lock order and avoids deadlocks).
	var textPayloads []map[string]any
	for _, c := range candidates {
		if strings.HasPrefix(c.approvedBy, approvalTokenActorPrefix) && c.operation == mutations.AndroidMessagesSendMessageOperation {
			textPayloads = append(textPayloads, decodeJSONMap(c.payloadJSON))
		}
	}
	if len(textPayloads) > 0 {
		if err := mutations.LockAutomaticTextRecipients(ctx, tx, textPayloads); err != nil {
			return nil, err
		}
	}
	claimedTextCounts := map[string]int{}
	var keep []string
	for _, c := range candidates {
		isTokenApproved := false
		if tokenID, ok := strings.CutPrefix(c.approvedBy, approvalTokenActorPrefix); ok {
			isTokenApproved = true
			if tokens.busy[tokenID] {
				skipped[c.requestID] = true
				continue
			}
			if reason, ok := tokens.revoked[tokenID]; ok {
				bounced[c.requestID] = reason
				continue
			}
		}
		if _, ok := bounced[c.requestID]; ok || skipped[c.requestID] {
			continue
		}
		// Claim-time re-check for token-approved automatic texts:
		// scheduled/queued automatic texts must re-verify stop, unread reply,
		// feed freshness, and hourly rate cap (including texts already accepted
		// in this batch) right before sending. Texts Zach approved by hand
		// (isTokenApproved == false) are never touched.
		if isTokenApproved && c.operation == mutations.AndroidMessagesSendMessageOperation {
			recipients, reasons, err := mutations.CheckAutomaticTextClaimGuards(ctx, tx, c.id, c.requestID, c.operation, decodeJSONMap(c.payloadJSON), claimedTextCounts, now)
			if err != nil {
				return nil, err
			}
			if len(reasons) > 0 {
				guardFailed[c.id] = struct{ requestID, reason string }{
					requestID: c.requestID,
					reason:    "automatic text refused at send time: " + strings.Join(reasons, "; "),
				}
				continue
			}
			for _, r := range recipients {
				claimedTextCounts[r]++
			}
		}
		keep = append(keep, c.id)
	}
	if err := s.sendApprovalTokenRequestsBack(ctx, tx, bounced, now); err != nil {
		return nil, err
	}
	if len(guardFailed) > 0 {
		failedRequestIDs := map[string]bool{}
		for mutID, info := range guardFailed {
			if _, err := tx.ExecContext(ctx, expand(`
				UPDATE @upstream_mutations
				   SET status = 'failed_terminal', error = $2, updated_at = $3
				 WHERE id = $1`), mutID, info.reason, now); err != nil {
				return nil, err
			}
			if err := appendEvent(ctx, tx, mutID, "failed_terminal", "dagster", claimedBy, map[string]any{
				"error": info.reason,
			}, now); err != nil {
				return nil, err
			}
			if info.requestID != "" {
				failedRequestIDs[info.requestID] = true
			}
		}
		if err := s.refreshRequests(ctx, tx, failedRequestIDs); err != nil {
			return nil, err
		}
	}
	rows, err := tx.QueryContext(ctx, expand(`
		UPDATE @upstream_mutations AS mutation
		   SET status = 'executing',
		       claimed_by = $2,
		       claimed_at = $3,
		       updated_at = $3,
		       attempt_count = attempt_count + 1
		 WHERE mutation.id = ANY($1)
		RETURNING mutation.id, mutation.request_id, mutation.provider, mutation.operation,
		          mutation.account, mutation.status, mutation.attempt_count, mutation.payload_json::text,
		          mutation.approved_at, mutation.created_at`), keep, claimedBy, now)
	if err != nil {
		return nil, err
	}
	var claimed []Mutation
	createdAt := map[string]time.Time{}
	for rows.Next() {
		var m Mutation
		var payload string
		var approvedAt sql.NullTime
		var created time.Time
		if err := rows.Scan(&m.ID, &m.RequestID, &m.Provider, &m.Operation, &m.Account, &m.Status, &m.AttemptCount, &payload, &approvedAt, &created); err != nil {
			rows.Close()
			return nil, err
		}
		m.Payload = decodeJSONMap(payload)
		if approvedAt.Valid && approvedAt.Time.After(Epoch) {
			m.ApprovedAt = approvedAt.Time
		}
		createdAt[m.ID] = created
		claimed = append(claimed, m)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	// UPDATE ... RETURNING comes back in heap order, not the claim order.
	sort.SliceStable(claimed, func(i, j int) bool {
		a, b := claimed[i], claimed[j]
		if !a.ApprovedAt.Equal(b.ApprovedAt) {
			return a.ApprovedAt.Before(b.ApprovedAt)
		}
		if !createdAt[a.ID].Equal(createdAt[b.ID]) {
			return createdAt[a.ID].Before(createdAt[b.ID])
		}
		return a.ID < b.ID
	})
	requestIDs := map[string]bool{}
	for _, m := range claimed {
		if err := appendEvent(ctx, tx, m.ID, "claimed", "dagster", claimedBy, map[string]any{"attempt_count": m.AttemptCount}, now); err != nil {
			return nil, err
		}
		if m.RequestID != "" {
			requestIDs[m.RequestID] = true
		}
	}
	if err := s.refreshRequests(ctx, tx, requestIDs); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return claimed, nil
}

// approvalTokenActorPrefix starts approved_by on a mutation a temporary
// approval token approved (mutations.ApprovalTokenActorPrefix), and
// approvalTokenLockPrefix names that token's advisory lock, the one every
// writer of the token row takes.
const (
	approvalTokenActorPrefix = mutations.ApprovalTokenActorPrefix
	approvalTokenLockPrefix  = mutations.ApprovalTokenLockPrefix
)

type claimCandidate struct{ id, requestID, approvedBy, operation, payloadJSON string }

func selectClaimCandidates(ctx context.Context, tx *sql.Tx, statement string, args []any) ([]claimCandidate, error) {
	rows, err := tx.QueryContext(ctx, expand(statement), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []claimCandidate
	for rows.Next() {
		var c claimCandidate
		if err := rows.Scan(&c.id, &c.requestID, &c.approvedBy, &c.operation, &c.payloadJSON); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// approvalTokenCheck is what the claim learned about the tokens its
// candidates name: the revoked (or missing) ones with the reason their
// requests go back to review, and the ones whose lock another transaction
// holds, which this pass leaves alone.
type approvalTokenCheck struct {
	revoked map[string]string
	busy    map[string]bool
}

// checkApprovalTokens tries the advisory lock of every approval token the
// candidates name, in sorted order, and reads revoked_at under each one it
// gets. pg_try_advisory_xact_lock never waits: a lock held elsewhere (a
// revoke in flight, or a session that should not hold it at all) costs that
// token's requests one pass, never the whole batch.
func checkApprovalTokens(ctx context.Context, tx *sql.Tx, candidates []claimCandidate) (approvalTokenCheck, error) {
	seen := map[string]bool{}
	var ids []string
	for _, c := range candidates {
		if id, ok := strings.CutPrefix(c.approvedBy, approvalTokenActorPrefix); ok && id != "" && !seen[id] {
			seen[id] = true
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	out := approvalTokenCheck{revoked: map[string]string{}, busy: map[string]bool{}}
	for _, id := range ids {
		var locked bool
		if err := tx.QueryRowContext(ctx, `SELECT pg_try_advisory_xact_lock(hashtextextended($1, 0))`, approvalTokenLockPrefix+id).Scan(&locked); err != nil {
			return out, err
		}
		if !locked {
			out.busy[id] = true
			continue
		}
		var revokedAt time.Time
		var prefix string
		err := tx.QueryRowContext(ctx, expand(`SELECT revoked_at, token_prefix FROM @mutation_approval_tokens WHERE id = $1`), id).Scan(&revokedAt, &prefix)
		if errors.Is(err, sql.ErrNoRows) {
			out.revoked[id] = "approval token " + mutations.ApprovalTokenPrefix + id + " was revoked before execution"
			continue
		}
		if err != nil {
			return out, err
		}
		if revokedAt.After(Epoch) {
			if prefix == "" {
				prefix = mutations.ApprovalTokenPrefix + id
			}
			out.revoked[id] = "approval token " + prefix + " was revoked before execution"
		}
	}
	return out, nil
}

// sendApprovalTokenRequestsBack returns each request to Zach's review: its
// still-approved mutations go back to pending_review, approved_by is
// cleared, and the reason is the request's error and an event.
//
// The claim locked only the request's claimable rows, but the bounce writes
// all of them. Cancel and review lock a request's rows in (request_index, id)
// order and then the request row, so waiting here for a row the claim did
// not lock (a later step's M0 while holding M1) deadlocked against them
// (40P01). Every row is taken first, in that order, NOWAIT, inside a
// savepoint: if any is held, this request is left for the next pass.
func (s *PostgresStore) sendApprovalTokenRequestsBack(ctx context.Context, tx *sql.Tx, reasons map[string]string, now time.Time) error {
	ids := make([]string, 0, len(reasons))
	for id := range reasons {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, requestID := range ids {
		reason := reasons[requestID]
		locked, err := lockRequestNoWait(ctx, tx, requestID)
		if err != nil {
			return err
		}
		if !locked {
			continue
		}
		rows, err := tx.QueryContext(ctx, expand(`
			UPDATE @upstream_mutations
			   SET status = 'pending_review', approved_by = '', approved_at = '1970-01-01 00:00:00+00'::timestamptz, updated_at = $2
			 WHERE request_id = $1 AND status IN ('approved', 'failed_retryable')
			RETURNING id`), requestID, now)
		if err != nil {
			return err
		}
		var moved []string
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				rows.Close()
				return err
			}
			moved = append(moved, id)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		sort.Strings(moved)
		if _, err := tx.ExecContext(ctx, expand(`
			UPDATE @upstream_mutation_requests
			   SET status = 'pending_review', approved_by = '', approved_at = '1970-01-01 00:00:00+00'::timestamptz,
			       error = $2, updated_at = $3
			 WHERE id = $1`), requestID, reason, now); err != nil {
			return err
		}
		for _, id := range moved {
			if err := appendEvent(ctx, tx, id, "approval_token_revoked", "dagster", "pdw-approval-token-check", map[string]any{"reason": reason}, now); err != nil {
				return err
			}
		}
		if _, err := tx.ExecContext(ctx, expand(`
			INSERT INTO @upstream_mutation_request_events (request_id, event_index, event_type, actor_type, actor_id, event_json, created_at)
			SELECT $1, COALESCE(max(event_index) + 1, 0), 'approval_token_revoked', 'dagster', 'pdw-approval-token-check', $2::jsonb, $3
			FROM @upstream_mutation_request_events WHERE request_id = $1`),
			requestID, jsonString(map[string]any{"reason": reason, "mutation_ids": moved}), now); err != nil {
			return err
		}
	}
	return nil
}

// lockNotAvailable is the SQLSTATE a NOWAIT lock on a held row raises.
const lockNotAvailable = "55P03"

// lockRequestNoWait locks every mutation of the request in (request_index,
// id) order, then the request row, without waiting. It reports false, with
// the transaction rolled back to before the attempt, when any is held.
func lockRequestNoWait(ctx context.Context, tx *sql.Tx, requestID string) (bool, error) {
	if _, err := tx.ExecContext(ctx, `SAVEPOINT approval_token_bounce`); err != nil {
		return false, err
	}
	_, err := tx.ExecContext(ctx, expand(`SELECT id FROM @upstream_mutations WHERE request_id = $1 ORDER BY request_index, id FOR UPDATE NOWAIT`), requestID)
	if err == nil {
		_, err = tx.ExecContext(ctx, expand(`SELECT id FROM @upstream_mutation_requests WHERE id = $1 FOR UPDATE NOWAIT`), requestID)
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == lockNotAvailable {
		if _, err := tx.ExecContext(ctx, `ROLLBACK TO SAVEPOINT approval_token_bounce`); err != nil {
			return false, err
		}
		_, err := tx.ExecContext(ctx, `RELEASE SAVEPOINT approval_token_bounce`)
		return false, err
	}
	if err != nil {
		return false, err
	}
	_, err = tx.ExecContext(ctx, `RELEASE SAVEPOINT approval_token_bounce`)
	return err == nil, err
}

// expireScheduled fails every claimable row of these providers whose
// not_after passed before it ran: a scheduled step is never run late.
func (s *PostgresStore) expireScheduled(ctx context.Context, tx *sql.Tx, providers []string, actor string, now time.Time) error {
	filter := ""
	args := []any{ClaimableStatuses, now}
	if len(providers) > 0 {
		filter = "AND provider = ANY($3)"
		args = append(args, providers)
	}
	rows, err := tx.QueryContext(ctx, expand(`
		UPDATE @upstream_mutations
		   SET status = 'failed_terminal', updated_at = $2,
		       error = 'the approval expired before this ran; propose it again if it is still wanted'
		 WHERE status = ANY($1) `+filter+`
		   AND not_after > '1970-01-01 00:00:00+00'::timestamptz AND not_after < $2
		RETURNING id, request_id`), args...)
	if err != nil {
		return err
	}
	type expired struct{ id, requestID string }
	var all []expired
	for rows.Next() {
		var e expired
		if err := rows.Scan(&e.id, &e.requestID); err != nil {
			rows.Close()
			return err
		}
		all = append(all, e)
	}
	rows.Close()
	requestIDs := map[string]bool{}
	for _, e := range all {
		if err := appendEvent(ctx, tx, e.id, "failed", "dagster", actor, map[string]any{"status": "failed_terminal", "error": "approval expired"}, now); err != nil {
			return err
		}
		if e.requestID != "" {
			requestIDs[e.requestID] = true
		}
	}
	return s.refreshRequests(ctx, tx, requestIDs)
}

// Complete implements Store.
func (s *PostgresStore) Complete(ctx context.Context, mutationID string, resultJSON map[string]any, actorID string) error {
	ctx, cancel := s.withTimeout(ctx)
	defer cancel()
	now := s.now()
	if resultJSON == nil {
		resultJSON = map[string]any{}
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback() //nolint:errcheck
	if _, err := tx.ExecContext(ctx, expand(`
		UPDATE @upstream_mutations
		   SET status = 'succeeded',
		       result_json = $1::jsonb,
		       error = '',
		       executed_at = $2,
		       updated_at = $3
		 WHERE id = $4
	`), jsonString(resultJSON), now, now, mutationID); err != nil {
		return err
	}
	if err := appendEvent(ctx, tx, mutationID, "executed", "dagster", actorID, resultJSON, now); err != nil {
		return err
	}
	if err := s.refreshRequestOf(ctx, tx, mutationID); err != nil {
		return err
	}
	return tx.Commit()
}

// Fail implements Store. A failed_terminal row stays so: one a reviewer closed
// meanwhile would otherwise be queued again by a late failed_retryable.
func (s *PostgresStore) Fail(ctx context.Context, mutationID string, status string, errorText string, resultJSON map[string]any, actorID string) error {
	switch status {
	case StatusFailedRetryable, StatusFailedTerminal, StatusBlockedMissingCredentials:
	default:
		return fmt.Errorf("unsupported failure status: %s", status)
	}
	ctx, cancel := s.withTimeout(ctx)
	defer cancel()
	now := s.now()
	if resultJSON == nil {
		resultJSON = map[string]any{}
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback() //nolint:errcheck
	updated, err := tx.ExecContext(ctx, expand(`
		UPDATE @upstream_mutations
		   SET status = $1,
		       error = $2,
		       result_json = $3::jsonb,
		       updated_at = $4
		 WHERE id = $5 AND status <> 'failed_terminal'
	`), status, errorText, jsonString(resultJSON), now, mutationID)
	if err != nil {
		return err
	}
	changed, err := updated.RowsAffected()
	if err != nil {
		return err
	}
	eventType := "failed"
	if changed == 0 {
		eventType = "late_failure_ignored"
	}
	if err := appendEvent(ctx, tx, mutationID, eventType, "dagster", actorID, map[string]any{
		"status": status,
		"error":  errorText,
		"result": resultJSON,
	}, now); err != nil {
		return err
	}
	if err := s.refreshRequestOf(ctx, tx, mutationID); err != nil {
		return err
	}
	return tx.Commit()
}

func appendEvent(ctx context.Context, tx *sql.Tx, mutationID, eventType, actorType, actorID string, event map[string]any, now time.Time) error {
	_, err := tx.ExecContext(ctx, expand(`
		INSERT INTO @upstream_mutation_events (
			mutation_id, event_index, event_type, actor_type, actor_id, event_json, created_at
		)
		SELECT $1, COALESCE(max(event_index) + 1, 0), $2, $3, $4, $5::jsonb, $6
		FROM @upstream_mutation_events
		WHERE mutation_id = $7
	`), mutationID, eventType, actorType, actorID, jsonString(event), now, mutationID)
	return err
}

func (s *PostgresStore) refreshRequestOf(ctx context.Context, tx *sql.Tx, mutationID string) error {
	var requestID string
	err := tx.QueryRowContext(ctx, expand(`SELECT request_id FROM @upstream_mutations WHERE id = $1`), mutationID).Scan(&requestID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if requestID == "" {
		return nil
	}
	return s.refreshRequestStatus(ctx, tx, requestID)
}

func (s *PostgresStore) refreshRequests(ctx context.Context, tx *sql.Tx, requestIDs map[string]bool) error {
	ids := make([]string, 0, len(requestIDs))
	for id := range requestIDs {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		if err := s.refreshRequestStatus(ctx, tx, id); err != nil {
			return err
		}
	}
	return nil
}

// refreshRequestStatus is _refresh_upstream_mutation_request_status: the
// request's status is derived from its mutations' statuses in a fixed
// precedence, with the newest executed/observed stamps rolled up.
func (s *PostgresStore) refreshRequestStatus(ctx context.Context, tx *sql.Tx, requestID string) error {
	var requestStatus string
	var requestExecutedAt, requestObservedAt time.Time
	err := tx.QueryRowContext(ctx, expand(`SELECT status, executed_at, observed_at FROM @upstream_mutation_requests WHERE id = $1`), requestID).
		Scan(&requestStatus, &requestExecutedAt, &requestObservedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	rows, err := tx.QueryContext(ctx, expand(`
		SELECT id, status, executed_at, observed_at
		FROM @upstream_mutations
		WHERE request_id = $1
		ORDER BY request_index ASC, created_at ASC, id ASC
	`), requestID)
	if err != nil {
		return err
	}
	type row struct {
		id, status             string
		executedAt, observedAt time.Time
	}
	var mutationRows []row
	for rows.Next() {
		var r row
		if err := rows.Scan(&r.id, &r.status, &r.executedAt, &r.observedAt); err != nil {
			rows.Close()
			return err
		}
		mutationRows = append(mutationRows, r)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	if len(mutationRows) == 0 {
		return nil
	}
	var all []string
	statuses := map[string]string{}
	executedAt, observedAt := requestExecutedAt, requestObservedAt
	for i, r := range mutationRows {
		statuses[r.id] = r.status
		all = append(all, r.status)
		if i == 0 || r.executedAt.After(executedAt) {
			executedAt = r.executedAt
		}
		if i == 0 || r.observedAt.After(observedAt) {
			observedAt = r.observedAt
		}
	}
	status := mutations.DeriveRequestStatus(all, requestStatus)
	now := s.now()
	_, err = tx.ExecContext(ctx, expand(`
		UPDATE @upstream_mutation_requests
		   SET status = $1,
		       result_json = $2::jsonb,
		       executed_at = CASE WHEN $3 > executed_at THEN $3 ELSE executed_at END,
		       observed_at = CASE WHEN $4 > observed_at THEN $4 ELSE observed_at END,
		       updated_at = $5
		 WHERE id = $6
	`), status, jsonString(map[string]any{"mutation_statuses": statuses}), executedAt, observedAt, now, requestID)
	return err
}

func jsonString(value map[string]any) string {
	if value == nil {
		return "{}"
	}
	data, err := json.Marshal(value)
	if err != nil {
		return "{}"
	}
	return string(data)
}

func decodeJSONMap(data string) map[string]any {
	out := map[string]any{}
	if strings.TrimSpace(data) == "" {
		return out
	}
	if err := json.Unmarshal([]byte(data), &out); err != nil {
		return map[string]any{}
	}
	return out
}

// AppleContactsMergedCardTarget is the card a deleted Apple Contacts card was
// merged into, per the mutation ledger ("" when nobody merged it). Only a
// SUCCEEDED apple_contacts.merge_contacts counts: a proposed or failed merge
// says nothing about where the card went. The newest one wins.
func (s *PostgresStore) AppleContactsMergedCardTarget(ctx context.Context, cardID string) (string, error) {
	cardID = strings.TrimSpace(cardID)
	if cardID == "" {
		return "", nil
	}
	ctx, cancel := s.withTimeout(ctx)
	defer cancel()
	var target sql.NullString
	err := s.db.QueryRowContext(ctx, expand(`
		SELECT payload_json ->> 'keep_card_id' AS keep_card_id
		FROM @upstream_mutations
		WHERE provider = 'apple_contacts'
		  AND operation = 'apple_contacts.merge_contacts'
		  AND status = 'succeeded'
		  AND payload_json -> 'merge_card_ids' ? $1
		ORDER BY executed_at DESC, id DESC
		LIMIT 1
	`), cardID).Scan(&target)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(target.String), nil
}
