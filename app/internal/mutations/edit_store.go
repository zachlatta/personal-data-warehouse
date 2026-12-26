package mutations

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"
)

// EditMutation is the one way a reviewer's edit is stored, for every kind.
//
// What the warehouse knows is read before any row is locked, from an unlocked
// read of the same mutation and, for a kind checked against them, the request's
// other changes. That is safe because the lookups read the warehouse only by
// fields no edit can change, and because the revision is checked again under
// the lock: every write to a pending request's payload raises it, so an
// unchanged revision means the locked rows are the ones the edit was worked out
// from.
//
// An edit decides nothing. The request stays pending whatever a policy would
// say about it now, and the policy's earlier verdict is dropped from it, since
// that was about other content.
func (s *PostgresStore) EditMutation(ctx context.Context, requestID, mutationID string, in EditMutationInput, actor string) (Mutation, error) {
	if err := validateEditActor(actor); err != nil {
		return Mutation{}, err
	}
	if in.ExpectedRevision <= 0 {
		return Mutation{}, badEditField("expected_revision", "expected_revision must be the revision of the request you are editing")
	}
	ctx, cancel := s.withTimeout(ctx)
	defer cancel()
	if err := s.EnsureTables(ctx); err != nil {
		return Mutation{}, err
	}
	snapshot, siblings, state, err := s.editSnapshot(ctx, requestID, mutationID)
	if err != nil {
		return Mutation{}, err
	}
	if err := checkEditable(state, snapshot, in.ExpectedRevision); err != nil {
		return Mutation{}, err
	}
	edited, changes, err := ApplyEdit(ctx, snapshot, in, func(ctx context.Context, m Mutation) (Mutation, error) {
		return s.editLookup(ctx, m, snapshot, siblings)
	})
	if err != nil {
		return Mutation{}, err
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Mutation{}, err
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()
	lock, err := lockRequest(ctx, tx, requestID)
	if err != nil {
		return Mutation{}, err
	}
	locked, err := mutationForUpdate(ctx, tx, requestID, mutationID)
	if err != nil {
		return Mutation{}, err
	}
	if err := checkEditable(lock, locked, in.ExpectedRevision); err != nil {
		return Mutation{}, err
	}
	if locked.Revision != snapshot.Revision {
		return Mutation{}, staleEdit(lock)
	}
	if len(changes) == 0 {
		return withoutStoredBytes(locked), nil
	}

	now := time.Now().UTC()
	if _, err := execContext(ctx, tx, `
		UPDATE @upstream_mutations
		   SET title = $1,
		       payload_json = $2::jsonb,
		       preview_json = $3::jsonb,
		       revision = revision + 1,
		       updated_at = $4
		 WHERE id = $5
	`, edited.Title, jsonString(edited.Payload), jsonString(edited.Preview), now, mutationID); err != nil {
		return Mutation{}, err
	}
	if _, err := execContext(ctx, tx, `
		UPDATE @upstream_mutation_requests
		   SET revision = revision + 1,
		       context_json = CASE WHEN jsonb_typeof(context_json) = 'object' THEN context_json - 'policy' ELSE context_json END,
		       updated_at = $1
		 WHERE id = $2
	`, now, requestID); err != nil {
		return Mutation{}, err
	}
	if err := appendMutationEvent(ctx, tx, mutationID, "edited", "human", actor, map[string]any{
		"request_id": requestID,
		"changes":    changes,
	}); err != nil {
		return Mutation{}, err
	}
	fields := make([]string, len(changes))
	for i, change := range changes {
		fields[i] = change.Field
	}
	if err := appendRequestEvent(ctx, tx, requestID, "mutation_edited", "human", actor, map[string]any{
		"mutation_id": mutationID,
		"fields":      fields,
		"revision":    lock.Revision + 1,
	}); err != nil {
		return Mutation{}, err
	}
	if err := tx.Commit(); err != nil {
		return Mutation{}, err
	}
	committed = true
	edited.Revision++
	edited.UpdatedAt = now
	return withoutStoredBytes(edited), nil
}

// validateEditActor admits only a review session: the web app, the phone, or a
// card in a chat. An approval token or an agent may decide or withdraw a
// request, but what it says is the proposer's and the reviewer's.
func validateEditActor(actor string) error {
	if strings.HasPrefix(actor, apiReviewerActorPrefix) && len(actor) > len(apiReviewerActorPrefix) {
		return nil
	}
	return &EditError{HTTPStatus: http.StatusForbidden, Message: "only a review session can edit a mutation request"}
}

// editSnapshot reads the mutation, its waiting siblings when its kind is checked
// against them, and its request's state from one database snapshot, so they and
// the revision belong together.
func (s *PostgresStore) editSnapshot(ctx context.Context, requestID, mutationID string) (Mutation, []Mutation, requestLock, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return Mutation{}, nil, requestLock{}, err
	}
	defer func() { _ = tx.Rollback() }()
	lock := requestLock{ID: requestID}
	err = queryRowContext(ctx, tx, `SELECT status, revision FROM @upstream_mutation_requests WHERE id = $1`, requestID).Scan(&lock.Status, &lock.Revision)
	if errors.Is(err, sql.ErrNoRows) {
		return Mutation{}, nil, requestLock{}, ErrNotFound
	}
	if err != nil {
		return Mutation{}, nil, requestLock{}, err
	}
	mutation, err := scanMutation(queryRowContext(ctx, tx, editSnapshotSQL+` AND id = $2`, requestID, mutationID))
	if errors.Is(err, sql.ErrNoRows) {
		return Mutation{}, nil, requestLock{}, ErrNotFound
	}
	if err != nil || !editSpecs[mutation.Operation].Siblings {
		return mutation, nil, lock, err
	}
	rows, err := queryContext(ctx, tx, editSnapshotSQL+` AND id <> $2 AND status = 'pending_review' AND account = $3 ORDER BY request_index`, requestID, mutationID, mutation.Account)
	if err != nil {
		return Mutation{}, nil, requestLock{}, err
	}
	defer rows.Close()
	siblings := []Mutation{}
	for rows.Next() {
		sibling, err := scanMutation(rows)
		if err != nil {
			return Mutation{}, nil, requestLock{}, err
		}
		siblings = append(siblings, sibling)
	}
	return mutation, siblings, lock, rows.Err()
}

const editSnapshotSQL = `
	SELECT id, request_id, request_index, provider, operation, account, status, title, reason,
	       payload_json, preview_json, result_json, error, idempotency_key, revision, attempt_count,
	       requested_by, approved_by, claimed_by, claimed_at, created_at, updated_at, approved_at,
	       executed_at, observed_at, not_before, not_after, precondition_json
	FROM @upstream_mutations
	WHERE request_id = $1`

// checkEditable refuses an edit of a request that is no longer the one the
// reviewer saw, or no longer waiting.
func checkEditable(lock requestLock, mutation Mutation, expected int64) error {
	if lock.Status != StatusPendingReview {
		return &RequestStateError{RequestID: lock.ID, Status: lock.Status, Revision: lock.Revision,
			Message: fmt.Sprintf("cannot edit a request that is %s", strings.ReplaceAll(lock.Status, "_", " "))}
	}
	if lock.Revision != expected {
		return staleEdit(lock)
	}
	if mutation.Status != StatusPendingReview {
		return &RequestStateError{RequestID: lock.ID, Status: lock.Status, Revision: lock.Revision,
			Message: fmt.Sprintf("cannot edit a change that is %s", strings.ReplaceAll(mutation.Status, "_", " "))}
	}
	return nil
}

func staleEdit(lock requestLock) *RequestStateError {
	return &RequestStateError{RequestID: lock.ID, Status: lock.Status, Revision: lock.Revision,
		Message: "this request was updated elsewhere; reload to see the latest version"}
}

// withoutStoredBytes strips the files an edit's answer must not carry back.
func withoutStoredBytes(m Mutation) Mutation {
	return stripAndroidMessagesAttachmentBytes(hydratePrintDocuments([]Mutation{m}))[0]
}

// reviewerEdited reports whether a reviewer has changed what a request says.
func (s *PostgresStore) reviewerEdited(ctx context.Context, requestID string) (bool, error) {
	var edited bool
	err := queryRowContext(ctx, s.db, `
		SELECT EXISTS (SELECT 1 FROM @upstream_mutation_request_events WHERE request_id = $1 AND event_type = 'mutation_edited')
	`, requestID).Scan(&edited)
	return edited, err
}
