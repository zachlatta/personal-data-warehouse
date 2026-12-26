package mutations

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

// The review decisions' writes, shared by a human reviewer (the web app and
// the phone, actor type human) and a temporary approval token (actor type
// approval_token, approval_tokens.go). Each runs inside the caller's
// transaction after the caller has locked the request the one way every path
// does (lockRequestMutations, then the request row): the writes are the same
// whoever decides, and only the actor recorded on the events differs.

// reviewActor is who decides: the actor type and id written on every event,
// and metadata merged into each event's JSON.
type reviewActor struct {
	Type string
	ID   string
	Meta map[string]any
}

func humanActor(id string) reviewActor { return reviewActor{Type: "human", ID: id} }

// event returns fields with the actor's metadata added.
func (a reviewActor) event(fields map[string]any) map[string]any {
	out := make(map[string]any, len(fields)+len(a.Meta))
	for k, v := range fields {
		out[k] = v
	}
	for k, v := range a.Meta {
		out[k] = v
	}
	return out
}

// writeApproval approves a locked pending request: status, approved_by (the
// actor id), the events, and the worker wake-up.
func writeApproval(ctx context.Context, tx *sql.Tx, id, status string, pendingIDs []string, actor reviewActor, now time.Time) error {
	if status != "pending_review" {
		return fmt.Errorf("cannot approve request with status %s", status)
	}
	if len(pendingIDs) == 0 {
		return errors.New("cannot approve a request without pending mutations")
	}
	if _, err := execContext(ctx, tx, `
		UPDATE @upstream_mutation_requests
		   SET status = 'approved', approved_by = $1, approved_at = $2, updated_at = $3
		 WHERE id = $4
	`, actor.ID, now, now, id); err != nil {
		return err
	}
	if _, err := execContext(ctx, tx, `
		UPDATE @upstream_mutations
		   SET status = 'approved', approved_by = $1, approved_at = $2, updated_at = $3
		 WHERE request_id = $4 AND status = 'pending_review'
	`, actor.ID, now, now, id); err != nil {
		return err
	}
	for _, mutationID := range pendingIDs {
		if err := appendMutationEvent(ctx, tx, mutationID, "approved", actor.Type, actor.ID, actor.event(map[string]any{"request_id": id})); err != nil {
			return err
		}
	}
	if err := appendRequestEvent(ctx, tx, id, "approved", actor.Type, actor.ID, actor.event(map[string]any{"approved_mutation_ids": pendingIDs})); err != nil {
		return err
	}
	// PostgreSQL delivers NOTIFY only after this transaction commits, so a
	// worker can never wake up before the approved rows are visible. A rolled
	// back approval emits nothing.
	_, err := execContext(ctx, tx, upstreamMutationApprovalNotificationStatement, UpstreamMutationNotificationChannel, id)
	return err
}

// writeRejection denies a locked pending request.
func writeRejection(ctx context.Context, tx *sql.Tx, id, status string, pendingIDs []string, actor reviewActor, reason string, now time.Time) error {
	if status != "pending_review" {
		return fmt.Errorf("cannot reject request with status %s", status)
	}
	if _, err := execContext(ctx, tx, `
		UPDATE @upstream_mutation_requests
		   SET status = 'rejected', error = $1, updated_at = $2
		 WHERE id = $3
	`, reason, now, id); err != nil {
		return err
	}
	if _, err := execContext(ctx, tx, `
		UPDATE @upstream_mutations
		   SET status = 'rejected', error = $1, updated_at = $2
		 WHERE request_id = $3 AND status = 'pending_review'
	`, reason, now, id); err != nil {
		return err
	}
	for _, mutationID := range pendingIDs {
		if err := appendMutationEvent(ctx, tx, mutationID, "rejected", actor.Type, actor.ID, actor.event(map[string]any{"request_id": id, "reason": reason})); err != nil {
			return err
		}
	}
	return appendRequestEvent(ctx, tx, id, "rejected", actor.Type, actor.ID, actor.event(map[string]any{"reason": reason}))
}

// writeRemoval drops one pending mutation from a locked pending request.
func writeRemoval(ctx context.Context, tx *sql.Tx, requestID, requestStatus, mutationID string, actor reviewActor, now time.Time) (Mutation, error) {
	if requestStatus != "pending_review" {
		return Mutation{}, fmt.Errorf("cannot remove mutation from request with status %s", requestStatus)
	}
	mutation, err := mutationForUpdate(ctx, tx, requestID, mutationID)
	if err != nil {
		return Mutation{}, err
	}
	if mutation.Status != "pending_review" {
		return Mutation{}, fmt.Errorf("cannot remove mutation with status %s", mutation.Status)
	}
	pendingIDs, err := pendingMutationIDsForUpdate(ctx, tx, requestID)
	if err != nil {
		return Mutation{}, err
	}
	remaining := 0
	for _, id := range pendingIDs {
		if id != mutationID {
			remaining++
		}
	}
	if remaining == 0 {
		return Mutation{}, errors.New("cannot remove every pending mutation from a request; deny the request instead")
	}
	if _, err := execContext(ctx, tx, `
		UPDATE @upstream_mutations
		   SET status = 'rejected',
		       error = $1,
		       updated_at = $2
		 WHERE id = $3
	`, removalError, now, mutationID); err != nil {
		return Mutation{}, err
	}
	revision, err := raiseRequestRevision(ctx, tx, requestID, now)
	if err != nil {
		return Mutation{}, err
	}
	if err := appendMutationEvent(ctx, tx, mutationID, "removed", actor.Type, actor.ID, actor.event(map[string]any{"request_id": requestID})); err != nil {
		return Mutation{}, err
	}
	if err := appendRequestEvent(ctx, tx, requestID, "mutation_removed", actor.Type, actor.ID, actor.event(map[string]any{"mutation_id": mutationID, "revision": revision})); err != nil {
		return Mutation{}, err
	}
	mutation.Status = "rejected"
	mutation.Error = removalError
	mutation.UpdatedAt = now
	return mutation, nil
}

// raiseRequestRevision makes a locked request a new version, and returns it.
func raiseRequestRevision(ctx context.Context, tx *sql.Tx, requestID string, now time.Time) (int64, error) {
	var revision int64
	err := queryRowContext(ctx, tx, `
		UPDATE @upstream_mutation_requests
		   SET revision = revision + 1,
		       updated_at = $1
		 WHERE id = $2
		RETURNING revision
	`, now, requestID).Scan(&revision)
	return revision, err
}

// writeRestore puts a mutation removed during review back into its locked
// pending request.
func writeRestore(ctx context.Context, tx *sql.Tx, requestID, requestStatus, mutationID string, actor reviewActor, now time.Time) (Mutation, error) {
	if requestStatus != "pending_review" {
		return Mutation{}, fmt.Errorf("cannot restore mutation to request with status %s", requestStatus)
	}
	mutation, err := mutationForUpdate(ctx, tx, requestID, mutationID)
	if err != nil {
		return Mutation{}, err
	}
	if mutation.Status != "rejected" || mutation.Error != removalError {
		return Mutation{}, fmt.Errorf("cannot restore mutation with status %s: only a mutation removed during review can be restored", mutation.Status)
	}
	if _, err := execContext(ctx, tx, `
		UPDATE @upstream_mutations
		   SET status = 'pending_review',
		       error = '',
		       updated_at = $1
		 WHERE id = $2
	`, now, mutationID); err != nil {
		return Mutation{}, err
	}
	revision, err := raiseRequestRevision(ctx, tx, requestID, now)
	if err != nil {
		return Mutation{}, err
	}
	if err := appendMutationEvent(ctx, tx, mutationID, "restored", actor.Type, actor.ID, actor.event(map[string]any{"request_id": requestID})); err != nil {
		return Mutation{}, err
	}
	if err := appendRequestEvent(ctx, tx, requestID, "mutation_restored", actor.Type, actor.ID, actor.event(map[string]any{"mutation_id": mutationID, "revision": revision})); err != nil {
		return Mutation{}, err
	}
	mutation.Status = "pending_review"
	mutation.Error = ""
	mutation.UpdatedAt = now
	return mutation, nil
}

// lockedMutationStatus is one of a request's mutations as the cancel path
// locked it.
type lockedMutationStatus struct{ id, status string }

// writeCancel cancels what still waits to run in a locked approved request.
func writeCancel(ctx context.Context, tx *sql.Tx, id, status string, locked []lockedMutationStatus, actor reviewActor, reason string, now time.Time) error {
	var waiting []string
	running := false
	for _, row := range locked {
		switch row.status {
		case "approved", "failed_retryable":
			waiting = append(waiting, row.id)
		case "executing":
			running = true
		}
	}
	if running {
		return &RequestStateError{RequestID: id, Status: status, Message: "a mutation in this request is running now and cannot be recalled; Undo it after it finishes"}
	}
	if len(waiting) == 0 {
		return &RequestStateError{RequestID: id, Status: status, Message: fmt.Sprintf("request %s has nothing waiting to run (status %s); a pending request is withdrawn or denied, not cancelled", id, status)}
	}
	reason = strings.TrimSpace(reason)
	if _, err := execContext(ctx, tx, `
		UPDATE @upstream_mutations SET status = 'cancelled', error = $2, updated_at = $3
		WHERE id = ANY($1)
	`, waiting, "cancelled by "+actor.ID+": "+reason, now); err != nil {
		return err
	}
	for _, mutationID := range waiting {
		if err := appendMutationEvent(ctx, tx, mutationID, "cancelled", actor.Type, actor.ID, actor.event(map[string]any{"request_id": id, "reason": reason})); err != nil {
			return err
		}
	}
	if err := appendRequestEvent(ctx, tx, id, "cancelled", actor.Type, actor.ID, actor.event(map[string]any{"cancelled_mutation_ids": waiting, "reason": reason})); err != nil {
		return err
	}
	// Cancelled when nothing in it ran, otherwise the outcome of the steps that did.
	requestError := "cancelled: " + reason
	return rollUpRequest(ctx, tx, id, status, &requestError, now)
}

// rollUpRequest sets a locked request to what its mutations make it, by the
// ladder every rollup uses (DeriveRequestStatus). A nil requestError keeps the
// request's own.
func rollUpRequest(ctx context.Context, tx *sql.Tx, id, status string, requestError *string, now time.Time) error {
	statusRows, err := queryContext(ctx, tx, `SELECT id, status FROM @upstream_mutations WHERE request_id = $1 ORDER BY request_index`, id)
	if err != nil {
		return err
	}
	var statuses []string
	byID := map[string]any{}
	for statusRows.Next() {
		var mutationID, mutationStatus string
		if err := statusRows.Scan(&mutationID, &mutationStatus); err != nil {
			statusRows.Close()
			return err
		}
		statuses = append(statuses, mutationStatus)
		byID[mutationID] = mutationStatus
	}
	statusRows.Close()
	if err := statusRows.Err(); err != nil {
		return err
	}
	result, _ := json.Marshal(map[string]any{"mutation_statuses": byID})
	_, err = execContext(ctx, tx, `
		UPDATE @upstream_mutation_requests
		   SET status = $2, result_json = COALESCE(result_json, '{}'::jsonb) || $3::jsonb, error = COALESCE($4, error), updated_at = $5
		 WHERE id = $1
	`, id, DeriveRequestStatus(statuses, status), string(result), requestError, now)
	return err
}

// lockSupersedePair locks a request and its replacement (each one's
// mutations, then its row) in ascending id order, before any other lock a
// supersede takes, so two supersedes naming the same pair in opposite
// directions, or a supersede beside an approval token's decision, never
// wait on each other in a cycle. A missing request is left to the caller.
func lockSupersedePair(ctx context.Context, tx *sql.Tx, id, supersededBy string) error {
	ids := normalizedList([]string{id, supersededBy})
	for _, rid := range ids {
		if err := lockRequestMutations(ctx, tx, rid); err != nil {
			return err
		}
		if _, err := execContext(ctx, tx, `SELECT id FROM @upstream_mutation_requests WHERE id = $1 FOR UPDATE`, rid); err != nil {
			return err
		}
	}
	return nil
}

// writeSupersede links a locked dead request to the request that replaced it.
func writeSupersede(ctx context.Context, tx *sql.Tx, id, status, supersededBy string, actor reviewActor, now time.Time) error {
	if !requestIsSupersedable(status) {
		return fmt.Errorf("request %s is %s; only a request that can no longer run can be superseded", id, status)
	}
	// A dangling pointer would be worse than no pointer, so the replacement has
	// to exist before the link is written.
	if _, err := requestStatusForUpdate(ctx, tx, supersededBy); err != nil {
		if errors.Is(err, ErrNotFound) {
			return fmt.Errorf("superseding request %s does not exist", supersededBy)
		}
		return err
	}
	if _, err := execContext(ctx, tx, `
		UPDATE @upstream_mutation_requests
		SET superseded_by_request_id = $2, revision = revision + 1, updated_at = $3
		WHERE id = $1
	`, id, supersededBy, now); err != nil {
		return err
	}
	return appendRequestEvent(ctx, tx, id, "superseded", actor.Type, actor.ID, actor.event(map[string]any{
		"superseded_by":   supersededBy,
		"status_at_close": status,
	}))
}
