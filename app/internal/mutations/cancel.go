package mutations

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/auth"
)

// Cancel stops an approved request whose remaining mutations have not been
// claimed yet: each still-waiting mutation ends cancelled and never runs. A
// reviewer can cancel any request (the review's Cancel); the token that
// proposed a request can cancel that request (the cancel_mutation tool), since
// cancelling only ever stops something. A trip plan whose dates moved is
// cancelled and proposed again.

const cancelMutationDescription = "Cancel an approved mutation request before it runs: every mutation in it that is still waiting (a scheduled step whose not_before has not come, or one not yet picked up) ends cancelled and never runs. Only the token that proposed the request can cancel it this way, and only while none of its mutations is running. Requires a reason. Use it when a scheduled plan no longer stands (a trip was cancelled or moved), then propose the new plan. A pending request is withdrawn with withdraw_mutation instead."

// CancelMutationInput is the cancel_mutation tool's input.
type CancelMutationInput struct {
	RequestID string `json:"request_id" jsonschema:"the approved request to cancel"`
	Reason    string `json:"reason" jsonschema:"required: why the request no longer stands; shown to Zach and kept in the audit log"`
}

// CancelInput is who cancels and why.
type CancelInput struct {
	Actor  string
	Reason string
	// ProposerTokenID and ProposerPrincipal, when set, limit the cancel to a
	// request that principal (or, when the request has none, that token)
	// proposed; both empty means a reviewer is cancelling.
	ProposerTokenID   string
	ProposerPrincipal string
}

type cancelStore interface {
	CancelRequest(ctx context.Context, id string, input CancelInput) (Request, error)
}

type assignPrincipalStore interface {
	AssignRequestPrincipal(ctx context.Context, id string, in AssignPrincipalInput, actor string) (Request, error)
}

// AssignRequestPrincipal binds, rebinds (force), or unbinds (clear) a
// request's requested_by_principal on a reviewer's authority, recording prior
// and new principal in the request event log.
func (s *PostgresStore) AssignRequestPrincipal(ctx context.Context, id string, in AssignPrincipalInput, actor string) (Request, error) {
	ctx, cancel := s.withTimeout(ctx)
	defer cancel()
	principal, err := validateAssignPrincipalInput(in)
	if err != nil {
		return Request{}, invalidProposalInput(err)
	}
	if err := s.EnsureTables(ctx); err != nil {
		return Request{}, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Request{}, err
	}
	defer func() { _ = tx.Rollback() }()
	var status, existing string
	err = queryRowContext(ctx, tx, `SELECT status, requested_by_principal FROM @upstream_mutation_requests WHERE id = $1 FOR UPDATE`, id).Scan(&status, &existing)
	if errors.Is(err, sql.ErrNoRows) {
		return Request{}, ErrNotFound
	}
	if err != nil {
		return Request{}, err
	}
	now := time.Now().UTC()
	if in.Clear {
		if existing != "" {
			if _, err := execContext(ctx, tx, `UPDATE @upstream_mutation_requests SET requested_by_principal = '', updated_at = $2 WHERE id = $1`, id, now); err != nil {
				return Request{}, err
			}
			if err := appendRequestEvent(ctx, tx, id, "principal_cleared", "human", actor, map[string]any{
				"previous_principal": existing,
			}); err != nil {
				return Request{}, err
			}
		}
	} else {
		if existing != "" && existing != principal && !in.Force {
			return Request{}, &RequestStateError{RequestID: id, Status: status, Message: fmt.Sprintf("request %s is already bound to %s (pass force: true to rebind)", id, existing)}
		}
		if existing != principal {
			if _, err := execContext(ctx, tx, `UPDATE @upstream_mutation_requests SET requested_by_principal = $2, updated_at = $3 WHERE id = $1`, id, principal, now); err != nil {
				return Request{}, err
			}
			eventType := "principal_assigned"
			if existing != "" {
				eventType = "principal_reassigned"
			}
			if err := appendRequestEvent(ctx, tx, id, eventType, "human", actor, map[string]any{
				"previous_principal":     existing,
				"requested_by_principal": principal,
			}); err != nil {
				return Request{}, err
			}
		}
	}
	if err := tx.Commit(); err != nil {
		return Request{}, err
	}
	return s.GetRequest(ctx, id, AllMutations)
}

// AssignRequestPrincipal binds, rebinds, or unbinds a request's principal (reviewer only).
func (s *Service) AssignRequestPrincipal(ctx context.Context, id string, in AssignPrincipalInput, actor string) (Request, error) {
	store, ok := s.store.(assignPrincipalStore)
	if !ok {
		return Request{}, errors.New("assigning a principal needs the Postgres store")
	}
	if strings.TrimSpace(id) == "" {
		return Request{}, invalidProposalInput(errors.New("request_id is required"))
	}
	request, err := store.AssignRequestPrincipal(ctx, strings.TrimSpace(id), in, actor)
	if errors.Is(err, ErrNotFound) {
		return Request{}, ErrNotFound
	}
	return request, err
}

func (s *PostgresStore) CancelRequest(ctx context.Context, id string, input CancelInput) (Request, error) {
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
	// Lock order, the same as the worker's claim, send-back and status
	// rollup (postgres.py): the request's mutations first, then the request.
	// The claim locks rows FOR UPDATE SKIP LOCKED: a row being claimed right
	// now is waited for here, then seen as executing (or sent back) and
	// refused.
	rows, err := queryContext(ctx, tx, `SELECT id, status FROM @upstream_mutations WHERE request_id = $1 ORDER BY request_index, id FOR UPDATE`, id)
	if err != nil {
		return Request{}, err
	}
	var locked []lockedMutationStatus
	for rows.Next() {
		var row lockedMutationStatus
		if err := rows.Scan(&row.id, &row.status); err != nil {
			rows.Close()
			return Request{}, err
		}
		locked = append(locked, row)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return Request{}, err
	}
	var status, tokenID, reqPrincipal string
	err = queryRowContext(ctx, tx, `SELECT status, requested_by_token_id, requested_by_principal FROM @upstream_mutation_requests WHERE id = $1 FOR UPDATE`, id).Scan(&status, &tokenID, &reqPrincipal)
	if errors.Is(err, sql.ErrNoRows) {
		return Request{}, ErrNotFound
	}
	if err != nil {
		return Request{}, err
	}
	isAgent := input.ProposerTokenID != "" || input.ProposerPrincipal != ""
	if isAgent {
		if reqPrincipal != "" {
			if input.ProposerPrincipal == "" || input.ProposerPrincipal != reqPrincipal {
				return Request{}, &RequestStateError{RequestID: id, Status: status, Message: fmt.Sprintf("only %s (or Zach) can cancel this request", reqPrincipal)}
			}
		} else if tokenID == "" || input.ProposerTokenID == "" || tokenID != input.ProposerTokenID {
			return Request{}, &RequestStateError{RequestID: id, Status: status, Message: "only the token that proposed this request (or Zach) can cancel it"}
		}
	}
	actor := humanActor(input.Actor)
	if isAgent {
		actor.Type = "agent"
	}
	if err := writeCancel(ctx, tx, id, status, locked, actor, input.Reason, time.Now().UTC()); err != nil {
		return Request{}, err
	}
	if err := tx.Commit(); err != nil {
		return Request{}, err
	}
	return s.GetRequest(ctx, id, AllMutations)
}

// CancelRequest cancels as a reviewer (actor) or, with proposerTokenID, as
// the token that proposed the request.
func (s *Service) CancelRequest(ctx context.Context, id string, input CancelInput) (Request, error) {
	store, ok := s.store.(cancelStore)
	if !ok {
		return Request{}, errors.New("cancelling needs the Postgres store")
	}
	if strings.TrimSpace(id) == "" {
		return Request{}, invalidProposalInput(errors.New("request_id is required"))
	}
	if strings.TrimSpace(input.Reason) == "" {
		return Request{}, invalidProposalInput(errors.New("reason is required: say why the request no longer stands"))
	}
	request, err := store.CancelRequest(ctx, strings.TrimSpace(id), input)
	if errors.Is(err, ErrNotFound) {
		return Request{}, invalidProposalInput(fmt.Errorf("no mutation request %s", id))
	}
	return request, err
}

// CancelMutation is the agent tool: only the proposing principal (or token,
// for requests without a principal) may cancel.
func (s *Service) CancelMutation(ctx context.Context, in CancelMutationInput) (WithdrawResponse, error) {
	principal, ok := auth.PrincipalFromContext(ctx)
	if !ok || (principal.TokenID == "" && principal.ParentPrincipal == "") {
		return WithdrawResponse{}, invalidProposalInput(errors.New("cancel_mutation needs an issued token: only the principal or token that proposed a request can cancel it"))
	}
	request, err := s.CancelRequest(ctx, in.RequestID, CancelInput{
		Actor:             requestActor(ctx),
		Reason:            in.Reason,
		ProposerTokenID:   principal.TokenID,
		ProposerPrincipal: principal.ParentPrincipal,
	})
	if err != nil {
		return WithdrawResponse{}, err
	}
	return WithdrawResponse{RequestID: request.ID, Status: request.Status, Revision: request.Revision, ReviewURL: s.requestURL(request.ID)}, nil
}

// canCancel reports whether the review should offer Cancel: something in the
// request still waits to run and nothing is running.
func canCancel(request Request) bool {
	if len(request.Mutations) == 0 || len(request.Mutations) < request.MutationCount {
		return false
	}
	waiting := false
	for _, mutation := range request.Mutations {
		switch mutation.Status {
		case "executing":
			return false
		case "approved", "failed_retryable":
			waiting = true
		}
	}
	return waiting
}
