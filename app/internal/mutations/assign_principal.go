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

// A request or approval token made before its bot had a verified principal
// carries none. A reviewer can bind it to one, rebind it, or unbind it, by
// exact id; every change is audited with the prior and new principal.

// AssignPrincipalInput is a reviewer's bind, rebind (force), or unbind (clear)
// of requested_by_principal on a request or approval token.
type AssignPrincipalInput struct {
	Principal string `json:"principal"`
	Force     bool   `json:"force"`
	Clear     bool   `json:"clear"`
}

func validateAssignPrincipalInput(in AssignPrincipalInput) (string, error) {
	principal := strings.TrimSpace(in.Principal)
	if in.Clear {
		if principal != "" {
			return "", errors.New("clear cannot be combined with a non-empty principal")
		}
		return "", nil
	}
	if !auth.ValidPrincipal(principal) {
		return "", fmt.Errorf("principal %q must be spelled workflow:<id> or bot:<id>", principal)
	}
	return principal, nil
}

// AssignApprovalTokenPrincipal binds, rebinds (force), or unbinds (clear) an
// approval token's requested_by_principal on a reviewer's authority, recording
// the prior and new principal in the audit log.
func (s *PostgresStore) AssignApprovalTokenPrincipal(ctx context.Context, id string, in AssignPrincipalInput, actor string, now time.Time) (ApprovalToken, error) {
	principal, err := validateAssignPrincipalInput(in)
	if err != nil {
		return ApprovalToken{}, badApprovalInput("%s", err.Error())
	}
	return s.decideApprovalToken(ctx, id, func(tx *sql.Tx, token ApprovalToken) error {
		prev := token.RequestedByPrincipal
		if in.Clear {
			if prev == "" {
				return nil
			}
			if _, err := execContext(ctx, tx, `
				UPDATE @mutation_approval_tokens SET requested_by_principal = '', updated_at = $2 WHERE id = $1`,
				id, now); err != nil {
				return err
			}
			return recordApprovalTokenAttemptTx(ctx, tx, id, "principal_cleared", fmt.Sprintf("cleared %s by %s", prev, actor), now)
		}
		if prev != "" && prev != principal && !in.Force {
			return approvalTokenConflict("approval token %s is already bound to %s (pass force: true to rebind)", id, prev)
		}
		if prev == principal {
			return nil
		}
		if _, err := execContext(ctx, tx, `
			UPDATE @mutation_approval_tokens SET requested_by_principal = $2, updated_at = $3 WHERE id = $1`,
			id, principal, now); err != nil {
			return err
		}
		outcome, detail := "principal_assigned", fmt.Sprintf("bound to %s by %s", principal, actor)
		if prev != "" {
			outcome, detail = "principal_reassigned", fmt.Sprintf("rebound %s -> %s by %s", prev, principal, actor)
		}
		return recordApprovalTokenAttemptTx(ctx, tx, id, outcome, detail, now)
	})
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
	return store.AssignRequestPrincipal(ctx, strings.TrimSpace(id), in, actor)
}
