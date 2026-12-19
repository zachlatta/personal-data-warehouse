package mutations

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/auth"
)

const (
	OnePasswordProvider               = "onepassword"
	OnePasswordGetCredentialOperation = "onepassword.get_credential"
)

var (
	// ErrOnePasswordStillPending is returned when the human reviewer has not
	// approved the credential request yet.
	ErrOnePasswordStillPending = errors.New("credential request is still pending approval")
	// ErrOnePasswordNotApproved is returned when the request was denied,
	// withdrawn, superseded, or otherwise not in the approved state.
	ErrOnePasswordNotApproved = errors.New("credential request was not approved")
	// ErrOnePasswordAlreadyConsumed is returned when a one-time approved
	// credential has already been retrieved.
	ErrOnePasswordAlreadyConsumed = errors.New("credential has already been retrieved (one-time use); submit a new request if needed")
	// ErrOnePasswordInFlight is returned when another retrieval for the same
	// request is already in progress.
	ErrOnePasswordInFlight = errors.New("credential retrieval is already in progress")
	// ErrOnePasswordApprovalExpired is returned when the short-lived approval
	// window has elapsed before the agent retrieved the credential.
	ErrOnePasswordApprovalExpired = errors.New("credential approval expired; submit a new request")
	// ErrOnePasswordCallerMismatch is returned when a different token or client
	// attempts to retrieve a credential approved for another requester.
	ErrOnePasswordCallerMismatch = errors.New("credential request belongs to a different requester")
)

// OnePasswordCredentialProposal is verified non-secret item metadata supplied
// by the onepassword package after live validation against 1Password.
type OnePasswordCredentialProposal struct {
	Connection string
	VaultID    string
	VaultTitle string
	ItemID     string
	ItemTitle  string
	Category   string
	Websites   []string
	TargetURL  string
	Reason     string
}

// ClaimedOnePasswordCredential is the atomically claimed approval needed to
// perform one live secret fetch from 1Password.
type ClaimedOnePasswordCredential struct {
	RequestID  string
	MutationID string
	Connection string
	VaultID    string
	VaultTitle string
	ItemID     string
	ItemTitle  string
	ApprovedBy string
	ApprovedAt time.Time
}

// OnePasswordApprovalStore is the optional Postgres-backed atomic approval
// lifecycle for 1Password credential retrieval.
type OnePasswordApprovalStore interface {
	ClaimOnePasswordCredential(ctx context.Context, requestID, callerTokenID, callerClientName string, ttl time.Duration, now time.Time) (ClaimedOnePasswordCredential, error)
	CompleteOnePasswordCredential(ctx context.Context, requestID, mutationID, actor, vaultID, itemID string, now time.Time) error
	ReleaseOnePasswordCredential(ctx context.Context, requestID, mutationID, reason string, now time.Time) error
}

// ProposeOnePasswordCredential creates a human-reviewed mutation request for
// retrieving one verified 1Password item. No secret is ever stored in the
// request or mutation rows; approval triggers push notifications and review
// surfaces identically to other mutations.
func (s *Service) ProposeOnePasswordCredential(ctx context.Context, p OnePasswordCredentialProposal) (ProposalResponse, error) {
	if s == nil || s.store == nil {
		return ProposalResponse{}, errors.New("mutation store is not configured")
	}
	if strings.TrimSpace(p.Connection) == "" || strings.TrimSpace(p.VaultID) == "" || strings.TrimSpace(p.ItemID) == "" {
		return ProposalResponse{}, &proposalInputError{err: errors.New("connection, vault_id, and item_id are required")}
	}
	reason := strings.TrimSpace(p.Reason)
	if reason == "" {
		return ProposalResponse{}, &proposalInputError{err: errors.New("reason is required when requesting a 1Password credential")}
	}
	itemTitle := strings.TrimSpace(p.ItemTitle)
	if itemTitle == "" {
		itemTitle = p.ItemID
	}
	vaultTitle := strings.TrimSpace(p.VaultTitle)
	if vaultTitle == "" {
		vaultTitle = p.VaultID
	}
	raw := map[string]any{
		"connection":  p.Connection,
		"vault_id":    p.VaultID,
		"vault_title": vaultTitle,
		"item_id":     p.ItemID,
		"item_title":  itemTitle,
		"category":    strings.TrimSpace(p.Category),
		"websites":    p.Websites,
		"target_url":  strings.TrimSpace(p.TargetURL),
		"reason":      reason,
	}
	title := fmt.Sprintf("1Password login: %s", itemTitle)
	requestedBy := strings.TrimSpace(auth.ClientNameFromContext(ctx))
	if requestedBy == "" {
		requestedBy = defaultRequestedBy
	}
	var tokenID, principal string
	if pAuth, ok := auth.PrincipalFromContext(ctx); ok {
		tokenID = pAuth.TokenID
		principal = pAuth.ParentPrincipal
	}
	request, err := s.store.CreateRequest(ctx, CreateRequestInput{
		Title:                title,
		Reason:               reason,
		RequestedBy:          requestedBy,
		RequestedByTokenID:   tokenID,
		RequestedByPrincipal: principal,
		Mutations: []MutationInput{{
			Type:    OnePasswordGetCredentialOperation,
			Account: p.Connection,
			Title:   title,
			Reason:  reason,
			Raw:     raw,
		}},
	})
	if err != nil {
		return ProposalResponse{}, err
	}
	if request.Status == "pending_review" && s.cfg.RequestCreated != nil {
		s.cfg.RequestCreated(ctx, request)
	}
	mutationIDs := make([]string, 0, len(request.Mutations))
	for _, m := range request.Mutations {
		mutationIDs = append(mutationIDs, m.ID)
	}
	return ProposalResponse{
		RequestID:   request.ID,
		MutationIDs: mutationIDs,
		ApprovalURL: s.ReviewURL(request.ID),
		Status:      request.Status,
		Revision:    request.Revision,
	}, nil
}

// ReviewURL returns the human review URL for a mutation request.
func (s *Service) ReviewURL(requestID string) string {
	return s.requestURL(requestID)
}

// ClaimOnePasswordCredential atomically verifies human approval, caller
// binding, and short-lived TTL, transitioning the request from approved to
// executing so at most one retrieval can proceed.
func (s *Service) ClaimOnePasswordCredential(ctx context.Context, requestID string, ttl time.Duration) (ClaimedOnePasswordCredential, error) {
	if s == nil || s.store == nil {
		return ClaimedOnePasswordCredential{}, errors.New("mutation store is not configured")
	}
	opStore, ok := s.store.(OnePasswordApprovalStore)
	if !ok {
		return ClaimedOnePasswordCredential{}, errors.New("1Password credential approval requires the Postgres mutation store")
	}
	callerClient := strings.TrimSpace(auth.ClientNameFromContext(ctx))
	if callerClient == "" {
		callerClient = defaultRequestedBy
	}
	var callerTokenID string
	if pAuth, ok := auth.PrincipalFromContext(ctx); ok {
		callerTokenID = pAuth.TokenID
	}
	return opStore.ClaimOnePasswordCredential(ctx, strings.TrimSpace(requestID), callerTokenID, callerClient, ttl, s.now().UTC())
}

// CompleteOnePasswordCredential marks a claimed credential retrieval as
// succeeded with a strictly non-secret audit receipt.
func (s *Service) CompleteOnePasswordCredential(ctx context.Context, claimed ClaimedOnePasswordCredential) error {
	if s == nil || s.store == nil {
		return errors.New("mutation store is not configured")
	}
	opStore, ok := s.store.(OnePasswordApprovalStore)
	if !ok {
		return errors.New("1Password credential approval requires the Postgres mutation store")
	}
	actor := strings.TrimSpace(auth.ClientNameFromContext(ctx))
	if actor == "" {
		actor = defaultRequestedBy
	}
	return opStore.CompleteOnePasswordCredential(ctx, claimed.RequestID, claimed.MutationID, actor, claimed.VaultID, claimed.ItemID, s.now().UTC())
}

// ReleaseOnePasswordCredential returns an in-flight retrieval to approved
// after a transient 1Password fetch error so the caller can retry within the
// remaining TTL.
func (s *Service) ReleaseOnePasswordCredential(ctx context.Context, claimed ClaimedOnePasswordCredential, reason string) error {
	if s == nil || s.store == nil {
		return nil
	}
	opStore, ok := s.store.(OnePasswordApprovalStore)
	if !ok {
		return nil
	}
	return opStore.ReleaseOnePasswordCredential(ctx, claimed.RequestID, claimed.MutationID, reason, s.now().UTC())
}

func onePasswordPayloadAndPreview(m MutationInput) (map[string]any, map[string]any, error) {
	raw := m.Raw
	if raw == nil {
		return nil, nil, errors.New("onepassword.get_credential requires verified metadata")
	}
	connection := strings.TrimSpace(stringFromAny(raw["connection"]))
	vaultID := strings.TrimSpace(stringFromAny(raw["vault_id"]))
	vaultTitle := strings.TrimSpace(stringFromAny(raw["vault_title"]))
	itemID := strings.TrimSpace(stringFromAny(raw["item_id"]))
	itemTitle := strings.TrimSpace(stringFromAny(raw["item_title"]))
	category := strings.TrimSpace(stringFromAny(raw["category"]))
	targetURL := strings.TrimSpace(stringFromAny(raw["target_url"]))
	reason := strings.TrimSpace(stringFromAny(raw["reason"]))
	if connection == "" || vaultID == "" || itemID == "" {
		return nil, nil, errors.New("onepassword.get_credential requires connection, vault_id, and item_id")
	}
	websites := onePasswordStringSlice(raw["websites"])
	payload := map[string]any{
		"connection":  connection,
		"vault_id":    vaultID,
		"vault_title": vaultTitle,
		"item_id":     itemID,
		"item_title":  itemTitle,
		"category":    category,
		"websites":    websites,
		"target_url":  targetURL,
		"reason":      reason,
	}
	preview := map[string]any{
		"onepassword_credential": map[string]any{
			"connection":  connection,
			"vault_id":    vaultID,
			"vault_title": vaultTitle,
			"item_id":     itemID,
			"item_title":  itemTitle,
			"category":    category,
			"websites":    websites,
			"target_url":  targetURL,
			"reason":      reason,
			"delivery":    "One-time retrieval within 10 minutes of approval; secrets are never stored in PDW or logged.",
		},
	}
	return payload, preview, nil
}

func onePasswordStringSlice(v any) []string {
	switch list := v.(type) {
	case []string:
		out := make([]string, 0, len(list))
		for _, item := range list {
			if s := strings.TrimSpace(item); s != "" {
				out = append(out, s)
			}
		}
		return out
	case []any:
		out := make([]string, 0, len(list))
		for _, item := range list {
			if s := strings.TrimSpace(stringFromAny(item)); s != "" {
				out = append(out, s)
			}
		}
		return out
	default:
		return nil
	}
}

func (s *PostgresStore) ClaimOnePasswordCredential(
	ctx context.Context,
	requestID, callerTokenID, callerClientName string,
	ttl time.Duration,
	now time.Time,
) (ClaimedOnePasswordCredential, error) {
	if err := s.EnsureTables(ctx); err != nil {
		return ClaimedOnePasswordCredential{}, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return ClaimedOnePasswordCredential{}, err
	}
	defer func() { _ = tx.Rollback() }()

	var (
		reqStatus          string
		requestedBy        string
		requestedByTokenID string
		approvedBy         string
		approvedAt         time.Time
	)
	err = queryRowContext(ctx, tx, `
		SELECT status, requested_by, requested_by_token_id, approved_by, approved_at
		FROM @upstream_mutation_requests
		WHERE id = $1
		FOR UPDATE
	`, requestID).Scan(&reqStatus, &requestedBy, &requestedByTokenID, &approvedBy, &approvedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return ClaimedOnePasswordCredential{}, ErrNotFound
	}
	if err != nil {
		return ClaimedOnePasswordCredential{}, err
	}

	var (
		mutationID string
		provider   string
		operation  string
		mutStatus  string
		payloadRaw []byte
	)
	err = queryRowContext(ctx, tx, `
		SELECT id, provider, operation, status, payload_json
		FROM @upstream_mutations
		WHERE request_id = $1 AND operation = $2
		ORDER BY request_index ASC
		LIMIT 1
		FOR UPDATE
	`, requestID, OnePasswordGetCredentialOperation).Scan(&mutationID, &provider, &operation, &mutStatus, &payloadRaw)
	if errors.Is(err, sql.ErrNoRows) {
		return ClaimedOnePasswordCredential{}, ErrNotFound
	}
	if err != nil {
		return ClaimedOnePasswordCredential{}, err
	}
	if provider != OnePasswordProvider || operation != OnePasswordGetCredentialOperation {
		return ClaimedOnePasswordCredential{}, ErrNotFound
	}

	// Caller binding: token ID must always match (both empty for master-secret
	// callers, so an issued token can never claim a master-secret request by
	// sending the same client name), and master-secret callers must also match
	// the original client name.
	if callerTokenID != requestedByTokenID {
		return ClaimedOnePasswordCredential{}, ErrOnePasswordCallerMismatch
	}
	if requestedByTokenID == "" && requestedBy != "" && callerClientName != requestedBy {
		return ClaimedOnePasswordCredential{}, ErrOnePasswordCallerMismatch
	}

	switch reqStatus {
	case "pending_review":
		return ClaimedOnePasswordCredential{}, ErrOnePasswordStillPending
	case "succeeded":
		return ClaimedOnePasswordCredential{}, ErrOnePasswordAlreadyConsumed
	case "executing":
		return ClaimedOnePasswordCredential{}, ErrOnePasswordInFlight
	case "approved":
		// Proceed to human-approval and TTL verification below.
	default:
		return ClaimedOnePasswordCredential{}, fmt.Errorf("%w (status: %s)", ErrOnePasswordNotApproved, reqStatus)
	}
	if mutStatus != "approved" {
		if mutStatus == "succeeded" {
			return ClaimedOnePasswordCredential{}, ErrOnePasswordAlreadyConsumed
		}
		if mutStatus == "executing" {
			return ClaimedOnePasswordCredential{}, ErrOnePasswordInFlight
		}
		return ClaimedOnePasswordCredential{}, fmt.Errorf("%w (mutation status: %s)", ErrOnePasswordNotApproved, mutStatus)
	}

	// Defense-in-depth: 1Password credential requests require explicit human
	// approval, never policy auto-approval.
	if strings.TrimSpace(approvedBy) == "" || strings.HasPrefix(approvedBy, PolicyActorPrefix) {
		return ClaimedOnePasswordCredential{}, ErrOnePasswordNotApproved
	}

	if ttl > 0 && (approvedAt.IsZero() || approvedAt.Unix() <= 0 || now.Sub(approvedAt) > ttl) {
		expiredMsg := fmt.Sprintf("approval expired after %s; submit a new request", ttl.Round(time.Second))
		if _, err := execContext(ctx, tx, `
			UPDATE @upstream_mutations
			SET status = 'failed_terminal', error = $2, updated_at = $3
			WHERE id = $1
		`, mutationID, expiredMsg, now); err != nil {
			return ClaimedOnePasswordCredential{}, err
		}
		if _, err := execContext(ctx, tx, `
			UPDATE @upstream_mutation_requests
			SET status = 'failed_terminal', error = $2, updated_at = $3
			WHERE id = $1
		`, requestID, expiredMsg, now); err != nil {
			return ClaimedOnePasswordCredential{}, err
		}
		_ = appendRequestEvent(ctx, tx, requestID, "approval_expired", "system", "onepassword", map[string]any{"error": expiredMsg})
		_ = appendMutationEvent(ctx, tx, mutationID, "approval_expired", "system", "onepassword", map[string]any{"error": expiredMsg})
		if err := tx.Commit(); err != nil {
			return ClaimedOnePasswordCredential{}, err
		}
		return ClaimedOnePasswordCredential{}, ErrOnePasswordApprovalExpired
	}

	var payload map[string]any
	if err := json.Unmarshal(payloadRaw, &payload); err != nil {
		return ClaimedOnePasswordCredential{}, fmt.Errorf("invalid 1Password mutation payload: %w", err)
	}
	claimedBy := "agent:" + callerClientName
	if _, err := execContext(ctx, tx, `
		UPDATE @upstream_mutations
		SET status = 'executing', claimed_by = $2, claimed_at = $3, attempt_count = attempt_count + 1, updated_at = $3
		WHERE id = $1
	`, mutationID, claimedBy, now); err != nil {
		return ClaimedOnePasswordCredential{}, err
	}
	if _, err := execContext(ctx, tx, `
		UPDATE @upstream_mutation_requests
		SET status = 'executing', updated_at = $2
		WHERE id = $1
	`, requestID, now); err != nil {
		return ClaimedOnePasswordCredential{}, err
	}
	if err := tx.Commit(); err != nil {
		return ClaimedOnePasswordCredential{}, err
	}
	return ClaimedOnePasswordCredential{
		RequestID:  requestID,
		MutationID: mutationID,
		Connection: stringFromAny(payload["connection"]),
		VaultID:    stringFromAny(payload["vault_id"]),
		VaultTitle: stringFromAny(payload["vault_title"]),
		ItemID:     stringFromAny(payload["item_id"]),
		ItemTitle:  stringFromAny(payload["item_title"]),
		ApprovedBy: approvedBy,
		ApprovedAt: approvedAt,
	}, nil
}

func (s *PostgresStore) CompleteOnePasswordCredential(
	ctx context.Context,
	requestID, mutationID, actor, vaultID, itemID string,
	now time.Time,
) error {
	if err := s.EnsureTables(ctx); err != nil {
		return err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	// Strictly non-secret audit receipt: never store passwords, OTP codes,
	// notes, or field values in Postgres.
	receipt := map[string]any{
		"retrieved_at": now.UTC().Format(time.RFC3339),
		"retrieved_by": actor,
		"vault_id":     vaultID,
		"item_id":      itemID,
	}
	receiptJSON, err := json.Marshal(receipt)
	if err != nil {
		return err
	}
	if _, err := execContext(ctx, tx, `
		UPDATE @upstream_mutations
		SET status = 'succeeded', result_json = $2::jsonb, error = '', executed_at = $3, updated_at = $3
		WHERE id = $1
	`, mutationID, string(receiptJSON), now); err != nil {
		return err
	}
	if _, err := execContext(ctx, tx, `
		UPDATE @upstream_mutation_requests
		SET status = 'succeeded', result_json = $2::jsonb, error = '', executed_at = $3, updated_at = $3
		WHERE id = $1
	`, requestID, string(receiptJSON), now); err != nil {
		return err
	}
	_ = appendRequestEvent(ctx, tx, requestID, "credential_retrieved", "agent", actor, receipt)
	_ = appendMutationEvent(ctx, tx, mutationID, "credential_retrieved", "agent", actor, receipt)
	return tx.Commit()
}

func (s *PostgresStore) ReleaseOnePasswordCredential(
	ctx context.Context,
	requestID, mutationID, reason string,
	now time.Time,
) error {
	if err := s.EnsureTables(ctx); err != nil {
		return err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := execContext(ctx, tx, `
		UPDATE @upstream_mutations
		SET status = 'approved', error = $2, updated_at = $3
		WHERE id = $1 AND status = 'executing'
	`, mutationID, reason, now); err != nil {
		return err
	}
	if _, err := execContext(ctx, tx, `
		UPDATE @upstream_mutation_requests
		SET status = 'approved', error = $2, updated_at = $3
		WHERE id = $1 AND status = 'executing'
	`, requestID, reason, now); err != nil {
		return err
	}
	_ = appendRequestEvent(ctx, tx, requestID, "credential_fetch_failed", "system", "onepassword", map[string]any{"error": reason})
	_ = appendMutationEvent(ctx, tx, mutationID, "credential_fetch_failed", "system", "onepassword", map[string]any{"error": reason})
	return tx.Commit()
}
