package mutations

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/auth"
	"github.com/zachlatta/personal-data-warehouse/app/internal/warehouse"
)

// The approval token tables. The secrets table is private (never granted to
// the query role); the token, use and attempt tables are ops, app-only. The
// Python ensure path (ensure_mutation_approval_token_tables in postgres.py)
// declares the same DDL; tests/test_mutation_approval_tokens.py holds them
// equal.
var approvalTokenSchemaStatements = []string{
	`CREATE TABLE IF NOT EXISTS @mutation_approval_token_secrets (
		token_id text PRIMARY KEY,
		claim_secret_sha256 text NOT NULL DEFAULT '',
		token_sha256 text NOT NULL DEFAULT '',
		updated_at timestamptz NOT NULL DEFAULT now()
	)`,
	`CREATE TABLE IF NOT EXISTS @mutation_approval_tokens (
		id text PRIMARY KEY,
		status text NOT NULL,
		requested_by_client text NOT NULL DEFAULT '',
		requested_by_token_id text NOT NULL DEFAULT '',
		requested_by_principal text NOT NULL DEFAULT '',
		reason text NOT NULL DEFAULT '',
		requested_scope text NOT NULL,
		requested_spec_json jsonb NOT NULL DEFAULT '{}'::jsonb,
		requested_actions_json jsonb NOT NULL DEFAULT '[]'::jsonb,
		requested_ttl_seconds bigint NOT NULL,
		request_expires_at timestamptz NOT NULL,
		granted_scope text NOT NULL DEFAULT '',
		granted_spec_json jsonb NOT NULL DEFAULT '{}'::jsonb,
		granted_actions_json jsonb NOT NULL DEFAULT '[]'::jsonb,
		granted_ttl_seconds bigint NOT NULL DEFAULT 0,
		confirmed_high_risk boolean NOT NULL DEFAULT false,
		decided_at timestamptz NOT NULL DEFAULT '1970-01-01 00:00:00+00'::timestamptz,
		decided_by text NOT NULL DEFAULT '',
		decided_via text NOT NULL DEFAULT '',
		decision_note text NOT NULL DEFAULT '',
		expires_at timestamptz NOT NULL DEFAULT '1970-01-01 00:00:00+00'::timestamptz,
		claimed_at timestamptz NOT NULL DEFAULT '1970-01-01 00:00:00+00'::timestamptz,
		token_prefix text NOT NULL DEFAULT '',
		revoked_at timestamptz NOT NULL DEFAULT '1970-01-01 00:00:00+00'::timestamptz,
		revoked_by text NOT NULL DEFAULT '',
		revoke_reason text NOT NULL DEFAULT '',
		withdrawn_at timestamptz NOT NULL DEFAULT '1970-01-01 00:00:00+00'::timestamptz,
		withdrawn_by text NOT NULL DEFAULT '',
		withdraw_reason text NOT NULL DEFAULT '',
		replaces_token_id text NOT NULL DEFAULT '',
		superseded_by_token_id text NOT NULL DEFAULT '',
		use_count bigint NOT NULL DEFAULT 0,
		approvals_used bigint NOT NULL DEFAULT 0,
		mutations_used bigint NOT NULL DEFAULT 0,
		last_used_at timestamptz NOT NULL DEFAULT '1970-01-01 00:00:00+00'::timestamptz,
		created_at timestamptz NOT NULL DEFAULT now(),
		updated_at timestamptz NOT NULL DEFAULT now()
	)`,
	`ALTER TABLE @mutation_approval_tokens ADD COLUMN IF NOT EXISTS withdrawn_at timestamptz NOT NULL DEFAULT '1970-01-01 00:00:00+00'::timestamptz`,
	`ALTER TABLE @mutation_approval_tokens ADD COLUMN IF NOT EXISTS withdrawn_by text NOT NULL DEFAULT ''`,
	`ALTER TABLE @mutation_approval_tokens ADD COLUMN IF NOT EXISTS withdraw_reason text NOT NULL DEFAULT ''`,
	`ALTER TABLE @mutation_approval_tokens ADD COLUMN IF NOT EXISTS replaces_token_id text NOT NULL DEFAULT ''`,
	`ALTER TABLE @mutation_approval_tokens ADD COLUMN IF NOT EXISTS superseded_by_token_id text NOT NULL DEFAULT ''`,
	`CREATE INDEX IF NOT EXISTS mutation_approval_tokens_status_idx ON @mutation_approval_tokens (status, created_at DESC)`,
	`CREATE TABLE IF NOT EXISTS @mutation_approval_token_uses (
		id text PRIMARY KEY,
		token_id text NOT NULL,
		request_id text NOT NULL DEFAULT '',
		mutation_id text NOT NULL DEFAULT '',
		action text NOT NULL,
		allowed boolean NOT NULL,
		refusal_reason text NOT NULL DEFAULT '',
		client_name text NOT NULL DEFAULT '',
		mutation_count integer NOT NULL DEFAULT 0,
		created_at timestamptz NOT NULL DEFAULT now()
	)`,
	`CREATE INDEX IF NOT EXISTS mutation_approval_token_uses_token_idx ON @mutation_approval_token_uses (token_id, created_at DESC)`,
	`CREATE INDEX IF NOT EXISTS mutation_approval_token_uses_request_idx ON @mutation_approval_token_uses (request_id, created_at DESC) WHERE request_id <> ''`,
	`CREATE TABLE IF NOT EXISTS @mutation_approval_token_inline_attempts (
		id text PRIMARY KEY,
		token_id text NOT NULL,
		outcome text NOT NULL,
		detail text NOT NULL DEFAULT '',
		created_at timestamptz NOT NULL DEFAULT now()
	)`,
	`CREATE INDEX IF NOT EXISTS mutation_approval_token_inline_attempts_token_idx ON @mutation_approval_token_inline_attempts (token_id, created_at DESC)`,
	`CREATE TABLE IF NOT EXISTS @automatic_text_blocks (
		recipient text NOT NULL,
		principal text NOT NULL DEFAULT '',
		stop_message_at timestamptz NOT NULL DEFAULT '1970-01-01 00:00:00+00'::timestamptz,
		stop_message_text text NOT NULL DEFAULT '',
		cleared_at timestamptz NOT NULL DEFAULT '1970-01-01 00:00:00+00'::timestamptz,
		cleared_by text NOT NULL DEFAULT '',
		updated_at timestamptz NOT NULL DEFAULT now(),
		PRIMARY KEY (recipient, principal)
	)`,
}

// approvalTokenSecretsSchemaCreateStatement creates the private schema the
// secrets live in, named by the catalog.
var approvalTokenSecretsSchemaCreateStatement = "CREATE SCHEMA IF NOT EXISTS " +
	warehouse.QuoteIdent(warehouse.SchemaOf("mutation_approval_token_secrets"))

const approvalTokenColumns = `id, status, requested_by_client, requested_by_token_id, requested_by_principal, reason,
	requested_spec_json, requested_actions_json, requested_ttl_seconds, request_expires_at,
	granted_spec_json, granted_actions_json, granted_ttl_seconds, confirmed_high_risk,
	decided_at, decided_by, decided_via, decision_note, expires_at, claimed_at, token_prefix,
	revoked_at, revoked_by, revoke_reason, withdrawn_at, withdrawn_by, withdraw_reason,
	replaces_token_id, superseded_by_token_id, use_count, approvals_used, mutations_used, last_used_at,
	created_at, updated_at`

func scanApprovalToken(row scanner) (ApprovalToken, error) {
	var t ApprovalToken
	var reqSpec, reqActions, grantSpec, grantActions []byte
	var reqTTL, grantTTL int64
	err := row.Scan(&t.ID, &t.Status, &t.RequestedByClient, &t.RequestedByTokenID, &t.RequestedByPrincipal, &t.Reason,
		&reqSpec, &reqActions, &reqTTL, &t.RequestExpiresAt,
		&grantSpec, &grantActions, &grantTTL, &t.ConfirmedHighRisk,
		&t.DecidedAt, &t.DecidedBy, &t.DecidedVia, &t.DecisionNote, &t.ExpiresAt, &t.ClaimedAt, &t.TokenPrefix,
		&t.RevokedAt, &t.RevokedBy, &t.RevokeReason, &t.WithdrawnAt, &t.WithdrawnBy, &t.WithdrawReason,
		&t.ReplacesTokenID, &t.SupersededByTokenID, &t.UseCount, &t.ApprovalsUsed, &t.MutationsUsed, &t.LastUsedAt,
		&t.CreatedAt, &t.UpdatedAt)
	if err != nil {
		return t, err
	}
	// An unreadable grant reaches nothing: the zero spec has no scope.
	t.RequestedSpec = decodeApprovalSpec(reqSpec)
	_ = json.Unmarshal(reqActions, &t.RequestedActions)
	t.GrantedSpec = decodeApprovalSpec(grantSpec)
	_ = json.Unmarshal(grantActions, &t.GrantedActions)
	t.RequestedTTL = time.Duration(reqTTL) * time.Second
	t.GrantedTTL = time.Duration(grantTTL) * time.Second
	return t, nil
}

func mustJSON(v any) string {
	data, err := json.Marshal(v)
	if err != nil {
		return "null"
	}
	return string(data)
}

// lockApprovalToken takes the token's advisory lock: every writer of a
// token row, and the workers' claim-time revocation check, take it.
func lockApprovalToken(ctx context.Context, tx *sql.Tx, tokenID string) error {
	_, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, ApprovalTokenLockPrefix+tokenID)
	return err
}

func approvalTokenForUpdate(ctx context.Context, tx *sql.Tx, id string) (ApprovalToken, error) {
	t, err := scanApprovalToken(queryRowContext(ctx, tx, `SELECT `+approvalTokenColumns+` FROM @mutation_approval_tokens WHERE id = $1 FOR UPDATE`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return t, ErrApprovalTokenNotFound
	}
	return t, err
}

// ErrApprovalTokenNotFound is an id naming no token.
var ErrApprovalTokenNotFound = errors.New("approval token not found")

// newApprovalTokenRow is what an agent's request stores.
type newApprovalTokenRow struct {
	Client, TokenID, Principal, Reason string
	IsRoot                             bool
	ReplacesTokenID, ReplacesReason    string
	Spec                               ApprovalTokenSpec
	Actions                            []string
	TTL                                time.Duration
}

func (s *PostgresStore) beginApprovalTx(ctx context.Context) (*sql.Tx, error) {
	if err := s.EnsureTables(ctx); err != nil {
		return nil, err
	}
	return s.db.BeginTx(ctx, nil)
}

// requestTargetOf reads the mutations of a request, with their payloads.
func requestTargetOf(ctx context.Context, q sqlQueryer, requestID string) (requestTarget, error) {
	rows, err := queryContext(ctx, q, `
		SELECT request.id, mutation.operation, mutation.provider, mutation.payload_json::text
		FROM @upstream_mutation_requests AS request
		LEFT JOIN @upstream_mutations AS mutation ON mutation.request_id = request.id
		WHERE request.id = $1
		ORDER BY mutation.request_index, mutation.id`, requestID)
	if err != nil {
		return requestTarget{}, err
	}
	defer rows.Close()
	var t requestTarget
	for rows.Next() {
		var id string
		var op, provider, payload sql.NullString
		if err := rows.Scan(&id, &op, &provider, &payload); err != nil {
			return requestTarget{}, err
		}
		t.Exists = true
		if op.Valid {
			t.Mutations = append(t.Mutations, targetMutation{Operation: op.String, Provider: provider.String, Payload: decodeJSONMap([]byte(payload.String))})
		}
	}
	return t, rows.Err()
}

// sqlReader both queries and reads one row: *sql.DB and *sql.Tx.
type sqlReader interface {
	sqlQueryer
	sqlQueryRower
}

// accessTokenParents maps issued access token ids to the issuer that minted
// them (private.app_access_tokens.parent_token_id), for exclude_self. A
// database without the access token table (a store opened only for
// mutations) has no issuers.
func accessTokenParents(ctx context.Context, q sqlReader, ids []string) (map[string]string, error) {
	out := map[string]string{}
	ids = normalizedList(ids)
	if len(ids) == 0 {
		return out, nil
	}
	var present bool
	if err := queryRowContext(ctx, q, `SELECT to_regclass($1) IS NOT NULL`, warehouse.SQLRelation("app_access_tokens")).Scan(&present); err != nil {
		return nil, err
	}
	if !present {
		return out, nil
	}
	rows, err := queryContext(ctx, q, `SELECT id, parent_token_id FROM @app_access_tokens WHERE id = ANY($1)`, ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var id, parent string
		if err := rows.Scan(&id, &parent); err != nil {
			return nil, err
		}
		out[id] = parent
	}
	return out, rows.Err()
}

// withIssuerChain fills in the issuers exclude_self compares: the token's
// requester's and each request's proposer's.
func withIssuerChain(ctx context.Context, q sqlReader, token ApprovalToken, facts map[string]requestFacts) (ApprovalToken, error) {
	if !token.GrantedSpec.ExcludeSelf {
		return token, nil
	}
	ids := []string{token.RequestedByTokenID}
	for _, f := range facts {
		ids = append(ids, f.RequestedByTokenID)
	}
	parents, err := accessTokenParents(ctx, q, ids)
	if err != nil {
		return token, err
	}
	token.RequesterParentTokenID = parents[token.RequestedByTokenID]
	for id, f := range facts {
		f.ProposerParentTokenID = parents[f.RequestedByTokenID]
		facts[id] = f
	}
	return token, nil
}

// CreateApprovalTokenRequest stores a pending request and returns it with
// its claim secret (pdwac_<id>_<secret>), which is shown once.
func (s *PostgresStore) CreateApprovalTokenRequest(ctx context.Context, in newApprovalTokenRow, now time.Time) (ApprovalToken, string, error) {
	ctx, cancel := s.withTimeout(ctx)
	defer cancel()
	if in.Spec.ExcludeSelf && in.TokenID == "" {
		return ApprovalToken{}, "", badApprovalInput("exclude_self needs an issued agent token: a request made with the master secret has no requester to exclude; ask with your agent token, or name proposer_token_ids or proposer_principals instead")
	}
	if slices.Contains(in.Actions, ApprovalActionAutoApprove) && in.TokenID == "" {
		return ApprovalToken{}, "", badApprovalInput("auto_approve needs an issued agent token: it approves the proposals of the token that asked for it, and the master secret is no such token; ask with your agent token")
	}
	if in.Spec.Scope == ApprovalScopeRequest {
		if err := s.EnsureTables(ctx); err != nil {
			return ApprovalToken{}, "", err
		}
		target, err := requestTargetOf(ctx, s.db, in.Spec.RequestID)
		if err != nil {
			return ApprovalToken{}, "", err
		}
		if !target.Exists {
			return ApprovalToken{}, "", badApprovalInput("no mutation request %s", in.Spec.RequestID)
		}
		for _, m := range target.Mutations {
			if m.tier() == DelegationForbidden {
				return ApprovalToken{}, "", badApprovalInput("request %s contains %s, which is never delegable to an approval token", in.Spec.RequestID, m.Operation)
			}
		}
	}
	replacesID, replacesReason, err := validateApprovalTokenReplacement(in.ReplacesTokenID, in.ReplacesReason)
	if err != nil {
		return ApprovalToken{}, "", err
	}
	id, err := newApprovalTokenID()
	if err != nil {
		return ApprovalToken{}, "", err
	}
	secret, err := newApprovalSecret()
	if err != nil {
		return ApprovalToken{}, "", err
	}
	tx, err := s.beginApprovalTx(ctx)
	if err != nil {
		return ApprovalToken{}, "", err
	}
	defer func() { _ = tx.Rollback() }()
	// Take the per-requester ask lock first, then (if replacing) lock and close
	// the old token before counting pending asks so replacing one of 5 pending
	// requests succeeds without hitting the pending cap.
	if err := lockApprovalTokenAskRate(ctx, tx, in); err != nil {
		return ApprovalToken{}, "", err
	}
	if replacesID != "" {
		owner := ApprovalTokenOwner{TokenID: in.TokenID, Principal: in.Principal, Root: in.IsRoot}
		if err := applyApprovalTokenReplacement(ctx, tx, id, replacesID, replacesReason, in.Client, owner, now); err != nil {
			return ApprovalToken{}, "", err
		}
	}
	if err := checkApprovalTokenAskRateLocked(ctx, tx, in, now); err != nil {
		return ApprovalToken{}, "", err
	}
	if _, err := execContext(ctx, tx, `
		INSERT INTO @mutation_approval_tokens (id, status, requested_by_client, requested_by_token_id, requested_by_principal, reason,
			requested_scope, requested_spec_json, requested_actions_json, requested_ttl_seconds, request_expires_at, replaces_token_id, created_at, updated_at)
		VALUES ($1, 'pending', $2, $3, $4, $5, $6, $7::jsonb, $8::jsonb, $9, $10, $11, $12, $12)`,
		id, in.Client, in.TokenID, in.Principal, in.Reason, in.Spec.Scope, encodeApprovalSpec(in.Spec), mustJSON(in.Actions),
		int64(in.TTL/time.Second), now.Add(approvalTokenRequestWindow), replacesID, now); err != nil {
		return ApprovalToken{}, "", err
	}
	if _, err := execContext(ctx, tx, `
		INSERT INTO @mutation_approval_token_secrets (token_id, claim_secret_sha256, updated_at) VALUES ($1, $2, $3)`,
		id, hashApprovalSecret(secret), now); err != nil {
		return ApprovalToken{}, "", err
	}
	token, err := approvalTokenForUpdate(ctx, tx, id)
	if err != nil {
		return ApprovalToken{}, "", err
	}
	if err := tx.Commit(); err != nil {
		return ApprovalToken{}, "", err
	}
	return token, ApprovalClaimPrefix + id + "_" + secret, nil
}

// Ask rate limits, per requester: its token id, or its client name for the
// master secret.
const (
	approvalTokenMaxPendingAsks = 5
	approvalTokenMaxHourlyAsks  = 20
	approvalTokenAskLockPrefix  = "pdw_approval_token_ask:"
)

func approvalTokenAskRateKey(in newApprovalTokenRow) (column, key, extraFilter string) {
	switch {
	case in.Principal != "":
		return "requested_by_principal", in.Principal, ""
	case in.TokenID != "":
		return "requested_by_token_id", in.TokenID, " AND requested_by_principal = ''"
	default:
		return "requested_by_client", in.Client, " AND requested_by_token_id = '' AND requested_by_principal = ''"
	}
}

// lockApprovalTokenAskRate serializes a requester's pending/hourly count with
// the insert that follows it.
func lockApprovalTokenAskRate(ctx context.Context, tx *sql.Tx, in newApprovalTokenRow) error {
	column, key, _ := approvalTokenAskRateKey(in)
	_, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, approvalTokenAskLockPrefix+column+":"+key)
	return err
}

// checkApprovalTokenAskRateLocked refuses (429) a requester already holding
// approvalTokenMaxPendingAsks undecided requests, or that asked
// approvalTokenMaxHourlyAsks times in the last hour. Caller holds
// lockApprovalTokenAskRate.
func checkApprovalTokenAskRateLocked(ctx context.Context, tx *sql.Tx, in newApprovalTokenRow, now time.Time) error {
	column, key, extraFilter := approvalTokenAskRateKey(in)
	var pending, hourly int
	if err := queryRowContext(ctx, tx, `
		SELECT count(*) FILTER (WHERE status = 'pending' AND request_expires_at > $2),
		       count(*) FILTER (WHERE created_at > $3)
		FROM @mutation_approval_tokens WHERE `+column+` = $1`+extraFilter, key, now, now.Add(-time.Hour)).Scan(&pending, &hourly); err != nil {
		return err
	}
	switch {
	case pending >= approvalTokenMaxPendingAsks:
		return &ApprovalTokenInputError{Status: http.StatusTooManyRequests, Message: fmt.Sprintf("you already have %d approval token requests waiting for Zach; wait for a decision (or withdraw one) before asking again", pending)}
	case hourly >= approvalTokenMaxHourlyAsks:
		return &ApprovalTokenInputError{Status: http.StatusTooManyRequests, Message: fmt.Sprintf("at most %d approval token requests an hour; try again later", approvalTokenMaxHourlyAsks)}
	}
	return nil
}

func recordApprovalTokenAttemptTx(ctx context.Context, tx *sql.Tx, tokenID, outcome, detail string, now time.Time) error {
	id, err := randomID("ata")
	if err != nil {
		return err
	}
	_, err = execContext(ctx, tx, `
		INSERT INTO @mutation_approval_token_inline_attempts (id, token_id, outcome, detail, created_at) VALUES ($1, $2, $3, $4, $5)`,
		id, tokenID, outcome, detail, now)
	return err
}

func checkApprovalTokenOwnership(token ApprovalToken, owner ApprovalTokenOwner, verb string) error {
	if owner.owns(token) {
		return nil
	}
	if token.RequestedByPrincipal != "" {
		return &ApprovalTokenInputError{Status: http.StatusForbidden, Message: fmt.Sprintf("only %s, which asked for this approval token, can %s it", token.RequestedByPrincipal, verb)}
	}
	if token.RequestedByTokenID != "" {
		return &ApprovalTokenInputError{Status: http.StatusForbidden, Message: fmt.Sprintf("only the token that asked for this approval token can %s it", verb)}
	}
	return &ApprovalTokenInputError{Status: http.StatusForbidden, Message: fmt.Sprintf("only the master secret, which asked for this approval token, can %s it", verb)}
}

func approvalTokenWithdrawRefusal(token ApprovalToken, status, verb string) error {
	switch status {
	case ApprovalTokenWithdrawn:
		if token.SupersededByTokenID != "" {
			return approvalTokenConflict("approval token request %s is already withdrawn and replaced by %s", token.ID, token.SupersededByTokenID)
		}
		return approvalTokenConflict("approval token request %s is already withdrawn", token.ID)
	case ApprovalTokenApproved:
		return approvalTokenConflict("approval token request %s was already approved by Zach and cannot be %s; claim and revoke it (or have a reviewer revoke it) if it is no longer needed", token.ID, verb)
	case ApprovalTokenActive:
		return approvalTokenConflict("approval token %s was already approved and claimed and cannot be %s; revoke it instead", token.ID, verb)
	case ApprovalTokenDenied:
		return approvalTokenConflict("approval token request %s was denied by Zach and stays as the record of that decision, so it cannot be %s", token.ID, verb)
	case ApprovalTokenRevoked:
		return approvalTokenConflict("approval token %s was revoked and cannot be %s", token.ID, verb)
	case ApprovalTokenRequestExpired:
		return approvalTokenConflict("approval token request %s already expired before Zach decided it", token.ID)
	case ApprovalTokenExpired:
		return approvalTokenConflict("approval token %s already expired", token.ID)
	default:
		return approvalTokenConflict("approval token request %s is %s; only a pending request can be %s", token.ID, status, verb)
	}
}

func withdrawPendingApprovalTokenTx(ctx context.Context, tx *sql.Tx, token ApprovalToken, actor, reason, replacedBy string, now time.Time) error {
	if actor == "" {
		actor = "agent"
	}
	if _, err := execContext(ctx, tx, `
		UPDATE @mutation_approval_tokens
		   SET status = $1,
		       withdrawn_at = $2,
		       withdrawn_by = $3,
		       withdraw_reason = $4,
		       superseded_by_token_id = CASE WHEN $5 <> '' THEN $5 ELSE superseded_by_token_id END,
		       updated_at = $2
		 WHERE id = $6`,
		ApprovalTokenWithdrawn, now, actor, reason, replacedBy, token.ID); err != nil {
		return err
	}
	if _, err := execContext(ctx, tx, `UPDATE @mutation_approval_token_secrets SET claim_secret_sha256 = '', updated_at = $2 WHERE token_id = $1`, token.ID, now); err != nil {
		return err
	}
	detail := "withdrawn by " + actor + ": " + reason
	if replacedBy != "" {
		detail += " (replaced by " + replacedBy + ")"
	}
	return recordApprovalTokenAttemptTx(ctx, tx, token.ID, ApprovalTokenWithdrawn, detail, now)
}

func applyApprovalTokenReplacement(ctx context.Context, tx *sql.Tx, newID, oldID, reason, actor string, owner ApprovalTokenOwner, now time.Time) error {
	if oldID == newID {
		return badApprovalInput("an approval token request cannot replace itself")
	}
	if err := lockApprovalToken(ctx, tx, oldID); err != nil {
		return err
	}
	old, err := approvalTokenForUpdate(ctx, tx, oldID)
	if errors.Is(err, ErrApprovalTokenNotFound) {
		return badApprovalInput("replaces_token_id %s does not exist", oldID)
	}
	if err != nil {
		return err
	}
	if err := checkApprovalTokenOwnership(old, owner, "replace"); err != nil {
		return err
	}
	status := old.EffectiveStatus(now)
	switch status {
	case ApprovalTokenPending:
		return withdrawPendingApprovalTokenTx(ctx, tx, old, actor, reason, newID, now)
	case ApprovalTokenDenied, ApprovalTokenRequestExpired, ApprovalTokenWithdrawn, ApprovalTokenRevoked, ApprovalTokenExpired:
		if old.SupersededByTokenID != "" {
			return approvalTokenConflict("approval token request %s is already replaced by %s; replace that one instead", old.ID, old.SupersededByTokenID)
		}
		if _, err := execContext(ctx, tx, `
			UPDATE @mutation_approval_tokens
			   SET superseded_by_token_id = $2, updated_at = $3
			 WHERE id = $1`, old.ID, newID, now); err != nil {
			return err
		}
		if actor == "" {
			actor = "agent"
		}
		detail := fmt.Sprintf("superseded by %s (by %s, was %s): %s", newID, actor, status, reason)
		return recordApprovalTokenAttemptTx(ctx, tx, old.ID, "superseded", detail, now)
	default:
		return approvalTokenWithdrawRefusal(old, status, "replaced")
	}
}

// WithdrawApprovalToken takes a pending approval token request back on the
// requester's behalf, clearing its claim secret and recording the withdrawal
// in the audit log. Optionally links it to a live replacement request.
func (s *PostgresStore) WithdrawApprovalToken(ctx context.Context, id string, in ApprovalTokenWithdrawInput, owner ApprovalTokenOwner, now time.Time) (ApprovalToken, error) {
	ctx, cancel := s.withTimeout(ctx)
	defer cancel()
	id = strings.TrimSpace(id)
	in, err := validateApprovalTokenWithdraw(id, in)
	if err != nil {
		return ApprovalToken{}, err
	}
	tx, err := s.beginApprovalTx(ctx)
	if err != nil {
		return ApprovalToken{}, err
	}
	defer func() { _ = tx.Rollback() }()

	// Lock in id order whenever two token rows are touched so concurrent
	// withdrawals or approvals never deadlock.
	lockIDs := []string{id}
	if in.ReplacedByTokenID != "" {
		lockIDs = append(lockIDs, in.ReplacedByTokenID)
		slices.Sort(lockIDs)
	}
	locked := make(map[string]ApprovalToken, len(lockIDs))
	for _, lockID := range lockIDs {
		if err := lockApprovalToken(ctx, tx, lockID); err != nil {
			return ApprovalToken{}, err
		}
		t, err := approvalTokenForUpdate(ctx, tx, lockID)
		if err != nil {
			if errors.Is(err, ErrApprovalTokenNotFound) && lockID == in.ReplacedByTokenID {
				return ApprovalToken{}, badApprovalInput("replacement approval token request %s does not exist", lockID)
			}
			return ApprovalToken{}, err
		}
		locked[lockID] = t
	}
	token := locked[id]
	if err := checkApprovalTokenOwnership(token, owner, "withdraw"); err != nil {
		return ApprovalToken{}, err
	}
	if status := token.EffectiveStatus(now); status != ApprovalTokenPending {
		return ApprovalToken{}, approvalTokenWithdrawRefusal(token, status, "withdrawn")
	}
	if in.ReplacedByTokenID != "" {
		replacement := locked[in.ReplacedByTokenID]
		if err := checkApprovalTokenOwnership(replacement, owner, "link as a replacement"); err != nil {
			return ApprovalToken{}, err
		}
		switch replStatus := replacement.EffectiveStatus(now); replStatus {
		case ApprovalTokenPending, ApprovalTokenApproved, ApprovalTokenActive:
		default:
			return ApprovalToken{}, approvalTokenConflict("replacement approval token request %s is %s, so it cannot stand in for anything", replacement.ID, replStatus)
		}
	}
	if err := withdrawPendingApprovalTokenTx(ctx, tx, token, in.Actor, in.Reason, in.ReplacedByTokenID, now); err != nil {
		return ApprovalToken{}, err
	}
	if in.ReplacedByTokenID != "" {
		if _, err := execContext(ctx, tx, `
			UPDATE @mutation_approval_tokens
			   SET replaces_token_id = $1, updated_at = $2
			 WHERE id = $3 AND replaces_token_id = ''`, token.ID, now, in.ReplacedByTokenID); err != nil {
			return ApprovalToken{}, err
		}
	}
	updated, err := approvalTokenForUpdate(ctx, tx, id)
	if err != nil {
		return ApprovalToken{}, err
	}
	return updated, tx.Commit()
}

// GetApprovalToken reads one token.
func (s *PostgresStore) GetApprovalToken(ctx context.Context, id string) (ApprovalToken, error) {
	ctx, cancel := s.withTimeout(ctx)
	defer cancel()
	if err := s.EnsureTables(ctx); err != nil {
		return ApprovalToken{}, err
	}
	t, err := scanApprovalToken(queryRowContext(ctx, s.db, `SELECT `+approvalTokenColumns+` FROM @mutation_approval_tokens WHERE id = $1`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return t, ErrApprovalTokenNotFound
	}
	return t, err
}

// ListApprovalTokens lists tokens newest first, optionally by stored status.
func (s *PostgresStore) ListApprovalTokens(ctx context.Context, statuses []string, limit int) ([]ApprovalToken, error) {
	ctx, cancel := s.withTimeout(ctx)
	defer cancel()
	if err := s.EnsureTables(ctx); err != nil {
		return nil, err
	}
	rows, err := queryContext(ctx, s.db, `SELECT `+approvalTokenColumns+` FROM @mutation_approval_tokens
		WHERE cardinality($1::text[]) = 0 OR status = ANY($1)
		ORDER BY created_at DESC, id DESC LIMIT $2`, nonNilStrings(statuses), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ApprovalToken
	for rows.Next() {
		t, err := scanApprovalToken(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

// ApprovalTokenUse is one row of ops.mutation_approval_token_uses.
type ApprovalTokenUse struct {
	ID            string    `json:"id"`
	TokenID       string    `json:"token_id"`
	RequestID     string    `json:"request_id"`
	MutationID    string    `json:"mutation_id"`
	Action        string    `json:"action"`
	Allowed       bool      `json:"allowed"`
	RefusalReason string    `json:"refusal_reason"`
	ClientName    string    `json:"client_name"`
	MutationCount int       `json:"mutation_count"`
	CreatedAt     time.Time `json:"created_at"`
}

// ApprovalTokenUses lists a token's newest attempts.
func (s *PostgresStore) ApprovalTokenUses(ctx context.Context, tokenID string, limit int) ([]ApprovalTokenUse, error) {
	ctx, cancel := s.withTimeout(ctx)
	defer cancel()
	rows, err := queryContext(ctx, s.db, `
		SELECT id, token_id, request_id, mutation_id, action, allowed, refusal_reason, client_name, mutation_count, created_at
		FROM @mutation_approval_token_uses WHERE token_id = $1 ORDER BY created_at DESC, id DESC LIMIT $2`, tokenID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []ApprovalTokenUse{}
	for rows.Next() {
		var u ApprovalTokenUse
		if err := rows.Scan(&u.ID, &u.TokenID, &u.RequestID, &u.MutationID, &u.Action, &u.Allowed, &u.RefusalReason, &u.ClientName, &u.MutationCount, &u.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, u)
	}
	return out, rows.Err()
}

// CountUnclaimedApprovedRequestsForToken counts the requests this token
// approved that no worker has claimed yet: exactly what revoking it now
// sends back to review.
func (s *PostgresStore) CountUnclaimedApprovedRequestsForToken(ctx context.Context, tokenID string) (int, error) {
	ctx, cancel := s.withTimeout(ctx)
	defer cancel()
	if err := s.EnsureTables(ctx); err != nil {
		return 0, err
	}
	var n int
	err := queryRowContext(ctx, s.db, `SELECT count(*) FROM @upstream_mutation_requests WHERE status = 'approved' AND approved_by = $1`,
		ApprovalTokenActorPrefix+tokenID).Scan(&n)
	return n, err
}

// ApprovalTokenOwner is who may read, withdraw or replace a token request:
// the verified principal (bot:<id> / workflow:<id>) that asked, or for a
// request without one, the issued token (or OAuth grant) that asked, or the
// master secret for a request it made.
type ApprovalTokenOwner struct {
	TokenID   string
	Principal string
	Root      bool
}

// owns reports whether owner asked for token: a recorded principal must match
// exactly (so short-lived per-turn child tokens of the same bot share
// ownership while other bots never do); otherwise a recorded requester token
// must match with no principal; a request the master secret made is readable
// only by the master secret. A self-declared client name never decides it.
func (o ApprovalTokenOwner) owns(token ApprovalToken) bool {
	if token.RequestedByPrincipal != "" {
		return o.Principal != "" && o.Principal == token.RequestedByPrincipal
	}
	if token.RequestedByTokenID != "" {
		return o.Principal == "" && o.TokenID != "" && o.TokenID == token.RequestedByTokenID
	}
	return o.Root
}

// ApprovalTokenIDsWithPrefix lists up to two ids of owner's token requests
// starting with prefix (lower-case base32, already validated by the
// caller), so a lookup can tell a unique prefix from an ambiguous one. Only
// owner's requests are ever matched, so a prefix says nothing about anyone
// else's.
func (s *PostgresStore) ApprovalTokenIDsWithPrefix(ctx context.Context, prefix string, owner ApprovalTokenOwner) ([]string, error) {
	ctx, cancel := s.withTimeout(ctx)
	defer cancel()
	if err := s.EnsureTables(ctx); err != nil {
		return nil, err
	}
	if owner.Principal == "" && owner.TokenID == "" && !owner.Root {
		return nil, nil
	}
	rows, err := queryContext(ctx, s.db, `
		SELECT id FROM @mutation_approval_tokens
		WHERE starts_with(id, $1)
		  AND ((requested_by_principal <> '' AND requested_by_principal = $2)
		    OR (requested_by_principal = '' AND requested_by_token_id <> '' AND requested_by_token_id = $3 AND $2 = '')
		    OR (requested_by_principal = '' AND requested_by_token_id = '' AND $4))
		ORDER BY id LIMIT 2`, prefix, owner.Principal, owner.TokenID, owner.Root)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, rows.Err()
}

// ApprovalTokenTargetOperation is one operation of the request a
// request-scoped token names, with its delegation tier, so the review can
// show (and require opting in to) what approving the token would reach.
type ApprovalTokenTargetOperation struct {
	Operation string         `json:"operation"`
	Provider  string         `json:"provider"`
	Tier      DelegationTier `json:"tier"`
	// Reason says why a standard operation is explicit opt-in here: one of
	// its mutations mails, shares or deletes (DelegationReasonForMutation).
	Reason string `json:"reason,omitempty"`
}

// ApprovalTokenTarget reads the operations of a request a token names.
// exists is false when the request does not exist.
func (s *PostgresStore) ApprovalTokenTarget(ctx context.Context, requestID string) ([]ApprovalTokenTargetOperation, bool, error) {
	ctx, cancel := s.withTimeout(ctx)
	defer cancel()
	if err := s.EnsureTables(ctx); err != nil {
		return nil, false, err
	}
	target, err := requestTargetOf(ctx, s.db, requestID)
	if err != nil {
		return nil, false, err
	}
	return approvalTokenTargetOperations(target), target.Exists, nil
}

// approvalTokenTargetOperations is one entry per operation of a target, at
// the most guarded tier any of its mutations reaches.
func approvalTokenTargetOperations(target requestTarget) []ApprovalTokenTargetOperation {
	rank := map[DelegationTier]int{DelegationStandard: 0, DelegationExplicitOptIn: 1, DelegationForbidden: 2}
	byOp := map[string]int{}
	out := []ApprovalTokenTargetOperation{}
	for _, m := range target.Mutations {
		entry := ApprovalTokenTargetOperation{Operation: m.Operation, Provider: m.Provider, Tier: m.tier(), Reason: DelegationReasonForMutation(m.Operation, m.Payload)}
		i, seen := byOp[m.Operation]
		if !seen {
			byOp[m.Operation] = len(out)
			out = append(out, entry)
			continue
		}
		if rank[entry.Tier] > rank[out[i].Tier] {
			out[i] = entry
		}
	}
	slices.SortFunc(out, func(a, b ApprovalTokenTargetOperation) int { return strings.Compare(a.Operation, b.Operation) })
	return out
}

// ApprovalTargetNames names the contacts behind the phone numbers and email
// addresses specs are limited to, for Zach's review: value -> names. It is
// one indexed read of the contact points and best-effort: a value with no
// card, or a failed read, just has no name.
func (s *PostgresStore) ApprovalTargetNames(ctx context.Context, specs ...ApprovalTokenSpec) map[string][]string {
	phones, emails := constraintValuesByFormat(specs...)
	out := map[string][]string{}
	if len(phones)+len(emails) == 0 {
		return out
	}
	values := map[string][]string{} // point_type:normalized_value -> values
	var keys []string
	add := func(pointType, normalized, value string) {
		key := pointType + ":" + normalized
		values[key] = append(values[key], value)
		keys = append(keys, normalized)
	}
	for _, phone := range phones {
		add("phone", warehouse.ContactPhoneKey(phone), phone)
	}
	for _, email := range emails {
		add("email", email, email)
	}
	ctx, cancel := s.withTimeout(ctx)
	defer cancel()
	rows, err := queryContext(ctx, s.db, `
		SELECT DISTINCT point_type, normalized_value, display_name
		FROM @clean_contact_points
		WHERE point_type IN ('phone', 'email') AND normalized_value = ANY($1) AND COALESCE(display_name, '') <> ''
		ORDER BY display_name`, keys)
	if err != nil {
		return out
	}
	defer rows.Close()
	for rows.Next() {
		var pointType, normalized, name string
		if err := rows.Scan(&pointType, &normalized, &name); err != nil {
			break
		}
		for _, value := range values[pointType+":"+normalized] {
			if len(out[value]) < 3 {
				out[value] = append(out[value], name)
			}
		}
	}
	return out
}

// approvalTokenInlineSecretRefused is the attempts-table outcome of a wrong
// PDW_SECRET_TOKEN typed into the inline approval frame.
const approvalTokenInlineSecretRefused = "inline_secret_refused"

// CountInlineSecretFailures counts wrong secrets typed into a token
// request's inline frame; at approvalTokenInlineSecretMaxFailures the frame
// stops accepting the secret for that request.
func (s *PostgresStore) CountInlineSecretFailures(ctx context.Context, tokenID string) (int, error) {
	ctx, cancel := s.withTimeout(ctx)
	defer cancel()
	if err := s.EnsureTables(ctx); err != nil {
		return 0, err
	}
	var n int
	err := queryRowContext(ctx, s.db, `SELECT count(*) FROM @mutation_approval_token_inline_attempts WHERE token_id = $1 AND outcome = $2`,
		tokenID, approvalTokenInlineSecretRefused).Scan(&n)
	return n, err
}

// The inline secret limits: per token request, and across every request in
// the last hour, so 15 wrong guesses anywhere lock every frame's secret
// form (the PDW review is unaffected).
const (
	approvalTokenInlineGlobalMaxFailures = 15
	approvalTokenInlineGlobalWindow      = time.Hour
	approvalTokenInlineSecretLock        = "pdw_approval_token_inline_secret"
)

// InlineSecretCheck is one checked secret: whether it matched, and the
// failure counts it was judged against (after recording it).
type InlineSecretCheck struct {
	// Compared is false when a lockout refused the secret unread.
	Compared       bool
	Matched        bool
	Locked         bool
	GlobalLocked   bool
	TokenFailures  int
	GlobalFailures int
}

// CountGlobalInlineSecretFailures counts wrong secrets typed into any
// inline frame in the last hour.
func (s *PostgresStore) CountGlobalInlineSecretFailures(ctx context.Context, now time.Time) (int, error) {
	ctx, cancel := s.withTimeout(ctx)
	defer cancel()
	if err := s.EnsureTables(ctx); err != nil {
		return 0, err
	}
	return countGlobalInlineSecretFailures(ctx, s.db, now)
}

func countGlobalInlineSecretFailures(ctx context.Context, q sqlQueryRower, now time.Time) (int, error) {
	var n int
	err := queryRowContext(ctx, q, `SELECT count(*) FROM @mutation_approval_token_inline_attempts WHERE outcome = $1 AND created_at > $2 AND created_at <= $3`,
		approvalTokenInlineSecretRefused, now.Add(-approvalTokenInlineGlobalWindow), now).Scan(&n)
	return n, err
}

// CheckInlineSecret judges one secret typed into a token request's frame
// under a single global advisory lock: the per-request and global lockouts
// are read, match runs only when neither applies, and the outcome
// (inline_secret_refused or locked; an accepted secret is recorded by
// RecordApprovalTokenAttempt once its decision lands) commits before the
// lock is released. So any number of concurrent guesses compares at most
// approvalTokenInlineSecretMaxFailures times per request and
// approvalTokenInlineGlobalMaxFailures times an hour overall.
func (s *PostgresStore) CheckInlineSecret(ctx context.Context, tokenID, detail string, match func() bool, now time.Time) (InlineSecretCheck, error) {
	ctx, cancel := s.withTimeout(ctx)
	defer cancel()
	tx, err := s.beginApprovalTx(ctx)
	if err != nil {
		return InlineSecretCheck{}, err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, approvalTokenInlineSecretLock); err != nil {
		return InlineSecretCheck{}, err
	}
	var check InlineSecretCheck
	if err := queryRowContext(ctx, tx, `SELECT count(*) FROM @mutation_approval_token_inline_attempts WHERE token_id = $1 AND outcome = $2`,
		tokenID, approvalTokenInlineSecretRefused).Scan(&check.TokenFailures); err != nil {
		return InlineSecretCheck{}, err
	}
	if check.GlobalFailures, err = countGlobalInlineSecretFailures(ctx, tx, now); err != nil {
		return InlineSecretCheck{}, err
	}
	record := func(outcome string) error {
		id, err := randomID("ata")
		if err != nil {
			return err
		}
		_, err = execContext(ctx, tx, `
			INSERT INTO @mutation_approval_token_inline_attempts (id, token_id, outcome, detail, created_at) VALUES ($1, $2, $3, $4, $5)`,
			id, tokenID, outcome, detail, now)
		return err
	}
	check.Locked = check.TokenFailures >= approvalTokenInlineSecretMaxFailures
	check.GlobalLocked = check.GlobalFailures >= approvalTokenInlineGlobalMaxFailures
	switch {
	case check.Locked || check.GlobalLocked:
		if err := record("locked"); err != nil {
			return InlineSecretCheck{}, err
		}
	case match():
		check.Compared, check.Matched = true, true
	default:
		check.Compared = true
		if err := record(approvalTokenInlineSecretRefused); err != nil {
			return InlineSecretCheck{}, err
		}
		check.TokenFailures++
		check.GlobalFailures++
		check.Locked = check.TokenFailures >= approvalTokenInlineSecretMaxFailures
		check.GlobalLocked = check.GlobalFailures >= approvalTokenInlineGlobalMaxFailures
	}
	return check, tx.Commit()
}

// decideApprovalToken runs fn on the locked token (advisory lock, then the
// row FOR UPDATE) and commits.
func (s *PostgresStore) decideApprovalToken(ctx context.Context, id string, fn func(*sql.Tx, ApprovalToken) error) (ApprovalToken, error) {
	ctx, cancel := s.withTimeout(ctx)
	defer cancel()
	tx, err := s.beginApprovalTx(ctx)
	if err != nil {
		return ApprovalToken{}, err
	}
	defer func() { _ = tx.Rollback() }()
	if err := lockApprovalToken(ctx, tx, id); err != nil {
		return ApprovalToken{}, err
	}
	token, err := approvalTokenForUpdate(ctx, tx, id)
	if err != nil {
		return ApprovalToken{}, err
	}
	if err := fn(tx, token); err != nil {
		return ApprovalToken{}, err
	}
	token, err = approvalTokenForUpdate(ctx, tx, id)
	if err != nil {
		return ApprovalToken{}, err
	}
	return token, tx.Commit()
}

func approvalTokenConflict(format string, args ...any) error {
	return &ApprovalTokenInputError{Status: http.StatusConflict, Message: fmt.Sprintf(format, args...)}
}

// ApproveApprovalToken grants a pending request, narrowed by in.
func (s *PostgresStore) ApproveApprovalToken(ctx context.Context, id string, in ApprovalTokenDecisionInput, decidedBy string, now time.Time) (ApprovalToken, error) {
	return s.decideApprovalToken(ctx, id, func(tx *sql.Tx, token ApprovalToken) error {
		if status := token.EffectiveStatus(now); status != ApprovalTokenPending {
			return approvalTokenConflict("approval token request %s is %s, not pending", id, status)
		}
		spec, actions, ttl, confirmed, err := narrowApprovalGrant(token, in, func(requestID string) (requestTarget, error) {
			return requestTargetOf(ctx, tx, requestID)
		})
		if err != nil {
			return err
		}
		via := strings.TrimSpace(in.DecidedVia)
		if via == "" {
			via = "api"
		}
		_, err = execContext(ctx, tx, `
			UPDATE @mutation_approval_tokens
			   SET status = 'approved', granted_scope = $2, granted_spec_json = $3::jsonb, granted_actions_json = $4::jsonb,
			       granted_ttl_seconds = $5, confirmed_high_risk = $6, decided_at = $7, decided_by = $8, decided_via = $9,
			       decision_note = $10, expires_at = $11, updated_at = $7
			 WHERE id = $1`,
			id, spec.Scope, encodeApprovalSpec(spec), mustJSON(actions), int64(ttl/time.Second), confirmed, now, decidedBy, via,
			strings.TrimSpace(in.Note), now.Add(ttl))
		return err
	})
}

// DenyApprovalToken refuses a pending request.
func (s *PostgresStore) DenyApprovalToken(ctx context.Context, id, decidedBy, via, note string, now time.Time) (ApprovalToken, error) {
	return s.decideApprovalToken(ctx, id, func(tx *sql.Tx, token ApprovalToken) error {
		if status := token.EffectiveStatus(now); status != ApprovalTokenPending && status != ApprovalTokenRequestExpired {
			return approvalTokenConflict("approval token request %s is %s, not pending", id, status)
		}
		if via == "" {
			via = "api"
		}
		if _, err := execContext(ctx, tx, `
			UPDATE @mutation_approval_tokens SET status = 'denied', decided_at = $2, decided_by = $3, decided_via = $4, decision_note = $5, updated_at = $2
			 WHERE id = $1`, id, now, decidedBy, via, note); err != nil {
			return err
		}
		_, err := execContext(ctx, tx, `UPDATE @mutation_approval_token_secrets SET claim_secret_sha256 = '', updated_at = $2 WHERE token_id = $1`, id, now)
		return err
	})
}

// RevokeApprovalToken ends a token at once, whatever its status. A worker
// that has not yet claimed what it approved sends that request back to
// review.
func (s *PostgresStore) RevokeApprovalToken(ctx context.Context, id, by, reason string, now time.Time) (ApprovalToken, error) {
	return s.decideApprovalToken(ctx, id, func(tx *sql.Tx, token ApprovalToken) error {
		if isSet(token.RevokedAt) {
			return approvalTokenConflict("approval token %s was already revoked", id)
		}
		if token.EffectiveStatus(now) == ApprovalTokenWithdrawn {
			return approvalTokenConflict("approval token request %s was withdrawn", id)
		}
		if _, err := execContext(ctx, tx, `
			UPDATE @mutation_approval_tokens SET status = 'revoked', revoked_at = $2, revoked_by = $3, revoke_reason = $4, updated_at = $2
			 WHERE id = $1`, id, now, by, reason); err != nil {
			return err
		}
		_, err := execContext(ctx, tx, `UPDATE @mutation_approval_token_secrets SET claim_secret_sha256 = '', updated_at = $2 WHERE token_id = $1`, id, now)
		return err
	})
}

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

// ApprovalTokenClaimer is who claims: the authenticated requester.
type ApprovalTokenClaimer struct {
	TokenID   string
	Principal string
	IsRoot    bool
}

// ClaimApprovalToken exchanges the claim secret for the approval token, once.
// A pending request answers ApprovalTokenPendingError (202).
func (s *PostgresStore) ClaimApprovalToken(ctx context.Context, id, claimSecret string, claimer ApprovalTokenClaimer, now time.Time) (ApprovalToken, string, error) {
	var raw string
	token, err := s.decideApprovalToken(ctx, id, func(tx *sql.Tx, token ApprovalToken) error {
		if token.RequestedByPrincipal != "" {
			if claimer.Principal == "" || claimer.Principal != token.RequestedByPrincipal {
				return &ApprovalTokenInputError{Status: http.StatusForbidden, Message: fmt.Sprintf("only %s, which asked for this approval token, can claim it", token.RequestedByPrincipal)}
			}
		} else if token.RequestedByTokenID != "" {
			if claimer.Principal != "" || claimer.TokenID != token.RequestedByTokenID {
				return &ApprovalTokenInputError{Status: http.StatusForbidden, Message: "only the token that asked for this approval token can claim it"}
			}
		} else if !claimer.IsRoot {
			return &ApprovalTokenInputError{Status: http.StatusForbidden, Message: "only the master secret, which asked for this approval token, can claim it"}
		}
		switch token.EffectiveStatus(now) {
		case ApprovalTokenRevoked:
			return approvalTokenConflict("approval token %s was revoked", id)
		case ApprovalTokenWithdrawn:
			return approvalTokenConflict("approval token request %s was withdrawn", id)
		case ApprovalTokenActive:
			return approvalTokenConflict("approval token %s was already claimed", id)
		case ApprovalTokenDenied:
			return &ApprovalTokenInputError{Status: http.StatusForbidden, Message: "Zach denied this approval token request"}
		case ApprovalTokenRequestExpired:
			return approvalTokenConflict("approval token request %s expired before Zach decided it", id)
		case ApprovalTokenExpired:
			if token.Status == ApprovalTokenActive {
				return approvalTokenConflict("approval token %s was already claimed", id)
			}
			return approvalTokenConflict("approval token %s expired before it was claimed", id)
		}
		var stored string
		if err := queryRowContext(ctx, tx, `SELECT claim_secret_sha256 FROM @mutation_approval_token_secrets WHERE token_id = $1 FOR UPDATE`, id).Scan(&stored); err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		secretID, secret, ok := parseApprovalCredential(claimSecret, ApprovalClaimPrefix)
		if !ok || secretID != id || !approvalSecretMatches(stored, secret) {
			return &ApprovalTokenInputError{Status: http.StatusForbidden, Message: "wrong claim secret"}
		}
		if token.Status == ApprovalTokenPending {
			return ErrApprovalTokenPending
		}
		tokenSecret, err := newApprovalSecret()
		if err != nil {
			return err
		}
		prefix := ApprovalTokenPrefix + id
		if _, err := execContext(ctx, tx, `
			UPDATE @mutation_approval_token_secrets SET claim_secret_sha256 = '', token_sha256 = $2, updated_at = $3 WHERE token_id = $1`,
			id, hashApprovalSecret(tokenSecret), now); err != nil {
			return err
		}
		if _, err := execContext(ctx, tx, `
			UPDATE @mutation_approval_tokens SET status = 'active', claimed_at = $2, token_prefix = $3, updated_at = $2 WHERE id = $1`,
			id, now, prefix); err != nil {
			return err
		}
		raw = prefix + "_" + tokenSecret
		return nil
	})
	if errors.Is(err, ErrApprovalTokenPending) {
		t, gerr := s.GetApprovalToken(ctx, id)
		if gerr != nil {
			return ApprovalToken{}, "", gerr
		}
		return t, "", ErrApprovalTokenPending
	}
	return token, raw, err
}

// ErrApprovalTokenPending: Zach has not decided yet; ask again later.
var ErrApprovalTokenPending = errors.New("approval token request is still waiting for Zach")

// ApprovalTokenAuthError is a credential the token surface refuses.
type ApprovalTokenAuthError struct {
	Status  int
	TokenID string // set when the credential named a real token
	Outcome string
	Message string
}

func (e *ApprovalTokenAuthError) Error() string { return e.Message }

// AuthenticateApprovalToken resolves pdwat_<id>_<secret> to its active
// token. A refusal naming a real token is recorded as an attempt.
func (s *PostgresStore) AuthenticateApprovalToken(ctx context.Context, raw string, now time.Time) (ApprovalToken, error) {
	ctx, cancel := s.withTimeout(ctx)
	defer cancel()
	if err := s.EnsureTables(ctx); err != nil {
		return ApprovalToken{}, err
	}
	id, secret, ok := parseApprovalCredential(raw, ApprovalTokenPrefix)
	if !ok {
		return ApprovalToken{}, &ApprovalTokenAuthError{Status: http.StatusUnauthorized, Outcome: "malformed", Message: errApprovalTokenUnknown.Error()}
	}
	var stored string
	err := queryRowContext(ctx, s.db, `SELECT token_sha256 FROM @mutation_approval_token_secrets WHERE token_id = $1`, id).Scan(&stored)
	if errors.Is(err, sql.ErrNoRows) {
		return ApprovalToken{}, &ApprovalTokenAuthError{Status: http.StatusUnauthorized, Outcome: "unknown", Message: errApprovalTokenUnknown.Error()}
	}
	if err != nil {
		return ApprovalToken{}, err
	}
	if !approvalSecretMatches(stored, secret) {
		return ApprovalToken{}, &ApprovalTokenAuthError{Status: http.StatusUnauthorized, TokenID: id, Outcome: "bad_secret", Message: errApprovalTokenUnknown.Error()}
	}
	token, err := s.GetApprovalToken(ctx, id)
	if err != nil {
		return ApprovalToken{}, err
	}
	if status := token.EffectiveStatus(now); status != ApprovalTokenActive {
		return token, &ApprovalTokenAuthError{Status: http.StatusUnauthorized, TokenID: id, Outcome: status, Message: "approval token " + token.TokenPrefix + " is " + status}
	}
	return token, nil
}

// RecordApprovalTokenAttempt stores a refused authentication of a real
// token: a leaked-token probe, a use after revoke, the kill switch.
func (s *PostgresStore) RecordApprovalTokenAttempt(ctx context.Context, tokenID, outcome, detail string, now time.Time) error {
	ctx, cancel := s.withTimeout(ctx)
	defer cancel()
	id, err := randomID("ata")
	if err != nil {
		return err
	}
	_, err = execContext(ctx, s.db, `
		INSERT INTO @mutation_approval_token_inline_attempts (id, token_id, outcome, detail, created_at) VALUES ($1, $2, $3, $4, $5)`,
		id, tokenID, outcome, detail, now)
	return err
}

// loadRequestFacts reads requests and their mutations for eligibility.
func loadRequestFacts(ctx context.Context, q sqlQueryer, ids []string, lock bool) (map[string]requestFacts, error) {
	suffix := ""
	if lock {
		suffix = " FOR UPDATE"
	}
	out := map[string]requestFacts{}
	rows, err := queryContext(ctx, q, `
		SELECT id, status, revision, requested_by_token_id, requested_by_principal
		FROM @upstream_mutation_requests WHERE id = ANY($1) ORDER BY id`+suffix, ids)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var f requestFacts
		if err := rows.Scan(&f.ID, &f.Status, &f.Revision, &f.RequestedByTokenID, &f.RequestedByPrincipal); err != nil {
			rows.Close()
			return nil, err
		}
		out[f.ID] = f
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	mrows, err := queryContext(ctx, q, `
		SELECT request_id, id, provider, operation, account, status, error, not_before, payload_json::text
		FROM @upstream_mutations WHERE request_id = ANY($1) ORDER BY request_id, request_index, id`, ids)
	if err != nil {
		return nil, err
	}
	defer mrows.Close()
	for mrows.Next() {
		var requestID, payload string
		var m mutationFact
		if err := mrows.Scan(&requestID, &m.ID, &m.Provider, &m.Operation, &m.Account, &m.Status, &m.Error, &m.NotBefore, &payload); err != nil {
			return nil, err
		}
		m.Payload = decodeJSONMap([]byte(payload))
		f := out[requestID]
		f.Mutations = append(f.Mutations, m)
		out[requestID] = f
	}
	return out, mrows.Err()
}

// RequestStanding is where a request stands for one approval token:
// whether it exists, why it lies outside the grant (OutOfScope; the token
// may not even read it), and why the token cannot act on it now
// (Ineligible: its state, the token's, or the budget).
type RequestStanding struct {
	Exists     bool
	OutOfScope []string
	Ineligible []string
}

// InScope reports whether the token may read the request.
func (r RequestStanding) InScope() bool { return r.Exists && len(r.OutOfScope) == 0 }

// RequestStandings judges requests for token: scope first, then (for the
// action it is granted, approve when it has it) eligibility.
func (s *PostgresStore) RequestStandings(ctx context.Context, token ApprovalToken, ids []string, now time.Time) (map[string]RequestStanding, error) {
	ctx, cancel := s.withTimeout(ctx)
	defer cancel()
	facts, err := loadRequestFacts(ctx, s.db, ids, false)
	if err != nil {
		return nil, err
	}
	if token, err = withIssuerChain(ctx, s.db, token, facts); err != nil {
		return nil, err
	}
	action := ""
	if slices.Contains(token.GrantedActions, ApprovalActionApprove) {
		action = ApprovalActionApprove
	}
	out := map[string]RequestStanding{}
	for _, id := range ids {
		f, ok := facts[id]
		if !ok {
			out[id] = RequestStanding{}
			continue
		}
		standing := RequestStanding{Exists: true, OutOfScope: approvalTokenScopeRefusals(token, f, "")}
		if len(standing.OutOfScope) == 0 {
			standing.Ineligible = nonNilStrings(approvalTokenRefusals(token, f, action, "", now))
			if f.Status != StatusPendingReview {
				standing.Ineligible = append(standing.Ineligible, "the request is "+f.Status+", not pending_review")
			}
		}
		out[id] = standing
	}
	return out, nil
}

// approvalTokenActor is who a token's decision is recorded as.
func approvalTokenActor(token ApprovalToken, clientName string, auto bool) reviewActor {
	meta := map[string]any{
		"token_id":     token.ID,
		"token_prefix": token.TokenPrefix,
		"client_name":  clientName,
		"decided_by":   token.DecidedBy,
	}
	if auto {
		meta["auto_approved"] = true
	}
	return reviewActor{Type: ApprovalTokenActorType, ID: ApprovalTokenActorPrefix + token.ID, Meta: map[string]any{"approval_token": meta}}
}

// autoApproveWithToken approves the request CreateRequest just stored with
// the first of its proposer's active auto_approve tokens (oldest first)
// that reaches it under exactly UseApprovalToken's rules: every mutation in
// scope by its payload's tier, on a named account and target, scheduled
// before the token expires, and the caps with room. It takes the one lock
// order (the request's mutations, the request, the token's advisory lock, the
// token row), stamps approved_by approval-token:<id>, counts the use, records
// an allowed auto_approve use and wakes the workers. When no token reaches it
// the request stays in review: each token records a refused auto_approve use,
// which spends no budget, and the refusals go back to the proposer, whose own
// payload they describe. With the kill switch off, or no proposing token,
// there is nothing to try.
func autoApproveWithToken(ctx context.Context, tx *sql.Tx, requestID, proposerTokenID, proposerPrincipal, clientName string, now time.Time) (*ApprovalToken, []AutoApproveRefusal, error) {
	if (proposerTokenID == "" && proposerPrincipal == "") || !ApprovalTokensEnabled() {
		return nil, nil, nil
	}
	var rows *sql.Rows
	var err error
	if proposerPrincipal != "" {
		rows, err = queryContext(ctx, tx, `
			SELECT id FROM @mutation_approval_tokens
			WHERE status = 'active' AND requested_by_principal = $1 AND expires_at > $2
			  AND granted_actions_json @> jsonb_build_array($3::text)
			ORDER BY created_at ASC, id ASC`, proposerPrincipal, now, ApprovalActionAutoApprove)
	} else {
		rows, err = queryContext(ctx, tx, `
			SELECT id FROM @mutation_approval_tokens
			WHERE status = 'active' AND requested_by_principal = '' AND requested_by_token_id = $1 AND expires_at > $2
			  AND granted_actions_json @> jsonb_build_array($3::text)
			ORDER BY created_at ASC, id ASC`, proposerTokenID, now, ApprovalActionAutoApprove)
	}
	if err != nil {
		return nil, nil, err
	}
	var candidates []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return nil, nil, err
		}
		candidates = append(candidates, id)
	}
	rows.Close()
	if err := rows.Err(); err != nil || len(candidates) == 0 {
		return nil, nil, err
	}
	if err := lockRequestMutations(ctx, tx, requestID); err != nil {
		return nil, nil, err
	}
	facts, err := loadRequestFacts(ctx, tx, []string{requestID}, true)
	if err != nil {
		return nil, nil, err
	}
	f, ok := facts[requestID]
	if !ok || f.Status != StatusPendingReview {
		return nil, nil, nil
	}
	pendingIDs := []string{}
	for _, m := range f.pending() {
		pendingIDs = append(pendingIDs, m.ID)
	}
	use := ApprovalTokenActionInput{Action: ApprovalActionAutoApprove, RequestID: f.ID, ClientName: clientName}
	var refusals []AutoApproveRefusal
	for _, id := range candidates {
		if err := lockApprovalToken(ctx, tx, id); err != nil {
			return nil, nil, err
		}
		token, err := approvalTokenForUpdate(ctx, tx, id)
		if errors.Is(err, ErrApprovalTokenNotFound) {
			continue
		}
		if err != nil {
			return nil, nil, err
		}
		if token, err = withIssuerChain(ctx, tx, token, facts); err != nil {
			return nil, nil, err
		}
		if reasons := approvalTokenRefusals(token, f, ApprovalActionAutoApprove, "", now); len(reasons) > 0 {
			refusals = append(refusals, AutoApproveRefusal{ApprovalTokenID: token.ID, Reasons: reasons})
			continue
		}
		guardReasons, stopBlocks, err := automaticTextGuardRefusals(ctx, tx, f, f.RequestedByPrincipal, "", nil, now)
		if err != nil {
			return nil, nil, err
		}
		if len(guardReasons) > 0 {
			if proposerPrincipal == "" {
				// Non-bot / shared-token caller without verified bot identity:
				// do not auto-approve, and let the proposal land in pending_review
				// for Zach rather than hard-refusing it.
				refusals = append(refusals, AutoApproveRefusal{ApprovalTokenID: token.ID, Reasons: guardReasons})
				continue
			}
			return nil, nil, &automaticTextRefusalError{TokenID: token.ID, Reasons: guardReasons, StopBlocks: stopBlocks}
		}
		if err := writeApproval(ctx, tx, f.ID, f.Status, pendingIDs, approvalTokenActor(token, clientName, true), now); err != nil {
			return nil, nil, err
		}
		if err := countApprovalTokenUse(ctx, tx, token.ID, 1, len(pendingIDs), now); err != nil {
			return nil, nil, err
		}
		if err := recordApprovalTokenUse(ctx, tx, token.ID, use, true, "", len(pendingIDs), now); err != nil {
			return nil, nil, err
		}
		if token, err = approvalTokenForUpdate(ctx, tx, token.ID); err != nil {
			return nil, nil, err
		}
		return &token, nil, nil
	}
	for _, refusal := range refusals {
		if err := recordApprovalTokenUse(ctx, tx, refusal.ApprovalTokenID, use, false, strings.Join(refusal.Reasons, "; "), 0, now); err != nil {
			return nil, nil, err
		}
	}
	return nil, refusals, nil
}

// countApprovalTokenUse charges one allowed use to a token: its use count,
// approvals and mutations against the caps.
func countApprovalTokenUse(ctx context.Context, tx *sql.Tx, tokenID string, approvals, mutations int, now time.Time) error {
	_, err := execContext(ctx, tx, `
		UPDATE @mutation_approval_tokens
		   SET use_count = use_count + 1, approvals_used = approvals_used + $2, mutations_used = mutations_used + $3,
		       last_used_at = $4, updated_at = $4
		 WHERE id = $1`, tokenID, approvals, mutations, now)
	return err
}

// Token surface actions (the trim action's two halves are remove and
// restore).
const (
	approvalUseApprove   = "approve"
	approvalUseReject    = "reject"
	approvalUseRemove    = "remove"
	approvalUseRestore   = "restore"
	approvalUseCancel    = "cancel"
	approvalUseSupersede = "supersede"
)

func grantActionFor(use string) string {
	switch use {
	case approvalUseRemove, approvalUseRestore:
		return ApprovalActionTrim
	}
	return use
}

// ApprovalTokenActionInput is one decision a token takes.
type ApprovalTokenActionInput struct {
	Action           string
	RequestID        string
	MutationID       string
	ExpectedRevision *int64
	Reason           string
	SupersededBy     string
	ClientName       string
}

// ApprovalTokenActionResult is what a decision did.
type ApprovalTokenActionResult struct {
	Token    ApprovalToken
	Mutation Mutation
	Approved int
}

// UseApprovalToken takes one decision under the one lock order: the
// request's mutations, the request (for a supersede, both requests in id
// order: lockSupersedePair), the token's advisory lock, the token row. Every check is repeated under those locks, and every attempt,
// allowed or refused, leaves a row of mutation_approval_token_uses.
func (s *PostgresStore) UseApprovalToken(ctx context.Context, tokenID string, in ApprovalTokenActionInput, now time.Time) (ApprovalTokenActionResult, error) {
	ctx, cancel := s.withTimeout(ctx)
	defer cancel()
	tx, err := s.beginApprovalTx(ctx)
	if err != nil {
		return ApprovalTokenActionResult{}, err
	}
	defer func() { _ = tx.Rollback() }()
	// A supersede locks both requests, in id order, before the token's
	// advisory lock; every other action locks its one request first.
	if in.Action == approvalUseSupersede && strings.TrimSpace(in.SupersededBy) != "" {
		if err := lockSupersedePair(ctx, tx, in.RequestID, strings.TrimSpace(in.SupersededBy)); err != nil {
			return ApprovalTokenActionResult{}, err
		}
	} else if err := lockRequestMutations(ctx, tx, in.RequestID); err != nil {
		return ApprovalTokenActionResult{}, err
	}
	facts, err := loadRequestFacts(ctx, tx, []string{in.RequestID}, true)
	if err != nil {
		return ApprovalTokenActionResult{}, err
	}
	if err := lockApprovalToken(ctx, tx, tokenID); err != nil {
		return ApprovalTokenActionResult{}, err
	}
	token, err := approvalTokenForUpdate(ctx, tx, tokenID)
	if err != nil {
		return ApprovalTokenActionResult{}, err
	}
	if token, err = withIssuerChain(ctx, tx, token, facts); err != nil {
		return ApprovalTokenActionResult{}, err
	}
	refuse := func(status int, reasons []string, outOfScope bool) (ApprovalTokenActionResult, error) {
		if err := recordApprovalTokenUse(ctx, tx, token.ID, in, false, strings.Join(reasons, "; "), 0, now); err != nil {
			return ApprovalTokenActionResult{}, err
		}
		if err := tx.Commit(); err != nil {
			return ApprovalTokenActionResult{}, err
		}
		return ApprovalTokenActionResult{}, &ApprovalTokenRefusal{Status: status, Reasons: reasons, OutOfScope: outOfScope}
	}
	switch in.Action {
	case approvalUseApprove, approvalUseRemove, approvalUseRestore:
	case approvalUseReject, approvalUseCancel:
		if strings.TrimSpace(in.Reason) == "" {
			return refuse(http.StatusBadRequest, []string{in.Action + " needs a reason"}, false)
		}
	case approvalUseSupersede:
		if err := validateSupersedeInput(in.RequestID, in.SupersededBy); err != nil {
			return refuse(http.StatusBadRequest, []string{err.Error()}, false)
		}
	default:
		return refuse(http.StatusBadRequest, []string{"unknown action " + in.Action}, false)
	}
	f, ok := facts[in.RequestID]
	if !ok {
		return refuse(http.StatusNotFound, []string{"no mutation request " + in.RequestID}, false)
	}
	restoreID := ""
	if in.Action == approvalUseRestore {
		restoreID = in.MutationID
	}
	if reasons := approvalTokenRefusals(token, f, grantActionFor(in.Action), restoreID, now); len(reasons) > 0 {
		outOfScope := len(approvalTokenScopeRefusals(token, f, restoreID)) > 0
		return refuse(http.StatusForbidden, reasons, outOfScope)
	}
	if in.ExpectedRevision != nil && *in.ExpectedRevision != f.Revision {
		return refuse(http.StatusConflict, []string{fmt.Sprintf("request %s is at revision %d, not the expected %d; read it again", f.ID, f.Revision, *in.ExpectedRevision)}, false)
	}
	if in.Action == approvalUseApprove {
		// Always check per-principal stop clearance against the proposing bot,
		// never the approving token's own principal.
		guardReasons, _, err := automaticTextGuardRefusals(ctx, tx, f, f.RequestedByPrincipal, "", nil, now)
		if err != nil {
			return ApprovalTokenActionResult{}, err
		}
		if len(guardReasons) > 0 {
			return refuse(http.StatusForbidden, guardReasons, false)
		}
	}
	actor := approvalTokenActor(token, in.ClientName, false)
	// The write runs under a savepoint, so a state conflict ("not pending")
	// still commits its refused use row.
	if _, err := tx.ExecContext(ctx, `SAVEPOINT approval_token_action`); err != nil {
		return ApprovalTokenActionResult{}, err
	}
	var result ApprovalTokenActionResult
	pending := f.pending()
	pendingIDs := make([]string, 0, len(pending))
	for _, m := range pending {
		pendingIDs = append(pendingIDs, m.ID)
	}
	var writeErr error
	switch in.Action {
	case approvalUseApprove:
		writeErr = writeApproval(ctx, tx, f.ID, f.Status, pendingIDs, actor, now)
		result.Approved = len(pendingIDs)
	case approvalUseReject:
		writeErr = writeRejection(ctx, tx, f.ID, f.Status, pendingIDs, actor, in.Reason, now)
	case approvalUseRemove:
		result.Mutation, writeErr = writeRemoval(ctx, tx, f.ID, f.Status, in.MutationID, actor, now)
	case approvalUseRestore:
		result.Mutation, writeErr = writeRestore(ctx, tx, f.ID, f.Status, in.MutationID, actor, now)
	case approvalUseCancel:
		locked := make([]lockedMutationStatus, 0, len(f.Mutations))
		for _, m := range f.Mutations {
			locked = append(locked, lockedMutationStatus{id: m.ID, status: m.Status})
		}
		writeErr = writeCancel(ctx, tx, f.ID, f.Status, locked, actor, in.Reason, now)
	case approvalUseSupersede:
		writeErr = writeSupersede(ctx, tx, f.ID, f.Status, in.SupersededBy, actor, now)
	default:
		writeErr = fmt.Errorf("unknown action %s", in.Action)
	}
	if writeErr != nil {
		if _, err := tx.ExecContext(ctx, `ROLLBACK TO SAVEPOINT approval_token_action`); err != nil {
			return ApprovalTokenActionResult{}, err
		}
		status := http.StatusConflict
		if errors.Is(writeErr, ErrNotFound) {
			status = http.StatusNotFound
		}
		return refuse(status, []string{writeErr.Error()}, false)
	}
	approvals := 0
	if in.Action == approvalUseApprove {
		approvals = 1
	}
	if err := countApprovalTokenUse(ctx, tx, token.ID, approvals, result.Approved, now); err != nil {
		return ApprovalTokenActionResult{}, err
	}
	count := result.Approved
	if in.MutationID != "" {
		count = 1
	}
	if err := recordApprovalTokenUse(ctx, tx, token.ID, in, true, "", count, now); err != nil {
		return ApprovalTokenActionResult{}, err
	}
	if result.Token, err = approvalTokenForUpdate(ctx, tx, token.ID); err != nil {
		return ApprovalTokenActionResult{}, err
	}
	return result, tx.Commit()
}

func recordApprovalTokenUse(ctx context.Context, exec sqlExecer, tokenID string, in ApprovalTokenActionInput, allowed bool, reason string, count int, now time.Time) error {
	id, err := randomID("atu")
	if err != nil {
		return err
	}
	_, err = execContext(ctx, exec, `
		INSERT INTO @mutation_approval_token_uses (id, token_id, request_id, mutation_id, action, allowed, refusal_reason, client_name, mutation_count, created_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`,
		id, tokenID, in.RequestID, in.MutationID, in.Action, allowed, reason, in.ClientName, count, now)
	return err
}
