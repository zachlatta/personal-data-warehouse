package mutations

// Temporary mutation approval tokens: a short-lived, tightly scoped,
// human-granted credential (pdwat_<id>_<secret>) that lets an agent approve,
// reject, trim, cancel or supersede proposed mutations on Zach's behalf
// inside the bounds he granted, without holding PDW_SECRET_TOKEN or a
// reviewer token. Granted auto_approve instead (or as well), it approves the
// agent's own proposals as they are made: a propose_mutation from the token
// that asked for it lands approved when the active token reaches every
// mutation and has budget left, and waits in review otherwise
// (autoApproveWithToken).
//
// The life of one:
//
//  1. An agent asks (POST /api/approval-token-requests) for a scope, the
//     actions, caps and a TTL, with a reason. It gets a claim secret
//     (pdwac_<id>_<secret>) and the request waits 24 hours for Zach.
//  2. Zach approves (narrowing it as he likes), denies, or lets it lapse,
//     from the review surface (/api/mutations/approval-tokens). Explicit
//     opt-in operations (external communication, sharing, destruction) are
//     granted only when he names them and confirms the risk.
//  3. The agent claims it with its claim secret, from the same token that
//     asked, and receives the approval token once.
//  4. It decides requests through its own surface (/api/approval-token):
//     the static bearer never accepts it. Every attempt, allowed or refused,
//     is a row of ops.mutation_approval_token_uses; every approval is
//     approved_by approval-token:<id>, actor type approval_token, never
//     human.
//  5. Zach (or the agent itself) revokes it; a revoke committed before a
//     worker claims an approved mutation sends that request back to review
//     (upstream_mutation_policy.py, mutationworkers/queue).
//
// Only SHA-256 hashes of the claim secret and the token live in the
// database, in private.mutation_approval_token_secrets; nothing secret is in
// ops. See docs/agents/access-tokens.md.

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base32"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/auth"
)

const (
	// ApprovalTokenPrefix starts an approval token; ApprovalClaimPrefix a
	// claim secret. Neither is an issued access token (pdw_), so the static
	// bearer refuses both.
	ApprovalTokenPrefix = auth.ApprovalTokenPrefix
	ApprovalClaimPrefix = auth.ApprovalClaimPrefix
	// ApprovalTokenActorPrefix starts approved_by on what a token approved.
	ApprovalTokenActorPrefix = "approval-token:"
	// ApprovalTokenActorType is the actor type on its events.
	ApprovalTokenActorType = "approval_token"

	// ApprovalTokenRequestsPath is where an agent asks for and claims one.
	ApprovalTokenRequestsPath = auth.ApprovalTokenRequestsPath
	// ApprovalTokenPath is the token's own surface.
	ApprovalTokenPath = "/api/approval-token"
	// ApprovalTokensAdminPath is Zach's review of token requests.
	ApprovalTokensAdminPath = APIPath + "/approval-tokens"
	// ApprovalTokenReviewRoute is the app screen a request's alert opens.
	ApprovalTokenReviewRoute = "/approval-tokens/"

	// ApprovalTokensEnabledEnv is the kill switch: 0, false or off refuses
	// every action on the token surface, and the workers leave what a token
	// approved unclaimed until it is on again. Review is unaffected.
	ApprovalTokensEnabledEnv = "PDW_APPROVAL_TOKENS_ENABLED"

	// ApprovalTokenLockPrefix names the per-token advisory lock every writer
	// of a token row takes, and the workers take before claiming what it
	// approved (mutationworkers/queue, and upstream_mutation_policy.py
	// APPROVAL_TOKEN_LOCK_PREFIX).
	ApprovalTokenLockPrefix = "pdw_approval_token:"

	approvalTokenRequestWindow = 24 * time.Hour
	approvalTokenMinTTL        = time.Minute
	approvalTokenMaxTTL        = 30 * 24 * time.Hour
	approvalTokenDefaultTTL    = time.Hour
)

// Approval token statuses (the stored column).
const (
	ApprovalTokenPending   = "pending"
	ApprovalTokenDenied    = "denied"
	ApprovalTokenWithdrawn = "withdrawn"
	ApprovalTokenApproved  = "approved"
	ApprovalTokenActive    = "active"
	ApprovalTokenRevoked   = "revoked"
)

// Scopes: what requests a token reaches.
const (
	ApprovalScopeRequest     = "request"
	ApprovalScopeOperations  = "operations"
	ApprovalScopeProviders   = "providers"
	ApprovalScopeAllStandard = "all_standard"
)

// Actions a token may be granted.
const (
	ApprovalActionApprove   = "approve"
	ApprovalActionReject    = "reject"
	ApprovalActionTrim      = "trim"
	ApprovalActionCancel    = "cancel"
	ApprovalActionSupersede = "supersede"
	// ApprovalActionAutoApprove approves, as it is proposed, a request the
	// token's own requester proposes (never anyone else's).
	ApprovalActionAutoApprove = "auto_approve"
)

var approvalScopes = []string{ApprovalScopeRequest, ApprovalScopeOperations, ApprovalScopeProviders, ApprovalScopeAllStandard}
var approvalActions = []string{ApprovalActionApprove, ApprovalActionReject, ApprovalActionTrim, ApprovalActionCancel, ApprovalActionSupersede, ApprovalActionAutoApprove}

const (
	maxApprovalOperations = 50
	maxApprovalProviders  = 20
	maxApprovalAccounts   = 50
	maxApprovalProposers  = 20
	maxApprovalReason     = 2000
)

// ApprovalTokenSpec is what a token reaches. A zero cap means no cap.
type ApprovalTokenSpec struct {
	Scope              string   `json:"scope"`
	RequestID          string   `json:"request_id,omitempty"`
	Operations         []string `json:"operations,omitempty"`
	Providers          []string `json:"providers,omitempty"`
	Accounts           []string `json:"accounts,omitempty"`
	ProposerTokenIDs   []string `json:"proposer_token_ids,omitempty"`
	ProposerPrincipals []string `json:"proposer_principals,omitempty"`
	ExcludeSelf        bool     `json:"exclude_self,omitempty"`
	// HighRiskOperations are standard operations whose escalated payloads
	// (DelegationReasonForMutation) are covered. On an ask, the agent names
	// the ones it wants (operations scope only); on a grant, the ones Zach
	// confirmed, which only his approval sets.
	HighRiskOperations []string `json:"high_risk_operations,omitempty"`
	// Constraints limits operations to named targets
	// (approval_constraints.go). It only restricts what the rest allows.
	Constraints            ApprovalConstraints `json:"constraints,omitempty"`
	MaxApprovals           int64               `json:"max_approvals"`
	MaxMutations           int64               `json:"max_mutations"`
	MaxMutationsPerRequest int64               `json:"max_mutations_per_request"`
}

// ApprovalToken is one row of ops.mutation_approval_tokens.
type ApprovalToken struct {
	ID                   string
	Status               string
	RequestedByClient    string
	RequestedByTokenID   string
	RequestedByPrincipal string
	Reason               string
	RequestedSpec        ApprovalTokenSpec
	RequestedActions     []string
	RequestedTTL         time.Duration
	RequestExpiresAt     time.Time
	GrantedSpec          ApprovalTokenSpec
	GrantedActions       []string
	GrantedTTL           time.Duration
	ConfirmedHighRisk    bool
	DecidedAt            time.Time
	DecidedBy            string
	DecidedVia           string
	DecisionNote         string
	ExpiresAt            time.Time
	ClaimedAt            time.Time
	TokenPrefix          string
	RevokedAt            time.Time
	RevokedBy            string
	RevokeReason         string
	WithdrawnAt          time.Time
	WithdrawnBy          string
	WithdrawReason       string
	ReplacesTokenID      string
	SupersededByTokenID  string
	UseCount             int64
	ApprovalsUsed        int64
	MutationsUsed        int64
	LastUsedAt           time.Time
	CreatedAt            time.Time
	UpdatedAt            time.Time
	// RequesterParentTokenID is the issuer of RequestedByTokenID, read from
	// private.app_access_tokens when a decision checks exclude_self; never
	// stored on the token row.
	RequesterParentTokenID string
}

func isSet(t time.Time) bool { return !t.IsZero() && t.Unix() > 0 }

// Effective statuses: the stored status read against the clock.
const (
	ApprovalTokenRequestExpired = "request_expired"
	ApprovalTokenExpired        = "expired"
)

// EffectiveStatus is the status the clock gives the row: pending,
// request_expired, denied, withdrawn, approved, active, expired or revoked.
func (t ApprovalToken) EffectiveStatus(now time.Time) string {
	if t.Status == ApprovalTokenRevoked || isSet(t.RevokedAt) {
		return ApprovalTokenRevoked
	}
	if t.Status == ApprovalTokenWithdrawn || isSet(t.WithdrawnAt) {
		return ApprovalTokenWithdrawn
	}
	switch t.Status {
	case ApprovalTokenDenied:
		return ApprovalTokenDenied
	case ApprovalTokenPending:
		if !now.Before(t.RequestExpiresAt) {
			return ApprovalTokenRequestExpired
		}
		return ApprovalTokenPending
	case ApprovalTokenApproved, ApprovalTokenActive:
		if !now.Before(t.ExpiresAt) {
			return ApprovalTokenExpired
		}
		return t.Status
	}
	return t.Status
}

// Exhausted reports whether an approval cap is used up.
func (t ApprovalToken) Exhausted() bool {
	g := t.GrantedSpec
	return (g.MaxApprovals > 0 && t.ApprovalsUsed >= g.MaxApprovals) ||
		(g.MaxMutations > 0 && t.MutationsUsed >= g.MaxMutations)
}

// escalatableOperations are the standard operations among ops whose
// escalated payloads a grant could also cover.
func escalatableOperations(ops []string) []string {
	var out []string
	for _, op := range ops {
		if delegationEscalates(op) {
			out = append(out, op)
		}
	}
	return out
}

func explicitOptInOperations(ops []string) []string {
	var out []string
	for _, op := range ops {
		if DelegationTierFor(op) == DelegationExplicitOptIn {
			out = append(out, op)
		}
	}
	return out
}

// grantedHighRisk is every operation a grant confirmed as high risk: the
// explicit opt-in operations it names and the standard ones whose escalated
// payloads it covers.
func grantedHighRisk(g ApprovalTokenSpec) []string {
	return normalizedList(append(explicitOptInOperations(g.Operations), g.HighRiskOperations...))
}

// JSON is the wire shape of a token (never a secret).
func (t ApprovalToken) JSON(now time.Time) map[string]any {
	effective := t.EffectiveStatus(now)
	return map[string]any{
		"id":                     t.ID,
		"status":                 t.Status,
		"effective_status":       effective,
		"active":                 effective == ApprovalTokenActive,
		"exhausted":              t.Exhausted(),
		"requested_by_client":    t.RequestedByClient,
		"requested_by_token_id":  t.RequestedByTokenID,
		"requested_by_principal": t.RequestedByPrincipal,
		"reason":                 t.Reason,
		"requested": map[string]any{
			"spec":        t.RequestedSpec,
			"actions":     nonNilStrings(t.RequestedActions),
			"ttl_seconds": int64(t.RequestedTTL / time.Second),
			// high_risk is what the ask needs Zach to confirm: explicit opt-in
			// operations and the escalated payloads it asked for by name
			// (high_risk_operations); escalatable_high_risk is every asked
			// operation whose escalated payloads he could also cover.
			"high_risk":             grantedHighRisk(t.RequestedSpec),
			"high_risk_operations":  nonNilStrings(t.RequestedSpec.HighRiskOperations),
			"escalatable_high_risk": nonNilStrings(escalatableOperations(t.RequestedSpec.Operations)),
			"auto_approve":          slices.Contains(t.RequestedActions, ApprovalActionAutoApprove),
			// target_lines says in plain words who or what each high-risk or
			// constrained operation reaches.
			"target_lines": ApprovalTargetLines(t.RequestedSpec),
		},
		"request_expires_at": nullableTime(t.RequestExpiresAt),
		"granted": map[string]any{
			"spec":                t.GrantedSpec,
			"actions":             nonNilStrings(t.GrantedActions),
			"ttl_seconds":         int64(t.GrantedTTL / time.Second),
			"confirmed_high_risk": t.ConfirmedHighRisk,
			"high_risk":           grantedHighRisk(t.GrantedSpec),
			"auto_approve":        slices.Contains(t.GrantedActions, ApprovalActionAutoApprove),
			"target_lines":        ApprovalTargetLines(t.GrantedSpec),
		},
		"decided_at":             nullableTime(t.DecidedAt),
		"decided_by":             t.DecidedBy,
		"decided_via":            t.DecidedVia,
		"decision_note":          t.DecisionNote,
		"expires_at":             nullableTime(t.ExpiresAt),
		"claimed_at":             nullableTime(t.ClaimedAt),
		"token_prefix":           t.TokenPrefix,
		"revoked_at":             nullableTime(t.RevokedAt),
		"revoked_by":             t.RevokedBy,
		"revoke_reason":          t.RevokeReason,
		"withdrawn_at":           nullableTime(t.WithdrawnAt),
		"withdrawn_by":           t.WithdrawnBy,
		"withdraw_reason":        t.WithdrawReason,
		"replaces_token_id":      t.ReplacesTokenID,
		"superseded_by_token_id": t.SupersededByTokenID,
		"use_count":              t.UseCount,
		"approvals_used":         t.ApprovalsUsed,
		"mutations_used":         t.MutationsUsed,
		"last_used_at":           nullableTime(t.LastUsedAt),
		"created_at":             nullableTime(t.CreatedAt),
		"updated_at":             nullableTime(t.UpdatedAt),
	}
}

// ApprovalTokensEnabled reads the kill switch. Off also stops both workers
// claiming what a token approved (mutationworkers/queue and
// upstream_mutation_policy.py approval_tokens_enabled).
func ApprovalTokensEnabled() bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv(ApprovalTokensEnabledEnv))) {
	case "0", "false", "off":
		return false
	}
	return true
}

// ApprovalTokenInputError is a request the API refuses with Status.
type ApprovalTokenInputError struct {
	Status  int
	Message string
}

func (e *ApprovalTokenInputError) Error() string { return e.Message }

func badApprovalInput(format string, args ...any) error {
	return &ApprovalTokenInputError{Status: http.StatusBadRequest, Message: fmt.Sprintf(format, args...)}
}

const approvalTokenOutOfScopeMessage = "request is outside this approval token's scope"

// ApprovalTokenRefusal is a token action refused under the locks; Status is
// 403 for anything the grant does not allow, 409 for a state or revision
// conflict, 404 for a request that does not exist. When OutOfScope is true,
// the HTTP surface returns approvalTokenOutOfScopeMessage without Reasons so
// a narrow token cannot probe out-of-scope requests for metadata, while
// Reasons is still recorded in the token-use audit log.
type ApprovalTokenRefusal struct {
	Status     int
	Reasons    []string
	OutOfScope bool
}

func (e *ApprovalTokenRefusal) Error() string { return strings.Join(e.Reasons, "; ") }

// parseApprovalTTL accepts a Go duration or whole days ("7d"), 1m to 30d.
func parseApprovalTTL(raw string) (time.Duration, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return approvalTokenDefaultTTL, nil
	}
	var d time.Duration
	if days, ok := strings.CutSuffix(raw, "d"); ok {
		n, err := strconv.Atoi(days)
		if err != nil {
			return 0, badApprovalInput("ttl %q: want a duration like 30m, 2h or 7d", raw)
		}
		d = time.Duration(n) * 24 * time.Hour
	} else {
		parsed, err := time.ParseDuration(raw)
		if err != nil {
			return 0, badApprovalInput("ttl %q: want a duration like 30m, 2h or 7d", raw)
		}
		d = parsed
	}
	if d < approvalTokenMinTTL || d > approvalTokenMaxTTL {
		return 0, badApprovalInput("ttl must be between 1m and 30d")
	}
	return d, nil
}

func normalizedList(values []string) []string {
	seen := map[string]bool{}
	var out []string
	for _, v := range values {
		v = strings.TrimSpace(v)
		if v == "" || seen[v] {
			continue
		}
		seen[v] = true
		out = append(out, v)
	}
	sort.Strings(out)
	return out
}

// validateApprovalSpec normalizes and checks a spec on its own: scope shape,
// sizes, providers, principals, caps, and that no operation is forbidden.
func validateApprovalSpec(spec ApprovalTokenSpec) (ApprovalTokenSpec, error) {
	spec.Scope = strings.TrimSpace(spec.Scope)
	spec.RequestID = strings.TrimSpace(spec.RequestID)
	spec.Operations = normalizedList(spec.Operations)
	spec.Providers = normalizedList(spec.Providers)
	spec.Accounts = normalizedList(spec.Accounts)
	spec.ProposerTokenIDs = normalizedList(spec.ProposerTokenIDs)
	spec.ProposerPrincipals = normalizedList(spec.ProposerPrincipals)
	spec.HighRiskOperations = normalizedList(spec.HighRiskOperations)
	if !slices.Contains(approvalScopes, spec.Scope) {
		return spec, badApprovalInput("scope must be one of %s", strings.Join(approvalScopes, ", "))
	}
	if spec.Scope == ApprovalScopeRequest {
		if spec.RequestID == "" {
			return spec, badApprovalInput("scope request needs request_id")
		}
	} else if spec.RequestID != "" {
		return spec, badApprovalInput("request_id is only for scope request")
	}
	switch spec.Scope {
	case ApprovalScopeOperations:
		if len(spec.Operations) == 0 {
			return spec, badApprovalInput("scope operations needs 1 to %d operations", maxApprovalOperations)
		}
	case ApprovalScopeProviders, ApprovalScopeAllStandard:
		if len(spec.Operations) > 0 {
			return spec, badApprovalInput("operations is not allowed with scope %s: a %s grant never covers an explicit opt-in operation", spec.Scope, spec.Scope)
		}
	}
	if spec.Scope == ApprovalScopeProviders {
		if len(spec.Providers) == 0 {
			return spec, badApprovalInput("scope providers needs 1 to %d providers", maxApprovalProviders)
		}
	} else if len(spec.Providers) > 0 {
		return spec, badApprovalInput("providers is only for scope providers")
	}
	if len(spec.Operations) > maxApprovalOperations {
		return spec, badApprovalInput("at most %d operations", maxApprovalOperations)
	}
	if len(spec.Providers) > maxApprovalProviders {
		return spec, badApprovalInput("at most %d providers", maxApprovalProviders)
	}
	if len(spec.Accounts) > maxApprovalAccounts {
		return spec, badApprovalInput("at most %d accounts", maxApprovalAccounts)
	}
	if len(spec.ProposerTokenIDs) > maxApprovalProposers {
		return spec, badApprovalInput("at most %d proposer_token_ids", maxApprovalProposers)
	}
	if len(spec.ProposerPrincipals) > maxApprovalProposers {
		return spec, badApprovalInput("at most %d proposer_principals", maxApprovalProposers)
	}
	for _, op := range spec.Operations {
		if DelegationTierFor(op) == DelegationForbidden {
			return spec, badApprovalInput("operation %s is never delegable to an approval token", op)
		}
	}
	if len(spec.HighRiskOperations) > 0 && spec.Scope != ApprovalScopeOperations && spec.Scope != ApprovalScopeRequest {
		// A request grant carries the escalated operations its target holds.
		return spec, badApprovalInput("high_risk_operations is only for scope operations or request")
	}
	for _, op := range spec.HighRiskOperations {
		if !slices.Contains(spec.Operations, op) {
			return spec, badApprovalInput("high_risk_operations may only name operations in operations, not %s", op)
		}
		if !delegationEscalates(op) {
			return spec, badApprovalInput("%s has no escalated payloads to allow: high_risk_operations names only %s", op, strings.Join(escalatableOperationNames(), ", "))
		}
	}
	for _, p := range spec.Providers {
		if !KnownDelegationProvider(p) {
			return spec, badApprovalInput("unknown provider %s", p)
		}
	}
	for _, p := range spec.ProposerPrincipals {
		if !auth.ValidPrincipal(p) {
			return spec, badApprovalInput("proposer principal %q is not workflow:<id> or bot:<id>", p)
		}
	}
	var err error
	if spec.Constraints, err = normalizeApprovalConstraints(spec.Constraints); err != nil {
		return spec, err
	}
	if len(spec.Constraints) > 0 && spec.Scope != ApprovalScopeOperations && spec.Scope != ApprovalScopeRequest {
		return spec, badApprovalInput("constraints is only for scope operations or request: name the operations it limits")
	}
	for op := range spec.Constraints {
		if spec.Scope == ApprovalScopeOperations && !slices.Contains(spec.Operations, op) {
			return spec, badApprovalInput("constraints may only name operations in operations, not %s", op)
		}
	}
	if spec.MaxApprovals < 0 || spec.MaxMutations < 0 || spec.MaxMutationsPerRequest < 0 {
		return spec, badApprovalInput("caps must be 0 (none) or more")
	}
	return spec, nil
}

func validateApprovalActions(actions []string) ([]string, error) {
	out := normalizedList(actions)
	if len(out) == 0 {
		return nil, badApprovalInput("actions must name at least one of %s", strings.Join(approvalActions, ", "))
	}
	for _, a := range out {
		if !slices.Contains(approvalActions, a) {
			return nil, badApprovalInput("unknown action %s; actions are %s", a, strings.Join(approvalActions, ", "))
		}
	}
	return out, nil
}

// ApprovalTokenSpecInput is the request body's spec, and the approval's
// narrowing overrides: a nil field keeps what was asked.
type ApprovalTokenSpecInput struct {
	Scope              *string  `json:"scope"`
	RequestID          *string  `json:"request_id"`
	Operations         []string `json:"operations"`
	Providers          []string `json:"providers"`
	Accounts           []string `json:"accounts"`
	ProposerTokenIDs   []string `json:"proposer_token_ids"`
	ProposerPrincipals []string `json:"proposer_principals"`
	ExcludeSelf        *bool    `json:"exclude_self"`
	// HighRiskOperations names standard operations (in operations, scope
	// operations) whose escalated payloads are asked for or, on Zach's
	// approval with confirmed_high_risk, granted.
	HighRiskOperations []string `json:"high_risk_operations"`
	// Constraints on an approval replaces what was asked: every asked limit
	// must still be there, as tight or tighter (narrowConstraints).
	Constraints            ApprovalConstraints `json:"constraints"`
	MaxApprovals           *int64              `json:"max_approvals"`
	MaxMutations           *int64              `json:"max_mutations"`
	MaxMutationsPerRequest *int64              `json:"max_mutations_per_request"`
	Actions                []string            `json:"actions"`
	TTL                    *string             `json:"ttl"`
}

// ApprovalTokenRequestInput is POST /api/approval-token-requests.
type ApprovalTokenRequestInput struct {
	ApprovalTokenSpecInput
	Reason          string `json:"reason"`
	ReplacesTokenID string `json:"replaces_token_id"`
	ReplacesReason  string `json:"replaces_reason"`
}

// ApprovalTokenWithdrawInput is POST /api/approval-token-requests/{id}/withdraw.
type ApprovalTokenWithdrawInput struct {
	Reason            string `json:"reason"`
	ReplacedByTokenID string `json:"replaced_by_token_id"`
	Actor             string `json:"-"`
}

func validateApprovalTokenReplacement(replacesID, replacesReason string) (string, string, error) {
	replacesID = strings.TrimSpace(replacesID)
	replacesReason = strings.TrimSpace(replacesReason)
	if replacesID == "" {
		if replacesReason != "" {
			return "", "", badApprovalInput("replaces_reason is only allowed with replaces_token_id")
		}
		return "", "", nil
	}
	if replacesReason == "" || len([]rune(replacesReason)) > maxApprovalReason {
		return "", "", badApprovalInput("replaces_reason is required with replaces_token_id, at most %d characters", maxApprovalReason)
	}
	return replacesID, replacesReason, nil
}

func validateApprovalTokenWithdraw(id string, in ApprovalTokenWithdrawInput) (ApprovalTokenWithdrawInput, error) {
	id = strings.TrimSpace(id)
	in.Reason = strings.TrimSpace(in.Reason)
	in.ReplacedByTokenID = strings.TrimSpace(in.ReplacedByTokenID)
	in.Actor = strings.TrimSpace(in.Actor)
	if id == "" {
		return in, badApprovalInput("withdraw needs the approval token request id")
	}
	if in.Reason == "" || len([]rune(in.Reason)) > maxApprovalReason {
		return in, badApprovalInput("reason is required, at most %d characters", maxApprovalReason)
	}
	if in.ReplacedByTokenID != "" && in.ReplacedByTokenID == id {
		return in, badApprovalInput("an approval token request cannot be replaced by itself")
	}
	if in.Actor == "" {
		in.Actor = "agent"
	}
	return in, nil
}

// ApprovalTokenDecisionInput is Zach's approval, with optional narrowing.
type ApprovalTokenDecisionInput struct {
	ApprovalTokenSpecInput
	Note              string `json:"note"`
	ConfirmedHighRisk bool   `json:"confirmed_high_risk"`
	DecidedVia        string `json:"decided_via"`
}

func derefString(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

func derefInt(p *int64) int64 {
	if p == nil {
		return 0
	}
	return *p
}

// parseApprovalTokenRequest validates an agent's request into its spec,
// actions and TTL.
func parseApprovalTokenRequest(in ApprovalTokenRequestInput) (ApprovalTokenSpec, []string, time.Duration, string, error) {
	spec, err := validateApprovalSpec(ApprovalTokenSpec{
		Scope:                  derefString(in.Scope),
		RequestID:              derefString(in.RequestID),
		Operations:             in.Operations,
		Providers:              in.Providers,
		Accounts:               in.Accounts,
		ProposerTokenIDs:       in.ProposerTokenIDs,
		ProposerPrincipals:     in.ProposerPrincipals,
		ExcludeSelf:            in.ExcludeSelf != nil && *in.ExcludeSelf,
		HighRiskOperations:     in.HighRiskOperations,
		Constraints:            in.Constraints,
		MaxApprovals:           derefInt(in.MaxApprovals),
		MaxMutations:           derefInt(in.MaxMutations),
		MaxMutationsPerRequest: derefInt(in.MaxMutationsPerRequest),
	})
	if err != nil {
		return ApprovalTokenSpec{}, nil, 0, "", err
	}
	if len(spec.HighRiskOperations) > 0 && spec.Scope != ApprovalScopeOperations {
		return ApprovalTokenSpec{}, nil, 0, "", badApprovalInput("high_risk_operations is only for scope operations")
	}
	actions, err := validateApprovalActions(in.Actions)
	if err != nil {
		return ApprovalTokenSpec{}, nil, 0, "", err
	}
	if err := checkAutoApprove(spec, actions); err != nil {
		return ApprovalTokenSpec{}, nil, 0, "", err
	}
	ttl, err := parseApprovalTTL(derefString(in.TTL))
	if err != nil {
		return ApprovalTokenSpec{}, nil, 0, "", err
	}
	reason := strings.TrimSpace(in.Reason)
	if reason == "" || len([]rune(reason)) > maxApprovalReason {
		return ApprovalTokenSpec{}, nil, 0, "", badApprovalInput("reason is required, at most %d characters", maxApprovalReason)
	}
	return spec, actions, ttl, reason, nil
}

// checkAutoApprove refuses auto_approve where it cannot mean anything safe:
// beside exclude_self (it approves only the requester's own proposals, which
// exclude_self forbids) or on a request scope (that request already exists:
// approve it).
func checkAutoApprove(spec ApprovalTokenSpec, actions []string) error {
	if !slices.Contains(actions, ApprovalActionAutoApprove) {
		return nil
	}
	if spec.ExcludeSelf {
		return badApprovalInput("auto_approve approves only your own proposals, which exclude_self forbids: ask for one or the other")
	}
	if spec.Scope == ApprovalScopeRequest {
		return badApprovalInput("auto_approve is not for scope request: that request already exists, so ask for approve instead")
	}
	return nil
}

func subsetOf(sub, of []string) bool {
	for _, v := range sub {
		if !slices.Contains(of, v) {
			return false
		}
	}
	return true
}

// narrowCap: a granted cap may tighten a requested one, never loosen it.
func narrowCap(name string, requested int64, override *int64) (int64, error) {
	if override == nil {
		return requested, nil
	}
	if *override < 0 {
		return 0, badApprovalInput("%s must be 0 (none) or more", name)
	}
	if requested > 0 && (*override == 0 || *override > requested) {
		return 0, badApprovalInput("%s may narrow the requested %d, not widen it", name, requested)
	}
	return *override, nil
}

// narrowList: a granted filter may tighten a requested one (a non-empty
// subset of it), never drop it.
func narrowList(name string, requested, override []string) ([]string, error) {
	if override == nil {
		return requested, nil
	}
	granted := normalizedList(override)
	if len(requested) > 0 && (len(granted) == 0 || !subsetOf(granted, requested)) {
		return nil, badApprovalInput("%s may narrow the requested %s, not widen it", name, strings.Join(requested, ", "))
	}
	return granted, nil
}

// specReaches reports whether spec's scope (ignoring the explicit opt-in
// rule, accounts and proposers) reaches an operation of provider.
func specReaches(spec ApprovalTokenSpec, operation, provider string) bool {
	switch spec.Scope {
	case ApprovalScopeAllStandard:
		return DelegationTierFor(operation) == DelegationStandard
	case ApprovalScopeProviders:
		return DelegationTierFor(operation) == DelegationStandard && slices.Contains(spec.Providers, provider)
	case ApprovalScopeOperations:
		return slices.Contains(spec.Operations, operation)
	}
	return false
}

// requestTarget is what a request-scoped grant would decide: the mutations
// of the named request, each with its payload, so its tier is the payload's
// (DelegationTierForMutation), not only the operation's.
type requestTarget struct {
	Exists    bool
	Mutations []targetMutation
}

type targetMutation struct {
	Operation string
	Provider  string
	Payload   map[string]any
}

func (m targetMutation) tier() DelegationTier {
	return DelegationTierForMutation(m.Operation, m.Payload)
}

// narrowApprovalGrant turns Zach's approval into the grant: the request as
// asked, narrowed by his overrides, with the explicit opt-in rule applied.
// target is the request a request-scoped grant names (read by the caller).
func narrowApprovalGrant(token ApprovalToken, in ApprovalTokenDecisionInput, target func(string) (requestTarget, error)) (ApprovalTokenSpec, []string, time.Duration, bool, error) {
	req := token.RequestedSpec
	g := req
	if in.Scope != nil {
		scope := strings.TrimSpace(*in.Scope)
		ok := scope == req.Scope ||
			scope == ApprovalScopeRequest ||
			(req.Scope == ApprovalScopeAllStandard && (scope == ApprovalScopeProviders || scope == ApprovalScopeOperations)) ||
			(req.Scope == ApprovalScopeProviders && scope == ApprovalScopeOperations)
		if !ok {
			return g, nil, 0, false, badApprovalInput("scope %s does not narrow the requested scope %s", scope, req.Scope)
		}
		if scope != req.Scope {
			g.Operations, g.Providers, g.RequestID = nil, nil, ""
		}
		g.Scope = scope
	}
	if in.RequestID != nil {
		g.RequestID = strings.TrimSpace(*in.RequestID)
	}
	if req.Scope == ApprovalScopeRequest && g.RequestID != req.RequestID {
		return g, nil, 0, false, badApprovalInput("a request-scoped token may only be granted for the request it named (%s)", req.RequestID)
	}
	var err error
	if in.Operations != nil {
		named := normalizedList(in.Operations)
		if g.Scope == ApprovalScopeOperations && req.Scope == ApprovalScopeOperations && !subsetOf(named, req.Operations) {
			return g, nil, 0, false, badApprovalInput("operations may narrow the requested %s, not widen it", strings.Join(req.Operations, ", "))
		}
		g.Operations = named
	}
	// Narrowed from a broader scope to operations, a grant names only what
	// the asked scope reached: standard operations (of an asked provider,
	// for a providers ask). An explicit opt-in or unclassified operation is
	// grantable only when the agent itself asked for it by name (operations
	// scope, or a request target).
	if g.Scope == ApprovalScopeOperations && req.Scope != ApprovalScopeOperations {
		for _, op := range g.Operations {
			reached := false
			switch req.Scope {
			case ApprovalScopeAllStandard:
				reached = specReaches(req, op, "")
			case ApprovalScopeProviders:
				provider := DelegationProviderOf(op)
				reached = provider != "" && specReaches(req, op, provider)
			}
			if !reached {
				return g, nil, 0, false, badApprovalInput("operation %s is outside the requested %s scope; an approval may narrow what was asked, not add to it", op, req.Scope)
			}
		}
	}
	if in.Providers != nil {
		named := normalizedList(in.Providers)
		if req.Scope == ApprovalScopeProviders && !subsetOf(named, req.Providers) {
			return g, nil, 0, false, badApprovalInput("providers may narrow the requested %s, not widen it", strings.Join(req.Providers, ", "))
		}
		g.Providers = named
	}
	if g.Accounts, err = narrowList("accounts", req.Accounts, in.Accounts); err != nil {
		return g, nil, 0, false, err
	}
	if g.ProposerTokenIDs, err = narrowList("proposer_token_ids", req.ProposerTokenIDs, in.ProposerTokenIDs); err != nil {
		return g, nil, 0, false, err
	}
	if g.ProposerPrincipals, err = narrowList("proposer_principals", req.ProposerPrincipals, in.ProposerPrincipals); err != nil {
		return g, nil, 0, false, err
	}
	if in.ExcludeSelf != nil {
		if req.ExcludeSelf && !*in.ExcludeSelf {
			return g, nil, 0, false, badApprovalInput("exclude_self was asked for and cannot be dropped")
		}
		g.ExcludeSelf = *in.ExcludeSelf
	}
	if g.MaxApprovals, err = narrowCap("max_approvals", req.MaxApprovals, in.MaxApprovals); err != nil {
		return g, nil, 0, false, err
	}
	if g.MaxMutations, err = narrowCap("max_mutations", req.MaxMutations, in.MaxMutations); err != nil {
		return g, nil, 0, false, err
	}
	if g.MaxMutationsPerRequest, err = narrowCap("max_mutations_per_request", req.MaxMutationsPerRequest, in.MaxMutationsPerRequest); err != nil {
		return g, nil, 0, false, err
	}
	actions := token.RequestedActions
	if in.Actions != nil {
		if actions, err = validateApprovalActions(in.Actions); err != nil {
			return g, nil, 0, false, err
		}
		if !subsetOf(actions, token.RequestedActions) {
			return g, nil, 0, false, badApprovalInput("actions may narrow the requested %s, not widen them", strings.Join(token.RequestedActions, ", "))
		}
	}
	ttl := token.RequestedTTL
	if in.TTL != nil {
		if ttl, err = parseApprovalTTL(*in.TTL); err != nil {
			return g, nil, 0, false, err
		}
		if ttl > token.RequestedTTL {
			return g, nil, 0, false, badApprovalInput("ttl may shorten the requested %s, not lengthen it", token.RequestedTTL)
		}
	}

	// The explicit opt-in rule: such an operation is granted only when the
	// approval itself names it and confirms the risk. Asked-for operations
	// the approval does not name are dropped.
	named := map[string]bool{}
	if in.Operations != nil {
		for _, op := range normalizedList(in.Operations) {
			named[op] = true
		}
	}
	// A standard operation's escalated payloads are granted only when the
	// approval names it (in high_risk_operations, or — when
	// high_risk_operations is omitted — in operations) and confirms the risk,
	// and only for an operation the agent itself asked for by name. When
	// high_risk_operations is explicitly provided (including an empty []),
	// ONLY the operations it names escalate so an explicit opt-in operation
	// in the same grant never silently escalates a standard operation whose
	// payload toggle was left unchecked.
	escalationNamed := map[string]bool{}
	if in.HighRiskOperations == nil {
		for op := range named {
			escalationNamed[op] = true
		}
	} else if len(in.HighRiskOperations) > 0 {
		if g.Scope != ApprovalScopeOperations || req.Scope != ApprovalScopeOperations {
			return g, nil, 0, false, badApprovalInput("high_risk_operations is only for a token the agent asked for with scope operations")
		}
		if !in.ConfirmedHighRisk {
			return g, nil, 0, false, badApprovalInput("high_risk_operations needs confirmed_high_risk true")
		}
		for _, op := range normalizedList(in.HighRiskOperations) {
			if !slices.Contains(g.Operations, op) {
				return g, nil, 0, false, badApprovalInput("high_risk_operations may only name operations this grant names, not %s", op)
			}
			if !delegationEscalates(op) {
				return g, nil, 0, false, badApprovalInput("%s has no escalated payloads to confirm", op)
			}
			escalationNamed[op] = true
		}
	}
	confirmed := false
	var highRisk []string
	switch g.Scope {
	case ApprovalScopeOperations:
		var kept []string
		for _, op := range g.Operations {
			if DelegationTierFor(op) != DelegationExplicitOptIn {
				kept = append(kept, op)
				// A standard operation named and confirmed also covers its
				// payloads that escalate it (a calendar event that emails
				// its attendees, a folder created already shared).
				if req.Scope == ApprovalScopeOperations && escalationNamed[op] && in.ConfirmedHighRisk && delegationEscalates(op) {
					confirmed = true
					highRisk = append(highRisk, op)
				}
				continue
			}
			switch {
			case named[op] && in.ConfirmedHighRisk:
				kept = append(kept, op)
				confirmed = true
			case named[op]:
				return g, nil, 0, false, badApprovalInput("%s is an explicit opt-in operation: approve it with confirmed_high_risk true, or leave it out", op)
			}
		}
		if len(kept) == 0 {
			return g, nil, 0, false, badApprovalInput("nothing grantable remains: every requested operation is explicit opt-in; name them in operations with confirmed_high_risk true to grant them")
		}
		g.Operations = kept
	case ApprovalScopeRequest:
		t, err := target(g.RequestID)
		if err != nil {
			return g, nil, 0, false, err
		}
		if !t.Exists {
			return g, nil, 0, false, badApprovalInput("no mutation request %s", g.RequestID)
		}
		var acknowledged []string
		for _, m := range t.Mutations {
			op := m.Operation
			switch m.tier() {
			case DelegationForbidden:
				return g, nil, 0, false, badApprovalInput("request %s contains %s, which is never delegable", g.RequestID, op)
			case DelegationExplicitOptIn:
				if !named[op] || !in.ConfirmedHighRisk {
					why := DelegationReasonForMutation(op, m.Payload)
					if why == "" {
						why = op + " is an explicit opt-in operation"
					}
					return g, nil, 0, false, badApprovalInput("request %s contains %s (%s): name it in operations with confirmed_high_risk true to grant it", g.RequestID, op, why)
				}
				if !slices.Contains(acknowledged, op) {
					acknowledged = append(acknowledged, op)
				}
				if DelegationTierFor(op) == DelegationStandard {
					highRisk = append(highRisk, op)
				}
				confirmed = true
			case DelegationStandard:
			}
		}
		// A narrowed-to-request grant reaches only what the asked scope did.
		if req.Scope != ApprovalScopeRequest {
			for _, m := range t.Mutations {
				op := m.Operation
				if m.tier() == DelegationExplicitOptIn {
					if !slices.Contains(req.Operations, op) {
						return g, nil, 0, false, badApprovalInput("request %s contains %s, which the agent did not ask for", g.RequestID, op)
					}
					continue
				}
				if !specReaches(req, op, m.Provider) {
					return g, nil, 0, false, badApprovalInput("request %s contains %s, outside the requested scope", g.RequestID, op)
				}
			}
		}
		sort.Strings(acknowledged)
		g.Operations = acknowledged
	}
	g.HighRiskOperations = normalizedList(highRisk)
	// Last, once the granted operations are settled: a grant narrowed to one
	// request keeps every asked limit, and one narrowed to fewer operations
	// loses only the limits of those it no longer reaches.
	if g.Constraints, err = narrowConstraints(req.Constraints, in.Constraints, func(op string) bool {
		return g.Scope == ApprovalScopeRequest || slices.Contains(g.Operations, op)
	}); err != nil {
		return g, nil, 0, false, err
	}
	if g.ExcludeSelf && token.RequestedByTokenID == "" {
		return g, nil, 0, false, badApprovalInput("exclude_self needs an issued agent token: this request was made with the master secret, so there is no requester to exclude")
	}
	if err := checkAutoApprove(g, actions); err != nil {
		return g, nil, 0, false, err
	}
	if slices.Contains(actions, ApprovalActionAutoApprove) && token.RequestedByTokenID == "" {
		return g, nil, 0, false, badApprovalInput("auto_approve needs an issued agent token: this request was made with the master secret, whose proposals no token approves")
	}
	g, err = validateApprovalSpec(g)
	if err != nil {
		return g, nil, 0, false, err
	}
	return g, actions, ttl, confirmed, nil
}

// requestFacts is what a token decides on: a request and its mutations.
type requestFacts struct {
	ID                   string
	Status               string
	Revision             int64
	RequestedByTokenID   string
	RequestedByPrincipal string
	// ProposerParentTokenID is the issuer that minted the proposing token
	// (private.app_access_tokens.parent_token_id), "" when none.
	ProposerParentTokenID string
	Mutations             []mutationFact
}

type mutationFact struct {
	ID        string
	Provider  string
	Operation string
	Account   string
	Status    string
	Error     string
	NotBefore time.Time
	Payload   map[string]any
}

func (f requestFacts) pending() []mutationFact {
	var out []mutationFact
	for _, m := range f.Mutations {
		if m.Status == "pending_review" {
			out = append(out, m)
		}
	}
	return out
}

// approvalTokenRefusals is every reason token may not take action on the
// request (restoreID: the mutation a trim restore puts back). The same
// function marks a list row ineligible and refuses under the locks. An empty
// action checks only what every action needs.
func approvalTokenRefusals(token ApprovalToken, f requestFacts, action, restoreID string, now time.Time) []string {
	var reasons []string
	if status := token.EffectiveStatus(now); status != ApprovalTokenActive {
		reasons = append(reasons, "approval token is "+status)
	}
	g := token.GrantedSpec
	if action != "" && !slices.Contains(token.GrantedActions, action) {
		reasons = append(reasons, "this token is not granted "+action)
	}
	if action == ApprovalActionAutoApprove {
		if token.RequestedByPrincipal != "" {
			if f.RequestedByPrincipal != token.RequestedByPrincipal {
				reasons = append(reasons, "auto_approve covers only proposals made by "+token.RequestedByPrincipal)
			}
		} else if f.RequestedByPrincipal != "" || token.RequestedByTokenID == "" || token.RequestedByTokenID != f.RequestedByTokenID {
			reasons = append(reasons, "auto_approve covers only proposals made by the token that asked for it")
		}
	}
	reasons = append(reasons, approvalTokenScopeRefusals(token, f, restoreID)...)
	if action == ApprovalActionApprove || action == ApprovalActionAutoApprove {
		pending := f.pending()
		for _, m := range pending {
			if m.NotBefore.After(token.ExpiresAt) {
				reasons = append(reasons, fmt.Sprintf("mutation %s is scheduled for %s, after this token expires", m.ID, m.NotBefore.UTC().Format(time.RFC3339)))
			}
		}
		n := int64(len(pending))
		if g.MaxMutationsPerRequest > 0 && n > g.MaxMutationsPerRequest {
			reasons = append(reasons, fmt.Sprintf("the request has %d pending mutations; this token approves at most %d per request", n, g.MaxMutationsPerRequest))
		}
		if g.MaxApprovals > 0 && token.ApprovalsUsed >= g.MaxApprovals {
			reasons = append(reasons, fmt.Sprintf("this token has used all %d approvals", g.MaxApprovals))
		}
		if g.MaxMutations > 0 && token.MutationsUsed+n > g.MaxMutations {
			reasons = append(reasons, fmt.Sprintf("approving %d more mutations would pass this token's cap of %d (%d used)", n, g.MaxMutations, token.MutationsUsed))
		}
	}
	return reasons
}

// approvalTokenScopeRefusals is every reason the request lies outside what
// the grant reaches, whatever the token's state or budget: the request it
// names, the proposers, exclude_self, and every mutation's tier, operation
// and account. The token surface shows a token only the requests inside it.
func approvalTokenScopeRefusals(token ApprovalToken, f requestFacts, restoreID string) []string {
	var reasons []string
	g := token.GrantedSpec
	if g.Scope == ApprovalScopeRequest && f.ID != g.RequestID {
		reasons = append(reasons, "this token reaches only request "+g.RequestID)
	}
	if len(g.ProposerTokenIDs) > 0 && !slices.Contains(g.ProposerTokenIDs, f.RequestedByTokenID) {
		reasons = append(reasons, "the request was not proposed by a token this grant names")
	}
	if len(g.ProposerPrincipals) > 0 && !slices.Contains(g.ProposerPrincipals, f.RequestedByPrincipal) {
		reasons = append(reasons, "the request was not proposed by a principal this grant names")
	}
	if strings.HasPrefix(token.RequestedByPrincipal, auth.BotPrincipalPrefix) && len(g.ProposerPrincipals) == 0 && g.Scope != ApprovalScopeRequest {
		if f.RequestedByPrincipal != token.RequestedByPrincipal {
			reasons = append(reasons, fmt.Sprintf("this token is bound to %s and may not decide another bot's request unless proposer_principals names it", token.RequestedByPrincipal))
		}
	} else if token.RequestedByPrincipal != "" && len(g.ProposerPrincipals) == 0 && len(g.ProposerTokenIDs) == 0 && !g.ExcludeSelf && g.Scope != ApprovalScopeRequest {
		if f.RequestedByPrincipal != token.RequestedByPrincipal {
			reasons = append(reasons, fmt.Sprintf("this token is bound to %s and may not decide another principal's request unless proposer_principals names it", token.RequestedByPrincipal))
		}
	}
	if g.ExcludeSelf && proposedBySelf(token, f) {
		reasons = append(reasons, "exclude_self: this token may not decide a request proposed by its own requester, the same workflow, a token from the same issuer, or no proposing token at all")
	}
	// Every mutation the request still carries, so a batch cannot smuggle an
	// out-of-scope mutation in beside in-scope ones.
	for _, m := range f.Mutations {
		if m.Status == "rejected" && m.Error == removalError && m.ID != restoreID {
			continue
		}
		if reason := grantMutationRefusal(token, m); reason != "" {
			reasons = append(reasons, reason)
		}
	}
	return reasons
}

// proposedBySelf is exclude_self's test: the request has no proposing
// token (fail closed), or was proposed by the token that asked for this
// approval token, by the same workflow principal, or by a token in the same
// issuer chain (one minted the other, or one issuer minted both).
// RequesterParentTokenID is filled in by the store.
func proposedBySelf(token ApprovalToken, f requestFacts) bool {
	proposer, requester := f.RequestedByTokenID, token.RequestedByTokenID
	if proposer == "" || requester == "" || proposer == requester {
		return true
	}
	if token.RequestedByPrincipal != "" && f.RequestedByPrincipal == token.RequestedByPrincipal {
		return true
	}
	proposerParent, requesterParent := f.ProposerParentTokenID, token.RequesterParentTokenID
	return (proposerParent != "" && (proposerParent == requester || proposerParent == requesterParent)) ||
		(requesterParent != "" && requesterParent == proposer)
}

// grantScopeFilter keeps the mutations token's grant covers, so the token
// surface never returns the payload, preview, result or email view of one it
// does not (a forbidden or out-of-scope step a reviewer removed before the
// request came into scope).
func grantScopeFilter(token ApprovalToken) func(Mutation) bool {
	return func(m Mutation) bool { return mutationInGrantScope(token, m) }
}

// mutationInGrantScope reports whether token's grant covers m.
func mutationInGrantScope(token ApprovalToken, m Mutation) bool {
	return grantMutationRefusal(token, mutationFact{
		ID:        m.ID,
		Provider:  m.Provider,
		Operation: m.Operation,
		Account:   m.Account,
		Status:    m.Status,
		Error:     m.Error,
		NotBefore: m.NotBefore,
		Payload:   m.Payload,
	}) == ""
}

// grantMutationRefusal is why the grant does not reach one mutation, or "".
// The tier is the mutation's own (DelegationTierForMutation): a standard
// operation whose payload mails, shares or deletes is explicit opt-in.
func grantMutationRefusal(token ApprovalToken, m mutationFact) string {
	g := token.GrantedSpec
	switch DelegationTierForMutation(m.Operation, m.Payload) {
	case DelegationForbidden:
		return fmt.Sprintf("mutation %s is %s, which is never delegable", m.ID, m.Operation)
	case DelegationExplicitOptIn:
		escalated := DelegationTierFor(m.Operation) == DelegationStandard
		if (g.Scope != ApprovalScopeOperations && g.Scope != ApprovalScopeRequest) || !token.ConfirmedHighRisk ||
			!slices.Contains(g.Operations, m.Operation) || (escalated && !slices.Contains(g.HighRiskOperations, m.Operation)) {
			if why := DelegationReasonForMutation(m.Operation, m.Payload); why != "" {
				return fmt.Sprintf("mutation %s: %s, which this grant does not confirm", m.ID, why)
			}
			return fmt.Sprintf("mutation %s is %s, an explicit opt-in operation this grant does not name", m.ID, m.Operation)
		}
	case DelegationStandard:
		if g.Scope != ApprovalScopeRequest && !specReaches(g, m.Operation, m.Provider) {
			return fmt.Sprintf("mutation %s (%s) is outside this token's scope", m.ID, m.Operation)
		}
	}
	if len(g.Accounts) > 0 && !slices.Contains(g.Accounts, m.Account) {
		return fmt.Sprintf("mutation %s is on account %s, which this grant does not name", m.ID, m.Account)
	}
	if why := constraintRefusal(g.Constraints, m.Operation, m.Payload); why != "" {
		return fmt.Sprintf("mutation %s: %s", m.ID, why)
	}
	return ""
}

// Credentials.

func newApprovalTokenID() (string, error) {
	var b [10]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return strings.ToLower(base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(b[:])), nil
}

func newApprovalSecret() (string, error) {
	var b [32]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

func hashApprovalSecret(secret string) string {
	sum := sha256.Sum256([]byte(secret))
	return hex.EncodeToString(sum[:])
}

func approvalSecretMatches(storedHash, secret string) bool {
	if storedHash == "" || secret == "" {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(storedHash), []byte(hashApprovalSecret(secret))) == 1
}

// parseApprovalCredential splits <prefix><id>_<secret>.
func parseApprovalCredential(raw, prefix string) (string, string, bool) {
	rest, ok := strings.CutPrefix(strings.TrimSpace(raw), prefix)
	if !ok {
		return "", "", false
	}
	id, secret, ok := strings.Cut(rest, "_")
	if !ok || len(id) != 16 || len(secret) != 64 {
		return "", "", false
	}
	return id, secret, true
}

// errApprovalTokenUnknown is a credential naming no token.
var errApprovalTokenUnknown = errors.New("invalid approval token")

// approvalTokenRequesterLabel names who asked for a token, from the
// authenticated identity recorded with the request (never its free text):
// [workflow:<id>], [bot:<id>], [agent token <id prefix>] or [root].
func approvalTokenRequesterLabel(t ApprovalToken) string {
	switch {
	case t.RequestedByPrincipal != "":
		return "[" + t.RequestedByPrincipal + "]"
	case t.RequestedByTokenID != "":
		id := t.RequestedByTokenID
		if r := []rune(id); len(r) > 12 {
			id = string(r[:12])
		}
		return "[agent token " + id + "]"
	}
	return "[root]"
}
