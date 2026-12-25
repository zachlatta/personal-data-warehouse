package mutations

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/auth"
)

// The three HTTP surfaces of approval tokens (approval_tokens.go):
//
//   - ApprovalTokenRequestsPath, behind the static bearer: an agent asks for
//     a token and claims it.
//   - ApprovalTokensAdminPath, behind the static bearer and CanReview: Zach
//     lists, approves (narrowing), denies and revokes.
//   - ApprovalTokenPath, behind RequireApprovalToken only: the token decides.

// approvalTokenStore is what the Postgres store provides for tokens.
type approvalTokenStore interface {
	CreateApprovalTokenRequest(ctx context.Context, in newApprovalTokenRow, now time.Time) (ApprovalToken, string, error)
	GetApprovalToken(ctx context.Context, id string) (ApprovalToken, error)
	ListApprovalTokens(ctx context.Context, statuses []string, limit int) ([]ApprovalToken, error)
	ApprovalTokenUses(ctx context.Context, tokenID string, limit int) ([]ApprovalTokenUse, error)
	CountUnclaimedApprovedRequestsForToken(ctx context.Context, tokenID string) (int, error)
	ApprovalTokenTarget(ctx context.Context, requestID string) ([]ApprovalTokenTargetOperation, bool, error)
	ApprovalTargetNames(ctx context.Context, specs ...ApprovalTokenSpec) map[string][]string
	CountInlineSecretFailures(ctx context.Context, tokenID string) (int, error)
	CountGlobalInlineSecretFailures(ctx context.Context, now time.Time) (int, error)
	CheckInlineSecret(ctx context.Context, tokenID, detail string, match func() bool, now time.Time) (InlineSecretCheck, error)
	ApprovalTokenIDsWithPrefix(ctx context.Context, prefix string, owner ApprovalTokenOwner) ([]string, error)
	ApproveApprovalToken(ctx context.Context, id string, in ApprovalTokenDecisionInput, decidedBy string, now time.Time) (ApprovalToken, error)
	DenyApprovalToken(ctx context.Context, id, decidedBy, via, note string, now time.Time) (ApprovalToken, error)
	RevokeApprovalToken(ctx context.Context, id, by, reason string, now time.Time) (ApprovalToken, error)
	AssignApprovalTokenPrincipal(ctx context.Context, id string, in AssignPrincipalInput, actor string, now time.Time) (ApprovalToken, error)
	WithdrawApprovalToken(ctx context.Context, id string, in ApprovalTokenWithdrawInput, owner ApprovalTokenOwner, now time.Time) (ApprovalToken, error)
	ClaimApprovalToken(ctx context.Context, id, claimSecret string, claimer ApprovalTokenClaimer, now time.Time) (ApprovalToken, string, error)
	AuthenticateApprovalToken(ctx context.Context, raw string, now time.Time) (ApprovalToken, error)
	RecordApprovalTokenAttempt(ctx context.Context, tokenID, outcome, detail string, now time.Time) error
	RequestStandings(ctx context.Context, token ApprovalToken, ids []string, now time.Time) (map[string]RequestStanding, error)
	UseApprovalToken(ctx context.Context, tokenID string, in ApprovalTokenActionInput, now time.Time) (ApprovalTokenActionResult, error)
}

// ApprovalTokenHooks are the push alerts: Requested when an agent asks
// (Zach has something to review), Withdrawn when an agent takes back or
// replaces a pending ask (replaces the pending review alert with a quiet
// one), and Approved after a token approves a request, on its surface or by
// auto_approve as it is proposed (a quiet alert of what was decided for
// him). None may block.
type ApprovalTokenHooks struct {
	Requested func(context.Context, ApprovalTokenAsk)
	Withdrawn func(context.Context, ApprovalToken)
	Approved  func(context.Context, ApprovalToken, Request)
}

// ApprovalTokenAsk is a new request as its alert shows it: the token, the
// authenticated requester, and whether it reaches an explicit opt-in
// operation, judged by payload for a request-scoped ask.
type ApprovalTokenAsk struct {
	Token     ApprovalToken
	Requester string // approvalTokenRequesterLabel: [workflow:<id>], [bot:<id>], [agent token <id>] or [root]
	HighRisk  []string
}

// approvalTokenAskOf builds the alert's view of a new request.
func approvalTokenAskOf(ctx context.Context, store approvalTokenStore, token ApprovalToken) ApprovalTokenAsk {
	ask := ApprovalTokenAsk{Token: token, Requester: approvalTokenRequesterLabel(token), HighRisk: grantedHighRisk(token.RequestedSpec)}
	if token.RequestedSpec.Scope == ApprovalScopeRequest {
		// Unreadable targets alert as high risk: the review shows the rest.
		ops, _, err := store.ApprovalTokenTarget(ctx, token.RequestedSpec.RequestID)
		if err != nil {
			ask.HighRisk = append(ask.HighRisk, "request "+token.RequestedSpec.RequestID)
		}
		for _, op := range ops {
			if op.Tier != DelegationStandard {
				ask.HighRisk = append(ask.HighRisk, op.Operation)
			}
		}
	}
	ask.HighRisk = normalizedList(ask.HighRisk)
	return ask
}

// approvalTokensDisabled answers 403 when the kill switch is off. Reading,
// denying and revoking stay open so Zach can work an incident.
func approvalTokensDisabled(w http.ResponseWriter) bool {
	if ApprovalTokensEnabled() {
		return false
	}
	apiError(w, http.StatusForbidden, "approval tokens are switched off ("+ApprovalTokensEnabledEnv+"=0): no token can be asked for, claimed, approved or used; list, deny and revoke still work")
	return true
}

// SetApprovalTokenHooks installs the push alerts.
func (s *Service) SetApprovalTokenHooks(hooks ApprovalTokenHooks) {
	if s == nil {
		return
	}
	s.approvalTokenHooks = hooks
}

// RegisterApprovalTokenRoutes mounts the request/claim surface behind the
// static bearer and the token's own surface behind RequireApprovalToken.
func (s *Service) RegisterApprovalTokenRoutes(mux *http.ServeMux, requireStatic func(http.Handler) http.Handler) {
	mux.Handle(ApprovalTokenRequestsPath, requireStatic(http.HandlerFunc(s.apiApprovalTokenRequests)))
	mux.Handle(ApprovalTokenRequestsPath+"/", requireStatic(http.HandlerFunc(s.apiApprovalTokenRequests)))
	surface := s.RequireApprovalToken(http.HandlerFunc(s.apiApprovalTokenSurface))
	mux.Handle(ApprovalTokenPath, surface)
	mux.Handle(ApprovalTokenPath+"/", surface)
}

func (s *Service) approvalTokens() (approvalTokenStore, bool) {
	if s == nil || s.store == nil {
		return nil, false
	}
	store, ok := s.store.(approvalTokenStore)
	return store, ok
}

func (s *Service) approvalTokenReviewURL(id string) string {
	return s.cfg.BaseURL + ApprovalTokenReviewRoute + url.PathEscape(id)
}

// decodeStrictJSON decodes a body, refusing unknown fields. An empty body
// is allowed only when optional.
func decodeStrictJSON(r *http.Request, into any, optional bool) error {
	raw, err := io.ReadAll(io.LimitReader(r.Body, 64<<10+1))
	if err != nil {
		return err
	}
	if len(raw) > 64<<10 {
		return errors.New("JSON body too large")
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		if optional {
			return nil
		}
		return errors.New("a JSON body is required")
	}
	return decodeStrictBytes(string(raw), into)
}

// apiApprovalTokenError maps the token errors to their status.
func apiApprovalTokenError(w http.ResponseWriter, err error) {
	var input *ApprovalTokenInputError
	var refusal *ApprovalTokenRefusal
	var authErr *ApprovalTokenAuthError
	switch {
	case errors.As(err, &input):
		apiError(w, input.Status, input.Message)
	case errors.As(err, &refusal):
		if refusal.OutOfScope {
			apiError(w, refusal.Status, approvalTokenOutOfScopeMessage)
			return
		}
		apiJSON(w, refusal.Status, map[string]any{"error": refusal.Error(), "reasons": refusal.Reasons})
	case errors.As(err, &authErr):
		apiError(w, authErr.Status, authErr.Message)
	case errors.Is(err, ErrApprovalTokenNotFound):
		apiError(w, http.StatusNotFound, err.Error())
	default:
		apiError(w, http.StatusInternalServerError, err.Error())
	}
}

// apiApprovalTokenRequests serves POST /api/approval-token-requests,
// POST /api/approval-token-requests/{id}/claim and
// POST /api/approval-token-requests/{id}/withdraw.
func (s *Service) apiApprovalTokenRequests(w http.ResponseWriter, r *http.Request) {
	store, ok := s.approvalTokens()
	if !ok {
		apiError(w, http.StatusServiceUnavailable, "approval tokens need the Postgres store")
		return
	}
	principal, ok := auth.PrincipalFromContext(r.Context())
	if !ok {
		apiError(w, http.StatusUnauthorized, "missing bearer principal")
		return
	}
	if r.Method != http.MethodPost {
		apiError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	rest := strings.Trim(strings.TrimPrefix(r.URL.Path, ApprovalTokenRequestsPath), "/")
	now := s.now().UTC()
	if rest == "" {
		if approvalTokensDisabled(w) {
			return
		}
		var in ApprovalTokenRequestInput
		if err := decodeStrictJSON(r, &in, false); err != nil {
			apiError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
			return
		}
		spec, actions, ttl, reason, err := parseApprovalTokenRequest(in)
		if err != nil {
			apiApprovalTokenError(w, err)
			return
		}
		replacesID, replacesReason, err := validateApprovalTokenReplacement(in.ReplacesTokenID, in.ReplacesReason)
		if err != nil {
			apiApprovalTokenError(w, err)
			return
		}
		token, claimSecret, err := store.CreateApprovalTokenRequest(r.Context(), newApprovalTokenRow{
			Client: principal.ClientName, TokenID: principal.TokenID, Principal: principal.ParentPrincipal,
			IsRoot: principal.Scope == auth.ScopeRoot && principal.TokenID == "",
			Reason: reason, ReplacesTokenID: replacesID, ReplacesReason: replacesReason,
			Spec: spec, Actions: actions, TTL: ttl,
		}, now)
		if err != nil {
			apiApprovalTokenError(w, err)
			return
		}
		if hook := s.approvalTokenHooks.Requested; hook != nil {
			ctx := context.WithoutCancel(r.Context())
			hook(ctx, approvalTokenAskOf(ctx, store, token))
		}
		resp := map[string]any{
			"id":                 token.ID,
			"status":             ApprovalTokenPending,
			"claim_secret":       claimSecret,
			"review_url":         s.approvalTokenReviewURL(token.ID),
			"request_expires_at": nullableTime(token.RequestExpiresAt),
			"token":              token.JSON(now),
		}
		if token.ReplacesTokenID != "" {
			resp["replaced_token_id"] = token.ReplacesTokenID
			if replaced, rerr := store.GetApprovalToken(r.Context(), token.ReplacesTokenID); rerr == nil {
				resp["replaced_token_status"] = replaced.EffectiveStatus(now)
				// Only fire Withdrawn when this request actually withdrew a
				// pending predecessor (withdrawn_at and updated_at were
				// stamped together in the same transaction).
				if replaced.Status == ApprovalTokenWithdrawn && isSet(replaced.WithdrawnAt) && replaced.WithdrawnAt.Equal(replaced.UpdatedAt) {
					if hook := s.approvalTokenHooks.Withdrawn; hook != nil {
						hook(context.WithoutCancel(r.Context()), replaced)
					}
				}
			}
		}
		apiJSON(w, http.StatusCreated, resp)
		return
	}
	parts := strings.Split(rest, "/")
	if len(parts) != 2 {
		http.NotFound(w, r)
		return
	}
	switch parts[1] {
	case "withdraw":
		// Withdrawing removes a pending ask rather than creating or exercising
		// authority, so it stays open even when the kill switch is off.
		var body struct {
			Reason            string `json:"reason"`
			ReplacedByTokenID string `json:"replaced_by_token_id"`
		}
		if err := decodeStrictJSON(r, &body, false); err != nil {
			apiError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
			return
		}
		owner := ApprovalTokenOwner{TokenID: principal.TokenID, Principal: principal.ParentPrincipal, Root: principal.Scope == auth.ScopeRoot && principal.TokenID == ""}
		token, err := store.WithdrawApprovalToken(r.Context(), parts[0], ApprovalTokenWithdrawInput{
			Reason:            body.Reason,
			ReplacedByTokenID: body.ReplacedByTokenID,
			Actor:             principal.ClientName,
		}, owner, now)
		if err != nil {
			apiApprovalTokenError(w, err)
			return
		}
		if hook := s.approvalTokenHooks.Withdrawn; hook != nil {
			hook(context.WithoutCancel(r.Context()), token)
		}
		apiJSON(w, http.StatusOK, map[string]any{"approval_token": token.JSON(now)})
	case "claim":
		if approvalTokensDisabled(w) {
			return
		}
		var body struct {
			ClaimSecret string `json:"claim_secret"`
		}
		if err := decodeStrictJSON(r, &body, false); err != nil {
			apiError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
			return
		}
		claimer := ApprovalTokenClaimer{TokenID: principal.TokenID, Principal: principal.ParentPrincipal, IsRoot: principal.Scope == auth.ScopeRoot}
		token, raw, err := store.ClaimApprovalToken(r.Context(), parts[0], body.ClaimSecret, claimer, now)
		if errors.Is(err, ErrApprovalTokenPending) {
			apiJSON(w, http.StatusAccepted, map[string]any{
				"id":                 token.ID,
				"status":             ApprovalTokenPending,
				"request_expires_at": nullableTime(token.RequestExpiresAt),
				"review_url":         s.approvalTokenReviewURL(token.ID),
			})
			return
		}
		if err != nil {
			apiApprovalTokenError(w, err)
			return
		}
		apiJSON(w, http.StatusOK, map[string]any{
			"token":        raw,
			"token_prefix": token.TokenPrefix,
			"id":           token.ID,
			"status":       ApprovalTokenActive,
			"expires_at":   nullableTime(token.ExpiresAt),
			"grant":        token.JSON(now),
		})
	default:
		http.NotFound(w, r)
	}
}

// apiApprovalTokensAdmin is Zach's review of token requests.
func (s *Service) apiApprovalTokensAdmin(w http.ResponseWriter, r *http.Request) {
	if !requestCanReview(r) {
		apiError(w, http.StatusForbidden, "only Zach's web or phone session can review approval tokens")
		return
	}
	store, ok := s.approvalTokens()
	if !ok {
		apiError(w, http.StatusServiceUnavailable, "approval tokens need the Postgres store")
		return
	}
	now := s.now().UTC()
	rest := strings.Trim(strings.TrimPrefix(r.URL.Path, ApprovalTokensAdminPath), "/")
	if r.Method == http.MethodPost && !s.allowWebInlineOrigin(w, r) {
		return
	}
	actor := apiReviewerActorPrefix + strings.TrimSpace(r.Header.Get("X-PDW-Client"))
	if actor == apiReviewerActorPrefix {
		actor = apiReviewerActorPrefix + auth.ClientNameFromContext(r.Context())
	}
	if rest == "" {
		if r.Method != http.MethodGet {
			apiError(w, http.StatusMethodNotAllowed, "method not allowed")
			return
		}
		limit := 50
		if raw := strings.TrimSpace(r.URL.Query().Get("limit")); raw != "" {
			n, err := strconv.Atoi(raw)
			if err != nil || n <= 0 || n > apiMaxListLimit {
				apiError(w, http.StatusBadRequest, "limit must be between 1 and "+strconv.Itoa(apiMaxListLimit))
				return
			}
			limit = n
		}
		var statuses []string
		for _, status := range strings.Split(r.URL.Query().Get("status"), ",") {
			if status = strings.TrimSpace(status); status != "" {
				if !apiStatusPattern.MatchString(status) {
					apiError(w, http.StatusBadRequest, "malformed status "+status)
					return
				}
				statuses = append(statuses, status)
			}
		}
		tokens, err := store.ListApprovalTokens(r.Context(), statuses, limit)
		if err != nil {
			apiError(w, http.StatusInternalServerError, err.Error())
			return
		}
		items := make([]map[string]any, 0, len(tokens))
		for _, token := range tokens {
			items = append(items, token.JSON(now))
		}
		apiJSON(w, http.StatusOK, map[string]any{"approval_tokens": items})
		return
	}
	parts := strings.Split(rest, "/")
	id := parts[0]
	switch {
	case len(parts) == 1 && r.Method == http.MethodGet:
		detail, err := approvalTokenDetail(r.Context(), store, id, now)
		if err != nil {
			apiApprovalTokenError(w, err)
			return
		}
		apiJSON(w, http.StatusOK, detail)
	case len(parts) == 2 && parts[1] == "approve" && r.Method == http.MethodPost:
		if approvalTokensDisabled(w) {
			return
		}
		var in ApprovalTokenDecisionInput
		if err := decodeStrictJSON(r, &in, true); err != nil {
			apiError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
			return
		}
		token, err := store.ApproveApprovalToken(r.Context(), id, in, actor, now)
		if err != nil {
			apiApprovalTokenError(w, err)
			return
		}
		apiJSON(w, http.StatusOK, map[string]any{"approval_token": token.JSON(now)})
	case len(parts) == 2 && parts[1] == "deny" && r.Method == http.MethodPost:
		var body struct {
			Note       string `json:"note"`
			DecidedVia string `json:"decided_via"`
		}
		if err := decodeStrictJSON(r, &body, true); err != nil {
			apiError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
			return
		}
		token, err := store.DenyApprovalToken(r.Context(), id, actor, strings.TrimSpace(body.DecidedVia), strings.TrimSpace(body.Note), now)
		if err != nil {
			apiApprovalTokenError(w, err)
			return
		}
		apiJSON(w, http.StatusOK, map[string]any{"approval_token": token.JSON(now)})
	case len(parts) == 2 && parts[1] == "revoke" && r.Method == http.MethodPost:
		var body struct {
			Reason string `json:"reason"`
		}
		if err := decodeStrictJSON(r, &body, true); err != nil {
			apiError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
			return
		}
		token, err := store.RevokeApprovalToken(r.Context(), id, actor, strings.TrimSpace(body.Reason), now)
		if err != nil {
			apiApprovalTokenError(w, err)
			return
		}
		apiJSON(w, http.StatusOK, map[string]any{"approval_token": token.JSON(now)})
	case len(parts) == 2 && parts[1] == "assign-principal" && r.Method == http.MethodPost:
		var body AssignPrincipalInput
		if err := decodeStrictJSON(r, &body, false); err != nil {
			apiError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
			return
		}
		token, err := store.AssignApprovalTokenPrincipal(r.Context(), id, body, actor, now)
		if err != nil {
			apiApprovalTokenError(w, err)
			return
		}
		apiJSON(w, http.StatusOK, map[string]any{"approval_token": token.JSON(now)})
	default:
		http.NotFound(w, r)
	}
}

// webInline reports whether a call comes from a page of PDW shown in a frame.
func webInline(r *http.Request) bool {
	return strings.EqualFold(strings.TrimSpace(r.Header.Get("X-PDW-Client")), "web-inline")
}

// allowWebInlineOrigin pins a decision sent from the inline frame (X-PDW-Client
// web-inline, or any browser request carrying Origin) to PDW's own origin:
// never "null", never another site. The phone and the CLI send no Origin.
func (s *Service) allowWebInlineOrigin(w http.ResponseWriter, r *http.Request) bool {
	origin := r.Header.Get("Origin")
	if !webInline(r) && origin == "" {
		return true
	}
	pdw := s.origin()
	if pdw != "" && origin == pdw {
		return true
	}
	// Without a configured public URL, PDW's origin is the host it answered on.
	if parsed, err := url.Parse(origin); pdw == "" && origin != "null" && err == nil && parsed.Host != "" && parsed.Host == r.Host {
		return true
	}
	apiError(w, http.StatusForbidden, "a browser decision must come from PDW's own origin")
	return false
}

// approvalTokenDetail is the review's read of one token: the token, its
// audit log, the delegation tiers the narrowing form offers, the operations
// of the request a request-scoped token names, the contact names behind the
// targets it is limited to (target_names), and
// unclaimed_approved_requests_count, the requests this token approved that
// no worker has claimed yet, which revoking it now sends back to review.
func approvalTokenDetail(ctx context.Context, store approvalTokenStore, id string, now time.Time) (map[string]any, error) {
	token, err := store.GetApprovalToken(ctx, id)
	if err != nil {
		return nil, err
	}
	uses, err := store.ApprovalTokenUses(ctx, id, 50)
	if err != nil {
		return nil, err
	}
	unclaimedRequests, err := store.CountUnclaimedApprovedRequestsForToken(ctx, id)
	if err != nil {
		return nil, err
	}
	detail := map[string]any{
		"approval_token":                    token.JSON(now),
		"uses":                              uses,
		"unclaimed_approved_requests_count": unclaimedRequests,
		"delegation_tiers":                  DelegationCatalog(),
		"target_request":                    nil,
		"target_names":                      store.ApprovalTargetNames(ctx, token.RequestedSpec, token.GrantedSpec),
	}
	if token.RequestedSpec.Scope == ApprovalScopeRequest {
		ops, exists, err := store.ApprovalTokenTarget(ctx, token.RequestedSpec.RequestID)
		if err != nil {
			return nil, err
		}
		detail["target_request"] = map[string]any{"id": token.RequestedSpec.RequestID, "exists": exists, "operations": ops}
	}
	return detail, nil
}

type approvalTokenContextKey struct{}

type approvalTokenCaller struct {
	token  ApprovalToken
	client string
}

// RequireApprovalToken authenticates "Bearer <client>:pdwat_<id>_<secret>"
// and nothing else: no master secret, no issued token. The kill switch
// (PDW_APPROVAL_TOKENS_ENABLED=0) refuses every call with 403.
func (s *Service) RequireApprovalToken(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		store, ok := s.approvalTokens()
		if !ok {
			apiError(w, http.StatusServiceUnavailable, "approval tokens need the Postgres store")
			return
		}
		credential, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if !ok {
			w.Header().Set("WWW-Authenticate", `Bearer realm="pdw-approval-token"`)
			apiError(w, http.StatusUnauthorized, `send "Authorization: Bearer <client>:pdwat_<id>_<secret>"`)
			return
		}
		rawName, raw, ok := strings.Cut(strings.TrimSpace(credential), ":")
		client, validName := auth.ValidateClientName(rawName)
		if !ok || !validName {
			w.Header().Set("WWW-Authenticate", `Bearer realm="pdw-approval-token", error="invalid_token"`)
			apiError(w, http.StatusUnauthorized, `bearer credential must be formatted as "<client_name>:pdwat_<id>_<secret>"`)
			return
		}
		now := s.now().UTC()
		if !ApprovalTokensEnabled() {
			// Only a real token's attempt is kept: a made-up id writes nothing.
			if id, _, parsed := parseApprovalCredential(raw, ApprovalTokenPrefix); parsed {
				if _, err := store.GetApprovalToken(r.Context(), id); err == nil {
					_ = store.RecordApprovalTokenAttempt(r.Context(), id, "disabled", client+" "+r.Method+" "+r.URL.Path, now)
				}
			}
			approvalTokensDisabled(w)
			return
		}
		token, err := store.AuthenticateApprovalToken(r.Context(), raw, now)
		if err != nil {
			var authErr *ApprovalTokenAuthError
			if errors.As(err, &authErr) && authErr.TokenID != "" {
				_ = store.RecordApprovalTokenAttempt(r.Context(), authErr.TokenID, authErr.Outcome, client+" "+r.Method+" "+r.URL.Path, now)
			}
			if errors.As(err, &authErr) {
				w.Header().Set("WWW-Authenticate", `Bearer realm="pdw-approval-token", error="invalid_token"`)
			}
			apiApprovalTokenError(w, err)
			return
		}
		ctx := context.WithValue(r.Context(), approvalTokenContextKey{}, approvalTokenCaller{token: token, client: client})
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// apiApprovalTokenSurface is everything an approval token can do.
func (s *Service) apiApprovalTokenSurface(w http.ResponseWriter, r *http.Request) {
	caller, ok := r.Context().Value(approvalTokenContextKey{}).(approvalTokenCaller)
	store, storeOK := s.approvalTokens()
	if !ok || !storeOK {
		apiError(w, http.StatusUnauthorized, "missing approval token")
		return
	}
	now := s.now().UTC()
	rest := strings.Trim(strings.TrimPrefix(r.URL.Path, ApprovalTokenPath), "/")
	parts := strings.Split(rest, "/")
	switch {
	case rest == "" && r.Method == http.MethodGet:
		apiJSON(w, http.StatusOK, map[string]any{"approval_token": caller.token.JSON(now)})
	case rest == "revoke" && r.Method == http.MethodPost:
		token, err := store.RevokeApprovalToken(r.Context(), caller.token.ID, "self:"+caller.client, "revoked by the token itself", now)
		if err != nil {
			apiApprovalTokenError(w, err)
			return
		}
		apiJSON(w, http.StatusOK, map[string]any{"approval_token": token.JSON(now)})
	case rest == "requests" && r.Method == http.MethodGet:
		s.apiApprovalTokenListRequests(w, r, store, caller, now)
	case len(parts) == 2 && parts[0] == "requests" && r.Method == http.MethodGet:
		page, err := apiMutationPage(r)
		if err != nil {
			apiError(w, http.StatusBadRequest, err.Error())
			return
		}
		// Scope first, before a byte of the request is read: a request
		// outside the grant is 403, whatever its state or the budget.
		standings, err := store.RequestStandings(r.Context(), caller.token, []string{parts[1]}, now)
		if err != nil {
			apiError(w, http.StatusInternalServerError, err.Error())
			return
		}
		standing := standings[parts[1]]
		if !standing.Exists {
			apiError(w, http.StatusNotFound, "no mutation request "+parts[1])
			return
		}
		if !standing.InScope() {
			apiError(w, http.StatusForbidden, approvalTokenOutOfScopeMessage)
			return
		}
		item, err := s.requestPageItem(r, parts[1], page, grantScopeFilter(caller.token))
		if err != nil {
			apiStoreError(w, err)
			return
		}
		item["eligible"] = len(standing.Ineligible) == 0
		item["ineligible_reasons"] = nonNilStrings(standing.Ineligible)
		apiJSON(w, http.StatusOK, map[string]any{"request": item, "approval_token": caller.token.JSON(now)})
	case len(parts) == 3 && parts[0] == "requests" && r.Method == http.MethodPost:
		var body struct {
			ExpectedRevision *int64 `json:"expected_revision"`
			Reason           string `json:"reason"`
			SupersededBy     string `json:"superseded_by"`
		}
		if err := decodeStrictJSON(r, &body, true); err != nil {
			apiError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
			return
		}
		s.apiApprovalTokenAct(w, r, store, caller, ApprovalTokenActionInput{
			Action: parts[2], RequestID: parts[1], ExpectedRevision: body.ExpectedRevision,
			Reason: strings.TrimSpace(body.Reason), SupersededBy: strings.TrimSpace(body.SupersededBy), ClientName: caller.client,
		}, now)
	case len(parts) == 5 && parts[0] == "requests" && parts[2] == "mutations" && (parts[4] == "remove" || parts[4] == "restore") && r.Method == http.MethodPost:
		var body struct {
			ExpectedRevision *int64 `json:"expected_revision"`
		}
		if err := decodeStrictJSON(r, &body, true); err != nil {
			apiError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
			return
		}
		s.apiApprovalTokenAct(w, r, store, caller, ApprovalTokenActionInput{
			Action: parts[4], RequestID: parts[1], MutationID: parts[3], ExpectedRevision: body.ExpectedRevision, ClientName: caller.client,
		}, now)
	default:
		http.NotFound(w, r)
	}
}

func (s *Service) apiApprovalTokenListRequests(w http.ResponseWriter, r *http.Request, store approvalTokenStore, caller approvalTokenCaller, now time.Time) {
	filter := RequestFilter{Limit: 50, Statuses: []string{StatusPendingReview}}
	query := r.URL.Query()
	if raw := strings.TrimSpace(query.Get("limit")); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n <= 0 || n > apiMaxListLimit {
			apiError(w, http.StatusBadRequest, "limit must be between 1 and "+strconv.Itoa(apiMaxListLimit))
			return
		}
		filter.Limit = n
	}
	if raw := strings.TrimSpace(query.Get("status")); raw != "" {
		filter.Statuses = nil
		for _, status := range strings.Split(raw, ",") {
			if status = strings.TrimSpace(status); status != "" {
				if !apiStatusPattern.MatchString(status) {
					apiError(w, http.StatusBadRequest, "malformed status "+status)
					return
				}
				filter.Statuses = append(filter.Statuses, status)
			}
		}
	}
	var wantEligible *bool
	switch strings.TrimSpace(query.Get("eligible")) {
	case "":
	case "true", "1":
		v := true
		wantEligible = &v
	case "false", "0":
		v := false
		wantEligible = &v
	default:
		apiError(w, http.StatusBadRequest, "eligible must be true or false")
		return
	}
	// The token sees only the requests inside its grant, so the newest
	// apiMaxListLimit of the asked statuses are judged and the first limit
	// in scope (and matching eligible) are returned.
	limit := filter.Limit
	filter.Limit = apiMaxListLimit
	requests, err := s.store.ListRequests(r.Context(), filter)
	if err != nil {
		apiError(w, http.StatusInternalServerError, err.Error())
		return
	}
	ids := make([]string, 0, len(requests))
	for _, request := range requests {
		ids = append(ids, request.ID)
	}
	standings, err := store.RequestStandings(r.Context(), caller.token, ids, now)
	if err != nil {
		apiError(w, http.StatusInternalServerError, err.Error())
		return
	}
	items := make([]map[string]any, 0, limit)
	for _, request := range requests {
		standing := standings[request.ID]
		if !standing.InScope() {
			continue
		}
		eligible := len(standing.Ineligible) == 0
		if wantEligible != nil && eligible != *wantEligible {
			continue
		}
		item := s.requestJSON(request, false)
		item["eligible"] = eligible
		item["ineligible_reasons"] = nonNilStrings(standing.Ineligible)
		items = append(items, item)
		if len(items) == limit {
			break
		}
	}
	apiJSON(w, http.StatusOK, map[string]any{"requests": items, "approval_token": caller.token.JSON(now)})
}

func (s *Service) apiApprovalTokenAct(w http.ResponseWriter, r *http.Request, store approvalTokenStore, caller approvalTokenCaller, in ApprovalTokenActionInput, now time.Time) {
	result, err := store.UseApprovalToken(r.Context(), caller.token.ID, in, now)
	if err != nil {
		apiApprovalTokenError(w, err)
		return
	}
	if in.Action == approvalUseRemove || in.Action == approvalUseRestore {
		apiJSON(w, http.StatusOK, map[string]any{"mutation": mutationJSON(result.Mutation), "approval_token": result.Token.JSON(now)})
		return
	}
	item, err := s.requestPageItem(r, in.RequestID, MutationPage{Limit: apiDefaultMutationPage}, grantScopeFilter(result.Token))
	if err != nil {
		apiStoreError(w, err)
		return
	}
	if in.Action == approvalUseApprove {
		if hook := s.approvalTokenHooks.Approved; hook != nil {
			if request, err := s.store.GetRequest(r.Context(), in.RequestID, MutationPage{Limit: 1}); err == nil {
				hook(context.WithoutCancel(r.Context()), result.Token, request)
			}
		}
	}
	apiJSON(w, http.StatusOK, map[string]any{"request": item, "approval_token": result.Token.JSON(now)})
}
