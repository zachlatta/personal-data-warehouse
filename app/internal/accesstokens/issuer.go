package accesstokens

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"
	"unicode"

	pdwauth "github.com/zachlatta/personal-data-warehouse/app/internal/auth"
)

// The delegated issuer: a token Zach creates once with the master secret
// (scope issuer) that may only mint, list and revoke short-lived agent-scope
// children for Intelligence runs. Every limit below is enforced here, never
// trusted from the caller, so a stolen issuer can mint at most
// MaxLiveChildren agent tokens living at most MaxChildTTL, and can never
// become an administrator. See docs/agents/access-tokens.md.
const (
	// ChildNamePrefix starts every workflow-run child's client name.
	ChildNamePrefix = "intelligence-run-"
	// BotChildNamePrefix starts every bot-turn child's client name.
	BotChildNamePrefix = "intelligence-bot-"
	// MaxChildTTL is a child's hard expiry cap, and its default.
	MaxChildTTL = 24 * time.Hour
	// MaxChildIdle is a child's idle cap, and its default; MinChildIdle keeps
	// the idle clock (one touch a minute) meaningful.
	MaxChildIdle = time.Hour
	MinChildIdle = 5 * time.Minute
	// MaxLiveChildren caps the children one issuer has alive at once.
	MaxLiveChildren = 200
	// maxLabelLen bounds each label value.
	maxLabelLen = 128
	// maxChildrenListed bounds the reconciliation listing, newest first.
	maxChildrenListed = 1000
)

// ChildLabels are the labels every workflow-run child carries, and the only ones.
var ChildLabels = []string{"run_id", "workflow_id", "host"}

// BotChildLabels are the labels every bot-turn child carries, and the only ones.
var BotChildLabels = []string{"bot_id", "turn_id", "host"}

// ErrChildCap is an issuer at MaxLiveChildren.
var ErrChildCap = fmt.Errorf("this issuer already has %d live children; revoke some or let them expire", MaxLiveChildren)

// ErrPrincipalNotAllowed is a parent_principal the issuer may not assert.
var ErrPrincipalNotAllowed = errors.New("this issuer may not assert that principal")

// ErrIssuerInactive is an issuer revoked or expired between authenticating
// and minting.
var ErrIssuerInactive = errors.New("the issuer is no longer active")

// ChildRequest is what an issuer asks for. Zero TTL and IdleTimeout mean the
// caps; empty Scope means agent, the only scope a child may have.
type ChildRequest struct {
	Name            string
	Scope           pdwauth.Scope
	TTL             time.Duration
	IdleTimeout     time.Duration
	ParentPrincipal string
	Labels          map[string]string
}

// validatePrincipals checks an issuer's allowed principals and returns them
// deduplicated in the given order.
func validatePrincipals(raw []string) ([]string, error) {
	out := make([]string, 0, len(raw))
	for _, p := range raw {
		p = strings.TrimSpace(p)
		if !pdwauth.ValidPrincipal(p) {
			return nil, fmt.Errorf("%w: %q must be spelled workflow:<id> or bot:<id> (lower case letters, digits, '.', '_' or '-')", errInvalidPrincipal, p)
		}
		if !slices.Contains(out, p) {
			out = append(out, p)
		}
	}
	return out, nil
}

func validateChildLabelsFor(labels map[string]string, allowed []string) (map[string]string, error) {
	out := make(map[string]string, len(allowed))
	for key := range labels {
		if !slices.Contains(allowed, key) {
			return nil, fmt.Errorf("unknown label %q: a child carries exactly %s", key, strings.Join(allowed, ", "))
		}
	}
	for _, key := range allowed {
		value := strings.TrimSpace(labels[key])
		if value == "" {
			return nil, fmt.Errorf("label %s is required: a child carries %s", key, strings.Join(allowed, ", "))
		}
		if len(value) > maxLabelLen || strings.IndexFunc(value, unicode.IsControl) >= 0 {
			return nil, fmt.Errorf("label %s must be at most %d characters with no control characters", key, maxLabelLen)
		}
		out[key] = value
	}
	return out, nil
}

// IssueChild mints one agent token for issuer. The issuer's row is locked
// while its live children are counted and the child is inserted, so
// concurrent mints never pass the cap.
func (s *Service) IssueChild(ctx context.Context, issuer pdwauth.Principal, req ChildRequest) (Issued, error) {
	if issuer.Scope != pdwauth.ScopeIssuer || issuer.TokenID == "" {
		return Issued{}, ErrPrincipalNotAllowed
	}
	name, ok := pdwauth.ValidateClientName(req.Name)
	isWorkflowChild := ok && strings.HasPrefix(name, ChildNamePrefix) && len(name) > len(ChildNamePrefix)
	isBotChild := ok && strings.HasPrefix(name, BotChildNamePrefix) && len(name) > len(BotChildNamePrefix)
	if !isWorkflowChild && !isBotChild {
		return Issued{}, fmt.Errorf("name must start with %q or %q, then the run or turn (at most %d characters, no ':')", ChildNamePrefix, BotChildNamePrefix, pdwauth.MaxClientNameLen)
	}
	scope := req.Scope
	if scope == "" {
		scope = pdwauth.ScopeAgent
	}
	if scope != pdwauth.ScopeAgent {
		return Issued{}, fmt.Errorf("a child's scope must be agent, not %q", scope)
	}
	ttl := req.TTL
	if ttl == 0 {
		ttl = MaxChildTTL
	}
	if ttl < 0 || ttl > MaxChildTTL {
		return Issued{}, fmt.Errorf("ttl must be at most %s", MaxChildTTL)
	}
	idle := req.IdleTimeout
	if idle == 0 {
		idle = MaxChildIdle
	}
	if idle < MinChildIdle || idle > MaxChildIdle {
		return Issued{}, fmt.Errorf("idle_timeout must be between %s and %s", MinChildIdle, MaxChildIdle)
	}
	allowedLabels := ChildLabels
	if isBotChild {
		allowedLabels = BotChildLabels
	}
	labels, err := validateChildLabelsFor(req.Labels, allowedLabels)
	if err != nil {
		return Issued{}, err
	}
	principal := strings.TrimSpace(req.ParentPrincipal)
	if principal != "" {
		if !pdwauth.ValidPrincipal(principal) {
			return Issued{}, fmt.Errorf("parent_principal %q must be spelled workflow:<id> or bot:<id>", principal)
		}
		if isBotChild {
			if principal != pdwauth.BotPrincipalPrefix+labels["bot_id"] {
				return Issued{}, fmt.Errorf("parent_principal %s does not name this turn's bot_id label %q", principal, labels["bot_id"])
			}
		} else if principal != pdwauth.WorkflowPrincipalPrefix+labels["workflow_id"] {
			return Issued{}, fmt.Errorf("parent_principal %s does not name this run's workflow_id label %q", principal, labels["workflow_id"])
		}
	}
	id, secret, err := newCredential()
	if err != nil {
		return Issued{}, err
	}
	now := s.now().UTC()
	child := Token{
		ID:            id,
		Kind:          KindAccess,
		Scope:         pdwauth.ScopeAgent,
		ClientName:    name,
		Label:         "issued by " + issuer.TokenID,
		CreatedBy:     issuer.ClientName,
		CreatedAt:     now,
		LastUsedAt:    now,
		IdleTimeout:   idle,
		ExpiresAt:     now.Add(ttl),
		ParentTokenID: issuer.TokenID,
		Principal:     principal,
		Labels:        labels,
	}
	check := func(parent Token, live int) error {
		// Re-read under the lock: a revoke between authenticating and here wins.
		if parent.Scope != pdwauth.ScopeIssuer || parent.Status(now) != StatusActive {
			return ErrIssuerInactive
		}
		if !parent.ExpiresAt.IsZero() && child.ExpiresAt.After(parent.ExpiresAt) {
			return fmt.Errorf("a child may not outlive its issuer, which expires at %s", parent.ExpiresAt.UTC().Format(time.RFC3339))
		}
		if principal != "" && !slices.Contains(parent.AllowedPrincipals, principal) {
			return fmt.Errorf("%w: %s (allowed: %s)", ErrPrincipalNotAllowed, principal, strings.Join(parent.AllowedPrincipals, ", "))
		}
		if live >= MaxLiveChildren {
			return ErrChildCap
		}
		return nil
	}
	if err := s.store.InsertChild(ctx, child, hashSecret(secret), now, check); err != nil {
		return Issued{}, err
	}
	if isBotChild {
		s.logger.InfoContext(ctx, "child access token issued", "token_id", id, "issuer_id", issuer.TokenID, "client", name,
			"principal", principal, "bot_id", labels["bot_id"], "turn_id", labels["turn_id"], "host", labels["host"], "expires_at", child.ExpiresAt)
	} else {
		s.logger.InfoContext(ctx, "child access token issued", "token_id", id, "issuer_id", issuer.TokenID, "client", name,
			"principal", principal, "run_id", labels["run_id"], "workflow_id", labels["workflow_id"], "host", labels["host"], "expires_at", child.ExpiresAt)
	}
	return Issued{Token: child, Secret: accessPrefix + id + "_" + secret}, nil
}

// ListChildren returns issuerID's children, newest first.
func (s *Service) ListChildren(ctx context.Context, issuerID string) ([]Token, error) {
	return s.store.ListChildren(ctx, issuerID, maxChildrenListed)
}

// RevokeChild revokes childID if, and only if, issuerID minted it. Any other
// id is ErrNotFound, so an issuer learns nothing about other tokens.
func (s *Service) RevokeChild(ctx context.Context, issuerID, childID string) error {
	child, _, err := s.store.Get(ctx, strings.TrimSpace(childID))
	if err != nil {
		return err
	}
	if issuerID == "" || child.ParentTokenID != issuerID {
		return ErrNotFound
	}
	if err := s.store.Revoke(ctx, child.ID, s.now().UTC()); err != nil {
		return err
	}
	s.logger.InfoContext(ctx, "child access token revoked", "token_id", child.ID, "issuer_id", issuerID)
	return nil
}

// SetAllowedPrincipals replaces the principals an issuer may assert. Children
// already minted lose a principal removed here on their next request.
func (s *Service) SetAllowedPrincipals(ctx context.Context, id string, principals []string) (Token, error) {
	allowed, err := validatePrincipals(principals)
	if err != nil {
		return Token{}, err
	}
	token, _, err := s.store.Get(ctx, strings.TrimSpace(id))
	if err != nil {
		return Token{}, err
	}
	if token.Kind != KindAccess || token.Scope != pdwauth.ScopeIssuer {
		return Token{}, errNotAnIssuer
	}
	if err := s.store.SetAllowedPrincipals(ctx, token.ID, allowed, s.now().UTC()); err != nil {
		return Token{}, err
	}
	token.AllowedPrincipals = allowed
	s.logger.InfoContext(ctx, "issuer allowed principals set", "token_id", token.ID, "principals", strings.Join(allowed, ","))
	return token, nil
}

var errNotAnIssuer = errors.New("only an issuer token has allowed principals")

var errInvalidPrincipal = errors.New("invalid principal")

// childRejection is why a child no longer authenticates because of its
// issuer, or "" when the issuer still stands behind it.
func childRejection(child, parent Token, now time.Time) string {
	if parent.Kind != KindAccess || parent.Scope != pdwauth.ScopeIssuer {
		return fmt.Sprintf("access token %s names an issuer that is not one", child.ID)
	}
	if status := parent.Status(now); status != StatusActive {
		return fmt.Sprintf("access token %s died with its issuer %s (%s); the issuer mints a new one", child.ID, parent.ID, status)
	}
	return ""
}

func requireIssuer(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p, ok := pdwauth.PrincipalFromContext(r.Context())
		if !ok || p.Scope != pdwauth.ScopeIssuer || p.TokenID == "" {
			http.Error(w, "this endpoint takes an issuer token; administer tokens with the master secret at "+TokensPath, http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Service) serveChildren(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	issuer, _ := pdwauth.PrincipalFromContext(r.Context())
	id := strings.Trim(strings.TrimPrefix(r.URL.Path, pdwauth.IssuerChildrenPath), "/")
	switch {
	case id == "" && r.Method == http.MethodGet:
		children, err := s.ListChildren(r.Context(), issuer.TokenID)
		if err != nil {
			s.logger.ErrorContext(r.Context(), "list child tokens failed", "issuer_id", issuer.TokenID, "error", err)
			http.Error(w, "could not list children", http.StatusInternalServerError)
			return
		}
		now := s.now()
		views := make([]TokenView, 0, len(children))
		for _, t := range children {
			views = append(views, viewOf(t, now))
		}
		writeJSON(w, http.StatusOK, map[string]any{"children": views})
	case id == "" && r.Method == http.MethodPost:
		var body struct {
			Name            string            `json:"name"`
			Scope           string            `json:"scope"`
			TTL             string            `json:"ttl"`
			IdleTimeout     string            `json:"idle_timeout"`
			ParentPrincipal string            `json:"parent_principal"`
			Labels          map[string]string `json:"labels"`
		}
		decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxRequestBytes))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&body); err != nil {
			http.Error(w, "invalid JSON body: want {name, scope, ttl, idle_timeout, parent_principal, labels: {run_id, workflow_id, host}}", http.StatusBadRequest)
			return
		}
		ttl, err := ParseDuration(body.TTL)
		if err != nil {
			http.Error(w, "ttl: "+err.Error(), http.StatusBadRequest)
			return
		}
		idle, err := ParseDuration(body.IdleTimeout)
		if err != nil {
			http.Error(w, "idle_timeout: "+err.Error(), http.StatusBadRequest)
			return
		}
		issued, err := s.IssueChild(r.Context(), issuer, ChildRequest{
			Name: body.Name, Scope: pdwauth.Scope(body.Scope), TTL: ttl, IdleTimeout: idle,
			ParentPrincipal: body.ParentPrincipal, Labels: body.Labels,
		})
		switch {
		case errors.Is(err, ErrChildCap):
			http.Error(w, err.Error(), http.StatusConflict)
			return
		case errors.Is(err, ErrPrincipalNotAllowed):
			http.Error(w, err.Error(), http.StatusForbidden)
			return
		case errors.Is(err, ErrIssuerInactive):
			http.Error(w, err.Error(), http.StatusUnauthorized)
			return
		case errors.Is(err, errStore):
			s.logger.ErrorContext(r.Context(), "issue child token failed", "issuer_id", issuer.TokenID, "error", err)
			http.Error(w, "could not issue the token", http.StatusServiceUnavailable)
			return
		case err != nil:
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		writeJSON(w, http.StatusCreated, map[string]any{"token": issued.Secret, "info": viewOf(issued.Token, s.now())})
	case id != "" && !strings.Contains(id, "/") && r.Method == http.MethodDelete:
		err := s.RevokeChild(r.Context(), issuer.TokenID, id)
		if errors.Is(err, ErrNotFound) {
			http.Error(w, "this issuer has no child "+id, http.StatusNotFound)
			return
		}
		if err != nil {
			s.logger.ErrorContext(r.Context(), "revoke child token failed", "issuer_id", issuer.TokenID, "token_id", id, "error", err)
			http.Error(w, "could not revoke the token", http.StatusInternalServerError)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"revoked": id})
	default:
		http.Error(w, "method not allowed: GET or POST "+pdwauth.IssuerChildrenPath+", DELETE "+pdwauth.IssuerChildrenPath+"/<id>", http.StatusMethodNotAllowed)
	}
}

// errStore marks a store failure inside InsertChild, so the handler answers
// 503 rather than blaming the request.
var errStore = errors.New("token store")

func storeError(err error) error { return fmt.Errorf("%w: %w", errStore, err) }
