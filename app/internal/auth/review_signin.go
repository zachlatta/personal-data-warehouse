package auth

import (
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"html/template"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"
)

// The `review` sign-in: an OAuth sign-in for one configured web page on another
// origin, which may then show PDW's review app (ui://pdw/mutation-review) for
// any mutation request, and do nothing else. It is off until the page is
// configured (NewReviewPage). It shares the addresses of the connector sign-in
// (/oauth/authorize, /oauth/token) and none of its values: review codes and
// tokens are signed under types of their own, so neither kind is ever accepted
// as the other, by this build or by an older one, which would otherwise have
// answered a review refresh token with a `query` one. See "The review sign-in"
// in docs/agents/access-tokens.md.

const (
	// ReviewClientID is the one client of the review sign-in. It is public
	// and registered nowhere.
	ReviewClientID = "pdw-review-page"

	// ReviewAccessTTL is how long a review access token lives.
	ReviewAccessTTL = 15 * time.Minute
	// ReviewGrantIdleTimeout is how long a review grant may go unused.
	ReviewGrantIdleTimeout = 30 * 24 * time.Hour
	// ReviewGrantLifetime is the hard end of a review grant after the sign-in.
	ReviewGrantLifetime = 90 * 24 * time.Hour

	reviewCodeTTL = 10 * time.Minute

	reviewCodeType    = "review_code"
	reviewAccessType  = "review_access"
	reviewRefreshType = "review_refresh"
)

// ReviewPage is the one page the review sign-in is for.
type ReviewPage struct {
	Origin      string // exactly as a browser sends it
	RedirectURI string // the one return address, on that origin
}

var (
	// An https origin as a browser writes it: lower case, no path.
	reviewOriginPattern  = regexp.MustCompile(`^https://[a-z0-9]([a-z0-9.-]*[a-z0-9])?(:[1-9][0-9]{0,4})?$`)
	s256ChallengePattern = regexp.MustCompile(`^[A-Za-z0-9_-]{43}$`)
)

// NewReviewPage checks the two settings. Both empty is nil: the sign-in is off.
// Anything but one exact https origin and one plain address on it is an error,
// and off too.
func NewReviewPage(origin, redirectURI string) (*ReviewPage, error) {
	if origin == "" && redirectURI == "" {
		return nil, nil
	}
	if !reviewOriginPattern.MatchString(origin) || strings.HasSuffix(origin, ":443") {
		return nil, errors.New("the review page origin must be one exact https origin as a browser sends it, e.g. https://reviews.example.com")
	}
	back, err := url.Parse(redirectURI)
	if err != nil || back.User != nil || back.RawQuery != "" || back.ForceQuery || strings.Contains(redirectURI, "#") ||
		!strings.HasPrefix(back.Path, "/") || back.Scheme+"://"+back.Host != origin || back.String() != redirectURI {
		return nil, errors.New("the review page redirect address must be one address on the review page origin, without a query or fragment, e.g. https://reviews.example.com/oauth/callback")
	}
	return &ReviewPage{Origin: origin, RedirectURI: redirectURI}, nil
}

// ReviewGrant is a new review grant.
type ReviewGrant struct {
	ID         string
	ClientName string
	SignedInAt time.Time
	// RefreshHash names the one refresh token that may renew the grant.
	RefreshHash string
}

// ReviewGrants is the store of review grants. Its errors are those of
// OAuthGrants: ErrUnknownToken, *TokenRejectedError, or anything else for a
// store that cannot answer. No answer is cached, so a revoke counts at once in
// every process.
type ReviewGrants interface {
	// CreateReviewGrant records a grant and returns its hard end. An id that
	// exists already is a code used twice: the grant it opened ends, and the
	// answer is a rejection.
	CreateReviewGrant(ctx context.Context, grant ReviewGrant) (time.Time, error)
	// RotateReviewGrant makes nextHash the grant's refresh token if
	// presentedHash is it now, and returns the grant's hard end. Any other
	// presentedHash is a token used before: the grant ends.
	RotateReviewGrant(ctx context.Context, id, presentedHash, nextHash string) (time.Time, error)
	// UseReviewGrant reports whether the grant may still be used, and records
	// the use.
	UseReviewGrant(ctx context.Context, id string) error
	// CheckReviewGrant is UseReviewGrant without recording a use.
	CheckReviewGrant(ctx context.Context, id string) error
}

type reviewSignIn struct {
	page   ReviewPage
	grants ReviewGrants
}

// SetReviewSignIn turns the review sign-in on for page. Call it before serving.
func (s *Service) SetReviewSignIn(page *ReviewPage, grants ReviewGrants) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.review = nil
	if page != nil && grants != nil {
		s.review = &reviewSignIn{page: *page, grants: grants}
	}
}

func (s *Service) reviewSignIn() *reviewSignIn {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.review
}

// asksForReview reports whether any scope value names review.
func asksForReview(scopes []string) bool {
	for _, value := range scopes {
		if slices.Contains(strings.Fields(value), string(ScopeOAuthReview)) {
			return true
		}
	}
	return false
}

// refuseReviewScope refuses a request for review that is not the review
// client's, before anything can answer it with another scope.
func (s *Service) refuseReviewScope(w http.ResponseWriter, r *http.Request, scopes []string) bool {
	if !asksForReview(scopes) {
		return false
	}
	s.logger.WarnContext(r.Context(), "review scope refused", "path", r.URL.Path)
	oauthError(w, http.StatusBadRequest, "invalid_scope", "scope review is not available to this client")
	return true
}

// ReviewCORS lets the configured page, and no other origin, read next's
// answers, refusals included. A preflight from it is answered here, before
// any bearer check. Without a configured page it changes nothing.
func (s *Service) ReviewCORS(methods, headers string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		review := s.reviewSignIn()
		if review == nil {
			next.ServeHTTP(w, r)
			return
		}
		h := w.Header()
		h.Add("Vary", "Origin")
		if origins := r.Header.Values("Origin"); len(origins) == 1 && origins[0] == review.page.Origin {
			h.Set("Access-Control-Allow-Origin", review.page.Origin)
			h.Set("Access-Control-Expose-Headers", "WWW-Authenticate, Retry-After")
			if r.Method == http.MethodOptions && r.Header.Get("Access-Control-Request-Method") != "" {
				h.Set("Access-Control-Allow-Methods", methods)
				h.Set("Access-Control-Allow-Headers", headers)
				h.Set("Access-Control-Max-Age", "600")
				w.WriteHeader(http.StatusNoContent)
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

// ReviewCrossOriginGuard serves a review login with review, which the
// configured page may ask, and every other login with guarded, which no other
// origin may ask, that page included.
func (s *Service) ReviewCrossOriginGuard(guarded, review http.Handler) http.Handler {
	ordinary := http.NewCrossOriginProtection().Handler(guarded)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		signIn := s.reviewSignIn()
		if p, ok := PrincipalFromContext(r.Context()); !ok || p.Scope != ScopeOAuthReview || signIn == nil {
			ordinary.ServeHTTP(w, r)
			return
		}
		guard := http.NewCrossOriginProtection()
		if err := guard.AddTrustedOrigin(signIn.page.Origin); err != nil {
			http.Error(w, "review page origin is not usable", http.StatusInternalServerError)
			return
		}
		guard.Handler(review).ServeHTTP(w, r)
	})
}

// --- the sign-in page ---

// reviewAuthorizeFields are what the page carries from the address to the form.
var reviewAuthorizeFields = []string{"client_id", "redirect_uri", "response_type", "scope", "code_challenge", "code_challenge_method", "state"}

// isReviewAuthorize reports whether a sign-in names the review client at all.
// One that names a second client too is the review client's to refuse.
func (s *Service) isReviewAuthorize(params url.Values) bool {
	return s.reviewSignIn() != nil && slices.Contains(params["client_id"], ReviewClientID)
}

// reviewAuthorizeProblem is why a sign-in request is refused, or two empty
// strings.
func reviewAuthorizeProblem(page ReviewPage, params url.Values) (string, string) {
	for _, name := range reviewAuthorizeFields {
		if len(params[name]) > 1 {
			return "invalid_request", name + " is given more than once"
		}
	}
	switch {
	case params.Get("client_id") != ReviewClientID:
		return "invalid_request", "invalid client_id"
	case params.Get("redirect_uri") != page.RedirectURI:
		return "invalid_request", "redirect_uri is not this client's"
	case params.Get("scope") != string(ScopeOAuthReview):
		return "invalid_scope", "this client gets scope review and no other"
	case params.Get("response_type") != "code":
		return "unsupported_response_type", "response_type must be code"
	case params.Get("code_challenge_method") != "S256" || !s256ChallengePattern.MatchString(params.Get("code_challenge")):
		return "invalid_request", "a code_challenge with code_challenge_method S256 is required"
	}
	return "", ""
}

// authorizeReview serves the whole sign-in on /oauth/authorize: the page, a
// mistyped secret, and the return.
func (s *Service) authorizeReview(w http.ResponseWriter, r *http.Request, params url.Values) {
	w.Header().Set("Cache-Control", "no-store")
	review := s.reviewSignIn()
	if review == nil {
		oauthError(w, http.StatusBadRequest, "invalid_request", "invalid client_id")
		return
	}
	if code, why := reviewAuthorizeProblem(review.page, params); code != "" {
		s.logger.WarnContext(r.Context(), "review sign-in refused", "reason", code, "detail", why)
		oauthError(w, http.StatusBadRequest, code, why)
		return
	}
	if r.Method == http.MethodGet {
		s.renderReviewAuthorize(w, r, http.StatusOK, params, "")
		return
	}
	// PostForm, never Form: a secret in the address does not count.
	if subtle.ConstantTimeCompare([]byte(r.PostForm.Get("secret_token")), s.keys.current().secret) != 1 {
		s.logger.WarnContext(r.Context(), "review sign-in refused", "reason", "invalid_secret")
		s.renderReviewAuthorize(w, r, http.StatusUnauthorized, params, "That secret token is not right.")
		return
	}
	code, err := s.sign(signedPayload{
		Type: reviewCodeType, ClientID: ReviewClientID, RedirectURI: review.page.RedirectURI,
		CodeChallenge: params.Get("code_challenge"), CodeChallengeMethod: "S256", Scope: string(ScopeOAuthReview),
		Nonce: nonce(), Iat: s.now().Unix(), Exp: s.now().Add(reviewCodeTTL).Unix(),
	})
	if err != nil {
		s.logger.ErrorContext(r.Context(), "review code signing failed", "error", err)
		http.Error(w, "could not authorize", http.StatusInternalServerError)
		return
	}
	answer := url.Values{"code": {code}}
	if state := params.Get("state"); state != "" {
		answer.Set("state", state)
	}
	s.logger.InfoContext(r.Context(), "review code issued", "client", ReviewClientID)
	http.Redirect(w, r, review.page.RedirectURI+"?"+answer.Encode(), http.StatusFound)
}

func (s *Service) renderReviewAuthorize(w http.ResponseWriter, r *http.Request, status int, params url.Values, problem string) {
	type field struct{ Name, Value string }
	data := struct {
		Fields    []field
		ReturnsTo string
		Problem   string
	}{ReturnsTo: params.Get("redirect_uri"), Problem: problem}
	for _, name := range reviewAuthorizeFields {
		if value := params.Get(name); value != "" {
			data.Fields = append(data.Fields, field{name, value})
		}
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(status)
	if err := reviewAuthorizePage.Execute(w, data); err != nil {
		s.logger.ErrorContext(r.Context(), "review sign-in page render failed", "error", err)
	}
}

var reviewAuthorizePage = template.Must(template.New("review-authorize").Parse(`<!doctype html>
<html lang="en">
<head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Sign in to review requests</title>
<link rel="stylesheet" href="/app/app.css"></head>
<body class="auth-page"><main class="auth-card">
<div class="auth-brand"><span class="brand-mark" aria-hidden="true"><i></i><i></i><i></i></span>PDW</div>
<h1>Sign in to review requests</h1>
<p>This device will be able to approve, edit and reject any mutation request in PDW, without asking for the secret again, for up to 90 days. It can do nothing else in PDW.</p>
<p>You return to</p><p class="connection-url">{{.ReturnsTo}}</p>
<form method="post" action="/oauth/authorize">
{{range .Fields}}<input type="hidden" name="{{.Name}}" value="{{.Value}}">{{end}}
<label for="secret_token">Secret token</label><input id="secret_token" name="secret_token" type="password" autocomplete="off" autofocus required>
{{if .Problem}}<p class="auth-note" role="alert">{{.Problem}}</p>{{end}}
<button class="primary" type="submit">Sign in</button></form></main></body></html>`))

// --- the token endpoint ---

// reviewToken answers a token request that is the review client's, or carries a
// review code or token, and reports whether it did.
func (s *Service) reviewToken(w http.ResponseWriter, r *http.Request) bool {
	review := s.reviewSignIn()
	if review == nil {
		return false
	}
	var code, refresh signedPayload
	codeKey, codeErr := s.verifySigned(r.Form.Get("code"), reviewCodeType, &code)
	_, refreshErr := s.verifySigned(r.Form.Get("refresh_token"), reviewRefreshType, &refresh)
	if codeErr != nil && refreshErr != nil && !slices.Contains(r.Form["client_id"], ReviewClientID) {
		return false
	}
	w.Header().Set("Cache-Control", "no-store")
	refuse := func(status int, code, why string) {
		s.logger.WarnContext(r.Context(), "review token request refused", "reason", code, "detail", why)
		oauthError(w, status, code, why)
	}
	// Only the page's own origin, or a caller that is no browser page.
	if origins := r.Header.Values("Origin"); len(origins) > 1 || (len(origins) == 1 && origins[0] != review.page.Origin) {
		refuse(http.StatusForbidden, "invalid_request", "cross-origin request refused")
		return true
	}
	form := r.PostForm
	if ids := form["client_id"]; len(ids) != 1 || ids[0] != ReviewClientID {
		refuse(http.StatusBadRequest, "invalid_grant", "client_id mismatch")
		return true
	}
	if scopes, asked := form["scope"]; asked && !slices.Equal(scopes, []string{string(ScopeOAuthReview)}) {
		refuse(http.StatusBadRequest, "invalid_scope", "this client gets scope review and no other")
		return true
	}
	now := s.now()
	switch form.Get("grant_type") {
	case "authorization_code":
		rawCode := form.Get("code")
		switch {
		case codeErr != nil || rawCode != r.Form.Get("code") || code.Scope != string(ScopeOAuthReview) || code.ClientID != ReviewClientID:
			refuse(http.StatusBadRequest, "invalid_grant", "invalid authorization code")
		case now.Unix() >= code.Exp:
			refuse(http.StatusBadRequest, "invalid_grant", "authorization code expired")
		case form.Get("redirect_uri") != code.RedirectURI || code.RedirectURI != review.page.RedirectURI:
			refuse(http.StatusBadRequest, "invalid_grant", "redirect_uri mismatch")
		case !verifyPKCE(form.Get("code_verifier"), code.CodeChallenge, code.CodeChallengeMethod):
			refuse(http.StatusBadRequest, "invalid_grant", "PKCE verification failed")
		default:
			// The grant's id comes from the code, so a second use of the code
			// meets the row the first one made, in any process.
			grantID := derivedGrantID(codeKey, rawCode)
			s.issueReviewTokens(w, r, grantID, func(hash string) (time.Time, error) {
				return review.grants.CreateReviewGrant(r.Context(), ReviewGrant{ID: grantID, ClientName: ReviewClientID, SignedInAt: time.Unix(code.Iat, 0).UTC(), RefreshHash: hash})
			})
		}
	case "refresh_token":
		raw := form.Get("refresh_token")
		if refreshErr != nil || raw != r.Form.Get("refresh_token") || refresh.Scope != string(ScopeOAuthReview) || refresh.ClientID != ReviewClientID || refresh.GrantID == "" {
			refuse(http.StatusBadRequest, "invalid_grant", "invalid refresh token")
			return true
		}
		// No expiry of its own: the grant row has both limits, and a used
		// token is recognised however old it is.
		s.issueReviewTokens(w, r, refresh.GrantID, func(hash string) (time.Time, error) {
			return review.grants.RotateReviewGrant(r.Context(), refresh.GrantID, tokenFingerprint(raw), hash)
		})
	default:
		refuse(http.StatusBadRequest, "unsupported_grant_type", "unsupported grant_type")
	}
	return true
}

// issueReviewTokens signs the next refresh token, records it with store, and
// only then answers. An answer lost on the way leaves a refresh token nobody
// holds: presenting the old one again ends the grant, and the page signs in.
func (s *Service) issueReviewTokens(w http.ResponseWriter, r *http.Request, grantID string, store func(refreshHash string) (time.Time, error)) {
	now := s.now()
	payload := signedPayload{ClientID: ReviewClientID, ClientName: ReviewClientID, Scope: string(ScopeOAuthReview), GrantID: grantID, Iat: now.Unix()}
	payload.Type, payload.Nonce = reviewRefreshType, nonce()
	refresh, err := s.sign(payload)
	if err != nil {
		s.logger.ErrorContext(r.Context(), "review refresh token signing failed", "error", err)
		http.Error(w, "could not issue refresh token", http.StatusInternalServerError)
		return
	}
	hardEnd, err := store(tokenFingerprint(refresh))
	if err := classifyGrantError(err); err != nil {
		var unavailable *GrantUnavailableError
		if errors.As(err, &unavailable) {
			s.logger.ErrorContext(r.Context(), "review token request failed", "reason", "grant_store", "grant_id", grantID, "error", err)
			w.Header().Set("Retry-After", "5")
			oauthError(w, http.StatusServiceUnavailable, "temporarily_unavailable", "could not reach the grant store; retry")
			return
		}
		s.logger.WarnContext(r.Context(), "review token request refused", "reason", "grant_rejected", "grant_id", grantID, "detail", err.Error())
		oauthError(w, http.StatusBadRequest, "invalid_grant", err.Error())
		return
	}
	accessEnd := now.Add(ReviewAccessTTL)
	if hardEnd.Before(accessEnd) {
		accessEnd = hardEnd
	}
	payload.Type, payload.Nonce, payload.Exp = reviewAccessType, nonce(), accessEnd.Unix()
	access, err := s.sign(payload)
	if err != nil {
		s.logger.ErrorContext(r.Context(), "review access token signing failed", "error", err)
		http.Error(w, "could not issue access token", http.StatusInternalServerError)
		return
	}
	s.logger.InfoContext(r.Context(), "review tokens issued", "client", ReviewClientID, "grant_id", grantID, "access_expires_at", accessEnd.Unix())
	writeJSON(w, http.StatusOK, map[string]any{
		"access_token": access, "refresh_token": refresh, "token_type": "Bearer",
		"expires_in": accessEnd.Unix() - now.Unix(), "scope": string(ScopeOAuthReview),
	})
}

// --- the bearer ---

// reviewBearer checks a review access token. handled is false when the request
// carries none.
func (s *Service) reviewBearer(r *http.Request) (principal Principal, handled bool, err error) {
	review := s.reviewSignIn()
	if review == nil {
		return Principal{}, false, nil
	}
	fields := strings.Fields(r.Header.Get("Authorization"))
	if len(fields) != 2 || !strings.EqualFold(fields[0], "bearer") {
		return Principal{}, false, nil
	}
	check := func(ctx context.Context) (signedPayload, error) {
		var token signedPayload
		if _, err := s.verifySigned(fields[1], reviewAccessType, &token); err != nil {
			return signedPayload{}, err
		}
		if token.Scope != string(ScopeOAuthReview) || token.ClientID != ReviewClientID || token.GrantID == "" {
			return token, errors.New("not a review token")
		}
		if s.now().Unix() >= token.Exp {
			return token, errors.New("token expired")
		}
		return token, classifyGrantError(review.grants.UseReviewGrant(ctx, token.GrantID))
	}
	token, err := check(r.Context())
	if token.Type == "" {
		return Principal{}, false, nil
	}
	if err != nil {
		return Principal{}, true, err
	}
	setAuthorizationCheck(r.Context(), func(ctx context.Context) error { _, err := check(ctx); return err })
	return Principal{Scope: ScopeOAuthReview, ClientName: ReviewClientID, TokenID: token.GrantID}, true, nil
}

// serveReviewBearer lets a review access token through to next with its
// principal, or says why not in a way the page can tell apart: 401 is "renew or
// sign in again", 503 is "try later".
func (s *Service) serveReviewBearer(w http.ResponseWriter, r *http.Request, metadataURL string, next http.Handler) bool {
	if !hasClientNameHolder(r.Context()) {
		r = r.WithContext(WithClientNameHolder(r.Context()))
	}
	principal, handled, err := s.reviewBearer(r)
	if !handled {
		return false
	}
	var unavailable *GrantUnavailableError
	switch {
	case errors.As(err, &unavailable):
		s.logger.ErrorContext(r.Context(), "review token not checked", "path", r.URL.Path, "error", err)
		w.Header().Set("Retry-After", "5")
		oauthError(w, http.StatusServiceUnavailable, "temporarily_unavailable", "could not reach the grant store; retry")
	case err != nil:
		s.logger.WarnContext(r.Context(), "review token rejected", "path", r.URL.Path, "error", err)
		w.Header().Set("WWW-Authenticate", fmt.Sprintf(`Bearer error="invalid_token", resource_metadata=%q, scope=%q`, metadataURL, ScopeOAuthReview))
		oauthError(w, http.StatusUnauthorized, "invalid_token", err.Error())
	default:
		setPrincipal(r.Context(), principal)
		next.ServeHTTP(w, r)
	}
	return true
}

// --- the signed link of the inline review frame ---

// SignGrantInlineReview is SignInlineReview for a link issued to a review
// grant. The grant's id is part of the signature value,
// "<kid>.<grant>.<mac>", and of what the MAC covers.
func (s *Service) SignGrantInlineReview(requestID, grantID string, exp time.Time) string {
	kid, mac, _ := strings.Cut(s.signInline(purposeInlineReview, inlineReviewGrantKind, grantID+"\x00"+requestID, exp), ".")
	return kid + "." + grantID + "." + mac
}

// AuthorizeInlineReview checks an inline review link of either kind. For one
// issued to a review grant it returns the grant's id, and refuses it once the
// grant has ended or the sign-in is off. A *GrantUnavailableError means the
// grant could not be checked.
func (s *Service) AuthorizeInlineReview(ctx context.Context, requestID, expRaw, sig string) (string, error) {
	parts := strings.Split(sig, ".")
	if len(parts) != 3 {
		return "", s.VerifyInlineReview(requestID, expRaw, sig)
	}
	grantID := parts[1]
	if grantID == "" || requestID == "" || strings.ContainsAny(grantID+requestID, "\r\n") {
		return "", errors.New("malformed signature")
	}
	if err := s.verifyInline(purposeInlineReview, inlineReviewGrantKind, grantID+"\x00"+requestID, expRaw, parts[0]+"."+parts[2]); err != nil {
		return "", err
	}
	review := s.reviewSignIn()
	if review == nil {
		return "", errors.New("the review sign-in is off")
	}
	if err := classifyGrantError(review.grants.CheckReviewGrant(ctx, grantID)); err != nil {
		return "", err
	}
	return grantID, nil
}
