package mutations

import (
	"bytes"
	"crypto/rand"
	_ "embed"
	"encoding/base64"
	"encoding/json"
	"errors"
	"html/template"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/webapp"
)

// The approval token inline frame: show_approval_token's view (approval_token_app.go)
// frames /inline-review/approval-tokens/<id>?exp=&sig= from PDW's own origin.
//
//   - The presigned URL (HMAC under the dedicated pdw/inline-approval-token/v1
//     subkey, never the mutation inline review one) only lets the frame SHOW
//     the pending request. It never authorizes a decision by itself, so the
//     agent that asked for the token, which can read its embed_url, cannot
//     approve its own request with it.
//   - Deciding needs Zach's own credential. When Zach has unlocked PDW in
//     that browser, the frame (same origin) finds the SPA's stored bearer in
//     localStorage and calls the review API with it
//     (Authorization: Bearer web-inline:<token>, decided_via "inline"): no
//     password prompt. Otherwise it offers "Open in PDW to approve" and,
//     secondarily, a form that posts PDW_SECRET_TOKEN here with the signed
//     exp/sig. That POST checks Origin, the signature and the secret in
//     constant time; the secret is never read from the URL, stored or
//     logged, and after approvalTokenInlineSecretMaxFailures wrong secrets
//     (ops.mutation_approval_token_inline_attempts) the frame stops
//     accepting it for that request.

const (
	// ApprovalTokenInlinePath is the frame's root.
	ApprovalTokenInlinePath = "/inline-review/approval-tokens/"
	// approvalTokenInlineLinkTTL bounds one presigned frame URL; the view
	// refreshes it through approval_token_review_status while open.
	approvalTokenInlineLinkTTL = 10 * time.Minute
	// approvalTokenInlineSecretMaxFailures locks the secret form of one request.
	approvalTokenInlineSecretMaxFailures = 5
	// approvalTokenInlineActor is recorded as who decided through the secret form.
	approvalTokenInlineActor   = apiReviewerActorPrefix + "inline"
	approvalTokenInlineMaxBody = 64 << 10
)

// ApprovalTokenInlineSigner signs and verifies the frame's presigned URL
// and checks the master secret typed into it (*auth.Service implements it).
type ApprovalTokenInlineSigner interface {
	SignInlineApprovalToken(tokenID string, exp time.Time) string
	VerifyInlineApprovalToken(tokenID, expRaw, sig string) error
	MatchesMasterSecret(secret string) bool
}

// SetApprovalTokenInlineSigner attaches the approval token frame's signer.
func (s *Service) SetApprovalTokenInlineSigner(signer ApprovalTokenInlineSigner) {
	if s == nil {
		return
	}
	s.approvalInlineSigner = signer
}

// InlineFrameAncestorsEnv optionally pins which documents may frame the
// approval token frame (a CSP frame-ancestors source list, for example
// "'self' https://claude.ai"). When unset, MCP Apps hosts may frame it from
// wherever they render: standard grants approve in one click with the
// browser's unlocked bearer, while high-risk grants require the frame's
// two-step inline confirmation.
const InlineFrameAncestorsEnv = "PDW_INLINE_FRAME_ANCESTORS"

// inlineFrameAncestors reads InlineFrameAncestorsEnv, dropping anything
// that could end the directive.
func inlineFrameAncestors() string {
	value := strings.TrimSpace(os.Getenv(InlineFrameAncestorsEnv))
	if strings.ContainsAny(value, ";,\r\n") {
		return ""
	}
	return value
}

//go:embed approval_token_inline.html
var approvalTokenInlineHTML string

var approvalTokenInlineTemplate = template.Must(template.New("approval-token-inline").Parse(approvalTokenInlineHTML))

// RegisterApprovalTokenInline mounts the frame.
func (s *Service) RegisterApprovalTokenInline(mux *http.ServeMux) {
	if s == nil {
		return
	}
	mux.Handle(ApprovalTokenInlinePath, &approvalTokenInline{service: s})
}

// approvalTokenInlineURL is the presigned frame URL for a pending request,
// "" without a public base URL or a signer.
func (s *Service) approvalTokenInlineURL(tokenID string) string {
	origin := s.origin()
	if origin == "" || s.approvalInlineSigner == nil || tokenID == "" {
		return ""
	}
	exp := s.now().Add(approvalTokenInlineLinkTTL)
	return origin + ApprovalTokenInlinePath + url.PathEscape(tokenID) +
		"?exp=" + strconv.FormatInt(exp.Unix(), 10) +
		"&sig=" + url.QueryEscape(s.approvalInlineSigner.SignInlineApprovalToken(tokenID, exp))
}

type approvalTokenInline struct {
	service *Service
}

func (h *approvalTokenInline) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	parts := strings.Split(strings.TrimPrefix(r.URL.Path, ApprovalTokenInlinePath), "/")
	switch {
	case len(parts) == 1 && parts[0] != "" && r.Method == http.MethodGet:
		h.page(w, r, parts[0])
	case len(parts) == 2 && parts[0] != "" && (parts[1] == "approve" || parts[1] == "deny") && r.Method == http.MethodPost:
		h.decide(w, r, parts[0], parts[1])
	default:
		http.NotFound(w, r)
	}
}

func (h *approvalTokenInline) verify(tokenID, expRaw, sig string) bool {
	signer := h.service.approvalInlineSigner
	return signer != nil && signer.VerifyInlineApprovalToken(tokenID, expRaw, sig) == nil
}

type approvalTokenInlinePage struct {
	Nonce     string
	State     string
	TokenID   string
	Exp       string
	Sig       string
	ReviewURL string
	Locked    bool
	Attempts  int
	Detail    map[string]any
	SharedCSS template.CSS
	SharedJS  template.JS
}

func (h *approvalTokenInline) page(w http.ResponseWriter, r *http.Request, tokenID string) {
	nonce := make([]byte, 16)
	if _, err := rand.Read(nonce); err != nil {
		http.Error(w, "could not render", http.StatusInternalServerError)
		return
	}
	css, js, err := webapp.InlineApprovalTokenBundle()
	if err != nil {
		http.Error(w, "could not render", http.StatusInternalServerError)
		return
	}
	data := approvalTokenInlinePage{
		Nonce: base64.RawStdEncoding.EncodeToString(nonce), TokenID: tokenID,
		ReviewURL: h.service.approvalTokenReviewURL(tokenID), Attempts: approvalTokenInlineSecretMaxFailures,
		SharedCSS: template.CSS(css), SharedJS: template.JS(js),
	}
	query := r.URL.Query()
	expRaw, sig := query.Get("exp"), query.Get("sig")
	status := http.StatusOK
	store, ok := h.service.approvalTokens()
	switch {
	case !h.verify(tokenID, expRaw, sig):
		data.State = "expired"
		status = http.StatusForbidden
	case !ok:
		data.State = "not_found"
	default:
		now := h.service.now().UTC()
		detail, err := approvalTokenDetail(r.Context(), store, tokenID, now)
		if err != nil {
			data.State = "not_found"
			break
		}
		failures, err := store.CountInlineSecretFailures(r.Context(), tokenID)
		if err != nil {
			data.State = "not_found"
			break
		}
		global, err := store.CountGlobalInlineSecretFailures(r.Context(), now)
		if err != nil {
			data.State = "not_found"
			break
		}
		data.State = "ready"
		data.Exp, data.Sig = expRaw, sig
		data.Locked = failures >= approvalTokenInlineSecretMaxFailures || global >= approvalTokenInlineGlobalMaxFailures
		data.Attempts = max(0, approvalTokenInlineSecretMaxFailures-failures)
		// The frame shows the request, not the audit log or other counts.
		data.Detail = map[string]any{
			"approval_token":   detail["approval_token"],
			"delegation_tiers": detail["delegation_tiers"],
			"target_request":   detail["target_request"],
			"target_names":     detail["target_names"],
		}
	}
	connect := h.service.origin()
	if connect == "" {
		connect = "'self'"
	}
	csp := "default-src 'none'; script-src 'nonce-" + data.Nonce + "'; style-src 'unsafe-inline'; img-src data:; connect-src " + connect + "; form-action 'none'; base-uri 'none'"
	if ancestors := inlineFrameAncestors(); ancestors != "" {
		csp += "; frame-ancestors " + ancestors
	}
	w.Header().Set("Content-Security-Policy", csp)
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Referrer-Policy", "no-referrer")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	var buf bytes.Buffer
	if err := approvalTokenInlineTemplate.Execute(&buf, data); err != nil {
		http.Error(w, "could not render", http.StatusInternalServerError)
		return
	}
	w.WriteHeader(status)
	_, _ = w.Write(buf.Bytes())
}

// decide is the secret form: Origin, signature, lockout, then the master
// secret, then the same store decision the review API makes.
func (h *approvalTokenInline) decide(w http.ResponseWriter, r *http.Request, tokenID, action string) {
	if !allowInlineOrigin(w, r, h.service.origin()) {
		return
	}
	if r.URL.Query().Has("secret") {
		inlineJSON(w, http.StatusBadRequest, map[string]any{"error": "the secret goes in the form body, never the URL"})
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, approvalTokenInlineMaxBody)
	if err := r.ParseForm(); err != nil {
		inlineJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid form"})
		return
	}
	if !h.verify(tokenID, r.PostForm.Get("exp"), r.PostForm.Get("sig")) {
		inlineJSON(w, http.StatusForbidden, map[string]any{"error": "this inline link is invalid or expired; refresh it or open the request in PDW", "expired": true})
		return
	}
	store, ok := h.service.approvalTokens()
	if !ok {
		inlineJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "approval tokens need the Postgres store"})
		return
	}
	if action == "approve" && !ApprovalTokensEnabled() {
		inlineJSON(w, http.StatusForbidden, map[string]any{"error": "approval tokens are switched off (" + ApprovalTokensEnabledEnv + "=0): nothing can be approved, only denied or revoked"})
		return
	}
	now := h.service.now().UTC()
	token, err := store.GetApprovalToken(r.Context(), tokenID)
	if err != nil {
		apiApprovalTokenError(w, err)
		return
	}
	detail := "inline " + action + "; asked by " + approvalTokenRequesterLabel(token)
	secret := r.PostForm.Get("secret")
	check, err := store.CheckInlineSecret(r.Context(), tokenID, detail, func() bool {
		return h.service.approvalInlineSigner.MatchesMasterSecret(secret)
	}, now)
	if err != nil {
		inlineJSON(w, http.StatusInternalServerError, map[string]any{"error": "could not check the secret"})
		return
	}
	switch {
	case !check.Compared && check.Locked:
		inlineJSON(w, http.StatusTooManyRequests, map[string]any{"error": "too many wrong secrets: open the request in PDW to decide it", "locked": true})
		return
	case !check.Compared:
		inlineJSON(w, http.StatusTooManyRequests, map[string]any{"error": "too many wrong secrets across PDW's inline frames in the last hour: open the request in PDW to decide it", "locked": true})
		return
	case !check.Matched:
		left := max(0, approvalTokenInlineSecretMaxFailures-check.TokenFailures)
		inlineJSON(w, http.StatusForbidden, map[string]any{"error": "wrong PDW secret", "attempts_left": left, "locked": check.Locked || check.GlobalLocked})
		return
	}
	payload := strings.TrimSpace(r.PostForm.Get("payload"))
	if action == "approve" {
		var in ApprovalTokenDecisionInput
		if err := decodeStrictBytes(payload, &in); err != nil {
			inlineJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid decision: " + err.Error()})
			return
		}
		in.DecidedVia = "inline"
		token, err = store.ApproveApprovalToken(r.Context(), tokenID, in, approvalTokenInlineActor, now)
	} else {
		var body struct {
			Note       string `json:"note"`
			DecidedVia string `json:"decided_via"`
		}
		if err := decodeStrictBytes(payload, &body); err != nil {
			inlineJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid decision: " + err.Error()})
			return
		}
		token, err = store.DenyApprovalToken(r.Context(), tokenID, approvalTokenInlineActor, "inline", strings.TrimSpace(body.Note), now)
	}
	if err != nil {
		apiApprovalTokenError(w, err)
		return
	}
	outcome := ApprovalTokenApproved
	if action != "approve" {
		outcome = ApprovalTokenDenied
	}
	_ = store.RecordApprovalTokenAttempt(r.Context(), tokenID, outcome, detail, now)
	inlineJSON(w, http.StatusOK, map[string]any{"approval_token": token.JSON(now)})
}

// decodeStrictBytes decodes one JSON object refusing unknown fields; an
// empty payload is an empty object. decodeStrictJSON reads a request body
// into it.
func decodeStrictBytes(raw string, into any) error {
	if raw == "" {
		return nil
	}
	dec := json.NewDecoder(strings.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(into); err != nil {
		return err
	}
	if dec.More() {
		return errors.New("one JSON object expected")
	}
	return nil
}
