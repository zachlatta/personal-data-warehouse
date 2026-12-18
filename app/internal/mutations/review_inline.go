package mutations

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	_ "embed"
	"errors"
	"html/template"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/auth"
)

// Inline approve and reject inside the MCP App view (review_app.go).
//
// The view is mounted by the host (T3 Code) in an opaque-origin sandboxed
// iframe, and everything it can reach -- its HTML from resources/read, the
// tools it calls -- goes through the agent's own MCP session. So nothing the
// view holds may authorize a decision. The human's credential has to come
// from the human, and the decision has to happen in a document the agent
// cannot read or script:
//
//   - The view embeds this page from PDW's own origin (the view's
//     _meta.ui.csp.frameDomains names exactly that origin). Nested frames
//     inherit the host's sandbox, so it too may have an opaque origin; it
//     never relies on PDW's localStorage or on 'self'.
//   - The reviewer signs in here once, with a reviewer-scope token or the
//     master secret (what the web app's token gate takes). Agent, full,
//     issuer and OAuth-connector tokens are refused (CanReview). The
//     credential goes into an HttpOnly, Secure, SameSite=None, Partitioned
//     cookie: it is sent only to PDW, never readable by script, and -- being
//     partitioned -- exists only under the top-level site the reviewer signed
//     in from (the T3 Code window), so another website that frames this page
//     or posts to it has no cookie to send. The cookie is re-authenticated on
//     every request, so revoking the token ends the session.
//   - Approve and reject are POSTs that need, besides the cookie, a CSRF
//     token derived from the credential and the request id. It is written
//     only into this page's HTML, which is never served with CORS headers,
//     so neither the view, another MCP App view nor any other page can read
//     it. A cross-site POST also has to come from Origin "null" (a sandboxed
//     frame) or PDW's own origin.
//   - An MCP or Authorization-header credential is ignored here: only the
//     cookie counts. No MCP tool approves, rejects or runs anything, and none
//     mints this cookie.
//
// Where the browser keeps no third-party cookie (Safari, a hardened profile)
// or PDW has no public base URL, the view falls back to opening the full
// review page (ui/open-link) and keeps polling the request's status.

const (
	// InlineReviewPath is the inline approval surface the view frames.
	InlineReviewPath = ReviewPath + "/inline"
	// InlineReviewCookie holds the reviewer's credential for it.
	InlineReviewCookie = "pdw_inline_review"
	// inlineReviewClientName is the client name a bare pasted token gets.
	inlineReviewClientName = "inline-review"
	// inlineReviewActor is recorded as who approved or rejected.
	inlineReviewActor     = apiReviewerActorPrefix + "inline"
	inlineReviewCookieAge = 30 * 24 * time.Hour
)

// CredentialAuthenticator resolves a "<client>:<token>" credential the way
// the static bearer does (auth.Service.AuthenticateCredential).
type CredentialAuthenticator func(r *http.Request, credential string) (auth.Principal, error)

//go:embed review_inline.html
var reviewInlineHTML string

var reviewInlineTemplate = template.Must(template.New("inline").Parse(reviewInlineHTML))

// RegisterInlineReview mounts the inline approval surface. It needs PDW's
// public base URL: without one the view never frames it.
func (s *Service) RegisterInlineReview(mux *http.ServeMux, authenticate CredentialAuthenticator) {
	if s == nil || authenticate == nil {
		return
	}
	h := &inlineReview{service: s, authenticate: authenticate}
	mux.Handle(InlineReviewPath+"/", h)
}

type inlineReview struct {
	service      *Service
	authenticate CredentialAuthenticator
}

func (h *inlineReview) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	rest := strings.TrimPrefix(r.URL.Path, InlineReviewPath+"/")
	parts := strings.Split(rest, "/")
	switch {
	case rest == "session" && r.Method == http.MethodPost:
		h.signIn(w, r)
	case rest == "session/sign-out" && r.Method == http.MethodPost:
		h.signOut(w, r)
	case len(parts) == 2 && parts[0] == "requests" && parts[1] != "" && r.Method == http.MethodGet:
		h.page(w, r, parts[1])
	case len(parts) == 3 && parts[0] == "requests" && parts[1] != "" && (parts[2] == "approve" || parts[2] == "reject") && r.Method == http.MethodPost:
		h.decide(w, r, parts[1], parts[2])
	case len(parts) == 5 && parts[0] == "requests" && parts[1] != "" && parts[2] == "mutations" && parts[3] != "" && parts[4] == "pdf":
		h.printDocument(w, r, parts[1], parts[3])
	default:
		http.NotFound(w, r)
	}
}

// reviewer is the cookie's principal when it may decide mutation requests.
// credential is the raw cookie value, the CSRF key.
func (h *inlineReview) reviewer(r *http.Request) (principal auth.Principal, credential string, signedIn bool) {
	cookie, err := r.Cookie(InlineReviewCookie)
	if err != nil || cookie.Value == "" {
		return auth.Principal{}, "", false
	}
	raw, err := base64.RawURLEncoding.DecodeString(cookie.Value)
	if err != nil {
		return auth.Principal{}, "", false
	}
	principal, err = h.authenticate(r, string(raw))
	if err != nil || !principal.CanReview() {
		return auth.Principal{}, "", false
	}
	return principal, cookie.Value, true
}

// inlineCSRF binds a decision to the signed-in credential and one request.
func inlineCSRF(credential, requestID string) string {
	mac := hmac.New(sha256.New, []byte(credential))
	mac.Write([]byte("pdw-inline-review-csrf\x00" + requestID))
	return base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

// origin is PDW's public origin (scheme://host), "" without a base URL.
func (s *Service) origin() string {
	parsed, err := url.Parse(s.cfg.BaseURL)
	if err != nil || (parsed.Scheme != "https" && parsed.Scheme != "http") || parsed.Host == "" {
		return ""
	}
	return parsed.Scheme + "://" + parsed.Host
}

// allowedOrigin admits a POST from a sandboxed frame (Origin "null") or from
// PDW itself, and echoes it for CORS so the frame can read the answer. The
// GET page is never served with CORS headers: its CSRF token stays unreadable
// to every other document.
func (h *inlineReview) allowedOrigin(w http.ResponseWriter, r *http.Request) bool {
	origin := r.Header.Get("Origin")
	if origin != "null" && (origin == "" || origin != h.service.origin()) {
		inlineJSON(w, http.StatusForbidden, map[string]any{"error": "cross-origin request refused"})
		return false
	}
	w.Header().Set("Access-Control-Allow-Origin", origin)
	w.Header().Set("Access-Control-Allow-Credentials", "true")
	w.Header().Add("Vary", "Origin")
	return true
}

func (h *inlineReview) signIn(w http.ResponseWriter, r *http.Request) {
	if !h.allowedOrigin(w, r) {
		return
	}
	if err := r.ParseForm(); err != nil {
		inlineJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid form"})
		return
	}
	credential := strings.TrimSpace(r.PostForm.Get("token"))
	if credential == "" {
		inlineJSON(w, http.StatusBadRequest, map[string]any{"error": "paste a reviewer token"})
		return
	}
	if !strings.Contains(credential, ":") {
		credential = inlineReviewClientName + ":" + credential
	}
	principal, err := h.authenticate(r, credential)
	if err != nil {
		inlineJSON(w, http.StatusUnauthorized, map[string]any{"error": "that token was not accepted"})
		return
	}
	if !principal.CanReview() {
		inlineJSON(w, http.StatusForbidden, map[string]any{"error": "only a reviewer token can approve here; agent tokens never can"})
		return
	}
	http.SetCookie(w, inlineCookie(base64.RawURLEncoding.EncodeToString([]byte(credential)), int(inlineReviewCookieAge.Seconds())))
	inlineJSON(w, http.StatusOK, map[string]any{"signed_in": true})
}

func (h *inlineReview) signOut(w http.ResponseWriter, r *http.Request) {
	if !h.allowedOrigin(w, r) {
		return
	}
	http.SetCookie(w, inlineCookie("", -1))
	inlineJSON(w, http.StatusOK, map[string]any{"signed_in": false})
}

func inlineCookie(value string, maxAge int) *http.Cookie {
	return &http.Cookie{
		Name:        InlineReviewCookie,
		Value:       value,
		Path:        InlineReviewPath + "/",
		MaxAge:      maxAge,
		Secure:      true,
		HttpOnly:    true,
		SameSite:    http.SameSiteNoneMode,
		Partitioned: true,
	}
}

func (h *inlineReview) decide(w http.ResponseWriter, r *http.Request, requestID, action string) {
	if !h.allowedOrigin(w, r) {
		return
	}
	_, credential, signedIn := h.reviewer(r)
	if !signedIn {
		if _, err := r.Cookie(InlineReviewCookie); err != nil {
			inlineJSON(w, http.StatusUnauthorized, map[string]any{"error": "sign in to PDW here first"})
			return
		}
		inlineJSON(w, http.StatusForbidden, map[string]any{"error": reviewerOnlyMessage})
		return
	}
	if err := r.ParseForm(); err != nil {
		inlineJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid form"})
		return
	}
	want := inlineCSRF(credential, requestID)
	if !hmac.Equal([]byte(r.PostForm.Get("csrf")), []byte(want)) {
		inlineJSON(w, http.StatusForbidden, map[string]any{"error": "this approval did not come from PDW's review frame; reload it"})
		return
	}
	var (
		request Request
		err     error
	)
	switch action {
	case "approve":
		request, err = h.service.store.ApproveRequest(r.Context(), requestID, inlineReviewActor)
	default:
		reason := strings.TrimSpace(r.PostForm.Get("reason"))
		if reason == "" {
			reason = "rejected inline"
		}
		request, err = h.service.store.RejectRequest(r.Context(), requestID, inlineReviewActor, clip(reason, 2000))
	}
	if err != nil {
		status := http.StatusConflict
		if errors.Is(err, ErrNotFound) {
			status = http.StatusNotFound
		}
		inlineJSON(w, status, map[string]any{"error": err.Error()})
		return
	}
	inlineJSON(w, http.StatusOK, map[string]any{"request_id": requestID, "status": request.Status})
}

type inlinePrintDocument struct {
	ID       string `json:"id"`
	Filename string `json:"filename"`
	URL      string `json:"url"`
}

type inlinePage struct {
	Nonce      string
	Origin     string
	State      string
	RequestID  string
	Title      string
	Status     string
	Mutations  int
	CSRF       string
	SignedInAs string
	Pending    bool
	Documents  []inlinePrintDocument
}

func (h *inlineReview) printDocument(w http.ResponseWriter, r *http.Request, requestID, mutationID string) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	query := r.URL.Query()
	expRaw, sig := query.Get("exp"), query.Get("sig")
	if expRaw != "" || sig != "" {
		if h.service.printDocSigner == nil || h.service.printDocSigner.VerifyObjectDownload(printDocumentSignPrefix+requestID, mutationID, expRaw, sig) != nil {
			http.Error(w, "invalid or expired link", http.StatusForbidden)
			return
		}
	} else {
		_, _, signedIn := h.reviewer(r)
		if !signedIn {
			if _, err := r.Cookie(InlineReviewCookie); err != nil {
				http.Error(w, "sign in to PDW here first", http.StatusUnauthorized)
				return
			}
			http.Error(w, reviewerOnlyMessage, http.StatusForbidden)
			return
		}
	}
	doc, err := h.service.getPrintDocument(r.Context(), requestID, mutationID)
	if errors.Is(err, ErrNotFound) || errors.Is(err, ErrPrintDocumentMissing) {
		http.NotFound(w, r)
		return
	}
	if errors.Is(err, ErrPrintDocumentCorrupt) {
		http.Error(w, "print document is unavailable", http.StatusInternalServerError)
		return
	}
	if err != nil {
		http.Error(w, "could not load print document", http.StatusInternalServerError)
		return
	}
	writePrintDocumentHTTP(w, r, doc)
}

func (h *inlineReview) page(w http.ResponseWriter, r *http.Request, requestID string) {
	nonce := make([]byte, 16)
	if _, err := rand.Read(nonce); err != nil {
		http.Error(w, "could not render", http.StatusInternalServerError)
		return
	}
	data := inlinePage{Nonce: base64.RawStdEncoding.EncodeToString(nonce), Origin: h.service.origin(), RequestID: requestID}
	principal, credential, signedIn := h.reviewer(r)
	switch {
	case !signedIn && r.URL.Query().Get("after_sign_in") == "1":
		// The sign-in answered 200 with a cookie this browser then did not
		// send: it keeps no third-party cookies here.
		data.State = "blocked"
	case !signedIn:
		data.State = "signed_out"
	default:
		request, err := h.service.store.GetRequest(r.Context(), requestID, MutationPage{Limit: 1})
		if err != nil {
			data.State = "not_found"
			break
		}
		data.State = "ready"
		data.Title = request.Title
		data.Status = request.Status
		data.Mutations = request.MutationCount
		data.Pending = request.Status == StatusPendingReview
		data.CSRF = inlineCSRF(credential, requestID)
		data.SignedInAs = principal.ClientName
		if refs := h.service.listPrintDocumentRefs(r.Context(), request); len(refs) > 0 {
			data.Documents = make([]inlinePrintDocument, 0, len(refs))
			for _, ref := range refs {
				data.Documents = append(data.Documents, inlinePrintDocument{
					ID:       ref.MutationID,
					Filename: ref.Filename,
					URL:      h.service.printDocumentInlineURL(request.ID, ref.MutationID),
				})
			}
		}
	}
	connect := data.Origin
	if connect == "" {
		connect = "'none'"
	}
	w.Header().Set("Content-Security-Policy", "default-src 'none'; script-src 'nonce-"+data.Nonce+"'; style-src 'nonce-"+data.Nonce+"'; connect-src "+connect+"; form-action 'none'; base-uri 'none'")
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Referrer-Policy", "no-referrer")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	if err := reviewInlineTemplate.Execute(w, data); err != nil {
		http.Error(w, "could not render", http.StatusInternalServerError)
	}
}

func inlineJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Cache-Control", "no-store")
	apiJSON(w, status, value)
}
