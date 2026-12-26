package mutations

import (
	"context"
	"crypto/rand"
	_ "embed"
	"encoding/base64"
	"errors"
	"html/template"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/auth"
	"github.com/zachlatta/personal-data-warehouse/app/internal/webapp"
)

// Inline review, editing, approve and reject inside the MCP App view (review_app.go).
//
// The view is mounted by the host (T3 Code, etc.) in an opaque-origin
// sandboxed iframe. Third-party partitioned cookies do not hold reliably in
// embedded host webviews, so the inline review surface uses short-lived
// presigned URLs instead of cookies or logins:
//
//   - When the view calls the app-only mutation_review_status tool, PDW mints
//     a presigned inline_url for that one request ID with an HMAC-SHA256
//     signature derived from a dedicated HKDF subkey (pdw/inline-review/v1)
//     and a 10-minute expiry (inlineReviewLinkTTL). Before it ends the view
//     gets another and posts it to the page, which reloads with it, or, while
//     someone is typing or confirming, only takes it over. No link lives
//     longer for that, and a POST with an ended one is refused: the page then
//     asks the view for a new link and sends it once more.
//   - The view embeds that presigned URL from PDW's own origin (named in
//     _meta.ui.csp.frameDomains). GET verifies (requestID, exp, sig) in
//     constant time before reading the request, and never serves CORS headers.
//   - Approve, reject, edits, and leaving a change out or putting it back are
//     form POSTs carrying the verified (exp, sig) pair in the POST body (no
//     cookies, no Authorization header). Each POST checks Origin ("null" for a
//     sandboxed frame or PDW's own origin) and re-verifies (requestID, exp,
//     sig) in constant time. All but reject name the revision on show and are
//     refused (409) for any other.
//     Those checks guard browser cross-origin requests and accidental clicks,
//     not non-browser HTTP clients that already hold (exp, sig).
//   - Security boundary: mutation_review_status is app-only
//     (_meta.ui.visibility: ["app"]), which is host-enforced metadata rather
//     than server-enforced. Presigned inline approval therefore relies on the
//     MCP host hiding app-only tools from the model rather than
//     cryptographically preventing the proposing MCP session (or a proxied
//     view in that session) from self-approving.
//   - A review sign-in (auth/review_signin.go) is the other way in: there a
//     person signed in to PDW in that browser, reading a pending request is
//     the right to decide it, and the link and the decision name its grant.
//   - Print proposal PDFs on the inline card carry their own short-lived
//     presigned URLs (printDocumentInlineURL) verified under the separate
//     object-download subkey.
//   - Where PDW has no public base URL or the host refuses the frame, the view
//     falls back to opening the full review page (ui/open-link) and keeps
//     polling the request's status.

const (
	// InlineReviewPath is the inline approval surface the view frames.
	InlineReviewPath = ReviewPath + "/inline"
	// inlineReviewActor is recorded as who approved, edited or rejected. For a
	// link issued to a review grant, ":grant:<id>" follows it.
	inlineReviewActor = apiReviewerActorPrefix + "inline"
	// inlineReviewLinkTTL bounds how long one presigned inline review URL is valid.
	inlineReviewLinkTTL       = 10 * time.Minute
	inlineReviewMutationLimit = reviewStatusMutationLimit
	inlineEmailFormLimit      = 32 << 20
	inlineTextFormLimit       = 128 << 10
)

// InlineReviewSigner signs and verifies short-lived presigned URLs for the
// MCP App inline review frame (*auth.Service implements it).
type InlineReviewSigner interface {
	SignInlineReview(requestID string, exp time.Time) string
	// SignGrantInlineReview signs a link issued to a review grant.
	SignGrantInlineReview(requestID, grantID string, exp time.Time) string
	// AuthorizeInlineReview checks a link of either kind and returns the
	// review grant it was issued to, if any, while that grant lives.
	AuthorizeInlineReview(ctx context.Context, requestID, expRaw, sig string) (grantID string, err error)
}

//go:embed review_inline.html
var reviewInlineHTML string

var reviewInlineTemplate = template.Must(template.New("inline").Parse(reviewInlineHTML))

// RegisterInlineReview mounts the presigned inline approval surface.
func (s *Service) RegisterInlineReview(mux *http.ServeMux) {
	if s == nil {
		return
	}
	mux.Handle(InlineReviewPath+"/", &inlineReview{service: s})
}

type inlineReview struct {
	service *Service
}

func (h *inlineReview) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	rest := strings.TrimPrefix(r.URL.Path, InlineReviewPath+"/")
	parts := strings.Split(rest, "/")
	switch {
	case len(parts) == 2 && parts[0] == "requests" && parts[1] != "" && r.Method == http.MethodGet:
		h.page(w, r, parts[1])
	case len(parts) == 3 && parts[0] == "requests" && parts[1] != "" && (parts[2] == "approve" || parts[2] == "reject") && r.Method == http.MethodPost:
		h.decide(w, r, parts[1], parts[2])
	case len(parts) == 3 && parts[0] == "requests" && parts[1] != "" && parts[2] == "page" && r.Method == http.MethodPost:
		h.changes(w, r, parts[1])
	case len(parts) == 5 && parts[0] == "requests" && parts[1] != "" && parts[2] == "mutations" && parts[3] != "" && parts[4] == "edit" && r.Method == http.MethodPost:
		h.editMutation(w, r, parts[1], parts[3])
	case len(parts) == 5 && parts[0] == "requests" && parts[1] != "" && parts[2] == "mutations" && parts[3] != "" && (parts[4] == "remove" || parts[4] == "restore") && r.Method == http.MethodPost:
		h.changeWhatRuns(w, r, parts[1], parts[3], parts[4])
	case len(parts) == 5 && parts[0] == "requests" && parts[1] != "" && parts[2] == "mutations" && parts[3] != "" && parts[4] == "pdf":
		h.printDocument(w, r, parts[1], parts[3])
	case len(parts) == 6 && parts[0] == "requests" && parts[1] != "" && parts[2] == "mutations" && parts[3] != "" && parts[4] == "attachments" && parts[5] != "":
		h.textMessageAttachment(w, r, parts[1], parts[3], parts[5])
	default:
		http.NotFound(w, r)
	}
}

// inlineReviewURL returns a short-lived presigned URL for one request's inline
// review frame, or "" when no public base URL or signer is configured. grantID
// is the review grant it is issued to, "" for a proposer's connector.
func (s *Service) inlineReviewURL(requestID, grantID string) string {
	origin := s.origin()
	if origin == "" || s.inlineSigner == nil || requestID == "" {
		return ""
	}
	exp := s.now().Add(inlineReviewLinkTTL)
	sig := s.inlineSigner.SignInlineReview(requestID, exp)
	if grantID != "" {
		sig = s.inlineSigner.SignGrantInlineReview(requestID, grantID, exp)
	}
	return origin + InlineReviewPath + "/requests/" + url.PathEscape(requestID) +
		"?exp=" + strconv.FormatInt(exp.Unix(), 10) +
		"&sig=" + url.QueryEscape(sig)
}

// verifySignature checks a signed link and returns the actor its holder's
// decisions are recorded as, and the status to refuse with, 0 for none.
func (h *inlineReview) verifySignature(ctx context.Context, requestID, expRaw, sig string) (actor string, refused int) {
	if h.service == nil || h.service.inlineSigner == nil {
		return "", http.StatusForbidden
	}
	grantID, err := h.service.inlineSigner.AuthorizeInlineReview(ctx, requestID, expRaw, sig)
	var unavailable *auth.GrantUnavailableError
	switch {
	case errors.As(err, &unavailable):
		slog.Default().ErrorContext(ctx, "inline review link not checked", "request_id", requestID, "error", err)
		return "", http.StatusServiceUnavailable
	case err != nil:
		return "", http.StatusForbidden
	case grantID != "":
		return inlineReviewActor + ":grant:" + grantID, 0
	}
	return inlineReviewActor, 0
}

// origin is PDW's public origin (scheme://host), "" without a base URL.
func (s *Service) origin() string {
	parsed, err := url.Parse(s.cfg.BaseURL)
	if err != nil || (parsed.Scheme != "https" && parsed.Scheme != "http") || parsed.Host == "" {
		return ""
	}
	return parsed.Scheme + "://" + parsed.Host
}

// allowInlineOrigin admits a POST to an inline frame (this mutation review
// one, or the approval token one) from a sandboxed frame (Origin "null") or
// from PDW itself, and echoes it for CORS so the frame can read the answer.
// The GET page is never served with CORS headers: its signed parameters stay
// unreadable to every other document.
func allowInlineOrigin(w http.ResponseWriter, r *http.Request, pdwOrigin string) bool {
	origin := r.Header.Get("Origin")
	if origin != "null" && (origin == "" || origin != pdwOrigin) {
		inlineJSON(w, http.StatusForbidden, map[string]any{"error": "cross-origin request refused"})
		return false
	}
	w.Header().Set("Access-Control-Allow-Origin", origin)
	w.Header().Add("Vary", "Origin")
	return true
}

func (h *inlineReview) requireAuthorizedPost(w http.ResponseWriter, r *http.Request, requestID string, maxBytes int64) (actor string, ok bool) {
	if !allowInlineOrigin(w, r, h.service.origin()) {
		return "", false
	}
	if maxBytes > 0 {
		r.Body = http.MaxBytesReader(w, r.Body, maxBytes)
	}
	if err := r.ParseForm(); err != nil {
		inlineJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid form"})
		return "", false
	}
	actor, refused := h.verifySignature(r.Context(), requestID, r.PostForm.Get("exp"), r.PostForm.Get("sig"))
	if refused == http.StatusServiceUnavailable {
		inlineJSON(w, refused, map[string]any{"error": "PDW could not check this sign-in, so nothing was done; try again"})
		return "", false
	}
	if refused != 0 {
		inlineJSON(w, http.StatusForbidden, map[string]any{"error": "this inline review link is invalid or expired; refresh status or open review in PDW"})
		return "", false
	}
	return actor, true
}

// checkExpectedRevision refuses a change meant for an earlier version of the
// request than the queue holds. An empty raw asks for no check.
func (s *Service) checkExpectedRevision(ctx context.Context, w http.ResponseWriter, requestID, raw string) bool {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return true
	}
	expected, err := strconv.ParseInt(trimmed, 10, 64)
	if err != nil || expected <= 0 {
		inlineJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid expected_revision"})
		return false
	}
	current, err := s.store.GetRequest(ctx, requestID, MutationPage{Limit: 1})
	if err != nil {
		status := http.StatusConflict
		if errors.Is(err, ErrNotFound) {
			status = http.StatusNotFound
		}
		inlineJSON(w, status, map[string]any{"error": err.Error()})
		return false
	}
	if current.Revision != expected {
		inlineJSON(w, http.StatusConflict, map[string]any{
			"error":    "this request was updated elsewhere; reload to see the latest version",
			"conflict": true,
			"revision": current.Revision,
			"status":   current.Status,
		})
		return false
	}
	return true
}

// refuse answers a change the store would not make. The request's status goes
// with it, so the page can tell "decided elsewhere" from a mistake in the edit.
func (h *inlineReview) refuse(ctx context.Context, w http.ResponseWriter, requestID string, err error) {
	if errors.Is(err, ErrNotFound) {
		inlineJSON(w, http.StatusNotFound, map[string]any{"error": err.Error()})
		return
	}
	var stateErr *RequestStateError
	if errors.As(err, &stateErr) {
		writeEditError(w, err)
		return
	}
	body := map[string]any{"error": err.Error()}
	if current, readErr := h.service.store.GetRequest(ctx, requestID, MutationPage{Limit: 1}); readErr == nil {
		body["status"] = current.Status
	}
	inlineJSON(w, http.StatusConflict, body)
}

func (h *inlineReview) decide(w http.ResponseWriter, r *http.Request, requestID, action string) {
	actor, ok := h.requireAuthorizedPost(w, r, requestID, inlineTextFormLimit)
	if !ok {
		return
	}
	if action == "approve" {
		// An approval is of the version on show, so it has to say which.
		if _, err := requiredRevision(r.PostForm.Get("expected_revision")); err != nil {
			writeEditError(w, err)
			return
		}
		if !h.service.checkExpectedRevision(r.Context(), w, requestID, r.PostForm.Get("expected_revision")) {
			return
		}
	}
	var (
		request Request
		err     error
	)
	switch action {
	case "approve":
		request, err = h.service.approveAt(r.Context(), requestID, actor, r.PostForm.Get("expected_revision"))
	default:
		reason := strings.TrimSpace(r.PostForm.Get("reason"))
		if reason == "" {
			reason = "rejected inline"
		}
		request, err = h.service.store.RejectRequest(r.Context(), requestID, actor, clip(reason, 2000))
	}
	if err != nil {
		h.refuse(r.Context(), w, requestID, err)
		return
	}
	inlineJSON(w, http.StatusOK, map[string]any{
		"request_id": requestID,
		"status":     request.Status,
		"revision":   request.Revision,
	})
}

// inlineMutationPage is the page of a request's changes that starts at offset,
// "" for the first.
func inlineMutationPage(offset string) (MutationPage, bool) {
	page := MutationPage{Limit: inlineReviewMutationLimit}
	if offset == "" {
		return page, true
	}
	at, err := strconv.Atoi(offset)
	page.Offset = at
	return page, err == nil && at >= 0
}

// changes answers one page of the request's changes. It is a POST because no
// signed GET may be read across origins (allowInlineOrigin).
func (h *inlineReview) changes(w http.ResponseWriter, r *http.Request, requestID string) {
	if _, ok := h.requireAuthorizedPost(w, r, requestID, inlineTextFormLimit); !ok {
		return
	}
	page, ok := inlineMutationPage(r.PostForm.Get("offset"))
	if !ok {
		inlineJSON(w, http.StatusBadRequest, map[string]any{"error": "offset must be a non-negative integer"})
		return
	}
	request, err := h.service.store.GetRequest(r.Context(), requestID, page)
	if err != nil {
		h.refuse(r.Context(), w, requestID, err)
		return
	}
	item := h.service.reviewJSON(request)
	attachMutationsPage(item, request, page, len(request.Mutations))
	inlineJSON(w, http.StatusOK, map[string]any{"request": item, "revision": request.Revision, "status": request.Status})
}

// changeWhatRuns leaves a change out of the request or puts it back.
func (h *inlineReview) changeWhatRuns(w http.ResponseWriter, r *http.Request, requestID, mutationID, action string) {
	actor, ok := h.requireAuthorizedPost(w, r, requestID, inlineTextFormLimit)
	if !ok {
		return
	}
	revision, err := requiredRevision(r.PostForm.Get("expected_revision"))
	if err != nil {
		writeEditError(w, err)
		return
	}
	answer, err := h.service.changeWhatRuns(r.Context(), requestID, mutationID, action, revision, actor)
	if err != nil {
		h.refuse(r.Context(), w, requestID, err)
		return
	}
	inlineJSON(w, http.StatusOK, answer)
}

func (h *inlineReview) editMutation(w http.ResponseWriter, r *http.Request, requestID, mutationID string) {
	actor, ok := h.requireAuthorizedPost(w, r, requestID, inlineEmailFormLimit)
	if !ok {
		return
	}
	page, ok := inlineMutationPage(r.PostForm.Get("offset"))
	if !ok {
		inlineJSON(w, http.StatusBadRequest, map[string]any{"error": "offset must be a non-negative integer"})
		return
	}
	answer, err := h.service.saveEdit(r.Context(), requestID, mutationID, []byte(r.PostForm.Get("payload")), r.PostForm.Get("expected_revision"), actor, page)
	if err != nil {
		writeEditError(w, err)
		return
	}
	inlineJSON(w, http.StatusOK, answer)
}

type inlinePrintDocument struct {
	ID       string `json:"id"`
	Filename string `json:"filename"`
	URL      string `json:"url"`
}

type inlinePage struct {
	Nonce     string
	Origin    string
	State     string
	RequestID string
	Title     string
	Status    string
	Revision  int64
	Mutations int
	Exp       string
	Sig       string
	Pending   bool
	Documents []inlinePrintDocument
	Request   map[string]any
	SharedCSS template.CSS
	SharedJS  template.JS
}

func (h *inlineReview) printDocument(w http.ResponseWriter, r *http.Request, requestID, mutationID string) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	query := r.URL.Query()
	if h.service.printDocSigner == nil || h.service.printDocSigner.VerifyObjectDownload(printDocumentSignPrefix+requestID, mutationID, query.Get("exp"), query.Get("sig")) != nil {
		http.Error(w, "invalid or expired link", http.StatusForbidden)
		return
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

func (h *inlineReview) textMessageAttachment(w http.ResponseWriter, r *http.Request, requestID, mutationID, indexRaw string) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	index, err := strconv.Atoi(indexRaw)
	if err != nil || index < 0 {
		http.NotFound(w, r)
		return
	}
	query := r.URL.Query()
	if h.service.printDocSigner == nil || h.service.printDocSigner.VerifyObjectDownload(textMessageAttachmentSignPrefix+requestID+":"+mutationID, strconv.Itoa(index), query.Get("exp"), query.Get("sig")) != nil {
		http.Error(w, "invalid or expired link", http.StatusForbidden)
		return
	}
	file, err := h.service.getTextMessageAttachment(r.Context(), requestID, mutationID, index)
	if errors.Is(err, ErrNotFound) || errors.Is(err, ErrTextMessageAttachmentMissing) {
		http.NotFound(w, r)
		return
	}
	if errors.Is(err, ErrTextMessageAttachmentCorrupt) {
		http.Error(w, "attachment is unavailable", http.StatusInternalServerError)
		return
	}
	if err != nil {
		http.Error(w, "could not load attachment", http.StatusInternalServerError)
		return
	}
	writeTextMessageAttachmentHTTP(w, r, file)
}

// page is framed by the view, whose sandboxed frame has no origin, inside
// whatever app shows the card. No frame-ancestors source matches that, so this
// page must never send frame-ancestors or X-Frame-Options: either blanks every
// card (server.TestTheInlineReviewPageMayBeFramed).
func (h *inlineReview) page(w http.ResponseWriter, r *http.Request, requestID string) {
	nonce := make([]byte, 16)
	if _, err := rand.Read(nonce); err != nil {
		http.Error(w, "could not render", http.StatusInternalServerError)
		return
	}
	sharedCSS, sharedJS, err := webapp.InlineMutationReviewBundle()
	if err != nil {
		http.Error(w, "could not render", http.StatusInternalServerError)
		return
	}
	data := inlinePage{
		Nonce:     base64.RawStdEncoding.EncodeToString(nonce),
		Origin:    h.service.origin(),
		RequestID: requestID,
		SharedCSS: template.CSS(sharedCSS),
		SharedJS:  template.JS(sharedJS),
	}
	query := r.URL.Query()
	expRaw, sig := query.Get("exp"), query.Get("sig")
	httpStatus := http.StatusOK
	if _, refused := h.verifySignature(r.Context(), requestID, expRaw, sig); refused != 0 {
		data.State = "expired"
		httpStatus = refused
	} else {
		page, ok := inlineMutationPage(query.Get("offset"))
		if !ok {
			page.Offset = 0
		}
		request, err := h.service.store.GetRequest(r.Context(), requestID, page)
		if err == nil && len(request.Mutations) == 0 && page.Offset > 0 {
			page.Offset = 0
			request, err = h.service.store.GetRequest(r.Context(), requestID, page)
		}
		if err != nil {
			data.State = "not_found"
		} else {
			data.State = "ready"
			data.Title = request.Title
			data.Status = request.Status
			data.Revision = request.Revision
			data.Mutations = request.MutationCount
			data.Pending = request.Status == StatusPendingReview
			data.Exp = expRaw
			data.Sig = sig
			data.Request = h.service.reviewJSON(request)
			attachMutationsPage(data.Request, request, page, len(request.Mutations))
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
	}
	connect := data.Origin
	if connect == "" {
		connect = "'none'"
	}
	w.Header().Set("Content-Security-Policy", "default-src 'none'; script-src 'nonce-"+data.Nonce+"'; style-src 'unsafe-inline'; img-src https: data:; media-src "+connect+"; connect-src "+connect+"; form-action 'none'; base-uri 'none'")
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Referrer-Policy", "no-referrer")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(httpStatus)
	if err := reviewInlineTemplate.Execute(w, data); err != nil {
		http.Error(w, "could not render", http.StatusInternalServerError)
	}
}

func inlineJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Cache-Control", "no-store")
	apiJSON(w, status, value)
}
