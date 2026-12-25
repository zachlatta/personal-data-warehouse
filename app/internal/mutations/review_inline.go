package mutations

import (
	"context"
	"crypto/rand"
	_ "embed"
	"encoding/base64"
	"encoding/json"
	"errors"
	"html/template"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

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
//   - Approve, reject and inline message edits are form POSTs carrying the
//     verified (exp, sig) pair in the POST body (no cookies, no Authorization
//     header). Each POST checks Origin ("null" for a sandboxed frame or PDW's
//     own origin) and re-verifies (requestID, exp, sig) in constant time.
//     Those checks guard browser cross-origin requests and accidental clicks,
//     not non-browser HTTP clients that already hold (exp, sig).
//   - Security boundary: mutation_review_status is app-only
//     (_meta.ui.visibility: ["app"]), which is host-enforced metadata rather
//     than server-enforced. Presigned inline approval therefore relies on the
//     MCP host hiding app-only tools from the model rather than
//     cryptographically preventing the proposing MCP session (or a proxied
//     view in that session) from self-approving.
//   - Print proposal PDFs on the inline card carry their own short-lived
//     presigned URLs (printDocumentInlineURL) verified under the separate
//     object-download subkey.
//   - Where PDW has no public base URL or the host refuses the frame, the view
//     falls back to opening the full review page (ui/open-link) and keeps
//     polling the request's status.

const (
	// InlineReviewPath is the inline approval surface the view frames.
	InlineReviewPath = ReviewPath + "/inline"
	// inlineReviewActor is recorded as who approved, edited or rejected.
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
	VerifyInlineReview(requestID, expRaw, sig string) error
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
	case len(parts) == 5 && parts[0] == "requests" && parts[1] != "" && parts[2] == "mutations" && parts[3] != "" &&
		(parts[4] == "update-email" || parts[4] == "update-slack-message" || parts[4] == "update-text-message") && r.Method == http.MethodPost:
		h.editMutation(w, r, parts[1], parts[3], parts[4])
	case len(parts) == 5 && parts[0] == "requests" && parts[1] != "" && parts[2] == "mutations" && parts[3] != "" && parts[4] == "pdf":
		h.printDocument(w, r, parts[1], parts[3])
	case len(parts) == 6 && parts[0] == "requests" && parts[1] != "" && parts[2] == "mutations" && parts[3] != "" && parts[4] == "attachments" && parts[5] != "":
		h.textMessageAttachment(w, r, parts[1], parts[3], parts[5])
	default:
		http.NotFound(w, r)
	}
}

// inlineReviewURL returns a short-lived presigned URL for one request's inline
// review frame, or "" when no public base URL or signer is configured.
func (s *Service) inlineReviewURL(requestID string) string {
	origin := s.origin()
	if origin == "" || s.inlineSigner == nil || requestID == "" {
		return ""
	}
	exp := s.now().Add(inlineReviewLinkTTL)
	sig := s.inlineSigner.SignInlineReview(requestID, exp)
	return origin + InlineReviewPath + "/requests/" + url.PathEscape(requestID) +
		"?exp=" + strconv.FormatInt(exp.Unix(), 10) +
		"&sig=" + url.QueryEscape(sig)
}

func (h *inlineReview) verifySignature(requestID, expRaw, sig string) bool {
	if h.service == nil || h.service.inlineSigner == nil {
		return false
	}
	return h.service.inlineSigner.VerifyInlineReview(requestID, expRaw, sig) == nil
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

func (h *inlineReview) requireAuthorizedPost(w http.ResponseWriter, r *http.Request, requestID string, maxBytes int64) bool {
	if !allowInlineOrigin(w, r, h.service.origin()) {
		return false
	}
	if maxBytes > 0 {
		r.Body = http.MaxBytesReader(w, r.Body, maxBytes)
	}
	if err := r.ParseForm(); err != nil {
		inlineJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid form"})
		return false
	}
	if !h.verifySignature(requestID, r.PostForm.Get("exp"), r.PostForm.Get("sig")) {
		inlineJSON(w, http.StatusForbidden, map[string]any{"error": "this inline review link is invalid or expired; refresh status or open review in PDW"})
		return false
	}
	return true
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
	if current.Revision > 0 && current.Revision != expected {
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
	body := map[string]any{"error": err.Error()}
	if current, readErr := h.service.store.GetRequest(ctx, requestID, MutationPage{Limit: 1}); readErr == nil {
		body["status"] = current.Status
	}
	inlineJSON(w, http.StatusConflict, body)
}

func (h *inlineReview) decide(w http.ResponseWriter, r *http.Request, requestID, action string) {
	if !h.requireAuthorizedPost(w, r, requestID, inlineTextFormLimit) {
		return
	}
	if action == "approve" && !h.service.checkExpectedRevision(r.Context(), w, requestID, r.PostForm.Get("expected_revision")) {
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
		h.refuse(r.Context(), w, requestID, err)
		return
	}
	inlineJSON(w, http.StatusOK, map[string]any{
		"request_id": requestID,
		"status":     request.Status,
		"revision":   request.Revision,
	})
}

func (h *inlineReview) editMutation(w http.ResponseWriter, r *http.Request, requestID, mutationID, action string) {
	limit := int64(inlineTextFormLimit)
	if action == "update-email" {
		limit = inlineEmailFormLimit
	}
	if !h.requireAuthorizedPost(w, r, requestID, limit) {
		return
	}
	if !h.service.checkExpectedRevision(r.Context(), w, requestID, r.PostForm.Get("expected_revision")) {
		return
	}
	rawPayload := strings.TrimSpace(r.PostForm.Get("payload"))
	if rawPayload == "" {
		inlineJSON(w, http.StatusBadRequest, map[string]any{"error": "missing edit payload"})
		return
	}
	var (
		mutation Mutation
		err      error
	)
	switch action {
	case "update-email":
		var body apiUpdateEmailBody
		if err := json.Unmarshal([]byte(rawPayload), &body); err != nil {
			inlineJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid JSON payload"})
			return
		}
		mutation, err = h.service.store.UpdateGmailEmailMutation(r.Context(), requestID, mutationID, gmailEmailUpdateInputFromJSON(body), inlineReviewActor)
	case "update-slack-message":
		var body apiUpdateSlackMessageBody
		if err := json.Unmarshal([]byte(rawPayload), &body); err != nil {
			inlineJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid JSON payload"})
			return
		}
		mutation, err = h.service.store.UpdateSlackMessageMutation(r.Context(), requestID, mutationID, UpdateSlackMessageMutationInput(body), inlineReviewActor)
	case "update-text-message":
		var body apiUpdateTextMessageBody
		if err := json.Unmarshal([]byte(rawPayload), &body); err != nil {
			inlineJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid JSON payload"})
			return
		}
		mutation, err = h.service.store.UpdateTextMessageMutation(r.Context(), requestID, mutationID, UpdateTextMessageMutationInput(body), inlineReviewActor)
	default:
		http.NotFound(w, r)
		return
	}
	if err != nil {
		h.refuse(r.Context(), w, requestID, err)
		return
	}
	response := map[string]any{
		"mutation": mutationJSON(mutation),
	}
	if refreshed, err := h.service.store.GetRequest(r.Context(), requestID, MutationPage{Limit: inlineReviewMutationLimit}); err == nil {
		item := h.service.requestJSON(refreshed, true)
		h.service.attachPrintDocumentURLs(item, refreshed)
		h.service.attachTextMessageAttachmentURLs(item, refreshed)
		response["request"] = item
		response["revision"] = refreshed.Revision
	}
	inlineJSON(w, http.StatusOK, response)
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
	if !h.verifySignature(requestID, expRaw, sig) {
		data.State = "expired"
		httpStatus = http.StatusForbidden
	} else {
		request, err := h.service.store.GetRequest(r.Context(), requestID, MutationPage{Limit: inlineReviewMutationLimit})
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
			requestItem := h.service.requestJSON(request, true)
			h.service.attachPrintDocumentURLs(requestItem, request)
			h.service.attachTextMessageAttachmentURLs(requestItem, request)
			data.Request = requestItem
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
