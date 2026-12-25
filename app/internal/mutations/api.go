package mutations

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/auth"
)

// APIPath is the JSON surface the iOS app reviews mutations through. It is
// the same store and the same review semantics as the HTML UI at ReviewPath —
// approve, deny, drop one email from a request — behind the static bearer
// instead of the UI's password cookie. Nothing here executes a mutation.
const APIPath = "/api/mutations"

const apiReviewerActorPrefix = "app:"

// APIHandler serves APIPath. requireAuth is the static-bearer middleware.
func (s *Service) APIHandler(requireAuth func(http.Handler) http.Handler) http.Handler {
	mux := http.NewServeMux()
	mux.Handle(APIPath+"/requests", requireAuth(http.HandlerFunc(s.apiListRequests)))
	mux.Handle(APIPath+"/requests/", requireAuth(http.HandlerFunc(s.apiRequestRoute)))
	mux.Handle(PolicyAPIPath, requireAuth(http.HandlerFunc(s.apiPolicies)))
	mux.Handle(PolicyAPIPath+"/", requireAuth(http.HandlerFunc(s.apiPolicies)))
	mux.Handle(ApprovalTokensAdminPath, requireAuth(http.HandlerFunc(s.apiApprovalTokensAdmin)))
	mux.Handle(ApprovalTokensAdminPath+"/", requireAuth(http.HandlerFunc(s.apiApprovalTokensAdmin)))
	mux.Handle(TextBlocksAPIPath, requireAuth(http.HandlerFunc(s.apiTextBlocks)))
	mux.Handle(TextBlocksAPIPath+"/", requireAuth(http.HandlerFunc(s.apiTextBlocks)))
	return mux
}

// RegisterAPI mounts the JSON surface on mux.
func (s *Service) RegisterAPI(mux *http.ServeMux, requireAuth func(http.Handler) http.Handler) {
	handler := s.APIHandler(requireAuth)
	mux.Handle(APIPath+"/", handler)
}

// A status is whatever the store writes (pending_review, approved, rejected,
// executing, succeeded, failed, superseded, ...); the API only refuses tokens
// that could not be a status at all, so a new terminal state needs no edit here.
var apiStatusPattern = regexp.MustCompile(`^[a-z][a-z0-9_]{0,63}$`)

// apiMaxListLimit bounds one page of the request list; the web review list
// asks for a few hundred, the phone for fifty.
const apiMaxListLimit = 500

// A request's detail is paged. An inbox cleanup is one request of a thousand
// archive mutations, each enriched with its thread's messages on read; served
// whole, production's 1,053-thread cleanup was a 270 MB response that neither
// the phone nor the browser finished loading.
const (
	apiDefaultMutationPage = 50
	apiMaxMutationPage     = 200
)

type apiUpdateEmailBody struct {
	DeliveryMode      string         `json:"delivery_mode"`
	SelectedVariantID string         `json:"selected_variant_id"`
	EditorFormat      string         `json:"editor_format,omitempty"`
	BodyEdited        *bool          `json:"body_edited,omitempty"`
	Message           map[string]any `json:"message"`
}

// apiUpdateSlackMessageBody is the reviewer's edit of a Slack send: the text
// only. Recipient and thread are fixed at proposal time.
type apiUpdateSlackMessageBody struct {
	Text string `json:"text"`
}

// apiUpdateTextMessageBody is the reviewer's edit of a text
// (android_messages.send_message): the words only.
type apiUpdateTextMessageBody struct {
	Text string `json:"text"`
}

func (s *Service) apiListRequests(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		apiError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	filter := RequestFilter{Limit: 50}
	if raw := strings.TrimSpace(r.URL.Query().Get("limit")); raw != "" {
		limit, err := strconv.Atoi(raw)
		if err != nil || limit <= 0 || limit > apiMaxListLimit {
			apiError(w, http.StatusBadRequest, "limit must be between 1 and "+strconv.Itoa(apiMaxListLimit))
			return
		}
		filter.Limit = limit
	}
	if raw := strings.TrimSpace(r.URL.Query().Get("status")); raw != "" {
		for _, status := range strings.Split(raw, ",") {
			status = strings.TrimSpace(status)
			if status == "" {
				continue
			}
			if !apiStatusPattern.MatchString(status) {
				apiError(w, http.StatusBadRequest, "malformed status "+status)
				return
			}
			filter.Statuses = append(filter.Statuses, status)
		}
	}
	requests, err := s.store.ListRequests(r.Context(), filter)
	if err != nil {
		apiError(w, http.StatusInternalServerError, err.Error())
		return
	}
	items := make([]map[string]any, 0, len(requests))
	for _, request := range requests {
		items = append(items, s.requestJSON(request, false))
	}
	apiJSON(w, http.StatusOK, map[string]any{"requests": items})
}

func (s *Service) apiRequestRoute(w http.ResponseWriter, r *http.Request) {
	rest := strings.TrimPrefix(r.URL.Path, APIPath+"/requests/")
	parts := strings.Split(strings.Trim(rest, "/"), "/")
	if len(parts) == 0 || parts[0] == "" {
		http.NotFound(w, r)
		return
	}
	requestID := parts[0]
	actor := apiReviewerActorPrefix + strings.TrimSpace(strings.TrimPrefix(r.Header.Get("X-PDW-Client"), ""))
	if actor == apiReviewerActorPrefix {
		actor = apiReviewerActorPrefix + "ios"
	}
	if r.Method != http.MethodGet && !requestCanReview(r) {
		apiError(w, http.StatusForbidden, reviewerOnlyMessage)
		return
	}
	if webInline(r) && (r.Method != http.MethodGet || r.Header.Get("Origin") != "") && !s.allowWebInlineOrigin(w, r) {
		return
	}
	if r.Method != http.MethodGet && !s.checkExpectedRevision(r.Context(), w, requestID, r.URL.Query().Get("expected_revision")) {
		return
	}
	page, err := apiMutationPage(r)
	if err != nil {
		apiError(w, http.StatusBadRequest, err.Error())
		return
	}
	if _, err := apiOmit(r); err != nil {
		apiError(w, http.StatusBadRequest, err.Error())
		return
	}
	switch {
	case len(parts) == 1 && r.Method == http.MethodGet:
		s.apiWriteRequestPage(w, r, requestID, page)
	case len(parts) == 4 && parts[1] == "mutations" && parts[3] == "email-attachment" && r.Method == http.MethodGet:
		s.apiEmailAttachment(w, r, requestID, parts[2], r.URL.Query().Get("variant"), r.URL.Query().Get("index"))
	case len(parts) == 4 && parts[1] == "mutations" && parts[3] == "thread-message" && r.Method == http.MethodGet:
		s.apiThreadMessage(w, r, requestID, parts[2], r.URL.Query().Get("thread"), r.URL.Query().Get("message"))
	case len(parts) == 2 && parts[1] == "approve" && r.Method == http.MethodPost:
		if _, err := s.store.ApproveRequest(r.Context(), requestID, actor); err != nil {
			apiStoreError(w, err)
			return
		}
		s.apiWriteRequestPage(w, r, requestID, page)
	case len(parts) == 2 && parts[1] == "cancel" && r.Method == http.MethodPost:
		var body struct {
			Reason string `json:"reason"`
		}
		if err := decodeOptionalJSON(r, &body); err != nil {
			apiError(w, http.StatusBadRequest, "invalid JSON body")
			return
		}
		reason := strings.TrimSpace(body.Reason)
		if reason == "" {
			reason = "cancelled from the review"
		}
		if _, err := s.CancelRequest(r.Context(), requestID, CancelInput{Actor: actor, Reason: reason}); err != nil {
			var inputErr *proposalInputError
			var stateErr *RequestStateError
			if errors.As(err, &inputErr) || errors.As(err, &stateErr) {
				apiError(w, http.StatusConflict, err.Error())
				return
			}
			apiStoreError(w, err)
			return
		}
		s.apiWriteRequestPage(w, r, requestID, page)
	case len(parts) == 2 && parts[1] == "assign-principal" && r.Method == http.MethodPost:
		var body AssignPrincipalInput
		if err := decodeStrictJSON(r, &body, false); err != nil {
			apiError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
			return
		}
		if _, err := s.AssignRequestPrincipal(r.Context(), requestID, body, actor); err != nil {
			var inputErr *proposalInputError
			var stateErr *RequestStateError
			switch {
			case errors.As(err, &inputErr):
				apiError(w, http.StatusBadRequest, err.Error())
			case errors.As(err, &stateErr):
				apiError(w, http.StatusConflict, err.Error())
			default:
				apiStoreError(w, err)
			}
			return
		}
		s.apiWriteRequestPage(w, r, requestID, page)
	case len(parts) == 2 && parts[1] == "undo" && r.Method == http.MethodPost:
		// Undo proposes and approves the inverse of a thermostat change that
		// ran; the answer is the new request, not the undone one.
		undone, err := s.UndoRequest(r.Context(), requestID, actor)
		if err != nil {
			var inputErr *proposalInputError
			if errors.As(err, &inputErr) {
				apiError(w, http.StatusConflict, err.Error())
				return
			}
			apiStoreError(w, err)
			return
		}
		s.apiWriteRequestPage(w, r, undone.ID, page)
	case len(parts) == 2 && parts[1] == "reject" && r.Method == http.MethodPost:
		var body struct {
			Reason string `json:"reason"`
		}
		if err := decodeOptionalJSON(r, &body); err != nil {
			apiError(w, http.StatusBadRequest, "invalid JSON body")
			return
		}
		if _, err := s.store.RejectRequest(r.Context(), requestID, actor, strings.TrimSpace(body.Reason)); err != nil {
			apiStoreError(w, err)
			return
		}
		s.apiWriteRequestPage(w, r, requestID, page)
	case len(parts) == 2 && parts[1] == "supersede" && r.Method == http.MethodPost:
		var body struct {
			SupersededBy string `json:"superseded_by"`
		}
		if err := decodeOptionalJSON(r, &body); err != nil {
			apiError(w, http.StatusBadRequest, "invalid JSON body")
			return
		}
		supersededBy := strings.TrimSpace(body.SupersededBy)
		if err := validateSupersedeInput(requestID, supersededBy); err != nil {
			apiError(w, http.StatusBadRequest, err.Error())
			return
		}
		if _, err := s.store.SupersedeRequest(r.Context(), requestID, supersededBy, actor); err != nil {
			apiStoreError(w, err)
			return
		}
		s.apiWriteRequestPage(w, r, requestID, page)
	case len(parts) == 4 && parts[1] == "mutations" && parts[3] == "update-email" && r.Method == http.MethodPost:
		var body apiUpdateEmailBody
		if err := decodeOptionalJSONLimit(r, &body, 32<<20); err != nil {
			apiError(w, http.StatusBadRequest, "invalid JSON body")
			return
		}
		mutation, err := s.store.UpdateGmailEmailMutation(r.Context(), requestID, parts[2], gmailEmailUpdateInputFromJSON(body), actor)
		if err != nil {
			apiStoreError(w, err)
			return
		}
		apiWriteReview(w, r, "mutation", mutationJSON(mutation))
	case len(parts) == 4 && parts[1] == "mutations" && parts[3] == "update-slack-message" && r.Method == http.MethodPost:
		var body apiUpdateSlackMessageBody
		if err := decodeOptionalJSON(r, &body); err != nil {
			apiError(w, http.StatusBadRequest, "invalid JSON body")
			return
		}
		mutation, err := s.store.UpdateSlackMessageMutation(r.Context(), requestID, parts[2], UpdateSlackMessageMutationInput(body), actor)
		if err != nil {
			apiStoreError(w, err)
			return
		}
		apiWriteReview(w, r, "mutation", mutationJSON(mutation))
	case len(parts) == 4 && parts[1] == "mutations" && parts[3] == "update-text-message" && r.Method == http.MethodPost:
		var body apiUpdateTextMessageBody
		if err := decodeOptionalJSON(r, &body); err != nil {
			apiError(w, http.StatusBadRequest, "invalid JSON body")
			return
		}
		mutation, err := s.store.UpdateTextMessageMutation(r.Context(), requestID, parts[2], UpdateTextMessageMutationInput(body), actor)
		if err != nil {
			apiStoreError(w, err)
			return
		}
		apiWriteReview(w, r, "mutation", mutationJSON(mutation))
	case len(parts) == 4 && parts[1] == "mutations" && parts[3] == "remove" && r.Method == http.MethodPost:
		mutation, err := s.store.RemoveMutation(r.Context(), requestID, parts[2], actor)
		if err != nil {
			apiStoreError(w, err)
			return
		}
		apiWriteReview(w, r, "mutation", mutationJSON(mutation))
	case len(parts) == 4 && parts[1] == "mutations" && parts[3] == "restore" && r.Method == http.MethodPost:
		mutation, err := s.store.RestoreMutation(r.Context(), requestID, parts[2], actor)
		if err != nil {
			apiStoreError(w, err)
			return
		}
		apiWriteReview(w, r, "mutation", mutationJSON(mutation))
	default:
		http.NotFound(w, r)
	}
}

// reviewerOnlyMessage is the 403 an agent sees when it calls a review route.
const reviewerOnlyMessage = "only Zach's web or phone session can approve, deny, supersede, undo or edit a mutation request; " +
	"an agent proposes with propose_mutation, withdraws with withdraw_mutation and cancels its own approved request with cancel_mutation"

// requestCanReview reports whether the request's static-bearer principal may
// decide a mutation request. A request with no principal never may.
func requestCanReview(r *http.Request) bool {
	principal, ok := auth.PrincipalFromContext(r.Context())
	return ok && principal.CanReview()
}

// apiMutationPage reads ?offset=&limit= — the window of the request's
// mutations a detail read (or a decision's answer) carries.
func apiMutationPage(r *http.Request) (MutationPage, error) {
	page := MutationPage{Limit: apiDefaultMutationPage}
	query := r.URL.Query()
	if raw := strings.TrimSpace(query.Get("limit")); raw != "" {
		limit, err := strconv.Atoi(raw)
		if err != nil || limit <= 0 || limit > apiMaxMutationPage {
			return MutationPage{}, errors.New("limit must be between 1 and " + strconv.Itoa(apiMaxMutationPage))
		}
		page.Limit = limit
	}
	if raw := strings.TrimSpace(query.Get("offset")); raw != "" {
		offset, err := strconv.Atoi(raw)
		if err != nil || offset < 0 {
			return MutationPage{}, errors.New("offset must be a non-negative integer")
		}
		page.Offset = offset
	}
	return page, nil
}

func (s *Service) apiWriteRequestPage(w http.ResponseWriter, r *http.Request, requestID string, page MutationPage) {
	item, err := s.requestPageItem(r, requestID, page, nil)
	if err != nil {
		apiStoreError(w, err)
		return
	}
	apiWriteReview(w, r, "request", item)
}

// requestPageItem is one request with a page of its mutations, as the review
// API returns it. A non-nil keep drops the mutations it refuses from the page
// (the approval token surface hides what lies outside a token's grant); the
// page's offsets and the request's counts still describe the whole request.
func (s *Service) requestPageItem(r *http.Request, requestID string, page MutationPage, keep func(Mutation) bool) (map[string]any, error) {
	request, err := s.store.GetRequest(r.Context(), requestID, page)
	if err != nil {
		return nil, err
	}
	read := len(request.Mutations)
	if keep != nil {
		request.Mutations = slices.DeleteFunc(request.Mutations, func(m Mutation) bool { return !keep(m) })
	}
	item := s.requestJSON(request, true)
	s.attachPrintDocumentURLs(item, request)
	s.attachTextMessageAttachmentURLs(item, request)
	var nextOffset any
	if next := page.Offset + read; read > 0 && next < request.MutationCount {
		nextOffset = next
	}
	item["mutations_page"] = map[string]any{
		"offset":      page.Offset,
		"limit":       page.Limit,
		"total":       request.MutationCount,
		"next_offset": nextOffset,
	}
	return item, nil
}

func (s *Service) attachPrintDocumentURLs(item map[string]any, request Request) {
	if s.printDocSigner == nil {
		return
	}
	rawMutations, ok := item["mutations"].([]map[string]any)
	if !ok {
		return
	}
	for i, m := range request.Mutations {
		if i >= len(rawMutations) || m.Operation != PrinterPrintDocumentOperation {
			continue
		}
		preview := cloneMap(m.Preview)
		printPreview := cloneMap(mapFromAny(preview["print_document"]))
		printPreview["pdf_url"] = s.printDocumentInlineURL(request.ID, m.ID)
		preview["print_document"] = printPreview
		rawMutations[i]["preview"] = preview
	}
}

func (s *Service) attachTextMessageAttachmentURLs(item map[string]any, request Request) {
	if s.printDocSigner == nil {
		return
	}
	rawMutations, ok := item["mutations"].([]map[string]any)
	if !ok {
		return
	}
	for i, m := range request.Mutations {
		if i >= len(rawMutations) || m.Operation != AndroidMessagesSendMessageOperation {
			continue
		}
		preview := cloneMap(m.Preview)
		msgPreview := cloneMap(mapFromAny(preview["text_message"]))
		rawAttachments := mapSliceFromAny(msgPreview["attachments"])
		if len(rawAttachments) == 0 {
			continue
		}
		withURLs := make([]map[string]any, 0, len(rawAttachments))
		for idx, att := range rawAttachments {
			cloned := cloneMap(att)
			cloned["url"] = s.textMessageAttachmentInlineURL(request.ID, m.ID, idx)
			withURLs = append(withURLs, cloned)
		}
		msgPreview["attachments"] = withURLs
		preview["text_message"] = msgPreview
		rawMutations[i]["preview"] = preview
	}
}

func decodeOptionalJSON(r *http.Request, into any) error {
	return decodeOptionalJSONLimit(r, into, 64<<10)
}

func decodeOptionalJSONLimit(r *http.Request, into any, limit int64) error {
	raw, err := io.ReadAll(io.LimitReader(r.Body, limit+1))
	if int64(len(raw)) > limit {
		return errors.New("JSON body too large")
	}
	if err != nil {
		return err
	}
	if len(strings.TrimSpace(string(raw))) == 0 {
		return nil
	}
	return json.Unmarshal(raw, into)
}

func apiStoreError(w http.ResponseWriter, err error) {
	if errors.Is(err, ErrNotFound) {
		apiError(w, http.StatusNotFound, err.Error())
		return
	}
	// Store errors on approve/reject are state conflicts ("request is not
	// pending") far more often than outages; 409 lets the app say so.
	apiError(w, http.StatusConflict, err.Error())
}

func apiJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func apiError(w http.ResponseWriter, status int, message string) {
	apiJSON(w, status, map[string]any{"error": message})
}

// nullableTime translates the warehouse's "absent" sentinel (the epoch, never
// NULL) back to JSON null at the read interface, per the warehouse convention.
func nullableTime(value time.Time) any {
	if value.IsZero() || value.Unix() <= 0 {
		return nil
	}
	return value.UTC().Format(time.RFC3339)
}

// RequestJSON is the wire shape of one request: the row a list shows, or —
// withMutations — the review with whatever mutations the request carries (a
// page of them, from the API), which is also what a push notification
// carries so the phone can render a request before it has network.
func (s *Service) RequestJSON(request Request, withMutations bool) map[string]any {
	return s.requestJSON(request, withMutations)
}

func (s *Service) requestJSON(request Request, withMutations bool) map[string]any {
	item := map[string]any{
		"id":                     request.ID,
		"status":                 request.Status,
		"title":                  request.Title,
		"reason":                 request.Reason,
		"error":                  request.Error,
		"superseded_by":          request.SupersededBy,
		"replaces":               request.ReplacesRequestID,
		"revision":               request.Revision,
		"requested_by":           request.RequestedBy,
		"requested_by_token_id":  request.RequestedByTokenID,
		"requested_by_principal": request.RequestedByPrincipal,
		"approved_by":            request.ApprovedBy,
		"withdrawn_by":           request.WithdrawnBy,
		"withdrawn_at":           nullableTime(request.WithdrawnAt),
		"created_at":             nullableTime(request.CreatedAt),
		"updated_at":             nullableTime(request.UpdatedAt),
		"approved_at":            nullableTime(request.ApprovedAt),
		"executed_at":            nullableTime(request.ExecutedAt),
		"observed_at":            nullableTime(request.ObservedAt),
		// Approve now, run later: the earliest a step runs and the latest
		// deadline (null when it runs once approved); the review's "Runs at".
		"not_before":     nullableTime(request.NotBefore),
		"not_after":      nullableTime(request.NotAfter),
		"mutation_count": request.MutationCount,
		// What approving runs now, across every page of the request.
		"pending_mutation_count": request.PendingMutationCount,
		"review_url":             s.requestURL(request.ID),
		// Only a request nothing else can move may be closed out by naming
		// its replacement; the status list lives here, not in each client.
		"can_supersede": strings.TrimSpace(request.SupersededBy) == "" && requestIsSupersedable(request.Status),
		// The policy's decision: the review's "would auto-approve" badge.
		"policy": request.Policy,
	}
	// context and result are review detail, not list columns: a request's
	// context is the agent's whole proposal snapshot and result carries a
	// status per mutation, so on production the list of 200 requests was
	// 1.3 MB with them and both clients rendered neither. They ride with
	// the mutations.
	if withMutations {
		item["context"] = emptyMap(request.Context)
		item["result"] = emptyMap(request.Result)
		mutations := make([]map[string]any, 0, len(request.Mutations))
		for _, mutation := range request.Mutations {
			mutations = append(mutations, mutationJSON(mutation))
		}
		item["mutations"] = mutations
		item["can_undo"] = canUndo(request)
		item["can_cancel"] = canCancel(request)
	}
	return item
}

func mutationJSON(mutation Mutation) map[string]any {
	item := map[string]any{
		"id":            mutation.ID,
		"request_id":    mutation.RequestID,
		"request_index": mutation.RequestIndex,
		"provider":      mutation.Provider,
		"operation":     mutation.Operation,
		"account":       mutation.Account,
		"status":        mutation.Status,
		"title":         mutation.Title,
		"reason":        mutation.Reason,
		"payload":       emptyMap(mutation.Payload),
		"preview":       emptyMap(mutation.Preview),
		"result":        emptyMap(mutation.Result),
		"error":         mutation.Error,
		"revision":      mutation.Revision,
		"attempt_count": mutation.AttemptCount,
		"requested_by":  mutation.RequestedBy,
		"approved_by":   mutation.ApprovedBy,
		"created_at":    nullableTime(mutation.CreatedAt),
		"updated_at":    nullableTime(mutation.UpdatedAt),
		"approved_at":   nullableTime(mutation.ApprovedAt),
		"executed_at":   nullableTime(mutation.ExecutedAt),
		"observed_at":   nullableTime(mutation.ObservedAt),
		"not_before":    nullableTime(mutation.NotBefore),
		"not_after":     nullableTime(mutation.NotAfter),
		"precondition":  mutation.Precondition,
	}
	if isGmailEmailMutation(mutation) {
		item["email"] = gmailEmailView(mutation)
	}
	return item
}

func isGmailEmailMutation(mutation Mutation) bool {
	return mutation.Provider == "gmail" && mutation.Operation == GmailSendEmailOperation
}

func emptyMap(value map[string]any) map[string]any {
	if value == nil {
		return map[string]any{}
	}
	return value
}
