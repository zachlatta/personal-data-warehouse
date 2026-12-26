package mutations

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
)

// The shared edit route, for the web page and phone (api.go) and the review
// card inside a chat (review_inline.go):
//
//	POST /api/mutations/requests/{id}/mutations/{mid}/edit?expected_revision=N
//	POST /mutation-review/inline/requests/{id}/mutations/{mid}/edit
//
// The body, or the inline form's payload field, is {"fields": {path: value}}
// with only what changed. The answer is the mutation and the request as a
// review reads them, with the revision the next edit must name.

const (
	// Only an email can carry files, and only it may be this large.
	editBodyLimit      = inlineEmailFormLimit
	smallEditBodyLimit = inlineTextFormLimit
)

func decodeEdit(raw []byte) (map[string]any, error) {
	var body struct {
		Fields map[string]any `json:"fields"`
	}
	if err := json.Unmarshal(raw, &body); err != nil {
		return nil, &EditError{HTTPStatus: http.StatusBadRequest, Message: "invalid JSON body"}
	}
	if len(body.Fields) == 0 {
		return nil, &EditError{HTTPStatus: http.StatusBadRequest, Message: "fields must name at least one changed field"}
	}
	if len(raw) > smallEditBodyLimit {
		email := false
		for path := range body.Fields {
			email = email || strings.HasPrefix(path, "message.")
		}
		if !email {
			return nil, &EditError{HTTPStatus: http.StatusRequestEntityTooLarge, Message: "this edit is too large"}
		}
	}
	return body.Fields, nil
}

func requiredRevision(raw string) (int64, error) {
	revision, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 64)
	if err != nil || revision <= 0 {
		return 0, badEditField("expected_revision", "expected_revision must be the revision of the request you are editing")
	}
	return revision, nil
}

// saveEdit stores one edit and returns the answer both routes give.
func (s *Service) saveEdit(ctx context.Context, requestID, mutationID string, raw []byte, revision string, actor string, page MutationPage) (map[string]any, error) {
	expected, err := requiredRevision(revision)
	if err != nil {
		return nil, err
	}
	fields, err := decodeEdit(raw)
	if err != nil {
		return nil, err
	}
	mutation, err := s.store.EditMutation(ctx, requestID, mutationID, EditMutationInput{ExpectedRevision: expected, Fields: fields}, actor)
	if err != nil {
		return nil, err
	}
	// Read back as a review does, so the card shows what every other surface
	// will: the day around a moved event, the thermostat as it is now.
	request, err := s.store.GetRequest(ctx, requestID, page)
	if err != nil {
		return nil, err
	}
	item := s.reviewJSON(request)
	attachMutationsPage(item, request, page, len(request.Mutations))
	var row map[string]any
	for _, candidate := range item["mutations"].([]map[string]any) {
		if candidate["id"] == mutationID {
			row = candidate
		}
	}
	if row == nil {
		// It lies outside the page that was asked for.
		row, _, _ = s.readBack(ctx, mutation)
	}
	return map[string]any{"mutation": row, "request": item, "revision": request.Revision, "status": request.Status}, nil
}

// readBack is a mutation just written as a review reads it, and its request;
// without them, the row as it was written.
func (s *Service) readBack(ctx context.Context, mutation Mutation) (map[string]any, Request, error) {
	request, err := s.store.GetRequest(ctx, mutation.RequestID, MutationPage{Offset: int(mutation.RequestIndex), Limit: 1})
	if err == nil && len(request.Mutations) == 1 && request.Mutations[0].ID == mutation.ID {
		return s.reviewJSON(request)["mutations"].([]map[string]any)[0], request, nil
	}
	row := mutationJSON(mutation)
	if mutation.Status == StatusPendingReview {
		row["edit"] = editDescriptor(mutation)
	}
	return row, request, err
}

// changeWhatRuns leaves a change out of its request (action remove) or puts it
// back (restore), and returns the answer both routes give: the change, and the
// request's revision and counts, which the next call has to name.
func (s *Service) changeWhatRuns(ctx context.Context, requestID, mutationID, action string, revision int64, actor string) (map[string]any, error) {
	change := s.store.RemoveMutation
	if action == "restore" {
		change = s.store.RestoreMutation
	}
	mutation, err := change(ctx, requestID, mutationID, revision, actor)
	if err != nil {
		return nil, err
	}
	row, request, err := s.readBack(ctx, mutation)
	answer := map[string]any{"mutation": row}
	if err == nil {
		// Without these a card reads the request again: the change is made.
		answer["revision"], answer["status"], answer["pending_mutation_count"] = request.Revision, request.Status, request.PendingMutationCount
	}
	return answer, nil
}

// reviewJSON is a request as a review surface that can edit it reads it.
func (s *Service) reviewJSON(request Request) map[string]any {
	item := s.requestJSON(request, true)
	s.attachPrintDocumentURLs(item, request)
	s.attachTextMessageAttachmentURLs(item, request)
	attachEditDescriptors(item, request)
	return item
}

func (s *Service) apiEdit(w http.ResponseWriter, r *http.Request, requestID, mutationID, actor string, page MutationPage) {
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, editBodyLimit))
	if err != nil {
		apiError(w, http.StatusBadRequest, "could not read the edit: "+err.Error())
		return
	}
	answer, err := s.saveEdit(r.Context(), requestID, mutationID, raw, r.URL.Query().Get("expected_revision"), actor, page)
	if err != nil {
		writeEditError(w, err)
		return
	}
	omit, _ := apiOmit(r) // apiRequestRoute has refused a malformed one
	apiJSON(w, http.StatusOK, omitFrom(answer, omit))
}

// revisionApprover is a queue that checks the revision a reviewer saw under
// the same lock the approval takes.
type revisionApprover interface {
	ApproveRequestAt(ctx context.Context, id string, actor string, revision int64) (Request, error)
}

// approveAt approves the version of a request the reviewer saw. checkExpectedRevision
// has refused a malformed revision; none means the client does not send one.
func (s *Service) approveAt(ctx context.Context, requestID, actor, revision string) (Request, error) {
	expected, err := strconv.ParseInt(strings.TrimSpace(revision), 10, 64)
	if queue, ok := s.store.(revisionApprover); ok && err == nil {
		return queue.ApproveRequestAt(ctx, requestID, actor, expected)
	}
	return s.store.ApproveRequest(ctx, requestID, actor)
}

// writeEditError answers an edit PDW refused.
func writeEditError(w http.ResponseWriter, err error) {
	w.Header().Set("Cache-Control", "no-store")
	var editErr *EditError
	var stateErr *RequestStateError
	switch {
	case errors.As(err, &editErr):
		apiJSON(w, editErr.HTTPStatus, editErr.body())
	case errors.As(err, &stateErr):
		apiJSON(w, http.StatusConflict, map[string]any{"error": stateErr.Message, "conflict": true, "revision": stateErr.Revision, "status": stateErr.Status})
	case errors.Is(err, ErrNotFound):
		apiError(w, http.StatusNotFound, err.Error())
	default:
		apiError(w, http.StatusInternalServerError, "could not save this edit: "+err.Error())
	}
}
