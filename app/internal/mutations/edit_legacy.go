package mutations

import (
	"context"
	"net/http"
	"strings"
)

// The per-kind edit routes a phone build from before the shared route still
// calls: update-email, update-slack-message and update-text-message. Each turns
// its body into the shared edit's fields. They take a request without a
// revision, always send an email whole, and answer with the mutation alone.
// Delete this file, and its cases in api.go, once no installed build uses them.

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

func isLegacyEditRoute(name string) bool {
	return name == "update-email" || name == "update-slack-message" || name == "update-text-message"
}

func (s *Service) apiLegacyEdit(w http.ResponseWriter, r *http.Request, requestID, mutationID, route, actor string) {
	fields, operation, err := legacyEditFields(r, route)
	if err != nil {
		apiError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	mutation, err := s.legacyEdit(r.Context(), requestID, mutationID, operation, fields, r.URL.Query().Get("expected_revision"), actor)
	if err != nil {
		apiStoreError(w, err) // these builds know 404 and 409 alone
		return
	}
	apiWriteReview(w, r, "mutation", mutationJSON(mutation))
}

func (s *Service) legacyEdit(ctx context.Context, requestID, mutationID, operation string, fields map[string]any, revision, actor string) (Mutation, error) {
	in := EditMutationInput{Fields: fields}
	if strings.TrimSpace(revision) != "" {
		expected, err := requiredRevision(revision)
		if err != nil {
			return Mutation{}, err
		}
		in.ExpectedRevision = expected
	} else {
		current, err := s.store.GetRequest(ctx, requestID, MutationPage{Limit: 1})
		if err != nil {
			return Mutation{}, err
		}
		in.ExpectedRevision = current.Revision
	}
	in.operation = operation
	return s.store.EditMutation(ctx, requestID, mutationID, in, actor)
}

func legacyEditFields(r *http.Request, route string) (map[string]any, string, error) {
	switch route {
	case "update-slack-message":
		var body apiUpdateSlackMessageBody
		err := decodeOptionalJSON(r, &body)
		return map[string]any{"text": body.Text}, SlackSendMessageOperation, err
	case "update-text-message":
		var body apiUpdateTextMessageBody
		err := decodeOptionalJSON(r, &body)
		return map[string]any{"text": body.Text}, AndroidMessagesSendMessageOperation, err
	}
	var body apiUpdateEmailBody
	if err := decodeOptionalJSONLimit(r, &body, editBodyLimit); err != nil {
		return nil, "", err
	}
	return legacyEmailFields(body), GmailSendEmailOperation, nil
}

// legacyEmailFields is an old build's whole email as the shared edit's fields.
// The thread fields it echoes back are dropped: PDW keeps the stored ones.
func legacyEmailFields(body apiUpdateEmailBody) map[string]any {
	mode := strings.TrimSpace(body.DeliveryMode)
	if mode == "" {
		mode = "send"
	}
	fields := map[string]any{
		"delivery_mode":     mode,
		"message.to":        addressListFromAny(body.Message["to"]),
		"message.cc":        addressListFromAny(body.Message["cc"]),
		"message.bcc":       addressListFromAny(body.Message["bcc"]),
		"message.subject":   strings.TrimSpace(stringFromAny(body.Message["subject"])),
		"message.body_text": stringFromAny(body.Message["body_text"]),
		"message.body_html": stringFromAny(body.Message["body_html"]),
	}
	if attachments, ok := body.Message["attachments"]; ok {
		if attachments == nil {
			attachments = []any{}
		}
		fields["message.attachments"] = attachments
	}
	if id := strings.TrimSpace(body.SelectedVariantID); id != "" {
		fields["selected_variant_id"] = id
	}
	if format := strings.TrimSpace(body.EditorFormat); format != "" {
		fields["editor_format"] = format
	}
	if body.BodyEdited != nil {
		fields["body_edited"] = *body.BodyEdited
	}
	return fields
}
