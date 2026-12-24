package mutations

import (
	"encoding/base64"
	"errors"
	"net/http"
	"slices"
	"strconv"
	"strings"
)

// A review read names the parts it does not need up front in ?omit=, a comma
// list. An email's attachment is stored inline in the payload, the preview and
// the email view, so without this one file's bytes come back several times over
// before anything can be shown.
const (
	// omitAttachmentData leaves out every data_base64 and gives size_bytes in
	// its place. The bytes are read one file at a time (apiEmailAttachment).
	omitAttachmentData = "attachment_data"
	// omitThreadText leaves out the plain text of a mail thread's messages that
	// also have HTML, for a client that shows the HTML.
	omitThreadText = "thread_text"
)

func apiOmit(r *http.Request) ([]string, error) {
	raw := strings.TrimSpace(r.URL.Query().Get("omit"))
	if raw == "" {
		return nil, nil
	}
	parts := strings.Split(raw, ",")
	for _, part := range parts {
		if part != omitAttachmentData && part != omitThreadText {
			return nil, errors.New("omit takes " + omitAttachmentData + " and " + omitThreadText)
		}
	}
	return parts, nil
}

// omitFrom returns value without the omitted parts. It copies what it changes:
// the maps are the stored request's own.
func omitFrom(value any, omit []string) any {
	if len(omit) == 0 {
		return value
	}
	switch v := value.(type) {
	case map[string]any:
		out := make(map[string]any, len(v)+1)
		for key, item := range v {
			if encoded, ok := item.(string); ok && key == "data_base64" && slices.Contains(omit, omitAttachmentData) {
				out["size_bytes"] = decodedSize(encoded)
				continue
			}
			out[key] = omitFrom(item, omit)
		}
		if messages, ok := out["messages"].([]any); ok && slices.Contains(omit, omitThreadText) {
			for _, item := range messages {
				if message, ok := item.(map[string]any); ok && strings.TrimSpace(stringFromAny(message["body_html"])) != "" {
					delete(message, "body_text")
				}
			}
		}
		return out
	case []any:
		out := make([]any, len(v))
		for i, item := range v {
			out[i] = omitFrom(item, omit)
		}
		return out
	case []map[string]any:
		out := make([]any, len(v))
		for i, item := range v {
			out[i] = omitFrom(item, omit)
		}
		return out
	default:
		return value
	}
}

// apiWriteReview answers with a request or a mutation, less what ?omit= names.
func apiWriteReview(w http.ResponseWriter, r *http.Request, name string, item map[string]any) {
	omit, _ := apiOmit(r) // apiRequestRoute has refused a malformed one
	apiJSON(w, http.StatusOK, omitFrom(map[string]any{name: item}, omit))
}

func decodedSize(encoded string) int {
	return base64.StdEncoding.DecodedLen(len(encoded)) - strings.Count(encoded[max(0, len(encoded)-2):], "=")
}

// apiEmailAttachment answers one file of an email proposal, by the version it
// belongs to ("" for the email as it stands) and its place in that version's
// list, exactly as stored: what approval would send.
func (s *Service) apiEmailAttachment(w http.ResponseWriter, r *http.Request, requestID, mutationID, variantID, index string) {
	for page := (MutationPage{Limit: apiMaxMutationPage}); ; page.Offset += page.Limit {
		request, err := s.store.GetRequest(r.Context(), requestID, page)
		if err != nil {
			apiStoreError(w, err)
			return
		}
		for _, mutation := range request.Mutations {
			if mutation.ID != mutationID {
				continue
			}
			attachment, ok := emailAttachmentAt(mutation, variantID, index)
			if !ok {
				apiError(w, http.StatusNotFound, "no such attachment")
				return
			}
			apiJSON(w, http.StatusOK, map[string]any{"attachment": attachment})
			return
		}
		if len(request.Mutations) < page.Limit {
			apiError(w, http.StatusNotFound, "no such attachment")
			return
		}
	}
}

func emailAttachmentAt(mutation Mutation, variantID, index string) (map[string]any, bool) {
	i, err := strconv.Atoi(index)
	if err != nil || i < 0 || !isGmailEmailMutation(mutation) {
		return nil, false
	}
	message := gmailEmailPreview(mutation)
	if variantID != "" {
		variants := gmailEmailVariants(mutation, message)
		at := slices.IndexFunc(variants, func(v gmailEmailVariant) bool { return v.ID == variantID })
		if at < 0 {
			return nil, false
		}
		message = variants[at].Message
	}
	attachments := mapSliceFromAny(message["attachments"])
	if i >= len(attachments) {
		return nil, false
	}
	return attachments[i], true
}
