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
	// omitThreadQuotes leaves out what the messages of a replied-to thread quote,
	// which is mostly the thread again, once per message. A message that quotes
	// says quoted_omitted, and apiThreadQuote answers what. The preview's copy of
	// the thread, which the email view repeats, goes with them.
	omitThreadQuotes = "thread_quotes"
)

var omittable = []string{omitAttachmentData, omitThreadText, omitThreadQuotes}

func apiOmit(r *http.Request) ([]string, error) {
	raw := strings.TrimSpace(r.URL.Query().Get("omit"))
	if raw == "" {
		return nil, nil
	}
	parts := strings.Split(raw, ",")
	for _, part := range parts {
		if !slices.Contains(omittable, part) {
			return nil, errors.New("omit takes " + strings.Join(omittable, ", "))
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
		email, isEmail := out["email"].(map[string]any)
		preview, isMutation := out["preview"].(map[string]any)
		if isEmail && isMutation && slices.Contains(omit, omitThreadQuotes) {
			delete(preview, "reply_threads")
			email["reply_threads"] = withoutQuotes(email["reply_threads"])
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

func withoutQuotes(replyThreads any) []map[string]any {
	threads := mapSliceFromAny(replyThreads)
	for _, thread := range threads {
		messages := mapSliceFromAny(thread["messages"])
		for _, message := range messages {
			if stringFromAny(message["quoted_html"]) != "" {
				message["quoted_omitted"] = true
			}
			delete(message, "quoted_html")
		}
		thread["messages"] = messages
	}
	return threads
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
	s.apiMutationPart(w, r, requestID, mutationID, "attachment", func(mutation Mutation) (any, bool) {
		return emailAttachmentAt(mutation, variantID, index)
	})
}

// apiThreadQuote answers what one message of a replied-to thread quotes.
func (s *Service) apiThreadQuote(w http.ResponseWriter, r *http.Request, requestID, mutationID, threadID, messageID string) {
	s.apiMutationPart(w, r, requestID, mutationID, "quoted_html", func(mutation Mutation) (any, bool) {
		return threadQuote(mutation, threadID, messageID)
	})
}

// apiMutationPart answers, as name, the part of one mutation that a review read
// left out.
func (s *Service) apiMutationPart(w http.ResponseWriter, r *http.Request, requestID, mutationID, name string, part func(Mutation) (any, bool)) {
	missing := "no such " + strings.ReplaceAll(name, "_", " ")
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
			found, ok := part(mutation)
			if !ok {
				apiError(w, http.StatusNotFound, missing)
				return
			}
			apiJSON(w, http.StatusOK, map[string]any{name: found})
			return
		}
		if len(request.Mutations) < page.Limit {
			apiError(w, http.StatusNotFound, missing)
			return
		}
	}
}

func threadQuote(mutation Mutation, threadID, messageID string) (string, bool) {
	if !isGmailEmailMutation(mutation) {
		return "", false
	}
	for _, thread := range gmailEmailReplyThreads(mutation) {
		if stringFromAny(thread["thread_id"]) != threadID {
			continue
		}
		for _, message := range mapSliceFromAny(thread["messages"]) {
			if stringFromAny(message["message_id"]) == messageID {
				_, quoted := splitGmailQuotedHTML(stringFromAny(message["body_html"]))
				return quoted, quoted != ""
			}
		}
	}
	return "", false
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
