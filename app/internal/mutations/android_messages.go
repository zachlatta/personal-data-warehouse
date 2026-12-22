package mutations

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"mime"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/zachlatta/personal-data-warehouse/app/internal/warehouse"
)

// Android Messages sends are executed on Zach's phone, not in the cloud worker:
// SMS and RCS have no server API, and the only way to send as Zach is Google
// Messages itself on his Pixel. The proposal, review and edit halves live here
// with every other mutation type; the executor is `pdw mutations
// android-messages` on porygon, which claims exactly this provider and asks the
// phone (over its root SSH login) to send through Messages' own no-UI send
// service. Google Messages picks RCS or SMS/MMS for the conversation itself,
// exactly as when Zach taps send.

// androidMessagesTextLimit bounds a proposed text. RCS accepts far more, but a
// text longer than this is almost certainly a document pasted into the wrong
// tool, and an SMS fallback would split it into dozens of parts.
const androidMessagesTextLimit = 4000

const (
	// androidMessagesMaxAttachmentBytes bounds one proposed media attachment
	// (photo, video, audio, document). Stored inline as base64 in the mutation
	// payload, stripped on review reads and served over a signed preview URL.
	androidMessagesMaxAttachmentBytes = 20 << 20
	// androidMessagesMaxAttachments bounds attachments per single send_message
	// mutation. Android's `am startservice` carries one EXTRA_STREAM Uri per
	// intent, so one mutation sends one message with at most one attachment; to
	// send several files, propose one mutation per file in the same request.
	androidMessagesMaxAttachments   = 1
	textMessageAttachmentSignPrefix = "text-message-attachment:"
)

var (
	// ErrTextMessageAttachmentMissing is returned when a mutation has no
	// attachment at the requested index.
	ErrTextMessageAttachmentMissing = errors.New("text message attachment is missing")
	// ErrTextMessageAttachmentCorrupt is returned when a stored attachment
	// cannot be decoded or fails its sha256 check.
	ErrTextMessageAttachmentCorrupt = errors.New("text message attachment is corrupt")
)

// TextMessageAttachmentFile is one verified attachment ready to serve to a
// reviewer.
type TextMessageAttachmentFile struct {
	MutationID  string
	Index       int
	Filename    string
	ContentType string
	Data        []byte
	SHA256      string
}

type textMessageAttachmentStore interface {
	GetTextMessageAttachment(ctx context.Context, requestID, mutationID string, index int) (TextMessageAttachmentFile, error)
}

type validatedTextAttachment struct {
	Filename    string
	ContentType string
	Encoded     string
	SizeBytes   int
	SHA256      string
}

func isAndroidMessagesSendMutation(mutation Mutation) bool {
	return mutation.Operation == AndroidMessagesSendMessageOperation
}

// normalizeAndroidMessagesRecipient is the phone number Messages keys a
// one-to-one conversation by, in E.164 form. Email addresses were iMessage
// handles: a Pixel cannot text them, so they are refused rather than sent as
// something else.
func normalizeAndroidMessagesRecipient(value string) (string, error) {
	trimmed := strings.TrimSpace(value)
	if trimmed == "" {
		return "", errors.New("must include recipient: an E.164 phone number (+13105550123)")
	}
	if strings.Contains(trimmed, "@") {
		return "", fmt.Errorf("recipient %q is an email address; texts from the Pixel go to phone numbers only (an email was an iMessage handle)", value)
	}
	return normalizeAppleMessagesRecipient(trimmed)
}

// androidMessagesGroupLimit bounds a group text. Google Messages starts a
// group of any size, but a text to more people than this is a broadcast, and
// every member of a group sees every other member's number.
const androidMessagesGroupLimit = 10

// androidMessagesGroupRecipients is a group text's members, normalized, in
// the order proposed. A group is two or more distinct numbers: one person is
// `recipient`, and the same number twice would be a typo the reviewer might
// miss.
func androidMessagesGroupRecipients(mutation MutationInput) ([]string, error) {
	if text, ok := mutation.RecipientsRaw.(string); ok && strings.TrimSpace(text) != "" {
		return nil, errors.New("recipients must be a JSON array of E.164 phone numbers, not one string")
	}
	// Recipients drops blank entries; a blank in the proposed list is refused
	// rather than silently narrowing the group.
	if items, ok := mutation.RecipientsRaw.([]any); ok && len(items) != len(mutation.Recipients) {
		return nil, errors.New("recipients has an empty entry; list only the members' phone numbers")
	}
	if len(mutation.Recipients) < 2 {
		return nil, errors.New("recipients needs at least two phone numbers for a group text; for one person use recipient")
	}
	if len(mutation.Recipients) > androidMessagesGroupLimit {
		return nil, fmt.Errorf("recipients lists %d numbers; a group text goes to at most %d", len(mutation.Recipients), androidMessagesGroupLimit)
	}
	out := make([]string, 0, len(mutation.Recipients))
	seen := map[string]bool{}
	for _, value := range mutation.Recipients {
		number, err := normalizeAndroidMessagesRecipient(value)
		if err != nil {
			return nil, err
		}
		if seen[number] {
			return nil, fmt.Errorf("recipients lists %s twice", number)
		}
		seen[number] = true
		out = append(out, number)
	}
	return out, nil
}

func isAndroidMessagesGroupInput(mutation MutationInput) bool {
	return mutation.RecipientsRaw != nil
}

// parseAndroidMessagesAttachments validates the optional attachments array on
// an android_messages.send_message proposal.
func parseAndroidMessagesAttachments(mutation MutationInput) ([]validatedTextAttachment, error) {
	if mutation.Raw != nil {
		if _, hasSingular := mutation.Raw["attachment"]; hasSingular {
			return nil, errors.New("use attachments (a JSON array of {filename, content_type, data_base64}), not attachment")
		}
	}
	if mutation.AttachmentsRaw == nil {
		return nil, nil
	}
	var items []any
	switch v := mutation.AttachmentsRaw.(type) {
	case []any:
		items = v
	case []map[string]any:
		for _, item := range v {
			items = append(items, item)
		}
	default:
		return nil, errors.New("attachments must be a JSON array of {filename, content_type, data_base64}")
	}
	if len(items) == 0 {
		return nil, nil
	}
	if len(items) > androidMessagesMaxAttachments {
		return nil, fmt.Errorf("attachments supports at most %d file per message; to send multiple files, propose one %s mutation per file in the same request", androidMessagesMaxAttachments, AndroidMessagesSendMessageOperation)
	}
	out := make([]validatedTextAttachment, 0, len(items))
	for i, item := range items {
		a, ok := item.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("attachment %d must be an object", i+1)
		}
		for key := range a {
			if key != "filename" && key != "content_type" && key != "data_base64" {
				return nil, fmt.Errorf("attachment %d has unknown field %q", i+1, key)
			}
		}
		name, ok := a["filename"].(string)
		if !ok || strings.TrimSpace(name) == "" || len(name) > 255 || name == "." || name == ".." ||
			strings.ContainsAny(name, "/\\") || strings.ContainsFunc(name, func(r rune) bool { return r < 32 || r == 127 }) {
			return nil, fmt.Errorf("attachment %d needs a filename without paths or control characters (max 255 UTF-8 bytes)", i+1)
		}
		ct, ok := a["content_type"].(string)
		ct = strings.TrimSpace(ct)
		if !ok || !attachmentContentType.MatchString(ct) || strings.HasPrefix(strings.ToLower(ct), "multipart/") {
			return nil, fmt.Errorf("attachment %d needs a non-multipart content_type such as image/jpeg or video/mp4 (no parameters)", i+1)
		}
		encoded, ok := a["data_base64"].(string)
		if !ok || encoded == "" || len(encoded) > base64.StdEncoding.EncodedLen(androidMessagesMaxAttachmentBytes) || strings.ContainsAny(encoded, "\r\n") {
			return nil, fmt.Errorf("attachment %d needs standard base64 data on one line, at most 20 MiB decoded", i+1)
		}
		data, err := base64.StdEncoding.Strict().DecodeString(encoded)
		if err != nil {
			return nil, fmt.Errorf("attachment %d has invalid standard base64 data", i+1)
		}
		if len(data) == 0 {
			return nil, fmt.Errorf("attachment %d must not be empty", i+1)
		}
		if len(data) > androidMessagesMaxAttachmentBytes {
			return nil, fmt.Errorf("attachment %d must be at most 20 MiB decoded", i+1)
		}
		sum := sha256.Sum256(data)
		out = append(out, validatedTextAttachment{
			Filename:    strings.TrimSpace(name),
			ContentType: strings.ToLower(ct),
			Encoded:     encoded,
			SizeBytes:   len(data),
			SHA256:      hex.EncodeToString(sum[:]),
		})
	}
	return out, nil
}

// validateAndroidMessagesSendMessage rejects at proposal time what the
// executor could only discover after a human had already approved it.
func validateAndroidMessagesSendMessage(mutation MutationInput) error {
	if isAndroidMessagesGroupInput(mutation) {
		if strings.TrimSpace(mutation.Recipient) != "" {
			return errors.New("use recipient for one person or recipients for a group text, not both")
		}
		if _, err := androidMessagesGroupRecipients(mutation); err != nil {
			return err
		}
	} else if _, err := normalizeAndroidMessagesRecipient(mutation.Recipient); err != nil {
		return err
	}
	if service := strings.ToLower(strings.TrimSpace(mutation.Service)); service != "" && service != "auto" {
		return fmt.Errorf("service %q is not supported: Google Messages picks RCS or SMS for the conversation itself", mutation.Service)
	}
	if seen := strings.TrimSpace(mutation.LastSeenMessageAt); seen != "" {
		parsed, err := time.Parse(time.RFC3339Nano, seen)
		if err != nil {
			return fmt.Errorf("last_seen_message_at %q must be an RFC3339 timestamp", seen)
		}
		if parsed.After(time.Now().UTC().Add(30 * time.Second)) {
			return fmt.Errorf("last_seen_message_at %q cannot be in the future", seen)
		}
	}
	attachments, err := parseAndroidMessagesAttachments(mutation)
	if err != nil {
		return err
	}
	return validateTextMessageText(mutation.Text, len(attachments) > 0)
}

func validateTextMessageText(text string, hasAttachments bool) error {
	if strings.TrimSpace(text) == "" {
		if hasAttachments {
			return nil
		}
		return errors.New("must include text: the message to send (or attachments)")
	}
	if count := utf8.RuneCountInString(text); count > androidMessagesTextLimit {
		return fmt.Errorf("text is %d characters; at most %d", count, androidMessagesTextLimit)
	}
	return nil
}

// androidMessagesPayload is what the executor runs: `recipient` for a
// one-to-one text, `recipients` (never both) for a group text, plus optional
// `attachments` carrying inline base64 bytes for the local worker.
func androidMessagesPayload(mutation MutationInput) map[string]any {
	text := strings.TrimRight(mutation.Text, " \t\r\n")
	payload := map[string]any{"text": text}
	if isAndroidMessagesGroupInput(mutation) {
		members, _ := androidMessagesGroupRecipients(mutation)
		recipients := make([]any, 0, len(members))
		for _, member := range members {
			recipients = append(recipients, member)
		}
		payload["recipients"] = recipients
	} else {
		recipient, _ := normalizeAndroidMessagesRecipient(mutation.Recipient)
		payload["recipient"] = recipient
	}
	if seen := strings.TrimSpace(mutation.LastSeenMessageAt); seen != "" {
		if parsed, err := time.Parse(time.RFC3339Nano, seen); err == nil {
			payload["last_seen_message_at"] = parsed.UTC().Format(time.RFC3339Nano)
		}
	}
	if attachments, err := parseAndroidMessagesAttachments(mutation); err == nil && len(attachments) > 0 {
		items := make([]any, 0, len(attachments))
		for _, att := range attachments {
			items = append(items, map[string]any{
				"filename":     att.Filename,
				"content_type": att.ContentType,
				"data_base64":  att.Encoded,
				"size_bytes":   att.SizeBytes,
				"sha256":       att.SHA256,
			})
		}
		payload["attachments"] = items
	}
	return payload
}

func androidMessagesTitle(mutation MutationInput) string {
	var base string
	if isAndroidMessagesGroupInput(mutation) {
		members, err := androidMessagesGroupRecipients(mutation)
		if err != nil {
			members = mutation.Recipients
		}
		base = "Group text " + strings.Join(members, ", ")
	} else {
		recipient, err := normalizeAndroidMessagesRecipient(mutation.Recipient)
		if err != nil {
			recipient = strings.TrimSpace(mutation.Recipient)
		}
		base = "Text " + recipient
	}
	if attachments, err := parseAndroidMessagesAttachments(mutation); err == nil && len(attachments) > 0 {
		return fmt.Sprintf("%s (%s)", base, attachments[0].Filename)
	}
	return base
}

const androidMessagesEffect = "Sends this text as Zach from Google Messages on his Pixel (RCS when the conversation has it, otherwise SMS). It cannot be unsent once delivered."

const androidMessagesGroupEffect = "Sends this text as Zach from Google Messages on his Pixel to one group conversation with every number listed, starting the group if it does not exist yet (an RCS group when every member has RCS, otherwise a group MMS). Everyone in it sees every member's number and every reply. It cannot be unsent once delivered."

func androidMessagesEffectText(group bool, hasText bool, attachments []map[string]any) string {
	if len(attachments) == 0 {
		if group {
			return androidMessagesGroupEffect
		}
		return androidMessagesEffect
	}
	att := attachments[0]
	label := stringFromAny(att["content_type"])
	if size := int64FromAny(att["size_bytes"]); size > 0 {
		label = fmt.Sprintf("%s, %s", label, formatAttachmentBytes(size))
	}
	what := fmt.Sprintf("this attachment (%s)", label)
	if hasText {
		what = fmt.Sprintf("this text and attachment (%s)", label)
	}
	if group {
		return fmt.Sprintf("Sends %s as Zach from Google Messages on his Pixel to one group conversation with every number listed, starting the group if it does not exist yet (an RCS group when every member has RCS, otherwise a group MMS). Everyone in it sees every member's number and every reply. It cannot be unsent once delivered.", what)
	}
	return fmt.Sprintf("Sends %s as Zach from Google Messages on his Pixel (RCS when the conversation has it, otherwise MMS). It cannot be unsent once delivered.", what)
}

func formatAttachmentBytes(n int64) string {
	switch {
	case n >= 1<<20:
		return fmt.Sprintf("%.1f MiB", float64(n)/(1<<20))
	case n >= 1<<10:
		return fmt.Sprintf("%.1f KiB", float64(n)/(1<<10))
	default:
		return fmt.Sprintf("%d B", n)
	}
}

// attachmentMetadataSlice strips data_base64 from a payload's attachments list
// so review previews and API responses never carry raw media bytes.
func attachmentMetadataSlice(raw any) []map[string]any {
	items := mapSliceFromAny(raw)
	if len(items) == 0 {
		return nil
	}
	out := make([]map[string]any, 0, len(items))
	for _, item := range items {
		meta := map[string]any{
			"filename":     stringFromAny(item["filename"]),
			"content_type": stringFromAny(item["content_type"]),
			"size_bytes":   int64FromAny(item["size_bytes"]),
			"sha256":       stringFromAny(item["sha256"]),
		}
		if u := stringFromAny(item["url"]); u != "" {
			meta["url"] = u
		}
		out = append(out, meta)
	}
	return out
}

// stripAndroidMessagesAttachmentBytes removes data_base64 from payload
// attachments on review reads so megabytes of media never enter GetRequest
// JSON or push notifications.
func stripAndroidMessagesAttachmentBytes(mutations []Mutation) []Mutation {
	for i := range mutations {
		if !isAndroidMessagesSendMutation(mutations[i]) {
			continue
		}
		if _, ok := mutations[i].Payload["attachments"]; !ok {
			continue
		}
		payload := cloneMap(mutations[i].Payload)
		payload["attachments"] = attachmentMetadataSlice(payload["attachments"])
		mutations[i].Payload = payload
	}
	return mutations
}

// androidMessagesGroupMembers is a stored group text's members; nil for a
// one-to-one text.
func androidMessagesGroupMembers(payload map[string]any) []string {
	if _, ok := payload["recipients"]; !ok {
		return nil
	}
	return stringSliceFromAny(payload["recipients"])
}

// androidMessagesPreview is the proposal-time preview: exactly who and exactly
// what. The recipients' names and the recent conversation are hydrated on
// read (hydrateAndroidMessagesPreviews), because a contact card can change
// after proposal.
func androidMessagesPreview(payload map[string]any) map[string]any {
	text := stringFromAny(payload["text"])
	attachments := attachmentMetadataSlice(payload["attachments"])
	if members := androidMessagesGroupMembers(payload); members != nil {
		recipients := make([]any, 0, len(members))
		for _, member := range members {
			recipients = append(recipients, member)
		}
		preview := map[string]any{
			"recipients":     recipients,
			"recipient_kind": "phone",
			"group":          true,
			"text":           text,
			"effect":         androidMessagesEffectText(true, strings.TrimSpace(text) != "", attachments),
		}
		if len(attachments) > 0 {
			preview["attachments"] = attachments
		}
		return preview
	}
	preview := map[string]any{
		"recipient":      stringFromAny(payload["recipient"]),
		"recipient_kind": "phone",
		"text":           text,
		"effect":         androidMessagesEffectText(false, strings.TrimSpace(text) != "", attachments),
	}
	if len(attachments) > 0 {
		preview["attachments"] = attachments
	}
	return preview
}

// updatedTextMessagePayload applies a reviewer's edit of a pending text: the
// words only. The recipient (or a group's members) and attachments were
// validated at proposal time; a wrong recipient or attachment is a deny, not a
// redirect.
func updatedTextMessagePayload(mutation Mutation, input UpdateTextMessageMutationInput) (map[string]any, map[string]any, string, error) {
	text := strings.TrimRight(input.Text, " \t\r\n")
	attachments := attachmentMetadataSlice(mutation.Payload["attachments"])
	if err := validateTextMessageText(text, len(attachments) > 0); err != nil {
		return nil, nil, "", fmt.Errorf("text message %w", err)
	}
	payload := cloneMap(mutation.Payload)
	payload["text"] = text
	preview := cloneMap(mutation.Preview)
	message := cloneMap(mapFromAny(preview["text_message"]))
	if len(message) == 0 {
		message = androidMessagesPreview(payload)
	}
	message["text"] = text
	message["edited"] = true
	if len(attachments) > 0 {
		message["attachments"] = attachments
		message["effect"] = androidMessagesEffectText(androidMessagesGroupMembers(payload) != nil, strings.TrimSpace(text) != "", attachments)
	}
	preview["text_message"] = message
	return payload, preview, mutation.Title, nil
}

// textMessageAttachmentFromPayload decodes and verifies one attachment's
// stored bytes for an android_messages.send_message mutation payload.
func textMessageAttachmentFromPayload(mutationID string, payload map[string]any, index int) (TextMessageAttachmentFile, error) {
	items := mapSliceFromAny(payload["attachments"])
	if index < 0 || index >= len(items) {
		return TextMessageAttachmentFile{}, ErrTextMessageAttachmentMissing
	}
	item := items[index]
	encoded, _ := item["data_base64"].(string)
	if strings.TrimSpace(encoded) == "" {
		return TextMessageAttachmentFile{}, ErrTextMessageAttachmentMissing
	}
	data, err := base64.StdEncoding.Strict().DecodeString(encoded)
	if err != nil || len(data) == 0 || len(data) > androidMessagesMaxAttachmentBytes {
		return TextMessageAttachmentFile{}, ErrTextMessageAttachmentCorrupt
	}
	sum := sha256.Sum256(data)
	gotHash := hex.EncodeToString(sum[:])
	if wantHash, _ := item["sha256"].(string); wantHash != "" && gotHash != wantHash {
		return TextMessageAttachmentFile{}, ErrTextMessageAttachmentCorrupt
	}
	ct := strings.ToLower(strings.TrimSpace(stringFromAny(item["content_type"])))
	if ct == "" || !attachmentContentType.MatchString(ct) {
		ct = "application/octet-stream"
	}
	filename := strings.TrimSpace(stringFromAny(item["filename"]))
	if filename == "" || len(filename) > 255 || filename == "." || filename == ".." ||
		strings.ContainsAny(filename, "/\\") || strings.ContainsFunc(filename, func(r rune) bool { return r < 32 || r == 127 }) {
		filename = "attachment.bin"
	}
	return TextMessageAttachmentFile{
		MutationID:  mutationID,
		Index:       index,
		Filename:    filename,
		ContentType: ct,
		Data:        data,
		SHA256:      gotHash,
	}, nil
}

func isActiveContentType(ct string) bool {
	switch strings.ToLower(strings.TrimSpace(ct)) {
	case "text/html", "application/xhtml+xml", "image/svg+xml", "application/javascript", "text/javascript":
		return true
	}
	return false
}

func writeTextMessageAttachmentHTTP(w http.ResponseWriter, r *http.Request, file TextMessageAttachmentFile) {
	disposition := "inline"
	if isActiveContentType(file.ContentType) {
		disposition = "attachment"
		w.Header().Set("Content-Security-Policy", "sandbox")
	}
	w.Header().Set("Content-Type", file.ContentType)
	w.Header().Set("Content-Disposition", mime.FormatMediaType(disposition, map[string]string{"filename": file.Filename}))
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Cache-Control", "private, no-store")
	w.Header().Set("Referrer-Policy", "no-referrer")
	w.Header().Set("Content-Length", strconv.Itoa(len(file.Data)))
	http.ServeContent(w, r, file.Filename, time.Time{}, bytes.NewReader(file.Data))
}

type textMessageTarget struct {
	account   string
	recipient string
}

// textMessageGroupKey names a group by its members, sorted and comma-joined:
// the same key the Android Messages ingest gives an MMS group's chat_key.
func textMessageGroupKey(members []string) string {
	sorted := append([]string{}, members...)
	sort.Strings(sorted)
	return strings.Join(sorted, ",")
}

// androidMessagesTargets is every number a set of texts goes to (each group
// member counts on its own) and every group, once each.
func androidMessagesTargets(mutations []Mutation) ([]textMessageTarget, []textMessageTarget) {
	seen := map[textMessageTarget]bool{}
	numbers := []textMessageTarget{}
	groups := []textMessageTarget{}
	add := func(target textMessageTarget, out *[]textMessageTarget) {
		if target.recipient == "" || seen[target] {
			return
		}
		seen[target] = true
		*out = append(*out, target)
	}
	for _, mutation := range mutations {
		if !isAndroidMessagesSendMutation(mutation) {
			continue
		}
		if members := androidMessagesGroupMembers(mutation.Payload); members != nil {
			for _, member := range members {
				add(textMessageTarget{account: mutation.Account, recipient: member}, &numbers)
			}
			add(textMessageTarget{account: mutation.Account, recipient: textMessageGroupKey(members)}, &groups)
			continue
		}
		add(textMessageTarget{account: mutation.Account, recipient: stringFromAny(mutation.Payload["recipient"])}, &numbers)
	}
	return numbers, groups
}

// textMessageRecipientInfo is what the warehouse knows about a recipient: the
// contact card(s) the number belongs to, and the newest messages exchanged with
// it on either phone.
type textMessageRecipientInfo struct {
	names  []string
	recent []map[string]any
}

const textMessageRecentLimit = 6

// hydrateAndroidMessagesPreviews names the recipient from the contact book and
// shows the latest messages exchanged with that number, from the Pixel
// (base_android_messages, since the switch) and the iPhone before it
// (base_apple_messages), so the reviewer approves a text to a person, not to a
// number. A group text names every member the same way and shows the latest
// messages in the Pixel's group conversation with exactly those members, if
// there is one. It belongs on the read path: cards and the conversation change
// after proposal. Failure is non-fatal; the review then shows the bare
// numbers, flagged as unchecked.
func (s *PostgresStore) hydrateAndroidMessagesPreviews(ctx context.Context, mutations []Mutation) []Mutation {
	mutations = stripAndroidMessagesAttachmentBytes(mutations)
	if s == nil || s.db == nil {
		return mutations
	}
	numbers, groups := androidMessagesTargets(mutations)
	if len(numbers) == 0 {
		return mutations
	}
	infos := map[textMessageTarget]*textMessageRecipientInfo{}
	for _, target := range numbers {
		info := &textMessageRecipientInfo{}
		nameRows, err := queryContext(ctx, s.db, `
			SELECT DISTINCT display_name
			FROM @clean_contact_points
			WHERE point_type = 'phone' AND normalized_value = $1 AND COALESCE(display_name, '') <> ''
			ORDER BY display_name
			LIMIT 5
		`, warehouse.ContactPhoneKey(target.recipient))
		if err != nil {
			return mutations
		}
		for nameRows.Next() {
			var name string
			if err := nameRows.Scan(&name); err == nil {
				info.names = append(info.names, name)
			}
		}
		nameRows.Close()
		infos[target] = info
		messageRows, err := queryContext(ctx, s.db, `
			SELECT message_at, is_from_me, service, body FROM (
			    SELECT message.message_at, message.is_from_me, message.protocol_name AS service, LEFT(message.body_text, 300) AS body
			    FROM @android_messages AS message
			    WHERE message.account = $1 AND message.chat_key = $2 AND message.is_group = 0
			      AND COALESCE(message.body_text, '') <> ''
			    UNION ALL
			    SELECT message.message_at, message.is_from_me, message.service, LEFT(message.body_text, 300)
			    FROM @apple_messages AS message
			    WHERE message.account = $1
			      AND message.is_deleted = 0
			      AND message.handle_id IN (
			          SELECT handle.handle_id FROM @apple_message_handles AS handle
			          WHERE handle.account = $1 AND lower(handle.address) = lower($2)
			      )
			      AND COALESCE(message.body_text, '') <> ''
			) AS conversation
			ORDER BY message_at DESC
			LIMIT $3
		`, target.account, target.recipient, textMessageRecentLimit)
		if err != nil {
			continue
		}
		for messageRows.Next() {
			var at time.Time
			var fromMe int64
			var service, body string
			if err := messageRows.Scan(&at, &fromMe, &service, &body); err != nil {
				continue
			}
			info.recent = append(info.recent, map[string]any{
				"message_at": at.UTC().Format(time.RFC3339),
				"is_from_me": fromMe == 1,
				"service":    service,
				"text":       body,
			})
		}
		messageRows.Close()
	}
	groupRecent := map[textMessageTarget][]map[string]any{}
	for _, target := range groups {
		// An RCS group is keyed by its group id, not its members, so the
		// conversation is found by its exact member set: participants never
		// lists Zach himself, and participant_count is that list's length.
		// COLLATE "C" sorts bytewise, as textMessageGroupKey's sort.Strings does.
		rows, err := queryContext(ctx, s.db, `
			SELECT message.message_at, message.is_from_me, message.protocol_name, LEFT(message.body_text, 300), message.sender_address
			FROM @android_messages AS message
			WHERE message.account = $1 AND message.is_group = 1 AND message.participant_count = $3
			  AND COALESCE(message.body_text, '') <> ''
			  AND (
			      SELECT string_agg(member->>'address', ',' ORDER BY member->>'address' COLLATE "C")
			      FROM jsonb_array_elements(message.participants) AS member
			  ) = $2
			ORDER BY message.message_at DESC
			LIMIT $4
		`, target.account, target.recipient, len(strings.Split(target.recipient, ",")), textMessageRecentLimit)
		if err != nil {
			return mutations
		}
		recent := []map[string]any{}
		for rows.Next() {
			var at time.Time
			var fromMe int64
			var service, body, sender string
			if err := rows.Scan(&at, &fromMe, &service, &body, &sender); err != nil {
				continue
			}
			recent = append(recent, map[string]any{
				"message_at": at.UTC().Format(time.RFC3339),
				"is_from_me": fromMe == 1,
				"service":    service,
				"text":       body,
				"sender":     sender,
			})
		}
		rows.Close()
		groupRecent[target] = recent
	}
	mutations = applyTextMessageRecipientInfo(mutations, infos)
	return applyTextMessageGroupInfo(mutations, infos, groupRecent)
}

// applyTextMessageGroupInfo fills a group text's review: each member as a
// number, the contact card(s) it is on and whether Zach has texted it before;
// the latest messages in the existing group conversation; and a warning for
// every stranger, every first text and a group that does not exist yet. A
// group with no infos at all (the warehouse was not consulted) is left
// without warnings, which the review reads as unchecked.
func applyTextMessageGroupInfo(mutations []Mutation, infos map[textMessageTarget]*textMessageRecipientInfo, groups map[textMessageTarget][]map[string]any) []Mutation {
	for index := range mutations {
		mutation := &mutations[index]
		if !isAndroidMessagesSendMutation(*mutation) {
			continue
		}
		members := androidMessagesGroupMembers(mutation.Payload)
		if members == nil {
			continue
		}
		preview := cloneMap(mutation.Preview)
		message := cloneMap(mapFromAny(preview["text_message"]))
		base := androidMessagesPreview(mutation.Payload)
		for key, value := range base {
			if _, ok := message[key]; !ok {
				message[key] = value
			}
		}
		message["text"] = stringFromAny(mutation.Payload["text"])
		rows := []map[string]any{}
		allNames := []string{}
		warnings := []string{}
		checked := true
		for _, member := range members {
			info, ok := infos[textMessageTarget{account: mutation.Account, recipient: member}]
			if !ok {
				checked = false
				info = &textMessageRecipientInfo{}
			}
			row := map[string]any{
				"recipient":       member,
				"recipient_names": append([]string{}, info.names...),
				"has_history":     len(info.recent) > 0,
			}
			if len(info.names) > 0 {
				row["recipient_name"] = strings.Join(info.names, " / ")
				allNames = append(allNames, info.names...)
			} else {
				warnings = append(warnings, member+" is not on any contact card.")
			}
			if len(info.recent) == 0 {
				warnings = append(warnings, "No earlier one-to-one messages with "+member+" are in the warehouse.")
			}
			rows = append(rows, row)
		}
		message["members"] = rows
		message["recipient_names"] = allNames
		recent := groups[textMessageTarget{account: mutation.Account, recipient: textMessageGroupKey(members)}]
		message["recent_messages"] = append([]map[string]any{}, recent...)
		if len(recent) == 0 {
			warnings = append(warnings, "No group conversation with exactly these members is in the warehouse: this starts a new group, and every member will see every other member's number.")
		}
		if checked {
			message["warnings"] = warnings
		} else {
			delete(message, "warnings")
		}
		preview["text_message"] = message
		mutation.Preview = preview
	}
	return mutations
}

func applyTextMessageRecipientInfo(mutations []Mutation, infos map[textMessageTarget]*textMessageRecipientInfo) []Mutation {
	for index := range mutations {
		mutation := &mutations[index]
		if !isAndroidMessagesSendMutation(*mutation) {
			continue
		}
		if androidMessagesGroupMembers(mutation.Payload) != nil {
			continue
		}
		target := textMessageTarget{account: mutation.Account, recipient: stringFromAny(mutation.Payload["recipient"])}
		info, ok := infos[target]
		if !ok {
			continue
		}
		preview := cloneMap(mutation.Preview)
		message := cloneMap(mapFromAny(preview["text_message"]))
		if len(message) == 0 {
			message = androidMessagesPreview(mutation.Payload)
		}
		// The words may have been edited since proposal; the payload is what runs.
		message["text"] = stringFromAny(mutation.Payload["text"])
		names := append([]string{}, info.names...)
		message["recipient_names"] = names
		if len(names) > 0 {
			message["recipient_name"] = strings.Join(names, " / ")
		} else {
			delete(message, "recipient_name")
		}
		recent := append([]map[string]any{}, info.recent...)
		message["recent_messages"] = recent
		warnings := []string{}
		if len(names) == 0 {
			warnings = append(warnings, "This number is not on any contact card.")
		}
		if len(recent) == 0 {
			warnings = append(warnings, "No earlier messages with this number are in the warehouse: this would be a first text.")
		}
		message["warnings"] = warnings
		preview["text_message"] = message
		mutation.Preview = preview
	}
	return mutations
}
