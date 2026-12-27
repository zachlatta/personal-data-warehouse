package mutations

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"mime"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func androidMessagesService(t *testing.T) (*Service, *recordingStore) {
	t.Helper()
	store := &recordingStore{request: Request{ID: "req-1", Status: "pending_review"}}
	service := NewService(store, Config{
		BaseURL:                 "https://example.test",
		AppleMessagesAccounts:   []string{"you@example.com"},
		AndroidMessagesAccounts: []string{"you@example.com"},
	})
	return service, store
}

func TestNormalizeAppleMessagesRecipient(t *testing.T) {
	t.Parallel()
	cases := map[string]string{
		"+1 (310) 555-0123":    "+13105550123",
		"310-555-0123":         "+13105550123",
		"13105550123":          "+13105550123",
		"+447700900123":        "+447700900123",
		"tel:+13105550123":     "+13105550123",
		" Someone@Example.COM": "someone@example.com",
	}
	for input, want := range cases {
		got, err := normalizeAppleMessagesRecipient(input)
		if err != nil || got != want {
			t.Fatalf("normalize(%q) = %q, %v; want %q", input, got, err, want)
		}
	}
	for _, bad := range []string{"", "Zach Latta", "5550123", "+0123", "447700900123", "not@an"} {
		if got, err := normalizeAppleMessagesRecipient(bad); err == nil {
			t.Fatalf("normalize(%q) = %q, want an error: a guessed handle is a text to a stranger", bad, got)
		}
	}
}

func TestProposeAndroidMessagesSendStoresTheExactRecipientAndText(t *testing.T) {
	t.Parallel()
	service, store := androidMessagesService(t)
	if _, err := service.ProposeMutation(context.Background(), ProposeMutationInput{
		Title:  "Tell them I'm late",
		Reason: "Zach asked",
		Mutations: []map[string]any{{
			"type":      AndroidMessagesSendMessageOperation,
			"account":   "you@example.com",
			"recipient": "(310) 555-0123",
			"text":      "Running 10 minutes late\nSorry!  \n",
		}},
	}); err != nil {
		t.Fatalf("ProposeMutation: %v", err)
	}
	if len(store.createCalls) != 1 {
		t.Fatalf("expected one stored request, got %d", len(store.createCalls))
	}
	stored, err := normalizeForStorage(store.createCalls[0])
	if err != nil {
		t.Fatalf("normalizeForStorage: %v", err)
	}
	if len(stored) != 1 {
		t.Fatalf("expected 1 mutation, got %d", len(stored))
	}
	mutation := stored[0]
	if mutation.Provider != AndroidMessagesProvider || mutation.Operation != AndroidMessagesSendMessageOperation {
		t.Fatalf("unexpected provider/operation %q %q", mutation.Provider, mutation.Operation)
	}
	if got := mutation.Payload["recipient"]; got != "+13105550123" {
		t.Fatalf("payload recipient = %v", got)
	}
	if got := mutation.Payload["text"]; got != "Running 10 minutes late\nSorry!" {
		t.Fatalf("payload text = %q", got)
	}
	if _, ok := mutation.Payload["service"]; ok {
		t.Fatalf("payload carries a service; Messages picks RCS or SMS itself: %#v", mutation.Payload)
	}
	preview := mapFromAny(mutation.Preview["text_message"])
	if preview["recipient"] != "+13105550123" || preview["text"] != "Running 10 minutes late\nSorry!" {
		t.Fatalf("preview does not show the exact recipient and text: %#v", preview)
	}
	if !strings.Contains(stringFromAny(preview["effect"]), "Pixel") {
		t.Fatalf("preview effect does not say where it sends from: %#v", preview["effect"])
	}
	if mutation.Title != "Text +13105550123" {
		t.Fatalf("title = %q", mutation.Title)
	}
}

func TestProposeAndroidMessagesSendRefusesWhatTheExecutorCannotDo(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		payload map[string]any
		want    string
	}{
		{"no recipient", map[string]any{"text": "hi"}, "must include recipient"},
		{"a name", map[string]any{"recipient": "Ada Lovelace", "text": "hi"}, "not a phone number"},
		{"an iMessage email", map[string]any{"recipient": "someone@example.com", "text": "hi"}, "phone numbers only"},
		{"no text", map[string]any{"recipient": "+13105550123", "text": "  "}, "must include text"},
		{"too long", map[string]any{"recipient": "+13105550123", "text": strings.Repeat("a", androidMessagesTextLimit+1)}, "at most"},
		{"a service", map[string]any{"recipient": "+13105550123", "text": "hi", "service": "SMS"}, "service"},
		{"unconfigured account", map[string]any{"account": "other@example.com", "recipient": "+13105550123", "text": "hi"}, "ANDROID_MESSAGES_ACCOUNTS"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			service, store := androidMessagesService(t)
			entry := map[string]any{"type": AndroidMessagesSendMessageOperation, "account": "you@example.com"}
			for key, value := range tc.payload {
				entry[key] = value
			}
			_, err := service.ProposeMutation(context.Background(), ProposeMutationInput{
				Title: "t", Reason: "r", Mutations: []map[string]any{entry},
			})
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want it to mention %q", err, tc.want)
			}
			if len(store.createCalls) != 0 {
				t.Fatalf("a refused proposal must store nothing")
			}
		})
	}
}

func TestProposeAppleMessagesSendIsRetired(t *testing.T) {
	t.Parallel()
	service, store := androidMessagesService(t)
	_, err := service.ProposeMutation(context.Background(), ProposeMutationInput{
		Title: "t", Reason: "r", Mutations: []map[string]any{{
			"type": AppleMessagesSendMessageOperation, "account": "you@example.com", "recipient": "+13105550123", "text": "hi",
		}},
	})
	if err == nil || !strings.Contains(err.Error(), AndroidMessagesSendMessageOperation) {
		t.Fatalf("err = %v, want a pointer to %s", err, AndroidMessagesSendMessageOperation)
	}
	if len(store.createCalls) != 0 {
		t.Fatalf("a retired type must store nothing")
	}
}

func TestTextMessageRecipientInfoNamesThePersonAndWarnsOnAStranger(t *testing.T) {
	t.Parallel()
	known := Mutation{Provider: AndroidMessagesProvider, Operation: AndroidMessagesSendMessageOperation, Account: "you@example.com",
		Payload: map[string]any{"recipient": "+13105550123", "text": "edited words"},
		Preview: map[string]any{"text_message": map[string]any{"recipient": "+13105550123", "text": "original words"}}}
	stranger := Mutation{Provider: AndroidMessagesProvider, Operation: AndroidMessagesSendMessageOperation, Account: "you@example.com",
		Payload: map[string]any{"recipient": "+13105550199", "text": "hi"},
		Preview: map[string]any{"text_message": map[string]any{"recipient": "+13105550199"}}}
	infos := map[textMessageTarget]*textMessageRecipientInfo{
		{account: "you@example.com", recipient: "+13105550123"}: {names: []string{"Ada Lovelace"}, recent: []map[string]any{{"text": "see you soon"}}},
		{account: "you@example.com", recipient: "+13105550199"}: {},
	}
	out := applyTextMessageRecipientInfo([]Mutation{known, stranger}, infos)
	first := mapFromAny(out[0].Preview["text_message"])
	if first["recipient_name"] != "Ada Lovelace" || first["text"] != "edited words" {
		t.Fatalf("known recipient preview = %#v", first)
	}
	if warnings, _ := first["warnings"].([]string); len(warnings) != 0 {
		t.Fatalf("a known correspondent should carry no warnings: %v", warnings)
	}
	second := mapFromAny(out[1].Preview["text_message"])
	warnings, _ := second["warnings"].([]string)
	if len(warnings) != 2 {
		t.Fatalf("a stranger should be flagged twice (no card, no history): %v", warnings)
	}
}

func TestUpdatedTextMessagePayloadChangesOnlyTheWords(t *testing.T) {
	t.Parallel()
	mutation := Mutation{Provider: AndroidMessagesProvider, Operation: AndroidMessagesSendMessageOperation, Title: "Text +13105550123",
		Payload: map[string]any{"recipient": "+13105550123", "text": "Draft words."},
		Preview: map[string]any{"text_message": map[string]any{"recipient": "+13105550123", "text": "Draft words."}}}
	payload, preview, err := updatedTextMessagePayload(mutation, UpdateTextMessageMutationInput{Text: "Final words.\nSee you there.  \n"})
	if err != nil {
		t.Fatalf("updatedTextMessagePayload: %v", err)
	}
	if payload["text"] != "Final words.\nSee you there." || payload["recipient"] != "+13105550123" {
		t.Fatalf("payload = %#v", payload)
	}
	message := mapFromAny(preview["text_message"])
	if message["text"] != "Final words.\nSee you there." || message["edited"] != true {
		t.Fatalf("preview = %#v", message)
	}
	if mutation.Payload["text"] != "Draft words." {
		t.Fatal("the edit mutated the original payload")
	}
	for _, bad := range []string{"", "   ", strings.Repeat("a", androidMessagesTextLimit+1)} {
		if _, _, err := updatedTextMessagePayload(mutation, UpdateTextMessageMutationInput{Text: bad}); err == nil {
			t.Fatalf("edit to %d characters was accepted", len(bad))
		}
	}
}

func TestMutationHelpDocumentsAndroidMessagesSend(t *testing.T) {
	t.Parallel()
	help, err := MutationHelpFor(ProposeMutationHelpInput{Type: AndroidMessagesSendMessageOperation})
	if err != nil {
		t.Fatalf("MutationHelpFor: %v", err)
	}
	text := strings.ToLower(strings.Join(func() []string {
		out := []string{}
		for _, entry := range help.Mutations {
			out = append(out, entry.Type, entry.Summary, entry.ExtraNotes)
			for _, field := range entry.Fields {
				out = append(out, field.Name, field.Description)
			}
		}
		return out
	}(), " "))
	for _, want := range []string{"android_messages.send_message", "recipient", "recipients", "group", "e.164", "pixel", "approves", "edit"} {
		if !strings.Contains(text, want) {
			t.Fatalf("help for android_messages.send_message does not mention %q", want)
		}
	}
}

func proposeOneText(t *testing.T, entry map[string]any) (storedMutation, error) {
	t.Helper()
	service, store := androidMessagesService(t)
	full := map[string]any{"type": AndroidMessagesSendMessageOperation, "account": "you@example.com"}
	for key, value := range entry {
		full[key] = value
	}
	if _, err := service.ProposeMutation(context.Background(), ProposeMutationInput{
		Title: "Introduce two friends", Reason: "Zach asked", Mutations: []map[string]any{full},
	}); err != nil {
		if len(store.createCalls) != 0 {
			t.Fatalf("a refused proposal must store nothing")
		}
		return storedMutation{}, err
	}
	stored, err := normalizeForStorage(store.createCalls[0])
	if err != nil {
		t.Fatalf("normalizeForStorage: %v", err)
	}
	if len(stored) != 1 {
		t.Fatalf("expected 1 mutation, got %d", len(stored))
	}
	return stored[0], nil
}

func TestProposeAndroidMessagesGroupTextStoresEveryMemberAndOneText(t *testing.T) {
	t.Parallel()
	mutation, err := proposeOneText(t, map[string]any{
		"recipients": []any{"(310) 555-0123", "+1 310 555 0199"},
		"text":       "Meet each other!  \n",
	})
	if err != nil {
		t.Fatalf("ProposeMutation: %v", err)
	}
	if mutation.Provider != AndroidMessagesProvider || mutation.Operation != AndroidMessagesSendMessageOperation {
		t.Fatalf("unexpected provider/operation %q %q", mutation.Provider, mutation.Operation)
	}
	recipients, ok := mutation.Payload["recipients"].([]any)
	if !ok || len(recipients) != 2 || recipients[0] != "+13105550123" || recipients[1] != "+13105550199" {
		t.Fatalf("payload recipients = %#v", mutation.Payload["recipients"])
	}
	if _, ok := mutation.Payload["recipient"]; ok {
		t.Fatalf("a group text must not carry a single recipient: %#v", mutation.Payload)
	}
	if mutation.Payload["text"] != "Meet each other!" {
		t.Fatalf("payload text = %q", mutation.Payload["text"])
	}
	preview := mapFromAny(mutation.Preview["text_message"])
	if preview["group"] != true || preview["text"] != "Meet each other!" {
		t.Fatalf("preview = %#v", preview)
	}
	if got := stringSliceFromAny(preview["recipients"]); len(got) != 2 || got[0] != "+13105550123" || got[1] != "+13105550199" {
		t.Fatalf("preview recipients = %#v", preview["recipients"])
	}
	effect := strings.ToLower(stringFromAny(preview["effect"]))
	for _, want := range []string{"group", "pixel", "every", "cannot be unsent"} {
		if !strings.Contains(effect, want) {
			t.Fatalf("group effect %q does not mention %q", effect, want)
		}
	}
	if mutation.Title != "Group text +13105550123, +13105550199" {
		t.Fatalf("title = %q", mutation.Title)
	}
}

func TestProposeAndroidMessagesGroupTextRefusesAnAmbiguousGroup(t *testing.T) {
	t.Parallel()
	many := []any{}
	for index := 0; index <= androidMessagesGroupLimit; index++ {
		many = append(many, fmt.Sprintf("+1310555%04d", index))
	}
	cases := []struct {
		name  string
		entry map[string]any
		want  string
	}{
		{"both fields", map[string]any{"recipient": "+13105550123", "recipients": []any{"+13105550199", "+13105550100"}, "text": "hi"}, "not both"},
		{"one member", map[string]any{"recipients": []any{"+13105550123"}, "text": "hi"}, "at least two"},
		{"a duplicate", map[string]any{"recipients": []any{"+13105550123", "310-555-0123"}, "text": "hi"}, "twice"},
		{"a name", map[string]any{"recipients": []any{"+13105550123", "Ada Lovelace"}, "text": "hi"}, "not a phone number"},
		{"an email", map[string]any{"recipients": []any{"+13105550123", "someone@example.com"}, "text": "hi"}, "phone numbers only"},
		{"an empty entry", map[string]any{"recipients": []any{"+13105550123", " ", "+13105550199"}, "text": "hi"}, "empty"},
		{"a string", map[string]any{"recipients": "+13105550123,+13105550199", "text": "hi"}, "array"},
		{"too many", map[string]any{"recipients": many, "text": "hi"}, "at most"},
		{"no text", map[string]any{"recipients": []any{"+13105550123", "+13105550199"}, "text": " "}, "must include text"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := proposeOneText(t, tc.entry); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want it to mention %q", err, tc.want)
			}
		})
	}
}

func TestTextMessageGroupInfoNamesEveryMemberAndWarnsOnANewGroup(t *testing.T) {
	t.Parallel()
	group := Mutation{Provider: AndroidMessagesProvider, Operation: AndroidMessagesSendMessageOperation, Account: "you@example.com",
		Payload: map[string]any{"recipients": []any{"+13105550123", "+13105550199"}, "text": "edited words"},
		Preview: map[string]any{"text_message": map[string]any{"recipients": []any{"+13105550123", "+13105550199"}, "group": true, "text": "original words"}}}
	infos := map[textMessageTarget]*textMessageRecipientInfo{
		{account: "you@example.com", recipient: "+13105550123"}: {names: []string{"Ada Lovelace"}, recent: []map[string]any{{"text": "see you soon"}}},
		{account: "you@example.com", recipient: "+13105550199"}: {},
	}
	groups := map[textMessageTarget][]map[string]any{}
	out := applyTextMessageGroupInfo([]Mutation{group}, infos, groups)
	message := mapFromAny(out[0].Preview["text_message"])
	if message["text"] != "edited words" {
		t.Fatalf("the preview must show the words that run: %#v", message["text"])
	}
	members, _ := message["members"].([]map[string]any)
	if len(members) != 2 || members[0]["recipient"] != "+13105550123" || members[0]["recipient_name"] != "Ada Lovelace" || members[0]["has_history"] != true {
		t.Fatalf("members = %#v", members)
	}
	if members[1]["recipient"] != "+13105550199" || members[1]["has_history"] != false {
		t.Fatalf("second member = %#v", members[1])
	}
	if got := stringSliceFromAny(message["recipient_names"]); len(got) != 1 || got[0] != "Ada Lovelace" {
		t.Fatalf("recipient_names = %#v", message["recipient_names"])
	}
	warnings, _ := message["warnings"].([]string)
	joined := strings.Join(warnings, "\n")
	for _, want := range []string{"+13105550199 is not on any contact card", "+13105550199", "new group"} {
		if !strings.Contains(joined, want) {
			t.Fatalf("warnings %q do not mention %q", warnings, want)
		}
	}
	if strings.Contains(joined, "+13105550123 is not") {
		t.Fatalf("a known member must not be flagged: %q", warnings)
	}

	existing := map[textMessageTarget][]map[string]any{
		{account: "you@example.com", recipient: "+13105550123,+13105550199"}: {{"text": "earlier in the group", "is_from_me": false, "sender": "+13105550123"}},
	}
	out = applyTextMessageGroupInfo([]Mutation{group}, infos, existing)
	message = mapFromAny(out[0].Preview["text_message"])
	if recent, _ := message["recent_messages"].([]map[string]any); len(recent) != 1 {
		t.Fatalf("recent group messages = %#v", message["recent_messages"])
	}
	warnings, _ = message["warnings"].([]string)
	if strings.Contains(strings.Join(warnings, "\n"), "new group") {
		t.Fatalf("an existing group conversation must not be called new: %q", warnings)
	}
}

func TestUpdatedTextMessagePayloadKeepsAGroupsMembers(t *testing.T) {
	t.Parallel()
	members := []any{"+13105550123", "+13105550199"}
	mutation := Mutation{Provider: AndroidMessagesProvider, Operation: AndroidMessagesSendMessageOperation, Title: "Group text +13105550123, +13105550199",
		Payload: map[string]any{"recipients": members, "text": "Draft."},
		Preview: map[string]any{}}
	payload, preview, err := updatedTextMessagePayload(mutation, UpdateTextMessageMutationInput{Text: "Final."})
	if err != nil {
		t.Fatalf("updatedTextMessagePayload: %v", err)
	}
	if payload["text"] != "Final." || len(stringSliceFromAny(payload["recipients"])) != 2 {
		t.Fatalf("payload = %#v", payload)
	}
	message := mapFromAny(preview["text_message"])
	if message["group"] != true || len(stringSliceFromAny(message["recipients"])) != 2 || message["text"] != "Final." {
		t.Fatalf("preview rebuilt from the payload = %#v", message)
	}
}

func TestProposeAndroidMessagesWithVideoAndPhotoAttachments(t *testing.T) {
	t.Parallel()
	videoBytes := []byte("fake-mp4-video-payload")
	videoB64 := base64.StdEncoding.EncodeToString(videoBytes)
	videoSum := sha256.Sum256(videoBytes)
	videoSHA := hex.EncodeToString(videoSum[:])

	// 1:1 video + caption.
	mutation, err := proposeOneText(t, map[string]any{
		"recipient": "+15550100100",
		"text":      "Check out this clip!  \n",
		"attachments": []any{map[string]any{
			"filename":     "clip.mp4",
			"content_type": "VIDEO/MP4",
			"data_base64":  videoB64,
		}},
	})
	if err != nil {
		t.Fatalf("ProposeMutation(video+caption): %v", err)
	}
	if mutation.Title != "Text +15550100100 (clip.mp4)" {
		t.Fatalf("title = %q", mutation.Title)
	}
	if mutation.Payload["text"] != "Check out this clip!" {
		t.Fatalf("payload text = %q", mutation.Payload["text"])
	}
	payloadAtts := mapSliceFromAny(mutation.Payload["attachments"])
	if len(payloadAtts) != 1 || payloadAtts[0]["filename"] != "clip.mp4" ||
		payloadAtts[0]["content_type"] != "video/mp4" ||
		payloadAtts[0]["data_base64"] != videoB64 ||
		payloadAtts[0]["sha256"] != videoSHA ||
		int64FromAny(payloadAtts[0]["size_bytes"]) != int64(len(videoBytes)) {
		t.Fatalf("payload attachments = %#v", payloadAtts)
	}
	preview := mapFromAny(mutation.Preview["text_message"])
	previewAtts := mapSliceFromAny(preview["attachments"])
	if len(previewAtts) != 1 || previewAtts[0]["filename"] != "clip.mp4" || previewAtts[0]["sha256"] != videoSHA {
		t.Fatalf("preview attachments = %#v", previewAtts)
	}
	if _, leaked := previewAtts[0]["data_base64"]; leaked {
		t.Fatalf("preview must never carry data_base64: %#v", previewAtts[0])
	}
	effect := stringFromAny(preview["effect"])
	if !strings.Contains(effect, "video/mp4") || !strings.Contains(effect, "MMS") {
		t.Fatalf("effect = %q", effect)
	}

	// Photo-only (no caption text).
	photoB64 := base64.StdEncoding.EncodeToString([]byte("fake-jpeg"))
	photoMut, err := proposeOneText(t, map[string]any{
		"recipient": "+15550100100",
		"attachments": []any{map[string]any{
			"filename":     "photo.jpg",
			"content_type": "image/jpeg",
			"data_base64":  photoB64,
		}},
	})
	if err != nil {
		t.Fatalf("ProposeMutation(photo-only): %v", err)
	}
	if photoMut.Payload["text"] != "" {
		t.Fatalf("photo-only text = %q, want empty", photoMut.Payload["text"])
	}

	// Group text with attachment.
	groupMut, err := proposeOneText(t, map[string]any{
		"recipients": []any{"+15550100100", "+15550100101"},
		"attachments": []any{map[string]any{
			"filename":     "clip.mp4",
			"content_type": "video/mp4",
			"data_base64":  videoB64,
		}},
	})
	if err != nil {
		t.Fatalf("ProposeMutation(group+video): %v", err)
	}
	if groupMut.Title != "Group text +15550100100, +15550100101 (clip.mp4)" {
		t.Fatalf("group title = %q", groupMut.Title)
	}

	// Read-time strip removes data_base64 from payload while keeping metadata.
	stripped := stripAndroidMessagesAttachmentBytes([]Mutation{{
		Provider:  AndroidMessagesProvider,
		Operation: AndroidMessagesSendMessageOperation,
		Payload:   mutation.Payload,
		Preview:   mutation.Preview,
	}})
	strippedAtts := mapSliceFromAny(stripped[0].Payload["attachments"])
	if len(strippedAtts) != 1 || strippedAtts[0]["filename"] != "clip.mp4" {
		t.Fatalf("stripped attachments = %#v", strippedAtts)
	}
	if _, leaked := strippedAtts[0]["data_base64"]; leaked {
		t.Fatalf("stripped payload leaked data_base64: %#v", strippedAtts[0])
	}
}

func TestProposeAndroidMessagesRefusesInvalidAttachments(t *testing.T) {
	t.Parallel()
	validAtt := map[string]any{
		"filename":     "a.jpg",
		"content_type": "image/jpeg",
		"data_base64":  base64.StdEncoding.EncodeToString([]byte("img")),
	}
	tooBig := base64.StdEncoding.EncodeToString(make([]byte, androidMessagesMaxAttachmentBytes+1))
	cases := []struct {
		name  string
		entry map[string]any
		want  string
	}{
		{"singular attachment key", map[string]any{"recipient": "+15550100100", "attachment": validAtt}, "use attachments"},
		{"non-array attachments", map[string]any{"recipient": "+15550100100", "attachments": validAtt}, "must be a JSON array"},
		{"two attachments", map[string]any{"recipient": "+15550100100", "attachments": []any{validAtt, validAtt}}, "at most 1 file per message"},
		{"unknown field", map[string]any{"recipient": "+15550100100", "attachments": []any{map[string]any{"filename": "a.jpg", "content_type": "image/jpeg", "data_base64": "YQ==", "url": "https://example.com"}}}, "unknown field"},
		{"path traversal filename", map[string]any{"recipient": "+15550100100", "attachments": []any{map[string]any{"filename": "../a.jpg", "content_type": "image/jpeg", "data_base64": "YQ=="}}}, "filename"},
		{"multipart content_type", map[string]any{"recipient": "+15550100100", "attachments": []any{map[string]any{"filename": "a.bin", "content_type": "multipart/mixed", "data_base64": "YQ=="}}}, "content_type"},
		{"invalid base64", map[string]any{"recipient": "+15550100100", "attachments": []any{map[string]any{"filename": "a.jpg", "content_type": "image/jpeg", "data_base64": "not-base64!"}}}, "invalid standard base64"},
		{"newline in base64", map[string]any{"recipient": "+15550100100", "attachments": []any{map[string]any{"filename": "a.jpg", "content_type": "image/jpeg", "data_base64": "YQ==\n"}}}, "standard base64"},
		{"empty data", map[string]any{"recipient": "+15550100100", "attachments": []any{map[string]any{"filename": "a.jpg", "content_type": "image/jpeg", "data_base64": ""}}}, "standard base64"},
		{"too large", map[string]any{"recipient": "+15550100100", "attachments": []any{map[string]any{"filename": "big.mp4", "content_type": "video/mp4", "data_base64": tooBig}}}, "at most 20 MiB"},
		{"empty array and no text", map[string]any{"recipient": "+15550100100", "attachments": []any{}}, "must include text"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := proposeOneText(t, tc.entry); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want it to mention %q", err, tc.want)
			}
		})
	}
}

func TestUpdatedTextMessageAllowsClearingCaptionWhenAttachmentPresent(t *testing.T) {
	t.Parallel()
	att := map[string]any{
		"filename":     "clip.mp4",
		"content_type": "video/mp4",
		"data_base64":  "YQ==",
		"size_bytes":   1,
		"sha256":       "ca978112ca1bbdcafac231b39a23dc4da786eff8147c4e72b9807785afee48bb",
	}
	mutation := Mutation{
		Provider:  AndroidMessagesProvider,
		Operation: AndroidMessagesSendMessageOperation,
		Title:     "Text +15550100100 (clip.mp4)",
		Payload:   map[string]any{"recipient": "+15550100100", "text": "Draft caption", "attachments": []any{att}},
		Preview:   map[string]any{},
	}
	payload, preview, err := updatedTextMessagePayload(mutation, UpdateTextMessageMutationInput{Text: ""})
	if err != nil {
		t.Fatalf("clearing caption on attachment message failed: %v", err)
	}
	if payload["text"] != "" {
		t.Fatalf("payload text = %q, want empty", payload["text"])
	}
	if len(mapSliceFromAny(payload["attachments"])) != 1 {
		t.Fatalf("payload lost attachments: %#v", payload)
	}
	msgPreview := mapFromAny(preview["text_message"])
	if len(mapSliceFromAny(msgPreview["attachments"])) != 1 {
		t.Fatalf("preview lost attachments: %#v", msgPreview)
	}
}

func TestTextMessageAttachmentFromPayloadAndHTTPHeaders(t *testing.T) {
	t.Parallel()
	raw := []byte("hello-video")
	sum := sha256.Sum256(raw)
	payload := map[string]any{
		"attachments": []any{map[string]any{
			"filename":     "demo.mp4",
			"content_type": "video/mp4",
			"data_base64":  base64.StdEncoding.EncodeToString(raw),
			"sha256":       hex.EncodeToString(sum[:]),
		}},
	}
	file, err := textMessageAttachmentFromPayload("m1", payload, 0)
	if err != nil || !bytes.Equal(file.Data, raw) || file.ContentType != "video/mp4" || file.Filename != "demo.mp4" {
		t.Fatalf("file = %+v, err = %v", file, err)
	}
	if _, err := textMessageAttachmentFromPayload("m1", payload, 1); err != ErrTextMessageAttachmentMissing {
		t.Fatalf("out of bounds err = %v, want ErrTextMessageAttachmentMissing", err)
	}

	// Media shows inline.
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/test", nil)
	writeTextMessageAttachmentHTTP(rec, req, file)
	if rec.Code != http.StatusOK || rec.Header().Get("Content-Type") != "video/mp4" || !strings.HasPrefix(rec.Header().Get("Content-Disposition"), "inline") {
		t.Fatalf("video headers = %v, code = %d", rec.Header(), rec.Code)
	}

	// Tampered sha256 is refused.
	payload["attachments"].([]any)[0].(map[string]any)["sha256"] = strings.Repeat("0", 64)
	if _, err := textMessageAttachmentFromPayload("m1", payload, 0); err != ErrTextMessageAttachmentCorrupt {
		t.Fatalf("tampered sha256 err = %v, want ErrTextMessageAttachmentCorrupt", err)
	}
	_ = time.Second
}

// What a reviewer opens from a pending text is a file: only passive types show
// in the browser, and every reply is sandboxed.
func TestTextMessageAttachmentsAreServedAsFiles(t *testing.T) {
	t.Parallel()
	document := []byte(`<html xmlns="http://www.w3.org/1999/xhtml"><head><title>sample</title></head><body><script>document.title = "ran"</script></body></html>`)
	sum := sha256.Sum256(document)
	for _, c := range []struct{ contentType, filename, served, name, disposition string }{
		{"text/html", "page.html", "text/html", "page.html", "attachment"},
		{"text/xml", "page.xml", "text/xml", "page.xml", "attachment"},
		{"application/xml", "page.xml", "application/xml", "page.xml", "attachment"},
		{"application/atom+xml", "news.atom", "application/atom+xml", "news.atom", "attachment"},
		{"application/rss+xml", "news.rss", "application/rss+xml", "news.rss", "attachment"},
		{"application/xhtml+xml", "page.xhtml", "application/xhtml+xml", "page.xhtml", "attachment"},
		{"image/svg+xml", "drawing.svg", "image/svg+xml", "drawing.svg", "attachment"},
		{"Text/XML", "page.xml", "text/xml", "page.xml", "attachment"},
		{"application/x-custom", "sample.custom", "application/x-custom", "sample.custom", "attachment"},
		{"application/octet-stream", "sample.bin", "application/octet-stream", "sample.bin", "attachment"},
		{"text/xml; charset=utf-8", "page.xml", "application/octet-stream", "page.xml", "attachment"},
		{"", "sample.bin", "application/octet-stream", "sample.bin", "attachment"},
		{"not/a/valid;type===", "sample.bin", "application/octet-stream", "sample.bin", "attachment"},
		{"text/xml", "", "text/xml", "attachment.bin", "attachment"},
		{"image/png", "photo.png", "image/png", "photo.png", "inline"},
		{"Image/JPEG", "", "image/jpeg", "attachment.bin", "inline"},
		{"video/mp4", "clip.mp4", "video/mp4", "clip.mp4", "inline"},
	} {
		t.Run(c.contentType+" "+c.filename, func(t *testing.T) {
			file, err := textMessageAttachmentFromPayload("m1", map[string]any{"attachments": []any{map[string]any{
				"filename": c.filename, "content_type": c.contentType,
				"data_base64": base64.StdEncoding.EncodeToString(document), "sha256": hex.EncodeToString(sum[:]),
			}}}, 0)
			if err != nil {
				t.Fatal(err)
			}
			rec := httptest.NewRecorder()
			writeTextMessageAttachmentHTTP(rec, httptest.NewRequest(http.MethodGet, "/test", nil), file)
			if rec.Code != http.StatusOK || !bytes.Equal(rec.Body.Bytes(), document) || file.SHA256 != hex.EncodeToString(sum[:]) {
				t.Fatalf("%d %q", rec.Code, rec.Body.String())
			}
			if got := rec.Header().Get("Content-Type"); got != c.served {
				t.Errorf("Content-Type = %q, want %q", got, c.served)
			}
			disposition, params, err := mime.ParseMediaType(rec.Header().Get("Content-Disposition"))
			if err != nil || disposition != c.disposition || params["filename"] != c.name {
				t.Errorf("Content-Disposition = %q, want %s named %q", rec.Header().Get("Content-Disposition"), c.disposition, c.name)
			}
			if got := rec.Header().Get("Content-Security-Policy"); got != "sandbox" {
				t.Errorf("Content-Security-Policy = %q, want sandbox with nothing allowed", got)
			}
			if got := rec.Header().Get("X-Content-Type-Options"); got != "nosniff" {
				t.Errorf("X-Content-Type-Options = %q", got)
			}
		})
	}
}
