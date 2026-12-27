package mutations

import (
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
)

func omitTestRequest() Request {
	file := func(name, content string) map[string]any {
		return map[string]any{"filename": name, "content_type": "text/plain", "data_base64": base64.StdEncoding.EncodeToString([]byte(content))}
	}
	message := func(subject string, files ...any) map[string]any {
		return map[string]any{"to": []any{"friend@example.com"}, "subject": subject, "body_text": "Hello", "attachments": files}
	}
	thread := map[string]any{"thread_id": "t1", "messages": []any{
		map[string]any{"message_id": "a", "body_html": "<p>Hi</p>", "body_text": "Hi"},
		map[string]any{"message_id": "b", "body_text": "Only text"},
		map[string]any{"message_id": "c", "body_html": `<p>Yes</p><div class="gmail_quote">Hi, quoted</div>`, "body_text": "Yes"},
	}}
	one := message("One", file("agenda.txt", "agenda"), file("notes.txt", "seven b"))
	one["reply_to_thread_id"] = "t1"
	one["body_html"] = `<p>Hello</p><div class="gmail_quote">Yes, quoted</div>`
	return Request{ID: "req-1", Status: StatusPendingReview, MutationCount: 2, Mutations: []Mutation{
		{ID: "one", Provider: "gmail", Operation: GmailSendEmailOperation, Account: "user@example.com", Status: StatusPendingReview,
			Payload: map[string]any{"message": one},
			Preview: map[string]any{"email": one, "reply_threads": []any{thread}}},
		{ID: "two", Provider: "gmail", Operation: GmailSendEmailOperation, Account: "user@example.com", Status: StatusPendingReview,
			Payload: map[string]any{"variants": []any{
				map[string]any{"id": "variant_1", "title": "Version one", "message": message("A", file("a.txt", "first"))},
				map[string]any{"id": "variant_2", "title": "Version two", "message": message("B", file("a.txt", "second"))},
			}}},
	}}
}

func omitTestGET(t *testing.T, srv *httptest.Server, target string) (int, string) {
	t.Helper()
	resp, err := http.Get(srv.URL + APIPath + "/requests/" + target)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, string(body)
}

// A review read can leave out what a client fetches later or never shows. The
// reviewer still sees every file's name and size, and what is stored, which is
// what approval sends, is untouched.
func TestAReviewReadLeavesOutTheOmittedParts(t *testing.T) {
	t.Parallel()
	srv := newAPIServer(t, newAPIFakeStore(omitTestRequest()))
	code, whole := omitTestGET(t, srv, "req-1")
	if code != http.StatusOK || strings.Count(whole, `"data_base64"`) < 4 || strings.Contains(whole, "size_bytes") {
		t.Fatalf("without omit: %d %s", code, whole)
	}
	code, lean := omitTestGET(t, srv, "req-1?omit=attachment_data,thread_text")
	if code != http.StatusOK || strings.Contains(lean, "data_base64") {
		t.Fatalf("with omit: %d %s", code, lean)
	}
	var got struct {
		Request struct {
			Mutations []struct {
				Email struct {
					Message struct {
						BodyText    string `json:"body_text"`
						Attachments []struct {
							Filename  string `json:"filename"`
							SizeBytes int    `json:"size_bytes"`
						}
					}
					ReplyThreads []struct{ Messages []map[string]any } `json:"reply_threads"`
				}
			}
		}
	}
	if err := json.Unmarshal([]byte(lean), &got); err != nil {
		t.Fatal(err)
	}
	email := got.Request.Mutations[0].Email
	if files := email.Message.Attachments; len(files) != 2 || files[0].Filename != "agenda.txt" || files[0].SizeBytes != 6 || files[1].SizeBytes != 7 {
		t.Fatalf("attachments = %+v", files)
	}
	if email.Message.BodyText != "Hello" {
		t.Fatalf("the draft's own text was dropped: %+v", email.Message)
	}
	messages := email.ReplyThreads[0].Messages
	if _, ok := messages[0]["body_text"]; ok || messages[1]["body_text"] != "Only text" {
		t.Fatalf("thread messages = %+v", messages)
	}
	if _, again := omitTestGET(t, srv, "req-1"); again != whole {
		t.Fatal("reading a request without its attachments changed what is stored")
	}
	if code, _ := omitTestGET(t, srv, "req-1?omit=recipients"); code != http.StatusBadRequest {
		t.Fatalf("omit=recipients: %d, want 400", code)
	}
}

func TestAnEmailAttachmentIsReadAsStored(t *testing.T) {
	t.Parallel()
	srv := newAPIServer(t, newAPIFakeStore(omitTestRequest()))
	for target, want := range map[string]string{
		"one/email-attachment?index=1":                   "seven b",
		"two/email-attachment?variant=variant_1&index=0": "first",
		"two/email-attachment?variant=variant_2&index=0": "second",
	} {
		code, body := omitTestGET(t, srv, "req-1/mutations/"+target)
		if code != http.StatusOK || !strings.Contains(body, `"data_base64":"`+base64.StdEncoding.EncodeToString([]byte(want))+`"`) {
			t.Errorf("%s: %d %s", target, code, body)
		}
	}
	for _, target := range []string{
		"one/email-attachment", "one/email-attachment?index=2", "one/email-attachment?index=-1",
		"two/email-attachment?index=0", "missing/email-attachment?index=0",
	} {
		if code, body := omitTestGET(t, srv, "req-1/mutations/"+target); code != http.StatusNotFound {
			t.Errorf("%s: %d %s, want 404", target, code, body)
		}
	}
}

// A thread's closed messages can wait until they are opened. The read says which
// it left out, and keeps every row, what the page opens by itself, and the draft.
func TestAReviewReadNamesTheThreadBodiesItLeavesOut(t *testing.T) {
	t.Parallel()
	const quoting = `<p>Yes</p><div class="gmail_quote">Hi, quoted</div>`
	request := omitTestRequest()
	request.Mutations[0].Preview["reply_threads"] = []any{map[string]any{"thread_id": "t1", "messages": []any{
		map[string]any{"message_id": "a", "snippet": "Yes", "body_html": quoting, "body_text": "Yes"},
		map[string]any{"message_id": "b", "snippet": "Only", "body_text": "Only text"},
		map[string]any{"message_id": "c", "snippet": "Nothing more"},
		map[string]any{"message_id": "d", "label_ids": []any{"UNREAD"}, "body_text": "New text"},
		map[string]any{"snippet": "No id to read it by", "body_text": "Nameless"},
		map[string]any{"message_id": "f", "snippet": "Yes", "body_html": quoting},
	}}}
	srv := newAPIServer(t, newAPIFakeStore(request))
	read := func(target string) (email, preview map[string]any) {
		t.Helper()
		code, body := omitTestGET(t, srv, target)
		var got struct {
			Request struct {
				Mutations []struct{ Email, Preview map[string]any }
			}
		}
		if err := json.Unmarshal([]byte(body), &got); err != nil || code != http.StatusOK {
			t.Fatalf("%s: %d %v", target, code, err)
		}
		return got.Request.Mutations[0].Email, got.Request.Mutations[0].Preview
	}
	whole, wholePreview := read("req-1")
	lean, leanPreview := read("req-1?omit=thread_bodies")

	got := mapSliceFromAny(mapSliceFromAny(lean["reply_threads"])[0]["messages"])
	want := []map[string]any{
		{"message_id": "a", "snippet": "Yes", "body_omitted": true},
		{"message_id": "b", "snippet": "Only", "body_omitted": true},
		{"message_id": "c", "snippet": "Nothing more"},
		{"message_id": "d", "label_ids": []any{"UNREAD"}, "body_text": "New text"},
		{"snippet": "No id to read it by", "body_text": "Nameless"},
		{"message_id": "f", "snippet": "Yes", "body_html": "<p>Yes</p>", "quoted_omitted": true},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("thread = %v\nwant %v", got, want)
	}
	if !reflect.DeepEqual(lean["message"], whole["message"]) || !reflect.DeepEqual(lean["variants"], whole["variants"]) {
		t.Error("the draft, with what it quotes, is not whole")
	}
	// The preview's copy of the thread still has every message in it.
	if _, ok := leanPreview["reply_threads"]; ok || wholePreview["reply_threads"] == nil || !reflect.DeepEqual(leanPreview["email"], wholePreview["email"]) {
		t.Errorf("preview = %v", leanPreview)
	}
}

func TestAThreadMessageIsReadWhole(t *testing.T) {
	t.Parallel()
	srv := newAPIServer(t, newAPIFakeStore(omitTestRequest()))
	for id, want := range map[string]map[string]any{
		"b": {"body_text": "Only text"},
		"c": {"body_html": "<p>Yes</p>", "body_text": "Yes", "quoted_html": `<div class="gmail_quote">Hi, quoted</div>`},
	} {
		code, body := omitTestGET(t, srv, "req-1/mutations/one/thread-message?thread=t1&message="+id)
		var got struct{ Message map[string]any }
		if err := json.Unmarshal([]byte(body), &got); err != nil || code != http.StatusOK || !reflect.DeepEqual(got.Message, want) {
			t.Errorf("%s: %d %s", id, code, body)
		}
	}
	for _, target := range []string{
		"one/thread-message", "one/thread-message?thread=t1&message=missing", "one/thread-message?thread=t2&message=c",
		"two/thread-message?thread=t1&message=c", "missing/thread-message?thread=t1&message=c",
	} {
		if code, body := omitTestGET(t, srv, "req-1/mutations/"+target); code != http.StatusNotFound {
			t.Errorf("%s: %d %s, want 404", target, code, body)
		}
	}
}

// An edit answers as a read does: it names the thread bodies it leaves out, in
// the change and in the request around it, and they are still there to ask for.
func TestAnEditAnswersWithoutTheThreadBodiesAReadLeavesOut(t *testing.T) {
	t.Parallel()
	request := omitTestRequest()
	request.Revision = 1
	srv := newAPIServer(t, newAPIFakeStore(request))
	edit := func(revision, omit, subject string) (changed, inRequest map[string]any) {
		t.Helper()
		resp, err := http.Post(srv.URL+APIPath+"/requests/req-1/mutations/one/edit?expected_revision="+revision+omit, "application/json",
			strings.NewReader(`{"fields":{"message.subject":"`+subject+`"}}`))
		if err != nil {
			t.Fatal(err)
		}
		body := decodeBody(t, resp)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("%d %v", resp.StatusCode, body)
		}
		return body["mutation"].(map[string]any), body["request"].(map[string]any)["mutations"].([]any)[0].(map[string]any)
	}
	threadOf := func(mutation map[string]any) []map[string]any {
		return mapSliceFromAny(mapSliceFromAny(mutation["email"].(map[string]any)["reply_threads"])[0]["messages"])
	}
	want := []map[string]any{
		{"message_id": "a", "body_omitted": true},
		{"message_id": "b", "body_omitted": true},
		{"message_id": "c", "body_html": "<p>Yes</p>", "body_text": "Yes", "quoted_omitted": true},
	}
	changed, inRequest := edit("1", "&omit=thread_bodies", "Second")
	for where, mutation := range map[string]map[string]any{"mutation": changed, "request": inRequest} {
		if got := threadOf(mutation); !reflect.DeepEqual(got, want) {
			t.Errorf("%s: thread = %v\nwant %v", where, got, want)
		}
		if _, ok := mutation["preview"].(map[string]any)["reply_threads"]; ok {
			t.Errorf("%s: the preview still has the thread", where)
		}
		if got := mutation["email"].(map[string]any)["message"].(map[string]any)["subject"]; got != "Second" {
			t.Errorf("%s: subject = %v", where, got)
		}
	}
	if code, body := omitTestGET(t, srv, "req-1/mutations/one/thread-message?thread=t1&message=a"); code != http.StatusOK || !strings.Contains(body, `"body_text":"Hi"`) {
		t.Errorf("an earlier message after the edit: %d %s", code, body)
	}
	// Without omit the answer is whole: the edit took nothing from what is stored.
	whole, _ := edit("2", "", "Third")
	if got := threadOf(whole)[0]; got["body_text"] != "Hi" || got["body_omitted"] != nil {
		t.Errorf("without omit: %v", got)
	}
}
