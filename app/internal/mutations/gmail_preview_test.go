package mutations

import (
	"strings"
	"testing"
	"time"
)

func TestApplyGmailThreadPreviewRowsMergesWarehouseMessages(t *testing.T) {
	t.Parallel()
	older := time.Date(2026, 5, 19, 12, 0, 0, 0, time.UTC)
	latest := time.Date(2026, 5, 20, 9, 30, 0, 0, time.UTC)
	mutations := []Mutation{{
		ID:        "mut-1",
		Provider:  "gmail",
		Operation: GmailArchiveOperation,
		Account:   "zach@example.test",
		Payload:   map[string]any{"thread_ids": []any{"thread-1"}},
		Preview: map[string]any{
			"thread_count": 1,
			"context":      map[string]any{"source": "test"},
			"threads":      []any{map[string]any{"thread_id": "thread-1"}},
		},
	}}

	got := applyGmailThreadPreviewRows(mutations, []gmailThreadPreviewRow{
		{
			Account:           "zach@example.test",
			ThreadID:          "thread-1",
			MessageID:         "message-older",
			Subject:           "Receipt received",
			FromAddress:       "HCB <receipts@hcb.example>",
			ToAddresses:       []string{"zach@example.test"},
			LabelIDs:          []string{"INBOX", "CATEGORY_UPDATES"},
			InternalDate:      older,
			Snippet:           "We received your receipt.",
			PreviewText:       "We received your receipt and attached it to the transaction.",
			BodyHTML:          "<main>Receipt body</main>",
			MessageCount:      2,
			InboxMessageCount: 2,
		},
		{
			Account:           "zach@example.test",
			ThreadID:          "thread-1",
			MessageID:         "message-latest",
			Subject:           "Receipt received",
			FromAddress:       "HCB <receipts@hcb.example>",
			ToAddresses:       []string{"zach@example.test"},
			LabelIDs:          []string{"INBOX", "UNREAD", "Label_29"},
			InternalDate:      latest,
			Snippet:           "Everything is synced. No action is required.",
			PreviewText:       "![](https://tracking.example/open) | | | --- | --- | noisy table",
			MessageCount:      2,
			InboxMessageCount: 2,
		},
	})

	threads := mapSliceFromAny(got[0].Preview["threads"])
	if len(threads) != 1 {
		t.Fatalf("threads = %#v", got[0].Preview["threads"])
	}
	thread := threads[0]
	if thread["subject"] != "Receipt received" || thread["latest_from_address"] != "HCB <receipts@hcb.example>" {
		t.Fatalf("thread summary = %#v", thread)
	}
	if thread["latest_preview"] != "Everything is synced. No action is required." {
		t.Fatalf("latest preview = %#v", thread["latest_preview"])
	}
	if thread["message_count"] != 2 || thread["inbox_message_count"] != 2 {
		t.Fatalf("message counts = %#v / %#v", thread["message_count"], thread["inbox_message_count"])
	}
	messages := mapSliceFromAny(thread["messages"])
	if len(messages) != 2 {
		t.Fatalf("messages = %#v", thread["messages"])
	}
	if messages[0]["message_id"] != "message-older" || messages[1]["message_id"] != "message-latest" {
		t.Fatalf("message order = %#v", messages)
	}
	if messages[0]["body_html"] != "<main>Receipt body</main>" {
		t.Fatalf("body_html = %#v", messages[0]["body_html"])
	}
	labels := stringSliceFromAny(thread["labels"])
	if strings.Join(labels, ",") != "Updates,Unread" {
		t.Fatalf("labels = %#v", thread["labels"])
	}
	if mutations[0].Preview["threads"].([]any)[0].(map[string]any)["subject"] != nil {
		t.Fatalf("original mutation preview was mutated: %#v", mutations[0].Preview)
	}
}

func TestGmailThreadPreviewTargetsIncludeModifyLabels(t *testing.T) {
	t.Parallel()
	targets := gmailThreadPreviewTargets([]Mutation{{
		ID:        "mut-labels",
		Provider:  "gmail",
		Operation: GmailModifyThreadLabelsOperation,
		Account:   "zach@example.test",
		Payload: map[string]any{
			"thread_ids":    []any{"thread-1"},
			"add_labels":    []any{"Receipts"},
			"remove_labels": []any{"UNREAD"},
		},
	}})

	if len(targets) != 1 || targets[0].ThreadID != "thread-1" {
		t.Fatalf("targets = %#v", targets)
	}
}

func TestApplyGmailThreadPreviewRowsAddsReplyThreadToGmailEmailMutations(t *testing.T) {
	t.Parallel()
	latest := time.Date(2026, 5, 22, 15, 45, 0, 0, time.UTC)
	mutations := []Mutation{{
		ID:        "mut-email",
		Provider:  "gmail",
		Operation: GmailSendEmailOperation,
		Account:   "zach@example.test",
		Payload: map[string]any{
			"message": map[string]any{
				"to":                 []any{"one@example.test"},
				"subject":            "Re: Existing thread",
				"body_text":          "Reply body",
				"reply_to_thread_id": "thread-reply",
			},
		},
		Preview: map[string]any{
			"email": map[string]any{"mode": "reply", "subject": "Re: Existing thread"},
		},
	}}

	got := applyGmailThreadPreviewRows(mutations, []gmailThreadPreviewRow{{
		Account:           "zach@example.test",
		ThreadID:          "thread-reply",
		MessageID:         "message-parent",
		Subject:           "Existing thread",
		FromAddress:       "Customer <customer@example.test>",
		ToAddresses:       []string{"zach@example.test"},
		LabelIDs:          []string{"INBOX", "CATEGORY_PERSONAL"},
		InternalDate:      latest,
		Snippet:           "Can you take a look?",
		PreviewText:       "Can you take a look at this before Friday?",
		BodyHTML:          "<p>Can you take a look?</p>",
		MessageCount:      1,
		InboxMessageCount: 1,
	}})

	threads := mapSliceFromAny(got[0].Preview["reply_threads"])
	if len(threads) != 1 {
		t.Fatalf("reply_threads = %#v", got[0].Preview["reply_threads"])
	}
	thread := threads[0]
	if thread["thread_id"] != "thread-reply" || thread["subject"] != "Existing thread" {
		t.Fatalf("reply thread summary = %#v", thread)
	}
	messages := mapSliceFromAny(thread["messages"])
	if len(messages) != 1 || messages[0]["body_html"] != "<p>Can you take a look?</p>" {
		t.Fatalf("reply thread messages = %#v", thread["messages"])
	}
	if got[0].Preview["reply_thread_count"] != 1 {
		t.Fatalf("reply_thread_count = %#v", got[0].Preview["reply_thread_count"])
	}
}

func TestGmailThreadPreviewTargetsIncludeGmailEmailVariantReplyThreads(t *testing.T) {
	t.Parallel()
	targets := gmailThreadPreviewTargets([]Mutation{{
		ID:        "mut-email",
		Provider:  "gmail",
		Operation: GmailSendEmailOperation,
		Account:   "zach@example.test",
		Payload: map[string]any{
			"message": map[string]any{
				"reply_to_thread_id": "thread-direct",
			},
			"variants": []map[string]any{{
				"id":    "variant_1",
				"title": "Direct Reply",
				"message": map[string]any{
					"reply_to_thread_id": "thread-direct",
				},
			}, {
				"id":    "variant_2",
				"title": "Softer Ask",
				"message": map[string]any{
					"reply_to_thread_id": "thread-softer",
				},
			}},
		},
	}})

	if len(targets) != 2 {
		t.Fatalf("targets = %#v", targets)
	}
	if targets[0].ThreadID != "thread-direct" || targets[1].ThreadID != "thread-softer" {
		t.Fatalf("targets = %#v", targets)
	}
}

func TestCleanGmailPreviewTextRemovesQuotedReply(t *testing.T) {
	t.Parallel()
	got := cleanGmailPreviewText("Attached receipt -- Zach On Wed, May 13, 2026 at 8:25 AM HCB <hcb@hackclub.com> wrote: parent body")

	if got != "Attached receipt -- Zach" {
		t.Fatalf("cleaned preview = %q", got)
	}
}

func TestGmailHeaderDisplayName(t *testing.T) {
	t.Parallel()
	for _, testCase := range []struct {
		name   string
		header string
		want   string
	}{
		{"plain name", `UPS <pkginfo@ups.test>`, "UPS"},
		{"person", `Zach Lata <zach@example.test>`, "Zach Lata"},
		// Gmail stores the header inside payload_json, so a quoted display
		// name arrives with its quotes still escaped.
		{"json escaped quotes", `\"A Foundation\" <grants@example.test>`, "A Foundation"},
		{"rfc 2047", `=?UTF-8?B?VmlzdGFQcmludA==?= <no-reply@t.example.test>`, "VistaPrint"},
		// A bare address has no display name; returning the address would be
		// indistinguishable from a real one and would defeat every fallback.
		{"bare address", `noreply@example.test`, ""},
		{"name equals address", `<noreply@example.test> <noreply@example.test>`, ""},
		{"empty", ``, ""},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			if got := gmailHeaderDisplayName(testCase.header); got != testCase.want {
				t.Fatalf("gmailHeaderDisplayName(%q) = %q, want %q", testCase.header, got, testCase.want)
			}
		})
	}
}

func TestApplyGmailThreadPreviewRowsCarriesTheSenderDisplayName(t *testing.T) {
	t.Parallel()
	mutations := []Mutation{{
		ID:        "mut-1",
		Provider:  "gmail",
		Operation: GmailArchiveOperation,
		Account:   "zach@example.test",
		Payload:   map[string]any{"thread_ids": []any{"thread-1"}},
		Preview:   map[string]any{"threads": []any{map[string]any{"thread_id": "thread-1"}}},
	}}
	got := applyGmailThreadPreviewRows(mutations, []gmailThreadPreviewRow{{
		Account:      "zach@example.test",
		ThreadID:     "thread-1",
		MessageID:    "message-1",
		Subject:      "Your order is confirmed",
		FromAddress:  "no-reply@t.example.test",
		FromName:     "VistaPrint",
		InternalDate: time.Date(2026, 8, 29, 18, 15, 0, 0, time.UTC),
		Snippet:      "Order confirmed.",
	}})

	thread := mapSliceFromAny(got[0].Preview["threads"])[0]
	if thread["latest_from_name"] != "VistaPrint" {
		t.Fatalf("latest_from_name = %#v", thread["latest_from_name"])
	}
	if thread["latest_from_address"] != "no-reply@t.example.test" {
		t.Fatalf("latest_from_address = %#v", thread["latest_from_address"])
	}
	message := mapSliceFromAny(thread["messages"])[0]
	if message["from_name"] != "VistaPrint" {
		t.Fatalf("message from_name = %#v", message["from_name"])
	}
}

func TestGmailReviewPreservesFullBodySeparatelyFromSnippet(t *testing.T) {
	t.Parallel()
	body := "Hello,\n\n" + strings.Repeat("Full message. ", 200) + "\nOn Wed, someone wrote:\nOriginal message"
	thread := gmailThreadPreviewFromRows("t", []gmailThreadPreviewRow{{MessageID: "m", Snippet: "Short preview", BodyText: body}})
	message := mapSliceFromAny(thread["messages"])[0]
	if message["body_text"] != body {
		t.Fatalf("full body was lost: %#v", message["body_text"])
	}
	if message["preview_text"] != "Short preview" {
		t.Fatal("inbox snippet changed")
	}
}
