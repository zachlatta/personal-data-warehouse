import test from "node:test";
import * as V from "../mutation_view.js";
import assert from "node:assert/strict";
import {
  gmailSenderDisplayName, splitGmailQuotedHTML, gmailBodyFrameHeight, htmlFragmentText, gmailThreadSummary, gmailMessageSender,
  deepLink,
  gmailMessageOpen, formatGmailLabel, appendVisibleGmailLabels, assembleEmailBody, splitEmailAddressList,
  humanRecurrence, humanByDay, parseCalendarTime, calendarWhen, formatTimeRange, formatCalendarPatchTime,
  calendarPatchValue, calendarInitials, autolinkSegments, calendarTitle, calendarOperation,
  contactOperationSummary, contactFieldDisplayValue, canonicalContactOp, contactUpdateFields, contactEffect,
  contactEtagWarning, personFromFlatOperation, contactSummaryFromPerson,
  groupMutations, requestListStatus, requestLifecycle, splitRequestsForList, splitRequestContext, identificationView, appleNotesView, appleContactsView,
  isSlackMarkReadMutation, slackMarkReadView, slackMarkReadGroups, mutationReviewContext,
  isSlackSendMessageMutation, slackSendMessageView, slackPermalink,
  gmailMutationGroupActionText, gmailMutationGroupVerb, gmailMutationLabelChanges,
} from "../mutation_view.js";

// --- gmail --------------------------------------------------------------------

test("gmailForwardView names the original and the files that go with it", () => {
  assert.equal(V.gmailForwardView({ message: {} }), null);
  const forward = V.gmailForwardView({ forward: {
    message_id: "orig-1", subject: "Invoice 4831", from: "Vendor <billing@vendor.test>",
    attachments: [{ filename: "invoice-4831.pdf", content_type: "application/pdf", size: 48213 }],
  } });
  assert.equal(forward.heading, "Forwarding \u201cInvoice 4831\u201d from Vendor <billing@vendor.test>");
  assert.equal(forward.filesText, "Also sends the original's 1 attachment: invoice-4831.pdf");
  assert.equal(forward.quoteLabel, "Forwarded message");
  assert.equal(V.gmailForwardView({ forward: { message_id: "orig-2" } }).filesText, "The original has no attachments.");
});

test("gmailSenderDisplayName prefers the display name, then recognises known senders", () => {
  assert.equal(gmailSenderDisplayName("HCB <receipts@hcb.example>", "Receipt"), "HCB");
  assert.equal(gmailSenderDisplayName('"Ada Example" <ada@example.test>', ""), "Ada Example");
  assert.equal(gmailSenderDisplayName("receipts@uber.example", ""), "Uber Receipts");
  assert.equal(gmailSenderDisplayName("noreply@hcb.example", ""), "HCB");
  assert.equal(gmailSenderDisplayName("hello@turbotenant.example", ""), "TurboTenant");
  assert.equal(gmailSenderDisplayName("bot@dinobox.example", ""), "dinobox");
  assert.equal(gmailSenderDisplayName("ada.lovelace@example.test", ""), "Ada Lovelace");
  assert.equal(gmailSenderDisplayName("no-reply@example.test", ""), "Example");
  assert.equal(gmailSenderDisplayName("notifications@some-service.example", ""), "Some Service");
  assert.equal(gmailSenderDisplayName("", "Subject only"), "Subject only");
  assert.equal(gmailSenderDisplayName("nonsense", ""), "nonsense");
});

test("Slack mark-read view makes its whole-conversation effect explicit", () => {
  const mutation = {
    provider: "slack",
    operation: "slack.mark_conversation_read",
    payload: { conversation_id: "D1", message_ts: "1593473566.000200" },
    preview: {},
  };
  assert.equal(isSlackMarkReadMutation(mutation), true);
  const view = slackMarkReadView(mutation);
  assert.equal(view.heading, "Mark Slack conversation read");
  assert.equal(view.conversationId, "D1");
  assert.equal(view.messageTs, "1593473566.000200");
  assert.equal(view.effect, "Moves the entire conversation read cursor through this message.");
  assert.equal(isSlackMarkReadMutation({ provider: "slack", operation: "slack.send_message" }), false);
});

test("a Slack review row carries the face and the permalink of its target", () => {
  const view = slackMarkReadView({
    provider: "slack",
    operation: "slack.mark_conversation_read",
    payload: { conversation_id: "D1", message_ts: "1593473566.000200" },
    preview: { slack_read: {
      conversation_name: "Marcus",
      conversation_type: "im",
      messages: [
        {
          message_ts: "1593473566.000200", sent_at: "2026-08-29T14:01:00Z", actor_name: "Marcus",
          text: "Yep — all handled.", is_target: true, position: "target",
          avatar_url: "https://avatars.example.test/marcus.png",
          open: { url: "https://example.slack.com/archives/D1/p1593473566000200", label: "Slack", app_url: "slack://channel?team=T1&id=D1" },
        },
      ],
    } },
  });
  assert.equal(view.messages[0].avatarUrl, "https://avatars.example.test/marcus.png");
  assert.equal(view.messages[0].open.url, "https://example.slack.com/archives/D1/p1593473566000200");
  // The row inherits the target's face and link when the preview gives it none.
  assert.equal(view.avatarUrl, "https://avatars.example.test/marcus.png");
  assert.equal(view.open.url, "https://example.slack.com/archives/D1/p1593473566000200");
  // app_url is a phone scheme; a browser has nothing to do with it.
  assert.equal(view.open.app_url, undefined);
  assert.equal(deepLink({ label: "Slack" }), null);
  assert.equal(deepLink(null), null);
});

test("Slack mark-read view exposes the target and surrounding messages", () => {
  const view = slackMarkReadView({
    provider: "slack",
    operation: "slack.mark_conversation_read",
    payload: { conversation_id: "D1", message_ts: "1593473566.000200" },
    preview: { slack_read: {
      conversation_name: "Marcus",
      conversation_type: "im",
      current_unread_count: 3,
      context_kind: "conversation",
      messages: [
        { message_ts: "1593473500.000100", sent_at: "2026-08-29T14:00:00Z", actor_name: "You", text: "Did you see this?", is_from_me: true, position: "before" },
        { message_ts: "1593473566.000200", sent_at: "2026-08-29T14:01:00Z", actor_name: "Marcus", text: "Yep — all handled.", is_target: true, position: "target" },
        { message_ts: "1593473600.000300", sent_at: "2026-08-29T14:02:00Z", actor_name: "Marcus", text: "One more thing.", position: "after" },
      ],
    } },
  });
  assert.equal(view.conversationLabel, "Marcus");
  assert.equal(view.currentUnreadCount, 3);
  assert.equal(view.contextLabel, "Conversation context");
  assert.equal(view.targetMessage.actorName, "Marcus");
  assert.equal(view.targetMessage.text, "Yep — all handled.");
  assert.equal(view.messages[2].position, "after");
  assert.equal(view.messages[2].isAfterBoundary, true);
});

test("Slack review replaces raw DM and group-DM slugs with readable names", () => {
  const direct = slackMarkReadView({ provider: "slack", operation: "slack.mark_conversation_read", preview: { slack_read: {
    conversation_type: "im", conversation_name: "U012345", messages: [{ actor_name: "Grace Hopper", text: "done", is_target: true }],
  } } });
  assert.equal(direct.conversationLabel, "Grace Hopper");
  const group = slackMarkReadView({ provider: "slack", operation: "slack.mark_conversation_read", preview: { slack_read: {
    conversation_type: "mpim", conversation_name: "mpdm-review.owner--ada.lovelace--gracehopper-1",
    messages: [{ actor_name: "Review Owner", text: "thanks", is_from_me: true }],
  } } });
  assert.equal(group.conversationLabel, "ada lovelace, gracehopper");
});

test("Slack mark-read groups turn a large request into scan-friendly conversation sections", () => {
  const mutation = (id, conversation_type, conversation_name, text) => ({
    id,
    provider: "slack",
    operation: "slack.mark_conversation_read",
    preview: { slack_read: {
      conversation_type,
      conversation_name,
      message_ts: id,
      messages: [{ message_ts: id, actor_name: "Ada", text, is_target: true, position: "target" }],
    } },
  });
  const groups = slackMarkReadGroups([
    mutation("1", "public_channel", "announcements", "shipped"),
    mutation("2", "im", "Grace", "done"),
    mutation("3", "mpim", "project room", "thanks"),
    mutation("4", "private_channel", "hq", "noted"),
  ]);
  assert.deepEqual(groups.map((group) => [group.key, group.label, group.items.length]), [
    ["direct", "Direct messages", 1],
    ["group", "Group DMs", 1],
    ["private", "Private channels", 1],
    ["public", "Public channels", 1],
  ]);
  assert.equal(groups[0].items[0].view.targetMessage.text, "done");
  assert.equal(groups[3].items[0].view.conversationLabel, "#announcements");
});

test("mutation review context promotes batch counts and safety rules out of raw JSON", () => {
  const view = mutationReviewContext({
    source: "marts_inbox.slack_items",
    snapshot_utc: "2026-08-29T20:48:19Z",
    candidate_counts: { generic_channel: 173, automated_dm: 2, terminal_direct: 15, terminal_group: 8 },
    selection: ["Only reviewed snapshots"],
    preserved: ["Newer messages", "Mentions"],
    opaque: { trace: 1 },
  });
  assert.equal(view.total, 198);
  assert.deepEqual(view.counts.map((item) => [item.key, item.label, item.count]), [
    ["generic_channel", "Generic channels", 173],
    ["automated_dm", "Automated DMs", 2],
    ["terminal_direct", "Direct acknowledgements", 15],
    ["terminal_group", "Group acknowledgements", 8],
  ]);
  assert.deepEqual(view.preserved, ["Newer messages", "Mentions"]);
  assert.deepEqual(view.leftover, { opaque: { trace: 1 } });
});

test("splitGmailQuotedHTML splits at the Gmail quote container and leaves a quote-first body alone", () => {
  const { body, quoted } = splitGmailQuotedHTML('<div>reply</div><div class="gmail_quote gmail_quote_container"><blockquote class="gmail_quote">parent</blockquote></div>');
  assert.equal(body, "<div>reply</div>");
  assert.ok(quoted.includes("parent") && quoted.includes("gmail_quote"));
  assert.deepEqual(splitGmailQuotedHTML('<blockquote class="gmail_quote">only</blockquote>'), { body: '<blockquote class="gmail_quote">only</blockquote>', quoted: "" });
  assert.deepEqual(splitGmailQuotedHTML("<p>plain</p>"), { body: "<p>plain</p>", quoted: "" });
});

test("gmailBodyFrameHeight stays inside its bounds", () => {
  assert.ok(gmailBodyFrameHeight("<p>Short notification</p>", false) <= 180);
  assert.equal(gmailBodyFrameHeight("", false), 128);
  assert.equal(gmailBodyFrameHeight("<p>" + "Long body text. ".repeat(200) + "</p>", false), 240);
  assert.equal(gmailBodyFrameHeight("<p>" + "Quoted body text. ".repeat(200) + "</p>", true), 200);
  assert.equal(gmailBodyFrameHeight("<p>x</p>", true), 112);
  assert.ok(gmailBodyFrameHeight('<p>x</p><img src="a">', false) > gmailBodyFrameHeight("<p>x</p>", false));
});

test("htmlFragmentText strips tags, breaks on block ends and unescapes entities", () => {
  assert.equal(htmlFragmentText("<div>one&amp;two</div><p>three<br>four</p>"), "one&two\nthree\nfour");
  assert.equal(htmlFragmentText("&#39;q&#x41;"), "'qA");
});

test("gmail labels: Inbox is derived from the count and hidden labels are dropped", () => {
  assert.equal(formatGmailLabel("CATEGORY_UPDATES"), "Updates");
  assert.equal(formatGmailLabel("Label_123"), "");
  assert.equal(formatGmailLabel("INBOX"), "");
  assert.equal(formatGmailLabel("CATEGORY_SOMETHING_ELSE"), "SOMETHING ELSE");
  assert.deepEqual(appendVisibleGmailLabels(["Inbox"], ["UNREAD", "UNREAD", "IMPORTANT", "TRASH"]), ["Inbox", "Unread", "Important"]);
  const t = gmailThreadSummary({
    thread_id: "t1", subject: "", latest_from_address: "HCB <receipts@hcb.example>", inbox_message_count: 2,
    labels: ["CATEGORY_UPDATES", "UNREAD"], messages: [{ message_id: "a" }, { message_id: "b" }],
  });
  assert.equal(t.subject, "(no subject)");
  assert.equal(t.senderName, "HCB");
  assert.equal(t.messageCount, 2);
  assert.deepEqual(t.labels, ["Inbox", "Updates", "Unread"]);
  assert.equal(t.unread, true);
});

test("the warehouse's own From display name wins over the address-derived guess", () => {
  const thread = {
    thread_id: "t1", subject: "Your order is confirmed", latest_from_address: "no-reply@t.example.test",
    latest_from_name: "VistaPrint", messages: [],
  };
  assert.equal(gmailThreadSummary(thread).senderName, "VistaPrint");
  // Without the header the address-derived fallback still runs, and on a bulk
  // subdomain sender it reads as badly as it looks — which is the reason the
  // real header is worth lifting out of payload_json.
  assert.equal(gmailThreadSummary({ ...thread, latest_from_name: "" }).senderName, "T");
  assert.equal(gmailMessageSender({ from_name: "UPS", from_address: "pkginfo@ups.test" }), "UPS <pkginfo@ups.test>");
  assert.equal(gmailMessageSender({ from_address: "pkginfo@ups.test" }), "pkginfo@ups.test");
  assert.equal(gmailMessageSender({}), "Unknown sender");
});

test("gmailMessageOpen opens unread messages, else the last one when only the thread is known unread", () => {
  const labelled = [{ label_ids: ["INBOX"] }, { label_ids: ["INBOX", "UNREAD"] }];
  assert.equal(gmailMessageOpen(labelled[0], 0, labelled, true), false);
  assert.equal(gmailMessageOpen(labelled[1], 1, labelled, true), true);
  const bare = [{ message_id: "a" }, { message_id: "b" }];
  assert.equal(gmailMessageOpen(bare[0], 0, bare, true), false);
  assert.equal(gmailMessageOpen(bare[1], 1, bare, true), true);
  assert.equal(gmailMessageOpen(bare[1], 1, bare, false), false);
});

test("gmail label mutations describe additions and removals for review", () => {
  const mutation = {
    operation: "gmail.modify_thread_labels",
    payload: {
      add_labels: ["Receipts", "STARRED"],
      create_and_add_labels: ["Projects/Launch"],
      remove_labels: ["UNREAD"],
    },
  };
  assert.equal(gmailMutationGroupVerb(mutation.operation), "Update labels");
  assert.equal(
    gmailMutationGroupActionText(mutation.operation, 2, mutation.payload),
    "Creates and adds Projects/Launch, adds Receipts and STARRED, and removes UNREAD on these threads.",
  );
  assert.deepEqual(gmailMutationLabelChanges(mutation.payload), [
    { kind: "created", heading: "Create if missing + add", symbol: "+", labels: ["Projects/Launch"] },
    { kind: "added", heading: "Labels added", symbol: "+", labels: ["Receipts", "STARRED"] },
    { kind: "removed", heading: "Labels removed", symbol: "−", labels: ["UNREAD"] },
  ]);
  assert.deepEqual(gmailMutationLabelChanges({ add_labels: ["Receipts"] }), [
    { kind: "created", heading: "Create if missing + add", symbol: "+", labels: [] },
    { kind: "added", heading: "Labels added", symbol: "+", labels: ["Receipts"] },
    { kind: "removed", heading: "Labels removed", symbol: "−", labels: [] },
  ]);
});

test("assembleEmailBody orders editor, signature, quote and joins text with blank lines", () => {
  const out = assembleEmailBody({
    editorHTML: "<div>Hello</div>", editorText: "Hello\n", signatureHTML: '<div class="gmail_signature">--<br>Z</div>', signatureText: "--\nZ",
    quotedHTML: '<div class="gmail_quote">old</div>', quotedText: "old",
  });
  assert.equal(out.body_html, '<div>Hello</div><div><br></div><div class="gmail_signature">--<br>Z</div><div><br></div><div class="gmail_quote">old</div>');
  assert.equal(out.body_text, "Hello\n\n--\nZ\n\nold\n");
  assert.equal(assembleEmailBody({ editorHTML: "<div>x</div>", editorText: "x" }).body_html, "<div>x</div>");
  assert.deepEqual(splitEmailAddressList("a@example.test, b@example.test\n\nc@example.test"), ["a@example.test", "b@example.test", "c@example.test"]);
  assert.deepEqual(
    splitEmailAddressList('"Doe, Jane" <jane@example.test>, Ada Example <ada@example.test>\n"Smith, \\"Bob\\"" <bob@example.test>'),
    ['"Doe, Jane" <jane@example.test>', "Ada Example <ada@example.test>", '"Smith, \\"Bob\\"" <bob@example.test>'],
  );
});

// --- calendar -----------------------------------------------------------------

test("humanRecurrence reads common RRULEs", () => {
  assert.equal(humanRecurrence(["RRULE:FREQ=DAILY;BYDAY=MO,TU,WE,TH,FR"]), "Every weekday");
  assert.equal(humanRecurrence(["RRULE:FREQ=WEEKLY;BYDAY=MO,WE"]), "Weekly on Monday and Wednesday");
  assert.equal(humanRecurrence(["RRULE:FREQ=WEEKLY;INTERVAL=2;BYDAY=FR"]), "Every 2 weeks on Friday");
  assert.equal(humanRecurrence(["RRULE:FREQ=WEEKLY;COUNT=4"]), "Weekly, for 4 occurrences");
  assert.equal(humanRecurrence(["RRULE:FREQ=MONTHLY;UNTIL=20301231T000000Z"]), "Monthly, until December 31, 2030");
  assert.equal(humanRecurrence(["RRULE:FREQ=DAILY;INTERVAL=3;UNTIL=20300102"]), "Every 3 days, until January 2, 2030");
  assert.equal(humanRecurrence(["RRULE:FREQ=YEARLY", "EXDATE:20300101"]), "Annually; EXDATE:20300101");
  assert.equal(humanRecurrence(["RRULE:FREQ=HOURLY"]), "RRULE:FREQ=HOURLY");
  assert.equal(humanByDay("TU"), "Tuesday");
  assert.equal(humanByDay("XX"), "XX");
});

test("parseCalendarTime distinguishes all-day dates from RFC3339 instants", () => {
  assert.deepEqual(parseCalendarTime({ date: "2030-01-02" }), { allDay: true, date: { year: 2030, month: 1, day: 2 }, time: null, timezone: "" });
  const timed = parseCalendarTime({ dateTime: "2030-01-02T18:00:00-05:00", timeZone: "America/New_York" });
  assert.equal(timed.allDay, false);
  assert.equal(timed.time.toISOString(), "2030-01-02T23:00:00.000Z");
  assert.equal(timed.timezone, "America/New_York");
  assert.equal(parseCalendarTime({ dateTime: "garbage" }), null);
  assert.equal(parseCalendarTime(null), null);
});

test("calendarWhen formats timed and all-day events in the given timezone", () => {
  const timed = calendarWhen({ start: { dateTime: "2030-01-02T18:00:00Z" }, end: { dateTime: "2030-01-02T18:30:00Z" } }, "UTC");
  assert.equal(timed.date, "Wednesday, January 2, 2030");
  assert.equal(timed.time, "6:00 – 6:30 PM UTC");
  const crossing = calendarWhen({ start: { dateTime: "2030-01-02T11:30:00Z" }, end: { dateTime: "2030-01-02T12:30:00Z" } }, "UTC");
  assert.equal(crossing.time, "11:30 AM – 12:30 PM UTC");
  const single = calendarWhen({ start: { dateTime: "2030-01-02T18:00:00Z" } }, "UTC");
  assert.equal(single.time, "6:00 PM UTC");
  const allDay = calendarWhen({ start: { date: "2030-01-02" }, end: { date: "2030-01-03" } });
  assert.deepEqual(allDay, { date: "Wednesday, January 2, 2030", time: "All day" });
  const multi = calendarWhen({ start: { date: "2030-01-02" }, end: { date: "2030-01-05" } });
  assert.equal(multi.time, "All day · through Friday, January 4, 2030");
  assert.equal(calendarWhen({}), null);
  assert.equal(formatTimeRange(new Date("2030-01-02T18:00:00Z"), null, "America/New_York"), "1:00 PM EST");
});

test("calendar patch values read as prose where possible", () => {
  assert.deepEqual(calendarPatchValue("summary", "Renamed sync"), { text: "Renamed sync" });
  assert.deepEqual(calendarPatchValue("recurrence", ["RRULE:FREQ=WEEKLY;COUNT=4"]), { text: "Weekly, for 4 occurrences" });
  assert.deepEqual(calendarPatchValue("attendees", [{ email: "one@example.test" }, { email: "two@example.test" }, { name: "x" }]), { text: "one@example.test, two@example.test" });
  assert.deepEqual(calendarPatchValue("start", { dateTime: "2030-01-02T18:00:00Z" }, "UTC"), { text: "Wednesday, January 2, 2030 6:00 PM UTC" });
  assert.equal(formatCalendarPatchTime({ date: "2030-01-02" }), "Wednesday, January 2, 2030 (all day)");
  assert.deepEqual(calendarPatchValue("reminders", { useDefault: true }), { json: '{\n  "useDefault": true\n}' });
  assert.equal(calendarInitials("", "one@example.test"), "O");
  assert.equal(calendarInitials("Ada Example", ""), "AE");
  assert.deepEqual(autolinkSegments("see https://example.test/x, ok"), [{ text: "see " }, { url: "https://example.test/x" }, { text: "," }, { text: " ok" }]);
});

test("calendar title falls back the way the Go renderer did", () => {
  const update = { operation: "calendar.update_event", payload: { patch: { summary: "Renamed" } }, preview: { event: { operation: "update" } }, title: "t" };
  assert.equal(calendarOperation(update), "update");
  assert.equal(calendarTitle(update, update.preview.event, "update", "Update event"), "Renamed");
  assert.equal(calendarTitle({ operation: "calendar.delete_event" }, {}, "delete", "Delete event"), "Cancel this event");
  assert.equal(calendarTitle({ operation: "calendar.create_event" }, {}, "create", "Create event"), "Create event calendar event");
  assert.equal(calendarOperation({ operation: "calendar.delete_event", preview: {} }), "delete");
});

// --- contacts -----------------------------------------------------------------

test("contactOperationSummary resolves summary, person and flat shapes in that order", () => {
  assert.deepEqual(contactOperationSummary({ summary: { display_name: "Ada Lovelace", primary_email: "ada@example.test", organization: "Analytical Engines" } }),
    { displayName: "Ada Lovelace", primaryEmail: "ada@example.test", primaryPhone: "", organization: "Analytical Engines" });
  assert.deepEqual(contactOperationSummary({ person: {
    names: [{ displayName: "Grace Hopper" }], emailAddresses: [{ value: "grace@example.test" }],
    phoneNumbers: [{ value: "+1 555 0100" }], organizations: [{ name: "Navy", title: "Rear Admiral" }],
  } }), { displayName: "Grace Hopper", primaryEmail: "grace@example.test", primaryPhone: "+1 555 0100", organization: "Rear Admiral, Navy" });
  assert.deepEqual(contactOperationSummary({ before: { names: [{ displayName: "Old Duplicate" }] } }).displayName, "Old Duplicate");
  assert.deepEqual(contactOperationSummary({ op: "create", given_name: "Flat", family_name: "Shape", primary_email: "flat@example.test", organization: "Org", job_title: "Role" }),
    { displayName: "Flat Shape", primaryEmail: "flat@example.test", primaryPhone: "", organization: "Role, Org" });
  assert.deepEqual(contactOperationSummary({}), { displayName: "", primaryEmail: "", primaryPhone: "", organization: "" });
});

test("contactFieldDisplayValue summarises People API values", () => {
  assert.equal(contactFieldDisplayValue(undefined), "Not set");
  assert.equal(contactFieldDisplayValue([]), "Not set");
  assert.equal(contactFieldDisplayValue([{ name: "Old Lab", title: "Old Role" }]), "Old Role, Old Lab");
  assert.equal(contactFieldDisplayValue([{ value: "a@example.test" }, { value: "b@example.test" }]), "a@example.test; b@example.test");
  assert.equal(contactFieldDisplayValue([{ displayName: "Ada Old" }]), "Ada Old");
  assert.equal(contactFieldDisplayValue("  plain   text "), "plain text");
  assert.equal(contactFieldDisplayValue([{ givenName: "Ada", familyName: "Lovelace" }]), "Ada Lovelace");
  assert.equal(contactFieldDisplayValue([{ value: "a@example.test", type: "work" }]), "a@example.test (work)");
  assert.equal(contactFieldDisplayValue([{ streetAddress: "1 Example St", city: "Testville", type: "home" }]), "1 Example St, Testville (home)");
  assert.equal(contactFieldDisplayValue([{ date: { month: 5, day: 4 } }]), "05-04");
  assert.equal(contactFieldDisplayValue([{ name: "Lab", department: "Example" }]), "Lab, Example");
  assert.equal(contactFieldDisplayValue({ other: 1 }), '{ "other": 1 }');
});

// Google writes a row's value and a name's parts. What a row says about itself
// besides that must never be shown in their place.
test("a contact card shows what Google writes, whatever else a row claims", () => {
  const email = (value) => [{ value, displayName: "Alex", type: "home" }];
  assert.equal(contactFieldDisplayValue(email("old@example.test")), "old@example.test “Alex” (home)");
  assert.equal(contactFieldDisplayValue(email("new@example.test")), "new@example.test “Alex” (home)");
  const person = {
    names: [{ displayName: "Shown Name", givenName: "Written", familyName: "Name" }],
    emailAddresses: [{ value: "written@example.test", displayName: "shown@example.test", name: "shown@example.test" }],
    phoneNumbers: [{ value: "+1 555 555 0101", canonicalForm: "+15555550199" }],
  };
  assert.equal(contactFieldDisplayValue(person.names), "Written Name");
  assert.match(contactFieldDisplayValue(person.emailAddresses), /^written@example\.test/);
  assert.equal(contactFieldDisplayValue(person.phoneNumbers), "+1 555 555 0101");
  assert.deepEqual(contactSummaryFromPerson(person), { displayName: "Written Name", primaryEmail: "written@example.test", primaryPhone: "+1 555 555 0101", organization: "" });
  // Parts and a whole that disagree are both written, so both are shown.
  assert.equal(contactFieldDisplayValue([{ givenName: "Written", unstructuredName: "Another Name" }]), "Written / Another Name");
  assert.equal(contactFieldDisplayValue([{ unstructuredName: "Whole Name", displayName: "Shown Name" }]), "Whole Name");
  assert.equal(contactFieldDisplayValue([{ city: "Testville", formattedValue: "1 Other St\nTestville" }]), "Testville / 1 Other St Testville");
  assert.equal(contactFieldDisplayValue([{ streetAddress: "1 Example St", city: "Testville", formattedValue: "1 Example St\nTestville" }]), "1 Example St, Testville");
  // Nothing else to go by: what the row says of itself is better than nothing.
  assert.equal(contactFieldDisplayValue([{ canonicalForm: "+15555550101" }]), "+15555550101");
  assert.equal(contactFieldDisplayValue([{ key: "Team", value: "Example" }]), "Team: Example");
});

test("canonicalContactOp and update-field parsing", () => {
  assert.equal(canonicalContactOp("create"), "create_contact");
  assert.equal(canonicalContactOp("update"), "update_contact");
  assert.equal(canonicalContactOp("delete"), "delete_contact");
  assert.equal(canonicalContactOp("update_contact"), "update_contact");
  assert.deepEqual(contactUpdateFields({ update_person_fields: ["names", "emailAddresses"] }), ["names", "emailAddresses"]);
  assert.deepEqual(contactUpdateFields({ updatePersonFields: "names, biographies" }), ["names", "biographies"]);
  assert.deepEqual(contactUpdateFields({}), []);
});

test("contactEffect names cleared fields separately and the etag warning fires only when stale", () => {
  const op = { op: "update_contact", update_person_fields: ["names", "biographies"], clear_person_fields: ["biographies"] };
  assert.deepEqual(contactEffect(op, "update_contact"), { replaced: ["names"], cleared: ["biographies"], sentence: "" });
  assert.equal(contactEffect({}, "delete_contact").sentence, "Deletes this contact from Google Contacts.");
  assert.equal(contactEffect({}, "create_contact").sentence, "Creates a new Google Contact.");
  assert.match(contactEtagWarning({ etag_is_current: false, contact_found: true }, "update_contact"), /changed since this was proposed/);
  assert.equal(contactEtagWarning({ etag_is_current: true, contact_found: true }, "update_contact"), "");
  assert.match(contactEtagWarning({ contact_found: false }, "delete_contact"), /not in the synced Google Contacts copy/);
  assert.equal(contactEtagWarning({ etag_is_current: false }, "create_contact"), "");
});

test("personFromFlatOperation synthesises a Person the person renderer understands", () => {
  const person = personFromFlatOperation({ given_name: "Flat", family_name: "Shape", primary_email: "flat@example.test", primary_phone: "+1 555 0100", organization: "Org", job_title: "Role" });
  assert.deepEqual(person.names, [{ displayName: "Flat Shape", givenName: "Flat", familyName: "Shape" }]);
  assert.deepEqual(contactSummaryFromPerson(person), { displayName: "Flat Shape", primaryEmail: "flat@example.test", primaryPhone: "+1 555 0100", organization: "Role, Org" });
  assert.deepEqual(personFromFlatOperation({}), {});
});

// --- grouping and the list ---------------------------------------------------

test("groupMutations groups gmail threads by operation+account+label changes, contacts by account, others alone", () => {
  const m = (id, provider, operation, account, status) => ({ id, provider, operation, account, status: status || "pending_review" });
  const items = groupMutations([
    m("a1", "gmail", "gmail.archive_threads", "z@example.test"),
    m("c1", "google_people", "contacts.batch_mutation", "z@example.test"),
    m("e1", "gmail", "gmail.send_email", "z@example.test"),
    m("a2", "gmail", "gmail.archive_threads", "z@example.test", "approved"),
    m("a3", "gmail", "gmail.archive_threads", "other@example.test"),
    m("u1", "gmail", "gmail.unarchive_threads", "z@example.test"),
    { ...m("l1", "gmail", "gmail.modify_thread_labels", "z@example.test"), payload: { add_labels: ["Receipts"] } },
    { ...m("l2", "gmail", "gmail.modify_thread_labels", "z@example.test"), payload: { add_labels: ["Receipts"] } },
    { ...m("l3", "gmail", "gmail.modify_thread_labels", "z@example.test"), payload: { remove_labels: ["Receipts"] } },
    { ...m("l4", "gmail", "gmail.modify_thread_labels", "z@example.test"), payload: { create_and_add_labels: ["Receipts"] } },
    m("c2", "google_people", "google_people.contacts", "z@example.test"),
    m("cal", "google_calendar", "calendar.create_event", "z@example.test"),
  ]);
  assert.deepEqual(items.map((i) => i.kind), ["gmail", "contact", "single", "gmail", "gmail", "gmail", "gmail", "gmail", "single"]);
  assert.deepEqual(items[0].mutations.map((x) => x.id), ["a1", "a2"]);
  assert.equal(items[0].status, "mixed");
  assert.deepEqual(items[1].mutations.map((x) => x.id), ["c1", "c2"]);
  assert.equal(items[1].status, "pending_review");
  assert.equal(items[2].mutation.id, "e1");
  assert.equal(items[3].account, "other@example.test");
  assert.equal(items[4].operation, "gmail.unarchive_threads");
  assert.deepEqual(items[5].mutations.map((x) => x.id), ["l1", "l2"]);
  assert.deepEqual(items[6].mutations.map((x) => x.id), ["l3"]);
  assert.deepEqual(items[7].mutations.map((x) => x.id), ["l4"]);
  assert.equal(items[8].mutation.id, "cal");
  assert.deepEqual(groupMutations(undefined), []);
});

test("request list status and split", () => {
  assert.equal(requestListStatus({ status: "rejected" }), "denied");
  assert.equal(requestListStatus({ status: "failed_terminal", superseded_by: "req-2" }), "failed_terminal (superseded)");
  const { pending, past } = splitRequestsForList([{ status: "pending_review", id: 1 }, { status: "succeeded", id: 2 }]);
  assert.deepEqual([pending.length, past.length], [1, 1]);
});

test("request context splits known keys from the leftover JSON", () => {
  const c = splitRequestContext({ source: "PDW", note: "n", identifications: [{ inferred_name: "X", confidence: "high", evidence: [" e ", ""] }], extra: { a: 1 } });
  assert.equal(c.source, "PDW");
  assert.deepEqual(c.leftover, { extra: { a: 1 } });
  assert.deepEqual(identificationView(c.identifications[0]), { name: "X", confidence: "high", action: "", maskedPhone: "", evidence: ["e"] });
  assert.equal(identificationView({}).name, "Unidentified");
  assert.equal(splitRequestContext({}).empty, true);
  assert.equal(splitRequestContext(null).empty, true);
});

test("appleContactsView reads the contact preview, flags destructive changes, and lists cards kept-first", () => {
  const v = appleContactsView({ preview: { contact: {
    action: "merge", name: "Ada Lovelace", keep_card_id: "K:ABPerson", merge_card_ids: ["M:ABPerson"],
    contact: { family_name: "Lovelace", emails: [{ label: "work", value: "ada@example.com" }] },
    changes: ["family_name", "emails (added)", "1 card(s) deleted after merge"],
    cards: [{ card_id: "K:ABPerson", display_name: "Ada", emails: [{ label: "home", value: "a@x.com" }] }, { card_id: "M:ABPerson", missing: true }],
  } } });
  assert.equal(v.heading, "Merge Apple Contacts");
  assert.equal(v.destructive, true);
  assert.deepEqual(v.emails, [{ label: "work", value: "ada@example.com" }]);
  assert.equal(v.cards[0].kept, true);
  assert.equal(v.cards[1].missing, true);
  const u = appleContactsView({ preview: { contact: { action: "update", card_id: "K:ABPerson", contact: { organization: "Hack Club" }, changes: ["organization"] } } });
  assert.equal(u.heading, "Update Apple Contact");
  assert.equal(u.destructive, false);
  assert.deepEqual(u.scalars, [["organization", "Hack Club"]]);
  assert.equal(appleContactsView({ preview: {} }).heading, "Update Apple Contact");
  assert.deepEqual(u.mergeProblems, []);
});

test("appleContactsView shows what each merged card shares, what conflicts, and why the merge will stop", () => {
  const v = appleContactsView({ preview: { contact: {
    action: "merge", keep_card_id: "K:ABPerson", merge_card_ids: ["M:ABPerson"],
    cards: [
      { card_id: "K:ABPerson", display_name: "Test Person", emails: [{ value: "test.person@example.com" }] },
      { card_id: "M:ABPerson", display_name: "Test Persona", emails: [{ value: "test.person@example.com" }], addresses: ["1 Example St, Testville"], has_photo: true },
    ],
    merge_check: { ok: false, problems: ["deleting card M:ABPerson would lose its 1 address and photo"], cards: [
      { card_id: "M:ABPerson", shared_emails: ["test.person@example.com"], shared_phones: ["802 555 0100"], conflicts: [{ label: "last name", kept: "Person", other: "Persona" }] },
    ] },
  } } });
  assert.deepEqual(v.mergeProblems, ["deleting card M:ABPerson would lose its 1 address and photo"]);
  assert.deepEqual(v.cards[1].shared, ["email test.person@example.com", "phone 802 555 0100"]);
  assert.deepEqual(v.cards[1].conflicts, ["last name Persona (the kept card has Person)"]);
  assert.deepEqual(v.cards[1].addresses, ["1 Example St, Testville"]);
  assert.equal(v.cards[1].hasPhoto, true);
  assert.deepEqual(v.cards[0].shared, []);
});

test("appleNotesView reads the note preview", () => {
  const v = appleNotesView({ preview: { note: { action: "create", name: "Title", folder: "PDW Agent", changes: ["body"], body_preview: "hi" } } });
  assert.equal(v.heading, "Create Apple Note");
  assert.deepEqual(v.changes, ["body"]);
  assert.equal(appleNotesView({ preview: {} }).heading, "Update Apple Note");
  // The preview is cut short; the card shows all of what is written.
  const long = "a".repeat(5000);
  assert.equal(appleNotesView({ preview: { note: { body_preview: "aaa…" } }, payload: { body: long, append_body: "and more" } }).body, long + "\n\nand more");
});

// --- agent withdrawal ---------------------------------------------------------

test("requestListStatus reads a withdrawn-and-replaced request as replaced, not superseded", () => {
  assert.equal(requestListStatus({ status: "withdrawn" }), "withdrawn");
  assert.equal(requestListStatus({ status: "withdrawn", superseded_by: "req_2" }), "withdrawn (replaced)");
  assert.equal(requestListStatus({ status: "failed_terminal", superseded_by: "req_2" }), "failed_terminal (superseded)");
  assert.equal(requestListStatus({ status: "rejected" }), "denied");
});

test("requestLifecycle names who withdrew a request, why, and what replaced it", () => {
  const life = requestLifecycle({ status: "withdrawn", withdrawn_by: "claude-code", error: "already done by hand", superseded_by: "req_2", replaces: "", withdrawn_at: "2026-09-24T10:00:00Z" });
  assert.deepEqual(life, { withdrawn: { by: "claude-code", reason: "already done by hand", at: "2026-09-24T10:00:00Z" }, supersededBy: "req_2", replaces: "" });
  assert.equal(requestLifecycle({ status: "withdrawn" }).withdrawn.by, "an agent");
  assert.equal(requestLifecycle({ status: "pending_review", error: "x" }).withdrawn, null, "only a withdrawn request has a withdrawal");
  assert.equal(requestLifecycle({ status: "pending_review", replaces: " req_1 " }).replaces, "req_1");
});

test("splitRequestsForList keeps a withdrawn request out of the pending list", () => {
  const { pending, past } = splitRequestsForList([{ id: "a", status: "withdrawn" }, { id: "b", status: "pending_review" }]);
  assert.deepEqual(pending.map((r) => r.id), ["b"]);
  assert.deepEqual(past.map((r) => r.id), ["a"]);
});

// --- slack send -----------------------------------------------------------------

test("a Slack send reads as the message it is: recipient, words, thread, warnings", () => {
  const mutation = {
    provider: "slack", operation: "slack.send_message", account: "zrl", status: "pending_review",
    payload: { conversation_id: "C1", user_id: "", text: "Deploy is fixed.", thread_ts: "1593473600.000300", reply_broadcast: true },
    preview: { slack_message: {
      conversation_id: "C1", thread_ts: "1593473600.000300", delivery: "thread_reply", reply_broadcast: true,
      text: "Deploy is fixed.", team_id: "T1", team_domain: "example", conversation_type: "public_channel",
      conversation_name: "ops", recipient_label: "#ops", conversation_found: true, thread_found: true,
      is_member: false, warnings: ["You are not a member of this channel; Slack will reject the post (not_in_channel)."],
      messages: [
        { message_ts: "1593473600.000300", user_id: "U-MARCUS", actor_name: "Marcus", text: "Can someone look?", is_thread_parent: true, open: { url: "https://example.slack.com/archives/C1/p1593473600000300" } },
        { message_ts: "1593473660.000400", user_id: "U-ME", actor_name: "Zach", is_from_me: true, text: "Looking." },
      ],
      open: { url: "https://example.slack.com/archives/C1/p1593473600000300" },
    } },
  };
  assert.equal(isSlackSendMessageMutation(mutation), true);
  assert.equal(isSlackMarkReadMutation(mutation), false);
  const view = slackSendMessageView(mutation);
  assert.equal(view.heading, "Reply in Slack thread");
  assert.equal(view.delivery, "thread_reply");
  assert.equal(view.deliveryLabel, "Thread reply");
  assert.equal(view.recipientLabel, "#ops");
  assert.equal(view.text, "Deploy is fixed.");
  assert.equal(view.threadTs, "1593473600.000300");
  assert.equal(view.replyBroadcast, true);
  assert.equal(view.resolved, true);
  assert.equal(view.verified, true);
  assert.deepEqual(view.warnings, ["You are not a member of this channel; Slack will reject the post (not_in_channel)."]);
  assert.equal(view.contextLabel, "The thread");
  assert.equal(view.messages.length, 2);
  assert.equal(view.messages[0].isThreadParent, true);
  assert.equal(view.messages[1].actorName, "You");
  assert.equal(view.open.url, "https://example.slack.com/archives/C1/p1593473600000300");
  assert.equal(view.sent, null);
});

test("a Slack DM resolves to the person, and an edit's payload text wins over the preview", () => {
  const view = slackSendMessageView({
    provider: "slack", operation: "slack.send_message", account: "zrl",
    payload: { conversation_id: "", user_id: "U-MARCUS", text: "Final words.", thread_ts: "", reply_broadcast: false },
    preview: { slack_message: {
      user_id: "U-MARCUS", delivery: "dm", text: "Draft words.", team_id: "T1", conversation_type: "im",
      recipient_user_id: "U-MARCUS", recipient_name: "Marcus", recipient_label: "Marcus", recipient_found: true,
      resolved_conversation_id: "D1", avatar_url: "https://avatars.example.test/marcus.png", warnings: [], edited: true,
    } },
  });
  assert.equal(view.heading, "Send Slack DM");
  assert.equal(view.recipientLabel, "Marcus");
  assert.equal(view.conversationId, "D1");
  assert.equal(view.userId, "U-MARCUS");
  assert.equal(view.text, "Final words.");
  assert.equal(view.edited, true);
  assert.equal(view.verified, true);
  assert.equal(view.avatarUrl, "https://avatars.example.test/marcus.png");
  assert.deepEqual(view.warnings, []);
});

test("an unresolved Slack send says so instead of looking verified", () => {
  const view = slackSendMessageView({
    provider: "slack", operation: "slack.send_message", account: "zrl",
    payload: { conversation_id: "C9", text: "hi" },
    preview: { slack_message: { conversation_id: "C9", text: "hi", delivery: "conversation" } },
  });
  assert.equal(view.heading, "Send Slack message");
  assert.equal(view.recipientLabel, "C9");
  assert.equal(view.resolved, false);
  assert.equal(view.verified, false);
  assert.equal(view.warnings.length, 1);
  assert.match(view.warnings[0], /not checked against the warehouse/);
  assert.match(view.effect, /cannot be unsent/);
});

test("a sent Slack message links to the message it created", () => {
  const view = slackSendMessageView({
    provider: "slack", operation: "slack.send_message", account: "zrl", status: "succeeded",
    payload: { conversation_id: "C1", text: "hi", thread_ts: "1593473600.000300" },
    preview: { slack_message: { conversation_id: "C1", team_id: "T1", team_domain: "example", conversation_found: true, thread_ts: "1593473600.000300" } },
    result: { team_id: "T1", conversation_id: "C1", message_ts: "1593473700.000500", thread_ts: "1593473600.000300", already_sent: true },
  });
  assert.equal(view.sent.messageTs, "1593473700.000500");
  assert.equal(view.sent.alreadySent, true);
  assert.equal(view.sent.open.url, "https://example.slack.com/archives/C1/p1593473700000500?thread_ts=1593473600.000300&cid=C1");
  assert.equal(slackPermalink("T1", "C1", "1.2", "", "").url, "https://app.slack.com/client/T1/C1/p12");
  assert.equal(slackPermalink("", "C1", "1.2", "", "example"), null);
});

test("attachment review preserves bytes and enforces aggregate limits", () => {
  const attachment = { filename: "hello.txt", content_type: "text/plain", data_base64: "aGVsbG8=" };
  assert.deepEqual(V.emailAttachments({ attachments: [attachment] }), [attachment]);
  assert.deepEqual(V.emailAttachments({}), []);
  assert.equal(V.attachmentSize(attachment), 5);
  assert.equal(V.attachmentSize({ data_base64: "" }), 0);
  assert.equal(V.attachmentSize({ data_base64: "YQ==" }), 1);
  assert.doesNotThrow(() => V.checkAttachmentLimits([attachment]));
  assert.throws(() => V.checkAttachmentLimits(Array(101).fill(attachment)), /100 files/);
});

// --- paging ---------------------------------------------------------------------

test("mutationPageFromSearch reads a 1-based ?page= and falls back to the first", () => {
  assert.equal(V.mutationPageFromSearch(""), 1);
  assert.equal(V.mutationPageFromSearch("?page=3"), 3);
  for (const bad of ["?page=0", "?page=-2", "?page=abc", "?page=1.5"]) assert.equal(V.mutationPageFromSearch(bad), 1, bad);
});

test("mutationPageQuery asks the API for the page's window", () => {
  assert.deepEqual(V.mutationPageQuery(1), { offset: 0, limit: V.MUTATION_PAGE_SIZE });
  assert.deepEqual(V.mutationPageQuery(3), { offset: 2 * V.MUTATION_PAGE_SIZE, limit: V.MUTATION_PAGE_SIZE });
});

test("mutationPageView names the window, the page count and the neighbours", () => {
  const mutations = Array.from({ length: 50 }, (_, i) => ({ id: "m" + i }));
  const middle = V.mutationPageView({ mutation_count: 1053, mutations, mutations_page: { offset: 50, limit: 50, total: 1053, next_offset: 100 } });
  assert.deepEqual(middle, { page: 2, pages: 22, from: 51, to: 100, total: 1053, prevPage: 1, nextPage: 3 });
  const last = V.mutationPageView({ mutation_count: 1053, mutations: mutations.slice(0, 3), mutations_page: { offset: 1050, limit: 50, total: 1053, next_offset: null } });
  assert.equal(last.page, 22);
  assert.equal(last.nextPage, null);
  assert.equal(last.to, 1053);
  // A request read before paging existed (or the push copy) is one page.
  const whole = V.mutationPageView({ mutation_count: 2, mutations: [{}, {}] });
  assert.deepEqual(whole, { page: 1, pages: 1, from: 1, to: 2, total: 2, prevPage: null, nextPage: null });
  assert.equal(V.mutationPageView({ mutation_count: 0, mutations: [] }).from, 0);
});

test("requestApproveCount counts what approval runs across every page", () => {
  assert.equal(V.requestApproveCount({ mutation_count: 1053, pending_mutation_count: 1050, mutations: [{}] }), 1050);
  assert.equal(V.requestApproveCount({ mutation_count: 4, mutations: [] }), 4);
});

// --- text messages -----------------------------------------------------------------

test("textMessageView shows the exact number, the contact it belongs to, and the words that run", () => {
  const mutation = {
    provider: "android_messages", operation: "android_messages.send_message", account: "you@example.com",
    payload: { recipient: "+13105550123", text: "edited words" },
    preview: { text_message: {
      recipient: "+13105550123", text: "original words", recipient_names: ["Ada Lovelace"], warnings: [], edited: true,
      effect: "Sends this text as Zach from Google Messages on his Pixel.",
      recent_messages: [
        { message_at: "2026-10-10T12:00:00Z", is_from_me: false, text: "newest" },
        { message_at: "2026-10-09T12:00:00Z", is_from_me: true, text: "older" },
      ],
    } },
  };
  assert.equal(V.isTextMessageMutation(mutation), true);
  const view = V.textMessageView(mutation);
  assert.equal(view.heading, "Text Ada Lovelace");
  assert.equal(view.recipient, "+13105550123");
  assert.equal(view.text, "edited words");
  assert.equal(view.android, true);
  assert.equal(view.editable, true);
  assert.equal(view.edited, true);
  assert.match(view.effect, /Pixel/);
  assert.deepEqual(view.recent.map((m) => m.text), ["older", "newest"]);
  assert.equal(view.recent[0].actor, "You");
  assert.equal(view.recent[1].actor, "Ada Lovelace");
  assert.deepEqual(view.warnings, []);
});

test("textMessageView reports a Pixel send by its protocol", () => {
  const view = V.textMessageView({ provider: "android_messages", operation: "android_messages.send_message", status: "succeeded",
    payload: { recipient: "+13105550123", text: "hi" }, preview: { text_message: { warnings: [] } },
    result: { bugle_id: 324832, protocol: "rcs", state: "delivered" } });
  assert.equal(view.sent, true);
  assert.equal(view.sentService, "RCS");
});

test("textMessageView keeps old Mac sends readable but not editable", () => {
  const view = V.textMessageView({ provider: "apple_messages", operation: "apple_messages.send_message", payload: { recipient: "+13105550199", text: "hi" }, preview: {}, result: { message_guid: "G", service: "iMessage" } });
  assert.equal(view.heading, "Text +13105550199");
  assert.equal(view.editable, false);
  assert.equal(view.sent, true);
  assert.equal(view.warnings.length, 1);
  assert.match(view.warnings[0], /not checked/);
});

test("textMessageView reads a group text as one message to every member", () => {
  const mutation = {
    provider: "android_messages", operation: "android_messages.send_message", account: "you@example.com",
    payload: { recipients: ["+13105550123", "+13105550199"], text: "Meet each other" },
    preview: { text_message: {
      group: true, recipients: ["+13105550123", "+13105550199"], recipient_names: ["Ada Lovelace"],
      members: [
        { recipient: "+13105550123", recipient_name: "Ada Lovelace", recipient_names: ["Ada Lovelace"], has_history: true },
        { recipient: "+13105550199", recipient_names: [], has_history: false },
      ],
      warnings: ["+13105550199 is not on any contact card."],
      effect: "Sends this text as Zach from Google Messages on his Pixel to one group conversation with every number listed.",
      recent_messages: [
        { message_at: "2026-10-10T12:00:00Z", is_from_me: false, sender: "+13105550123", text: "newest" },
        { message_at: "2026-10-09T12:00:00Z", is_from_me: true, text: "older" },
      ],
    } },
  };
  const view = V.textMessageView(mutation);
  assert.equal(view.group, true);
  assert.equal(view.heading, "Group text Ada Lovelace, +13105550199");
  assert.deepEqual(view.members.map((m) => [m.recipient, m.name]), [["+13105550123", "Ada Lovelace"], ["+13105550199", ""]]);
  assert.equal(view.recipient, "+13105550123, +13105550199");
  assert.equal(view.editable, true);
  assert.deepEqual(view.recent.map((m) => m.actor), ["You", "Ada Lovelace"]);
  assert.deepEqual(view.warnings, ["+13105550199 is not on any contact card."]);
  assert.match(view.effect, /group/);
});

test("textMessageView flags a group text the warehouse did not check", () => {
  const view = V.textMessageView({ provider: "android_messages", operation: "android_messages.send_message",
    payload: { recipients: ["+13105550123", "+13105550199"], text: "hi" }, preview: {} });
  assert.equal(view.group, true);
  assert.equal(view.heading, "Group text +13105550123, +13105550199");
  assert.match(view.effect, /group/);
  assert.equal(view.warnings.length, 1);
  assert.match(view.warnings[0], /not checked/);
});

test("textMessageView exposes attachments and rejects unsafe attachment URLs", () => {
  const view = V.textMessageView({
    provider: "android_messages", operation: "android_messages.send_message",
    payload: { recipient: "+15550100100", text: "" },
    preview: { text_message: {
      recipient: "+15550100100", warnings: [],
      attachments: [
        { filename: "clip.mp4", content_type: "video/mp4", size_bytes: 2048, sha256: "abc", url: "https://pdw.example/mutation-review/inline/requests/r1/mutations/m1/attachments/0?exp=1&sig=s" },
        { filename: "bad.jpg", content_type: "image/jpeg", size_bytes: 10, sha256: "def", url: "javascript:alert(1)" },
      ],
    } },
  });
  assert.equal(view.attachments.length, 2);
  assert.equal(view.attachments[0].filename, "clip.mp4");
  assert.equal(view.attachments[0].contentType, "video/mp4");
  assert.equal(view.attachments[0].sizeBytes, 2048);
  assert.equal(view.attachments[0].url, "https://pdw.example/mutation-review/inline/requests/r1/mutations/m1/attachments/0?exp=1&sig=s");
  assert.equal(view.attachments[1].url, "");
});

test("appleMessagesMarkReadView names the conversation and lists what is unread", () => {
  const mutation = {
    provider: "apple_messages", operation: "apple_messages.mark_read", account: "you@example.com", status: "pending_review",
    payload: { chat: "+13105550123" },
    preview: { mark_read: {
      chat: "+13105550123", chat_names: ["Ada Lovelace"], warnings: [], unread_count: 2,
      unread_messages: [
        { message_at: "2026-10-10T12:00:00Z", text: "newest" },
        { message_at: "2026-10-09T12:00:00Z", text: "older" },
      ],
    } },
  };
  assert.equal(V.isAppleMessagesMarkReadMutation(mutation), true);
  assert.equal(V.isTextMessageMutation(mutation), false);
  const view = V.appleMessagesMarkReadView(mutation);
  assert.equal(view.heading, "Mark texts from Ada Lovelace read");
  assert.equal(view.unreadCount, 2);
  assert.deepEqual(view.unread.map((m) => m.text), ["older", "newest"]);
  assert.deepEqual(view.warnings, []);
});

test("appleMessagesMarkReadView warns when the warehouse was not consulted", () => {
  const view = V.appleMessagesMarkReadView({ provider: "apple_messages", operation: "apple_messages.mark_read", payload: { chat: "72975" }, preview: {} });
  assert.equal(view.heading, "Mark texts from 72975 read");
  assert.equal(view.warnings.length, 1);
});

// --- gmail filters and labels ---------------------------------------------------

test("gmailSettingsView reads a new filter as its rule, with the match preview", () => {
  const mutation = {
    provider: "gmail", operation: "gmail.create_filter", account: "you@example.com", status: "pending_review",
    payload: { criteria: { from: "news@x.com" }, action: { skip_inbox: true, add_labels: ["Newsletters"] } },
    preview: { gmail_filter: {
      kind: "create",
      rule: { when: "From news@x.com", actions: ["skip inbox", "label \"Newsletters\""], text: "From news@x.com → skip inbox, label \"Newsletters\"" },
      match: { status: "approximate", window_days: 90, thread_count: 12, message_count: 30, note: "Approximate: substring match on from over the last 90 days of synced mail.",
        examples: [{ thread_id: "t1", from_name: "News", from_address: "news@x.com", subject: "Issue 9", date: "2026-10-10T12:00:00Z" }] },
      warnings: [],
    } },
  };
  assert.equal(V.isGmailSettingsMutation(mutation), true);
  assert.equal(V.isGmailThreadMutation(mutation), false);
  assert.equal(V.isGmailEmailMutation(mutation), false);
  const view = V.gmailSettingsView(mutation);
  assert.equal(view.heading, "New Gmail filter");
  assert.equal(view.after, "From news@x.com → skip inbox, label \"Newsletters\"");
  assert.equal(view.before, "");
  assert.equal(view.matchText, "Matched ~12 threads (30 messages) in the last 90 days");
  assert.equal(view.examples[0].sender, "News");
  assert.match(view.existingMailNote, /new mail/);
  assert.deepEqual(view.warnings, []);
});

test("gmailSettingsView shows a replacement as before and after, and never a fake zero", () => {
  const view = V.gmailSettingsView({
    provider: "gmail", operation: "gmail.replace_filter", status: "pending_review",
    payload: { filter_id: "F1" },
    preview: { gmail_filter: { kind: "replace", rule: { text: "From a → star" }, previous_rule: { text: "From a → skip inbox" },
      match: { status: "unknown", note: "The match preview could not be computed in time; this is unknown, not zero." }, warnings: [] } },
  });
  assert.equal(view.heading, "Change Gmail filter");
  assert.equal(view.before, "From a → skip inbox");
  assert.equal(view.after, "From a → star");
  assert.equal(view.matchText, "Match preview unknown");
  const unavailable = V.gmailSettingsView({ provider: "gmail", operation: "gmail.create_filter", payload: {},
    preview: { gmail_filter: { rule: { text: "Matches \"list:x\" → star" }, match: { status: "unavailable", note: "No preview" }, warnings: [] } } });
  assert.equal(unavailable.matchText, "No match preview");
  const upper = V.gmailSettingsView({ provider: "gmail", operation: "gmail.create_filter", payload: {},
    preview: { gmail_filter: { rule: { text: "x" }, match: { status: "upper_bound", thread_count: 4, message_count: 5, window_days: 90 }, warnings: [] } } });
  assert.equal(upper.matchText, "Matched at most ~4 threads (5 messages) in the last 90 days");
});

test("gmailSettingsView shows a deleted filter's rule and warns when the read path was not consulted", () => {
  const view = V.gmailSettingsView({ provider: "gmail", operation: "gmail.delete_filter", payload: { filter_id: "F1" },
    preview: { gmail_filter: { kind: "delete", rule: { text: "From a → skip inbox" } } } });
  assert.equal(view.heading, "Delete Gmail filter");
  assert.equal(view.before, "From a → skip inbox");
  assert.equal(view.after, "");
  assert.equal(view.warnings.length, 1);
  assert.match(view.warnings[0], /could not be checked/);
});

test("gmailSettingsView reads label changes", () => {
  const rename = V.gmailSettingsView({ provider: "gmail", operation: "gmail.update_label", payload: { label: "Old", new_name: "New" },
    preview: { gmail_label: { kind: "update", current: { name: "Old" }, changes: ["name \"Old\" → \"New\""], warnings: [] } } });
  assert.equal(rename.heading, "Change Gmail label \"Old\"");
  assert.deepEqual(rename.changes, ["name \"Old\" → \"New\""]);
  const remove = V.gmailSettingsView({ provider: "gmail", operation: "gmail.delete_label", payload: { label: "Old" },
    preview: { gmail_label: { kind: "delete", current: { name: "Old" }, message_count: 42, thread_count: 30, warnings: ["42 messages carry this label"] } } });
  assert.equal(remove.heading, "Delete Gmail label \"Old\"");
  assert.equal(remove.labelFacts, "On 42 messages in 30 threads");
  const create = V.gmailSettingsView({ provider: "gmail", operation: "gmail.create_label", payload: { name: "pdw-test", color: { background_color: "#16a766", text_color: "#ffffff" } },
    preview: { gmail_label: { kind: "create", name: "pdw-test", warnings: [] } } });
  assert.equal(create.heading, "New Gmail label \"pdw-test\"");
  assert.deepEqual(create.color, { background: "#16a766", text: "#ffffff" });
});

test("policyBadge names a dry run's would-approve and why a policy did not cover a request", () => {
  assert.equal(V.policyBadge({}), null);
  assert.equal(V.policyBadge({ policy: {} }), null);
  const would = V.policyBadge({ policy: { decision: "would_approve", label: "Would auto-approve (policy heating-winter v1, dry run)", reasons: ["inside policy heating-winter v1"], policy_id: "heating-winter", mode: "dry_run" } });
  assert.equal(would.tone, "info");
  assert.match(would.label, /Would auto-approve/);
  assert.equal(would.policyId, "heating-winter");
  const review = V.policyBadge({ policy: { decision: "review", reasons: ["heat_setpoint 74 is above this policy's 72"] } });
  assert.equal(review.tone, "muted");
  assert.deepEqual(review.reasons, ["heat_setpoint 74 is above this policy's 72"]);
  // The decision is shown as a badge, not again as raw context.
  assert.equal("policy" in V.splitRequestContext({ policy: { decision: "review" }, note: "x" }).leftover, false);
});

test("requestSchedule reads a scheduled request's runs-at and deadline", () => {
  assert.deepEqual(V.requestSchedule({ not_before: "2026-12-04T12:30:00Z", not_after: "2026-12-04T14:30:00Z" }), { runsAt: "2026-12-04T12:30:00Z", deadline: "2026-12-04T14:30:00Z" });
  assert.deepEqual(V.requestSchedule({ not_before: null }), { runsAt: "", deadline: "" });
});

test("mutationSchedule shows each step its own runs-at, deadline and precondition", () => {
  const step = V.mutationSchedule({ not_before: null, not_after: "2026-12-04T14:30:00Z", precondition: { kind: "not_home", within_minutes: 120 } });
  assert.equal(step.runsAt, "");
  assert.equal(step.deadline, "2026-12-04T14:30:00Z");
  assert.match(step.precondition, /at home .*120 minutes/);
  assert.deepEqual(V.mutationSchedule({}), { runsAt: "", deadline: "", precondition: "" });
});

test("policyChangeView shows PDW's verdict and the diff a reviewer approves", () => {
  assert.equal(V.policyChangeView({ operation: "gmail.send_email" }), null);
  const view = V.policyChangeView({ operation: "pdw.mutation_policy", preview: { policy_change: {
    narrowing: false, summary: "changes policy heating-winter (v1 → v2)",
    widens: ["match.heat_setpoint: a lower or removed minimum"],
    diff: [{ field: "match.heat_setpoint", before: "min 55, max 72", after: "min 50, max 72", verdict: "widens" }],
  } } });
  assert.equal(view.narrowing, false);
  assert.deepEqual(view.widens, ["match.heat_setpoint: a lower or removed minimum"]);
  assert.equal(view.diff[0].after, "min 50, max 72");
});

test("policyChangeTable lines each value up under its own header, apart from the request list's column rules", () => {
  const view = V.policyChangeView({ operation: "pdw.mutation_policy", preview: { policy_change: {
    narrowing: false,
    diff: [{ field: "match.heat_setpoint", before: "min 55, max 72", after: "min 50, max 72", verdict: "widens" }],
  } } });
  const table = V.policyChangeTable(view);
  // The request list's table class right-aligns and (on phones) hides its
  // 3rd and 4th columns, which put "After" over the verdict column.
  assert.notEqual(table.className, "rtable");
  assert.deepEqual(table.headers, ["Field", "Before", "After", "Verdict"]);
  for (const row of table.rows) assert.equal(row.cells.length, table.headers.length);
  assert.deepEqual(table.rows[0].cells, ["match.heat_setpoint", "min 55, max 72", "min 50, max 72", "widens"]);
  assert.equal(table.rows[0].widens, true);
});

// Minimal HTML DOMParser for Node unit tests so sanitizeEmailEditorHTML and
// sanitizePastedHTML execute their real DOMParser + sanitizeNodeTree code path.
function withTestDOMParser(fn) {
  const VOID = new Set(["br", "hr", "img", "col", "input", "meta", "link", "base", "embed", "source"]);
  const decode = (s) => s
    .replace(/&#x([0-9a-f]+);/gi, (_, h) => String.fromCodePoint(parseInt(h, 16)))
    .replace(/&#(\d+);/g, (_, d) => String.fromCodePoint(parseInt(d, 10)))
    .replace(/&quot;/g, '"').replace(/&apos;/g, "'").replace(/&lt;/g, "<").replace(/&gt;/g, ">").replace(/&amp;/g, "&");
  const escAttr = (s) => s.replace(/&/g, "&amp;").replace(/"/g, "&quot;");
  const escText = (s) => s.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");
  class Node {
    constructor(nodeType) { this.nodeType = nodeType; this.childNodes = []; this.parentNode = null; }
    get firstChild() { return this.childNodes[0] || null; }
    get nextSibling() {
      if (!this.parentNode) return null;
      const i = this.parentNode.childNodes.indexOf(this);
      return i >= 0 ? this.parentNode.childNodes[i + 1] || null : null;
    }
    appendChild(n) {
      if (n.parentNode) n.parentNode.removeChild(n);
      n.parentNode = this; this.childNodes.push(n); return n;
    }
    insertBefore(n, ref) {
      if (n.parentNode) n.parentNode.removeChild(n);
      n.parentNode = this;
      const i = ref ? this.childNodes.indexOf(ref) : -1;
      if (i < 0) this.childNodes.push(n); else this.childNodes.splice(i, 0, n);
      return n;
    }
    removeChild(n) {
      const i = this.childNodes.indexOf(n);
      if (i >= 0) { this.childNodes.splice(i, 1); n.parentNode = null; }
      return n;
    }
  }
  class Text extends Node { constructor(data) { super(3); this.data = data; } }
  class Comment extends Node { constructor(data) { super(8); this.data = data; } }
  class Element extends Node {
    constructor(tag) { super(1); this.tagName = tag.toUpperCase(); this._attrs = new Map(); }
    get attributes() { return Array.from(this._attrs, ([name, value]) => ({ name, value })); }
    setAttribute(name, value) { this._attrs.set(name.toLowerCase(), String(value)); }
    removeAttribute(name) { this._attrs.delete(name.toLowerCase()); }
    get innerHTML() {
      return this.childNodes.map((c) => {
        if (c.nodeType === 3) return escText(c.data);
        if (c.nodeType === 8) return `<!--${c.data}-->`;
        const tag = c.tagName.toLowerCase();
        const attrs = Array.from(c._attrs, ([k, v]) => ` ${k}="${escAttr(v)}"`).join("");
        return VOID.has(tag) ? `<${tag}${attrs}>` : `<${tag}${attrs}>${c.innerHTML}</${tag}>`;
      }).join("");
    }
  }
  function parseHTML(raw) {
    const body = new Element("body");
    const stack = [body];
    let i = 0;
    while (i < raw.length) {
      const lt = raw.indexOf("<", i);
      if (lt < 0) { stack[stack.length - 1].appendChild(new Text(decode(raw.slice(i)))); break; }
      if (lt > i) stack[stack.length - 1].appendChild(new Text(decode(raw.slice(i, lt))));
      if (raw.startsWith("<!--", lt)) {
        const end = raw.indexOf("-->", lt + 4);
        stack[stack.length - 1].appendChild(new Comment(raw.slice(lt + 4, end < 0 ? raw.length : end)));
        i = end < 0 ? raw.length : end + 3;
        continue;
      }
      let j = lt + 1, q = "";
      while (j < raw.length) {
        const ch = raw[j];
        if (q) { if (ch === q) q = ""; } else if (ch === '"' || ch === "'") q = ch; else if (ch === ">") break;
        j += 1;
      }
      if (j >= raw.length) { stack[stack.length - 1].appendChild(new Text(raw.slice(lt))); break; }
      const rawTag = raw.slice(lt + 1, j);
      i = j + 1;
      const m = /^\s*(\/)?\s*([a-zA-Z][a-zA-Z0-9:-]*)([\s\S]*)$/.exec(rawTag);
      if (!m) { stack[stack.length - 1].appendChild(new Text(`<${rawTag}>`)); continue; }
      const closing = Boolean(m[1]), tag = m[2].toLowerCase(), rest = m[3] || "";
      if (closing) {
        for (let k = stack.length - 1; k > 0; k--) {
          if (stack[k].tagName.toLowerCase() === tag) { stack.length = k; break; }
        }
        continue;
      }
      const el = new Element(tag);
      const attrRe = /([a-zA-Z_:][a-zA-Z0-9_.:-]*)(?:\s*=\s*(?:"([^"]*)"|'([^']*)'|([^\s"'=<>`/]+)))?/g;
      let am;
      while ((am = attrRe.exec(rest)) !== null) el.setAttribute(am[1], decode(am[2] ?? am[3] ?? am[4] ?? ""));
      stack[stack.length - 1].appendChild(el);
      const selfClose = /\/\s*$/.test(rest) || VOID.has(tag);
      if (!selfClose && raw.toLowerCase().indexOf(`</${tag}`, i) >= 0) stack.push(el);
    }
    return { body };
  }
  const prev = globalThis.DOMParser;
  globalThis.DOMParser = class { parseFromString(raw) { return parseHTML(raw); } };
  try { return fn(); } finally { globalThis.DOMParser = prev; }
}

test("sanitizeEmailEditorHTML strips executable markup via DOMParser while preserving entities, http images, and visible on...= text", () => withTestDOMParser(() => {
  const dirty = '<p>Hi <strong>Alex</strong>, set once = 5 and only=yes, then onclick="x" in the docs.</p><ol><li><a href="https://example.org/x?a=1&amp;b=2">link</a></li><li><a href="javascript:alert(1)">bad</a></li></ol><script>alert(2)</script><style>body{display:none}</style><img src="http://example.org/a.png?x=1&amp;w=2" alt="A &amp; B" onerror="alert(3)"><span style="font-family:&#34;Helvetica Neue&#34;,Arial">t</span><svg/onload=alert(4)>';
  const clean = V.sanitizeEmailEditorHTML(dirty);
  assert.doesNotMatch(clean, /<script|<style|<svg|onerror|onload|javascript:|&amp;amp;/i);
  assert.match(clean, /set once = 5 and only=yes, then onclick="x" in the docs\./);
  assert.match(clean, /<strong>Alex<\/strong>/);
  assert.ok(clean.includes('href="https://example.org/x?a=1&amp;b=2"'));
  assert.ok(clean.includes('src="http://example.org/a.png?x=1&amp;w=2"'));
  assert.ok(clean.includes('alt="A &amp; B"'));
  assert.ok(clean.includes('font-family:&quot;Helvetica Neue&quot;,Arial'));
}));

test("sanitizePastedHTML removes scripts, svg, comments, and class/data attributes via DOMParser while keeping semantic tags", () => withTestDOMParser(() => {
  const pasted = '<!--StartFragment--><p class="MsoNormal" data-id="1">Hello <em>world</em> once = 7</p><img src=\'x\'onerror=\'window.__x=1\'><svg/onload=window.__x=1><script>evil()</script><ul><li class="x">One</li></ul>';
  const clean = V.sanitizePastedHTML(pasted);
  assert.doesNotMatch(clean, /StartFragment|<script|<svg|onerror|onload|MsoNormal|data-id|class=/i);
  assert.match(clean, /Hello <em>world<\/em> once = 7/);
  assert.match(clean, /<ul><li>One<\/li><\/ul>/);
}));

test("printDocumentPDFLink accepts safe print_document URLs and rejects unsafe schemes", () => {
  const mk = (op, pdf_url) => ({ operation: op, preview: { print_document: { pdf_url } } });
  assert.equal(
    V.printDocumentPDFLink(mk("printer.print_document", "https://pdw.example/mutation-review/inline/requests/r1/mutations/m1/pdf?exp=1&sig=s")),
    "https://pdw.example/mutation-review/inline/requests/r1/mutations/m1/pdf?exp=1&sig=s",
  );
  assert.equal(
    V.printDocumentPDFLink(mk("printer.print_document", "/mutation-review/inline/requests/r1/mutations/m1/pdf")),
    "/mutation-review/inline/requests/r1/mutations/m1/pdf",
  );
  assert.equal(V.printDocumentPDFLink(mk("printer.print_document", "javascript:alert(1)")), "");
  assert.equal(V.printDocumentPDFLink(mk("printer.print_document", "data:application/pdf;base64,JVBERi0=")), "");
  assert.equal(V.printDocumentPDFLink(mk("printer.print_document", "//evil.example/a.pdf")), "");
  assert.equal(V.printDocumentPDFLink(mk("gmail.send_email", "https://pdw.example/a.pdf")), "");
  assert.equal(V.printDocumentPDFLink({ operation: "printer.print_document", preview: {} }), "");
});

test("renderGeneric renders Open PDF link for valid print_document URL and omits it for unsafe URLs", async () => {
  class StubEl {
    constructor(tag) { this.tagName = tag.toUpperCase(); this.children = []; this.className = ""; this.textContent = ""; this.attrs = {}; }
    appendChild(child) { this.children.push(child); return child; }
    setAttribute(k, v) { this.attrs[k] = String(v); }
  }
  const prevDoc = globalThis.document;
  globalThis.document = {
    createElement: (tag) => new StubEl(tag),
    createTextNode: (text) => ({ nodeType: 3, textContent: String(text) }),
  };
  try {
    const { renderGeneric } = await import("../mutation_cards.js");
    const findLinks = (node, out = []) => {
      if (node.tagName === "A") out.push(node);
      for (const c of node.children || []) findLinks(c, out);
      return out;
    };

    const validURL = "https://pdw.example/mutation-review/inline/requests/r1/mutations/m1/pdf?exp=1&sig=s";
    const card = renderGeneric({
      provider: "printer",
      operation: "printer.print_document",
      account: "home-brother",
      status: "pending_review",
      title: "Print reading.pdf",
      payload: { filename: "reading.pdf" },
      preview: { print_document: { filename: "reading.pdf", pdf_url: validURL } },
    });
    const links = findLinks(card);
    assert.equal(links.length, 1);
    assert.equal(links[0].textContent, "Open PDF ↗");
    assert.equal(links[0].href, validURL);
    assert.equal(links[0].target, "_blank");
    assert.equal(links[0].rel, "noopener noreferrer");

    const unsafeCard = renderGeneric({
      provider: "printer",
      operation: "printer.print_document",
      account: "home-brother",
      status: "pending_review",
      title: "Print bad.pdf",
      payload: { filename: "bad.pdf" },
      preview: { print_document: { filename: "bad.pdf", pdf_url: "javascript:alert(1)" } },
    });
    assert.equal(findLinks(unsafeCard).length, 0);
  } finally {
    globalThis.document = prevDoc;
  }
});

test("emailHTMLDocument adds restrictive CSP and strips script tags", () => {
  const doc = V.emailHTMLDocument("<div>Hello</div><script>alert(1)</script><p>World</p>");
  assert.match(doc, /Content-Security-Policy/);
  assert.match(doc, /default-src 'none'/);
  assert.ok(!doc.includes("<script"), "script tag leaked into emailHTMLDocument");
  assert.ok(doc.includes("<div>Hello</div>") && doc.includes("<p>World</p>"));
});

// --- delegated approvals --------------------------------------------------------

import { approvalTokenBadge } from "../approval_token_link.js";

test("a request approved by a temporary token carries a badge linking to the token", () => {
  const badge = approvalTokenBadge({ id: "req-1", status: "approved", approved_by: "approval-token:qrstuvwx23456712" });
  assert.equal(badge.label, "Approved by temporary token qrstuvwx");
  assert.equal(badge.href, "/approval-tokens/qrstuvwx23456712");
  // Zach's own approval and a policy's never read as delegated.
  assert.equal(approvalTokenBadge({ approved_by: "app:web" }), null);
  assert.equal(approvalTokenBadge({ approved_by: "policy:inbox-archive" }), null);
});
