// The request page drawn whole, on a document small enough to read.
import test from "node:test";
import assert from "node:assert/strict";

class Node {
  constructor(tag = "", text = "") {
    this.tagName = tag.toUpperCase(); this.childNodes = []; this.own = text;
    this.className = ""; this.style = {}; this.dataset = {}; this.attrs = {}; this.hidden = false; this.handlers = {}; this.innerHTML = "";
  }
  get children() { return this.childNodes.filter((node) => node.tagName); }
  get firstChild() { return this.childNodes[0] || null; }
  value = "";
  removeChild(node) { this.childNodes.splice(this.childNodes.indexOf(node), 1); }
  get textContent() { return this.own + this.childNodes.map((node) => node.textContent).join(""); }
  set textContent(value) { this.childNodes = []; this.own = String(value); }
  appendChild(node) {
    if (node.tagName === "FRAGMENT") { this.childNodes.push(...node.childNodes); node.childNodes = []; } else this.childNodes.push(node);
    return node;
  }
  insertBefore(node, before) { const at = this.childNodes.indexOf(before); this.childNodes.splice(at < 0 ? this.childNodes.length : at, 0, node); return node; }
  setAttribute(name, value) { this.attrs[name] = String(value); }
  addEventListener(name, handler) { this.handlers[name] = handler; }
  querySelectorAll() { return []; }
  all(match) { return this.childNodes.flatMap((node) => [...(match(node) ? [node] : []), ...node.all(match)]); }
  click() { return this.handlers.click?.(); }
}

globalThis.document = {
  createElement: (tag) => new Node(tag),
  createDocumentFragment: () => new Node("fragment"),
  createTextNode: (text) => new Node("", String(text)),
  dispatchEvent() {},
};
// Markup is not read here: an email body parses to an empty one.
globalThis.DOMParser = class { parseFromString() { return { body: new Node("body"), querySelectorAll: () => [] }; } };
globalThis.location = { search: "" };
globalThis.localStorage = { getItem: () => "example" };
const { mount } = await import("../mutations.js");
const { renderGmailMessage } = await import("../mutation_messages.js");
const { createReviewForm } = await import("../review_form.js");

// The first button under node whose label begins this way.
function find(node, label) {
  if (node.tagName === "BUTTON" && node.textContent.startsWith(label)) return node;
  for (const child of node.childNodes) { const hit = find(child, label); if (hit) return hit; }
  return null;
}

const event = {
  summary: "Example planning lunch", calendar_id: "primary",
  start: { dateTime: "2027-01-05T12:00:00Z" }, end: { dateTime: "2027-01-05T13:00:00Z" },
  attendees: [{ email: "guest-one@example.com", displayName: "Guest One" }, { email: "guest-two@example.com" }],
};
const pendingEvent = {
  id: "req-1", status: "pending_review", title: "Example event", mutation_count: 1, pending_mutation_count: 1,
  mutations: [{ id: "m1", provider: "calendar", operation: "calendar.create_event", status: "pending_review", account: "user@example.com", payload: event, preview: { event } }],
};

function open(ctx) {
  const container = new Node("div");
  const view = mount(container, { params: { id: "req-1" }, setSubtitle() {}, setControls() {}, setStats() {}, ...ctx });
  return { container, view, buttons: () => labels(container) };
}

function labels(node) {
  return node.tagName === "BUTTON" ? [node.textContent] : node.childNodes.flatMap(labels);
}

test("a request page draws the read started before its code arrived, and asks again after", async () => {
  const asked = [];
  globalThis.fetch = async (url) => { asked.push(url); return { status: 200, ok: true, text: async () => JSON.stringify({ request: pendingEvent }) }; };
  const { container, view } = open({ ahead: Promise.resolve(pendingEvent) });
  await view.ready;
  assert.deepEqual(asked, [], "the first read was already on its way");
  assert.match(container.textContent, /Example planning lunch/);
  view.update({ id: "req-1" });
  assert.equal(asked.length, 1, "a later look at the request is a new read");
});

test("a read that failed ahead of the page is reported on it", async () => {
  const failed = Promise.reject(new Error("example outage"));
  const { container, view } = open({ params: { id: "req-2" }, ahead: failed });
  await view.ready;
  assert.match(container.textContent, /example outage/);
});

test("a request that cannot be drawn in full offers no way to approve it", async () => {
  const whole = open({ params: { id: "req-1" }, ahead: Promise.resolve(pendingEvent) });
  await whole.view.ready;
  assert.deepEqual(whole.buttons(), ["Approve 1", "Deny"]);
  assert.match(whole.container.textContent, /guest-one@example\.com.*guest-two@example\.com/);

  const errors = console.error;
  console.error = () => {};
  try {
    const broken = { ...pendingEvent, id: "req-3", get context() { throw new Error("example fault"); } };
    const { container, view, buttons } = open({ params: { id: "req-3" }, ahead: Promise.resolve(broken) });
    await view.ready;
    assert.deepEqual(buttons(), []);
    assert.match(container.textContent, /could not be shown in full.*example fault/);
  } finally {
    console.error = errors;
  }
});

// A write whose answer was lost ends failed_terminal, and the error is the only
// place that says Google may have done it.
const lost = (id, provider, operation, words, rest = {}) => ({
  id, provider, operation, status: "failed_terminal", account: "user@example.com", payload: {}, preview: {},
  error: "The example " + words + ": Google's answer was lost.", ...rest,
});
const contact = { op: "create_contact", person: { names: [{ givenName: "Example" }] } };
// How often a drawn request says a mutation's error, rows that are open included.
function told(node, error) {
  node.all((el) => el.tagName === "DETAILS" && el.open).forEach((el) => el.handlers.toggle?.());
  return node.all((el) => /(^| )bad( |$)/.test(el.className) && el.textContent === error).length;
}
// Every kind of card, each in a failed request.
for (const mutation of [
  lost("send", "gmail", "gmail.send_email", "may have been sent", { email: { delivery_mode: "send", message: { to: ["guest-one@example.com"], subject: "Example" } } }),
  lost("draft", "gmail", "gmail.send_email", "may have applied", { email: { delivery_mode: "draft", message: { to: ["guest-one@example.com"], subject: "Example" } } }),
  lost("event", "google_calendar", "calendar.create_event", "may have been sent", { payload: { event }, preview: { event } }),
  lost("update", "google_calendar", "calendar.update_event", "may have been sent", { payload: { patch: { summary: "New" } }, preview: { event } }),
  lost("contact", "google_people", "contacts.batch_mutation", "may have applied", { payload: { operations: [contact] }, preview: { operations: [contact] } }),
  lost("folder", "google_drive", "google_drive.create_folder", "may have applied", { payload: { name: "Example", parent_id: "parent" } }),
  lost("delete", "google_calendar", "calendar.delete_event", "may have been sent", { preview: { event } }),
  lost("archive", "gmail", "gmail.archive_threads", "failed", { payload: { thread_ids: ["thread-1"] } }),
  lost("labels", "gmail", "gmail.modify_thread_labels", "failed", { payload: { thread_ids: ["thread-1"], add_labels: ["Example"] } }),
  lost("filter", "gmail", "gmail.create_filter", "failed"),
  lost("note", "apple_notes", "apple_notes.create_note", "failed"),
  lost("card", "apple_contacts", "apple_contacts.update_contact", "failed"),
  lost("messages-read", "apple_messages", "apple_messages.mark_read", "failed"),
  lost("text", "android_messages", "android_messages.send_message", "failed"),
  lost("slack-read", "slack", "slack.mark_conversation_read", "failed"),
  lost("slack-send", "slack", "slack.send_message", "failed"),
  lost("print", "printer", "printer.print_document", "failed", { preview: { print_document: { filename: "example.pdf" } } }),
  lost("thermostat", "resideo", "resideo.set_thermostat", "failed", { preview: { thermostat: { device_id: "example" } } }),
  lost("policy", "pdw", "pdw.mutation_policy", "failed"),
]) {
  test("a failure is told once in a chat's card: " + mutation.id, () => {
    const box = new Node("div");
    const request = { id: "lost", status: "failed", mutations: [mutation] };
    createReviewForm(box, { requestId: "lost", status: "failed", mutations: 1, pending: false, request }, { tell() {} }).render();
    assert.equal(told(box, mutation.error), 1);
  });
  test("a failure is told once on the page: " + mutation.id, async () => {
    const id = "lost-" + mutation.id;
    const request = { id, status: "failed", title: "Example", mutation_count: 1, pending_mutation_count: 0, mutations: [mutation] };
    const { container, view } = open({ params: { id }, ahead: Promise.resolve(request) });
    await view.ready;
    assert.equal(told(container, mutation.error), 1);
  });
}

test("threads that failed for one reason say it once, and each other reason too", () => {
  const box = new Node("div");
  const thread = (id, error) => ({ ...lost(id, "gmail", "gmail.archive_threads", "failed", { payload: { thread_ids: [id] } }), error });
  const request = { id: "lost", status: "failed", mutations: [thread("a", "one"), thread("b", "one"), thread("c", "two"), thread("d", "")] };
  createReviewForm(box, { requestId: "lost", status: "failed", mutations: 4, pending: false, request }, { tell() {} }).render();
  assert.deepEqual([told(box, "one"), told(box, "two"), told(box, "")], [1, 1, 0]);
});

// Draws one request on both surfaces and gives each to check.
async function onBoth(request, check) {
  const box = new Node("div");
  createReviewForm(box, { requestId: request.id, status: request.status, mutations: request.mutations.length, pending: false, request }, { tell() {} }).render();
  check(box, "chat");
  const { container, view } = open({ params: { id: request.id }, ahead: Promise.resolve({ title: "Example", mutation_count: request.mutations.length, pending_mutation_count: 0, ...request }) });
  await view.ready;
  check(container, "page");
}
const times = (node, words) => node.textContent.split(words).length - 1;
const unfold = (node) => node.all((el) => el.tagName === "DETAILS" && el.open).forEach((el) => el.handlers.toggle?.());
const slackRows = (node) => node.all((el) => el.className === "slack-review-row");

const sameKind = {
  "1password": ["onepassword", "onepassword.get_credential", {}],
  email: ["gmail", "gmail.send_email", { email: { delivery_mode: "send", message: {} } }],
  archive: ["gmail", "gmail.archive_threads", { payload: { thread_ids: ["thread-1"] } }],
  contacts: ["google_people", "contacts.batch_mutation", { payload: { operations: [contact] }, preview: { operations: [contact] } }],
  event: ["google_calendar", "calendar.create_event", { preview: { event } }],
  note: ["apple_notes", "apple_notes.create_note", {}],
  card: ["apple_contacts", "apple_contacts.update_contact", {}],
  text: ["android_messages", "android_messages.send_message", {}],
  "slack-send": ["slack", "slack.send_message", {}],
  "slack-read": ["slack", "slack.mark_conversation_read", {}],
};
for (const status of ["failed_terminal", "rejected", "withdrawn"]) {
  for (const [kind, [provider, operation, rest]] of Object.entries(sameKind)) {
    for (const count of [1, 3]) {
      test(`a reason the request gives is not said again: ${count} ${status} ${kind}`, async () => {
        const reason = "Example reason";
        const list = Array.from({ length: count }, (_, i) => ({ ...lost("m" + i, provider, operation, "", rest), status, error: reason + "\n" }));
        await onBoth({ id: ["same", status, kind, count].join("-"), status, error: reason, withdrawn_by: "agent-a", mutations: list }, (node, surface) => {
          unfold(node);
          assert.equal(times(node, reason), 1, surface);
          if (kind === "slack-read") assert.deepEqual(slackRows(node).map((row) => !!row.open), list.map(() => false), surface);
        });
      });
    }
  }
}

for (const [kind, [provider, operation, rest]] of Object.entries(sameKind)) {
  test("a change's own reason is said beside the request's: " + kind, async () => {
    const change = { ...lost("m1", provider, operation, "", rest), error: "Own reason" };
    await onBoth({ id: "differ-" + kind, status: "failed_terminal", error: "Request reason", mutations: [change] }, (node, surface) => {
      unfold(node);
      assert.deepEqual([times(node, "Own reason"), times(node, "Request reason")], [1, 1], surface);
    });
  });
}

test("of many Slack rows only the one with its own reason is open", async () => {
  const row = (id, error) => ({ ...lost(id, "slack", "slack.mark_conversation_read", ""), error });
  await onBoth({ id: "slack-own", status: "failed_terminal", error: "Request reason", mutations: [row("a", "Request reason"), row("b", "Own reason"), row("c", "")] }, (node, surface) => {
    unfold(node);
    assert.deepEqual(slackRows(node).map((el) => !!el.open), [false, true, false], surface);
    assert.deepEqual([times(node, "Own reason"), times(node, "Request reason")], [1, 1], surface);
  });
});

test("contact changes that failed for one reason say it once, and each other reason too", async () => {
  const change = (id, error) => ({ ...lost(id, ...sameKind.contacts.slice(0, 2), "", sameKind.contacts[2]), error });
  await onBoth({ id: "contacts-one", status: "failed_terminal", mutations: [change("a", "one-reason"), change("b", "one-reason")] }, (node, surface) => {
    assert.equal(times(node, "one-reason"), 1, surface);
  });
  await onBoth({ id: "contacts-many", status: "failed_terminal", error: "all-reason", mutations: [change("a", "one-reason"), change("b", "two-reason"), change("c", "all-reason")] }, (node, surface) => {
    assert.deepEqual(["one-reason", "two-reason", "all-reason"].map((words) => times(node, words)), [1, 1, 1], surface);
  });
});

test("an action whose worker never reported back reads unknown, and only Close is offered", async () => {
  const stuck = { ...lost("send", "gmail", "gmail.send_email", ""), status: "outcome_unknown", error: "" };
  const request = { id: "stuck", status: "outcome_unknown", title: "Example", mutation_count: 1, pending_mutation_count: 0, stale_claim_count: 1, mutations: [stuck] };
  const { container, view, buttons } = open({ params: { id: "stuck" }, ahead: Promise.resolve(request) });
  await view.ready;
  const pills = container.all((el) => /(^| )mpill /.test(el.className)).map((el) => el.textContent);
  assert.ok(pills.length >= 2 && pills.every((text) => text === "Outcome unknown"), pills.join());
  assert.match(container.textContent, /never reported back/);
  assert.ok(!buttons().some((label) => /^(Approve|Cancel|Undo|Mark superseded)/.test(label)));

  const asked = [];
  globalThis.confirm = () => true;
  globalThis.window = { ...globalThis.window, confirm: () => true };
  globalThis.fetch = async (url, options) => {
    asked.push([options?.method || "GET", String(url).split("?")[0]]);
    return { status: 200, ok: true, text: async () => JSON.stringify({ request: { ...request, stale_claim_count: 0 } }) };
  };
  await find(container, "Close").click();
  assert.deepEqual(asked[0], ["POST", "/api/mutations/requests/stuck/close-unknown"]);
});

const files = [
  { filename: "one.txt", content_type: "text/plain", size_bytes: 3 },
  { filename: "two.txt", content_type: "text/plain", size_bytes: 3 },
];
const bytes = { "0": { filename: "one.txt", content_type: "text/plain", data_base64: "b25l" }, "1": { filename: "two.txt", content_type: "text/plain", data_base64: "dHdv" } };
const message = { to: ["guest-one@example.com"], subject: "Example files", body_text: "Attached.", body_html: "<p>Attached.</p>", editor_html: "<p>Attached.</p>", attachments: files };
const mail = (id) => ({
  id, status: "pending_review", title: "Example email", mutation_count: 1, pending_mutation_count: 1,
  mutations: [{ id: "m1", provider: "gmail", operation: "gmail.send_email", status: "pending_review", account: "user@example.com", payload: { message }, preview: { email: message }, email: { delivery_mode: "send", message, variants: [{ ...message, id: "", selected: true }], reply_threads: [] } }],
});

// Serves one email's files by index, and keeps what an edit sent.
function mailServer(id, served = bytes) {
  const asked = [], saved = [];
  globalThis.fetch = async (url, init = {}) => {
    asked.push(url);
    if (init.method === "POST") { saved.push(JSON.parse(init.body)); return answer({ mutation: mail(id).mutations[0] }); }
    const index = /email-attachment.*index=(\d)/.exec(url);
    return answer(index ? { attachment: served[index[1]] } : { request: mail(id) });
  };
  return { asked, saved };
}
const removeFirstFile = (node) => find(node.all((el) => el.className === "attachment-row")[0], "Remove").click();
const answer = (body) => ({ status: 200, ok: true, text: async () => JSON.stringify(body) });

test("an email names its files, and reads one only when it is opened", async () => {
  const { asked } = mailServer("req-4");
  const { container, view } = open({ params: { id: "req-4" } });
  await view.ready;
  assert.match(asked[0], /omit=attachment_data%2Cthread_text%2Cthread_bodies/);
  assert.match(container.textContent, /one\.txt \(3 bytes\).*two\.txt \(3 bytes\)/);
  assert.equal(asked.length, 1);
  const kept = [];
  globalThis.URL.createObjectURL = (blob) => { kept.push(blob); return "blob:example"; };
  await find(container, "two.txt").click();
  assert.match(asked[1], /mutations\/m1\/email-attachment\?.*index=1/);
  assert.equal(await kept[0].text(), "two");
});

test("an edit sends files only when the list changed, and then with their bytes", async () => {
  const { saved } = mailServer("req-5");
  const { container, view } = open({ params: { id: "req-5" } });
  await view.ready;
  await find(container, "Save email changes").click();
  assert.equal("message.attachments" in saved[0].fields, false, "the server keeps what it has");

  const edited = mailServer("req-7");
  const second = open({ params: { id: "req-7" } });
  await second.view.ready;
  removeFirstFile(second.container);
  await find(second.container, "Save email changes").click();
  assert.deepEqual(edited.saved[0].fields["message.attachments"], [bytes["1"]]);
});

test("an edit is refused when a file it keeps is no longer the one reviewed", async () => {
  const { saved } = mailServer("req-6", { "1": { ...bytes["1"], data_base64: "b3RoZXI=" } });
  const { container, view } = open({ params: { id: "req-6" } });
  await view.ready;
  removeFirstFile(container);
  await find(container, "Save email changes").click();
  assert.equal(saved.length, 0);
  assert.match(container.textContent, /attachments changed since this page was opened/);
});

// A reply as the server sends it: the thread's closed messages are left out,
// and so is what the last one quotes.
const reply = (id, status = "pending_review") => {
  const request = mail(id);
  const mutation = request.mutations[0];
  request.status = mutation.status = status;
  mutation.email.reply_threads = [{ thread_id: "t1", subject: "Example thread", messages: [
    { message_id: "a", from_name: "Guest One", preview_text: "The first words", body_omitted: true },
    { message_id: "b", from_name: "Guest Two", preview_text: "The last words", body_html: "<p>Last body</p>", quoted_omitted: true },
  ] }];
  return request;
};
const frames = (node) => node.all((el) => el.tagName === "IFRAME").map((el) => el.srcdoc);
const byClass = (node, name) => node.all((el) => el.className === name);
async function expand(node) { node.open = true; await node.handlers.toggle(); await new Promise((done) => setTimeout(done)); }

test("a reply offers Approve together with its recipients, thread and files, and never before", async () => {
  let arrive;
  const { container, view, buttons } = open({ params: { id: "req-8" }, ahead: new Promise((done) => { arrive = done; }) });
  assert.equal(buttons().some((label) => /Approve/.test(label)), false, "nothing to decide while the request is on its way");
  arrive(reply("req-8"));
  await view.ready;
  assert.ok(buttons().includes("Approve 1"));
  assert.deepEqual(byClass(container, "gmsg-preview").map((el) => el.textContent), ["The first words", "The last words"]);
  assert.match(container.textContent, /one\.txt.*two\.txt/);
  assert.ok(container.all((el) => el.tagName === "INPUT" && el.value === "guest-one@example.com").length);
  assert.ok(byClass(container, "editor").length);
});

const messagesOf = (container) => container.all((el) => el.tagName === "DETAILS" && /^gmsg( |$)/.test(el.className));

test("a thread's message is read when it is opened, and says so when it cannot be", async () => {
  const asked = [];
  let read = () => { throw new Error("example outage"); };
  globalThis.fetch = async (url) => { asked.push(url); return read(url); };
  const { container, view } = open({ params: { id: "req-9" }, ahead: Promise.resolve(reply("req-9")) });
  await view.ready;
  const [first, last] = messagesOf(container);
  assert.deepEqual(frames(container), []);
  await expand(first);
  assert.match(asked[0], /requests\/req-9\/mutations\/m1\/thread-message\?thread=t1&message=a/);
  assert.match(first.textContent, /Could not load this message.*example outage/);
  read = () => answer({});
  await find(first, "Try again").click();
  assert.match(first.textContent, /Could not load this message/, "an answer without the message is a failure too");
  read = () => answer({ message: { body_html: "<p>First body</p>", quoted_html: "<p>Oldest words</p>" } });
  await find(first, "Try again").click();
  assert.match(frames(first)[0], /First body/);
  assert.doesNotMatch(first.textContent, /Could not load/);
  await expand(byClass(first, "gquoted")[0]);
  assert.match(frames(first)[1], /Oldest words/);
  await first.handlers.toggle();
  assert.equal(asked.length, 3, "a message is read once, with what it quotes");

  // The last message came with the request; only what it quotes did not.
  await expand(last);
  assert.match(frames(last)[0], /Last body/);
  assert.equal(asked.length, 3);
  const [quoted] = byClass(last, "gquoted");
  read = () => { throw new Error("example outage"); };
  await expand(quoted);
  assert.match(quoted.textContent, /Could not load the quoted message.*example outage/);
  read = () => answer({ message: { body_html: "<p>Last body</p>", quoted_html: "<p>Older words</p>" } });
  await find(quoted, "Try again").click();
  assert.match(asked[4], /thread-message\?thread=t1&message=b/);
  assert.match(frames(quoted)[0], /Older words/);
});

test("a plain-text message opens in full, with or without a preview, on the page and in a card", async () => {
  const body_text = "First line <b>as typed</b>\n\n" + "Example words. ".repeat(180) + "\n\nOn an example day Guest wrote:\n> The quoted ending";
  for (const compact of [false, true]) for (const preview_text of ["Example words", ""]) for (const omitted of [false, true]) {
    const message = { message_id: "a", preview_text, ...(omitted ? { body_omitted: true } : { body_text }) };
    const node = renderGmailMessage(message, false, { compact, loadMessage: async () => ({ body_text }) });
    if (compact) assert.match(node.textContent, /Show full message/);
    await expand(node);
    assert.equal(byClass(node, "gmsg-body")[0].textContent, body_text, JSON.stringify({ compact, preview_text, omitted }));
    assert.deepEqual(frames(node), []);
  }
});

test("confirming a request already on show leaves what is opened open, and a change is drawn", async () => {
  const stats = [];
  const { container, view } = open({ params: { id: "req-11" }, ahead: Promise.resolve(reply("req-11")), setStats: (text) => stats.push(text) });
  await view.ready;
  const settle = () => new Promise((done) => setTimeout(done));
  let confirm;
  globalThis.fetch = (url) => /thread-message/.test(url)
    ? Promise.resolve(answer({ message: { body_html: "<p>First body</p>" } }))
    : new Promise((done) => { confirm = (request) => done(answer({ request })); });
  view.update({ id: "req-11" });
  const [first] = messagesOf(container);
  await expand(first);
  assert.match(stats.at(-1), /refreshing/);
  confirm(reply("req-11"));
  await settle();
  assert.equal(messagesOf(container)[0], first, "the same request is not drawn again");
  assert.match(frames(first)[0], /First body/);
  assert.doesNotMatch(stats.at(-1), /refreshing/);

  view.update({ id: "req-11" });
  confirm({ ...reply("req-11"), title: "Example email, changed" });
  await settle();
  assert.match(container.textContent, /Example email, changed/);
});

test("a decided reply shows its whole body at once", async () => {
  const { container, view, buttons } = open({ params: { id: "req-10" }, ahead: Promise.resolve(reply("req-10", "rejected")) });
  await view.ready;
  assert.equal(frames(container).length, 1);
  assert.match(frames(container)[0], /Attached\./);
  assert.equal(buttons().some((label) => /Approve/.test(label)), false);
});

test("calendar deletion explains the stored copy or its absence and keeps both decisions", async () => {
  for (const [state, message] of [["found", /PDW.*stored copy.*8m ago/i], ["cancelled", /already cancelled/i],
    ["missing", /not found/i], ["unavailable", /could not load/i]]) {
    const request = structuredClone(pendingEvent);
    const m = request.mutations[0];
    const title = "<img src=x onerror=alert(1)>";
    m.operation = "calendar.delete_event";
    m.payload = { calendar_id: "primary", event_id: "sample" };
    m.preview = { event: m.payload, calendar_copy: { state, ...(state === "found" ? {
      summary: title, occurrence: true, synced_at: new Date(Date.now() - 480000).toISOString(),
      start: { dateTime: "2032-02-09T12:00", timeZone: "America/Los_Angeles" },
      attendees: [{ email: "guest@example.com", displayName: title }],
    } : {}) } };
    const { container, view, buttons } = open({ ahead: Promise.resolve(request) });
    await view.ready;
    assert.match(container.textContent, message);
    assert.deepEqual(buttons(), ["Approve 1", "Deny"]);
    if (state !== "found") continue;
    assert.ok(container.textContent.includes(title));
    assert.equal(container.all((n) => n.tagName === "IMG").length, 0);
    assert.match(container.textContent, /one occurrence/i);
    assert.match(container.textContent, /12:00 PM PST/);
    assert.match(container.textContent, /guest@example\.com/);
  }
});

for (const status of ["approved", "rejected"]) {
  test("deciding updates every waiting badge and preserves a removal when " + status, async () => {
    const request = structuredClone(pendingEvent);
    const [first] = request.mutations;
    request.mutations.push({ ...first, id: "second" }, { ...first, id: "excluded", status: "rejected", error: "removed during review" });
    const box = new Node("div");
    createReviewForm(box, { requestId: request.id, status: request.status, pending: true, request, mutations: 3 },
      { tell() {}, decide: async () => ({ status }) }).render();
    find(box, status === "approved" ? "Approve" : "Reject").click();
    find(box, "Confirm").click();
    await new Promise((resolve) => setTimeout(resolve));
    const labels = box.all((n) => n.className.startsWith("mpill ")).map((n) => n.textContent);
    const expected = status === "approved" ? "Approved" : "Rejected";
    assert.deepEqual(labels, [expected, expected, "Removed"]);
    assert.match(box.textContent, /removed during review/);
    assert.doesNotMatch(box.textContent, /Pending review|Succeeded/);
  });
}

test("deciding updates grouped badges separately from a removed thread", async () => {
  const change = { provider: "gmail", operation: "gmail.archive_threads", account: "user@example.com" };
  const request = { status: "pending_review", mutations: [
    { ...change, id: "first", status: "pending_review" },
    { ...change, id: "second", status: "rejected", error: "removed during review" },
  ] };
  const box = new Node("div");
  createReviewForm(box, { status: request.status, pending: true, request, mutations: 2 },
    { tell() {}, decide: async () => ({ status: "approved" }) }).render();
  find(box, "Approve").click();
  find(box, "Confirm").click();
  await new Promise((resolve) => setTimeout(resolve));
  assert.deepEqual(box.all((n) => n.className.startsWith("mpill ")).map((n) => n.textContent), ["Approved", "Removed"]);
});

test("screen capture deletion spells out permanent scope and preserves the evidence as text", async () => {
  const example = "<img src=x onerror=alert(1)>";
  for (const count of [0, 1, 2]) {
    const request = structuredClone(pendingEvent);
    const m = request.mutations[0];
    m.provider = "screen_timelapse";
    m.operation = "screen_timelapse.purge_moment";
    m.payload = { device: example, captured_at: "2032-02-09T08:43:16.432Z", reason: "Discard test material", ...(count === 1 ? { display_index: 3 } : {}) };
    m.preview = { screen_timelapse_purge: {
      screenshots: Array.from({ length: count }, () => ({ storage_file_id: "sample-file" })),
      same_content_frames: 5, accessibility_tree: { storage_file_id: "sample-tree" },
      descriptions: 3, agent_runs: 2, agent_claims: 1, removes_timeline: count === 2,
      effect: "Stored files are deleted.", extra: "sample-future-field",
    } };
    const { container, view } = open({ ahead: Promise.resolve(request) });
    await view.ready;
    const info = container.all((n) => n.tagName === "DL").map((n) => n.textContent).join(" ");
    for (const fact of [example, m.payload.captured_at, m.payload.reason, count === 1 ? "Display 3" : "All displays",
      count + (count === 1 ? " screenshot" : " screenshots"), "5 other", "Permanently"]) assert.ok(info.includes(fact), fact + " missing in " + info);
    assert.match(container.textContent, /Stored files are deleted/);
    assert.equal(container.all((n) => n.tagName === "IMG" || n.innerHTML.includes(example)).length, 0);
    const raw = container.all((n) => n.tagName === "DETAILS").map((n) => n.textContent).join(" ");
    assert.match(raw, /sample-future-field/);
    assert.match(raw, /sample-tree/);
    if (count) assert.match(raw, /sample-file/);
  }
});
