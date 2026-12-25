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
  assert.match(asked[0], /omit=attachment_data%2Cthread_text%2Cthread_quotes/);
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
  assert.equal("attachments" in saved[0].message, false, "the server keeps what it has");

  const edited = mailServer("req-7");
  const second = open({ params: { id: "req-7" } });
  await second.view.ready;
  removeFirstFile(second.container);
  await find(second.container, "Save email changes").click();
  assert.deepEqual(edited.saved[0].message.attachments, [bytes["1"]]);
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

// A reply whose thread the server sent without what its messages quote.
const reply = (id, status = "pending_review") => {
  const request = mail(id);
  const mutation = request.mutations[0];
  request.status = mutation.status = status;
  mutation.email.reply_threads = [{ thread_id: "t1", subject: "Example thread", messages: [
    { message_id: "a", from_name: "Guest One", preview_text: "The first words", body_html: "<p>First body</p>" },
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
  assert.equal(byClass(container, "gquoted").length, 1, "the message that quotes says so");
  assert.match(container.textContent, /one\.txt.*two\.txt/);
  assert.ok(container.all((el) => el.tagName === "INPUT" && el.value === "guest-one@example.com").length);
  assert.ok(byClass(container, "editor").length);
});

test("a thread's message is drawn when it is opened, and what it quotes is read then", async () => {
  const asked = [];
  let quote = () => { throw new Error("example outage"); };
  globalThis.fetch = async (url) => { asked.push(url); return quote(); };
  const { container, view } = open({ params: { id: "req-9" }, ahead: Promise.resolve(reply("req-9")) });
  await view.ready;
  assert.deepEqual(frames(container), []);
  const [first, last] = container.all((el) => el.tagName === "DETAILS" && el.className === "gmsg");
  await expand(first);
  await expand(last);
  assert.equal(frames(container).length, 2);
  assert.match(frames(container)[0], /First body/);
  assert.match(frames(container)[1], /Last body/);
  assert.deepEqual(asked, []);

  const [quoted] = byClass(container, "gquoted");
  await expand(quoted);
  assert.match(asked[0], /requests\/req-9\/mutations\/m1\/thread-quote\?thread=t1&message=b/);
  assert.match(quoted.textContent, /Could not load the quoted message.*example outage/);
  quote = () => answer({ quoted_html: "<p>Older words</p>" });
  await find(quoted, "Try again").click();
  assert.match(frames(quoted)[0], /Older words/);
  assert.doesNotMatch(quoted.textContent, /Could not load/);
  await quoted.handlers.toggle();
  assert.equal(asked.length, 2, "a quote is read once");
});

test("a decided reply shows its whole body at once", async () => {
  const { container, view, buttons } = open({ params: { id: "req-10" }, ahead: Promise.resolve(reply("req-10", "rejected")) });
  await view.ready;
  assert.equal(frames(container).length, 1);
  assert.match(frames(container)[0], /Attached\./);
  assert.equal(buttons().some((label) => /Approve/.test(label)), false);
});
