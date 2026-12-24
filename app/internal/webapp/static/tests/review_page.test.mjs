// The request page drawn whole, on a document small enough to read.
import test from "node:test";
import assert from "node:assert/strict";

class Node {
  constructor(tag = "", text = "") {
    this.tagName = tag.toUpperCase(); this.childNodes = []; this.own = text;
    this.className = ""; this.style = {}; this.dataset = {}; this.attrs = {}; this.hidden = false;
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
  addEventListener() {}
}

globalThis.document = {
  createElement: (tag) => new Node(tag),
  createDocumentFragment: () => new Node("fragment"),
  createTextNode: (text) => new Node("", String(text)),
  dispatchEvent() {},
};
globalThis.location = { search: "" };
globalThis.localStorage = { getItem: () => "example" };
const { mount } = await import("../mutations.js");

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
