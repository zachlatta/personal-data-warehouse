// The form of one pending change, on a document small enough to read.
import test from "node:test";
import assert from "node:assert/strict";

class Node {
  constructor(tag = "", text = "") {
    this.tagName = tag.toUpperCase(); this.childNodes = []; this.own = text; this.attrs = {}; this.handlers = {};
    this.className = ""; this.style = {}; this.dataset = {}; this.hidden = false; this.value = ""; this.checked = false;
  }
  get firstChild() { return this.childNodes[0] || null; }
  get textContent() { return this.own + this.childNodes.map((node) => node.textContent).join(""); }
  set textContent(value) { this.childNodes = []; this.own = String(value); }
  appendChild(node) { this.childNodes.push(node); return node; }
  removeChild(node) { this.childNodes = this.childNodes.filter((child) => child !== node); return node; }
  replaceChildren(...nodes) { this.childNodes = nodes; }
  setAttribute(name, value) { this.attrs[name] = String(value); }
  addEventListener(name, handler) { this.handlers[name] = handler; }
  all(match) { return this.childNodes.flatMap((node) => [...(match(node) ? [node] : []), ...node.all(match)]); }
}
globalThis.document = { createElement: (tag) => new Node(tag), createDocumentFragment: () => new Node("fragment"), createTextNode: (text) => new Node("", String(text)) };
const { renderEditor, shiftDate } = await import("../mutation_editor.js");
const { renderEditorOpener, renderEditNote } = await import("../mutation_cards.js");

const request = { id: "req-1" };

// A form over fields, with what it asked its host for.
function open(fields, saveEdit) {
  const saves = [], calls = { unsaved: false, pending: null, reloads: 0 };
  const node = new Node("section"), opener = new Node("button");
  node.appendChild(renderEditor(request, { id: "m1", edit: { fields } }, {
    saveEdit: saveEdit || (async (requestId, mutationId, values) => { saves.push(values); return {}; }),
    setUnsaved: (key, dirty) => { assert.equal(key, "m1/"); calls.unsaved = dirty; },
    setPendingSave: (id, save) => { calls.pending = save; },
    reload: () => { calls.reloads += 1; },
  }, opener));
  const at = (label) => node.all((n) => n.attrs["aria-label"] === label)[0];
  return {
    node, saves, calls, at,
    type(label, value) { const input = at(label); input.value = value; (input.handlers.input || input.handlers.change)(); },
    tick(label, on = true) { const box = at(label); box.checked = on; box.handlers.change(); },
    press(label) { node.all((n) => n.tagName === "BUTTON" && n.textContent === label)[0].handlers.click(); },
    async submit() { node.all((n) => n.tagName === "FORM")[0].handlers.submit({ preventDefault() {} }); await new Promise((done) => setTimeout(done)); },
    alerts: () => node.all((n) => n.attrs.role === "alert" && !n.hidden).map((n) => n.textContent).join(""),
  };
}

const title = { path: "event.summary", label: "Title", widget: "text", value: "Lunch", required: true, max_length: 10 };
const place = { path: "event.location", label: "Location", widget: "text", value: "Room 1", clearable: true, clear_label: "Leave it out" };
const starts = { path: "event.start", label: "Starts", widget: "datetime", value: { date_time: "2027-01-05T12:00:00", time_zone: "America/New_York" } };
const ends = { path: "event.end", label: "Ends", widget: "datetime", end: true, value: { date_time: "2027-01-05T13:00:00", time_zone: "America/New_York" } };

test("only what changed is sent, and a value put back is no change", async () => {
  const form = open([title, place]);
  form.type("Title", "Dinner");
  assert.equal(form.calls.unsaved, true);
  form.type("Title", "Lunch");
  assert.equal(form.calls.unsaved, false);
  assert.equal(form.calls.pending, null);
  await form.submit();
  assert.deepEqual(form.saves, []);
  assert.match(form.alerts(), /Nothing has changed/);
  form.type("Title", "Dinner");
  await form.submit();
  assert.deepEqual(form.saves, [{ "event.summary": "Dinner" }]);
  assert.equal(form.calls.reloads, 1);
});

test("a field can be left out of the change, or cleared", async () => {
  const form = open([title, place]);
  form.tick("Location: Leave it out");
  await form.calls.pending();
  form.tick("Location: Leave it out", false);
  form.type("Location", "");
  await form.calls.pending();
  assert.deepEqual(form.saves, [{ "event.location": null }, { "event.location": "" }]);
  assert.equal(form.calls.reloads, 0, "Save & Approve reloads once, itself");
});

test("an all-day event ends the day after its last one", async () => {
  assert.equal(shiftDate("2027-02-28", 1), "2027-03-01");
  assert.equal(shiftDate("not a date", 1), "");
  const form = open([starts, ends]);
  form.tick("Starts all day");
  assert.equal(form.at("Ends all day").checked, true);
  await form.submit();
  assert.deepEqual(form.saves, [{ "event.start": { date: "2027-01-05" }, "event.end": { date: "2027-01-06" } }]);
  const stored = open([{ ...starts, value: { all_day: true, date: "2027-01-05" } }, { ...ends, value: { all_day: true, date: "2027-01-07" } }]);
  assert.equal(stored.at("Ends date").value, "2027-01-06");
  stored.type("Ends date", "2027-01-07");
  await stored.submit();
  assert.deepEqual(stored.saves, [{ "event.end": { date: "2027-01-08" } }]);
});

test("an event's end keeps to the start's zone until it has its own", () => {
  const form = open([starts, ends]);
  const zone = (label, value) => { const input = form.at(label + " time zone"); input.value = value; input.handlers.change(); };
  zone("Starts", "Europe/Paris");
  assert.equal(form.at("Ends time zone").value, "Europe/Paris");
  zone("Ends", "Asia/Tokyo");
  zone("Starts", "Europe/London");
  assert.equal(form.at("Starts time zone").value, "Europe/London");
  assert.equal(form.at("Ends time zone").value, "Asia/Tokyo");
});

test("a wrong value is refused beside its field and not sent, by either save", async () => {
  const copies = { path: "copies", label: "Copies", widget: "number", value: 1, min: 1, max: 20, step: 1 };
  const form = open([title, copies]);
  for (const [label, value, says] of [["Title", " ", /must not be blank/], ["Title", "Far too long", /12 characters; the most is 10/], ["Copies", "21", /from 1 to 20/], ["Copies", "1.5", /multiple of 1/], ["Copies", "", /enter a number/]]) {
    form.type(label, value);
    await form.submit();
    assert.match(form.alerts(), says);
    await assert.rejects(form.calls.pending(), says);
    form.press("Revert");
    assert.equal(form.alerts(), "");
  }
  assert.deepEqual(form.saves, []);
});

test("what PDW refuses is said beside the field, and the typed value stays", async () => {
  const refused = Object.assign(new Error("invalid"), { body: { field_errors: { "event.summary": "Pick another title." } } });
  const form = open([title], async () => { throw refused; });
  form.type("Title", "Dinner");
  await form.submit();
  assert.match(form.alerts(), /Pick another title/);
  assert.equal(form.at("Title").value, "Dinner");
  assert.equal(form.calls.unsaved, true);
});

test("guests are added and removed, and one still in the box is not lost", async () => {
  const form = open([{ path: "event.attendees", label: "Guests", widget: "attendees", value: [{ email: "alex@example.com", displayName: "Alex Rivera", optional: true }, { email: "jordan@example.com" }] }]);
  form.at("Remove jordan@example.com").handlers.click();
  form.type("Add a guest", "sam@example.com, ALEX@example.com");
  await form.submit();
  assert.deepEqual(form.saves, [{ "event.attendees": [{ email: "alex@example.com", displayName: "Alex Rivera", optional: true }, { email: "sam@example.com" }] }]);
  form.type("Add a guest", "not an address");
  await form.submit();
  assert.match(form.alerts(), /Not an email address: not/);
});

test("the names in a list are changed, added and taken out, and a blank one is none", async () => {
  const labels = { path: "add_labels", label: "Labels", widget: "rows", add: true, value: ["Receipts", "Travel"] };
  const form = open([labels]);
  form.at("Add to Labels").handlers.click();
  assert.equal(form.calls.unsaved, false, "a blank row is no change");
  form.type("Labels 1", " Bills ");
  form.at("Remove Labels 2").handlers.click();
  await form.submit();
  assert.deepEqual(form.saves, [{ add_labels: ["Bills"] }]);
  form.press("Revert");
  assert.equal(form.at("Labels 2").value, "Travel");
  assert.equal(form.calls.unsaved, false);
});

test("a row keeps what its columns do not show, and what is fixed cannot be typed in", async () => {
  const role = { key: "role", label: "Access", widget: "select", options: [{ value: "reader", label: "Can view" }, { value: "writer", label: "Can edit" }] };
  const people = { path: "initial_permissions", label: "Shared with", widget: "rows", columns: [{ key: "email_address", label: "Email", widget: "fixed" }, role, { key: "send_notification_email", label: "Email them", widget: "checkbox" }],
    value: [{ permission_type: "user", email_address: "alex@example.com", role: "writer", send_notification_email: true }, { permission_type: "user", email_address: "sam@example.com", role: "reader", send_notification_email: false }] };
  const form = open([people]);
  assert.match(form.node.textContent, /alex@example\.com/);
  assert.equal(form.at("Shared with 1 Email"), undefined);
  assert.equal(form.at("Add to Shared with"), undefined);
  form.type("Shared with 1 Access", "reader");
  form.tick("Shared with 1 Email them", false);
  form.at("Remove Shared with 2").handlers.click();
  await form.submit();
  assert.deepEqual(form.saves, [{ initial_permissions: [{ permission_type: "user", email_address: "alex@example.com", role: "reader", send_notification_email: false }] }]);
});

test("a cleared column is left out, and so is a row with nothing in it", async () => {
  const emails = { path: "emails", label: "Emails", widget: "rows", add: true, columns: [{ key: "value", label: "Email", widget: "text" }, { key: "type", label: "Label", widget: "text" }], value: [{ value: "alex@example.com", type: "home", metadata: { primary: true } }, { value: "old@example.com" }] };
  const form = open([emails]);
  form.type("Emails 1 Label", "");
  form.type("Emails 2 Email", "");
  await form.submit();
  assert.deepEqual(form.saves, [{ emails: [{ value: "alex@example.com", metadata: { primary: true } }] }]);
});

test("a tick is yes or no, and a label's colors are chosen together", async () => {
  const star = { path: "action.star", label: "Star", widget: "checkbox", value: false };
  const color = { path: "color", label: "Color", widget: "color", clearable: true, clear_label: "Gmail's default", options: [{ value: "#000000" }, { value: "#ffffff" }] };
  const form = open([star, color]);
  form.tick("Star");
  form.tick("Color: Gmail's default", false);
  form.at("Background #000000").handlers.click();
  await form.submit();
  assert.match(form.alerts(), /choose a background and a text color/);
  form.at("Text #ffffff").handlers.click();
  assert.equal(form.at("Text #ffffff").attrs["aria-pressed"], "true");
  await form.submit();
  assert.deepEqual(form.saves, [{ "action.star": true, color: { background_color: "#000000", text_color: "#ffffff" } }]);
});

test("a change with no form has none, and says why", () => {
  assert.equal(renderEditorOpener(request, { id: "m1", edit: { nothing: "Nothing to edit: example." } }, { saveEdit() {} }), null);
  assert.equal(renderEditorOpener(request, { id: "m1", edit: { fields: [title] } }, {}), null);
  assert.equal(renderEditNote({ edit: { nothing: "Nothing to edit: example." } }).textContent, "Nothing to edit: example.");
  assert.equal(renderEditNote({}), null);
});

test("the form's code is asked for once, when it is opened, and closing keeps the form", async () => {
  let asked = 0, arrive;
  const node = renderEditorOpener(request, { id: "m1", edit: { fields: [title] } }, { saveEdit() {}, loadEditor: () => { asked += 1; return new Promise((done) => { arrive = done; }); } });
  const opener = node.childNodes[0], form = () => node.all((n) => n.tagName === "FORM");
  assert.equal(asked, 0);
  const opened = opener._open();
  opener.handlers.click();
  assert.equal(asked, 1);
  assert.equal(opener.textContent, "Opening the form…");
  arrive({ renderEditor });
  await opened;
  assert.equal(opener.hidden, true);
  form()[0].all((n) => n.textContent === "Close" && n.tagName === "BUTTON")[0].handlers.click();
  assert.deepEqual([opener.hidden, form()[0].hidden, opener.textContent], [false, true, "Edit this change"]);
  opener.handlers.click();
  assert.deepEqual([asked, form().length, form()[0].hidden], [1, 1, false]);
});

test("a form that cannot be loaded says so, and can be asked for again", async () => {
  const error = console.error;
  console.error = () => {};
  let broken = true;
  const node = renderEditorOpener(request, { id: "m1", edit: { fields: [title] } }, { saveEdit() {}, loadEditor: async () => { if (broken) throw new Error("offline"); return { renderEditor }; } });
  const [opener, problem] = node.childNodes;
  await opener._open();
  console.error = error;
  assert.match(problem.textContent, /could not be loaded/);
  assert.deepEqual([opener.hidden, opener.textContent], [false, "Edit this change"]);
  broken = false;
  await opener._open();
  assert.equal(problem.textContent, "");
  assert.equal(node.all((n) => n.tagName === "FORM").length, 1);
});

test("a form that comes after the request was decided is not shown", async () => {
  const node = renderEditorOpener(request, { id: "m1", edit: { fields: [title] } }, { saveEdit() {}, loadEditor: async () => ({ renderEditor }) });
  const opened = node.childNodes[0]._open();
  node.childNodes[0].hidden = true;
  await opened;
  assert.equal(node.all((n) => n.tagName === "FORM").length, 0);
});
