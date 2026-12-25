// The form that edits one pending change, drawn from what PDW says may change
// about it (mutation.edit, mutations/edit_specs.go): its fields, each with a
// widget and its value now. A kind whose fields use these widgets needs no code
// here. Messages are edited in the message itself (mutation_messages.js), and a
// kind with nothing to edit says why.
//
// actions, as in mutation_messages.js: saveEdit, setUnsaved, setPendingSave,
// reload and onLayoutChange.
import { h, clear, button } from "./ui.js";
import * as V from "./mutation_view.js";
import { errorText } from "./mutation_messages.js";

function labelled(node, field) {
  node.setAttribute("aria-label", field.label);
  return node;
}

// --- widgets ---
// Each takes its field and what to call when it changes, and returns:
//   node      what to show
//   read()    the value to save; throws an Error that says what is wrong
//   show(v)   puts a value in it
// The value a widget reads back before anything was touched is what the form
// compares with, so a value PDW wrote another way is not a change.

function textWidget(field, changed) {
  const input = labelled(h(field.widget === "textarea" ? "textarea" : "input"), field);
  if (field.widget === "textarea") input.rows = 4;
  input.autocomplete = "off";
  input.addEventListener("input", changed);
  return {
    node: input,
    show(value) { input.value = V.str(value); },
    read() {
      const text = input.value;
      if (field.required && !text.trim()) throw new Error(field.label + " must not be blank.");
      const length = [...text].length;
      if (field.max_length && length > field.max_length) throw new Error(field.label + " is " + length + " characters; the most is " + field.max_length + ".");
      return text;
    },
  };
}

function numberWidget(field, changed) {
  const input = labelled(h("input"), field);
  input.type = "number";
  input.inputMode = "decimal";
  const step = field.step || 1;
  input.step = step;
  if (field.min !== undefined) input.min = field.min;
  if (field.max !== undefined) input.max = field.max;
  input.addEventListener("input", changed);
  const nudge = (label, by) => {
    const node = button(label, "", () => {
      const now = input.value === "" ? NaN : Number(input.value);
      const from = Number.isFinite(now) ? now + by : (field.min !== undefined ? field.min : 0);
      const low = field.min !== undefined ? field.min : -Infinity;
      const high = field.max !== undefined ? field.max : Infinity;
      input.value = String(Math.min(high, Math.max(low, from)));
      changed();
    });
    node.setAttribute("aria-label", (by < 0 ? "Lower " : "Raise ") + field.label);
    return node;
  };
  const node = h("span", "edit-number");
  node.appendChild(nudge("−", -step));
  node.appendChild(input);
  node.appendChild(nudge("+", step));
  if (field.unit) node.appendChild(h("span", "m", field.unit));
  return {
    node,
    show(value) { input.value = value === undefined || value === null ? "" : String(value); },
    read() {
      const value = input.value.trim() === "" ? NaN : Number(input.value);
      const range = field.min !== undefined && field.max !== undefined ? " from " + field.min + " to " + field.max : "";
      if (!Number.isFinite(value) || value < field.min || value > field.max) throw new Error(field.label + ": enter a number" + range + ".");
      if (Math.abs(value / step - Math.round(value / step)) > 1e-9) throw new Error(field.label + ": enter a multiple of " + step + ".");
      return value;
    },
  };
}

function selectWidget(field, changed) {
  const select = labelled(h("select"), field);
  const add = (value, label) => {
    const option = h("option", "", label);
    option.value = value;
    select.appendChild(option);
  };
  if (field.clearable || !V.str(field.value)) add("", field.clear_label || "Not set");
  (field.options || []).forEach((option) => add(option.value, option.label));
  // A value PDW does not offer is still the one in the request.
  if (V.str(field.value) && !(field.options || []).some((option) => option.value === field.value)) add(field.value, field.value);
  select.addEventListener("change", changed);
  return { node: select, show(value) { select.value = V.str(value); }, read: () => select.value || null };
}

function checkboxWidget(field, changed) {
  const box = labelled(h("input"), field);
  box.type = "checkbox";
  box.addEventListener("change", changed);
  return { node: box, show(value) { box.checked = value === true; }, read: () => box.checked };
}

// An all-day event is stored as ending the day after its last one.
export function shiftDate(date, days) {
  const at = new Date(date + "T00:00:00Z");
  if (Number.isNaN(at.getTime())) return "";
  at.setUTCDate(at.getUTCDate() + days);
  return at.toISOString().slice(0, 10);
}

function timeZones() {
  const list = h("datalist");
  let names = [];
  try { names = Intl.supportedValuesOf("timeZone"); } catch { /* typed by hand */ }
  names.forEach((name) => { const option = h("option"); option.value = name; list.appendChild(option); });
  return list;
}

function datetimeWidget(field, changed, form) {
  const node = h("span", "edit-datetime");
  const input = (type, label) => {
    const el = h("input");
    el.type = type;
    el.setAttribute("aria-label", field.label + " " + label);
    el.addEventListener("input", changed);
    node.appendChild(el);
    return el;
  };
  const date = input("date", "date");
  const time = input("time", "time");
  const zone = input("text", "time zone");
  zone.className = "edit-zone";
  zone.autocomplete = "off";
  zone.setAttribute("placeholder", "Time zone");
  zone.setAttribute("list", form.zoneList());
  const allDay = h("label", "edit-check");
  const tick = h("input");
  tick.type = "checkbox";
  tick.setAttribute("aria-label", field.label + " all day");
  allDay.appendChild(tick);
  allDay.appendChild(h("span", "", "All day"));
  node.appendChild(allDay);

  let zoneWas = "";
  const setAllDay = (on) => { tick.checked = on; time.hidden = on; zone.hidden = on; };
  const me = { setAllDay, zone };
  form.times.push(me);
  // The two ends of an event are both all-day or both timed, and the end keeps
  // to the start's zone until it is given its own.
  tick.addEventListener("change", () => { form.times.forEach((other) => other.setAllDay(tick.checked)); changed(); });
  zone.addEventListener("change", () => {
    if (!field.end) form.times.forEach((other) => { if (other.zone.value === zoneWas) other.zone.value = zone.value; });
    zoneWas = zone.value;
    changed();
  });
  return {
    node,
    show(value) {
      const v = V.asMap(value);
      const at = V.str(v.date_time);
      setAllDay(v.all_day === true);
      date.value = v.all_day === true ? (field.end ? shiftDate(V.str(v.date), -1) : V.str(v.date)) : at.slice(0, 10);
      time.value = at.slice(11, 16);
      zone.value = zoneWas = V.str(v.time_zone);
    },
    read() {
      if (!date.value) throw new Error(field.label + ": enter a date.");
      if (tick.checked) return { date: field.end ? shiftDate(date.value, 1) : date.value };
      if (!time.value) throw new Error(field.label + ": enter a time.");
      if (!zone.value.trim()) throw new Error(field.label + ": enter a time zone.");
      return { dateTime: date.value + "T" + time.value.slice(0, 5), timeZone: zone.value.trim() };
    },
  };
}

function attendeesWidget(field, changed) {
  const node = h("div", "edit-guests");
  const list = h("ul", "edit-guest-list");
  const row = h("div", "edit-guest-add");
  const input = h("input");
  input.type = "email";
  input.autocomplete = "off";
  input.setAttribute("aria-label", "Add a guest");
  input.setAttribute("placeholder", "name@example.com");
  let guests = [];
  const paint = () => {
    clear(list);
    guests.forEach((guest, index) => {
      const item = h("li");
      item.appendChild(h("span", "", (guest.displayName ? guest.displayName + " · " : "") + guest.email + (guest.optional ? " (optional)" : "")));
      const drop = button("Remove", "subtle", () => { guests.splice(index, 1); paint(); changed(); });
      drop.setAttribute("aria-label", "Remove " + guest.email);
      item.appendChild(drop);
      list.appendChild(item);
    });
    if (!guests.length) list.appendChild(h("li", "m", "No guests"));
  };
  // Takes over what is typed in the box, one address or several.
  const typed = () => {
    const added = input.value.split(/[\s,;]+/).filter(Boolean);
    const bad = added.find((email) => !/^[^@\s]+@[^@\s]+$/.test(email));
    if (bad) throw new Error("Not an email address: " + bad);
    return added.filter((email, i) => added.indexOf(email) === i && !guests.some((guest) => guest.email.toLowerCase() === email.toLowerCase())).map((email) => ({ email }));
  };
  const add = () => {
    try { guests = guests.concat(typed()); } catch { changed(); return; } // the form says what is wrong
    input.value = "";
    paint();
    changed();
  };
  input.addEventListener("input", changed);
  input.addEventListener("keydown", (event) => { if (event.key === "Enter") { event.preventDefault(); add(); } });
  row.appendChild(input);
  row.appendChild(button("Add", "", add));
  node.appendChild(list);
  node.appendChild(row);
  return {
    node,
    show(value) {
      guests = V.mapSlice(value).map((raw) => {
        const guest = { email: V.str(raw.email) };
        if (V.str(raw.displayName)) guest.displayName = V.str(raw.displayName);
        if (raw.optional === true) guest.optional = true;
        return guest;
      });
      input.value = "";
      paint();
    },
    read: () => guests.concat(typed()),
  };
}

const WIDGETS = {
  text: textWidget, textarea: textWidget, number: numberWidget, select: selectWidget,
  checkbox: checkboxWidget, datetime: datetimeWidget, attendees: attendeesWidget,
};

// One field: its widget, the tick that takes the field out of the change, and
// what is wrong with it.
function fieldRow(field, changed, form) {
  const make = WIDGETS[field.widget];
  if (!make) throw new Error("no editor for a " + field.widget + " field");
  const row = h("div", "edit-field");
  row.appendChild(h("span", "lab", field.label));
  const cell = h("div", "edit-cell");
  const widget = make(field, changed, form);
  cell.appendChild(widget.node);
  let out = null; // ticked: the field is left out
  const showOut = () => { widget.node.hidden = !!(out && out.checked); };
  if (field.clearable && field.clear_label && field.widget !== "select") {
    const label = h("label", "edit-check");
    out = h("input");
    out.type = "checkbox";
    out.setAttribute("aria-label", field.label + ": " + field.clear_label);
    out.addEventListener("change", () => { showOut(); changed(); });
    label.appendChild(out);
    label.appendChild(h("span", "", field.clear_label));
    cell.appendChild(label);
    if (make === textWidget && !field.required) cell.appendChild(h("div", "note", "Leave it blank to clear it."));
  }
  if (field.warning) cell.appendChild(h("div", "note edit-warning", field.warning));
  const problem = h("div", "bad");
  problem.setAttribute("role", "alert");
  problem.hidden = true;
  cell.appendChild(problem);
  row.appendChild(cell);
  const missing = field.value === undefined || field.value === null;
  const read = () => (out && out.checked ? null : widget.read());
  const revert = () => {
    widget.show(field.value);
    if (out) out.checked = missing;
    showOut();
  };
  revert();
  // A field stored in a way that would be refused now is not a change until it is touched.
  const now = () => { try { return JSON.stringify(read()); } catch (err) { return "!" + err.message; } };
  const before = now();
  return {
    field, row, read, revert,
    isChanged: () => now() !== before,
    say(message) { problem.textContent = message || ""; problem.hidden = !message; },
  };
}

let zoneLists = 0;

// The editor of one pending change, or null when it has none here.
export function renderEditor(request, mutation, actions = {}) {
  const edit = V.asMap(mutation.edit);
  const fields = V.mapSlice(edit.fields);
  if (!actions.saveEdit || edit.composer || !fields.length) return null;
  const node = h("section", "edit-block");
  const form = h("form", "edit-form");
  form.hidden = true;
  form.noValidate = true; // the form says what is wrong itself
  const layout = () => { if (actions.onLayoutChange) actions.onLayoutChange(); };

  let dirty = false;
  const problem = h("div", "bad");
  problem.setAttribute("role", "alert");
  const revertBtn = button("Revert", "subtle", () => {
    rows.forEach((row) => { row.revert(); row.say(""); });
    problem.textContent = "";
    changed();
  });
  const closeBtn = button("Close", "subtle", () => open(false));
  const changed = () => {
    dirty = rows.some((row) => row.isChanged());
    revertBtn.hidden = !dirty;
    closeBtn.hidden = dirty; // what is typed stays in sight
    if (actions.setUnsaved) actions.setUnsaved(mutation.id + "/", dirty);
    if (actions.setPendingSave) actions.setPendingSave(mutation.id, dirty ? () => save({ reload: false }) : null);
    layout();
  };
  let list = null;
  const shared = {
    times: [],
    zoneList() {
      if (!list) { list = timeZones(); list.id = "edit-zones-" + (zoneLists += 1); form.appendChild(list); }
      return list.id;
    },
  };
  const rows = fields.map((field) => fieldRow(field, () => changed(), shared));
  rows.forEach((row) => form.appendChild(row.row));

  function refuse(errors, message) {
    let shown = false;
    rows.forEach((row) => { const text = errors[row.field.path]; row.say(text); shown = shown || !!text; });
    problem.textContent = shown ? "" : message;
    open(true);
  }

  async function save({ reload = true } = {}) {
    const values = {}, errors = {};
    for (const row of rows) {
      try { if (row.isChanged()) values[row.field.path] = row.read(); } catch (err) { errors[row.field.path] = err.message; }
    }
    const wrong = Object.values(errors);
    refuse(errors, "");
    if (wrong.length) throw new Error(wrong[0]);
    if (!Object.keys(values).length) { problem.textContent = "Nothing has changed."; layout(); return null; }
    try {
      const saved = await actions.saveEdit(request.id, mutation.id, values);
      dirty = false;
      if (actions.setUnsaved) actions.setUnsaved(mutation.id + "/", false);
      if (actions.setPendingSave) actions.setPendingSave(mutation.id, null);
      if (reload && actions.reload) actions.reload(saved);
      return saved;
    } catch (err) {
      refuse(V.asMap(V.asMap(err.body).field_errors), errorText(err));
      throw err;
    }
  }

  const fixed = V.mapSlice(edit.fixed);
  if (fixed.length) {
    const more = h("details", "edit-fixed");
    more.appendChild(h("summary", "", "What cannot be edited"));
    const ul = h("ul");
    fixed.forEach((item) => ul.appendChild(h("li", "", V.humanFieldName(V.str(item.path).split(".").pop().replace(/_/g, " ")) + ": " + V.str(item.reason) + ".")));
    more.appendChild(ul);
    more.addEventListener("toggle", layout);
    form.appendChild(more);
  }
  form.appendChild(problem);
  const buttons = h("div", "cactions");
  const saveBtn = h("button", "primary", "Save changes");
  saveBtn.type = "submit";
  buttons.appendChild(saveBtn);
  buttons.appendChild(revertBtn);
  buttons.appendChild(closeBtn);
  form.appendChild(buttons);
  form.addEventListener("submit", (event) => {
    event.preventDefault();
    save().catch(() => { /* shown beside the field */ });
  });

  const openBtn = button("Edit this change", "edit-open", () => open(true));
  function open(on) {
    form.hidden = !on;
    openBtn.hidden = on;
    layout();
  }
  revertBtn.hidden = true;
  node.appendChild(openBtn);
  node.appendChild(form);
  return node;
}

// Why a pending change has no editor, said on its card.
export function renderEditNote(mutation) {
  const reason = V.str(V.asMap(mutation && mutation.edit).nothing);
  return reason ? h("p", "note edit-note", reason) : null;
}
