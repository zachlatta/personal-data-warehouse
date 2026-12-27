// The form that edits one pending change, drawn from what PDW says may change
// about it (mutation.edit, mutations/edit_specs.go): its fields, each with a
// widget and its value now. A kind whose fields use these widgets needs no code
// here. Messages are edited in the message itself (mutation_messages.js).
//
// Pages read this file when a form is first opened, so nothing a request needs
// to be seen or decided may live here (renderEditorOpener, mutation_cards.js).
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
  const show = (value) => { select.value = V.str(value); };
  const read = () => select.value || null;
  if (!field.notes) {
    select.addEventListener("change", changed);
    return { node: select, show, read };
  }
  // What the option that is chosen does.
  const node = h("div", "edit-cell"), note = h("div", "note edit-warning");
  note.setAttribute("role", "status");
  node.appendChild(select);
  node.appendChild(note);
  const say = () => { note.textContent = V.str(field.notes[select.value]); };
  select.addEventListener("change", () => { say(); changed(); });
  return { node, show(value) { show(value); say(); }, read };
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
  allDay.hidden = field.timed === true;
  node.appendChild(allDay);

  let zoneWas = "";
  const setAllDay = (on) => { tick.checked = on; time.hidden = on; zone.hidden = on; };
  const me = { setAllDay, zone };
  // The two ends of an event are both all-day or both timed, and the end keeps
  // to the start's zone until it is given its own. A timed field stands alone.
  if (!field.timed) form.times.push(me);
  tick.addEventListener("change", () => { form.times.forEach((other) => other.setAllDay(tick.checked)); changed(); });
  zone.addEventListener("change", () => {
    if (!field.end && !field.timed) form.times.forEach((other) => { if (other.zone.value === zoneWas) other.zone.value = zone.value; });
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

function checkboxWidget(field, changed) {
  const input = labelled(h("input"), field);
  input.type = "checkbox";
  input.addEventListener("change", changed);
  return { node: input, show(value) { input.checked = value === true; }, read: () => input.checked };
}

// A label's two colors, from the only ones Gmail takes.
function colorWidget(field, changed) {
  const node = h("div", "edit-color");
  const sample = h("span", "label-chip", "Example");
  node.appendChild(sample);
  let color = {};
  const paint = () => {
    sample.style.background = color.background_color || "";
    sample.style.color = color.text_color || "";
    swatches.forEach(([key, value, swatch]) => swatch.setAttribute("aria-pressed", String(color[key] === value)));
  };
  const swatches = [];
  [["background_color", "Background"], ["text_color", "Text"]].forEach(([key, name]) => {
    node.appendChild(h("span", "m", name));
    const grid = h("div", "edit-swatches");
    (field.options || []).forEach(({ value }) => {
      const swatch = button("", "", () => { color = { ...color, [key]: value }; paint(); changed(); });
      swatch.setAttribute("aria-label", name + " " + value);
      swatch.style.background = value;
      swatches.push([key, value, swatch]);
      grid.appendChild(swatch);
    });
    node.appendChild(grid);
  });
  return {
    node,
    show(value) { color = { ...V.asMap(value) }; paint(); },
    read() {
      if (!color.background_color || !color.text_color) throw new Error(field.label + ": choose a background and a text color.");
      return color;
    },
  };
}

// A list, a row for each thing in it. A row's columns are drawn with the widgets
// above; what else a stored row holds goes back as it came. With no columns
// each row is one text.
function rowsWidget(field, changed) {
  const node = h("div", "edit-rows");
  const list = h("ul", "edit-row-list");
  const none = h("div", "m", "None");
  const plain = !field.columns;
  const columns = field.columns || [{ label: "", widget: "text" }];
  let rows = [], made = 0;
  const count = () => { none.hidden = rows.length > 0; };
  const add = (raw) => {
    made += 1;
    const item = h("li"), name = field.label + " " + made;
    const row = { item, raw, cells: [] };
    const fixed = columns.filter((column) => column.widget === "fixed").map((column) => V.str(raw[column.key])).filter(Boolean).join(" · ");
    if (fixed) item.appendChild(h("span", "edit-row-fixed", fixed));
    columns.forEach((column) => {
      if (column.widget === "fixed") return;
      const value = plain ? raw : raw[column.key];
      const widget = WIDGETS[column.widget]({ ...column, value, label: (name + " " + column.label).trim() }, changed);
      widget.show(value);
      const cell = h("label", "edit-row-cell");
      if (column.label) cell.appendChild(h("span", "m", column.label));
      cell.appendChild(widget.node);
      item.appendChild(cell);
      row.cells.push({ column, widget });
    });
    const drop = button("Remove", "subtle", () => { rows = rows.filter((other) => other !== row); list.removeChild(item); count(); changed(); });
    drop.setAttribute("aria-label", "Remove " + name);
    item.appendChild(drop);
    rows.push(row);
    list.appendChild(item);
    count();
    return row;
  };
  const addBlank = () => {
    const row = add(plain ? "" : {});
    const first = row.cells[0].widget.node;
    if (first.focus) first.focus();
    changed();
  };
  list.addEventListener("keydown", (event) => {
    if (event.key !== "Enter" || !field.add || event.target.tagName !== "INPUT") return;
    event.preventDefault();
    addBlank();
  });
  node.appendChild(none);
  node.appendChild(list);
  if (field.add) {
    const more = button("Add", "", addBlank);
    more.setAttribute("aria-label", "Add to " + field.label);
    node.appendChild(more);
  }
  return {
    node,
    show(value) {
      rows = []; made = 0;
      clear(list);
      (plain ? V.stringSlice(value) : V.mapSlice(value)).forEach(add);
      count();
    },
    // A row left blank is no row.
    read() {
      const read = rows.map(({ raw, cells }) => {
        if (plain) return cells[0].widget.read().trim();
        const out = { ...raw };
        cells.forEach(({ column, widget }) => {
          const value = widget.read();
          if (value === null || (typeof value === "string" && !value.trim())) delete out[column.key]; else out[column.key] = value;
        });
        return cells.some(({ column }) => out[column.key]) ? out : null;
      });
      return read.filter(Boolean);
    },
  };
}

const WIDGETS = {
  text: textWidget, textarea: textWidget, number: numberWidget, select: selectWidget,
  datetime: datetimeWidget, attendees: attendeesWidget,
  checkbox: checkboxWidget, color: colorWidget, rows: rowsWidget,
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

// The form of one pending change, open. opener is the button that brings it
// back once closed, and is hidden meanwhile.
export function renderEditor(request, mutation, actions, opener) {
  const edit = V.asMap(mutation.edit);
  const form = h("form", "edit-form");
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
  const rows = V.mapSlice(edit.fields).map((field) => fieldRow(field, () => changed(), shared));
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

  function open(on) {
    form.hidden = !on;
    opener.hidden = on;
    layout();
  }
  form._open = () => open(true);
  revertBtn.hidden = true;
  open(true);
  return form;
}
