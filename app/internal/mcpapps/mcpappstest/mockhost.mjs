// A mock MCP Apps host for tests: it mounts a view's HTML the way a host's
// sandboxed iframe would (the view's inline scripts run against a window
// whose parent is the host), records every JSON-RPC message the view posts,
// and lets a test answer requests and send notifications. The DOM is the
// small subset the views use; elements are found by id from the markup.
import vm from "node:vm";

class Element {
  constructor(tag, attrs = "") {
    this.tagName = tag.toUpperCase();
    this.children = [];
    this.parentNode = null;
    this._text = "";
    this.hidden = /\shidden(\s|>|$)/.test(attrs);
    this.disabled = /\sdisabled(\s|>|$)/.test(attrs);
    this.value = "";
    this.className = "";
    this.attributes = {};
    this.listeners = {};
    const vars = {};
    this.style = {
      setProperty: (k, v) => { vars[k] = v; },
      getPropertyValue: (k) => vars[k] || "",
      vars,
    };
  }
  get textContent() { return this._text + this.children.map((c) => c.textContent).join(""); }
  set textContent(v) { this.children = []; this._text = String(v ?? ""); }
  get firstChild() { return this.children[0] || null; }
  appendChild(child) { child.parentNode = this; this.children.push(child); return child; }
  removeChild(child) { this.children = this.children.filter((c) => c !== child); child.parentNode = null; return child; }
  setAttribute(k, v) { this.attributes[k] = String(v); }
  getAttribute(k) { return k in this.attributes ? this.attributes[k] : null; }
  addEventListener(type, fn) { (this.listeners[type] ||= []).push(fn); }
  click() { for (const fn of this.listeners.click || []) fn({ type: "click", target: this }); }
  getBoundingClientRect() { return { width: 400, height: 80 + 18 * countNodes(this) }; }
  get scrollWidth() { return 400; }
  get scrollHeight() { return this.getBoundingClientRect().height; }
}

function countNodes(el) { return el.children.reduce((n, c) => n + 1 + countNodes(c), 0); }

// options.timeScale multiplies every timer the view sets (0.01 runs a 5 s
// poll in 50 ms); options.globals adds globals (fetch, location, ...).
export function mount(html, options = {}) {
  const scale = options.timeScale ?? 1;
  const sent = [];
  const listeners = [];
  const host = { postMessage(message) { sent.push(JSON.parse(JSON.stringify(message))); } };
  const ids = new Map();
  for (const match of html.matchAll(/<([a-zA-Z0-9]+)([^>]*\sid="([^"]+)"[^>]*)>/g)) {
    ids.set(match[3], new Element(match[1], match[2]));
  }
  const root = new Element("html");
  const app = ids.get("app");
  if (app) for (const [id, el] of ids) if (id !== "app") app.appendChild(el);
  if (app) root.appendChild(app);
  const document = {
    documentElement: root,
    hidden: false,
    getElementById: (id) => ids.get(id) || null,
    createElement: (tag) => new Element(tag),
    createTextNode: (text) => { const n = new Element("#text"); n._text = String(text ?? ""); return n; },
  };
  const sandbox = {
    document,
    console,
    URL,
    Promise,
    JSON,
    Date,
    Object,
    setTimeout: (fn, ms) => setTimeout(fn, (ms || 0) * scale),
    clearTimeout,
    addEventListener(type, fn, capture) {
      if (type === "message") listeners.push({ fn, capture: !!capture });
    },
  };
  Object.assign(sandbox, options.globals || {});
  sandbox.window = sandbox;
  Object.defineProperty(sandbox, "parent", { value: host, configurable: true, writable: true });
  const context = vm.createContext(sandbox);
  for (const match of html.matchAll(/<script\b[^>]*>([\s\S]*?)<\/script>/g)) {
    vm.runInContext(match[1], context);
  }
  function deliver(data, source = host) {
    const event = { type: "message", source, data: JSON.parse(JSON.stringify(data)) };
    for (const { fn } of [...listeners.filter((l) => l.capture), ...listeners.filter((l) => !l.capture)]) fn(event);
  }
  return {
    host,
    sent,
    document,
    window: sandbox,
    context,
    deliver,
    // A message from another window, e.g. a frame the view embedded.
    deliverFrom(source, data) { deliver(data, source); },
    respond(id, result) { deliver({ jsonrpc: "2.0", id, result }); },
    notify(method, params) { deliver({ jsonrpc: "2.0", method, params }); },
    // The first message the view posted that matches, waiting for it.
    async next(predicate, label) {
      for (let i = 0; i < 200; i++) {
        const found = sent.find((m) => !m._seen && predicate(m));
        if (found) { found._seen = true; return found; }
        await new Promise((r) => setTimeout(r, 5));
      }
      throw new Error("the view never sent " + label + "; sent: " + JSON.stringify(sent));
    },
    async settle() { await new Promise((r) => setTimeout(r, 20)); },
  };
}

export function fail(message) {
  console.error(message);
  process.exit(1);
}
