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
  insertBefore(child, before) {
    const at = this.children.indexOf(before);
    child.parentNode = this;
    this.children.splice(at < 0 ? this.children.length : at, 0, child);
    return child;
  }
  get nextSibling() { return (this.parentNode && this.parentNode.children[this.parentNode.children.indexOf(this) + 1]) || null; }
  replaceChild(fresh, old) { this.children[this.children.indexOf(old)] = fresh; fresh.parentNode = this; old.parentNode = null; return old; }
  setAttribute(k, v) { this.attributes[k] = String(v); }
  getAttribute(k) { return k in this.attributes ? this.attributes[k] : null; }
  addEventListener(type, fn) { (this.listeners[type] ||= []).push(fn); }
  click() { for (const fn of this.listeners.click || []) fn({ type: "click", target: this }); }
  getBoundingClientRect() { return { width: 400, height: 80 + 18 * countNodes(this) }; }
  get scrollWidth() { return 400; }
  get scrollHeight() { return this.getBoundingClientRect().height; }
}

function countNodes(el) { return el.children.reduce((n, c) => n + 1 + countNodes(c), 0); }

// Minimal HTML DOMParser for the Node mock host so the inline review frame runs
// mutation_view.js's real DOMParser + sanitizeNodeTree allow-list sanitizer.
const VOID_TAGS = new Set(["br", "hr", "img", "col", "input", "meta", "link", "base", "embed", "source"]);
const decodeEntities = (s) => s
  .replace(/&#x([0-9a-f]+);/gi, (_, h) => String.fromCodePoint(parseInt(h, 16)))
  .replace(/&#(\d+);/g, (_, d) => String.fromCodePoint(parseInt(d, 10)))
  .replace(/&quot;/g, '"').replace(/&apos;/g, "'").replace(/&lt;/g, "<").replace(/&gt;/g, ">").replace(/&amp;/g, "&");
const escapeAttr = (s) => s.replace(/&/g, "&amp;").replace(/"/g, "&quot;");
const escapeText = (s) => s.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");

class ParsedNode {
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
class ParsedText extends ParsedNode { constructor(data) { super(3); this.data = data; } }
class ParsedComment extends ParsedNode { constructor(data) { super(8); this.data = data; } }
class ParsedElement extends ParsedNode {
  constructor(tag) { super(1); this.tagName = tag.toUpperCase(); this._attrs = new Map(); }
  get attributes() { return Array.from(this._attrs, ([name, value]) => ({ name, value })); }
  setAttribute(name, value) { this._attrs.set(name.toLowerCase(), String(value)); }
  removeAttribute(name) { this._attrs.delete(name.toLowerCase()); }
  get innerHTML() {
    return this.childNodes.map((c) => {
      if (c.nodeType === 3) return escapeText(c.data);
      if (c.nodeType === 8) return `<!--${c.data}-->`;
      const tag = c.tagName.toLowerCase();
      const attrs = Array.from(c._attrs, ([k, v]) => ` ${k}="${escapeAttr(v)}"`).join("");
      return VOID_TAGS.has(tag) ? `<${tag}${attrs}>` : `<${tag}${attrs}>${c.innerHTML}</${tag}>`;
    }).join("");
  }
}

class MockDOMParser {
  parseFromString(raw) {
    const body = new ParsedElement("body");
    const stack = [body];
    let i = 0;
    while (i < raw.length) {
      const lt = raw.indexOf("<", i);
      if (lt < 0) { stack[stack.length - 1].appendChild(new ParsedText(decodeEntities(raw.slice(i)))); break; }
      if (lt > i) stack[stack.length - 1].appendChild(new ParsedText(decodeEntities(raw.slice(i, lt))));
      if (raw.startsWith("<!--", lt)) {
        const end = raw.indexOf("-->", lt + 4);
        stack[stack.length - 1].appendChild(new ParsedComment(raw.slice(lt + 4, end < 0 ? raw.length : end)));
        i = end < 0 ? raw.length : end + 3;
        continue;
      }
      let j = lt + 1, q = "";
      while (j < raw.length) {
        const ch = raw[j];
        if (q) { if (ch === q) q = ""; } else if (ch === '"' || ch === "'") q = ch; else if (ch === ">") break;
        j += 1;
      }
      if (j >= raw.length) { stack[stack.length - 1].appendChild(new ParsedText(raw.slice(lt))); break; }
      const rawTag = raw.slice(lt + 1, j);
      i = j + 1;
      const m = /^\s*(\/)?\s*([a-zA-Z][a-zA-Z0-9:-]*)([\s\S]*)$/.exec(rawTag);
      if (!m) { stack[stack.length - 1].appendChild(new ParsedText(`<${rawTag}>`)); continue; }
      const closing = Boolean(m[1]), tag = m[2].toLowerCase(), rest = m[3] || "";
      if (closing) {
        for (let k = stack.length - 1; k > 0; k--) {
          if (stack[k].tagName.toLowerCase() === tag) { stack.length = k; break; }
        }
        continue;
      }
      const el = new ParsedElement(tag);
      const attrRe = /([a-zA-Z_:][a-zA-Z0-9_.:-]*)(?:\s*=\s*(?:"([^"]*)"|'([^']*)'|([^\s"'=<>`/]+)))?/g;
      let am;
      while ((am = attrRe.exec(rest)) !== null) el.setAttribute(am[1], decodeEntities(am[2] ?? am[3] ?? am[4] ?? ""));
      stack[stack.length - 1].appendChild(el);
      const selfClose = /\/\s*$/.test(rest) || VOID_TAGS.has(tag);
      if (!selfClose && raw.toLowerCase().indexOf(`</${tag}`, i) >= 0) stack.push(el);
    }
    return { body };
  }
}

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
    DOMParser: MockDOMParser,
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
