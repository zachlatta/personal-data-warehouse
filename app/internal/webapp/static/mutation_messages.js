// Shared outgoing-message review, editing, and conversation-context DOM
// renderers used by both the full SPA (/mutation-review/requests/<id>) and the
// inline MCP App frame (/mutation-review/inline/requests/<id>).
//
// Callers supply surface-specific callbacks through `actions`:
//   - compact: boolean (inline frame uses tighter chrome and caps visible history)
//   - saveEdit(requestId, mutationId, fields): saves what changed, by path
//     (mutations/edit_specs.go); without it nothing can be edited
//   - openFile() (optional, for a page that may not save files): what a click on
//     an email's file does instead of downloading it
//   - listsFiles (optional): the page lists a printout's PDF beside its decision
//   - loadAttachment(requestId, mutationId, variantId, index)
//   - loadThreadMessage(requestId, mutationId, threadId, messageId)
//   - removeMutation(requestId, mutationId) (optional; full page only)
//   - reload(updatedMutation)
//   - setPendingSave(mutationId, saveFn | null)
//   - setUnsaved(key, dirty) (optional; key is "<mutation>/<variant>", so text in
//     an email version that is not the one on show counts too)
//   - onLayoutChange() (notifies the inline frame to post its updated height)
//   - openLink(url) (optional; inline frame delegates external links)
import { h, clear, button, confirmDialog, formatWhen, fmtFull } from "./ui.js";
import * as V from "./mutation_view.js";

const INLINE_RECENT_GMAIL_LIMIT = 4;
const INLINE_RECENT_CHAT_LIMIT = 5;

export function isOutgoingMessageMutation(mutation) {
  return !!mutation && (
    V.isGmailEmailMutation(mutation) ||
    V.isSlackSendMessageMutation(mutation) ||
    V.isTextMessageMutation(mutation)
  );
}

// An "unauthorized" error is handled globally (the token gate opens); showing
// it inline would only duplicate the gate.
export function errorText(err) {
  if (!err) return "";
  if (err.message === "unauthorized") return "";
  return err.message || String(err);
}

function notifyLayout(actions) {
  if (actions && typeof actions.onLayoutChange === "function") actions.onLayoutChange();
}

export function pill(status) {
  const label = (status || "unknown").replace(/_/g, " ");
  return h("span", "mpill s-" + (status || "unknown"), label.charAt(0).toUpperCase() + label.slice(1));
}

export function pre(value) {
  return h("pre", "blob", typeof value === "string" ? value : V.prettyJSON(value));
}

export function details(summaryText, cls, open, onToggle) {
  const node = h("details", cls);
  node.appendChild(h("summary", "", summaryText));
  if (open) node.open = true;
  if (onToggle) node.addEventListener("toggle", onToggle);
  return node;
}

// Draws what is inside a <details> when it first opens: a long thread's frames,
// nearly all of them closed, otherwise hold up the page.
function fillWhenOpen(node, fill, onToggle) {
  let filled = false;
  const fillOnce = () => { if (node.open && !filled) { filled = true; fill(); } };
  fillOnce();
  node.addEventListener("toggle", () => { fillOnce(); if (onToggle) onToggle(); });
}

export function dl(pairs) {
  const node = h("dl", "mdl");
  for (const [k, v] of pairs) {
    if (v === undefined || v === null || v === "") continue;
    node.appendChild(h("dt", "", k));
    node.appendChild(h("dd", "", v));
  }
  return node;
}

export function mutationHead(eyebrow, title, statusText) {
  const head = h("div", "mhead");
  const left = h("div");
  left.appendChild(h("div", "eyebrow", eyebrow));
  left.appendChild(h("h3", "", title));
  head.appendChild(left);
  head.appendChild(pill(statusText));
  return head;
}

// A sandboxed iframe over a self-contained white document: the body HTML is
// raw provider markup and must never run in the app's origin.
export function bodyFrame(html, quoted) {
  const frame = document.createElement("iframe");
  frame.className = "mail-frame" + (quoted ? " quoted" : "");
  frame.setAttribute("sandbox", "");
  frame.setAttribute("referrerpolicy", "no-referrer");
  frame.style.height = V.gmailBodyFrameHeight(html, quoted) + "px";
  frame.srcdoc = V.emailHTMLDocument(html);
  return frame;
}

// A Slack profile picture, falling back to the initial when the workspace has
// no image for that user or the CDN will not serve it.
export function slackAvatar(url, name) {
  if (!url) return h("span", "avatar", V.senderInitial(name));
  const image = document.createElement("img");
  image.className = "avatar avatar-photo";
  image.src = url;
  image.alt = name;
  image.loading = "lazy";
  image.referrerPolicy = "no-referrer";
  image.addEventListener("error", () => {
    if (typeof image.replaceWith === "function") image.replaceWith(h("span", "avatar", V.senderInitial(name)));
  });
  return image;
}

export function slackOpenLink(link, name, onOpenLink) {
  const anchor = document.createElement("a");
  anchor.className = "slack-open";
  anchor.href = link.url;
  anchor.target = "_blank";
  anchor.rel = "noopener noreferrer";
  anchor.title = "Open " + (name ? name + "'s message" : "this") + " in Slack";
  anchor.textContent = "↗";
  anchor.addEventListener("click", (event) => {
    if (event && typeof event.stopPropagation === "function") event.stopPropagation();
    if (onOpenLink && !(event && (event.metaKey || event.ctrlKey || event.shiftKey || event.altKey || (typeof event.button === "number" && event.button !== 0)))) {
      if (event && typeof event.preventDefault === "function") event.preventDefault();
      onOpenLink(link.url);
    }
  });
  return anchor;
}

// --- gmail thread & message rendering ---------------------------------------

// Puts what load answers in box, or says that it could not and offers to ask again.
async function loadInto(box, what, load, draw, onLayoutChange) {
  clear(box).appendChild(h("p", "m", "Loading…"));
  let nodes;
  try { nodes = draw(await load()); } catch (err) {
    nodes = [
      h("p", "bad", "Could not load " + what + ". " + errorText(err)),
      button("Try again", "subtle", () => loadInto(box, what, load, draw, onLayoutChange)),
    ];
  }
  clear(box);
  nodes.forEach((node) => box.appendChild(node));
  if (onLayoutChange) onLayoutChange();
}

// All that a thread's message says, as nodes. What it quotes stays folded, and
// may still be on the server.
function messageBody(message, preview, loadMessage, onLayoutChange) {
  const rawBody = V.trimStr(message.body_html);
  if (!rawBody) return [h("p", "", V.trimStr(message.body_text) || preview)];
  // email.reply_threads messages arrive with quoted_html already split off;
  // preview.threads messages carry the whole thing and are split here.
  let body = rawBody;
  let quoted = V.trimStr(message.quoted_html);
  if (!quoted && !message.quoted_omitted) ({ body, quoted } = V.splitGmailQuotedHTML(rawBody));
  const nodes = [bodyFrame(body, false)];
  if (quoted || message.quoted_omitted) {
    const node = details("Quoted message", "gquoted", false);
    const box = h("div");
    node.appendChild(box);
    const draw = (html) => {
      if (!html) throw new Error("PDW did not send it.");
      return [bodyFrame(html, true)];
    };
    fillWhenOpen(node, () => {
      if (quoted) box.appendChild(bodyFrame(quoted, true));
      else return loadInto(box, "the quoted message", async () => (await loadMessage(message)).quoted_html, draw, onLayoutChange);
    }, onLayoutChange);
    nodes.push(node);
  }
  return nodes;
}

export function renderGmailMessage(message, open, { compact = false, latest = false, onLayoutChange = null, loadMessage = null } = {}) {
  const from = V.gmailMessageSender(message);
  const to = V.stringSlice(message.to_addresses).join(", ");
  const cc = V.stringSlice(message.cc_addresses).join(", ");
  let preview = V.truncateRunes(V.trimStr(message.preview_text), compact ? 280 : 900);
  if (!preview) preview = V.truncateRunes(V.trimStr(message.snippet), compact ? 280 : 900);
  const node = h("details", "gmsg" + (compact && latest ? " gmsg-latest" : ""));
  if (open) node.open = true;
  const summary = h("summary", "gmsg-sum");
  summary.appendChild(h("span", "avatar", V.senderInitial(from)));
  const main = h("div", "gmsg-main");
  const header = h("div", "gmsg-head");
  const who = h("div");
  who.appendChild(h("strong", "", from));
  if (to && !compact) who.appendChild(h("span", "gto", "to " + to));
  if (cc && !compact) who.appendChild(h("span", "gto", "cc " + cc));
  header.appendChild(who);
  header.appendChild(h("time", "", compact ? V.formatGmailCompactTime(message.internal_date) : V.formatGmailFullTime(message.internal_date)));
  main.appendChild(header);
  if (preview) main.appendChild(h("p", "gmsg-preview", preview));
  const omitted = message.body_omitted === true;
  const hasBody = omitted || !!(V.trimStr(message.body_html) || V.trimStr(message.body_text));
  if (compact && hasBody) {
    main.appendChild(h("span", "gmsg-expand-hint", "Show full message"));
  }
  summary.appendChild(main);
  node.appendChild(summary);

  const wrap = h("div", "gmsg-body");
  if (hasBody || preview) node.appendChild(wrap);
  fillWhenOpen(node, () => {
    const draw = (whole) => {
      if (!whole) throw new Error("PDW did not send it.");
      return messageBody(whole, preview, loadMessage, onLayoutChange);
    };
    if (omitted) return loadInto(wrap, "this message", () => loadMessage(message), draw, onLayoutChange);
    draw(message).forEach((part) => wrap.appendChild(part));
  }, onLayoutChange);
  return node;
}

export function renderGmailThread(thread, { open = false, afterMessages = null, compact = false, maxRecentMessages = 0, onLayoutChange = null, loadMessage = null } = {}) {
  const t = V.gmailThreadSummary(thread);
  const flatCompact = compact && open;
  const node = flatCompact ? h("div", "gthread gthread-inline") : h("details", "gthread");
  if (!flatCompact) {
    if (open) node.open = true;
    if (onLayoutChange) node.addEventListener("toggle", onLayoutChange);
    const summary = h("summary", "grow");
    const sender = h("span", "gsender", t.senderName);
    if (t.messageCount > 1) sender.appendChild(h("span", "gcount", " " + t.messageCount));
    summary.appendChild(sender);
    const labels = h("span", "glabels");
    t.labels.forEach((label) => labels.appendChild(h("span", "glabel", label)));
    summary.appendChild(labels);
    const subject = h("span", "gsubject");
    subject.appendChild(h("strong", "", t.subject));
    if (t.latestPreview) subject.appendChild(h("span", "gprev", " - " + t.latestPreview));
    summary.appendChild(subject);
    summary.appendChild(h("span", "gdate", V.formatGmailCompactTime(t.latestAt)));
    node.appendChild(summary);
  }

  const expanded = h("div", "gexpanded");
  const subjectHead = h("div", "gexp-subject");
  subjectHead.appendChild(h("h4", "", t.subject));
  const meta = h("div", "gmeta m");
  if (t.messageCount > 0) meta.appendChild(h("span", "", t.messageCount + " message" + V.plural(t.messageCount)));
  t.labels.forEach((label) => meta.appendChild(h("span", "glabel", label)));
  if (t.threadId && !compact) meta.appendChild(h("span", "thread-id", t.threadId));
  subjectHead.appendChild(meta);
  expanded.appendChild(subjectHead);
  if (t.messages.length) {
    const list = h("div", "gmessages");
    const limit = compact && maxRecentMessages > 0 ? maxRecentMessages : 0;
    const hiddenCount = limit > 0 && t.messages.length > limit ? t.messages.length - limit : 0;
    const earlierNodes = [];
    if (hiddenCount > 0) {
      const toggle = button("Show " + hiddenCount + " earlier message" + V.plural(hiddenCount), "subtle context-more", () => {
        for (const el of earlierNodes) el.hidden = false;
        toggle.hidden = true;
        if (onLayoutChange) onLayoutChange();
      });
      list.appendChild(toggle);
    }
    t.messages.forEach((message, index) => {
      const isRecent = index >= hiddenCount;
      const isLatest = index === t.messages.length - 1;
      // In compact inline mode, keep message HTML frames collapsed behind
      // "Show full message" so the initial frame stays compact on mobile;
      // the full-page review keeps unread/latest messages expanded.
      const shouldOpen = compact ? false : V.gmailMessageOpen(message, index, t.messages, t.unread);
      const msgNode = renderGmailMessage(message, shouldOpen, { compact, latest: isLatest, onLayoutChange, loadMessage });
      if (!isRecent) {
        msgNode.hidden = true;
        earlierNodes.push(msgNode);
      }
      list.appendChild(msgNode);
    });
    expanded.appendChild(list);
  }
  if (afterMessages) expanded.appendChild(afterMessages);
  node.appendChild(expanded);
  return node;
}

// --- gmail send_email -------------------------------------------------------

// Trailing empty blocks in a contenteditable are cursor room, not content.
function stripTrailingEmptyBlocks(root) {
  const html = root.innerHTML !== undefined ? (root.innerHTML || "") : (root.textContent || "");
  const template = document.createElement("template");
  if (!template.content) return html.trim() || "<div><br></div>";
  template.innerHTML = html;
  while (template.content.lastElementChild && template.content.lastElementChild.textContent.trim() === "" && !template.content.lastElementChild.querySelector("img")) {
    template.content.lastElementChild.remove();
  }
  return template.innerHTML.trim() || "<div><br></div>";
}

function editorPlainText(editor) {
  if (typeof editor.innerText === "string") return editor.innerText;
  return editor.textContent || "";
}

function renderForwardNote(forward) {
  const note = h("div", "forward-note");
  note.appendChild(h("div", "eyebrow", forward.heading));
  note.appendChild(h("p", "m", forward.filesText));
  return note;
}

// The page names an email's files; their bytes are read when one is opened or
// the list is edited. stored is the list as the server holds it.
function attachmentLoader(request, mutation, variantId, stored, actions) {
  return async (attachment) => {
    if (typeof attachment.data_base64 === "string") return attachment;
    const file = await actions.loadAttachment(request.id, mutation.id, variantId, stored.indexOf(attachment));
    if (file.filename !== attachment.filename || V.attachmentSize(file) !== V.attachmentSize(attachment)) {
      throw new Error("The attachments changed since this page was opened. Reload it.");
    }
    return file;
  };
}

// Download as opaque bytes: never render an attachment as active HTML in our origin.
function attachmentList(attachments, load, openFile, onRemove) {
  const list = h("div", "attachment-list");
  for (const [index, attachment] of attachments.entries()) {
    const row = h("div", "attachment-row");
    const problem = h("span", "bad");
    row.appendChild(button(attachment.filename + " (" + V.attachmentSize(attachment).toLocaleString() + " bytes)", "subtle", async () => {
      if (openFile) { openFile(); return; }
      problem.textContent = "";
      let file;
      try { file = await load(attachment); } catch (err) { problem.textContent = errorText(err); return; }
      const bytes = Uint8Array.from(atob(file.data_base64), (c) => c.charCodeAt(0));
      const url = URL.createObjectURL(new Blob([bytes], { type: "application/octet-stream" }));
      const a = document.createElement("a");
      a.href = url;
      a.download = attachment.filename;
      a.click();
      setTimeout(() => URL.revokeObjectURL(url), 1000);
    }));
    row.appendChild(h("span", "muted", attachment.content_type));
    if (onRemove) row.appendChild(button("Remove", "danger", () => onRemove(index)));
    row.appendChild(problem);
    list.appendChild(row);
  }
  return list;
}

function renderComposer(request, mutation, variant, deliveryMode, hasVariants, actions) {
  const compact = !!(actions && actions.compact);
  const form = h("form", "composer");
  const baseline = {
    deliveryMode,
    to: V.stringSlice(variant.to).join(", "),
    cc: V.stringSlice(variant.cc).join(", "),
    bcc: V.stringSlice(variant.bcc).join(", "),
    subject: V.str(variant.subject),
    editorHTML: V.sanitizeEmailEditorHTML(V.str(variant.editor_html)) || "<div><br></div>",
  };
  const state = { deliveryMode, bodyEdited: false, dirty: false };

  const modes = h("div", "delivery");
  const modeName = "delivery-" + mutation.id + "-" + (variant.id || "default");
  const modeRadios = {};
  for (const [value, label] of [["send", "Send email"], ["draft", "Create draft"]]) {
    const lab = h("label", "delivery-opt");
    const radio = h("input");
    radio.type = "radio";
    radio.name = modeName;
    radio.value = value;
    radio.checked = deliveryMode === value;
    modeRadios[value] = radio;
    radio.addEventListener("change", () => { if (radio.checked) { state.deliveryMode = value; updateDirty(); } });
    lab.appendChild(radio);
    lab.appendChild(h("span", "", label));
    modes.appendChild(lab);
  }
  form.appendChild(modes);
  if (hasVariants) {
    const copy = h("p", "m", "Selected proposal: ");
    copy.appendChild(h("strong", "", variant.title || variant.id));
    form.appendChild(copy);
  }

  const fields = h("div", "cfields");
  const fromRow = h("div", "cfield");
  fromRow.appendChild(h("span", "lab", "From"));
  fromRow.appendChild(h("span", "m", V.str(variant.from) || mutation.account));
  fields.appendChild(fromRow);
  const inputs = {};
  const optionalRows = [];
  const hideOptionalInitially = compact && !baseline.cc && !baseline.bcc;
  for (const [key, label, value] of [
    ["to", "To", baseline.to],
    ["cc", "Cc", baseline.cc],
    ["bcc", "Bcc", baseline.bcc],
    ["subject", "Subject", baseline.subject],
  ]) {
    const lab = h("label", "cfield");
    lab.appendChild(h("span", "lab", label));
    const input = h("input");
    input.value = value;
    input.autocomplete = "off";
    input.setAttribute("aria-label", label);
    input.addEventListener("input", () => updateDirty());
    inputs[key] = input;
    lab.appendChild(input);
    if (hideOptionalInitially && (key === "cc" || key === "bcc")) {
      lab.hidden = true;
      optionalRows.push(lab);
    }
    fields.appendChild(lab);
  }
  if (hideOptionalInitially) {
    const toggleWrap = h("div", "cfield-toggle");
    const showCcBcc = button("+ Cc / Bcc", "subtle", () => {
      for (const row of optionalRows) row.hidden = false;
      toggleWrap.hidden = true;
      notifyLayout(actions);
    });
    toggleWrap.appendChild(showCcBcc);
    fields.appendChild(toggleWrap);
  }
  form.appendChild(fields);

  const baselineAttachments = [...V.emailAttachments(variant)];
  const loadAttachment = attachmentLoader(request, mutation, V.str(variant.id), baselineAttachments, actions);
  let attachments = [...baselineAttachments];
  let attachmentsChanged = false;
  let readingAttachments = false;
  let paintAttachments = () => {};
  if (!compact || baselineAttachments.length > 0) {
    const attachmentWrap = h("div", "attachments");
    const attachmentError = h("div", "bad");
    const picker = h("input");
    picker.type = "file";
    picker.multiple = true;
    picker.setAttribute("aria-label", "Add attachments");
    paintAttachments = () => {
      clear(attachmentWrap);
      attachmentWrap.appendChild(h("strong", "", "Attachments"));
      attachmentWrap.appendChild(attachmentList(attachments, loadAttachment, actions.openFile, compact ? null : (index) => {
        attachments.splice(index, 1);
        attachmentsChanged = true;
        paintAttachments();
        updateDirty();
      }));
      if (!compact) attachmentWrap.appendChild(picker);
      attachmentWrap.appendChild(attachmentError);
    };
    if (!compact) {
      picker.addEventListener("change", async () => {
        attachmentError.textContent = "";
        readingAttachments = true;
        picker.disabled = true;
        try {
          const files = [...picker.files];
          if (attachments.length + files.length > 100 ||
              files.reduce((n, f) => n + f.size, 0) + attachments.reduce((n, a) => n + V.attachmentSize(a), 0) > 20 * 1024 * 1024) {
            throw new Error("Attachments may contain at most 100 files and total at most 20 MiB.");
          }
          const added = [];
          for (const file of files) {
            const data = await new Promise((resolve, reject) => {
              const reader = new FileReader();
              reader.onload = () => resolve(String(reader.result).split(",")[1]);
              reader.onerror = () => reject(new Error("Could not read " + file.name));
              reader.onabort = () => reject(new Error("File read cancelled"));
              reader.readAsDataURL(file);
            });
            added.push({ filename: file.name, content_type: file.type || "application/octet-stream", data_base64: data });
          }
          V.checkAttachmentLimits([...attachments, ...added]);
          attachments.push(...added);
          attachmentsChanged = true;
          paintAttachments();
          updateDirty();
        } catch (err) {
          attachmentError.textContent = errorText(err);
        } finally {
          readingAttachments = false;
          picker.disabled = false;
          picker.value = "";
        }
      });
    }
    paintAttachments();
    form.appendChild(attachmentWrap);
  }
  const forward = V.gmailForwardView(mutation.email);
  if (forward) form.appendChild(renderForwardNote(forward));

  const editorWrap = h("div", "editor-wrap");
  const toolbar = h("div", "toolbar");
  const editor = h("div", "editor");
  editor.contentEditable = "true";
  editor.spellcheck = true;
  editor.setAttribute("role", "textbox");
  editor.setAttribute("aria-multiline", "true");
  editor.setAttribute("aria-label", "Email body");
  // editor_html is sanitized both server-side (email_html.go) and client-side
  // (sanitizeEmailEditorHTML) before seeding the contenteditable composer.
  editor.innerHTML = baseline.editorHTML;
  const baselineNormalizedHTML = stripTrailingEmptyBlocks(editor);
  editor.addEventListener("input", () => {
    state.bodyEdited = stripTrailingEmptyBlocks(editor) !== baselineNormalizedHTML;
    updateDirty();
    notifyLayout(actions);
  });
  editor.addEventListener("paste", (ev) => {
    const dt = ev.clipboardData;
    if (!dt) return;
    ev.preventDefault();
    const html = dt.getData("text/html");
    if (html) {
      const clean = V.sanitizePastedHTML(html);
      if (clean) document.execCommand("insertHTML", false, clean);
    } else {
      const text = dt.getData("text/plain");
      if (text) document.execCommand("insertText", false, text);
    }
    state.bodyEdited = stripTrailingEmptyBlocks(editor) !== baselineNormalizedHTML;
    updateDirty();
    notifyLayout(actions);
  });
  for (const [label, command, title] of [["B", "bold", "Bold"], ["I", "italic", "Italic"], ["• list", "insertUnorderedList", "Bulleted list"], ["1. list", "insertOrderedList", "Numbered list"], ["Undo", "undo", "Undo"]]) {
    const b = button(label, "tb", () => {
      if (typeof editor.focus === "function") editor.focus();
      if (typeof document.execCommand === "function") document.execCommand(command, false, null);
      state.bodyEdited = stripTrailingEmptyBlocks(editor) !== baselineNormalizedHTML;
      updateDirty();
    });
    b.title = title;
    toolbar.appendChild(b);
  }
  editorWrap.appendChild(toolbar);
  editorWrap.appendChild(editor);
  const signatureHTML = V.trimStr(variant.signature_html);
  let signatureNode = null;
  if (signatureHTML) {
    signatureNode = h("div", "signature");
    signatureNode.innerHTML = V.sanitizeEmailEditorHTML(signatureHTML);
    editorWrap.appendChild(signatureNode);
  }
  const quotedHTML = V.trimStr(variant.quoted_html);
  if (quotedHTML) {
    const q = details(forward ? forward.quoteLabel : "Quoted thread", "gquoted", false, () => notifyLayout(actions));
    q.appendChild(bodyFrame(quotedHTML, true));
    editorWrap.appendChild(q);
  }
  form.appendChild(editorWrap);

  const errorNode = h("div", "bad");
  form.appendChild(errorNode);

  function buildInput(deliveryOverride) {
    state.bodyEdited = stripTrailingEmptyBlocks(editor) !== baselineNormalizedHTML;
    const body = state.bodyEdited
      ? V.assembleEmailBody({
          editorHTML: V.sanitizeEmailEditorHTML(stripTrailingEmptyBlocks(editor)),
          editorText: editorPlainText(editor),
          signatureHTML,
          signatureText: signatureNode ? editorPlainText(signatureNode) : "",
          quotedHTML,
          quotedText: V.str(variant.quoted_text),
        })
      : null;
    // Only what changed is sent, over the version it was typed in. PDW keeps
    // the rest, the thread it answers among it.
    const fields = { delivery_mode: deliveryOverride || state.deliveryMode };
    if (hasVariants) fields.selected_variant_id = V.str(variant.id);
    for (const key of ["to", "cc", "bcc"]) {
      if (inputs[key].value !== baseline[key]) fields["message." + key] = V.splitEmailAddressList(inputs[key].value);
    }
    if (inputs.subject.value !== baseline.subject) fields["message.subject"] = inputs.subject.value.trim();
    if (body) Object.assign(fields, { "message.body_html": body.body_html, "message.body_text": body.body_text, editor_format: "html", body_edited: true });
    return fields;
  }

  async function save(deliveryOverride, { reload = true } = {}) {
    if (readingAttachments) {
      errorNode.textContent = "Wait for attachments to finish reading.";
      notifyLayout(actions);
      throw new Error("Wait for attachments to finish reading.");
    }
    errorNode.textContent = "";
    try {
      const input = buildInput(deliveryOverride);
      // Files left alone are left out: the server keeps the stored ones.
      if (attachmentsChanged) input["message.attachments"] = await Promise.all(attachments.map(loadAttachment));
      const updated = await actions.saveEdit(request.id, mutation.id, input);
      state.bodyEdited = false;
      state.dirty = false;
      if (actions.setUnsaved) actions.setUnsaved(mutation.id + "/" + V.str(variant.id), false);
      if (actions.setPendingSave) actions.setPendingSave(mutation.id, null);
      if (reload && actions.reload) actions.reload(updated);
      return updated;
    } catch (err) {
      errorNode.textContent = errorText(err);
      notifyLayout(actions);
      throw err;
    }
  }

  async function submit(deliveryOverride) {
    try { await save(deliveryOverride, { reload: true }); } catch { /* error shown in errorNode */ }
  }

  const buttons = h("div", "cactions");
  const primary = button(hasVariants ? "Use this version" : (compact ? "Save changes" : "Save email changes"), "primary", () => submit(null));
  const draft = button(compact ? "Save as draft" : "Save as draft instead", "", () => submit("draft"));
  const revert = button("Revert", "subtle", () => {
    state.deliveryMode = baseline.deliveryMode;
    for (const [val, radio] of Object.entries(modeRadios)) radio.checked = val === baseline.deliveryMode;
    inputs.to.value = baseline.to;
    inputs.cc.value = baseline.cc;
    inputs.bcc.value = baseline.bcc;
    inputs.subject.value = baseline.subject;
    attachments = [...baselineAttachments];
    attachmentsChanged = false;
    paintAttachments();
    editor.innerHTML = baseline.editorHTML;
    state.bodyEdited = false;
    errorNode.textContent = "";
    updateDirty();
    notifyLayout(actions);
  });
  revert.hidden = true;
  buttons.appendChild(primary);
  buttons.appendChild(draft);
  buttons.appendChild(revert);
  form.appendChild(buttons);
  form.addEventListener("submit", (ev) => { ev.preventDefault(); submit(null); });

  function updateDirty() {
    const metadataDirty =
      state.deliveryMode !== baseline.deliveryMode ||
      inputs.to.value !== baseline.to ||
      inputs.cc.value !== baseline.cc ||
      inputs.bcc.value !== baseline.bcc ||
      inputs.subject.value !== baseline.subject ||
      attachmentsChanged;
    state.dirty = state.bodyEdited || metadataDirty;
    revert.hidden = !state.dirty;
    if (actions && actions.setUnsaved) actions.setUnsaved(mutation.id + "/" + V.str(variant.id), state.dirty);
    if (actions && actions.setPendingSave) {
      const active = !form.parentElement || !form.parentElement.hidden;
      actions.setPendingSave(mutation.id, active && state.dirty ? () => save(null, { reload: false }) : null);
    }
  }
  form._syncPendingSave = updateDirty;
  form._variantId = V.str(variant.id);
  // The email's delivery mode was saved from another version: take it over,
  // unless it was changed here too.
  form._followDeliveryMode = (mode) => {
    if (state.deliveryMode === baseline.deliveryMode) {
      state.deliveryMode = mode;
      for (const [val, radio] of Object.entries(modeRadios)) radio.checked = val === mode;
    }
    baseline.deliveryMode = mode;
    updateDirty();
  };
  return form;
}

function renderComposerPanels(request, mutation, email, actions) {
  const variants = V.mapSlice(email.variants);
  const hasVariants = email.has_variants === true && variants.length > 1;
  const wrap = h("div", "composers");
  const panels = [];
  if (hasVariants) {
    const tabs = h("div", "vtabs");
    variants.forEach((variant, index) => {
      const tab = button(variant.title || "Version " + (index + 1), "vtab" + (variant.selected ? " active" : ""), () => {
        if (tabs.querySelectorAll) {
          tabs.querySelectorAll(".vtab").forEach((t, i) => t.classList.toggle("active", i === index));
        }
        panels.forEach((panel, i) => { panel.hidden = i !== index; });
        const activeForm = panels[index] && panels[index].firstChild;
        if (activeForm && activeForm._syncPendingSave) activeForm._syncPendingSave();
        notifyLayout(actions);
      });
      tabs.appendChild(tab);
    });
    wrap.appendChild(tabs);
  }
  variants.forEach((variant) => {
    const panel = h("div", "vpanel");
    panel.hidden = hasVariants && !variant.selected;
    panel.appendChild(renderComposer(request, mutation, variant, email.delivery_mode, hasVariants, actions));
    panels.push(panel);
    wrap.appendChild(panel);
  });
  return wrap;
}

function renderReplyContext(request, mutation, threads, composer, actions) {
  const compact = !!(actions && actions.compact);
  const onLayoutChange = () => notifyLayout(actions);
  const wrap = h("div", "reply-context");
  wrap.appendChild(h("div", "eyebrow", "Replying in thread"));
  const list = h("div", "gthreads");
  threads.forEach((thread, index) => {
    list.appendChild(renderGmailThread(thread, {
      open: index === 0,
      afterMessages: index === 0 && composer ? composer : null,
      compact,
      maxRecentMessages: compact ? INLINE_RECENT_GMAIL_LIMIT : 0,
      onLayoutChange,
      loadMessage: (message) => actions.loadThreadMessage(request.id, mutation.id, thread.thread_id, message.message_id),
    }));
  });
  wrap.appendChild(list);
  return wrap;
}

export function renderGmailEmail(request, mutation, actions = {}) {
  const compact = !!actions.compact;
  const email = V.asMap(mutation.email);
  const deliveryMode = email.delivery_mode === "draft" ? "draft" : "send";
  const message = V.asMap(email.message);
  const threads = V.mapSlice(email.reply_threads);
  const pending = request.status === "pending_review" && mutation.status === "pending_review";
  const article = h("article", "mut email" + (compact ? " compact" : ""));
  if (!compact) {
    article.appendChild(mutationHead("Gmail Email", V.gmailEmailTitle(deliveryMode), mutation.status));
    article.appendChild(h("p", "mmeta m", mutation.operation + " for " + mutation.account));
    article.appendChild(h("p", "mreason", V.gmailEmailActionText(deliveryMode)));
  }
  if (pending) {
    const composer = renderComposerPanels(request, mutation, email, actions);
    if (threads.length) article.appendChild(renderReplyContext(request, mutation, threads, composer, actions));
    else article.appendChild(composer);
    if (!compact && actions.removeMutation) {
      const removeRow = h("div", "remove-row");
      const removeError = h("span", "bad");
      removeRow.appendChild(button("Don't send this one", "danger", async () => {
        if (!confirmDialog("Mark this email as do-not-send? It will be skipped when the request is approved.")) return;
        removeError.textContent = "";
        try {
          await actions.removeMutation(request.id, mutation.id);
          if (actions.reload) actions.reload();
        } catch (err) {
          removeError.textContent = errorText(err);
        }
      }));
      removeRow.appendChild(removeError);
      article.appendChild(removeRow);
    }
  } else {
    if (threads.length) article.appendChild(renderReplyContext(request, mutation, threads, null, actions));
    const ro = h("div", "email-ro");
    ro.appendChild(dl([
      ["Delivery", deliveryMode],
      ["From", V.str(message.from) || mutation.account],
      ["To", V.stringSlice(message.to).join(", ")],
      ["Cc", V.stringSlice(message.cc).join(", ")],
      ["Bcc", V.stringSlice(message.bcc).join(", ")],
      ["Subject", V.str(message.subject)],
    ]));
    const files = V.emailAttachments(message);
    ro.appendChild(attachmentList(files, attachmentLoader(request, mutation, "", files, actions), actions.openFile));
    const forward = V.gmailForwardView(email);
    if (forward) ro.appendChild(renderForwardNote(forward));
    ro.appendChild(bodyFrame(V.trimStr(message.body_html), false));
    article.appendChild(ro);
  }
  return article;
}

// --- shared plain-text message composer (Slack & SMS/Android Messages) ------

function renderMessageTextComposer({ request, mutation, baselineText, hint, actions, ariaLabel, allowEmpty = false }) {
  const form = h("form", "slack-compose-form");
  const editor = h("textarea", "slack-compose-text");
  editor.value = baselineText;
  editor.rows = Math.min(12, Math.max(3, baselineText.split("\n").length + 1));
  editor.spellcheck = true;
  const limit = V.mapSlice(V.asMap(mutation.edit).fields).map((field) => field.max_length).find(Boolean) || 4000;
  editor.maxLength = limit;
  editor.setAttribute("aria-label", ariaLabel || "Message text");
  form.appendChild(editor);

  const meta = h("div", "slack-compose-meta");
  const counter = h("span", "m", editor.value.length + " / " + limit);
  meta.appendChild(h("span", "m", hint));
  meta.appendChild(counter);
  form.appendChild(meta);

  const errorNode = h("div", "bad");
  form.appendChild(errorNode);

  let dirty = false;
  const buttons = h("div", "cactions");
  const saveBtn = button("Save message changes", "primary", () => submit());
  const revertBtn = button("Revert", "subtle", () => {
    editor.value = baselineText;
    counter.textContent = editor.value.length + " / " + limit;
    errorNode.textContent = "";
    updateDirty();
    notifyLayout(actions);
  });
  revertBtn.hidden = true;
  buttons.appendChild(saveBtn);
  buttons.appendChild(revertBtn);
  form.appendChild(buttons);

  function updateDirty() {
    dirty = editor.value.trim() !== baselineText.trim();
    revertBtn.hidden = !dirty;
    if (actions && actions.setUnsaved) actions.setUnsaved(mutation.id + "/", dirty);
    if (actions && actions.setPendingSave) {
      actions.setPendingSave(mutation.id, dirty ? () => save({ reload: false }) : null);
    }
  }

  editor.addEventListener("input", () => {
    counter.textContent = editor.value.length + " / " + limit;
    updateDirty();
    notifyLayout(actions);
  });

  async function save({ reload = true } = {}) {
    errorNode.textContent = "";
    const text = editor.value.trim();
    if (!text && !allowEmpty) {
      errorNode.textContent = "The message cannot be empty.";
      notifyLayout(actions);
      throw new Error("The message cannot be empty.");
    }
    try {
      const updated = await actions.saveEdit(request.id, mutation.id, { text });
      dirty = false;
      if (actions.setUnsaved) actions.setUnsaved(mutation.id + "/", false);
      if (actions && actions.setPendingSave) actions.setPendingSave(mutation.id, null);
      if (reload && actions && actions.reload) actions.reload(updated);
      return updated;
    } catch (err) {
      errorNode.textContent = errorText(err);
      notifyLayout(actions);
      throw err;
    }
  }

  async function submit() {
    try { await save({ reload: true }); } catch { /* error shown in errorNode */ }
  }

  form.addEventListener("submit", (ev) => { ev.preventDefault(); submit(); });
  return form;
}

// --- slack send_message -----------------------------------------------------

export function renderSlackSendMessage(request, mutation, actions = {}) {
  const compact = !!actions.compact;
  const view = V.slackSendMessageView(mutation);
  const pending = request && request.status === "pending_review" && mutation.status === "pending_review";
  const article = h("article", "mut slack-send" + (compact ? " compact" : ""));
  article.appendChild(mutationHead("slack", mutation.title || view.heading, mutation.status));

  const action = h("div", "slack-action");
  if (!compact) {
    action.appendChild(h("strong", "", "What will happen"));
    action.appendChild(h("p", "", view.effect));
  }
  const recipient = h("div", "slack-recipient");
  recipient.appendChild(view.avatarUrl && (view.conversationType === "im" || view.delivery === "dm")
    ? slackAvatar(view.avatarUrl, view.recipientLabel)
    : h("span", "slack-kind-icon", view.conversationType === "public_channel" ? "#" : view.conversationType === "private_channel" ? "◈" : view.conversationType === "mpim" ? "◎" : "@"));
  const recipientCopy = h("span", "slack-row-copy");
  const headline = h("span", "slack-row-headline");
  headline.appendChild(h("strong", "", view.recipientLabel || "Unknown recipient"));
  headline.appendChild(h("span", "slack-context-chip", view.deliveryLabel));
  if (view.verified) headline.appendChild(h("span", "slack-context-chip ok", "in warehouse"));
  recipientCopy.appendChild(headline);
  recipientCopy.appendChild(h("span", "slack-row-preview", ["as " + mutation.account, view.replyBroadcast ? "also posted to the conversation" : ""].filter(Boolean).join(" · ")));
  recipient.appendChild(recipientCopy);
  if (view.open) recipient.appendChild(slackOpenLink(view.open, view.recipientLabel, actions.openLink));
  action.appendChild(recipient);
  article.appendChild(action);
  for (const warning of view.warnings) article.appendChild(h("p", "bad slack-warning", warning));

  if (view.messages.length) {
    const context = h("section", "slack-context");
    const contextHead = h("div", "slack-context-head");
    contextHead.appendChild(h("h4", "", view.contextLabel));
    contextHead.appendChild(h("span", "m", view.messages.length + " message" + V.plural(view.messages.length)));
    context.appendChild(contextHead);
    const transcript = h("div", "slack-transcript");
    const hiddenCount = compact && view.messages.length > INLINE_RECENT_CHAT_LIMIT
      ? view.messages.length - INLINE_RECENT_CHAT_LIMIT
      : 0;
    const earlierRows = [];
    if (hiddenCount > 0) {
      const more = button("Show " + hiddenCount + " earlier message" + V.plural(hiddenCount), "subtle context-more", () => {
        for (const el of earlierRows) el.hidden = false;
        more.hidden = true;
        notifyLayout(actions);
      });
      context.appendChild(more);
    }
    view.messages.forEach((message, index) => {
      const row = h("article", "slack-msg" + (message.isThreadParent ? " target" : ""));
      row.appendChild(slackAvatar(message.avatarUrl, message.actorName));
      const copy = h("div", "slack-msg-copy");
      const head = h("div", "slack-msg-head");
      head.appendChild(h("strong", "", message.actorName));
      if (message.sentAt) {
        const when = h("time", "", formatWhen(message.sentAt));
        when.title = fmtFull(message.sentAt);
        head.appendChild(when);
      }
      copy.appendChild(head);
      copy.appendChild(h("p", "slack-msg-text", message.text || "(no text)"));
      if (message.isThreadParent) {
        const tags = h("div", "slack-msg-tags");
        tags.appendChild(h("span", "slack-read-through", "replying to this"));
        copy.appendChild(tags);
      }
      row.appendChild(copy);
      if (message.open) row.appendChild(slackOpenLink(message.open, message.actorName, actions.openLink));
      if (index < hiddenCount) {
        row.hidden = true;
        earlierRows.push(row);
      }
      transcript.appendChild(row);
    });
    context.appendChild(transcript);
    article.appendChild(context);
  }

  const compose = h("section", "slack-compose");
  const composeHead = h("div", "slack-context-head");
  composeHead.appendChild(h("h4", "", view.sent ? "Message sent" : "Your message"));
  if (view.edited) composeHead.appendChild(h("span", "m", "edited in review"));
  compose.appendChild(composeHead);
  if (pending && actions.saveEdit) {
    compose.appendChild(renderMessageTextComposer({
      request,
      mutation,
      baselineText: view.text,
      hint: "Slack formatting: *bold*, _italic_, <@U…> mentions.",
      actions,
      ariaLabel: "Slack message text",
    }));
  } else {
    compose.appendChild(h("pre", "slack-compose-readonly", view.text || "(no text)"));
  }
  if (view.sent) {
    const sent = h("p", "m slack-sent");
    sent.appendChild(document.createTextNode(view.sent.alreadySent ? "Already in Slack from an earlier attempt: " : "Posted as message "));
    sent.appendChild(h("code", "", view.sent.messageTs));
    if (view.sent.open) sent.appendChild(slackOpenLink(view.sent.open, view.recipientLabel, actions.openLink));
    compose.appendChild(sent);
  }
  article.appendChild(compose);

  if (!compact) {
    const technical = details("Exact Slack target", "raw", false, () => notifyLayout(actions));
    technical.appendChild(dl([
      ["Conversation ID", view.conversationId],
      ["User ID", view.userId],
      ["Thread timestamp", view.threadTs],
      ["Account", mutation.account],
      ["Checked against the warehouse", view.resolved ? (view.verified ? "yes, found" : "yes, not found") : "no"],
    ]));
    article.appendChild(technical);
  }
  if (mutation.reason && mutation.reason !== (request && request.reason)) article.appendChild(h("p", "mreason", mutation.reason));
  if (mutation.error) article.appendChild(h("p", "bad", mutation.error));
  return article;
}

// --- android_messages / SMS send_message ------------------------------------

function formatAttachmentSize(n) {
  if (n >= 1048576) return (n / 1048576).toFixed(1) + " MiB";
  if (n >= 1024) return (n / 1024).toFixed(1) + " KiB";
  return n + " B";
}

export function renderTextMessage(request, mutation, actions = {}) {
  const compact = !!actions.compact;
  const view = V.textMessageView(mutation);
  const pending = request && request.status === "pending_review" && mutation.status === "pending_review";
  const article = h("article", "mut text-message" + (compact ? " compact" : ""));
  article.appendChild(mutationHead("Messages", mutation.title || view.heading, mutation.status));
  const action = h("div", "slack-action");
  if (!compact) {
    action.appendChild(h("strong", "", "What will happen"));
    action.appendChild(h("p", "", view.effect));
  }
  if (view.group) {
    action.appendChild(dl([
      ...view.members.map((member, index) => ["Member " + (index + 1), member.recipient + " · " + (member.name || "not on any contact card")]),
      ["Sent as", view.serviceLabel],
      ["From", view.from],
    ]));
  } else {
    action.appendChild(dl([
      ["To", view.recipientName ? view.recipientName + " (" + view.recipient + ")" : view.recipient],
      ...(compact ? [] : [["Contact", view.recipientName || "not on any contact card"], ["Sent as", view.serviceLabel], ["From", view.from]]),
    ]));
  }
  article.appendChild(action);
  for (const warning of view.warnings) article.appendChild(h("p", "bad slack-warning", warning));

  if (view.recent.length) {
    const context = h("section", "slack-context");
    const contextHead = h("div", "slack-context-head");
    contextHead.appendChild(h("h4", "", view.group ? "Latest messages in this group" : "Latest messages with " + (view.recipientName || view.recipient)));
    contextHead.appendChild(h("span", "m", view.recent.length + " message" + V.plural(view.recent.length)));
    context.appendChild(contextHead);
    const transcript = h("div", "slack-transcript");
    const hiddenCount = compact && view.recent.length > INLINE_RECENT_CHAT_LIMIT
      ? view.recent.length - INLINE_RECENT_CHAT_LIMIT
      : 0;
    const earlierRows = [];
    if (hiddenCount > 0) {
      const more = button("Show " + hiddenCount + " earlier message" + V.plural(hiddenCount), "subtle context-more", () => {
        for (const el of earlierRows) el.hidden = false;
        more.hidden = true;
        notifyLayout(actions);
      });
      context.appendChild(more);
    }
    view.recent.forEach((message, index) => {
      const row = h("article", "slack-msg" + (message.isFromMe ? " from-me" : ""));
      row.appendChild(h("span", "avatar", V.senderInitial(message.actor)));
      const copy = h("div", "slack-msg-copy");
      const head = h("div", "slack-msg-head");
      head.appendChild(h("strong", "", message.actor));
      if (message.at) {
        const when = h("time", "", formatWhen(message.at));
        when.title = fmtFull(message.at);
        head.appendChild(when);
      }
      copy.appendChild(head);
      copy.appendChild(h("p", "slack-msg-text", message.text || "(no text)"));
      row.appendChild(copy);
      if (index < hiddenCount) {
        row.hidden = true;
        earlierRows.push(row);
      }
      transcript.appendChild(row);
    });
    context.appendChild(transcript);
    article.appendChild(context);
  }

  const compose = h("section", "slack-compose");
  const composeHead = h("div", "slack-context-head");
  composeHead.appendChild(h("h4", "", view.sent ? "Message sent" : "Message"));
  if (view.edited) composeHead.appendChild(h("span", "m", "edited in review"));
  compose.appendChild(composeHead);
  if (view.attachments && view.attachments.length) {
    const attList = h("div", "text-attachments");
    for (const att of view.attachments) {
      const card = h("div", "text-attachment");
      const ct = (att.contentType || "").toLowerCase();
      if (att.url) {
        if (ct.startsWith("image/") && ct !== "image/svg+xml") {
          const img = h("img", "text-attachment-media");
          img.src = att.url;
          img.alt = att.filename || "Attached image";
          img.style.maxWidth = "100%";
          img.style.maxHeight = "320px";
          img.style.borderRadius = "8px";
          card.appendChild(img);
        } else if (ct.startsWith("video/")) {
          const vid = h("video", "text-attachment-media");
          vid.src = att.url;
          vid.controls = true;
          vid.preload = "metadata";
          vid.style.maxWidth = "100%";
          vid.style.maxHeight = "320px";
          vid.style.borderRadius = "8px";
          card.appendChild(vid);
        } else if (ct.startsWith("audio/")) {
          const aud = h("audio", "text-attachment-media");
          aud.src = att.url;
          aud.controls = true;
          aud.preload = "metadata";
          card.appendChild(aud);
        }
      }
      const metaParts = [att.contentType, att.sizeBytes ? formatAttachmentSize(att.sizeBytes) : ""].filter(Boolean).join(" · ");
      const label = h("div", "text-attachment-meta");
      if (att.url) {
        const link = h("a", "", att.filename || "Attachment");
        link.href = att.url;
        link.target = "_blank";
        link.rel = "noopener noreferrer";
        label.appendChild(link);
      } else {
        label.appendChild(h("strong", "", att.filename || "Attachment"));
      }
      if (metaParts) label.appendChild(h("span", "m", " (" + metaParts + ")"));
      card.appendChild(label);
      attList.appendChild(card);
    }
    compose.appendChild(attList);
  }
  const hasAttachments = !!(view.attachments && view.attachments.length);
  if (pending && view.editable && actions.saveEdit) {
    compose.appendChild(renderMessageTextComposer({
      request,
      mutation,
      baselineText: view.text,
      hint: hasAttachments ? "Optional caption (plain text)." : "Plain text.",
      actions,
      ariaLabel: hasAttachments ? "Optional caption" : "Text message",
      allowEmpty: hasAttachments,
    }));
  } else if (view.text || !hasAttachments) {
    compose.appendChild(pre(view.text));
  }
  article.appendChild(compose);
  if (view.sent) article.appendChild(h("p", "m", (view.alreadySent ? "Already sent earlier" : "Sent") + (view.sentService ? " over " + view.sentService : "")));
  if (mutation.reason && mutation.reason !== (request && request.reason)) article.appendChild(h("p", "mreason", mutation.reason));
  if (mutation.error) article.appendChild(h("p", "bad", mutation.error));
  return article;
}
