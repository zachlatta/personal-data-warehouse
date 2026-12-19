import { request } from "./api.js";
import { h, button, clear } from "./ui.js";

export function clientNames(value) {
  return [...new Set(value.split(",").map((name) => name.trim()).filter(Boolean))];
}

export const vaultNames = clientNames;

export function onePasswordStatusLine(c) {
  const state = !c.enabled ? "disabled" : (c.status || "not_connected").replaceAll("_", " ");
  const vaults = c.vault_count === 1 ? "1 vault" : `${c.vault_count || 0} vaults`;
  const scope = (c.allowed_vaults || []).length ? ` · vault filter: ${c.allowed_vaults.join(", ")}` : "";
  return `${state} · ${vaults}${scope}`;
}

const CONNECTED = "Connected. Tools are ready. Some MCP apps need a reconnect to discover newly added tools.";
const DISCOVERY_FAILED = "Authorization succeeded, but tool discovery failed. Retry discovery below.";
const RETRY = "Click Authenticate to try again in this browser.";

// authMessage is the banner after an OAuth redirect. A failure names the
// connection's stored last_error (the provider's own error, redacted by the
// server) when there is one; the caller renders it as text, never HTML.
export function authMessage(auth, connection) {
  if (auth === "connected") return CONNECTED;
  if (auth === "discovery_failed") return DISCOVERY_FAILED;
  if (connection && connection.last_error) return `Authorization for ${connection.name} failed: ${connection.last_error}. ${RETRY}`;
  return `Authorization failed or expired. ${RETRY}`;
}

export function mount(container, ctx) {
  ctx.setSubtitle("MCP connections");
  let disposed = false;
  const root = h("main", "connections");
  const message = h("div", "connection-message");
  message.setAttribute("role", "status");
  const list = h("div", "connection-list");
  const opList = h("div", "connection-list");
  root.append(h("h1", "", "One connection. All your tools."), h("p", "", "Connect Skills, Tasks, your data warehouse, 1Password, or another remote MCP server. Authenticate here; use them through PDW everywhere."), message, list);
  container.append(root);

  const params = new URLSearchParams(location.search);
  const auth = params.get("auth");
  // The callback names the connection whose failure it stored; the first
  // load replaces the generic banner with that connection's last_error.
  let failedConnection = auth === "failed" ? params.get("connection") : null;
  if (auth) {
    message.textContent = authMessage(auth, null);
    history.replaceState(null, "", "/connections");
  }

  function field(form, label, type = "text", placeholder = "") {
    const wrap = h("label", "connection-field", label);
    const input = h("input"); input.type = type; input.placeholder = placeholder;
    if (type === "password") input.autocomplete = "off";
    wrap.append(input); form.append(wrap); return input;
  }
  const form = h("form", "connection-card");
  form.append(h("h2", "", "Add an MCP server"));
  const name = field(form, "Name / tool prefix", "text", "skills, tasks, or hc");
  name.required = true; name.pattern = "[a-z]([a-z0-9_]{0,22}[a-z0-9])?"; name.maxLength = 24;
  const url = field(form, "MCP endpoint", "url", "https://your-server.example/mcp"); url.required = true;
  form.append(h("p", "", "Remote HTTPS Streamable HTTP endpoints only. The server must be reachable from PDW. Local stdio servers, private-network endpoints, resources and prompts are not supported yet."));
  const advanced = h("details"); advanced.append(h("summary", "", "Bearer token or pre-registered OAuth client (optional)"));
  const token = field(advanced, "Upstream bearer token", "password");
  const clientID = field(advanced, "OAuth client ID");
  const clientSecret = field(advanced, "OAuth client secret", "password");
  const scopes = field(advanced, "OAuth scopes (space-separated)");
  form.append(advanced);
  const loopback = field(form, "Sign in through a localhost loopback redirect", "checkbox");
  form.append(h("p", "", "For providers such as Robinhood that reject PDW's callback address. After you approve, the browser lands on a 127.0.0.1 page that does not load; paste that page's address back here."));
  const clients = field(form, "Allowed PDW client names (comma-separated)", "text", "codex, claude, web");
  const all = field(form, "Share with every authenticated PDW client, including future clients", "checkbox");
  form.append(h("p", "connection-warning", "Sharing includes write tools. Calls run with your upstream account and its permissions, without adding PDW mutation review. Leave access empty to keep tools private until you choose clients. Holders of the PDW app secret have administrator access."));
  const submit = h("button", "primary", "Add connection"); submit.type = "submit"; form.append(submit); root.append(form);

  root.append(
    h("h2", "", "1Password"),
    h("p", "", "Connect a 1Password Service Account so agents can discover login metadata (titles, URLs, vaults) and request a specific login. Retrieving any password or OTP code always requires your explicit approval in Mutation Review; secrets are never stored in PDW or logged."),
    opList,
  );
  const opForm = h("form", "connection-card");
  opForm.append(h("h2", "", "Add a 1Password connection"));
  const opName = field(opForm, "Connection name", "text", "personal");
  opName.required = true; opName.pattern = "[a-z]([a-z0-9_]{0,22}[a-z0-9])?"; opName.maxLength = 24;
  const opToken = field(opForm, "1Password Service Account token", "password", "ops_…");
  opToken.required = true;
  opForm.append(h("p", "", "Create a read-only Service Account in 1Password.com (Developer → Service Accounts) with access only to the vault(s) you want agents to discover. The token is AES-GCM encrypted under PDW_SECRET_TOKEN and denied to the query role."));
  const opVaults = field(opForm, "Allowed vault names or IDs (optional, comma-separated)", "text", "Personal, Shared");
  const opClients = field(opForm, "Allowed PDW client names (comma-separated)", "text", "codex, claude, web");
  const opAll = field(opForm, "Share with every authenticated PDW client, including future clients", "checkbox");
  opForm.append(h("p", "connection-warning", "Shared clients can search item metadata (titles, websites, tags) in allowed vaults. Actual passwords and OTP codes are strictly gated behind human approval in Mutation Review (one-time use, 10-minute window)."));
  const opSubmit = h("button", "primary", "Add 1Password connection"); opSubmit.type = "submit"; opForm.append(opSubmit); root.append(opForm);

  async function action(id, verb, body = {}) {
    return request(`/api/connections/${encodeURIComponent(id)}/${verb}`, { method: "POST", body });
  }
  async function opAction(id, verb, body = {}) {
    return request(`/api/connections/onepassword/${encodeURIComponent(id)}/${verb}`, { method: "POST", body });
  }
  async function run(control, fn) {
    control.disabled = true;
    try { await fn(); } catch (err) { if (!disposed) message.textContent = err.message; }
    finally { if (!disposed) control.disabled = false; }
  }
  async function load() {
    try {
      const data = await request("/api/connections");
      if (disposed) return;
      clear(list);
      if (failedConnection) {
        const failed = data.connections.find((c) => c.name === failedConnection);
        failedConnection = null;
        if (failed) message.textContent = authMessage("failed", failed);
      }
      if (!data.connections.length) list.append(h("p", "", "No connections yet. Add a server below, then authenticate."));
      for (const c of data.connections) {
        const card = h("section", "connection-card");
        card.append(h("h2", "", c.name), h("p", "connection-url", c.url), h("p", "connection-status " + (!c.enabled ? "off" : c.status === "connected" ? "on" : "attention"), `${c.enabled ? c.status.replaceAll("_", " ") : "disabled"} · ${c.tool_count} tools · prefix ${c.name}__${c.loopback ? " · loopback sign-in" : ""}`));
        if (c.last_error && c.status !== "connected") card.append(h("p", "connection-error", `Last error: ${c.last_error}`));
        card.append(h("p", "", `Tool discovery: ${c.discovery_status || "not yet run"} · last success: ${c.last_discovered_at && !c.last_discovered_at.startsWith("0001") ? new Date(c.last_discovered_at).toLocaleString() : "never"}. Refreshes automatically every five minutes.`));
        const paste = h("div", "connection-paste");
        const controls = h("div", "connection-actions");
        const authenticate = button("Authenticate", "primary");
        authenticate.addEventListener("click", () => run(authenticate, async () => {
          const data = await action(c.name, "authorize");
          if (disposed) return;
          if (!c.loopback) { window.location.assign(data.authorization_url); return; }
          clear(paste);
          const open = h("a", "", "Open the provider's sign-in in a new tab");
          open.href = data.authorization_url; open.target = "_blank"; open.rel = "noopener noreferrer";
          const redirect = field(paste, "After approving, paste the 127.0.0.1 address the browser was sent to", "url", "http://127.0.0.1:8976/callback?code=…");
          const finish = button("Finish sign-in", "primary");
          finish.addEventListener("click", () => run(finish, async () => {
            const result = await action(c.name, "complete", { url: redirect.value.trim() });
            if (disposed) return;
            await load();
            message.textContent = authMessage(result.status === "connected" ? "connected" : "discovery_failed", null);
          }));
          paste.prepend(open);
          paste.append(finish);
          message.textContent = "Approve in the new tab, then paste the address it ends on. The sign-in link expires in 10 minutes.";
        }));
        const refresh = button("Refresh tools");
        refresh.addEventListener("click", () => run(refresh, async () => { await action(c.name, "refresh"); await load(); }));
        const toggle = button(c.enabled ? "Disable" : "Enable");
        toggle.addEventListener("click", () => run(toggle, async () => { await action(c.name, c.enabled ? "disable" : "enable", { version: c.version }); await load(); }));
        const remove = button("Remove");
        remove.addEventListener("click", () => run(remove, async () => {
          if (!window.confirm(`Remove ${c.name} and its stored credentials? This does not revoke the authorization at the upstream provider.`)) return;
          await action(c.name, "remove", { version: c.version }); await load();
        }));
        controls.append(authenticate, refresh, toggle, remove); card.append(controls, paste);
        const access = h("details"); access.append(h("summary", "", c.all_clients ? "Access: all authenticated PDW clients" : `Access: ${(c.clients || []).join(", ") || "not shared"}`));
        const names = field(access, "Allowed client names", "text"); names.value = (c.clients || []).join(", ");
        const everyone = field(access, "Share all tools, including writes, with all authenticated clients", "checkbox"); everyone.checked = c.all_clients;
        const save = button("Save access");
        save.addEventListener("click", () => run(save, async () => { await action(c.name, "access", { version: c.version, all_clients: everyone.checked, clients: clientNames(names.value) }); await load(); }));
        access.append(save); card.append(access); list.append(card);
      }
    } catch (err) { if (!disposed) message.textContent = err.message; }
    await loadOnePassword();
  }
  async function loadOnePassword() {
    try {
      const data = await request("/api/connections/onepassword");
      if (disposed) return;
      clear(opList);
      const conns = data.connections || [];
      if (!conns.length) {
        opList.append(h("p", "", "No 1Password connections yet. Add a Service Account token below."));
        return;
      }
      for (const c of conns) {
        const card = h("section", "connection-card");
        card.append(
          h("h3", "", c.name),
          h("p", "connection-status " + (!c.enabled ? "off" : c.status === "connected" ? "on" : "attention"), onePasswordStatusLine(c)),
        );
        if (c.last_error && c.status !== "connected") card.append(h("p", "connection-error", `Last error: ${c.last_error}`));
        const vaultSummary = (c.vaults || []).map((v) => `${v.title} (${v.active_item_count})`).join(", ");
        const checked = c.last_checked_at && !c.last_checked_at.startsWith("0001") ? new Date(c.last_checked_at).toLocaleString() : "never";
        card.append(h("p", "", `Vaults: ${vaultSummary || "not checked yet"} · last checked: ${checked}.`));
        const controls = h("div", "connection-actions");
        const testBtn = button("Test connection", "primary");
        testBtn.addEventListener("click", () => run(testBtn, async () => {
          await opAction(c.name, "test");
          if (disposed) return;
          message.textContent = `1Password connection ${c.name} verified.`;
          await loadOnePassword();
        }));
        const toggle = button(c.enabled ? "Disable" : "Enable");
        toggle.addEventListener("click", () => run(toggle, async () => { await opAction(c.name, c.enabled ? "disable" : "enable", { version: c.version }); await loadOnePassword(); }));
        const remove = button("Remove");
        remove.addEventListener("click", () => run(remove, async () => {
          if (!window.confirm(`Remove 1Password connection ${c.name} and its encrypted Service Account token? Revoke the Service Account in 1Password.com separately if needed.`)) return;
          await opAction(c.name, "remove", { version: c.version }); await loadOnePassword();
        }));
        controls.append(testBtn, toggle, remove);
        card.append(controls);

        const access = h("details");
        access.append(h("summary", "", c.all_clients ? "Access: all authenticated PDW clients" : `Access: ${(c.clients || []).join(", ") || "not shared"}`));
        const names = field(access, "Allowed client names", "text"); names.value = (c.clients || []).join(", ");
        const vaults = field(access, "Allowed vault names or IDs (optional)", "text"); vaults.value = (c.allowed_vaults || []).join(", ");
        const everyone = field(access, "Share metadata discovery and approval-gated requests with all authenticated clients", "checkbox"); everyone.checked = c.all_clients;
        const save = button("Save access");
        save.addEventListener("click", () => run(save, async () => {
          await opAction(c.name, "access", { version: c.version, all_clients: everyone.checked, clients: clientNames(names.value), allowed_vaults: vaultNames(vaults.value) });
          await loadOnePassword();
        }));
        access.append(save);
        card.append(access);

        const rotate = h("details");
        rotate.append(h("summary", "", "Rotate Service Account token"));
        const nextToken = field(rotate, "New Service Account token", "password", "ops_…");
        const saveToken = button("Update token");
        saveToken.addEventListener("click", () => run(saveToken, async () => {
          await opAction(c.name, "token", { version: c.version, service_account_token: nextToken.value });
          nextToken.value = "";
          message.textContent = `Updated token for ${c.name}. Click Test connection to verify.`;
          await loadOnePassword();
        }));
        rotate.append(saveToken);
        card.append(rotate);

        opList.append(card);
      }
    } catch (err) { if (!disposed) message.textContent = err.message; }
  }
  form.addEventListener("submit", (ev) => {
    ev.preventDefault();
    run(submit, async () => {
      const body = { name: name.value.trim(), url: url.value.trim(), token: token.value, client_id: clientID.value.trim(), client_secret: clientSecret.value, scopes: scopes.value.trim().split(/\s+/).filter(Boolean), all_clients: all.checked, clients: clientNames(clients.value), loopback: loopback.checked };
      await request("/api/connections", { method: "POST", body });
      form.reset(); message.textContent = "Connection added. Click Authenticate for OAuth, or Refresh tools for a bearer-token or unauthenticated server.";
      await load();
    });
  });
  opForm.addEventListener("submit", (ev) => {
    ev.preventDefault();
    run(opSubmit, async () => {
      const connName = opName.value.trim();
      const body = {
        name: connName,
        service_account_token: opToken.value,
        allowed_vaults: vaultNames(opVaults.value),
        all_clients: opAll.checked,
        clients: clientNames(opClients.value),
      };
      await request("/api/connections/onepassword", { method: "POST", body });
      opForm.reset();
      opToken.value = "";
      try {
        await opAction(connName, "test");
        message.textContent = `1Password connection ${connName} added and verified.`;
      } catch (err) {
        message.textContent = `1Password connection ${connName} saved, but verification failed: ${err.message}`;
      }
      await loadOnePassword();
    });
  });
  ctx.setControls(button("Reload", "", load));
  load();
  return { cleanup() { disposed = true; token.value = ""; clientSecret.value = ""; opToken.value = ""; } };
}
