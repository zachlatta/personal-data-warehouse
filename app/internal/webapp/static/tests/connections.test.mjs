import test from "node:test";
import assert from "node:assert/strict";
import { authMessage, clientNames, onePasswordStatusLine, vaultNames } from "../connections.js";
test("connection client access names are trimmed and deduplicated", () => {
  assert.deepEqual(clientNames(" codex, claude, codex, , web "), ["codex", "claude", "web"]);
  assert.deepEqual(clientNames(""), []);
});
test("1Password vault allowlist names are trimmed and deduplicated", () => {
  assert.deepEqual(vaultNames(" Personal, Shared, Personal, "), ["Personal", "Shared"]);
  assert.deepEqual(vaultNames(""), []);
});
test("1Password status line summarizes enabled state, vault count, and filter", () => {
  assert.equal(
    onePasswordStatusLine({ enabled: true, status: "connected", vault_count: 1, allowed_vaults: [] }),
    "connected · 1 vault",
  );
  assert.equal(
    onePasswordStatusLine({ enabled: true, status: "connected", vault_count: 3, allowed_vaults: ["Personal"] }),
    "connected · 3 vaults · vault filter: Personal",
  );
  assert.equal(
    onePasswordStatusLine({ enabled: false, status: "connected", vault_count: 2, allowed_vaults: [] }),
    "disabled · 2 vaults",
  );
});
test("a failed sign-in names the connection's stored error, or falls back to the generic text", () => {
  const generic = "Authorization failed or expired. Click Authenticate to try again in this browser.";
  assert.equal(authMessage("failed", null), generic);
  assert.equal(authMessage("failed", { name: "hcb", last_error: "" }), generic);
  assert.equal(
    authMessage("failed", { name: "hcb", last_error: "upstream authorization was denied (invalid_scope: <b>read</b> is unknown)" }),
    "Authorization for hcb failed: upstream authorization was denied (invalid_scope: <b>read</b> is unknown). Click Authenticate to try again in this browser.",
  );
  assert.match(authMessage("connected", { name: "hcb", last_error: "old" }), /^Connected\./);
  assert.match(authMessage("discovery_failed", null), /tool discovery failed/);
});
