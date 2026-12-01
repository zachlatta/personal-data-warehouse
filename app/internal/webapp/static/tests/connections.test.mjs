import test from "node:test";
import assert from "node:assert/strict";
import { authMessage, clientNames } from "../connections.js";
test("connection client access names are trimmed and deduplicated", () => {
  assert.deepEqual(clientNames(" codex, claude, codex, , web "), ["codex", "claude", "web"]);
  assert.deepEqual(clientNames(""), []);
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
