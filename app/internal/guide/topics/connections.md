# Connected MCP servers

PDW is also a gateway to remote MCP servers connected by its owner. These are live
upstream calls, not warehouse ingestion. Skills, Tasks and another data warehouse can
be connected without duplicating their implementation or copying their databases.

## Discover and use

Tools are named `<connection>__<upstream_tool>`. The prefix prevents collisions with
PDW's own tools and with other connected servers.
{{if .CLI}}
Use `pdw list` to find a tool, then `pdw describe <tool>` **before the first call**.
Use the exact argument names and types from that schema, not guesses. Describe every
unfamiliar tool before launching parallel calls. Invoke with `pdw call <tool> --data '<json>'`.
For input from a file, use `--data @input.json` (or `pdw call <tool> < input.json`); for a
pipe, use `--data @-` or omit `--data`.

The default `--output json` prints the whole result PDW returns, including `content`,
`structuredContent`, and `isError`. `--output text` prints text content blocks in order,
without parsing JSON inside them, and warns when it omits non-text blocks.
`--output structured` prints only `structuredContent`; it fails clearly if that field is
absent rather than guessing from text. Formatting happens after execution: do not repeat a write
just to change output format. Formatting failures preserve the raw result on stderr.
An upstream `isError: true` exits nonzero and preserves the full error result on stdout
in JSON mode, or stderr in the projection modes. Read its diagnostic and check
`pdw describe <tool>` before correcting arguments; do not blindly retry.
{{else}}
Read the tool's input definition **before the first call**. Use its exact argument names
and types, and check every unfamiliar definition before launching parallel calls.
Some clients cache definitions; reconnect PDW in that client if newly connected tools
have not appeared.

A connected tool with an MCP Apps view (`_meta.ui.resourceUri`) is also listed under its
own `<connection>__<tool>` name, so a host that renders MCP Apps (T3 Code) shows its view;
its `ui://` view is served as `ui://connections/<connection>/...` to the clients the
connection is shared with. A tool whose `_meta.ui.visibility` leaves out `model` (app-only:
`["app"]`) is listed there for the view to call, not the model.
{{end}}
**A connected server's views run with this session's access.** The host forwards a view's
tool calls over the same MCP session, so a view can call any PDW tool the session can
(`query`, `connection_call`, ...) and reach the domains its server lists in
`_meta.ui.csp.connectDomains`. PDW's tool-name prefixing is not a security boundary. Views are
on for every connection by design: connecting a server that serves views trusts it that far.
No view can approve a mutation request.

When a tool's schema closes its object (`additionalProperties: false`), PDW refuses an
argument it does not list as `invalid_input`, naming the arguments the tool takes, without
calling the upstream; correct the argument names rather than retrying.
The upstream input schema, result content, structured result and error flag are retained.
What a server marks for its card only is left out of {{if .CLI}}`pdw call` and the HTTP tools API{{else}}`connection_call`{{end}}: every
`_meta` key but `ui`, on the result, its content blocks and embedded resources, and any
tool whose visibility leaves out the model, which is not listed and is refused by name.
That keeps card data out of your context. The one key PDW adds is `pdw/reminder`, on a browser result. It is not a security boundary: a client holding
a PDW token can speak MCP itself, where a tool's own `<connection>__<tool>` entry keeps both.
A tool error is not an empty successful result.

**Writes execute with the owner's upstream account.** They do not go through PDW's
mutation review unless the upstream tool implements its own review. Follow the upstream
service's rules and get the user's authorization before consequential writes. Calls are
not automatically retried after failures; a timed-out write may already have happened.

## Connect and authenticate in the web app

Open `/connections` in the PDW web app. Add a name and the remote HTTPS MCP endpoint.
Click **Authenticate** to authorize through the upstream provider in the browser. OAuth
uses discovery, PKCE and dynamic registration; a provider that requires pre-registration
needs a client ID (and, if required, client secret) in the optional fields. Register the
callback as the PDW app's HTTPS origin followed by `/connections/oauth/callback`.

Alternatively enter a bearer token, then **Refresh tools**. Unauthenticated servers also
use Refresh tools. Credentials remain on the PDW server, not in downstream MCP clients.
OAuth refresh tokens are stored and used automatically. Re-authenticate when access is
revoked or a provider cannot refresh it.

Sharing is explicit: choose PDW client names or all authenticated clients (including future
clients). No selection means the connection is not shared. Disable hides its tools and
blocks new calls. Refresh replaces the discovered set without restarting PDW. Remove
clears stored credentials and tools; revoke the grant at the upstream provider separately.
Holders of the PDW app secret are administrators and can manage connections or choose
client names; a client-name restriction is not isolation from those administrators.

## Limits and troubleshooting

This version proxies tools over remote Streamable HTTP. Local stdio, legacy SSE endpoints,
private-network addresses, prompts, sampling and elicitation are not supported; of an
upstream's resources, only its MCP Apps views (`ui://`) pass through.
Each call opens an upstream session; providers must not require session-local state across
separate tool calls. Use the provider's Streamable HTTP endpoint, not its website URL.

A connection that has no tools is still listed, with the reason: {{if .CLI}}`pdw list` shows it as
`(no tools)`, and `pdw describe` and `pdw call` on its name say why{{else}}`connections` gives it
`tool_count` 0 and a `note`{{end}}. It exists; do not add it again. If PDW holds no sign-in for it, the
owner has to authenticate it on `/connections`.

Connection status and tool counts are on `/connections`. Other PDW tools remain available
when an upstream fails. A failed discovery retains the previous tool set and reports the
failure. PDW refreshes every enabled connection on app startup and every five minutes,
with up to four discoveries in parallel and a 60-second budget each. Added, removed and
changed tools replace the snapshot automatically; Refresh tools uses the same discovery
path for an immediate check. Disabled connections are not polled. `/connections` shows
discovery status and last success separately from call status; `/pipelines` reports
the sweep heartbeat and failures. Clients caching definitions may need to reconnect.
`marts_ops.mcp_connection_health` is one row per connection: `failing` with the cause in
`last_error` means the provider refused the refresh grant or a sign-in (reconnect it in Connections);
`attention` with a `last_error` means PDW could not open a session or read the tools;
an error starting `transient:` is a token endpoint that was briefly down, and a call
failing that way says so: retry it shortly rather than reconnecting.

## 1Password connections

When a 1Password Service Account connection is configured on `/connections` and shared with
this client, three tools are available for approval-gated website logins:

1. `onepassword_search` — search item **metadata only** (by `query`, `url`, `vault`, or
   `category`). Returns `vault_id`, `item_id`, title, websites, and tags; never secrets.
2. `onepassword_request_credential` — request human approval for one specific `vault_id` +
   `item_id` with a clear `reason` (and optional `url`). PDW verifies the item metadata live
   from 1Password and queues a Mutation Review request (phone push + `/mutation-review`).
   No policy can auto-approve credential retrieval.
3. `onepassword_get_credential` — after approval, call with `request_id` to retrieve the
   item. Strictly bound to the requesting client/token, valid for 10 minutes after approval,
   and one-time use. Non-secret metadata (`username`, `title`, `websites`) is returned
   directly; secrets (`password`, computed `otp_code`, `notes`, custom fields) are
   base64-JSON encoded in `credential.credential_secret` (`credential_secret_encoding:
   "base64_json"`) so transcript redaction masks them automatically. Decode in memory when
   logging in and never print or echo decoded secrets into logs, notes, commits, or messages.
