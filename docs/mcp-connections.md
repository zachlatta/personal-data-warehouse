# MCP gateway connections

The PDW web app's `/connections` page manages remote MCP connections. Each has an
immutable name and HTTPS endpoint, access policy, encrypted OAuth/bearer credentials,
and a discovered tool snapshot. Tools appear on both `/mcp` and `/api/tools` (therefore
`pdw list`, `pdw describe`, and `pdw call`) as `<connection>__<tool>`.

## Operator setup

The existing application database and `PDW_SECRET_TOKEN` are required. Set `PDW_API_URL`
(or its older name `MCP_BASE_URL`) to the external HTTPS origin, including when a reverse proxy terminates TLS. Upstream
OAuth callbacks use `/connections/oauth/callback`. No additional service or deployment
is required. The Go app provisions its table on first use; Python's health provisioning
also creates it so the warehouse inventory stays complete.

Configuration is in the catalogued private MCP connection table, denied to the query role.
The payload is AES-GCM encrypted with a domain-separated key derived from
`PDW_SECRET_TOKEN`, with the connection name as associated data. Back up that secret
separately from the database. **Rotating it requires reconnecting the upstream accounts**;
old encrypted rows must be removed by an administrator before they can be recreated.
Never print their payloads, tokens, authorization codes, or secrets. The proxy logs no
upstream result bodies, and the existing HTTP logger records paths without query strings.

The admin API requires the existing named static bearer, never a downstream OAuth token.
A static-bearer holder is already a PDW administrator. Client names on static-bearer calls
are self-selected; the allowlist is not a security boundary against other administrators.
OAuth clients' names are bound into signed PDW access tokens.

## Authentication and network boundary

OAuth discovery verifies the protected resource and issuer, requires PKCE S256, and uses
public-client dynamic registration or entered pre-registration credentials. One-time
state is bound to an HttpOnly, Secure, SameSite=Lax browser cookie, expires in ten minutes,
and is consumed on exchange. Tokens and pending state survive app restarts. Refresh and
connection updates serialize through a Postgres row lock, including across app processes.
PDW access tokens are never forwarded upstream; each upstream uses only its own token.
Registration accepts any 2xx carrying a `client_id` (Robinhood answers 200, not RFC 7591's
201), and a refusal reports the upstream's own `error` and `error_description`.

**Loopback sign-in.** Some providers hand every dynamically registered client one shared
client ID whose redirect allowlist holds only local clients' addresses; Robinhood's banking
MCP refuses PDW's callback with "Mismatching Redirect URI" *after* consent. A connection
added with **Sign in through a localhost loopback redirect** (`"loopback": true` on create)
registers and redirects to `http://127.0.0.1:8976/callback` instead, the shape mcporter
uses. Nothing listens there; the owner pastes that address into the web page, which posts
it to `POST /api/connections/<name>/complete {"url": ...}`. The authenticated admin API
replaces the browser cookie as the flow's binding: the pasted state must be the pending
loopback flow of that connection, PKCE keeps a code taken from the dead page useless, and
the state is consumed on exchange. Web-callback flows cannot be finished by pasting, and
loopback connections refuse the phone app's flow.

Outbound HTTP requires HTTPS, rejects redirects, disables ambient HTTP proxies, validates
all DNS answers and dials a validated public address directly. This applies to MCP,
metadata, registration and token requests. Loopback, private, link-local, CGNAT and reserved
addresses are rejected. The gateway cannot be used to reach the host's internal services.
One exception, off by default: `PDW_MCP_TAILNET_HOSTS` (comma-separated hostnames, e.g.
`porygon.example.ts.net`) lets exactly those names resolve to Tailscale addresses
(100.64.0.0/10 except 100.100.100.0/24, and fd7a:115c:a1e0::/48), for MCP servers kept off
the public internet. HTTPS is still required (Tailscale Serve certificates work).
Bearer credentials are attached only to the exact configured MCP endpoint.

## Scope and failure behavior

This is a tool gateway, not a sync source. No proxied content lands on the timeline.
Sharing includes write tools, with the upstream provider's permissions and review semantics;
PDW's own mutation-review flow does not intercept them. Tools are hidden until explicitly
shared with named clients or all authenticated PDW clients. Disable/remove recheck at call
time, including for stale client tool lists. Calls already executing cannot be undone.

The Go proxy discovers tools on app startup and every five minutes for every enabled
connection, whether shared or private. Up to four independent discoveries run concurrently;
a failure retains that connection's previous snapshot and does not stop the others.
Authentication and Refresh tools use this same discovery path for immediate refreshes.
Each successful discovery replaces the complete set, including removals and changed schemas,
bounded to 1,000 tools per connection. Disabled/deleted connections are not polled.
No separate scheduler or environment variables are required. Shutdown cancels discovery.
The five-minute interval keeps tool changes current without polling on user requests.

Discovery status and last-success time are separate from call status on `/connections`.
Each completed sweep (including an empty sweep) records the existing app heartbeat in
`ops.uploader_heartbeats` for the `mcp_proxy` pipeline. Partial failures name the failed
connections without exposing credentials or upstream bodies. `marts_ops.pipeline_health`
and `/pipelines` detect failures and a stopped refresher (10-minute run expectation,
matching the health collector's observation interval). No new database objects are needed.
Calls and discovery have a 60-second budget, responses are capped at 32 MiB, and calls
are not automatically retried.
Results preserve MCP content blocks, structured content and `isError`. An ambiguous failed
write must be checked upstream, not blindly repeated. The original tool set survives a
failed refresh. A failed connection-store read leaves built-in PDW tools available.

The first version supports remote Streamable HTTP tools, not local subprocesses, legacy
SSE transports, resources/prompts, sampling/elicitation, subscriptions or upstream state
shared between tool calls. Each tool call uses a fresh upstream session. Clients that
cache tool lists need to reconnect after adding or changing connections.

Reference: [MCP authorization](https://modelcontextprotocol.io/specification/2025-11-25/basic/authorization).

## 1Password connections

`/connections` also manages 1Password Service Account connections via the official pure-Go
WASM SDK (`github.com/1password/onepassword-sdk-go`). No extra container, daemon, or `op`
CLI binary is required.

### Operator setup

1. In 1Password.com, open **Developer → Service Accounts** and create a new Service Account
   with **read-only** access to only the vault(s) you want agents to discover.
2. Copy the generated Service Account token (`ops_…`).
3. Open `/connections` in the PDW web app (signed in with `PDW_SECRET_TOKEN`), add a
   1Password connection with a name (e.g. `personal`), the token, an optional comma-separated
   vault allowlist, and the allowed PDW client names (or all authenticated clients).
4. Click **Add 1Password connection** (or **Test connection**) to verify the token and view
   the accessible vaults.

Configuration is stored in `private.onepassword_connections` (denied to `pdw_query`),
AES-GCM encrypted under a domain-separated key derived from `PDW_SECRET_TOKEN` with the
connection name as associated data (`PreviousSecretToken` rotation reseals rows on startup).
All `/api/connections/onepassword` management endpoints require the master secret
(`ScopeRoot`) and return `Cache-Control: no-store`; the token is never returned by any API
or logged, and upstream errors are redacted before storage or display.

### Approval-gated agent workflow

Shared clients receive three tools on both `/mcp` and `/api/tools` (`pdw call`):

- `onepassword_search`: lists/searches **non-secret item metadata only** (vault, `item_id`,
  title, category, website URLs, tags) across allowed vaults. Never fetches passwords or OTP
  codes.
- `onepassword_request_credential`: verifies the target vault and item live against
  1Password metadata (so the reviewer sees authoritative titles and URLs, never agent-spoofed
  labels) and queues a `onepassword.get_credential` request in PDW Mutation Review (triggering
  phone push notifications, `/mutation-review`, and inline MCP Apps review). No mutation
  policy can ever auto-approve it.
- `onepassword_get_credential`: after explicit human approval, lets **only the original
  requesting token/client** retrieve the item **once** within 10 minutes of approval.
  Non-secret metadata (`username`, `title`, `vault_id`, `websites`) is returned directly;
  all secret values (`password`, computed `otp_code` — never the raw `otpauth://` seed —
  `notes`, and custom fields) are base64-JSON encoded inside `credential.credential_secret`
  (`credential_secret_encoding: "base64_json"`) so PDW's existing transcript redaction
  boundary masks 100% of secrets if the tool result is ingested into agent-session storage,
  timeline, or search. Retrieval atomically consumes the approval and records only a
  non-secret audit receipt (`retrieved_at`, `retrieved_by`, `vault_id`, `item_id`), with
  `LogOutput() == false` and `Cache-Control: no-store`.
