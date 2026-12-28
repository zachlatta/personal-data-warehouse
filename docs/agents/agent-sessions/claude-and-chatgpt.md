# Claude Desktop and ChatGPT sessions

Part of [agent-sessions.md](../agent-sessions.md). Start at [AGENTS.md](../../../AGENTS.md).

## Claude Desktop Sessions (claude.ai)

Captures normal Claude conversations from the Claude Desktop app so they're queryable in
the warehouse alongside the agent-CLI sources. They land in the source-owned
`base_claude_desktop.events` raw table and are also exposed through `marts_ai_conversations.events`,
`marts_ai_conversations.sessions`, and `timeline.search_text()`, normalized by
`claude_desktop_event_row` in `agent_sessions_drive_ingest.py`.

Unlike Claude Code/Codex/OpenClaw, **the desktop app keeps no transcripts on disk** - it is a
claude.ai wrapper; conversations live server-side. So this source is **authed clientside, polled
serverside**:

- **Clientside auth (native Go in the `pdw` CLI - all local-machine logic lives in the CLI, not
  Python):** `pdw ingest claude-desktop` decrypts the desktop app's `sessionKey` cookie (Chromium
  cookie store + macOS Keychain AES key) and pushes the session credential
  (`account`/`session_key`/`org_id`) to the app's HMAC-signed `/ingest/claude-desktop/credential`
  endpoint. Implementation: `app/cmd/pdw-cli/claudedesktop.go` (Keychain via `security`, cookie DB
  via the macOS-bundled `sqlite3`, AES/PBKDF2 from the Go stdlib). `--dry-run` prints what would be
  pushed without contacting the app.
- **App credential endpoint (Go):** `app/internal/server/credential_ingest.go` verifies the same
  object-upload HMAC as the other ingest endpoints and upserts the credential into the
  `private.claude_desktop_credentials` Postgres table (keyed by account). Registered in `NewMux`
  whenever `POSTGRES_DATABASE_URL` is set.
- **Serverside poller (Dagster):** `defs/claude_desktop_client.py` - the `claude_desktop_client`
  asset + `claude_desktop_client_keepalive_sensor` (5-min cadence) read the credential from
  Postgres and poll the claude.ai API (`personal_data_warehouse_claude_desktop/{api,sync,state}.py`).
  The `sessionKey` alone authenticates the API, so it works from prod's IP - no Cloudflare cookies
  needed. It fetches conversations changed since the per-conversation `updated_at` cursor
  (`ops.claude_desktop_conversation_state`, Postgres-durable) and ships one `conversation` header line +
  one `message` line per turn through the SAME `/ingest/agent-sessions/batch` path as the other
  agent sources. Re-shipping a whole conversation when it gains a turn is cheap (warehouse dedupes
  by `(source, session_id, event_uuid)` into `base_claude_desktop.events`).

The `sessionKey` rotates ~monthly; the desktop app refreshes it, and the clientside LaunchAgent
re-pushes it hourly so the server's copy stays fresh.

**The poller's verdict is on the credential row, and it is the only heartbeat that means
anything.** Until 2026-09-10 the row's `updated_at` was `pipeline_health`'s run heartbeat,
and the hourly push kept it fresh — so the poller failed **3,450 times** between 08-29 and
09-10 (`claude.ai returned 403`, a dead desktop login) with one identical red Dagster run
every five minutes while `marts_ops.pipeline_health` read `ok` and only
`marts_ops.mart_view_health` noticed, eleven days later, that `marts_ai_conversations` had
gone quiet. A 401/403 is now `ClaudeAiAuthError`; the poller records it on
`private.claude_desktop_credentials` (`status = action_required`, `error`,
`rejected_session_sha256`, `rejected_at` — columns `ensure_claude_desktop_tables` adds
beside the Go pusher's DDL), `pipeline_health` reads that status, and the keepalive sensor
sits out the exact rejected key for an hour per probe, resuming the moment a different key
is pushed. The repair is a human one: open the Claude Desktop app on the Mac, sign in, and
the hourly `claude-desktop-auth` LaunchAgent pushes the new key — a push that *succeeds*
with the old cookie is not evidence the cookie works, which is exactly what the 12 days of
green looked like.

Env: `CLAUDE_DESKTOP_ACCOUNT` (keys the credential + cursor; falls back to
`AGENT_SESSIONS_ACCOUNT`/`APPLE_MESSAGES_ACCOUNT`/`VOICE_MEMOS_ACCOUNT`/`GMAIL_ACCOUNTS[0]` - must
match between the clientside push and the serverside poller), `CLAUDE_DESKTOP_ENABLED` (default on;
set `0` to pause the poller), `CLAUDE_DESKTOP_ORG_ID` (override the org from the cookie),
`CLAUDE_DESKTOP_BASE_URL` (default `https://claude.ai`), and clientside-only
`CLAUDE_DESKTOP_COOKIES_PATH` / `CLAUDE_DESKTOP_KEYCHAIN_SERVICE` / `CLAUDE_DESKTOP_KEYCHAIN_ACCOUNT`.

> End-to-end depends on the **app** (`/ingest/claude-desktop/credential` + `/ingest/agent-sessions/batch`)
> and **prod Dagster** (the poller + the `claude_desktop_event_row` reader) both running `main`. Land
> and deploy code on both before relying on the LaunchAgent. The serverside poller is unofficial-API
> access to claude.ai; treat it like the WhatsApp linked-device client (small ToS/account risk).

### Local Claude Desktop Auth Scheduler

The Mac with the Claude Desktop app pushes the credential through a user LaunchAgent:

- LaunchAgent label: `com.zachlatta.personal-data-warehouse.claude-desktop-auth`
- Installed plist: `~/Library/LaunchAgents/com.zachlatta.personal-data-warehouse.claude-desktop-auth.plist`
- Checked-in plist template: `ops/launchd/com.zachlatta.personal-data-warehouse.claude-desktop-auth.plist`
- Wrapper script: `bin/claude-desktop-auth-launchd` (sources the repo `.env`, then runs
  `pdw ingest claude-desktop`; the Go command does not load `.env` itself)
- Run cadence: every 3600 seconds with `RunAtLoad`
- Main run log: `~/Library/Logs/personal-data-warehouse/claude-desktop-auth.run.log`
- Heartbeat file: `~/Library/Logs/personal-data-warehouse/claude-desktop-auth.heartbeat`
- Status helper: `bin/claude-desktop-auth-status`

Inspect or repair it:

```bash
bin/claude-desktop-auth-status
launchctl kickstart -k gui/$(id -u)/com.zachlatta.personal-data-warehouse.claude-desktop-auth
tail -80 ~/Library/Logs/personal-data-warehouse/claude-desktop-auth.run.log
pdw ingest claude-desktop --dry-run   # verify cookie decryption without pushing
```

Install / reinstall the plist after editing the template:

```bash
cp ops/launchd/com.zachlatta.personal-data-warehouse.claude-desktop-auth.plist ~/Library/LaunchAgents/
launchctl bootout gui/$(id -u)/com.zachlatta.personal-data-warehouse.claude-desktop-auth 2>/dev/null || true
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.zachlatta.personal-data-warehouse.claude-desktop-auth.plist
launchctl enable gui/$(id -u)/com.zachlatta.personal-data-warehouse.claude-desktop-auth
```

If `pdw ingest claude-desktop` fails reading the Keychain or cookie store, macOS Full Disk Access
is likely blocking the background process from
`~/Library/Application Support/Claude/Cookies` or the `Claude Safe Storage` Keychain item. Grant
Full Disk Access to `/bin/zsh` and the `pdw` binary (`~/.local/bin/pdw`), then kickstart again.
pdw's grant survives self-updates only because release binaries are signed with the stable
identity — see
[pdw CLI Full Disk Access vs self-updates](../local-uploaders.md#pdw-cli-full-disk-access-vs-self-updates-macos);
if it breaks, make sure a signed release build is installed (`pdw update --force`).

### Why the ChatGPT session expires, and the hourly auth LaunchAgent

**The ChatGPT credential dies exactly 10 days after capture, by construction.** The
`accessToken` is an RS256 JWT with `exp - iat = 864000s`, and ChatGPT mints it **only during
a browser sign-in**. Replaying the captured cookie at `/api/auth/session` returns *that same
cached token forever* - measured 2026-08-22, twelve days after capture and two days after the
token's own expiry, chatgpt.com still returned the token issued at capture time, even when the
rotated `Set-Cookie` was honored and replayed across consecutive calls. Nothing server-side
renews it. The 2026-08 cycle is the shape to recognize: published 08-10 11:17:30, 286 green
polls/day for ten days, first failure 08-20 12:20 - one sensor tick after the JWT expired.
Do not go looking for rate limits, IP binding, or a flaky cookie; check `token_expires_at`
in `private.chatgpt_sessions` first.

Two mechanisms follow from that:

- **`chatgpt-auth`, an hourly LaunchAgent** (below) re-publishes the browser's session, so the
  server's copy is never staler than the browser's. **Chrome renews the token by itself** as
  long as it stays running and signed in - porygon's Chrome re-minted at 2026-08-20 11:36:10,
  nineteen minutes after the previous token expired at 11:16:47, with nobody at the keyboard.
  Hourly re-publishing plus a permanently-running Chrome is therefore hands-off. What it cannot
  survive is Chrome being quit or signed out for ten days: the agent will then faithfully
  republish a token that is already dead.
- **An early warning instead of a silent stop.** Every successful poll writes the token's real
  expiry to `private.chatgpt_sessions.token_expires_at`; within two days of it the credential
  reads `action_required` on `/pipelines` **while polling continues** (it never sets
  `expired_at`, which is the separate "rejected, stop polling" mark). `publish-session` prints
  the same warning to stderr, so it lands in the agent's run log and in
  `bin/chatgpt-auth-status`.

**chatgpt.com is behind a Cloudflare managed challenge.** Plain `requests`/`urllib` gets a 403
with `cf-mitigated: challenge`; the identical cookie under `curl_cffi` Chrome impersonation gets
a 200 (measured from the prod host, 2026-08-22). `ChatGPTBackendClient` therefore defaults to a
`curl_cffi` session, exactly like `personal_data_warehouse_claude_desktop.api`. Never "simplify"
it back to `requests` - the symptom is an opaque `ChatGPTAuthError: session expired`, because a
403 is classified as an auth failure.

- LaunchAgent label: `com.zachlatta.personal-data-warehouse.chatgpt-auth`
- Installed plist: `~/Library/LaunchAgents/com.zachlatta.personal-data-warehouse.chatgpt-auth.plist`
- Checked-in plist template: `ops/launchd/com.zachlatta.personal-data-warehouse.chatgpt-auth.plist`
- Wrapper script: `bin/chatgpt-auth-launchd` (sources the repo `.env`, then runs
  `pdw chatgpt publish-session --non-interactive`)
- Run cadence: every 3600 seconds with `RunAtLoad`
- Main run log: `~/Library/Logs/personal-data-warehouse/chatgpt-auth.run.log`
- Heartbeat file: `~/Library/Logs/personal-data-warehouse/chatgpt-auth.heartbeat`
- Status helper: `bin/chatgpt-auth-status`

**It runs on porygon**, whose Chrome holds the chatgpt.com login and stays running around the
clock - which is exactly what keeps the token renewing. A laptop that sleeps or quits Chrome is
a worse host, even though `publish-session` works there too (crobat's Chrome `Profile 1` also
has the login). Whichever Mac hosts it, that Mac's Chrome must stay running and signed in.

```bash
bin/chatgpt-auth-status
launchctl kickstart -k gui/$(id -u)/com.zachlatta.personal-data-warehouse.chatgpt-auth
tail -80 ~/Library/Logs/personal-data-warehouse/chatgpt-auth.run.log
pdw chatgpt publish-session --dry-run   # verify cookie decryption without publishing
```

Install / reinstall the plist after editing the template:

```bash
cp ops/launchd/com.zachlatta.personal-data-warehouse.chatgpt-auth.plist ~/Library/LaunchAgents/
launchctl bootout gui/$(id -u)/com.zachlatta.personal-data-warehouse.chatgpt-auth 2>/dev/null || true
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.zachlatta.personal-data-warehouse.chatgpt-auth.plist
launchctl enable gui/$(id -u)/com.zachlatta.personal-data-warehouse.chatgpt-auth
```

The agent reads the browser's "Chrome Safe Storage" keychain item through `/usr/bin/security`,
so it needs the login keychain auto-unlocked by loginwindow **and** an ACL that says **Always
Allow** (plain "Allow" is one-shot and the next tick fails). Grant it once by running
`pdw chatgpt publish-session` from a GUI-attached terminal on that Mac and clicking Always
Allow; on porygon this grant is already in place, and the sibling `claude-desktop-auth` agent
proves the launchd session can read the keychain there. When it later fails, decode
`security`'s exit status before theorising - 36 is
"cannot prompt" and says nothing, 51 on *every* item means the login keychain password
diverged from the account password. This is a keychain problem, not TCC: TCC fails on a file
path with `Operation not permitted`.

Claude Desktop SQL starting points are `base_claude_desktop.events` for raw rows and
`marts_ai_conversations.events` / `marts_ai_conversations.sessions` filtered to
`source = 'claude_desktop'` for unified querying (one `meta` row per conversation carrying the
title/model, then `user`/`assistant` rows per turn; `session_id` is the claude.ai conversation
uuid). Free-text is in `timeline.search_text()` under `source = 'agent_session'`.

## ChatGPT (consumer) - server-side backend poll

Normal ChatGPT conversations (the consumer product, not the API) land in the source-owned
`base_chatgpt.events` raw table (`source = 'chatgpt'`), alongside the other AI conversation sources,
and roll up through `marts_ai_conversations.sessions` with free-text in `timeline.search_text()`
(`subsource = 'chatgpt'`).

Why this one is different: the **ChatGPT desktop app** (`~/Library/Application Support/com.openai.chat`)
stores conversations **encrypted** (`conversations-v3-*/*.data`), and both the decryption key and
the app's auth token live in the macOS **data-protection keychain** under OpenAI's team access
group (`2DC432GLL2.com.openai.chat`). That is an `errSecMissingEntitlement` wall: a code-signing
check on the calling binary, not a user-consent gate, so no local helper can read them. We
therefore do **not** read the desktop app. Instead the warehouse polls ChatGPT's backend API
**server-side** using a chatgpt.com **web session** captured from a browser.

Two pieces:

- **Client-side setup (manual, interactive): `pdw chatgpt publish-session`.** Reads the
  chatgpt.com session cookie from a local Chrome-family browser (Chrome/Brave/Edge/Arc; auto-detected
  or `--browser`), decrypting it with the browser's *legacy*, consent-readable "<Browser> Safe
  Storage" keychain item (a one-time "allow" prompt); see `app/internal/browsersessions/chatgpt`
  (native Go — the Python `chatgpt_cookies.py` is gone). It validates the
  session against `/api/auth/session`, then POSTs the full cookie header (HMAC-signed, like every
  other ingest) to the app endpoint `POST /ingest/chatgpt/session`, which upserts it into Postgres
  `private.chatgpt_sessions` (`app/internal/chatgptsession`). The cookie never goes to Drive. Re-run
  this whenever the server reports the session expired. Flags: `--account` (defaults through the
  same account fallback), `--session-key`, `--dry-run`.
- **Server-side poll (Dagster): `chatgpt_backend_ingest` asset + `chatgpt_backend_ingest_sensor`.**
  The sensor fires every `CHATGPT_POLL_INTERVAL_SECONDS` (default 300) once a session is published
  (it *skips* with a "run publish-session" reason before first setup, so a missing session never
  floods failures). The asset reads the stored session, exchanges it for a short-lived `accessToken`
  (`chatgpt_backend.py`), walks `backend-api/conversations` newest-first, fetches each conversation
  whose `update_time` is newer than the per-conversation watermark in `ops.chatgpt_conversation_sync`,
  and normalizes the message tree via `chatgpt_conversation_to_event_rows`
  (`agent_sessions_drive_ingest.py`; depth-first `seq`, `tool`/`tool_use` detection, `model_slug`,
  reasoning -> `thinking`). Re-ingest is idempotent in `base_chatgpt.events` (PK
  `source,session_id,event_uuid`).

**Fail-loud / self-heal:** when the session is rejected (logout/expiry), the backend client raises
`ChatGPTAuthError`, the asset re-raises it with *"run `pdw chatgpt publish-session`"* and the run
goes **red** in monitoring; never a silent skip. The fix is one local re-run of publish-session.

Prod config (Coolify, on the **Dagster** deployment): ChatGPT polling is enabled by default once
an account label is available (`CHATGPT_ACCOUNT`, falling back to the agent-sessions/gmail
account); `CHATGPT_CLIENT_ENABLED=0` pauses it. Optional:
`CHATGPT_POLL_INTERVAL_SECONDS`, `CHATGPT_PAGE_SIZE`, `CHATGPT_MAX_CONVERSATIONS_PER_RUN` (bound a
first backfill), `CHATGPT_SESSION_KEY`, `CHATGPT_BASE_URL`. The **app** auto-exposes
`/ingest/chatgpt/session` whenever it has Postgres; no extra config. This is an unofficial API
(same ToS/ban-risk class as the WhatsApp client); it reads only the configured account. ChatGPT SQL
starting points: `base_chatgpt.events` plus `marts_ai_conversations.events` /
`marts_ai_conversations.sessions` filtered to `source = 'chatgpt'`, and `private.chatgpt_sessions`
(credential) / `ops.chatgpt_conversation_sync` (per-conversation watermark).
