

```markdown
# personal_data_warehouse

This project syncs Gmail mailbox data, Google Calendar events, Google and Apple Contacts, Slack
data, WHOOP health data, Apple Notes, Apple Messages, Voice Memos, and Plaid-backed personal
finance data into Postgres through Dagster.

Current ingestion path:

- Gmail mailboxes are synced with the Gmail API using per-account OAuth tokens.
- The first run does a full mailbox sync.
- Later runs are incremental via Gmail `history.list`.
- If Gmail expires the saved history cursor, the sync falls back to a full resync for that mailbox.
- Google Calendar events use the same per-account Google OAuth tokens.
- Calendar first runs do a full event sync, then later runs use Google Calendar `syncToken`.
- If Calendar expires the saved sync token (HTTP 410), or the token returns no change while
  `events.list(updatedMin=...)` lists an event newer than the warehouse's newest, the sync runs a
  full resync for that calendar. `ops.google_calendar_sync_state` then reads `resynced` with the
  reason for a day, which `/pipelines` shows as `attention`.
- Google Contacts syncs intentionally saved contacts for configured Google accounts through the
  People API. It mirrors source cards with raw JSON payloads, sync tokens, and tombstones; it does
  not import Gmail autocomplete/Other Contacts or infer people across sources.
- Voice Memos use a two-stage path: a local macOS uploader posts audio files and JSON metadata
  to the app's `/ingest/...` endpoints; the app writes Google Drive inbox objects, then Dagster
  ingests those metadata into Postgres.
- Google Recorder recordings from the Pixel use the same shape from the phone itself: a Magisk
  service runs `pdw ingest google-recorder` as root seconds after Recorder saves a recording,
  and Dagster promotes them into `base_google_recorder.recordings`.
- Pixel photos use the shared photo path from the phone itself: a Magisk service runs
  `pdw ingest android-photos` as root seconds after a shot or screenshot, posting the
  file and a photo envelope to `/ingest/photos/*`; Dagster promotes them into
  `base_android_photos.files`, and photo identity merges them with every other photo source.
- Mac screenshots use the shared photo path too: a LaunchAgent on each Mac runs
  `pdw ingest mac-screenshots`, posting each original file to `/ingest/photos/screenshot`,
  where the app refuses one that shows a password, a token or a login code; Dagster promotes
  the rest into `base_mac_screenshots.files`.
- Apple Notes use the same two-stage local Mac path: a LaunchAgent snapshots the local Notes
  SQLite store, posts immutable note revision payloads to the app, and Dagster ingests the
  app-written Drive objects.
- Apple Messages use the same local Mac app-ingest path: a LaunchAgent snapshots `chat.db`,
  posts compressed message batches plus bounded attachment backfill objects to the app, and
  Dagster ingests them into normalized Postgres tables.
- Apple Contacts use that app-ingest path too: a LaunchAgent snapshots every local and account
  Address Book store, posts changed contacts and tombstones, and Dagster merges them with Google
  Contacts in the canonical `marts_contacts.contacts` view.
- WHOOP syncs read-only health data through the WHOOP v2 OAuth API: profile, body measurements,
  cycles, recovery, sleep, and workouts land in source-owned `whoop.*` Postgres tables.
- Plaid uses an interactive local Link flow to authorize personal institutions. Access tokens stay
  in the private Postgres schema; a Dagster asset incrementally syncs account/balance,
  transaction, investment, and liability data into the source-owned `plaid` schema.

## CLI: `pdw`

`pdw` is the command-line client for the warehouse's HTTP API. Install
the latest release with:

```bash
curl -fsSL https://personal-data-warehouse.zachlatta.com/cli/install.sh | sh
```

The app serves the script (`app/internal/clirelease/install.sh`) with its own
URL filled in. It detects your OS/architecture, downloads the matching binary
from the latest GitHub release *through the app* (`/cli/release/latest` and
`/cli/release/download/<tag>/<asset>`, a proxy that passes only the pdw-cli
tarballs and `SHA256SUMS`), verifies it against `SHA256SUMS`, and installs it
as `pdw` in `/usr/local/bin` (or `~/.local/bin` if that's not writable). If the
install directory isn't on `PATH`, it appends an `export` line to your
shell's rc file (`~/.zshrc`, `~/.bashrc`/`~/.bash_profile`,
`~/.config/fish/config.fish`, or `~/.profile`) — re-runs are idempotent
thanks to a marker comment. Override with `PDW_INSTALL_DIR=/some/dir`,
or pin a version with `PDW_VERSION=pdw-cli/v0.1.0`. The install never talks
to GitHub itself, because GitHub's API refuses many datacenter and agent-sandbox
IPs. (The legacy `PDW_CLI_*` names still work, and the
GitHub release/tag artifacts keep the `pdw-cli` name so binaries installed
before the rename can still self-update.)

After installing:

```bash
pdw          # the brief agent guide (also `pdw readme`, `pdw readme full|<topic>`); no login needed
pdw login    # interactive: stores API URL + token in ~/.config/pdw/config.json
pdw list     # confirms the connection works
pdw search 'offer letter signed start date'
pdw context '<ref from a hit>'      # the thread / chat / channel around it
pdw sql -q 'Find offer letters' "SELECT * FROM timeline.search_text('offer letter', 50)"
pdw update   # later: self-updates to the newest release
```

See [`app/README.md`](app/README.md) for the full command reference.

### Searching by attention tier

Every `timeline.events` row carries a `priority`. Its meanings and the intended
uses of the single scope parameter are generated from the warehouse catalog:

<!-- BEGIN GENERATED TIMELINE PRIORITY CONTRACT -->
<!-- Generated by scripts/generate_go_warehouse_catalog.py; do not edit by hand. -->

| tier | what it means | typical rows |
| --- | --- | --- |
| `self` | Zach initiated it | his sent mail and messages, his notes, photos and voice memos, his agent sessions and the turns he typed into them, his own calendar events, his workouts, even WHOOP-detected ones, and his card purchases and payments |
| `direct` | a real person reaching him directly | DMs, email addressed to him, voicemails left for him, small group threads, big group chats for the week he takes part in them, a real `<@id>` ping, and replies in a thread of his that are conversation rather than announcements |
| `cc` | real-people activity he is peripheral to | cc'd mail, private team channels he sits in, big group chats he is not taking part in that week, replies under his channel-wide broadcasts, people talking about him in public, and others editing a file he owns |
| `noise` | bulk or automated traffic, including the untargeted public community firehose | newsletters, bots, CI/system notices, auto-created/deleted/declined calendar events, health telemetry, and public community chatter not aimed at him, member or not |
| `background` | the warehouse's own machinery and other people's background work | enrichment runs, mutation workers, contact-card churn, model answers and tool output in agent sessions, orchestrated (orchestrator-spawned) agent sessions, and Drive files other people change |

**Scope selection guide** — use the single `priorities` mechanism; do not add a competing scope flag:

| intent | priorities | why |
| --- | --- | --- |
| attention or correspondence | `self,direct,cc` | Use the three attention tiers to leave out bulk and background traffic. |
| Zach's own acts or words | `self` | Use self for actions Zach took and words he wrote. |
| prior agent conclusions | `self,background` | Include background because model answers and tool output live there while Zach's prompts live in self. |
| notifications, CI, or telemetry | `noise` | Use noise when automated traffic is the subject rather than a distraction. |
| broad topical discovery or uncertain scope | `all tiers (omit the filter)` | Omit the filter and search all tiers when recall matters or the relevant tier is unknown. |

The default scope is **all tiers**; no priorities filter is applied. `unclassified` is not a sixth tier: the fail-loud sentinel and column default, never valid in steady state; its presence is a bug. It describes rows whose adapter classification did not run and is accepted only so an outage can be found.
<!-- END GENERATED TIMELINE PRIORITY CONTRACT -->

Scoping to priority is usually the difference between an answer and the whole
corpus; bulk traffic otherwise dominates many attention-oriented searches.

The filter is the same one on every surface — `priorities`, a `text[]` of tiers — and an
unknown token raises with the valid list instead of silently searching everything:

```bash
pdw search --priority self,direct 'budget approval'
```

```sql
SELECT * FROM timeline.search_text('budget approval', 20, priorities => ARRAY['self','direct']);

SELECT occurred_at, priority, source, actor, title, snippet
FROM timeline.events
WHERE priority IN ('self', 'direct', 'cc')
  AND occurred_at >= now() - interval '1 day'
ORDER BY occurred_at DESC LIMIT 100;
```

The `search` tool takes it as `"priorities": ["self","direct"]`, and every hit carries its own
`priority` column so a filtered search can show its work. `search_text` /
`search_text_exact`'s named parameters are exactly `max_results`, `sources`, `since` and
`priorities`; anything else is an invented name and raises.

`unclassified` is a sixth enum label and is **not a tier**: it is a fail-loud sentinel for
rows the sync has not classified yet, and it must never appear in steady state. The filter
accepts it — scoping a search to it is how a classification outage is found — but a row that
comes back `unclassified` means an adapter's classification did not run, so the answer is
wrong rather than merely incomplete. See
[Timeline priority tiers](AGENTS.md#timeline-priority-tiers).

## Dependency Management

This repo uses [`uv`](https://docs.astral.sh/uv/).

Install dependencies:

```bash
uv sync
```

Run commands through the managed environment:

```bash
uv run pytest
uv run dg dev
```

`uv run pytest` is the canonical full local verification command. If
`POSTGRES_DATABASE_URL` is unset, pytest provisions the extension-complete
warehouse Postgres image itself: outside CI (and in GitHub CI via
`PDW_TEST_PG_PERSISTENT=1`), a persistent tmpfs container reused across runs
(its templates are built once and collected when stale); under plain `CI` or
with `PDW_TEST_PG_EPHEMERAL=1`, an ephemeral on-disk container per run that is
removed afterward. An explicitly configured test URL is reused. `bin/pytest-fast`
runs only the tests whose recorded inputs changed, as an inner loop. GitHub runs
the same suite as parts on separate machines, and the `Contract suites` job fails
unless every test ran in exactly one of them; see
[docs/agents/test-runner.md](docs/agents/test-runner.md).
The same command builds or reuses the managed agent image and runs the real
subscription smokes when logged in, skipping them when the provider login is
missing or expired. Log in and run them on purpose with (use `claude` instead
when `AGENT_PROVIDER=claude`):

```bash
uv run personal-data-warehouse-agent-auth login codex
uv run pytest tests/test_agent_runner_live.py -k subscription
```

The Codex smokes can instead use a model gateway that holds the login, so the test
host needs none: see [the live agent tests](docs/agents/test-runner.md#the-live-agent-tests).

For a deliberately faster iteration that excludes Postgres and Docker/agent
integrations, run `uv run pytest --unit-only`. Missing environment variables are
never an implicit opt-out. A production database URL is neither necessary nor
recommended for tests.

## Required Environment

For running the warehouse services and source syncs, add these to `.env`:

```bash
POSTGRES_DATABASE_URL=...
GMAIL_ACCOUNTS=zach@zachlatta.com,zach@hackclub.com
```

Optional:

```bash
GMAIL_DOMAIN_HACKCLUB_COM_OAUTH_CLIENT_SECRETS_JSON_B64=...
GMAIL_DOMAIN_ZACHLATTA_COM_OAUTH_CLIENT_SECRETS_JSON_B64=...
GMAIL_ZACH_ZACHLATTA_COM_TOKEN_JSON_B64=...
GMAIL_ZACH_HACKCLUB_COM_TOKEN_JSON_B64=...
GOOGLE_ZACH_ZACHLATTA_COM_TOKEN_JSON_B64=...
GOOGLE_ZACH_HACKCLUB_COM_TOKEN_JSON_B64=...
GMAIL_PAGE_SIZE=500
GMAIL_INCLUDE_SPAM_TRASH=true
GMAIL_ATTACHMENT_MAX_BYTES=26214400
GMAIL_ATTACHMENT_TEXT_MAX_CHARS=1000000
GMAIL_ATTACHMENT_BACKFILL_BATCH_SIZE=100
CALENDAR_ACCOUNTS=zach@hackclub.com
CALENDAR_PAGE_SIZE=2500
CALENDAR_EXPANDED_SYNC_LOOKBACK_DAYS=365
CALENDAR_EXPANDED_SYNC_LOOKAHEAD_DAYS=365
CALENDAR_EXPANDED_SYNC_INTERVAL_MINUTES=60
CONTACT_GOOGLE_ACCOUNTS=you@work.example,you@personal.example
CONTACT_PAGE_SIZE=1000
CONTACT_FORCE_FULL_SYNC=false
VOICE_MEMOS_ACCOUNT=you@example.com
PDW_API_URL=https://your-public-pdw-app
PDW_SECRET_TOKEN=<same-secret-as-pdw-app>
VOICE_MEMOS_EXTENSIONS=.m4a,.qta
APPLE_MESSAGES_ACCOUNT=you@example.com
APPLE_MESSAGES_STORE_PATH=~/Library/Messages/chat.db
APPLE_MESSAGES_ATTACHMENT_BYTES_PER_RUN=536870912
APPLE_MESSAGES_ATTACHMENT_COUNT_PER_RUN=200
APPLE_MESSAGES_UPLOAD_WORKERS=4
WHOOP_ACCOUNT=you@example.com
WHOOP_CLIENT_ID=...
WHOOP_CLIENT_SECRET=...
WHOOP_REDIRECT_URI=http://localhost:8080/callback
# Optional one-time bootstrap for an empty database only. Prefer the --install flow below.
WHOOP_TOKEN_JSON_B64=...
WHOOP_PAGE_SIZE=25
WHOOP_INCREMENTAL_LOOKBACK_DAYS=14
WHOOP_MAX_RATE_LIMIT_SLEEP_SECONDS=120
WHOOP_FULL_SYNC_START=2022-01-01T00:00:00Z
```

Notes:

- OAuth client secrets are only needed when running the browser auth flow.
- Use a separate OAuth app per email domain: `GMAIL_DOMAIN_HACKCLUB_COM_OAUTH_CLIENT_SECRETS_JSON_B64` for `hackclub.com`, `GMAIL_DOMAIN_ZACHLATTA_COM_OAUTH_CLIENT_SECRETS_JSON_B64` for `zachlatta.com`, and so on. `GOOGLE_DOMAIN_<DOMAIN_SLUG>_OAUTH_CLIENT_SECRETS_JSON_B64` is also supported.
- The legacy global `GMAIL_OAUTH_CLIENT_SECRETS_JSON_B64` fallback is only used when the configured Google accounts span one email domain.
- Sync runtime requires one `GOOGLE_<ACCOUNT_SLUG>_TOKEN_JSON_B64` or legacy `GMAIL_<ACCOUNT_SLUG>_TOKEN_JSON_B64` value per Google account.
- Google OAuth client secrets and account tokens are env-only; the app does not read or write Google secrets from the filesystem.
- Calendar sync defaults to the accounts in `GMAIL_ACCOUNTS` unless `CALENDAR_ACCOUNTS` is set. For each account it syncs `primary` and every other calendar whose `dataOwner` is that account, hidden ones included, found from the calendar list on each run. Calendars shared with or subscribed to by the account are left out; setting `CALENDAR_<ACCOUNT_SLUG>_CALENDAR_IDS` replaces the whole selection with an explicit list.
- Calendar sync also expands recurring event instances in a rolling window so generated occurrences can be matched directly. The expanded pass runs hourly by default, and immediately after full syncs or recurrence-related changes. Tune it with `CALENDAR_EXPANDED_SYNC_LOOKBACK_DAYS`, `CALENDAR_EXPANDED_SYNC_LOOKAHEAD_DAYS`, and `CALENDAR_EXPANDED_SYNC_INTERVAL_MINUTES`.
- Contacts sync uses `CONTACT_GOOGLE_ACCOUNTS` and intentionally saved Google Contacts only. It does
  not sync Gmail autocomplete/Other Contacts or Workspace directory contacts in v1.
- WHOOP OAuth client secrets are env-only. The OAuth token lives in the warehouse's private
  schema. `WHOOP_TOKEN_JSON_B64` is retained only as a legacy first-run bootstrap for an empty
  database; it is ignored once a private row exists and must never be used for reauthorization.

## Web app: timeline, search, and mutation review

The Go app serves a browser single-page app at `/timeline`, `/feed`, `/search` and `/mutation-review`
(`app/internal/webapp`, ES modules embedded in the binary and bundled when it starts: no
separate build step, no CDN). It
renders nothing server-side: every view reads the **same bearer-protected JSON API the phone app
uses** (`/api/timeline*`, `/api/feed*`, `/api/mutations/*`, `POST /api/tools/search`), so the web and the phone
cannot disagree about what a request or an event looks like. Sign in by pasting
`PDW_SECRET_TOKEN` once; the browser keeps it in localStorage and sends it as
`Authorization: Bearer web:<token>` (`crobat-web:<token>` from `/feed`, whose events count as Zach:
see [docs/feed.md](docs/feed.md)), the same credential the CLI and the phone use. There is no
separate review password any more: `PDW_MUTATION_UI_PASSWORD`, `PDW_MUTATION_UI_SESSION_SECRET`
and `PDW_MUTATION_UI_SESSION_TTL_SECONDS` are ignored and reported as deprecated at startup.

Every browser page shares one stylesheet, `app/internal/webapp/static/app.css`: the SPA, the
server-rendered `/pipelines` dashboard and the `/oauth/authorize` consent page all link it, and
`/pipelines` carries the same header and tabs as the SPA. The SPA's mutation review adds
`mutations.css` for its own layout, which reads only `app.css`'s tokens. The look is a calm
admin console — a neutral palette, one blue accent, colour kept for status, white cards,
sentence-case labels, monospace only for identifiers — with a dark variant from `prefers-color-scheme`. Every UI
colour, radius and shadow is a token in its `:root`. The Feed reader's sandboxed frame cannot read
those tokens, so `feed.js` resolves them and passes the values in. Two colour sets live elsewhere on
purpose: the per-source identity dots in `format.js`, and the white frame that shows a sender's own
HTML email in mutation review. In `app/internal/webapp/webapp_test.go`:

- `TestDesignTokensAreDefinedOnceInAppCSS` fails if another file declares a `:root` palette or reads
  a token that `app.css` does not define.
- `TestNoColourLiteralsOutsideAppCSS` fails on a colour literal anywhere else.
- `TestDesignTokensMeetWCAGAAContrast` holds every text/surface pair, in both themes, to WCAG AA
  4.5:1.

Approval URLs returned by MCP tools point at `/mutation-review/requests/<request_id>`, which
opens that request directly. The review view shows each mutation the way it will be applied —
an editable Gmail composer (recipients, subject, rich body, proposed variants, send-vs-draft),
the Gmail threads an archive touches, a calendar event card with its guests and the diff of an
update, a contact change with before → after per field, an Apple Note — and lets you approve,
a Slack read-cursor change that states the exact conversation/message and its whole-conversation
effect, a Slack message to send with its recipient resolved by name and the thread it replies
into — and lets you approve, deny with a reason, drop one email from a request, or edit an email
or a Slack message before approving.

A request that failed terminally can never run again, so it would otherwise sit in the review list
forever looking unresolved. Such a request carries a **Mark superseded** control: give it the id of
the request that replaced it, and both the list and the detail page link the two. The failed status
is deliberately left alone — the request really did fail, and that stays the record; what is added
is the link showing it was dealt with. Only `failed_terminal`, `failed_retryable`, and
`blocked_missing_credentials` requests can be superseded (`can_supersede` on the API), so live work
cannot be closed out by mistake, and the replacement must already exist.

An agent can take a **pending** request back, and only that. `withdraw_mutation` (with a required
reason) moves it to `withdrawn` — a terminal, agent-written status kept apart from `rejected`, which
is the reviewer's decision — and `propose_mutation` with `replaces_request_id` + `replaces_reason`
withdraws the earlier request in the same transaction as the corrected proposal, so a reviewer can
never approve both and send the same thing twice. A request that was already approved, is executing,
or has run refuses both calls (and a replacement that names it is not created at all); a request a
reviewer has edited refuses them until the agent passes the revision it read. The web and phone
review show who withdrew a request, why, and what replaced it, and a withdrawn request's review alert
is replaced on the phone by a passive one. Agents never approve, deny, or edit: those remain the
reviewer's controls.

## Gmail Auth

Authorize each mailbox once before running the sync:

```bash
uv run personal-data-warehouse-gmail-auth --email zach@zachlatta.com
uv run personal-data-warehouse-gmail-auth --email zach@hackclub.com
```

Or authorize every configured mailbox:

```bash
uv run personal-data-warehouse-gmail-auth --all
```

This uses browser-based OAuth for both Gmail readonly and Calendar readonly scopes, then prints
`GOOGLE_<ACCOUNT_SLUG>_TOKEN_JSON_B64=...` and legacy `GMAIL_<ACCOUNT_SLUG>_TOKEN_JSON_B64=...`
lines to add to `.env` or Coolify. `personal-data-warehouse-google-auth` is an alias for
the same auth flow.

Add each domain's OAuth app client secrets before authorizing mailboxes in that domain:

```bash
GMAIL_DOMAIN_ZACHLATTA_COM_OAUTH_CLIENT_SECRETS_JSON_B64=...
uv run personal-data-warehouse-google-auth --email zach@zachlatta.com --write-env
```

If Contacts are configured, the auth flow also requests Google Contacts readonly access. Google
Drive access is needed only for server-side object-store readers/writers such as the app ingest
service, Drive ingest assets, Gmail attachment blob storage, and Alice archival; local device
uploaders do not hold Drive credentials.

## Google Contacts Sync

Configure the Google accounts whose intentionally saved contacts should be mirrored:

```bash
CONTACT_GOOGLE_ACCOUNTS=you@work.example,you@personal.example
CONTACT_PAGE_SIZE=1000
CONTACT_FORCE_FULL_SYNC=false
```

Re-authorize each account after adding contacts config so the token includes Contacts readonly:

```bash
uv run personal-data-warehouse-google-auth --email you@work.example --write-env
uv run personal-data-warehouse-google-auth --email you@personal.example --write-env
```

Run the sync manually:

```bash
uv run personal-data-warehouse-contacts-sync
```

Dagster exposes `google_contacts_sync` in the `contacts` group, scheduled hourly by
`contacts_sync_hourly`. The sync writes `base_google_contacts.cards` and
`ops.google_contacts_sync_state`. The canonical `marts_contacts.contacts` view unions active Google and Apple
cards; `marts_contacts.contact_points` normalizes every email address and phone number for identity joins.
To look someone up, read `marts_contacts.people`: every card grouped into people across the Apple, personal
Google and work Google books by a shared email or phone (never by name), with a `match_status`, the preferred
card (personal Google first) and the identifiers other people share. `marts_contacts.person_points` shows
which books hold each email and phone and which are shared with other people. Both are read-only views.

## WHOOP Sync

WHOOP sync is a read-only OAuth integration against the WHOOP v2 API. It writes the main
health data collections into source-owned tables:

- `base_whoop.profiles` (`whoop_profiles` logical name): basic profile (`read:profile`)
- `base_whoop.body_measurements` (`whoop_body_measurements`): height/weight/max HR (`read:body_measurement`)
- `base_whoop.cycles` (`whoop_cycles`): physiological cycles and strain (`read:cycles`)
- `base_whoop.recoveries` (`whoop_recoveries`): recovery scores and HRV/RHR/SpO2/skin temp (`read:recovery`)
- `base_whoop.sleeps` (`whoop_sleeps`): sleeps/naps, stages, sleep need, respiratory rate (`read:sleep`)
- `base_whoop.workouts` (`whoop_workouts`): workouts, sport, strain, HR, distance, zones (`read:workout`)
- `ops.whoop_sync_state` (`whoop_sync_state`): per-collection sync status and watermarks

Cycles, recovery scores, sleeps, and workouts are also projected into the warehouse's unified
`timeline.events` surface through dedicated WHOOP timeline adapters; profile/body snapshots remain
source entities rather than repeated timeline events.

Create a WHOOP app in the WHOOP Developer Dashboard, add the redirect URI you will use locally
(default `http://localhost:8080/callback`), and request these scopes:

```text
offline read:profile read:body_measurement read:cycles read:recovery read:sleep read:workout
```

Configure client credentials and production database access, then authorize once in a browser and
install the result directly into the private credential authority:

```bash
WHOOP_ACCOUNT=you@example.com
WHOOP_CLIENT_ID=...
WHOOP_CLIENT_SECRET=...
WHOOP_REDIRECT_URI=http://localhost:8080/callback
POSTGRES_DATABASE_URL=postgresql://...
uv run personal-data-warehouse-whoop-auth --install
```

When the browser runs on another computer, use manual callback mode. After WHOOP redirects to
localhost, the page may fail to load; paste its complete address-bar URL into the prompt:

```bash
uv run personal-data-warehouse-whoop-auth --manual --no-browser --install
```

`--install` writes the token directly to `private.whoop_oauth_tokens` without printing it. That
private row is the sole runtime authority. WHOOP rotates and invalidates both access and refresh
tokens on refresh, so every credential mutation—first bootstrap, scheduled or direct refresh, and
explicit reauthorization—takes the same database advisory lock. Refresh also holds the account row
lock from the provider request through the atomic database update. A stale racer waits and adopts
the stored winner rather than reusing the consumed refresh token. A legacy `WHOOP_TOKEN_JSON_B64`
value can populate an absent private row once; it can never overwrite an existing row, even after
`action_required`. Dagster's advisory lock remains an outer guard for whole scheduled syncs.

The provider boundary is inherently ambiguous: WHOOP can consume a single-use refresh token and
then return a 5xx or lose the response before the replacement commits. The client never resubmits
the same refresh token inside one process. A fresh Dagster retry either completes the rotation or
surfaces the credential as needing explicit reauthorization. To verify credentials without
syncing, run (validation still requires an env token because it intentionally does not mutate the
private store):

```bash
uv run personal-data-warehouse-whoop-sync --validate
```

A redacted record of the user-assisted live v2 endpoint verification performed during integration
is checked in at [`docs/verification/whoop-live-api-2026-07-11.json`](docs/verification/whoop-live-api-2026-07-11.json).
It retains only endpoint status, record counts, and field names—never response values or OAuth
credentials.

Run a sync manually:

```bash
uv run personal-data-warehouse-whoop-sync
```

Dagster exposes `whoop_sync` in the `whoop` group, scheduled every five minutes by
`whoop_sync_every_five_minutes`. The schedule defaults to running only when the account, client
credentials, and Postgres URL are present at code-location load; otherwise it stays safely stopped.
`WHOOP_ENABLED=0` disables the asset. `WHOOP_PAGE_SIZE` defaults
to 25, WHOOP's current max collection page size. On a first run, collection endpoints are called
without a `start` filter unless `WHOOP_FULL_SYNC_START` is set (for example
`2022-01-01T00:00:00Z`). Later runs use each collection's stored watermark minus
`WHOOP_INCREMENTAL_LOOKBACK_DAYS` (default 14) as the `start` window, making normal incremental
runs idempotent while still overlapping recent WHOOP score updates. Use `WHOOP_FORCE_FULL_SYNC=1`
for an explicit backfill.

A dead refresh token — WHOOP's token endpoint answering `400`/`401`/`403`, which no retry can
clear — records `status = 'action_required'` in `ops.whoop_sync_state` for every collection and
fails the first no-progress Dagster run. Later schedule ticks for that exact fingerprint are
skipped, avoiding hundreds of duplicate failures while `/pipelines` remains in `attention`.
Repair by re-running the OAuth flow with
`uv run personal-data-warehouse-whoop-auth --install` from a trusted terminal that has production
database access; the next schedule tick sees the new private fingerprint and self-heals without a
deployment restart. Transient token-endpoint failures (5xx, network) still fail loudly. See the
[WHOOP OAuth operations runbook](docs/whoop-oauth-operations.md).

SQL starting points:

```sql
SELECT start_at, strain, average_heart_rate, max_heart_rate
FROM base_whoop.cycles ORDER BY start_at DESC LIMIT 30;

SELECT start_at, end_at, sleep_performance_percentage, respiratory_rate
FROM base_whoop.sleeps WHERE nap = 0 ORDER BY start_at DESC LIMIT 30;

SELECT start_at, sport_name, strain, distance_meter
FROM base_whoop.workouts ORDER BY start_at DESC LIMIT 30;

SELECT updated_at, recovery_score, resting_heart_rate, hrv_rmssd_milli
FROM base_whoop.recoveries ORDER BY updated_at DESC LIMIT 30;
```

WHOOP API notes followed by the implementation: base URL `https://api.prod.whoop.com/developer`,
OAuth auth URL `https://api.prod.whoop.com/oauth/oauth2/auth`, token URL
`https://api.prod.whoop.com/oauth/oauth2/token`, paginated collection responses use `records` +
`next_token` and the next request sends `nextToken`, and default WHOOP app rate limits are 100
requests/minute and 10,000/day with `429` plus rate-limit reset headers. Short rate limits are
retried in place (bounded by `WHOOP_MAX_RATE_LIMIT_SLEEP_SECONDS`, default 120) so a multi-page
first backfill can progress without restarting from page one; long/daily limits fail the run for
operator visibility instead of sleeping a Dagster worker for hours.

## Browser History Sync

`pdw ingest browser-history` (LaunchAgent `com.zachlatta.personal-data-warehouse.browser-history-upload`,
every 15 minutes) copies each Chrome, Brave and Safari profile's history database with its
WAL/journal to a temporary directory, reads visits above its per-profile upload mark (all of them when
the history was cleared), and posts them to `/ingest/browser-history/batch`. Dagster's
`browser_history_drive_inbox_sensor` promotes them into `base_browser_history.visits`. Two timeline
adapters (`browser_visit`, `browser_search`; source `browser_history`, tier `self`) carry page views
and web searches only; see
[docs/agents/local-uploaders.md](docs/agents/local-uploaders.md#local-browser-history-upload-scheduler).

## X (Twitter) Sync

`pdw ingest x` (LaunchAgent `com.zachlatta.personal-data-warehouse.x-upload`, every 30 minutes)
reads Zach's own X account on the Mac whose Chrome is signed in to x.com: his posts and
replies, likes, bookmarks, mentions, full notifications timeline (likes, reposts, replies,
quotes, follows), and followers/unfollowers, through the same read-only GraphQL queries the x.com
web client uses, with that browser's login. It posts them to `/ingest/x/batch`, and Dagster's
`x_drive_inbox_sensor` promotes them into `base_x.posts` (one row per post),
`base_x.user_posts` (why each is archived), `base_x.post_engagements` (one row per person for
every repost, quote, reply, and like, expanding grouped notifications and reading `Retweeters` /
quote search / `TweetDetail` directly), `base_x.notifications` (interactions),
`base_x.followers` (current and past followers with `unfollowed_at`), and
`base_x.follower_events` (`followed`/`unfollowed` transitions), and
`base_x.post_metric_snapshots` (the count history of his own posts: one row per read whose
reply, repost, like, quote, bookmark or view count moved, since `base_x.posts` keeps only
the newest). `marts_ops.x_post_engagement_coverage` compares each post's newest repost and
quote counts with the reposters and quoters recorded. Timeline adapters (`x_post`,
`x_post_engagement`, `x_notification`, `x_follower_event`, source `x`) file his posts, reposts,
likes and bookmarks as `self`, replies/mentions/quotes as `direct`, per-person reposts and
likes/follows/unfollows as `cc`, and context or system notices as `noise`; see
[docs/agents/local-uploaders.md](docs/agents/local-uploaders.md#local-x-upload-scheduler).

## Android Message Sync

Every SMS, MMS and RCS message on the Android phone (`pichu`) since it took over Zach's line
(2026-10-23 16:00 EDT) reaches `base_android_messages.messages`. `pdw ingest android-messages`, run
as root on the phone by the `pdw-android-messages` Magisk service, reads Google Messages' own
database (`bugle_db`, the only store holding RCS) read-only and posts new and changed messages,
with their reactions, edits, replies, link previews and read receipts, to
`/ingest/android-messages/batch`, and each attachment's file once to
`/ingest/android-messages/attachment/resumable` (`base_android_messages.attachments`). `--since` is required, so the iPhone history imported into
Messages (already in `base_apple_messages` from the Mac) never leaves the phone. Dagster's
`android_messages_drive_inbox_sensor` promotes the batches; timeline adapter `android_message`
(source `android_messages`) and `marts_messages.messages` carry them; see
[docs/agents/other-sources.md](docs/agents/other-sources.md#android-messages).

## Android Location Sync

`pdw ingest android-location` sends approximate, network-provider location samples through
PDW's existing authenticated ingest service. A small Android helper requests one bounded
fix per scheduled run, aiming for about 15 minutes between samples; it never requests GPS.
Android may defer acquisition while idle. Samples survive offline periods in the helper's
credential-encrypted spool and leave the spool only after the server stores their batch.

Start with the timeline (`source = 'android_location'`, priority `noise`), then drill into
the raw source for measurement time, accuracy and receipt time. A recently received sample
can describe an old location. Do not use it alone to automate home/away actions.

Installation is an explicit reviewed operation; building does not activate tracking.
See [the rollout and rollback runbook](docs/android-location-rollout.md). Hardware cadence
and battery impact have not yet been measured. No extra tracker account or receiver is used.

## Android Notification Sync

Every notification the Android phone (`pichu`) posts or removes, and what happens to it on
screen (shown, expanded, tapped, a button, alerted), reaches
`base_android_notifications.events`. The PDW notification listener
(`ops/android/pdw-notification-listener`, an APK with notification access and no UI) writes one
JSON file per event into its spool; `pdw ingest android-notifications`, run as root on the phone by
the `pdw-android-notifications` Magisk service, posts the spool to
`/ingest/android-notifications/batch` within seconds and deletes what was stored. Dagster's
`android_notifications_drive_inbox_sensor` promotes the batches. The same service runs
`pdw ingest android-notifications tail-system-log`, which follows Android's events log for the
on-screen states. Three timeline adapters (`android_notification`, `android_notification_opened`,
`android_notification_action`; source `android_notifications`) carry each notification's first
appearance with each content, the taps that opened one, and the other things Zach did to one; see
[docs/agents/other-sources.md](docs/agents/other-sources.md#android-notifications).

## Screen Timelapse Sync

`pdw ingest screen-timelapse` (LaunchAgent `com.zachlatta.personal-data-warehouse.screen-timelapse-upload`,
every 5 minutes) sends the periodic whole-screen captures the capture loops in the sysadmin
repository write -- one image per display about once a minute, plus the accessibility tree of the
same moment when there is one -- to `/ingest/screen-timelapse/file`, one file per request, newest
first. The Android phone (`pichu`) captures and uploads its own. The app refuses a file that shows
a password, a token or a login code, or that it cannot check, and stores nothing of it; it reads
an image's text with `tesseract` for that. Otherwise it stores the bytes in the object store and
writes the row into
`base_screen_timelapse.screenshots` or `base_screen_timelapse.accessibility_trees` in the same
request; a tree's text is also written inline in `content_text`. One timeline adapter
(`screen_capture`, source `screen_timelapse`, tier `noise`) carries one event per capture moment.
The Dagster asset `screen_timelapse_enrichment` has an agent read each recent frame (the tree
first, the pixels when the tree is not enough) and decide whether the device was in use;
`marts_screen_timelapse.active_screens` is the frames where it was, with what was on screen. See
[docs/agents/local-uploaders.md](docs/agents/local-uploaders.md#local-screen-timelapse-upload-scheduler).

## Hacker News Sync

Archives Zach's Hacker News activity — his stories and comments, everything he upvoted,
favorited or hidden, and the complete comment tree of every one of those stories — into
`base_hacker_news.items` / `base_hacker_news.user_items` / `base_hacker_news.profile`, with one
timeline adapter (`hacker_news_item`) and the search scope `hacker_news`. Items come from the
public Firebase API; the `submitted` list from the user endpoint and `favorites` from the public
list page; `upvoted` and `hidden` from the login-only pages using a browser cookie published with
`pdw hn publish-session` (stored in `private.hacker_news_sessions`).

Configure `HACKER_NEWS_ACCOUNT` (the HN username) on the Dagster deployment. Optional:
`HACKER_NEWS_ENABLED`, `HACKER_NEWS_POLL_INTERVAL_SECONDS` (1800),
`HACKER_NEWS_MAX_ITEM_FETCHES_PER_RUN` (3000), `HACKER_NEWS_MAX_LIST_PAGES_PER_RUN` (40),
`HACKER_NEWS_FULL_WALK_INTERVAL_SECONDS` (7 days), `HACKER_NEWS_LIVE_WINDOW_DAYS` (3),
`HACKER_NEWS_REFRESH_MIN_AGE_HOURS` (6). Health: `marts_ops.pipeline_health` row `hacker_news`;
per-list state in `ops.hacker_news_sync_state`.

## GitHub Sync

Archives Zach's GitHub activity — commits he authored, issues and PRs he opened, commented on,
was mentioned or assigned in or reviewed, and every comment and review in those threads by
anyone — into `base_github.commits` / `issues` / `comments` / `events`, with four timeline
adapters (`github_commit`, `github_issue`, `github_comment`, `github_event`) and the search
scope `github`. The Dagster `github_sync` poller runs every 15 minutes: the
`/users/<login>/events` feed, incremental search (`updated:>=` / `committer-date:>=`), a backfill
of the same searches walked newest to oldest in date windows that stay under GitHub's
1,000-result cap, then the comment threads of every issue that moved. Commits that become
visible late are found by reading the last five days again daily and the whole commit history
again every 30 days.

Configure `GITHUB_ACCOUNT` (the login) on the Dagster deployment and one credential:
`GITHUB_SOURCE_TOKENS` (comma-separated read-only tokens; a fine-grained token sees one owner's
private repositories, so two owners take two), or `GITHUB_PROXY_BASE_URL` +
`GITHUB_PROXY_API_KEY` for a read-only proxy (public data only). Optional: `GITHUB_ENABLED`,
`GITHUB_POLL_INTERVAL_SECONDS` (900), `GITHUB_MAX_REQUESTS_PER_RUN` (1500),
`GITHUB_MAX_RUN_SECONDS` (600). Walk state is per (stream, credential) in
`ops.github_sync_state`, so adding a token walks history again for what it can newly see.
Health: `marts_ops.pipeline_health` row `github`.

## Google Drive Source Sync

Mirrors your Google Drive *files* (metadata + extracted text) into the warehouse so they
surface through the unified `search_text()` function. This is Drive **as a data source**, distinct
from the Drive folders the storage backends above use as a transport/inbox — those transport
folders are excluded automatically so the warehouse never re-ingests its own staging blobs.

```bash
# Enabled by default for every GMAIL_ACCOUNTS mailbox; set to 0 to disable.
# GOOGLE_DRIVE_SOURCE_ENABLED=0
# Or list accounts explicitly instead of using every Gmail account.
# GOOGLE_DRIVE_SOURCE_ACCOUNTS=you@work.example,you@personal.example

# Additional folder IDs to exclude (unioned with the auto-detected transport folders),
# and optional path-prefix globs against the resolved "/My Drive/..." path.
# GOOGLE_DRIVE_EXCLUDE_FOLDER_IDS=0AExampleFolderId,0AAnotherFolderId
# GOOGLE_DRIVE_EXCLUDE_PATH_GLOBS=/Backups/*,/Archive/*

# Corpora: only files the account owns. Both of these are off on purpose (see below).
# GOOGLE_DRIVE_SOURCE_INCLUDE_SHARED_WITH_ME=0
# GOOGLE_DRIVE_SOURCE_INCLUDE_SHARED_DRIVES=0

# Tuning.
# GOOGLE_DRIVE_SOURCE_TEXT_MAX_CHARS=5000000
# GOOGLE_DRIVE_SOURCE_EXTRACT_MAX_BYTES=26214400
# GOOGLE_DRIVE_SOURCE_FILES_PER_RUN=5000
```

**Files shared with the account and shared drives are not synced, on purpose.** They hold other
people's files. This is a choice about whose data the warehouse keeps, not a feature waiting to be
turned on, so leave both settings unset unless the warehouse's owner decides otherwise.

Re-authorize each account so its token carries the full Drive scope (existing Drive-transport
accounts already have it):

```bash
uv run personal-data-warehouse-google-auth --email you@work.example --write-env
```

Dagster exposes `google_drive_source_sync` in the `google_drive` group, scheduled every 30
minutes by `google_drive_source_sync_every_thirty_minutes`. The first run does a full
`files.list` crawl and records a Drive Changes `startPageToken`; later runs read
`changes.list` incrementally. Text comes from Google-native exports (Docs→text, Sheets→CSV,
Slides→text), DOCX documents, and already-text files (`.md`, `.txt`, `.json`, source code, ...).
The sync writes
`google_drive_files`, `google_drive_file_texts`, and `google_drive_sync_state`.

Every run also refreshes folder metadata in `base_google_drive.files`, including
My Drive's real root id and shared-drive roots when shared drives are enabled.
This snapshot runs even with an existing Changes cursor, so upgrading backfills
folders on the next sync without recrawling ordinary files. An unchanged folder is
not rewritten (a no-op upsert guard keeps its `ingested_at`), so the snapshot does
not mask a stalled sync in `marts_ops.pipeline_health` or re-walk the timeline. Empty and newly created
folders are valid mutation destinations after that run. Folders have
`mime_type='application/vnd.google-apps.folder'`, `is_excluded=1` and
`exclude_reason='folder_metadata'`: they receive background timeline events through
the existing adapter and have no extracted-text rows. Filter out that MIME type
when counting content files. Root lookup failures fail the account's sync rather
than silently leaving destinations unavailable.

File bytes are **not** copied into the warehouse: rows carry `storage_backend='google_drive_source'`
and `storage_file_id=<Drive file id>`. The Go app's `get_object` MCP tool mints an account-aware,
time-limited `download_url` (`/objects/{id}?account=...&exp=...&sig=...`) that streams the file
live from the owning account's Drive. Images, audio, video, PDF and plain text open in the
browser; every other type downloads under its own name. The Go app resolves each account's token from the same
`GOOGLE_<SLUG>_TOKEN_JSON[_B64]` / `GMAIL_<SLUG>_...` env vars the sync uses.

## Running The Sync

Start Dagster:

```bash
uv run dg dev
```

Then materialize the `gmail_mailbox_sync` asset from the Dagster UI.
Materialize `calendar_event_sync` to sync Google Calendar events. Calendar sync uses Google's incremental cursor for ordinary changes and a rolling expanded-instance window for recurring event occurrences.

Gmail is a poll loop, not a schedule. One `gmail_mailbox_sync` run holds the mailbox lock
for a 45-minute window and asks each mailbox's `history.list` every 15 seconds, writing only
what changed and landing it on the timeline in the same tick; the enabled
`gmail_mailbox_sync_keepalive_sensor` relaunches the next window within 30 seconds (and
waits out a cooldown after three failed runs in a row). The history cursor advances only
after every change it covers is written, so a failed or killed tick is re-read by the next
one; a reconcile pass every 10 minutes lists the last two days of mail independently of
history and fetches anything missing, and the attachment backfill runs every 5 minutes.
Knobs: `GMAIL_POLL_INTERVAL_SECONDS`, `GMAIL_POLL_WINDOW_SECONDS`,
`GMAIL_RECONCILE_INTERVAL_SECONDS`, `GMAIL_RECONCILE_QUERY`,
`GMAIL_ATTACHMENT_BACKFILL_INTERVAL_SECONDS`.
Gmail syncs use a nonblocking lock so a second run is a no-op while one is polling.
When `DAGSTER_POSTGRES_URL` or `DATABASE_URL` is set, the lock uses a Postgres advisory lock;
otherwise it falls back to a local process lock.

Each Gmail asset run also drains up to `GMAIL_ATTACHMENT_BACKFILL_BATCH_SIZE`
already-synced attachment-candidate messages per mailbox. This backfills attachment
text without advancing Gmail history cursors. Set it to `0` to disable this pass.
Image attachments and image-only PDFs that deterministic extraction cannot read
are enriched asynchronously by the `gmail_attachment_enrichment` asset, which runs
each attachment through the sandboxed agent container (the same Codex/Claude CLI
runner used for Voice Memos enrichment). The agent views the image and returns
structured metadata (summary, exact visible text, entities, search keywords) that
is upserted into the shared `file_attachment_enrichments` table under the
`agent_<provider>` identity. An hourly schedule plus a backlog sensor drain candidates in batches of
`GMAIL_ATTACHMENT_ENRICHMENT_BATCH_SIZE` (default 25); attachments whose agent
runs keep erroring are retried up to `GMAIL_ATTACHMENT_ENRICHMENT_MAX_ERROR_ATTEMPTS`
(default 3) times. Enrichment reads attachment bytes from the Gmail attachment
object store, so blob storage (below) must be configured.

Gmail sync can also upload each attachment's raw bytes to Google Drive alongside
the extracted text. By default attachments land in the same object store as the
other Drive pipelines: the folder and account fall back to
`VOICE_MEMOS_GOOGLE_DRIVE_FOLDER_ID` and `VOICE_MEMOS_ACCOUNT`, so storage is on
whenever that shared folder is configured. Set `GMAIL_ATTACHMENT_GOOGLE_DRIVE_FOLDER_ID`
to store them in a different folder, or leave both unset to disable blob storage.
Blobs are content-addressed by SHA-256 (so identical attachments are stored once,
and they coexist with other pipelines in the shared folder via distinct `pdw_source`
and key prefixes). The resulting Drive pointer is recorded in the `storage_backend`,
`storage_key`, `storage_file_id`, and `storage_url` columns of `gmail_attachments`.
Uploads use a single Drive account for every mailbox (`GMAIL_ATTACHMENT_GOOGLE_DRIVE_ACCOUNT`,
falling back to `VOICE_MEMOS_ACCOUNT`) so attachments from mailboxes whose own OAuth
project lacks the Drive API still reach the shared store.

Slack sync splits freshness, coverage, and metadata into separate schedules. The
`slack_workspace_sync_every_five_minutes` schedule keeps recent messages fresh every five minutes.
`slack_workspace_coverage_sync_every_seven_minutes` backfills incomplete cached conversations
with smaller batches, and `slack_workspace_metadata_sync_every_fifteen_minutes` refreshes one
capped page of active conversation metadata at a time. `slack_workspace_user_sync_hourly`
refreshes the full Slack user list outside the more frequent metadata path. It runs at minute 11
and retries lock contention, so it does not silently report success while another Slack stage holds
the shared sync lock.
`slack_workspace_thread_sync_every_five_minutes` backfills `conversations.replies` for
recent thread parents. It defaults to 25 threads per run and revisits a thread it has read in full
only when the parent's reply count or latest reply changes, so it remains gentle on Slack's thread
API rate limits. Threads Slack says are gone are skipped; other errors are retried. Configure it
with `SLACK_ASSET_THREAD_LIMIT`, `SLACK_ASSET_THREAD_SINCE_DAYS`, and `SLACK_ASSET_THREAD_ORDER`.
`slack_workspace_thread_backfill_sync_every_five_minutes` completes threads of any age that hold
fewer replies than their parent counts, within `SLACK_ASSET_THREAD_BACKFILL_LIMIT` calls per run;
see [Threads stored in part](docs/agents/slack.md#threads-stored-in-part).
`slack_workspace_read_state_sync_every_five_minutes` refreshes `conversations.info` for a small
set of recently active account-relevant conversations, including DMs, group DMs, and member
channels, staggered two minutes after the thread schedule. This updates user-specific fields such
as `last_read` for deriving unread state. The every-minute freshness sync also piggybacks the same
read-state refresh while it already holds the Slack lock, so current-account state does not depend
on a separate read-state run winning the scheduler race. Configure it with
`SLACK_ASSET_READ_STATE_LIMIT`.
Freshness stages also poll capped sets of cached conversations per type, ordered by recent
activity, so each scheduled run remains bounded.
All Slack schedules share a nonblocking Slack lock, so most scheduled ticks skip if another Slack
sync stage is still running. The hourly Slack user sync is stricter: lock contention raises and
lets Dagster retry because a skipped user refresh is otherwise easy to miss.
Calendar sync runs through `calendar_event_sync_every_five_minutes` with its own nonblocking lock.

## SimpleFIN Finance Sync

SimpleFIN (https://www.simplefin.org) is the second provider feed beside Plaid: one access URL
covers every institution connected in the SimpleFIN Bridge, and the `simplefin_finance_sync`
Dagster asset (hourly) lands accounts, transactions and holdings in `base_simplefin.*`. The
finance ledger resolves each SimpleFIN account onto the logical account Plaid founded
(institution + the last four digits in the account name, or the transactions both feeds share)
and dedups the flows, so `marts_finance.*` counts an account once however many providers
report it; `marts_ops.simplefin_account_health` shows the reconciliation per account.

The bridge hands out a one-time **setup token**; claim it once for the access URL and configure
that:

```bash
uv run python -m personal_data_warehouse.simplefin_sync claim <setup-token>   # prints the access URL
SIMPLEFIN_ACCESS_URL=https://...@beta-bridge.simplefin.org/simplefin        # on the Dagster deployment
SIMPLEFIN_ACCOUNT=you@example.com     # optional; defaults to PLAID_ACCOUNT so both providers share an owner
SIMPLEFIN_LOOKBACK_DAYS=365           # first read; later runs re-read only the overlap
```

Sign conventions differ from Plaid's and are stored faithfully: a SimpleFIN transaction
`amount` is positive when money enters the account, and a credit card's `balance` is negative
when it is owed. `action_required` on the pipeline means the access URL was refused (claim a
new token); `attention` is the bridge's own "connection needs attention", repaired by a
re-login inside the bridge.

## Plaid Finance Sync

Plaid raw data is source-owned: physical relations live under `plaid.*`, not a generic
`derived_finance` schema. Stable finance-domain read views live under `marts_finance.*`.
Access tokens are isolated in `private.plaid_item_tokens`; normal read-only schema discovery and
query surfaces do not expose the private schema. Plaid's legacy public key is not used by the
modern Link-token API.

The activity timeline reads the deduplicated ledger rather than the raw Plaid tables: it emits
`finance.transaction` events from `derived_finance.transactions`, `finance.balance_observation` events
from `derived_finance.observations`, and `finance.document` events from `base_manual_finance.documents`. This
keeps finance visible without showing the same transaction once per source witness.

For a finance read or investigation, start with `pdw search` or bounded SQL over
`timeline.events`, move to `marts_finance.*` / `marts_ops.*`, and drill into `base_plaid.*`
only when the stable read interfaces are insufficient. Before writing SQL, run
`pdw columns <relation>` for every relation whose columns are not already known; do not guess.

Configure the `PLAID_*` variables below and ensure `POSTGRES_DATABASE_URL` points at the target
warehouse:

```bash
PLAID_ACCOUNT=you@example.com
PLAID_CLIENT_ID=...
PLAID_SECRET=...
PLAID_ENV=production                 # sandbox, development, or production
PLAID_PRODUCTS=transactions,investments,liabilities
PLAID_COUNTRY_CODES=US
PLAID_TRANSACTIONS_LOOKBACK_DAYS=730 # Plaid's maximum transaction history window
PDW_QUERY_POSTGRES_ROLE=pdw_query      # NOLOGIN role assumed by user-authored SQL
# PLAID_REDIRECT_URI=https://registered.example/plaid/oauth-return
```

Keep the client secret in uncommitted environment/config only. Use Link only for a genuinely new
institution, never to repair an existing Item:

```bash
pdw ingest plaid link
```

The command creates a short-lived Link token, opens a localhost page, and prompts through Plaid
Link/OAuth/MFA. The browser returns only the one-time public token to localhost; the CLI exchanges
it server-side and writes the resulting access token directly to the private Postgres table. User
cancellation and Plaid errors stop the local server and return an actionable CLI error. OAuth
redirects resume the same Link token via Plaid's `receivedRedirectUri`; configure a fixed
`--host`/`--port` whose callback URL matches the redirect registered in the Plaid dashboard (or
route the registered HTTPS URL to it). Never paste access/public tokens into logs, issues, or
committed files. Repeat `link` for each genuinely new personal institution, then sync all linked
items:

When Transactions is enabled, Link requests `PLAID_TRANSACTIONS_LOOKBACK_DAYS` of history. The
setting defaults to Plaid's maximum of 730 days and also controls the Investments transaction
query window. Transactions is the required Link product; configured Investments and Liabilities
are requested as additional consented products so institutions that do not support them remain
available. Sync records unsupported products per Item without failing the supported products.
Plaid fixes the Transactions history grant when an Item is first initialized, so changing this
setting cannot expand an existing Item: remove the old Item through Plaid and run the Link flow
again. The institution may return less than the requested maximum.

```bash
pdw ingest plaid sync
```

The `plaid_finance_sync` Dagster asset performs the same sync. Its enabled
`plaid_finance_sync_every_thirty_minutes` schedule uses a nonblocking Postgres advisory lock and
runs every 30 minutes. Production must provide `PLAID_ACCOUNT`, `PLAID_CLIENT_ID`, `PLAID_SECRET`,
`PLAID_ENV`, and `POSTGRES_DATABASE_URL` to the Dagster process. Set `PLAID_REDIRECT_URI` to an
HTTPS URI registered in the Plaid dashboard before linking OAuth institutions that require a
redirect URI. Optional tuning: `PLAID_CLIENT_NAME`, `PLAID_PRODUCTS`, `PLAID_COUNTRY_CODES`,
`PLAID_LANGUAGE`, `PLAID_WEBHOOK`, `PLAID_REQUEST_TIMEOUT_SECONDS`, and
`PLAID_TRANSACTIONS_LOOKBACK_DAYS`. Account, holding, and liability endpoints are authoritative
snapshots: accounts absent from a later snapshot are tombstoned, while absent holdings and
liabilities are removed. Product failures are written to `ops.plaid_sync_state` with a redacted error
before the overall run fails, so an old `ok` cannot mask a broken credential/product.

Permanent Item errors are the one exception to failing the run. When Plaid answers with a code that
only a fresh Link run can clear (`NO_ACCOUNTS`, `ITEM_LOGIN_REQUIRED`, `USER_PERMISSION_REVOKED`,
… — see `PLAID_ACTION_REQUIRED_ERROR_CODES`), the product is recorded as `action_required` instead
of `failed` and the run stays green: retrying every 30 minutes cannot fix it, and a permanently red
schedule hides the transient failures that genuinely need attention. The condition is still loud —
a warning per run, an `action_required` count in the asset metadata, and a queryable row:

```sql
SELECT item_id, product, status, error, last_synced_at
FROM ops.plaid_sync_state
WHERE status = 'action_required';
```

Run `pdw ingest plaid items` to identify the exact existing Item, then repair its consent with
`pdw ingest plaid update <item-id>`. Update mode uses that Item's existing access token and account
selection. Success must report that the Item identity and credential are unchanged plus
`accounts available: N` with `N > 0`; a failed verification or zero available accounts returns
nonzero and leaves the existing Item in place.

Before update mode existed, using a fresh Link run as a repair could instead mint a **new**
`item_id` with new account ids for the same real accounts, leaving the dead Item linked alongside
it. Both then sync, so every balance is counted twice in `marts_finance.net_worth` and every
transaction in the overlap window appears twice in `marts_finance.transactions`. Preserve that
history as a diagnostic: start a suspected-duplicate check at the stable health interface, then
drill into source rows only if needed:

```sql
SELECT item_id, institution_name, status, duplicate_item_ids, account_count
FROM marts_ops.plaid_item_health
WHERE status = 'duplicate';
```

Do not automatically unlink an Item because update failed or `action_required` remains. Only after
confirming which live Item duplicates the same real institution and accounts should an operator
deliberately retire the loser. This revokes it at Plaid (`/item/remove`) and deletes exactly that
Item's rows (accounts, transactions, holdings, liabilities, sync state, and its access token):

```bash
pdw ingest plaid items                       # list linked items + their row counts
pdw ingest plaid unlink <item-id> --dry-run  # exactly what would be revoked and deleted
pdw ingest plaid unlink <item-id>            # confirm at the prompt (--yes to skip)
```

The item id may be given as an unambiguous prefix. Nothing is deleted unless Plaid accepts the
revocation (an Item Plaid has already forgotten is the one exception), so a failed run is safe to
retry. On its next run the finance ledger merges the re-linked accounts back into the logical
accounts they duplicated (Plaid account ids are item-scoped, so ledger identity resolves a plaid
account by owner + institution + mask + side, exactly like a statement document) and drops the
duplicated transactions. Merge residue — a `derived_finance.accounts` row no source links to any more —
is pruned with its observations in the same run.

Warehouse initialization provisions the NOLOGIN role named by `PDW_QUERY_POSTGRES_ROLE` (default
`pdw_query`), grants it read access only to queryable schemas, and revokes `private` from both that
role and `PUBLIC`. The Go MCP/HTTP SQL runner and Python `PostgresReadOnlyRunner` assume this role
for every user-authored query; startup/query execution therefore fails closed if the restricted
role has not been provisioned. Sync and credential writers continue to use the owner connection
without assuming the restricted role.

Generate the private per-institution/per-account linking report after each linking or verification
session. It contains status/presence flags and last-pull timestamps but no IDs, masks, balances,
transaction details, holdings values, or tokens; `*.private.md` is gitignored:

```bash
uv run python scripts/plaid_linking_report.py
# writes reports/plaid-linking-report.private.md with mode 0600
```

Safe ad-hoc verification queries should avoid selecting masks, balances, transaction details,
holdings, raw JSON, or private tokens. Useful aggregate/status surfaces are:

```sql
SELECT product, status, last_synced_at FROM ops.plaid_sync_state ORDER BY product;
SELECT count(*) FROM marts_finance.accounts;
SELECT count(*) FROM marts_finance.transactions;
SELECT count(*) FROM marts_finance.investment_holdings;
SELECT count(*) FROM marts_finance.investment_transactions;
SELECT count(*) FROM marts_finance.liabilities;
```

## Deployment Metadata

The Docker images expose the deployed Git commit through `PDW_GIT_SHA`. Both the Dagster service
and the MCP/API service also accept common platform names such as `SOURCE_COMMIT`, `GIT_SHA`,
`GIT_COMMIT`, `COMMIT_SHA`, and `COOLIFY_GIT_COMMIT`; the Dockerfiles accept the same names as
build args and bake the selected value into the image. Startup logs and the app root endpoint print
the resolved SHA, and Slack Dagster materializations include it as `git_sha` metadata.

For Coolify Dockerfile apps, enable the Advanced setting that includes `SOURCE_COMMIT` in Docker
build arguments. Coolify excludes it by default to preserve build cache reuse.

## Docker / Coolify

This repo includes a `Dockerfile` that runs Dagster on port `3000` with `uv`.
The Docker image uses Postgres-backed Dagster storage via `docker/dagster.yaml`.

The GPU embeddings service has its own Coolify Docker Compose application in
[`embeddings/`](embeddings/README.md). Deploy it separately from the main
Dagster application so Coolify can target the GPU-equipped host directly.

For Coolify:

1. Create a new Dockerfile-based application from this repo.
2. Attach or create a Coolify Postgres database.
3. Set the exposed port to `3000`.
4. Add the runtime env vars:

```bash
DAGSTER_POSTGRES_URL=postgresql://...
POSTGRES_DATABASE_URL=postgresql://...
GMAIL_ACCOUNTS=zach@hackclub.com
GOOGLE_ZACH_HACKCLUB_COM_TOKEN_JSON_B64=...
GMAIL_PAGE_SIZE=500
GMAIL_INCLUDE_SPAM_TRASH=true
GMAIL_ATTACHMENT_MAX_BYTES=26214400
GMAIL_ATTACHMENT_TEXT_MAX_CHARS=1000000
GMAIL_ATTACHMENT_BACKFILL_BATCH_SIZE=100
CALENDAR_ACCOUNTS=zach@hackclub.com
CALENDAR_PAGE_SIZE=2500
```

If Coolify exposes the database as `DATABASE_URL`, the container entrypoint maps it to `DAGSTER_POSTGRES_URL` automatically. It also normalizes `postgres://...` to `postgresql://...` because Dagster's SQLAlchemy storage expects the `postgresql` dialect name.

5. Deploy, open the app URL, and materialize `gmail_mailbox_sync` in Dagster.

The token JSON generated by `personal-data-warehouse-gmail-auth` or
`personal-data-warehouse-google-auth` already includes the OAuth client details needed for refresh.

For a single pass outside Dagster (one tick, then exit), run the asset with a zero window:

```bash
GMAIL_POLL_WINDOW_SECONDS=0 uv run python -c "from dagster import materialize; from personal_data_warehouse.defs.gmail_sync import gmail_mailbox_sync; raise SystemExit(0 if materialize([gmail_mailbox_sync]).success else 1)"
```

Calendar asset:

```bash
uv run python -c "from dagster import materialize; from personal_data_warehouse.defs.calendar_sync import calendar_event_sync; raise SystemExit(0 if materialize([calendar_event_sync]).success else 1)"
```

## Voice Memos Sync

Voice Memos are split across three responsibilities so the Mac never talks to the warehouse or
Google Drive directly:

1. A local macOS CLI scans Apple's Voice Memos recordings directory and uploads new `.m4a`
   and `.qta` audio payloads to the app's semantic ingest endpoints, alongside one JSON metadata
   payload per audio file.
2. The app verifies the upload signature and writes byte-identical Google Drive inbox objects.
3. The remote Dagster asset reads inbox metadata, writes metadata rows to Postgres, then promotes
   the audio and JSON objects into the library prefix.

Configure the local Mac uploader with the app URL and signing secret by running
`pdw login` once, or by setting the same env vars pdw uses:

```bash
VOICE_MEMOS_ACCOUNT=you@example.com
PDW_API_URL=https://your-public-pdw-app
PDW_SECRET_TOKEN=<same-secret-as-pdw-app>
VOICE_MEMOS_EXTENSIONS=.m4a,.qta
```

The legacy `MCP_BASE_URL` / `MCP_SECRET_TOKEN` names are still accepted as
aliases for `PDW_API_URL` / `PDW_SECRET_TOKEN`.

Configure the app/Dagster object store with the shared Drive folder and re-authorize that Google
account so the token includes Drive scope:

```bash
PDW_OBJECT_STORE_GOOGLE_DRIVE_FOLDER_ID=<drive-folder-id>
VOICE_MEMOS_GOOGLE_DRIVE_FOLDER_ID=<drive-folder-id>
uv run personal-data-warehouse-google-auth --email you@example.com --write-env
```

Run the local Mac uploader:

```bash
pdw ingest voice-memos
```

The uploader defaults to a lightweight incremental mode for scheduled background runs. Incremental mode keeps local
state in `~/Library/Application Support/personal-data-warehouse/voice-memos-upload-state.json`;
unchanged recordings that already uploaded both audio and metadata are skipped before hashing or
network calls. Use full mode for periodic repair/backfill:

```bash
pdw ingest voice-memos --mode full
```

### Enriched-title write-back

After the warehouse transcribes and enriches a memo, the same uploader run renames the
recording inside the Voice Memos app so the library shows the AI title instead of
"New Recording 12" or a geocoded street address. Renames sync to the user's other
devices through iCloud exactly like a rename typed in the app.

- **Only auto-named memos are ever renamed.** Voice Memos keeps a flag bit set while a
  recording still carries the name the app assigned and clears it when the user types a
  title; the write-back only touches memos with that bit set (or, for pre-flag-era
  memos, a literal `New Recording N` title). A hand-typed name is never overwritten —
  enforced twice, once when planning and again inside the write transaction.
- The rename is a real Core Data save against `CloudRecordings.db`, using the managed
  object model cached inside the store itself and an explicit persistent-history
  transaction author (`com.zachlatta.pdw.voice-memo-writeback`). The `voicememod`
  daemon picks the change up like any other cross-process write and exports it to
  CloudKit. Automatic migration is disabled, so an incompatible future store fails
  loudly instead of being mutated.
- Enriched titles come from the app's authenticated HTTP tool API (the same
  static-bearer `sql` tool the pdw CLI uses): the newest completed
  `derived_voice_memos.enrichments` title per recording, joined to local recordings by
  filename stem.

The write-back runs by default after every upload. Control it with
`VOICE_MEMOS_WRITEBACK_ENABLED=0` (env kill switch) or per run:

```bash
pdw ingest voice-memos --no-writeback           # upload only
pdw ingest voice-memos --writeback-only         # rename only, skip uploading
pdw ingest voice-memos --writeback-only --writeback-dry-run   # log planned renames
pdw ingest voice-memos --writeback-limit 20     # bound renames per run
```

On the app/warehouse side no new surface is involved; the client needs the usual
`PDW_API_URL` + `PDW_SECRET_TOKEN`. The write requires the same Full Disk Access grant
the uploader already has (it runs in the same `pdw` process; the Core Data save itself is a
small Swift helper the binary compiles on demand).

On Zach's MacBook Pro, the local uploader is managed by a per-user macOS LaunchAgent
instead of cron. The checked-in plist template lives at
`ops/launchd/com.zachlatta.personal-data-warehouse.voice-memos-upload.plist` and runs
`bin/voice-memos-upload-launchd` every five minutes. The wrapper records each run, exit
code, duration, and heartbeat under `~/Library/Logs/personal-data-warehouse/`.

Install or refresh the LaunchAgent:

```bash
cp ops/launchd/com.zachlatta.personal-data-warehouse.voice-memos-upload.plist ~/Library/LaunchAgents/
launchctl bootout gui/$(id -u)/com.zachlatta.personal-data-warehouse.voice-memos-upload 2>/dev/null || true
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.zachlatta.personal-data-warehouse.voice-memos-upload.plist
launchctl enable gui/$(id -u)/com.zachlatta.personal-data-warehouse.voice-memos-upload
```

Run it immediately:

```bash
launchctl kickstart -k gui/$(id -u)/com.zachlatta.personal-data-warehouse.voice-memos-upload
```

Monitor it:

```bash
bin/voice-memos-upload-status
launchctl print gui/$(id -u)/com.zachlatta.personal-data-warehouse.voice-memos-upload
tail -80 ~/Library/Logs/personal-data-warehouse/voice-memos-upload.run.log
cat ~/Library/Logs/personal-data-warehouse/voice-memos-upload.heartbeat
```

If LaunchAgent runs fail with `PermissionError: [Errno 1] Operation not permitted` for
`~/Library/Group Containers/group.com.apple.VoiceMemos.shared/Recordings`, macOS Full Disk Access
is blocking the background process. Grant Full Disk Access in System Settings > Privacy & Security
> Full Disk Access to the executable chain used by the job: `/bin/zsh` and the signed `pdw`
binary (`~/.local/bin/pdw`). The uploader is native Go, so there is no uv or Python in the
chain any more, and the grant survives `pdw update` because releases are signed with a
stable identity (see AGENTS.md "pdw CLI Full Disk Access vs self-updates").
After changing privacy permissions, rerun:

```bash
launchctl kickstart -k gui/$(id -u)/com.zachlatta.personal-data-warehouse.voice-memos-upload
bin/voice-memos-upload-status
```

The Mac uploader skips expected network no-op cases with exit code `0`: no default route,
blocked tethered/mobile/in-flight network, failed Google Drive preflight, or transient Drive
timeouts. Blocked Wi-Fi SSID and hardware-port regexes can be customized with
`VOICE_MEMOS_UPLOAD_BLOCKED_SSID_PATTERNS` and
`VOICE_MEMOS_UPLOAD_BLOCKED_HARDWARE_PORT_PATTERNS` as comma-separated regex lists.
On recent macOS releases, SSID visibility is protected by Location Services. The uploader tries
CoreWLAN first, then `networksetup`, `ipconfig`, and `system_profiler`, but a CLI may still see an
unavailable or redacted SSID until the launching app/process has location permission. Check what the
uploader can see with:

```bash
pdw ingest voice-memos --network-diagnostics
```

If it reports `SSID unavailable`, grant Location Services permission to the app launching the
command, such as Terminal or iTerm, in System Settings > Privacy & Security > Location Services.
Classic `cron` may not have a grantable GUI app identity on current macOS; in that case use the
default fail-open unknown-SSID behavior plus Drive preflight, or run the job from a user LaunchAgent
associated with a location-authorized app. Set `VOICE_MEMOS_UPLOAD_REQUIRE_WIFI_SSID=true` only if
unavailable SSID should fail closed.

The configured Drive folder is treated as the object-storage root. The uploader creates real
subfolders under that root, using colocated inbox object keys such as
`apple-voice-memos/inbox/YYYY/MM/YYYY-MM-DD-<sha256>.qta` and
`apple-voice-memos/inbox/YYYY/MM/YYYY-MM-DD-<sha256>.json`. The JSON body is storage-location-free:
it stores recording metadata, not Drive paths or future S3 keys. Dagster derives provider locations
from the backend context and stores them in warehouse columns. Drive `appProperties` are used only
for short indexing fields such as `pdw_stage`, `pdw_kind`, and content hashes. Dagster only scans
`pdw_stage=inbox`, then promotes processed files to `apple-voice-memos/library/YYYY/MM/`.
A future S3 backend can keep the same metadata format and swap only the object-store implementation.

## Google Recorder Sync (Pixel)

New voice memos are Google Recorder recordings on the Pixel (from 2026-10-23). The phone is
rooted, and the `pdw-google-recorder` Magisk module runs `pdw ingest google-recorder` there as
root: it reads a copy of Recorder's `recording_database` and posts each finished recording's
`.m4a` and a JSON sidecar (Recorder's uuid, title, UTC start time, duration and place) to
`/ingest/google-recorder/*`. The app writes Drive inbox objects under `google-recorder/inbox/`;
`google_recorder_drive_ingest` (and the resident voice landing worker, which the sidecar
wakes) promotes them into `base_google_recorder.recordings`, and transcription, enrichment and
the timeline pick them up through `marts_voice_memos.recordings`. Details, the module layout
and the on-phone commands are in [docs/agents/voice.md](docs/agents/voice.md#google-recorder-on-the-pixel).

## Apple Notes Sync

Apple Notes follows the Voice Memos split so the Mac never talks to the warehouse or Google Drive
directly:

1. A local macOS CLI snapshots `NoteStore.sqlite`, extracts notes, folders, readable HTML/text, and
   locally available attachments, then posts immutable revision payloads to the app.
2. The app verifies the upload signature and writes the Google Drive inbox objects.
3. A Dagster asset reads inbox metadata, writes latest-note, revision-history, and attachment rows
   to Postgres, then promotes the Drive objects into the library prefix.

Configure the local Mac uploader with the app URL and signing secret by running
`pdw login` once, or by setting the same env vars pdw uses:

```bash
APPLE_NOTES_ACCOUNT=you@example.com
PDW_API_URL=https://your-public-pdw-app
PDW_SECRET_TOKEN=<same-secret-as-pdw-app>
APPLE_NOTES_STORE_PATH=~/Library/Group\ Containers/group.com.apple.notes/NoteStore.sqlite
```

Configure the app/Dagster object store with the shared Drive folder. If
`APPLE_NOTES_GOOGLE_DRIVE_FOLDER_ID` is omitted, the reader falls back to
`VOICE_MEMOS_GOOGLE_DRIVE_FOLDER_ID`. Re-authorize that Google account after adding Apple Notes
reader config so the token includes Drive scope:

```bash
PDW_OBJECT_STORE_GOOGLE_DRIVE_FOLDER_ID=<drive-folder-id>
APPLE_NOTES_GOOGLE_DRIVE_FOLDER_ID=<drive-folder-id>
uv run personal-data-warehouse-google-auth --email you@example.com --write-env
```

Run the local Mac uploader:

```bash
pdw ingest apple-notes
```

Incremental mode keeps local state in
`~/Library/Application Support/personal-data-warehouse/apple-notes-upload-state.json`. If a note's
fingerprint is unchanged, the uploader skips Drive work. If the title, body, folder, timestamps, or
attachment manifest changes, it uploads a new immutable revision under:

```text
apple-notes/inbox/YYYY/MM/<note-id>/<revision-id>.json
apple-notes/inbox/YYYY/MM/<note-id>/<revision-id>.html
apple-notes/inbox/YYYY/MM/<note-id>/<revision-id>/attachments/<attachment-id>-<sha256>.<ext>
```

Deleted notes become tombstone revisions and mark the latest `apple_notes` row as deleted. The
revision history remains in `apple_note_revisions`.

On Zach's MacBook Pro, the local uploader is managed by a per-user macOS LaunchAgent. The checked-in
plist template lives at
`ops/launchd/com.zachlatta.personal-data-warehouse.apple-notes-upload.plist` and runs
`bin/apple-notes-upload-launchd` every five minutes. The wrapper records each run, exit code,
duration, and heartbeat under `~/Library/Logs/personal-data-warehouse/`.

Reviewed Apple Notes writes do not wait for that five-minute upload cycle. A second, resident
LaunchAgent (`com.zachlatta.personal-data-warehouse.apple-notes-mutation-worker`) listens for the
transactional Postgres notification emitted when a request is approved, drains the durable
mutation table immediately, and polls every 30 seconds as a missed-notification fallback. The
five-minute uploader still processes mutations before scanning as a second recovery path.

Install or refresh the LaunchAgent:

```bash
mkdir -p ~/Library/LaunchAgents ~/Library/Logs/personal-data-warehouse
cp ops/launchd/com.zachlatta.personal-data-warehouse.apple-notes-upload.plist ~/Library/LaunchAgents/
launchctl bootout gui/$(id -u)/com.zachlatta.personal-data-warehouse.apple-notes-upload 2>/dev/null || true
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.zachlatta.personal-data-warehouse.apple-notes-upload.plist
launchctl enable gui/$(id -u)/com.zachlatta.personal-data-warehouse.apple-notes-upload
cp ops/launchd/com.zachlatta.personal-data-warehouse.apple-notes-mutation-worker.plist ~/Library/LaunchAgents/
launchctl bootout gui/$(id -u)/com.zachlatta.personal-data-warehouse.apple-notes-mutation-worker 2>/dev/null || true
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.zachlatta.personal-data-warehouse.apple-notes-mutation-worker.plist
launchctl enable gui/$(id -u)/com.zachlatta.personal-data-warehouse.apple-notes-mutation-worker
```

Run it immediately:

```bash
launchctl kickstart -k gui/$(id -u)/com.zachlatta.personal-data-warehouse.apple-notes-upload
launchctl kickstart -k gui/$(id -u)/com.zachlatta.personal-data-warehouse.apple-notes-mutation-worker
```

Monitor it:

```bash
bin/apple-notes-upload-status
launchctl print gui/$(id -u)/com.zachlatta.personal-data-warehouse.apple-notes-upload
launchctl print gui/$(id -u)/com.zachlatta.personal-data-warehouse.apple-notes-mutation-worker
tail -80 ~/Library/Logs/personal-data-warehouse/apple-notes-upload.run.log
tail -80 ~/Library/Logs/personal-data-warehouse/apple-notes-mutation-worker.log
cat ~/Library/Logs/personal-data-warehouse/apple-notes-upload.heartbeat
```

If LaunchAgent runs fail with `PermissionError` or SQLite `authorization denied` for
`~/Library/Group Containers/group.com.apple.notes/NoteStore.sqlite`, macOS Full Disk Access is
blocking the background process. Grant Full Disk Access in System Settings > Privacy & Security
> Full Disk Access to `/bin/zsh` and the signed `pdw` binary (`~/.local/bin/pdw`), then
kickstart the LaunchAgent again.

The Apple Notes uploader uses the same network guard as Voice Memos. Apple Notes-specific
`APPLE_NOTES_UPLOAD_BLOCKED_SSID_PATTERNS`,
`APPLE_NOTES_UPLOAD_BLOCKED_HARDWARE_PORT_PATTERNS`, and
`APPLE_NOTES_UPLOAD_REQUIRE_WIFI_SSID` override the Voice Memos defaults when set.

## Apple Messages Sync

Apple Messages follows the same local-Apple-data path as Apple Notes: the Mac never talks directly
to Postgres or Google Drive. The local uploader snapshots `~/Library/Messages/chat.db`, streams
iMessage, SMS, RCS, chat, handle, join, deletion, and attachment metadata into compressed JSONL
batches, and posts those batches to the app. Attachment binaries are posted separately in bounded
backfill runs so message text can land quickly while large media catches up.

Configure the local Mac uploader with the app URL and signing secret by running
`pdw login` once, or by setting the same env vars pdw uses:

```bash
APPLE_MESSAGES_ACCOUNT=you@example.com
PDW_API_URL=https://your-public-pdw-app
PDW_SECRET_TOKEN=<same-secret-as-pdw-app>
APPLE_MESSAGES_STORE_PATH=~/Library/Messages/chat.db
APPLE_MESSAGES_ATTACHMENT_BYTES_PER_RUN=536870912
APPLE_MESSAGES_ATTACHMENT_COUNT_PER_RUN=200
APPLE_MESSAGES_UPLOAD_WORKERS=4
```

Configure the app/Dagster object store with the shared Drive folder. If
`APPLE_MESSAGES_GOOGLE_DRIVE_FOLDER_ID` is omitted, the reader falls back to
`APPLE_NOTES_GOOGLE_DRIVE_FOLDER_ID`, then `VOICE_MEMOS_GOOGLE_DRIVE_FOLDER_ID`. Re-authorize that
Google account after adding Apple Messages reader config so the token includes Drive scope:

```bash
PDW_OBJECT_STORE_GOOGLE_DRIVE_FOLDER_ID=<drive-folder-id>
APPLE_MESSAGES_GOOGLE_DRIVE_FOLDER_ID=<drive-folder-id>
uv run personal-data-warehouse-google-auth --email you@example.com --write-env
```

Run the local Mac uploader:

```bash
pdw ingest apple-messages
```

Incremental mode keeps local state in
`~/Library/Application Support/personal-data-warehouse/apple-messages-upload-state.sqlite`. The app
writes message, chat, handle, join, deletion, and attachment metadata batches under:

```text
apple-messages/inbox/batches/YYYY/MM/<exported-at>-<batch-sha256>.jsonl.gz
```

The app writes attachment binaries under:

```text
apple-messages/inbox/attachments/YYYY/MM/<message-date>-<attachment-guid>-<content-sha256>.<ext>
```

Dagster exposes `apple_messages_drive_ingest` in the `apple_messages` group. The enabled Drive inbox
sensor checks for new batches every minute, writes `apple_messages`, `apple_message_chats`,
`apple_message_handles`, `apple_message_chat_handles`, `apple_message_chat_messages`, and
`apple_message_attachments`, then promotes Drive objects into the `apple-messages/library/...`
prefix.

On Zach's MacBook Pro, the local uploader is managed by a per-user macOS LaunchAgent. The checked-in
plist template lives at
`ops/launchd/com.zachlatta.personal-data-warehouse.apple-messages-upload.plist` and runs
`bin/apple-messages-upload-launchd` every five minutes.

Install or refresh the LaunchAgent:

```bash
cp ops/launchd/com.zachlatta.personal-data-warehouse.apple-messages-upload.plist ~/Library/LaunchAgents/
launchctl bootout gui/$(id -u)/com.zachlatta.personal-data-warehouse.apple-messages-upload 2>/dev/null || true
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.zachlatta.personal-data-warehouse.apple-messages-upload.plist
launchctl enable gui/$(id -u)/com.zachlatta.personal-data-warehouse.apple-messages-upload
```

Run it immediately:

```bash
launchctl kickstart -k gui/$(id -u)/com.zachlatta.personal-data-warehouse.apple-messages-upload
```

Monitor it:

```bash
bin/apple-messages-upload-status
launchctl print gui/$(id -u)/com.zachlatta.personal-data-warehouse.apple-messages-upload
tail -80 ~/Library/Logs/personal-data-warehouse/apple-messages-upload.run.log
cat ~/Library/Logs/personal-data-warehouse/apple-messages-upload.heartbeat
```

If LaunchAgent runs fail with `PermissionError` or SQLite `authorization denied` for
`~/Library/Messages/chat.db`, macOS Full Disk Access is blocking the background process. Grant Full
Disk Access in System Settings > Privacy & Security > Full Disk Access to `/bin/zsh` and the
signed `pdw` binary (`~/.local/bin/pdw`), then kickstart the LaunchAgent again.

## Apple Contacts Sync

Apple Contacts mirrors the Contacts.app data that Messages uses for names, including iCloud and
local "On My Mac" cards. The uploader snapshots
`~/Library/Application Support/AddressBook`, extracts all contact cards and contact points, and
posts changed rows plus deletion tombstones through `/ingest/apple-contacts/batch`. It never writes
to the live Address Book database.

Configure the local uploader with the same app credentials as the other Mac uploaders:

```bash
APPLE_CONTACTS_ACCOUNT=you@example.com
PDW_API_URL=https://your-public-pdw-app
PDW_SECRET_TOKEN=<same-secret-as-pdw-app>
APPLE_CONTACTS_STORE_PATH=~/Library/Application Support/AddressBook
```

Run it manually:

```bash
pdw ingest apple-contacts --mode incremental
```

Incremental state lives in
`~/Library/Application Support/personal-data-warehouse/apple-contacts-upload-state.sqlite`.
Dagster's `apple_contacts_drive_inbox_sensor` consumes uploaded batches into
`base_apple_contacts.cards` and promotes them from `apple-contacts/inbox/...` to
`apple-contacts/library/...`.

The canonical identity views are:

- `marts_contacts.contacts`: active Google and Apple cards.
- `marts_contacts.contact_points`: normalized phone and email identifiers, one row per card and identity with the
  card's labels (`point_labels`) and `is_primary`. A phone written with `+` keeps its own country code; post-dial
  digits (`;123`, `,,1#`, `ext 12`) are not part of `normalized_value`.
- `marts_contacts.people`, `marts_contacts.person_points`: the cross-book lookup, cards grouped into people by
  email/phone with shared and conflicting identifiers kept visible.
- `marts_messages.apple_messages`: Messages rows with `sender_name`, `sender_address`, and resolved contact
  provenance.

WhatsApp sender resolution also follows `base_whatsapp.chat_participants` LID-to-phone aliases before
joining `base_whatsapp.contacts`, so linked-device-only senders no longer appear missing.

Install or refresh the five-minute LaunchAgent:

```bash
cp ops/launchd/com.zachlatta.personal-data-warehouse.apple-contacts-upload.plist ~/Library/LaunchAgents/
launchctl bootout gui/$(id -u)/com.zachlatta.personal-data-warehouse.apple-contacts-upload 2>/dev/null || true
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.zachlatta.personal-data-warehouse.apple-contacts-upload.plist
launchctl enable gui/$(id -u)/com.zachlatta.personal-data-warehouse.apple-contacts-upload
launchctl kickstart -k gui/$(id -u)/com.zachlatta.personal-data-warehouse.apple-contacts-upload
```

Monitor it with `bin/apple-contacts-upload-status`. If the run cannot read an
`AddressBook-v22.abcddb` store, grant Full Disk Access to `/bin/zsh` and the signed `pdw`
binary (`~/.local/bin/pdw`).

### Alice App Voice Recordings

Alice App voice recordings are archived into the same Google Drive object-storage root using the
Voice Memos sidecar shape. The importer writes a raw recording file plus one storage-location-free
JSON metadata file with the same dated content-hash basename when audio is available:

```text
alice-voice-recordings/library/YYYY/MM/YYYY-MM-DD-<sha256>.<ext>
alice-voice-recordings/library/YYYY/MM/YYYY-MM-DD-<sha256>.json
```

Alice is treated as an archive source named `alice_voice_recordings`, so the importer preserves
whatever the API still exposes and tags Drive object metadata with that source name. Older Alice
items may no longer have a raw media file; those still get a durable metadata sidecar:

```text
alice-voice-recordings/library/YYYY/MM/YYYY-MM-DD-alice-<alice-id>.json
```

If Alice returns a recording webpage rather than raw media, the page is archived too, because it may
contain the only remaining transcript/source artifact:

```text
alice-voice-recordings/library/YYYY/MM/YYYY-MM-DD-<sha256-or-alice-id>.html
```

Alice transcript emails from Gmail are also treated as recovery artifacts. This covers recordings
that Alice no longer exposes through the API, including auto-deleted recordings where Gmail may be
the only remaining source. The Gmail recovery asset writes the email body, transcript attachments,
and any attached audio beside the recording metadata:

```text
alice-voice-recordings/library/YYYY/MM/YYYY-MM-DD-alice-<guid>-<title>.email.md
alice-voice-recordings/library/YYYY/MM/YYYY-MM-DD-alice-<guid>-<title>.email.json
alice-voice-recordings/library/YYYY/MM/YYYY-MM-DD-alice-<guid>-<title>.transcript.txt
alice-voice-recordings/library/YYYY/MM/YYYY-MM-DD-alice-<guid>-<title>.transcript-formatted.docx
alice-voice-recordings/library/YYYY/MM/YYYY-MM-DD-alice-<guid>-<title>.audio.<ext>
```

Configure Alice API credentials and the Drive object-storage root:

```bash
ALICE_VOICE_RECORDINGS_ACCOUNT=you@example.com
ALICE_API_KEY_ID=<alice-api-key-id>
ALICE_API_SECRET_KEY=<alice-api-secret-key>
ALICE_VOICE_RECORDINGS_GOOGLE_DRIVE_ACCOUNT=you@example.com
ALICE_VOICE_RECORDINGS_GOOGLE_DRIVE_FOLDER_ID=<drive-folder-id>
```

If `ALICE_VOICE_RECORDINGS_GOOGLE_DRIVE_ACCOUNT` or
`ALICE_VOICE_RECORDINGS_GOOGLE_DRIVE_FOLDER_ID` are omitted, the importer falls back to the
Voice Memos Drive account and folder settings. The Google account must have a stored token with
Drive scope, using the same auth flow as Voice Memos:

```bash
uv run personal-data-warehouse-google-auth --email you@example.com --write-env
```

Dagster exposes `alice_voice_recordings_import`, `alice_voice_recordings_gmail_recovery`, and
`alice_voice_recordings_drive_ingest` in the `alice_voice_recordings` group. The final asset
materializes the merged API/recovery archive into `base_alice_voice_recordings.recordings` and
`base_alice_voice_recordings.artifacts`, which makes recordings searchable and adds one recording event
to the timeline. `alice_voice_recordings_import_job` runs all three assets daily at 04:17 UTC. This
is the scheduler of record for regular Alice archival. To run the API import manually:

```bash
uv run python -c "from dagster import materialize; from personal_data_warehouse.defs.alice_voice_recordings import alice_voice_recordings_import; raise SystemExit(0 if materialize([alice_voice_recordings_import]).success else 1)"
```

To run the Gmail recovery pass manually:

```bash
uv run python -c "from dagster import materialize; from personal_data_warehouse.defs.alice_voice_recordings import alice_voice_recordings_gmail_recovery; raise SystemExit(0 if materialize([alice_voice_recordings_gmail_recovery]).success else 1)"
```

Dagster uses enabled sensors for the Voice Memos pipeline. The Drive inbox sensor checks for new
Google Drive metadata every minute and launches ingest when it finds work. Backlog sensors then
launch transcription and enrichment when Postgres has unprocessed recordings or transcripts.
An hourly enrichment schedule remains enabled as a repair pass. For a Coolify scheduled task
instead of the Dagster UI:

```bash
uv run python -c "from dagster import materialize; from personal_data_warehouse.defs.apple_voice_memos_drive_ingest import apple_voice_memos_drive_ingest; raise SystemExit(0 if materialize([apple_voice_memos_drive_ingest]).success else 1)"
```

Transcription is a separate Dagster asset. Configure AssemblyAI:

```bash
ASSEMBLYAI_API_KEY=...
VOICE_MEMOS_TRANSCRIPTION_PROVIDER=assemblyai
VOICE_MEMOS_TRANSCRIPTION_BATCH_SIZE=3
AGENT_PROVIDER=codex
AGENT_MODEL=gpt-6.1-sol
AGENT_REASONING_EFFORT=medium
VOICE_MEMOS_ENRICHMENT_LOOKBACK_WEEKS=12
VOICE_MEMOS_ENRICHMENT_BATCH_SIZE=0
```

Run one transcription batch:

```bash
uv run python -c "from dagster import materialize; from personal_data_warehouse.defs.apple_voice_memos_transcription import apple_voice_memos_transcription; raise SystemExit(0 if materialize([apple_voice_memos_transcription]).success else 1)"
```

The transcription asset stores the raw AssemblyAI response JSON in Postgres and also stores
normalized diarized segments for search. AssemblyAI is configured with **Universal-3.5 Pro**
(`universal-3-5-pro`), falling back to `universal-3-pro` then `universal-2`, plus domain keyterms
for Hack Club and common project/product terms. Those three slugs are the only values the API
accepts today; it answers 400 with the valid list for anything else, so a typo fails loud rather
than silently downgrading the model.

Transcript enrichment is a separate agent-backed Dagster asset. It reads completed transcription
runs, asks a one-off subscription-authenticated Codex or Claude Code container to produce structured
JSON, and stores a canonical transcript, calendar match, participants, summary, action items,
evidence, and raw structured result JSON. The agent container receives only the
per-run prompt, schema, and deterministic local CLI helpers, not production API keys.

By default enrichment processes all completed transcripts from the last twelve weeks that have no
finished enrichment. Set `VOICE_MEMOS_ENRICHMENT_BATCH_SIZE` to a
positive number to cap a run; the default `0` means no cap. If a recording does not match a calendar
event, the enrichment still produces a title, recording-based time range, summary, action items,
and transcript. For long recordings, the model returns metadata and speaker/term evidence,
then the pipeline assembles the detailed speaker-labeled transcript locally from diarized segments
to avoid large model responses timing out.

Neither a new `AGENT_MODEL` nor a new prompt version reprocesses finished work: a recording,
attachment or photo that a provider has already enriched stays as it is, and the change applies
to new items. Re-enriching on purpose is explicit: `VOICE_MEMOS_ENRICHMENT_FORCE_PROMPT_VERSION=1`
for recordings, `force_prompt_version=True` on `FileAttachmentEnrichmentRunner` for attachments
and photos.

Run enrichment:

```bash
uv run python -c "from dagster import materialize; from personal_data_warehouse.defs.apple_voice_memos_enrichment import apple_voice_memos_enrichment; raise SystemExit(0 if materialize([apple_voice_memos_enrichment]).success else 1)"
```

### Containerized Agent Enrichment

Voice Memos enrichment runs through a one-off Codex or Claude Code container by default, using your
logged-in CLI subscription instead of API keys. Dagster owns the Docker socket and spawns the agent
container; the agent container does not receive the Docker socket, Dagster env, Postgres URL,
Google tokens, Slack tokens, or API keys.

The agent resource and auth/bootstrap command build the agent image on demand. They derive a tag
like `personal-data-warehouse-agent:<hash>` from everything the build bakes into the image, check
whether that image already exists locally, and build it only when missing. Do not set
`AGENT_DOCKER_IMAGE`; the hash-derived tag is the only supported image path.

The hash covers the agent Dockerfile, its entrypoint, `.dockerignore`, the build flags,
`app/go.mod`/`go.sum` (and a `go.work` or `vendor/` if one appears), and every non-test file of each package the `pdw` CLI imports, with
their `go:embed` files (`pdw_cli_source_files` walks the imports in Python, since the Dagster
container has no Go; `tests/test_agent_image.py` checks it against `go list -deps`). A
server-only or test-only Go edit keeps the tag and reuses the image. Callers that need a
missing tag (pytest workers, overlapping runs, Dagster) take an `flock` on
`$AGENT_IMAGE_LOCK_DIR` (default the temp dir) for that tag, re-check, and only one builds;
the lock dies with its holder, so a failed or killed build leaves nothing behind and the next
caller retries. In the Dockerfile, std and the CLI's third-party packages compile in a layer
keyed on their package list, so a CLI edit recompiles only the module's own packages (Go step
25.8 s → 5.1 s), and the Debian/npm layer is independent of both. Keep the Dockerfile free of
BuildKit-only syntax: production builds it with the Dagster container's Docker 20.10 CLI,
which has no buildx and uses the legacy builder.

For Coolify, add two persistent Docker volumes and mount them into the Dagster app:

```text
pdw-agent-auth -> /agent-auth
pdw-agent-runs -> /agent-runs
```

`pdw-agent-auth` stores the persistent Codex/Claude CLI credential. Normal agent containers never
mount that volume. Before each run, the trusted runner stages only `codex/auth.json` (or
`claude/.credentials.json`) into a small per-run Docker volume. The agent copies that credential
into a tmpfs-backed provider home; both `CODEX_HOME` and `CODEX_SQLITE_HOME` are ephemeral, so
Codex's SQLite state, WAL, sessions, caches, and plugins disappear with the container instead of
churning the shared auth volume. Agent containers cannot use swap, so tmpfs pages cannot spill
back onto the host SSD. Codex runs overlap while the login's access token is more than
`AGENT_AUTH_REFRESH_MARGIN_SECONDS` (default 90 minutes) from expiry. Closer to it, when the expiry
cannot be read, and for Claude, a run holds the provider-auth lock alone and copies only the possibly
refreshed credential back afterward, preserving refresh-token rotation. Per-run credential
volumes are removed after use.

`pdw-agent-runs` is the shared handoff volume for per-run prompts, schemas, local helper tools,
final JSON/message files, and other agent run artifacts. The run volume is never used for
subscription auth.

Also mount the host Docker socket into the Dagster app only:

```text
/var/run/docker.sock -> /var/run/docker.sock
```

Set the Dagster app env:

Codex defaults to `gpt-6.1-sol` with `medium` reasoning. The explicit values below document the
production choice and can be changed when a run needs a different model or reasoning effort.

```bash
AGENT_PROVIDER=codex
AGENT_MODEL=gpt-6.1-sol
AGENT_REASONING_EFFORT=medium
AGENT_AUTH_VOLUME=pdw-agent-auth
AGENT_RUNS_VOLUME=pdw-agent-runs
AGENT_RUNS_DIR=/agent-runs
AGENT_DOCKER_NETWORK=coolify
```

Warehouse access is the real `pdw` CLI, compiled into the agent image from this repo and
authenticated through a short-lived proxy owned by the Dagster process. The container receives
`PDW_API_URL` pointing at that proxy plus a random per-run `PDW_SECRET_TOKEN` — never
`POSTGRES_DATABASE_URL` and never the app's real token. The proxy forwards only read-only tools
(`sql`, `schema_overview`, `describe_table`, `get_object`), caps rows per query, and dies with the
run. Because the Dagster process is the authenticated client, it needs `PDW_API_URL` and
`PDW_SECRET_TOKEN` for the warehouse app; agent runs fail loud if they are unset.

Defaults work on Docker Desktop/OrbStack via `host.docker.internal`. In Coolify, set
`AGENT_DOCKER_NETWORK` to the app network, usually `coolify`; when the network is not `bridge`, the
proxy host defaults to the Dagster container hostname. Override the host only if Docker DNS cannot
resolve that hostname:

```bash
AGENT_DOCKER_NETWORK=coolify
AGENT_TOOL_PROXY_BIND_HOST=0.0.0.0
AGENT_TOOL_PROXY_PUBLIC_HOST=<optional-dagster-container-hostname-or-ip>
```

Log in from the Coolify terminal after the Dagster app can use Docker:

```bash
uv run personal-data-warehouse-agent-auth login codex
uv run personal-data-warehouse-agent-auth status codex
```

The first command also ensures the agent image exists on the Docker host. Normal agent runs perform
the same check, so a fresh deploy can build the new hash-derived image before launching the one-off
agent container.

For Claude later:

```bash
AGENT_PROVIDER=claude
AGENT_MODEL=<claude-model-name>
uv run personal-data-warehouse-agent-auth login claude
uv run personal-data-warehouse-agent-auth status claude
```

Agent run metadata, streamed CLI events, and detected tool-call events are stored in Postgres
tables `agent_runs`, `agent_run_events`, and `agent_run_tool_calls`. The final Voice Memos result
still lands in `apple_voice_memos_enrichments`.

Both providers use the same tool-call parser: Claude assistant `tool_use` blocks
are paired with user-message `tool_result` blocks by `tool_use_id`. Each Claude
call gets its own tool-row index above the run's raw event indexes, including
identical commands in one message. Arguments carry `_pdw_trace` with the original
event index, content-block index, and tool-use ID.

`ContainerAgentRunner.run_with_pdw` and `AgentResource.run_with_pdw` accept optional
`exclude_adapters` and `exclude_refs` collections for benchmark runs. Both default
to empty, retaining the existing tool allowlist. Nonempty exclusions enable
`context` for that run: excluded requests are refused before reaching the app,
and excluded search/context rows and SQL rows with matching identifying cells
are removed before the SQL row cap. Reference matching includes session IDs and
Gmail message IDs, without excluding their shared provider or account.

The caller receives `AgentRunResult.exclusion_counts`: `search_rows_dropped`,
`context_rows_dropped`, `sql_rows_dropped`, and `context_calls_refused`. These
counters never enter agent tool responses or environment variables. This is a
benchmark guard: SQL selecting only text columns without identifying cells
cannot be recognized by cell matching; the benchmark must detect that case
itself from the trace.

The agent integration is exposed to Dagster as an `AgentResource`. The core Docker runner remains
plain Python for testing, while assets receive the resource and use it to start one-off containers.
The Voice Memos enrichment asset consumes this resource by default; other assets can reuse the same
resource later.

Inside the container the agent uses the same `pdw` commands a human would, already authenticated:

```bash
pdw search --priority self,direct,cc 'invoice 4831'    # first move for text/person/topic/id
pdw sql -q 'Read the hit conversation' "SELECT * FROM timeline.context('gmail_email:...', 5, 5)"
pdw schema                                             # only when structured SQL is actually needed
pdw columns base_gmail.messages                        # exact columns and types before relation SQL
pdw sql -q 'why you are asking' "SELECT summary, attendees_json FROM base_google_calendar.events LIMIT 5"
pdw call get_object --data '{"storage_file_id":"..."}'   # then curl the signed download_url
```

Each run also gets a per-run `tools/` directory mounted into the container for the helpers that are
not part of the CLI. The runner exports absolute paths for those because Codex/Claude shell
environments may not preserve `PATH` changes (`pdw` itself lives at `/usr/local/bin/pdw`, so it
needs no such handling):

```bash
"$PDW_TOOL_HELP"
"$PDW_VALIDATE_JSON" candidate.json "$AGENT_SCHEMA_PATH"
```

Two properties make this safe to hand an LLM that reads untrusted content: the container's token is
random per run and worthless once the run ends, and the proxy's allowlist means a `propose_mutation`
or `/ingest/*` call is unreachable no matter what the model is talked into attempting. That is the
whole reason the container does not simply get `PDW_SECRET_TOKEN`. Secret-backed tools should only
be added deliberately, with the understanding that any credential or capability available to a CLI
is also available to arbitrary Bash inside the agent container.

Because the image compiles `pdw` from `app/`, the image tag hashes those sources too: editing the
CLI changes the tag and the next run rebuilds, rather than silently keeping a stale binary.

The canonical `uv run pytest` suite includes the Docker agent integrations. It builds or reuses
the managed image, verifies both agent CLIs and Docker isolation, exercises the real `pdw` proxy
path and allowlist, and locally runs two real subscription-backed agent canaries when the durable
auth volume has a valid login (skipping them with the login command when the login is missing or
expired; run `uv run personal-data-warehouse-agent-auth login codex` and
`uv run pytest tests/test_agent_runner_live.py -k subscription` to run them on purpose), or through a
[model gateway](docs/agents/test-runner.md#the-live-agent-tests) when one is configured. Generic CI
runs the hermetic Docker integrations, including the gateway path against a stub, but leaves the subscription canaries off unless
`RUN_LIVE_AGENT_TESTS=1` is explicit. A local `RUN_LIVE_AGENT_TESTS=0` is an intentional, reported
opt-out; `uv run pytest --unit-only` is the explicit opt-out from every local integration.

## Warehouse Tables

Every name below is the **physical** `schema.relation` you type into SQL, in the
`base_* → derived_* → marts_* → timeline` layout described under
[Warehouse Schema Layout](AGENTS.md#warehouse-schema-layout). The short ids some of these
relations still carry internally (`gmail_messages`, `clean_gmail_inbox`, ...) are *catalog
logical ids*, not SQL: warehouse SQL names them through an `@logical_id` marker, and typing
one bare into `pdw sql` is an undefined-relation error. `src/personal_data_warehouse/warehouse_catalog.json`
is the authority for both, and `tests/test_schema_reorg_contract.py` fails if this document
names a relation that does not exist.

The sync creates and maintains:

- `base_gmail.messages`: latest known state for each Gmail message, keyed by `(account, message_id)`
- `base_gmail.attachments`: latest known state and extracted text for each Gmail attachment
- `ops.gmail_attachment_backfill_state`: per-message marker for attachment backfill progress
- `ops.gmail_sync_state`: per-mailbox sync cursor and last run status
- `base_google_calendar.events`: latest known state for each calendar event
- `ops.google_calendar_sync_state`: per-account/calendar sync token and last run status
- `base_whoop.profiles`, `base_whoop.body_measurements`, `base_whoop.cycles`,
  `base_whoop.recoveries`, `base_whoop.sleeps`, `base_whoop.workouts`: read-only WHOOP v2
  profile/health/activity data
- `ops.whoop_sync_state`: per-WHOOP-collection sync window and last run status
- `private.whoop_oauth_tokens`: private runtime copy of the current rotated WHOOP OAuth token
- `base_apple_voice_memos.files`: latest known metadata for Voice Memos audio files uploaded through Drive
- `derived_voice_memos.transcription_runs`: raw transcription provider results and run state
- `derived_voice_memos.transcript_segments`: normalized diarized transcript segments
- `derived_voice_memos.enrichments`: canonical transcript, calendar match, participants, summary, action items, and evidence
- `base_apple_notes.notes`: latest known state for each Apple Note
- `base_apple_notes.revisions`: every observed Apple Note revision and tombstone
- `base_apple_notes.attachments`: attachment metadata and storage pointers per note revision
- `base_apple_messages.messages`: latest known state for each Apple Messages row, including decoded
  body text, service, tapback/reply/edit metadata, and tombstones
- `base_apple_messages.chats`, `base_apple_messages.handles`, `base_apple_messages.chat_handles`,
  `base_apple_messages.chat_messages`: normalized conversation, participant, and membership tables
- `base_apple_messages.attachments`: attachment metadata and staged Drive storage pointers
- `base_apple_contacts.cards`: latest known state for each local or iCloud Apple contact
- `marts_contacts.contacts`, `marts_contacts.contact_points`: canonical active contacts and normalized identifiers
- `marts_messages.apple_messages`: Apple Messages enriched with contact-backed sender identity
- `ops.ai_processing_agent_runs`, `ops.ai_processing_agent_run_events`,
  `ops.ai_processing_agent_run_tool_calls`: containerized Codex/Claude run audit logs
- `ops.ai_processing_claims`: one lease per (content checksum, task, prompt version), taken before
  a paid attachment, photo or screen run so that no two workers buy the same answer. Attachment and
  photo runs first hold a second lease on the original file's checksum (`original_file_reading`),
  deleted when they finish
- `base_slack.account_identities`: authenticated Slack user identity for each synced Slack account/team
- `base_plaid.items`, `base_plaid.accounts`, `base_plaid.transactions`, `base_plaid.investment_securities`,
  `base_plaid.investment_holdings`, `base_plaid.investment_transactions`, and `base_plaid.liabilities`: raw,
  source-owned Plaid metadata and financial records
- `ops.plaid_sync_state`: per-item/product cursor, status, and last successful sync timestamp
- `private.plaid_item_tokens`: private Plaid access-token storage; excluded from normal read surfaces
- `marts_finance.accounts`, `marts_finance.transactions`, `marts_finance.investment_holdings`,
  `marts_finance.investment_transactions`, and `marts_finance.liabilities`: stable finance-domain
  views over the Plaid source tables

The warehouse also creates read views for current inbox and transcript state:

- `marts_inbox.gmail_threads`: Gmail inbox threads with latest-message summary fields and
  `thread_messages_json` carrying full thread context oldest-to-newest
- `marts_inbox.slack_items`: Slack DMs, mentions, participating threads, and channel unread items for
  the authenticated Slack user when read state is known
- `marts_calendar.events_with_voice_memos`: calendar events joined to matched recording enrichments from every voice source, one row per recording (`recording_source` says which)
- `marts_calendar.unmatched_voice_memos`: completed recording enrichments from every voice source without a calendar match

And every one of those sources also lands on `timeline.events`, the cross-source event stream
that is the recommended starting point — see [The contracts](AGENTS.md#the-contracts).

`base_gmail.messages` stores:

- mailbox/account
- Gmail message and thread IDs
- Gmail history ID
- internal timestamp
- labels
- deletion tombstones
- common headers like `Subject`, `From`, `To`, and `Message-ID`
- extracted `text/plain` and `text/html` bodies
- the raw Gmail message payload as JSON

Attachments are stored in `base_gmail.attachments`, keyed by `(account, message_id, part_id, filename)`.
The sync stores attachment metadata, content hashes, text extraction status, and extracted text for searchable formats.
Supported text extraction includes plain text-like files, HTML, PDF, ZIP contents, and Office Open XML files such as `.docx`, `.pptx`, and `.xlsx`.
Agent vision enrichment stores successful output in the shared `derived_enrichment.file_attachment_enrichments`
table with `text_extraction_status = 'agent_ok'` (or `agent_not_useful` for blank/decorative
images), alongside the provider, model, exact prompt, prompt hash, prompt version, source
extraction status, elapsed time, and processing timestamp. Rows produced by the removed inline
Ollama fallback (`ai_ok`, `ai_ocr_only`, ...) remain for search but are no longer written.
Attachments that cannot be extracted still get metadata rows with `text_extraction_status`.
`file_attachment_enrichments` is the renamed, source-agnostic successor to
`gmail_attachment_enrichments`: the same agent-vision pipeline now also enriches downloaded
WhatsApp image/PDF media (the `whatsapp_media_enrichment` asset), keyed by `content_sha256`
under each source's own `task_type`/`prompt_version`. A file finished under any prompt version or
source is not read again by default. A [photo linked to the same original](docs/agents/other-sources.md#one-original-one-paid-reading)
can share that reading. The second row has `is_reused = 1`.
The agent can look up names and the parent message with the read-only
`pdw` CLI. See `file_attachment_enrichment.py`.

## Pipeline Freshness and Health

Every table in the warehouse belongs to a declared pipeline, and the warehouse measures its own
freshness: what is still arriving, what stopped, and when each source last delivered a row.

- **Registry** (`src/personal_data_warehouse/pipeline_health.py`): `PIPELINES` declares each
  pipeline's cadence, transport, expected data/run intervals, and sync-state table;
  `TABLE_PIPELINES` maps every table to its pipeline with a role (`data` payload, `support`
  dimension, `state` cursor) and the columns that mean "the pipeline wrote this row" and "this
  is when the row's content happened". `tests/test_pipeline_health.py` fails if a warehouse
  table is missing, so new sources cannot ship unmonitored.
- **Collector**: the `pipeline_health` Dagster asset runs every 10 minutes, probes
  `max(<column>)` per table, and writes `ops.pipeline_health` (one row per pipeline) and
  `ops.pipeline_table_freshness` (one row per table). Probes are cost-bounded: a column an
  index leads with, or a table small enough to scan, otherwise the row records
  `probe_status = 'skipped_unindexed'` with the reason. Nothing else in the warehouse is
  mutated.
- **Read interface**: `marts_ops.pipeline_health` and `marts_ops.table_freshness` add the
  derived status — `ok`, `late` (past 2x its expected interval), `stale` (past 6x), `failing`
  (its sync state records an error), `attention` (needs a manual step, e.g. a Plaid re-link),
  `manual` (no cadence expected), `no_data`, or `unknown` (the snapshot itself is stale).
  Status is computed at read time, so it stays honest if the collector stops.
- **Dashboard**: the app serves `/pipelines`, linked from the `/timeline` topbar. Status tiles
  summarize the fleet, pipelines are grouped by kind with the worst first, and each row expands
  to per-table freshness, row counts, sizes, and probe status.

```sql
-- what is not healthy right now
SELECT pipeline, status, last_write_at, last_run_at, last_error
FROM marts_ops.pipeline_health
WHERE status NOT IN ('ok', 'manual')
ORDER BY status, last_write_at;

-- when was Gmail last updated?
SELECT last_write_at, newest_event_at, data_age_seconds, row_estimate
FROM marts_ops.pipeline_health WHERE pipeline = 'gmail';
```

## Slack Image Identification

Answers "who sent this image?" from a picture alone.

**Getting a Slack file's bytes is not part of this** — `get_object` already does it. Pass a
`base_slack.files.file_id` (`F...`) and it returns metadata plus a signed `download_url`; the app
resolves the file live via `files.info` across every configured workspace token and downloads
`url_private` (`app/internal/objectstore/slack.go`). The public `slack-files.com` permalink is
not a substitute: it 404s unless the file was explicitly shared publicly.

```bash
pdw call get_object --data '{"storage_file_id":"F0EXAMPLE123"}'
```

**Fingerprints.** The `slack_file_fingerprints` Dagster asset (hourly `:19`) walks `image/*` rows
newest-first in bounded slices, fetching each file's bytes **through `get_object`** so it needs no
Slack credential of its own, hashing them with the photos pipeline's 256-bit dhash into
`derived_enrichment.media_fingerprints`, and recording the file -> sha link plus status/backoff in
`derived_slack.file_fingerprints`. **Fetched bytes are discarded**: ~905k live Slack images total
~552 GB versus ~200 bytes per fingerprint, and a named file's bytes are one `get_object` call
away. The link table is the cursor, so runs are resumable and a 429 ends a slice without consuming
the file's retry budget.

| setting | default | meaning |
| --- | --- | --- |
| `SLACK_FILE_FINGERPRINT_LIMIT` | 300 | files per run |
| `SLACK_FILE_FINGERPRINT_RUN_SECONDS` | 900 | wall-clock budget per run |
| `SLACK_FILE_FETCH_MAX_BYTES` | 64 MiB | per-file download ceiling |
| `SLACK_FILE_FETCH_TIMEOUT_SECONDS` | 180 | per-request timeout |

**Looking an image up** is plain SQL through the existing query tools; there is no new command.
Hash the local picture, then run the SQL it prints:

```bash
uv run python -c "from personal_data_warehouse.slack_image_lookup import lookup_sql_for_image; \
  print(lookup_sql_for_image('poster.png'))"
```

It ranks `marts_slack.image_fingerprints` by `bit_count` XOR distance, resolving the uploader
through `base_slack.users` and reporting real name, `@handle`, and display name separately.
Distances: 0-6 the same image, 7-16 very likely, 17-28 possibly related, beyond that check by eye.
The hash must come from that Pillow code path; a different resampler silently stops matching.

Coverage query (absence of a match is not proof the image was never sent):

```bash
pdw sql --output json -q "slack fingerprint coverage" \
  "SELECT status, count(*) FROM derived_slack.file_fingerprints GROUP BY 1 ORDER BY 2 DESC"
```

End-to-end check against real Slack bytes, in a throwaway schema, writing nothing to production:

```bash
uv run python scripts/verify_slack_image_lookup.py --file-id F0... [--probe copy.png]
```

## Verification

Run tests:

```bash
uv run pytest
```
