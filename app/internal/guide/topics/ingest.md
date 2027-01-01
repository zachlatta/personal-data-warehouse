# Ingest: local uploaders and credential publishers

These commands run on the machine that holds the data or the login, and they **write to
the warehouse**. Never run one speculatively, and never from a machine that does not
have the source (the Apple sources need macOS with Full Disk Access granted to the
uploader's exec chain).

## `pdw ingest <source>`

| source | what it ships |
| --- | --- |
| `apple-messages`, `apple-notes`, `apple-contacts`, `apple-photos`, `voice-memos` | this Mac's Messages, Notes, Contacts, Photos and Voice Memos; normally run by a LaunchAgent every 5–30 minutes |
| `google-recorder` | Google Recorder's recordings, run as root ON the Pixel by a Magisk service seconds after Recorder saves one (every 5 minutes as the floor); not a Mac command |
| `android-notifications` | every notification the Pixel posts or removes (the listener's spool) and what happens to it on screen (`tail-system-log`'s spool); run as root ON the Pixel by a Magisk service within ~30 s of each notification (every 5 minutes as the floor); not a Mac command |
| `android-messages` | every SMS, MMS and RCS message on the Pixel since `--since` (the switch from the iPhone), read from Google Messages' database, with reactions, edits, receipts and each attachment's file; run as root ON the Pixel by a Magisk service within ~1 minute of each text; not a Mac command |
| `android-photos` | the Pixel's gallery (camera, screenshots, saved images and videos under DCIM/, Pictures/, Movies/), listed by MediaStore and sent with the camera's EXIF, a motion photo's video as its `live_video` rendition; run as root ON the Pixel by a Magisk service seconds after each shot (every 5 minutes as the floor), over Wi-Fi only; not a Mac command |
| `android-location` | approximate network location from the Android helper; root uploader every 15 minutes, durable offline queue; dry run reads queued samples without acquisition |
| `android-screen-time` | an Android device's usage events and daily usage totals (screen time), read through the PDW usage exporter app; run as root ON each Android device by a Magisk service every 5 minutes; not a Mac command |
| `openwhoop` | the OpenWhoop app's WHOOP strap readings (1 Hz heart rate with RR intervals, its own day and activity estimates), read from the app's database; run as root ON the Pixel by a Magisk service every 5 minutes; `--dry-run` prints the phone's sample count per closed hour; not a Mac command |
| `scanner` | documents scanned from the network scanner's own panel: a long-running service on a computer on its LAN (mew) that puts PDW names on the panel's Scan to PC button and sends each scan as a PDF; not a Mac command |
| `browser-history` | this Mac's Chrome, Brave and Safari history (every profile); LaunchAgent every 15 minutes; Safari needs Full Disk Access |
| `x` | his X account (posts and replies, likes, bookmarks, mentions) through the x.com web client's read-only queries with this Mac's Chrome login; needs `X_ACCOUNT`; LaunchAgent every 30 minutes |
| `screen-timelapse` | the periodic whole-screen captures (and accessibility trees) of this Mac and of the phone it images, one file per request; `SCREEN_TIMELAPSE_SOURCES` says which folder is which device; LaunchAgent every 5 minutes |
| `mac-screenshots` | the original file of every screenshot taken on this Mac, to the photo pipeline (`base_mac_screenshots.files`); the app refuses one that shows a password, a token or a login code and it stays here; `MAC_SCREENSHOTS_FOLDERS` names other folders; LaunchAgent every 5 minutes |
| `agent-sessions` | Claude Code, Codex, pi, Muse Code, Argon and OpenClaw transcripts from this machine |
| `muse` | run ON a Muse VM (Meta's hosted agent) by a Muse hook: its transcripts plus its workspace files (memory, goals, feed, podcasts, uploads) |
| `claude-desktop` | this Mac's Claude Desktop session credential, so the server can poll claude.ai conversations |
| `claude-duet` | the claude.ai login that has Duet, found by checking each Chrome-family browser profile on this Mac (hourly LaunchAgent), so the server can poll Duet. `--dry-run` names the profile without uploading; `--stdin` takes a login piped from a secret manager |
| `manual-finance <files-or-dir>` | bank, brokerage and mortgage statements, valuation screenshots, fund documents; the folder name `<institution>-<name>-<mask>/` IS the account. `--evidence-only` for tax returns and supporting records, which are searchable but never booked into the ledger |
| `plaid link|items|update <item>|unlink <item>|sync` | link a genuinely new institution, list Items, repair an existing Item's consent, deliberately retire a duplicate, pull now |

Flags after the source are forwarded to the uploader (`--mode incremental|full`,
`--limit N`, `--dry-run` where supported); `pdw ingest <source> --help` lists them. The
uploader posts through the app's signed ingest endpoints and dedups by content sha, so a
re-run is cheap; upload success means inbox delivery, not that the row is queryable yet —
a Dagster reader promotes it within minutes.

**Plaid repair, not re-link.** `pdw ingest plaid link` is for a new institution only. To
repair an existing Item use `pdw ingest plaid items` to find it, then
`pdw ingest plaid update <item-id>`; a fresh link used as a repair can mint a second live
Item that double-counts net worth. Retire a confirmed duplicate with
`pdw ingest plaid unlink <item-id> --dry-run`, then without the flag.

## Credential publishers

| command | what it does |
| --- | --- |
| `pdw slack publish-session` | reads a Slack web session Zach pastes from a private window on app.slack.com (a console snippet's JSON, then the `d` cookie) that reviewed Slack writes use (polling uses the workspace token); sends nothing to Slack, and is run by hand when a reviewed write fails because Slack refused it |
| `pdw chatgpt publish-session` | captures the chatgpt.com browser session for the server-side ChatGPT poller; the token lives ~10 days and only a running, signed-in browser renews it |
| `pdw whoop publish-session` | captures the app.whoop.com browser session for the private WHOOP source; the sync tries to renew it, and `marts_ops.pipeline_health` (`whoop_private`) says within 30 minutes of a publish whether WHOOP refused |
| `pdw hn publish-session` | captures the news.ycombinator.com login cookie so the Hacker News sync can read the upvoted and hidden lists; long-lived, re-run when `/pipelines` says `action_required` |
| `pdw ingest claude-desktop` | pushes the Claude Desktop session credential |

Each reads a browser or app keychain item, so it must run from a **GUI terminal** on the
Mac that holds the login (SSH cannot reach the keychain), and the keychain prompt must
be answered **Always Allow** — a one-shot "Allow" makes the next scheduled run fail.
`--dry-run` verifies the capture without publishing. When a scheduled publisher fails,
`security` timing out means a keychain prompt nobody can answer (Mac locked, or a
one-shot grant), not a hung binary.

## Setup

- `pdw login` writes `~/.config/pdw/config.json` (0600); `PDW_API_URL` and
  `PDW_SECRET_TOKEN` override it; `pdw config show` prints the resolution with the token
  redacted.
- The binary self-updates in the background at most every five minutes. Leave that on.
  `pdw version` and `pdw update --check` are the first thing to run when the CLI behaves
  oddly. A release that does not start on a machine is refused there: `--check` says why, and
  the `uploader_heartbeats` row of `marts_ops.pipeline_health` reads `failing`.
- Uploaders write through the app, not to storage directly, so a device never holds the
  storage credential. Large files route over Tailscale directly to the app host when
  `PDW_INGEST_TAILSCALE_HOST` names it, lifting the public edge's 100 MiB body cap.

`pdw ingest android-call-recordings` uploads settled BCR audio/JSON pairs on Android.
`pdw ingest android-voicemails` uploads the dialer's downloaded voicemails from a copy of the
call log (root on Android).
