# Local Mac uploaders and their permissions

Moved out of AGENTS.md on 2026-10-01 so the file every session loads holds only the
contracts and the rules every change needs. Start at [AGENTS.md](../../AGENTS.md).

## Where the Mac jobs run from (2026-10-24)

Development moved to mew-dev; porygon keeps no checkout. Each LaunchAgent in `ops/launchd/`
runs its wrapper from the **device runtime** `~/.local/share/personal-data-warehouse` on the
Mac: `bin/` (wrappers, status helpers, `_pdw-upload-lib.sh`) and a 0600 `.env` holding only
device-job settings: accounts, `PDW_INGEST_*`, `VOICE_MEMOS_*`, `SCREEN_TIMELAPSE_SOURCES`, and
`POSTGRES_DATABASE_URL` (the resident mutation workers exit 2 without it). No OAuth tokens or
API keys: those live in the dev `.env` on mew-dev and in production. Wrappers find the runtime from their own path, so
`PDW_INGEST_PROJECT_DIR` is the runtime dir. After changing a wrapper or plist, push it and
run `bin/sync-mac-device-runtime porygon` from a mew-dev checkout: it copies `bin/` and
reloads each installed LaunchAgent whose plist changed. It never writes `.env` and never
installs a new LaunchAgent. Status helpers run there too, e.g.
`ssh porygon '~/.local/share/personal-data-warehouse/bin/apple-messages-upload-status'`.

## pdw CLI Full Disk Access vs self-updates (macOS)

macOS TCC keys a Full Disk Access grant to the binary's code-signing designated
requirement. Unsigned darwin binaries only carry the Go linker's ad-hoc signature, whose
requirement is the cdhash of that exact build — so every pdw self-update used to silently
invalidate pdw's FDA grant (System Settings still showed the toggle on). Fixed by signing
release binaries with a stable identity **in the release workflow**:

- **The `pdw-cli-release.yml` build job signs both darwin binaries** with a pinned,
  sha256-verified `rcodesign` (signs Mach-O from plain PEM files on the Linux runner — no
  macOS runner, keychain, or trust settings involved), using the self-signed 100-year
  `pdw-codesign` certificate from the repo Actions secrets `PDW_CODESIGN_KEY` /
  `PDW_CODESIGN_CERT`, under the stable identifier `com.zachlatta.pdw`. The designated
  requirement — `identifier "com.zachlatta.pdw" and certificate root = H"<cert hash>"` — is
  therefore identical for every release, so TCC grants survive self-updates. Signing runs
  before packaging so `SHA256SUMS` covers the signed bytes; a release build with missing
  secrets **fails loudly** (only unreleased fork-PR dry-runs may skip signing), and
  `selfupdate/workflow_test.go` pins the whole contract.
- **Per-Mac setup is just the grant itself**: install a released binary (`pdw update
  --force` or a release tarball), then toggle pdw on once in System Settings → Privacy &
  Security → Full Disk Access. Done forever on that Mac. Granted on porygon 2026-07-14.
- **If pdw's FDA breaks anyway**, check `codesign -d --verbose=2 ~/.local/bin/pdw`: it must
  show `Identifier=com.zachlatta.pdw` and `Authority=pdw-codesign`. `Signature=adhoc` means
  a local `go build` or pre-signing binary is installed — replace it with a release
  (`pdw update --force`); the existing grant starts matching again with no new GUI toggle.
- **The signing identity must never be regenerated casually**: a new certificate is a new
  requirement, which means a new manual FDA toggle on every Mac that granted against it.
  The canonical copy lives in the GitHub Actions secrets; the original key/cert (plus the
  rcodesign used to mint them) are kept as a local backup in `~/.config/pdw/codesign/` on
  mew-dev (moved from porygon 2026-10-24). If the key is ever lost, generate a new one (openssl self-signed cert with the
  `codeSigning` EKU), update both secrets, and expect one re-toggle per Mac.

The updater runs each new binary once from a temp file beside the installed one before it
replaces it ([app/README.md](../../app/README.md#the-trial-run)). It installs the released
bytes unchanged, so the signature and the grant are the same as before, and `pdw version`
reads nothing that macOS protects, so the trial asks for no permission.

This covers every grant now, because every device-side job runs through the one signed
binary: the uploaders (`pdw ingest <source>`), the Notes/Contacts mutation workers
(`pdw mutations <provider>`), the browser-session publishers (`pdw slack|chatgpt|whoop|hn
publish-session`) and the run heartbeat (`pdw heartbeat`). The LaunchAgents used to keep
pdw OUT of their exec chain and run `uv run python` directly, precisely because an unsigned
self-update revoked the grant; with the stable signing identity that reason is gone, and so
are uv and Python from the chain (`tests/test_device_wrappers.py` pins it). The one-time cost
per Mac is re-issuing each grant to `~/.local/bin/pdw`: Full Disk Access (the uploaders),
Automation → Notes and Automation → Contacts (the mutation workers), Photos (the photos
uploader, alongside the separate PDW Photos Exporter helper grant), and the "Safe Storage"
keychain ACLs (the session publishers, Always Allow). The uv-python path-drift gotcha that
used to break these grants on every `uv` patch bump no longer applies.

## Local Apple Notes Upload Scheduler

This Mac is intended to run the local Apple Notes uploader through a user LaunchAgent:

- LaunchAgent label: `com.zachlatta.personal-data-warehouse.apple-notes-upload`
- Installed plist: `~/Library/LaunchAgents/com.zachlatta.personal-data-warehouse.apple-notes-upload.plist`
- Checked-in plist template: `ops/launchd/com.zachlatta.personal-data-warehouse.apple-notes-upload.plist`
- Wrapper script: `bin/apple-notes-upload-launchd`
- Run cadence: every 300 seconds with `RunAtLoad`
- Command: `pdw ingest apple-notes --mode incremental` (native Go in the signed pdw binary; the wrapper runs nothing else — no uv, no Python)
- Main run log: `~/Library/Logs/personal-data-warehouse/apple-notes-upload.run.log`
- Heartbeat file: `~/Library/Logs/personal-data-warehouse/apple-notes-upload.heartbeat`
- Status helper: `bin/apple-notes-upload-status`

Use these commands when inspecting or repairing it:

```bash
bin/apple-notes-upload-status
launchctl print gui/$(id -u)/com.zachlatta.personal-data-warehouse.apple-notes-upload
launchctl kickstart -k gui/$(id -u)/com.zachlatta.personal-data-warehouse.apple-notes-upload
tail -80 ~/Library/Logs/personal-data-warehouse/apple-notes-upload.run.log
cat ~/Library/Logs/personal-data-warehouse/apple-notes-upload.heartbeat
```

If the plist changes, reinstall it with:

```bash
cp ops/launchd/com.zachlatta.personal-data-warehouse.apple-notes-upload.plist ~/Library/LaunchAgents/
launchctl bootout gui/$(id -u)/com.zachlatta.personal-data-warehouse.apple-notes-upload 2>/dev/null || true
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.zachlatta.personal-data-warehouse.apple-notes-upload.plist
launchctl enable gui/$(id -u)/com.zachlatta.personal-data-warehouse.apple-notes-upload
```

The uploader only sees this Mac's local NoteStore, and macOS only pulls Notes iCloud changes
while Notes.app is running — with the app quit, the store silently freezes and the uploader
reports healthy `selected=0` runs while edits made on other devices never arrive. Each run
therefore ensures Notes.app is running (launched hidden via `open -g -j -a Notes`; see
`app/internal/uploaders/applenotes`). Set `APPLE_NOTES_OPEN_NOTES_APP=0` to disable. If apple_notes data looks
stale despite healthy runs, check the `NoteStore.sqlite-wal` mtime — days old means iCloud
delivery is stalled, not the uploader.

If the run log shows `PermissionError` or SQLite `authorization denied` for
`~/Library/Group Containers/group.com.apple.notes/NoteStore.sqlite`, the LaunchAgent is loaded
correctly but macOS Full Disk Access is blocking the background process. Grant Full Disk
Access to the executable chain used by the job: `/bin/zsh` and the `pdw` binary
(`~/.local/bin/pdw`). Nothing else is in the chain any more — no `uv`, no venv python, and
therefore no uv-python path drift to re-check. The grant survives `pdw update` because release
binaries are signed with a stable identity; if it breaks anyway, `codesign -d --verbose=2
~/.local/bin/pdw` must show `Identifier=com.zachlatta.pdw` (a local `go build` is ad-hoc signed
and does NOT inherit the grant — install a release with `pdw update --force`). Then kickstart
the LaunchAgent again.

## Local Apple Messages Upload Scheduler

This Mac is intended to run the local Apple Messages uploader through a user LaunchAgent:

- LaunchAgent label: `com.zachlatta.personal-data-warehouse.apple-messages-upload`
- Installed plist: `~/Library/LaunchAgents/com.zachlatta.personal-data-warehouse.apple-messages-upload.plist`
- Checked-in plist template: `ops/launchd/com.zachlatta.personal-data-warehouse.apple-messages-upload.plist`
- Wrapper script: `bin/apple-messages-upload-launchd`
- Run cadence: every 300 seconds with `RunAtLoad`
- Command: `pdw ingest apple-messages --mode incremental` (native Go in the signed pdw binary; the wrapper runs nothing else — no uv, no Python)
- Main run log: `~/Library/Logs/personal-data-warehouse/apple-messages-upload.run.log`
- Heartbeat file: `~/Library/Logs/personal-data-warehouse/apple-messages-upload.heartbeat`
- Status helper: `bin/apple-messages-upload-status`

Use these commands when inspecting or repairing it:

```bash
bin/apple-messages-upload-status
launchctl print gui/$(id -u)/com.zachlatta.personal-data-warehouse.apple-messages-upload
launchctl kickstart -k gui/$(id -u)/com.zachlatta.personal-data-warehouse.apple-messages-upload
tail -80 ~/Library/Logs/personal-data-warehouse/apple-messages-upload.run.log
cat ~/Library/Logs/personal-data-warehouse/apple-messages-upload.heartbeat
```

If the plist changes, reinstall it with:

```bash
cp ops/launchd/com.zachlatta.personal-data-warehouse.apple-messages-upload.plist ~/Library/LaunchAgents/
launchctl bootout gui/$(id -u)/com.zachlatta.personal-data-warehouse.apple-messages-upload 2>/dev/null || true
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.zachlatta.personal-data-warehouse.apple-messages-upload.plist
launchctl enable gui/$(id -u)/com.zachlatta.personal-data-warehouse.apple-messages-upload
```

If the run log shows `PermissionError` or SQLite `authorization denied` for
`~/Library/Messages/chat.db`, the LaunchAgent is loaded correctly but macOS Full Disk Access is
blocking the background process. Grant Full Disk
Access to the executable chain used by the job: `/bin/zsh` and the `pdw` binary
(`~/.local/bin/pdw`). Nothing else is in the chain any more — no `uv`, no venv python, and
therefore no uv-python path drift to re-check. The grant survives `pdw update` because release
binaries are signed with a stable identity; if it breaks anyway, `codesign -d --verbose=2
~/.local/bin/pdw` must show `Identifier=com.zachlatta.pdw` (a local `go build` is ad-hoc signed
and does NOT inherit the grant — install a release with `pdw update --force`). Then kickstart
the LaunchAgent again.

### This Mac's chat.db is not the phone's

PDW sees iMessage through the uploading Mac's `chat.db`, and that Mac is its own iMessage
device: what it holds and what the iPhone shows can differ. Until 2026-10-05 the Mac received
nothing live and took every message from Messages in iCloud in one daily batch (about 19:15Z;
`ingested_at − message_at` was 8–24 h, and every row had `ck_sync_state = 1`). From 19:14Z
that day it receives iMessages directly, minutes after they are sent, and **does not upload
them to iCloud** until its own background sync runs (all 69 live-received rows in the first
16 h read `ck_sync_state = 0` with no `ck_record_id`; opening Messages.app or restarting
`imagent` does not force it). So a message that reached the Mac but not the phone — sent
while the phone was in the air, in the reported case — shows up in PDW and in PDW's push
alert but not in iMessage on the phone, and the phone cannot backfill it from iCloud. Read
the CloudKit state from the raw row:

```sql
SELECT message_rowid, message_at, is_from_me,
       raw_metadata_json::jsonb->'raw'->>'ck_sync_state' AS ck_sync_state
FROM base_apple_messages.messages
WHERE account = '<account>' AND message_at > now() - interval '2 days'
ORDER BY message_rowid DESC LIMIT 50;
```

`ck_sync_state = 0` means "only on this Mac so far", not "missing from the phone": the phone
may well have received the same message directly. PDW cannot repair delivery to the phone;
the remedy to try is Messages ▸ Settings ▸ iMessage ▸ Sync Now on the Mac (a GUI session),
which should put the Mac's copy in iCloud for the phone to pull (untested as of 2026-10-06).

Apple Messages SQL starting points are `base_apple_messages.messages`, `base_apple_messages.chats`,
`base_apple_messages.handles`, `base_apple_messages.chat_handles`,
`base_apple_messages.chat_messages`, and `base_apple_messages.attachments`, with the resolved
read view at `marts_messages.apple_messages`.

## Local Apple Contacts Upload Scheduler

This Mac is intended to run the local Apple Contacts uploader through a user LaunchAgent:

- LaunchAgent label: `com.zachlatta.personal-data-warehouse.apple-contacts-upload`
- Installed plist: `~/Library/LaunchAgents/com.zachlatta.personal-data-warehouse.apple-contacts-upload.plist`
- Checked-in plist template: `ops/launchd/com.zachlatta.personal-data-warehouse.apple-contacts-upload.plist`
- Wrapper script: `bin/apple-contacts-upload-launchd`
- Run cadence: every 300 seconds with `RunAtLoad`
- Command: `pdw ingest apple-contacts --mode incremental` (native Go in the signed pdw binary; the wrapper runs nothing else — no uv, no Python)
- Main run log: `~/Library/Logs/personal-data-warehouse/apple-contacts-upload.run.log`
- Heartbeat file: `~/Library/Logs/personal-data-warehouse/apple-contacts-upload.heartbeat`
- Status helper: `bin/apple-contacts-upload-status`

Use these commands when inspecting or repairing it:

```bash
bin/apple-contacts-upload-status
launchctl print gui/$(id -u)/com.zachlatta.personal-data-warehouse.apple-contacts-upload
launchctl kickstart -k gui/$(id -u)/com.zachlatta.personal-data-warehouse.apple-contacts-upload
tail -80 ~/Library/Logs/personal-data-warehouse/apple-contacts-upload.run.log
cat ~/Library/Logs/personal-data-warehouse/apple-contacts-upload.heartbeat
```

If the plist changes, reinstall it with:

```bash
cp ops/launchd/com.zachlatta.personal-data-warehouse.apple-contacts-upload.plist ~/Library/LaunchAgents/
launchctl bootout gui/$(id -u)/com.zachlatta.personal-data-warehouse.apple-contacts-upload 2>/dev/null || true
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.zachlatta.personal-data-warehouse.apple-contacts-upload.plist
launchctl enable gui/$(id -u)/com.zachlatta.personal-data-warehouse.apple-contacts-upload
```

The uploader snapshots every `AddressBook-v22.abcddb` under
`~/Library/Application Support/AddressBook`, including local and account/iCloud stores. It sends
changed cards and tombstones through the app's `/ingest/apple-contacts/batch` endpoint. Dagster's
`apple_contacts_drive_inbox_sensor` consumes them into `base_apple_contacts.cards`; `marts_contacts.contacts`
unions active Apple and Google cards and `marts_contacts.contact_points` provides normalized phones/emails
for identity joins. `marts_messages.apple_messages` uses those points to resolve Messages senders.

If the run log shows `PermissionError` or SQLite `authorization denied` for an Address Book
store, grant Full Disk Access to `/bin/zsh` and the signed `pdw` binary (`~/.local/bin/pdw`),
then kickstart the LaunchAgent.

## Local Apple Photos Upload Scheduler

This Mac is intended to run the local Apple Photos uploader through a user LaunchAgent:

- LaunchAgent label: `com.zachlatta.personal-data-warehouse.photos-upload`
- Installed plist: `~/Library/LaunchAgents/com.zachlatta.personal-data-warehouse.photos-upload.plist`
- Checked-in plist template: `ops/launchd/com.zachlatta.personal-data-warehouse.photos-upload.plist`
- Wrapper script: `bin/photos-upload-launchd`
- Run cadence: every 1800 seconds with `RunAtLoad`
- Command: `pdw ingest apple-photos --mode incremental --limit 100` (override the bounded-run default with `PHOTOS_UPLOAD_LIMIT`; native Go in the signed pdw binary. The wrapper used to run uv DIRECTLY because unsigned pdw self-updates invalidated the TCC grants attributed to it; release binaries are signed with a stable identity now, so pdw is the whole chain and the Full Disk Access grant for the `Photos.sqlite` snapshot moves to `~/.local/bin/pdw`, once)
- Main run log: `~/Library/Logs/personal-data-warehouse/photos-upload.run.log`
- Heartbeat file: `~/Library/Logs/personal-data-warehouse/photos-upload.heartbeat`
- Status helper: `bin/photos-upload-status`

Use these commands when inspecting or repairing it:

```bash
bin/photos-upload-status
launchctl print gui/$(id -u)/com.zachlatta.personal-data-warehouse.photos-upload
launchctl kickstart -k gui/$(id -u)/com.zachlatta.personal-data-warehouse.photos-upload
tail -80 ~/Library/Logs/personal-data-warehouse/photos-upload.run.log
cat ~/Library/Logs/personal-data-warehouse/photos-upload.heartbeat
```

If the plist changes, reinstall it with:

```bash
cp ops/launchd/com.zachlatta.personal-data-warehouse.photos-upload.plist ~/Library/LaunchAgents/
launchctl bootout gui/$(id -u)/com.zachlatta.personal-data-warehouse.photos-upload 2>/dev/null || true
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.zachlatta.personal-data-warehouse.photos-upload.plist
launchctl enable gui/$(id -u)/com.zachlatta.personal-data-warehouse.photos-upload
```

If the run log shows `PermissionError` for `~/Pictures/Photos Library.photoslibrary`, the
LaunchAgent is loaded correctly but macOS Full Disk Access is blocking the background process —
the same FDA/uv-python-path-drift story as the other uploaders above.

The uploader also needs the macOS Photos privacy grant used by PhotoKit. PhotoKit runs in the
hidden native app `~/Library/Application Support/personal-data-warehouse/photos-helper/PDW Photos
Exporter.app`; every helper call goes through LaunchServices so TCC consistently attributes the
grant to `com.zachlatta.pdw.photos-exporter`. Do not replace this with a loose executable: macOS
attributes a command-line PhotoKit request to its responsible parent (Ghostty interactively,
launchd when scheduled), producing a grant that works in only one context. **A scheduled export
never raises the consent prompt**: request access with `pdw ingest apple-photos --authorize`
from a GUI session on that Mac, which must show **PDW Photos Exporter** as the requester. Grant
**Full Access** (Selected Photos is insufficient), then kickstart the LaunchAgent. The helper is
rebuilt only when its checked-in Swift source or privacy plist changes; because it is ad-hoc
signed, such a change resets the grant (the designated requirement is the build's cdhash) and
needs `--authorize` again. Until 2026-09-20 the scheduled export prompted by itself, and on a
headless Mac the rebuild from the Go port parked every export on a dialog nobody could click
until the 3600s per-file timeout — 26 timeouts, six-hour runs, and a `failing` row that took a
day to read — while `sample tccd` sat in `CFUserNotificationReceiveResponse`. Now the export
checks the status and exits with `Photos library access is not determined …`, the runner stops
the batch on that error (a `PhotosAccessError`, never backed off per file) so the run is red
within seconds, and a helper that outlives the export deadline is killed through the pid it
writes to `--pid-path` instead of being orphaned. If a run reports that
Photos access was denied or limited, repair PDW Photos Exporter in System Settings → Privacy &
Security → Photos. LaunchServices invocation is asynchronous and the uploader waits on the app's
redirected result files; do not use `open -W`, which races short-lived helper instances and can
fail with `initial call to kevent() failed: No such process` even when the app launched.

The uploader snapshots `Photos.sqlite` (never reads the live DB) for metadata and candidate
selection, but deliberately never reads `Photos Library.photoslibrary/originals` for media:
under Optimize Mac Storage that tree is only an incomplete cache. Every selected resource is
exported through PhotoKit with iCloud network access enabled, so Photos downloads the complete
original before upload. Scanner selection is limited to `ZBUNDLESCOPE = 0`: nonzero bundle scopes
are transient syndicated/shared records that Photos stores in `ZASSET` but does not expose as
user-library `PHAsset`s. The native helper fetches with `includeAllBurstAssets` +
`includeHiddenAssets`: burst-stack members (`ZVISIBILITYSTATE = 2`) and hidden assets are ordinary
rows in `Photos.sqlite` but are invisible to a default PhotoKit fetch, so without those flags they
are permanently "not available through PhotoKit". Photo and video assets request PhotoKit's
original resource type; Live Photos also request the original paired-video resource under the
still's ZUUID with `role=live_video`. A missing asset, failed iCloud download, empty export, or
size mismatch is a loud run failure that retries later—never a successful local-only coverage
count. Repeated
failures on one file back off exponentially (30 min doubling to 7 days) and are dropped from
selection while backed off, so a file PhotoKit will never export cannot consume the run's
`--limit` slots; after 5 attempts it also stops failing the run and is reported as
`deferred=`/`failed=` in the summary instead. That demotion requires an upload to have succeeded
since the streak began, so a real outage (revoked Photos access, dead network) stays loudly red
rather than going quietly green. `--retry-failed` clears every backoff for an immediate retry.
Complete bytes then go through
`POST /ingest/photos/file/resumable` + `/ingest/photos/metadata`. The app creates a
scoped Google Drive resumable session after its normal content-sha dedup check; the uploader
streams the export to Drive in 16 MiB chunks, resumes from Drive's acknowledged byte after
timeouts, and verifies Drive's final sha256 + size before uploading the envelope. Photo files
therefore have no app/Cloudflare body ceiling and never permanently defer for size. Edited
renditions are not uploaded yet (originals only; the run log counts assets with adjustments).
The scheduled 100-resource limit bounds disk/network work and still walks the backlog because
incremental state selection happens before the limit. For a manual backfill batch, use
`pdw ingest apple-photos --mode incremental --limit N`; `full` is only for intentionally
re-exporting already-complete resources.

Serverside, `photos_drive_inbox_sensor` + `photos_drive_ingest` consume the inbox into
`base_apple_photos.files`; the `photo_identity` asset dedups renditions into logical photos
(`derived_photos.assets` + `derived_photos.asset_files` link/audit rows, 256-bit dhash fingerprints in
`derived_enrichment.media_fingerprints`, 1280px JPEG thumbnails in Drive); `photo_enrichment` runs the
vision agent once per logical photo over `marts_photos.canonical_renditions` (an original that
is also an attachment [is read once](other-sources.md#one-original-one-paid-reading)); the `photo`
timeline adapter emits one event per photo with the AI caption in `search_text`.

Photos SQL starting points are `base_apple_photos.files` (raw renditions), `derived_photos.assets` (one row
per deduplicated logical photo), `derived_photos.asset_files` (identity links + `match_method`/
`match_score` dedup audit), `marts_photos.photos` (assets + caption + rendition counts),
`marts_photos.files` (all renditions across sources), and timeline `source = 'photos'`. Free-text
search: `timeline.search_text()` with `sources => ARRAY['photo']`.

## Pixel photos (`android_photos`)

Zach carries a Pixel from 2026-10-23, so new photos never reach Apple Photos: the iPhone
library ends on 2026-10-24 and every later photo is on the phone. The phone is rooted, so the
uploader runs **on the phone, as root**: `pdw ingest android-photos`, the release
linux/arm64 build, started by the `pdw-android-photos` Magisk module
(`ops/android/pdw-android-photos/service.sh`, wrapper `bin/android-photos-upload-android`,
deployed by the sysadmin repo's `scripts/install-pixel-photos-upload`). The heartbeat is
`android_photos` in `ops.uploader_heartbeats`; the rows land in `base_android_photos.files`.

- **What it reads.** MediaStore (`content query --uri content://media/external/file`), not a
  directory walk: every finished (`is_pending = 0`), untrashed image or video on the primary
  volume under `DCIM/`, `Pictures/` and `Movies/` — the camera, screenshots, images apps save,
  and the iPhone photos the migration copied into `DCIM/`. Those copies merge into their
  Apple assets by perceptual hash (a different source, so the burst guard does not apply),
  and enrichment runs once per logical photo, so they cost an upload, not a caption.
  Files are read from `/data/media/0` (the storage under the FUSE view).
- **What it sends.** The file unchanged, and the shared photo envelope: `source =
  android_photos`, native id = the path under the volume (`DCIM/Camera/PXL_….jpg`), role
  `original`. `captured_at` is MediaStore's `datetaken` (UTC ms), written as the local wall
  clock with the JPEG's EXIF `OffsetTimeOriginal`, or as the UTC wall clock with no offset
  when the file has none (screenshots, videos). Camera make/model and GPS come from the
  JPEG's EXIF (MediaStore has not exposed location since Android 10); MediaStore's row
  (id, owner app, favourite, orientation, duration) is the `android_record` block, and its
  `latitude`/`longitude` are what the identity layer reads as the photo's location.
- **Motion photos.** Pixel Camera appends a motion photo's video (an MP4, HEVC) to the
  JPEG and says where in the XMP: Motion Photo format 1's `Container:Directory` (the
  video's `Item:Length`/`Item:Padding`, laid end to end with the items after it up to the
  end of the file) or the older `GCamera:MicroVideoOffset`. The uploader cuts the video
  out, checks it starts with an `ftyp` box, and sends it as an `.mp4` under the **same
  native id with role `live_video`**, the role an Apple Live Photo's `.mov` has, so the
  identity layer attaches it to the still's photo (`source_id`) and never fingerprints
  it. The still is sent unchanged, video and all: its bytes are the original. An XMP that
  points at something other than an MP4 sends the still alone and counts
  `motion_unreadable` in the run's summary. Motion photos copied from the iPhone (`_MP.HEIC`
  in `DCIM/`) are not split: their Live Photo videos are already in `base_apple_photos.files`.
- **Ledger.** `/data/misc_ce/0/pdw-android-photos/android-photos-upload-state.sqlite` keeps,
  per path, the size, mtime and sha it landed, and whether its motion video was checked
  (`motion_checked`, `motion_sha256`, added in place on 2026-11-08 so files landed before
  then send their video alone, never the still again); an unchanged file is never re-read. An edit
  saved over the file sends the new bytes under the same native id, which the identity
  layer links to the same photo (`source_id`). A deleted photo is NOT tombstoned.
- **Triggered, and awake.** `inotifyd` watches `DCIM/Camera` and `Pictures/Screenshots`
  (the camera renames a finished shot into place; hidden pending names are ignored); each
  event marks a run due and takes a 60 s wakelock. The floor run every 5 minutes covers
  every other gallery folder. A run sends at most 25 files, newest first; a successful run
  that left a backlog or a file still being written asks for the next run at once, so a
  first backfill drains in back-to-back runs. A deferred run (app unreachable) waits for
  the floor. Each run is cut at 960 s, like the Recorder uploader.
- **Wi-Fi only** (Zach, 2026-11-08). Every run first reads `dumpsys connectivity`
  (`common.AndroidWiFiGuard`, strict): unless the default network's transport is Wi-Fi it
  defers before reading MediaStore or hashing a file, and an output it cannot read defers
  too. Tailscale is not the default network there; the transport under it is. A deferred
  run exits 0 and does not ask for a quick re-run, so photos taken away from Wi-Fi go at
  the first 5-minute floor run after the phone joins one. Away from Wi-Fi for more than the
  5-day data window, `/pipelines` reads stale; that is the detector, not a bug.
  `touch /data/misc_ce/0/pdw-android-photos/paused` stops uploads entirely.

On the phone (`ssh pichu`): logs and heartbeat in `/data/misc_ce/0/pdw-android-photos/logs/`,
a manual run is `sh /data/adb/modules/pdw-android-photos/bin/android-photos-upload-android`,
and `pdw ingest android-photos --dry-run --account <email>` lists what would be sent.

## Mac screenshots (`mac_screenshots`)

The screenshots a person takes on a Mac, original files, existing ones included. The periodic
whole-screen captures are another source ([below](#local-screen-timelapse-upload-scheduler)).

- LaunchAgent label: `com.zachlatta.personal-data-warehouse.mac-screenshots-upload`, every 5
  minutes; plist in `ops/launchd/`; wrapper `bin/mac-screenshots-upload-launchd`; status helper
  `bin/mac-screenshots-upload-status`
- Command: `pdw ingest mac-screenshots` (`app/internal/uploaders/macscreenshots`)
- Logs: `~/Library/Logs/personal-data-warehouse/mac-screenshots-upload.run.log` and `.heartbeat`;
  the run heartbeat posts as pipeline `mac_screenshots`. The run log is shipped to Loki, so the
  wrapper passes the uploader's output through a filter: it keeps the counts and says in fixed
  text why a run was deferred, refused a file or failed, never with a file name, path, host or
  Wi-Fi name. A line it does not know is only counted. The heartbeat's last error comes from the
  same text. To see the names, run `pdw ingest mac-screenshots` by hand. A change to what the
  uploader prints needs the same change in the filter (`filter_output` in the wrapper).
- Permission: the Desktop and iCloud Drive are protected folders, so `~/.local/bin/pdw` needs the
  Full Disk Access the other uploaders use. A folder it may not read fails the run, after the
  screenshots in the others are sent.

**What it reads.** The folder macOS is set to save screenshots in
(`defaults read com.apple.screencapture location`), `~/Desktop`, and the Desktop in iCloud Drive,
those that exist, or exactly the folders in `MAC_SCREENSHOTS_FOLDERS` (comma-separated, in the
device runtime's `.env`); a named folder that is missing fails the run. Folders inside them are
not entered. A file counts when it is an image that macOS marked as a screen capture (the mark
survives a rename) or that is named like one.

**What it sends.** The file unchanged, to `/ingest/photos/screenshot`, then the shared photo
envelope: `source = mac_screenshots`, native id = `<device>/<path under the home folder>` (two
Macs name their screenshots alike). `captured_at` is the wall clock in the file's name. The name
has no zone, so the offset is the quarter hour that fits the file's creation time, or this
Mac's own zone when the file was copied here later.

**A screenshot that shows a password, a token or a login code is never stored.** The app reads
the text in each one before it stores a byte, with the check the periodic captures go through
([what it withholds](#local-screen-timelapse-upload-scheduler)). A refused file stays on the Mac
and is asked about again only when its bytes change: crop it or black the secret out, save, and
it is sent. Its envelope is not sent. The run log says `withheld a screenshot: <kinds>`; which
file it was is only in the ledger.

**Ledger and backlog.** `mac-screenshots-upload-state.sqlite` keeps the answer for each path. A
run asks about at most 40 files, newest first, so a first run's backlog drains over several runs,
and stops at the first failed upload. A file iCloud cannot download is skipped, and the run fails
so `/pipelines` says so.

**Covered Macs.** Read the `mac_screenshots` scopes in `marts_ops.source_upstream_health`.
These are the Macs that have reported screenshots or browser history. The browser
uploader runs on macOS and supplies the same account and device even when a browser
refuses a read. This gives an independent check without guessing from CPU architecture
or keeping machine names in source. A Mac that has sent neither report is outside this
list. A Mac known only through browser history reads `unknown` until its first
screenshot report, even if the folders are empty.

**Per-Mac freshness.** Every run posts the newest screenshot the app has not refused, with its
path. `marts_ops.source_upstream_health` has one `mac_screenshots` row per Mac and reads `late`
when that exact file has not landed. When a folder, a file's capture mark or the save-folder setting
could not be read, the observation carries a `read_error` and the row reads `failing` until a run
reads everything; only a folder that does not exist, a file without the mark and a setting macOS
says is not set are passed over.

`pdw ingest mac-screenshots --dry-run` lists what would be sent and records nothing. Install on
each Mac, from a development checkout, once the runtime's `.env` there has `MAC_SCREENSHOTS_ACCOUNT`
(or `PHOTOS_ACCOUNT`):

```bash
bin/sync-mac-device-runtime <mac>
plist=com.zachlatta.personal-data-warehouse.mac-screenshots-upload.plist
scp ops/launchd/$plist <mac>:Library/LaunchAgents/
ssh <mac> "launchctl bootstrap gui/\$(id -u) Library/LaunchAgents/$plist"
```

### Adding a photo source (google_photos Takeout import, manual imports, ...)

The photos pipeline is multi-source by construction: Apple Photos, the Pixel
(`android_photos`) and the Macs' screenshots (`mac_screenshots`, both above) use it.
`PHOTO_SOURCE_RELATIONS` in `src/personal_data_warehouse/relations.py` is THE extension point —
it drives Drive-ingest routing, the identity runner's scan, and the `marts_photos.files` union.
To add a source:

1. **Raw table**: add `<source>` to `SOURCE_RAW_SCHEMAS`, a `("<source>_files", "<source>",
   "files")` relation row, and a `TableSpec(PHOTO_SOURCE_FILE_COLUMNS, ...)` in `postgres.py`
   (same shared column list and provenance primary key as `apple_photos_files`), then add the
   table to `_PHOTO_TABLES` and `TIMELINE_TABLE_COVERAGE` (a `detail` of `photo_assets`).
2. **Registry**: one entry in `PHOTO_SOURCE_RELATIONS` (`"<source>": "<source>_files"`). Unknown
   sources fail loud at ingest — register before uploading.
3. **Uploader**: post the shared envelope (`app/internal/uploaders/photos/envelope.go`,
   `source="<source>"`, native id + role per file, raw record under a source-named key like
   `takeout_sidecar`) to `/ingest/photos/file/resumable` + `/ingest/photos/metadata` via
   `ingestclient.Client.UploadPhotoFile`/`UploadPhotoMetadata`. Live/motion
   components upload under the same native id with `role=live_video`; edited outputs use
   `role=edited`.
4. **Precedence**: slot the source into `PHOTO_SOURCE_PRECEDENCE`
   (`src/personal_data_warehouse/photo_identity.py`) so canonical-field resolution knows who
   wins when renditions disagree.
5. Nothing else: identity/dedup (incl. the burst guard and cross-source perceptual merge),
   thumbnails, enrichment, timeline, and search all follow automatically from the registry.

## Local Browser History Upload Scheduler

The Mac that Zach browses on runs the browser-history uploader through a user LaunchAgent:

- LaunchAgent label: `com.zachlatta.personal-data-warehouse.browser-history-upload`
- Checked-in plist template: `ops/launchd/com.zachlatta.personal-data-warehouse.browser-history-upload.plist`
- Wrapper script: `bin/browser-history-upload-launchd`; status helper `bin/browser-history-upload-status`
- Run cadence: every 900 seconds with `RunAtLoad`
- Command: `pdw ingest browser-history --mode incremental` (native Go,
  `app/internal/uploaders/browserhistory`)
- Logs: `~/Library/Logs/personal-data-warehouse/browser-history-upload.run.log` and `.heartbeat`;
  the run heartbeat posts as pipeline `browser_history`

It reads every profile of Chrome (`~/Library/Application Support/Google/Chrome/<profile>/History`),
Brave (`…/BraveSoftware/Brave-Browser/<profile>/History`) and Safari (`~/Library/Safari/History.db`
plus Safari 17 profiles under `Profiles/<uuid>/History.db`). Each database is **copied** with its
`-wal`/`-journal` sidecars to a temp directory before it is opened: Chromium holds `History` under
an exclusive lock while running, and nothing may write to a live browser store. Times convert from
Chromium's microseconds since 1601 and Safari's seconds since 2001. The state file keeps one
upload mark per (browser, profile) — the last visit shipped, with its id, time and URL — and both
browsers' visit ids are AUTOINCREMENT, so within one database every newer visit (including ones
sync delivered from another device) is above it. **An id does not name a visit on its own:**
clearing all history makes Chromium drop and create its visits table again, and ids restart at 1.
A database that no longer holds the mark's own visit is therefore read from the start, whatever
its highest id is. That also happens once when the visit expired or was deleted, or when the state
file is from before the time and URL were kept; the re-read moves the mark to a visit that is
there, so the next run does not repeat it. Safari's visit ids are AUTOINCREMENT too; whether
clearing its history restarts them is not known, and the same check covers it if so.
The warehouse key is `(account, device, browser, profile, visit_id, visited_at)`, so a re-send
changes nothing and a reused id is a second row; both timeline adapters carry `visited_at` in
`event_id` and `source_pk`. A timeline ref saved before it did (it ends at the visit id) still opens
in `timeline.context()`, `pdw context` and the app; `timeline.events` itself holds only the longer id.
History deleted in the browser is **not** deleted from the warehouse. A first run backfills
everything the browsers still hold (Chrome keeps ~90 days, Safari ~a year).

**Search terms.** Chromium's `keyword_search_terms` (omnibox searches) wins; otherwise the
query of a known search engine's results URL (Google, Bing, DuckDuckGo, Brave Search, Kagi,
Yahoo, Ecosia) fills `search_term`, which is how Safari searches are captured.

**Timeline volume.** Every visit lands in `base_browser_history.visits`, but a visit per
timeline row would put redirect hops, subframe loads, reloads and tab-switch revisits into the
BM25 index and the embedding queue. The `browser_visit` adapter therefore emits only page views:
not a redirect hop (`is_redirect = 0`), not `auto_subframe`/`manual_subframe`/`reload`, and not
a revisit of the same page (`url_id` and `url`) in the same profile within 30 minutes of a previous visit.
`browser_search` emits the same filter for visits with a `search_term`, titled
`Searched: <term>`. Both are `self` (Zach did it). `context` is the profile's UTC day, so
`timeline.context()` on a hit shows what else was read around it.

**Full Disk Access.** Safari's `History.db` always needs it, and macOS can refuse Chrome's or
Brave's data folder too (`operation not permitted`). If the run log
shows `Could not open … Grant Full Disk Access`, the browsers it could read were
still uploaded and the run exits 1 (so `/pipelines` reads `failing`, and so does the browser
history row of `marts_ops.source_upstream_health`, which names what was refused): grant Full
Disk Access to `/bin/zsh` and `~/.local/bin/pdw` (System Settings → Privacy & Security →
Full Disk Access → `+`, ⌘⇧G to type the path), then
`launchctl kickstart -k gui/$(id -u)/com.zachlatta.personal-data-warehouse.browser-history-upload`.

Install or reinstall:

```bash
cp ops/launchd/com.zachlatta.personal-data-warehouse.browser-history-upload.plist ~/Library/LaunchAgents/
launchctl bootout gui/$(id -u)/com.zachlatta.personal-data-warehouse.browser-history-upload 2>/dev/null || true
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.zachlatta.personal-data-warehouse.browser-history-upload.plist
launchctl enable gui/$(id -u)/com.zachlatta.personal-data-warehouse.browser-history-upload
```

SQL starting points: `base_browser_history.visits`; timeline `source = 'browser_history'`
(`kind` `visit` or `search`); search scope `sources => ARRAY['browser_history']`.

## Local X Upload Scheduler

The Mac whose Chrome is signed in to x.com (porygon) reads Zach's own X account through a user
LaunchAgent:

- LaunchAgent label: `com.zachlatta.personal-data-warehouse.x-upload`
- Checked-in plist template: `ops/launchd/com.zachlatta.personal-data-warehouse.x-upload.plist`
- Wrapper script: `bin/x-upload-launchd`; status helper `bin/x-upload-status`
- Run cadence: every 1,800 seconds with `RunAtLoad`
- Command: `pdw ingest x --mode incremental` (native Go, `app/internal/uploaders/x`)
- Logs: `~/Library/Logs/personal-data-warehouse/x-upload.run.log` and `.heartbeat`; the run
  heartbeat posts as pipeline `x`
- Settings: `X_ACCOUNT=<handle>` in the device runtime's `.env` (required);
  `X_REQUEST_DELAY_MS` (median gap, default 3000), `X_START_JITTER_SECONDS` (default 600),
  `X_FOLLOWER_SWEEP_INTERVAL_HOURS` (hours between completed follower sweeps, default 6)
  and `X_USER_AGENT` (default: built from the installed Chrome's version) are optional

**Why it runs on the Mac and spends the browser's own login.** X offers no API for a person's
own likes, bookmarks and mentions short of a paid developer plan, but the x.com web client
reads all of them from its GraphQL API with the browser's cookie. The uploader reads that
cookie (`auth_token`, `ct0`, `twid` on `.x.com`) out of Chrome with the same Chromium cookie
code the session publishers use, so it needs the "Chrome Safe Storage" keychain item with
Always Allow for `/usr/bin/security`, exactly like `chatgpt-auth`. The cookie never leaves the
Mac: every request comes from the network and the session X already sees Zach use, and only
what was read goes to the warehouse. Over SSH the login keychain is locked (`security` exits
36), so test it under launchd (`launchctl kickstart`), not from an SSH shell.

**What a run reads.** Seven streams, each a read-only GraphQL query: `posts`
(`UserTweetsAndReplies`: his posts, replies and reposts, plus the posts he replied to as
context), `likes` (`Likes`), `bookmarks` (`Bookmarks`), `mentions`
(`NotificationsTimeline` with `timeline_type: Mentions`), `notifications`
(`NotificationsTimeline` with `timeline_type: All`: likes, reposts, replies, quotes, mentions,
and follows on his account, landing in `base_x.notifications` plus embedded tweets in
`base_x.posts` and expanding every grouped actor into `base_x.post_engagements`), `followers`
(`Followers`: paged sweep of who follows his account, landing in `base_x.followers` and
`base_x.follower_events`), and `engagements` (`Retweeters`, `SearchTimeline` for
`quoted_tweet_id:<id>`, and `TweetDetail` for replies on his authored posts whose counts grew,
were flagged by a notification, or are due for a refresh, landing one row per
`(account, post_id, actor_user_id, engagement_type)` in `base_x.post_engagements` so grouped
notifications never drop anyone; existing state DBs whose `posts` backfill already finished run
one paced `posts` history re-walk tracked by `sync_flags.authored_posts_seeded` to seed all
historical authored posts, and per-`(post, kind)` resume cursors plus `last_attempted_at`
rotation let large posts finish across runs without starving other posts; first-walk reposters
on historical posts (>7 days old) carry `is_initial_snapshot = 1` so they stay in
`base_x.post_engagements` without flooding `timeline.events`). `UserTweetsAndReplies` requires
the web client's per-request `x-client-transaction-id` header (otherwise x.com answers
404): `Discover` parses `x.com/home`'s `twitter-site-verification` meta tag,
`loading-x-anim-0..3` SVG animation paths, and `ondemand.s.*.js` bundle to generate it
(`txid.go`) on every GraphQL request. If X ever changes that scheme and
`UserTweetsAndReplies` answers 404 again, the run falls back to `UserTweets` (posts,
reposts and quotes) for the rest of that run so non-reply posts keep landing. Backfill
and catch-up cursors record which GraphQL operation wrote them, so switching from
`UserTweets` (or an untagged pre-migration state row) to `UserTweetsAndReplies`
automatically resets and re-backfills `posts` history from the start, while a transient
`UserTweets` fallback never overwrites or completes a `UserTweetsAndReplies` backfill. Every
run reads each stream newest-first until a page holds nothing it has shipped before (at most
`--pages`, 3), then walks `--backfill-pages` (5) further into history from the cursor the last
run stopped at (kept in `~/Library/Application Support/personal-data-warehouse/x-upload-state.sqlite`).
So the first sync of years of likes takes many runs rather than one burst. A catch-up cut short
while its pages still held new items (the page budget after an outage, a rate limit, an
error) saves its cursor as an open gap, and later runs resume each gap until it reaches items
already shipped, so an outage delays items rather than losing them. `--mode full`
restarts every history walk. X's profile timelines stop at roughly the newest few thousand
posts, so older history needs the X data archive, which this does not read.

**The live client's bundles are read on every run.** The GraphQL query ids rotate and the
feature switches change; `Discover` loads `x.com/home` with the session, then the
`main.*.js` bundle it names on `abs.twimg.com`, for the web client's public bearer token and
the current query ids. Operations the page did not name fall back to the ids read on
2026-11-27 (`fallbackOperations` in `client.go`). If x.com stops naming a bundle with the
token, the run fails with "X changed its web client".

**Failure modes.** A 401/403 is a rejected session and stops the run (exit 1, `/pipelines`
reads failing through the heartbeat): sign in to x.com in Chrome on porygon as the
`X_ACCOUNT` handle, then kickstart the job. A 429 stops that stream until the next run and the
run still exits 0; `x-rate-limit-remaining: 0` ends the run after the page it came with. Any
other failure of one stream fails the run after the others ran. The run refuses a browser
signed in to a different account than `X_ACCOUNT`.

**Account risk.** Slack signed Zach out of every device when a Go client spent his desktop
session ([slack.md](slack.md#publishing-the-slack-session-a-paste-never-a-capture)), and X
locks accounts it reads as automation. This uploader keeps to a person's volume (a few
requests per stream every 30 minutes) and never writes to X. Unlike the Slack rule, Zach
asked on 2026-11-27 for the X traffic to read like his browser rather than a scheduled job,
so every run (`pace.go`, all of it seeded and injected so the tests are deterministic):

- waits a random 0-10 minutes before its first request, off launchd's exact 30-minute grid;
- spaces requests a random half to twice 3 s apart, with a longer "reading" pause of 4-15x
  about one gap in ten;
- shuffles the order of the six streams, lets each sit out about one run in ten (never all
  of them; a dry run skips none), and varies each walk's page budget between half and all of
  `--pages` / `--backfill-pages`;
- sends what the installed Chrome sends: a User-Agent with that Chrome's major version (read
  from the app bundle with `defaults read`; a session from Arc, Vivaldi or another browser that
  numbers its bundle its own way keeps the default User-Agent), the matching `sec-ch-ua` client hints,
  `sec-fetch-*`, `Accept-Language`, and as Referer the x.com page the web client would make
  that call from (`/<handle>/with_replies`, `/<handle>/likes`, `/i/bookmarks`,
  `/notifications/mentions`, `/notifications`, `/<handle>/followers`);
- after a 429 or `x-rate-limit-remaining: 0`, keeps that stream off x.com past X's own reset
  and for at least 35-75 minutes (state table `cooldown`); after a 401/403 (signed out or
  challenged), keeps every run off x.com for 2-6 hours, exiting 1 so `/pipelines` shows it.
  The same holds for the two calls every run makes before the streams: a `/home` load that is
  refused or bounced to a login or account-check page, and the account lookup (a 429 there
  cools the whole run down and exits 0, as a rate-limited stream does).
  After signing back in, `pdw ingest x --clear-cooldown` lifts that.

It still runs on Go's TLS, so this is camouflage of the request pattern, not a browser. If
x.com ever signs him out, asks him to verify the account, or locks it, unload the LaunchAgent
and tell him.

**Not covered:** DMs (X moved them to its encrypted chat; this uploader does not attempt
them), likes or bookmarks taken back (the row stays), and his home timeline, which is never
read.

Install or reinstall (after a `pdw` release with `ingest x` is on porygon and
`bin/sync-mac-device-runtime porygon` has copied the wrapper):

```bash
cp ops/launchd/com.zachlatta.personal-data-warehouse.x-upload.plist ~/Library/LaunchAgents/
launchctl bootout gui/$(id -u)/com.zachlatta.personal-data-warehouse.x-upload 2>/dev/null || true
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.zachlatta.personal-data-warehouse.x-upload.plist
launchctl enable gui/$(id -u)/com.zachlatta.personal-data-warehouse.x-upload
```

**Followers and unfollowers.** A full follower list is walked incrementally across runs
(up to `--backfill-pages` per run, paced like every other stream) in `follower_sweep` /
`follower_sweep_seen` in `x-upload-state.sqlite`. Unfollowers are detected **only** when a
sweep reaches a terminal cursor (`0|...`, empty, or repeated cursor), never on a partial,
rate-limited, or mid-sweep empty page (up to 3 consecutive empty pages with live cursors
before aborting the sweep), and a sweep that sees fewer than 90% of the previous completed
baseline (when baseline ≥ 20) or fewer than 85% of the account's reported follower count
from `UserByScreenName` (when ≥ 20) aborts unfollow detection to guard against truncated
API responses. When a sweep completes cleanly, any active follower not seen
in that sweep is marked `is_following = 0` with `unfollowed_at` stamped in `base_x.followers`
and an `unfollowed` row in `base_x.follower_events`. After a sweep finishes, the next sweep
waits `X_FOLLOWER_SWEEP_INTERVAL_HOURS` (default 6 h; `--mode full` starts immediately).
Initial baseline followers carry `is_initial_snapshot = 1` so day-1 backfill stays in
`base_x` without flooding `timeline.events`.

**Count history.** `base_x.posts` upserts each read's counts, so the ingest also appends
`base_x.post_metric_snapshots` (PK `(account, post_id, observed_at)`, `observed_at` = the
batch's `exported_at`): one row for every read of a post Zach wrote (posts, quotes, replies;
not reposts, whose counts are the reposted post's), in any batch, and none when all six
counts equal the post's previous snapshot. A reading is either a top-level `post` record of
his, or a post of his embedded in another record's raw JSON: the `engagements` stream never
sends his post as a record of its own (`Retweeters` returns users, the quote search keeps
only other people's quotes, `TweetDetail` skips the post it walks), so its counts arrive as
`quoted_status_result` inside each quote's raw, and notifications embed his tweets the same
way. Every embedded copy is read at the batch's `exported_at`; a top-level record of the same
post in that batch wins, and among several embedded copies the highest counts (views first)
win. The live ingest and the backfill share this extraction
(`x_drive_ingest.batch_post_metric_snapshot_rows`). Insert only; replaying a batch writes
nothing. The tracking window is whatever the uploader re-reads (the newest `posts` page
each run, plus the quotes of his posts that the per-post reads and notifications carry);
nothing refreshes older posts on purpose. History before the table existed was replayed once from the Drive
library with `python -m personal_data_warehouse.x_metric_snapshot_backfill` (dry run by
default; `--apply` writes, holding the X ingest lock; a second `--apply` writes 0). A
backfilled row older than a live one is compared only with its own predecessor, so a live
row may repeat the counts of a backfilled row just before it.
`marts_ops.x_post_engagement_coverage` is the completeness check: per post, the newest
`retweet_count`/`quote_count` against the reposter/quoter rows in `base_x.post_engagements`
(`repost_gap`, `quote_gap`, `coverage_status` in `complete`, `partial`, `not_recorded`,
`no_amplification`). A positive gap is people not walked yet or not listed by X (protected or
deleted accounts); a negative one is people who took it back, whose rows stay; one person
quoting twice is two quotes and one row.

SQL starting points: `base_x.posts` joined to `base_x.user_posts` on `(account, post_id)`,
`base_x.post_engagements` (one row per `(post_id, actor_user_id, engagement_type)` for who
reposted, quoted, replied to, or liked each post — e.g.
`SELECT occurred_at, actor_screen_name, actor_name, post_id FROM base_x.post_engagements WHERE engagement_type = 'repost' ORDER BY occurred_at DESC`),
`base_x.notifications` (raw NotificationsTimeline items),
`base_x.followers` (`is_following = 1` current, `0` unfollowed with `unfollowed_at`), and
`base_x.follower_events` (`followed`/`unfollowed` transitions),
`base_x.post_metric_snapshots` (a post's count curve:
`SELECT observed_at, view_count, like_count, retweet_count, quote_count FROM base_x.post_metric_snapshots WHERE post_id = '<id>' ORDER BY observed_at`),
and `marts_ops.x_post_engagement_coverage` (X's repost and quote counts against the people
recorded per post);
timeline `source = 'x'` (kinds `post`, `post_engagement`, `notification`, `follower_event`);
search scope `sources => ARRAY['x']`.

## Local Screen Timelapse Upload Scheduler

The screen timelapse is a periodic image of a device's whole screen, about once a minute while
it is unlocked and in use, plus the accessibility tree of the same moment when the capture loop
could read one. The **capture** belongs to the sysadmin repository
(`scripts/periodic-screenshot-*` for the Mac, `crobat/phone-capture/` for the iPhone,
`scripts/pixel-screen-timelapse-*` for the Android phone); this repository only **uploads**
what those loops wrote:

- LaunchAgent label: `com.zachlatta.personal-data-warehouse.screen-timelapse-upload`
- Checked-in plist template: `ops/launchd/com.zachlatta.personal-data-warehouse.screen-timelapse-upload.plist`
- Wrapper script: `bin/screen-timelapse-upload-launchd`; status helper `bin/screen-timelapse-upload-status`
- Run cadence: every 300 seconds with `RunAtLoad`
- Command: `pdw ingest screen-timelapse` (native Go, `app/internal/uploaders/screentimelapse`)
- Logs: `~/Library/Logs/personal-data-warehouse/screen-timelapse-upload.run.log` and `.heartbeat`;
  the run heartbeat posts as pipeline `screen_timelapse`

**Which folder is which device.** `SCREEN_TIMELAPSE_SOURCES` in the repo `.env` is a list of
`device=folder` pairs; the device is the screen's, never the uploading host's, because the Mac
that images the phone uploads the phone's frames too. On crobat:
`SCREEN_TIMELAPSE_SOURCES=crobat=~/Pictures/Screenshots/periodic,joltik=~/Pictures/PhoneScreenshots/joltik`.
On porygon (it imaged the iPhone on the office network, and pulls the Android phone's frames):
`joltik=~/Pictures/PhoneScreenshots/joltik,pichu=~/Pictures/PhoneScreenshots/pichu`.
Unset, it is `<short hostname>=~/Pictures/Screenshots/periodic`.

**What a file is.** The name is all the metadata (`app/internal/timelapsefiles`):
`periodic-screenshot-<stamp>-display-<n>.heic` (a pre-2026-05-23 single-display frame has no
`-display-<n>`), `periodic-screenshot-<stamp>.ax.json.gz`, `phone-screenshot-<stamp>.png` and
`phone-ax-<stamp>.json` for the iPhone, and `phone-screenshot-<stamp>.avif` and
`phone-ax-<stamp>.xml.gz` (gzipped `uiautomator dump`) for the Android phone. The stamp is the
capture host's local wall time; the uploader resolves it in the host's zone, and in the repeated
fall-back hour picks the instant nearest the file's mtime (birth time reads 1969 on these files).
A stamp may end in its UTC offset (`2026-10-23_21-09-00-0400`), and then it names exactly that
instant whatever the uploader's zone: the Android phone writes one because porygon uploads its
frames, and the phone travels while porygon does not. The app refuses a `captured_at` that
disagrees with an offset stamp. A screenshot and the tree of
its moment share the stamp, so they share `(device, captured_at)`, which is the whole link
between the two tables. Anything else in the folder (`.tmp`, a not-yet-gzipped `.ax.json`) is
ignored, and a file younger than two minutes waits for the next run.

**One request per file, and no inbox.** Each file goes to `/ingest/screen-timelapse/file`
exactly as written, except for the card guard below. The app checks it for secrets, stores the bytes under `screen-timelapse/library/<device>/<UTC day>/` and writes
the file's row before it answers, so nothing has to promote it; it also provisions the two
tables itself (identical to the Python `TableSpec`, pinned by
`tests/test_screen_timelapse_store.py`). Dedup is the row: a resend of a moment whose row has
the same sha is answered from Postgres without touching Drive, and a new file is stored with the
Drive per-upload dedup search skipped. A store that succeeds with a failed row write answers an
error and the file is sent again (worst case an orphaned Drive object, never a row without
bytes).

**A screen that shows a password, a token or a login code is never stored.** The app checks
every screenshot and every tree before it writes a byte (`app/internal/screenguard`, called
from `/ingest/screen-timelapse/file` and `/ingest/photos/screenshot`), so no device and no old
client can skip it. The check is in the app and not on the device because most frames have no
recogniser where they are made (a phone or a Kindle uploads its own) and a frame may have no tree
at all, or a tree of another window than the one that shows the secret.

- **What it reads.** A tree's text, and an image's text through `tesseract` (HEIC and AVIF
  through libheif first), which is why `app/Dockerfile` is Debian and not distroless. Both
  become the same segments with positions, so a value is found beside or under its label.
- **What it withholds.** `password`, `token`, `login code`, `private browsing` (what a browser
  writes in its own private window) and `unreadable` (a file that will not decode, a tree that
  will not parse, an image that takes over a minute). When it is unsure it withholds. A video
  call's join link does not count: its `pwd=` is an address everyone invited has.
- **The answer** for a client that advertises withheld support (`X-PDW-Withheld-Support: 1`)
  is `200 {"withheld": true, "reasons": [...]}`: kinds only, never the text, in the log too.
  Nothing is stored. The uploader records `withheld: <kinds>` in its ledger, keeps the file on
  the device even with `--delete-after-upload`, and does not send it again until it is edited;
  then the app checks it again.
- **Old clients without withheld support** (e.g. an older binary running `--delete-after-upload`
  that would treat HTTP 200 as stored and unlink the local file) omit that header and receive a
  non-retryable `422` (`{"error": "..."}`) with nothing stored and no secret text, so the run
  stops before unlinking or recording the file as uploaded. Known cost: an old client stops at a
  refused frame each run, so older files behind it wait until the client updates; newer moments
  still upload first (because screen timelapse uploads newest-first).
- **A guard that cannot run fails closed.** A missing program, codec or language file answers
  503 and stores nothing; the uploader keeps the file and tries again. When a program gives up
  on one image, the guard reads a known drawn screen (`probe.heic`): if that works the image is
  `unreadable`, if not the host is at fault. The app logs `screen images will be refused` at
  start when the probe fails.

The uploader runs the tree half first, on the device, so a moment whose tree shows a secret is
never sent. It sends a moment's screenshots before its tree, and once the app refuses one file of
a moment the rest of it is withheld as well, a tree that lands later included. The tree is
what the search index would have held.

**A moment goes as a whole, after its tree is checked.** The uploader groups files by moment
(device plus the stamp's instant: the tree is display 0, screenshots 1..n) and judges a moment
only once its tree has settled. The Mac gzips its tree in place *after* renaming the image into
place, so a screenshot can settle first; it is held (`held=` in the run line) until the tree
settles, or for ten minutes past the settle age when the moment has no tree, and is then sent
unchecked. Before anything of the moment is sent, the tree is scanned for payment card numbers
(13-19 digits, unbroken or grouped 4-4-4-4 / 4-6-5 / 4-4-4-4-3 / 4-3-3-3, passing Luhn with a
Visa, Mastercard, Amex or Discover prefix valid for the length; a run right after `/` is a URL
id, not a card). On a hit:

- the tree is sent with each number replaced by `[redacted card number]`;
- a screenshot is boxed only when the hit can be placed on it with certainty: it is matched to
  a screen **by pixel size** (the Mac's tree `displays` in points at 1x/2x/3x, the Android
  dump's top-level bounds at 1x), never by `display-N` order, and every image of the moment
  must fit exactly one screen. It is sent with solid red over the number and the card's other
  fields near it (expiry, CVC, cardholder, billing address), redrawn in its own format (PNG in
  Go, HEIC and AVIF through macOS `sips`);
- every other screenshot of the moment is **withheld**: never sent, recorded in the ledger as
  `withheld: card number in accessibility tree` at its size and mtime (`withheld=` in the run
  line). The tree only sees the frontmost app, and on 2026-10-21 the full card was on the
  display the tree did not cover. If two displays share a size, a hit has no frame (the
  iPhone's trees) or the tree cannot be read, every screenshot of the moment is withheld.

The log names each redacted or withheld path and the reason, never the digits. A withheld file
that is later edited (blacked out by hand) is sent as it then is, without a new card scan: the edit
is the review. The app still checks it for the secrets above. A redaction failure (`sips` missing, a frame that will not decode) fails the run
before any of the moment is sent. Both guards cover new uploads only; copies already in the
warehouse are removed with the `screen_timelapse.purge_moment` mutation.

**Ledger and backlog.** The state file remembers each acknowledged file's path, size and mtime;
a changed file is sent again and replaces its row. A run sends at most 300 files, newest first, cut between moments,
so a first run's backlog (months of frames) drains behind the live minute over successive runs.
A run stops at its first failed upload and exits 1, so `/pipelines` reads `failing`. The usual
network guard applies (`SCREEN_TIMELAPSE_UPLOAD_*`, falling back to the voice-memos settings):
nothing uploads while tethered to a phone or on in-flight Wi-Fi.

`pdw ingest screen-timelapse --dry-run` lists what would be sent and records nothing.

Install or reinstall:

```bash
cp ops/launchd/com.zachlatta.personal-data-warehouse.screen-timelapse-upload.plist ~/Library/LaunchAgents/
launchctl bootout gui/$(id -u)/com.zachlatta.personal-data-warehouse.screen-timelapse-upload 2>/dev/null || true
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.zachlatta.personal-data-warehouse.screen-timelapse-upload.plist
launchctl enable gui/$(id -u)/com.zachlatta.personal-data-warehouse.screen-timelapse-upload
```

**The Android phone (`pichu`) captures and uploads itself.** A root Magisk module on the phone
writes a PNG and the tree about once a minute while the screen is on and past the keyguard.
Until 2026-10-27 `porygon`'s `com.zrl.pixel-screen-timelapse-pull` copied them over Tailscale
SSH only while the phone's default network was Wi-Fi, which left 822 frames waiting on the
phone for 39 hours while on cellular (2026-10-25..27) and left `screen_timelapse` green on
`/pipelines` because `crobat` kept uploading. Now `pdw ingest screen-timelapse` runs on the
phone every five minutes, in batches of at most 40 files to leave room for
compression and upload within the supervisor’s six-minute timeout
(`ops/android/pdw-screen-timelapse/service.sh` →
`bin/screen-timelapse-upload-android`, heartbeat `screen_timelapse` on `pichu`): after the card
guard scans the `.xml.gz` tree and boxes out any payment card numbers in red on the PNG,
`--compress-png` re-encodes each PNG in memory to full-resolution (`2410×1080`) lossy WebP
(`--quality 75`, `--max-edge 0` by default) through Android's native Skia encoder
(`app/internal/uploaders/screentimelapse/webp_android.jar`, built reproducibly by
`ops/android/pdw-screen-timelapse/build.sh` from `PdwPngCompress.java`, with a pure-Go JPEG
fallback off-Android), cutting an average 340 KB PNG to ~37 KB (9.2× smaller, ~10–18 MB/day,
~0.3% battery/day), uploads it with the `.webp` filename and `image/webp` MIME type directly to
`POST /ingest/screen-timelapse`, and deletes the local PNG and tree once acknowledged
(`--delete-after-upload`; a withheld file is never deleted, so those stay on the phone).
Pass `--wifi-only` (or `SCREEN_TIMELAPSE_WIFI_ONLY=1` in the phone's `.env`) to defer uploads
on cellular (`dumpsys connectivity` active default network). Setup, switches and rollback:
`pichu/2026-10-23-screen-timelapse.md` in the sysadmin repository.

**The rooted Kindle (`kindle`) uploads itself with the `linux/arm` (`GOARM=7`) release binary.**
`pdw-cli-release.yml` publishes a 32-bit `linux/arm` (`GOARM=7`) tarball alongside the 64-bit
platforms (and `app/internal/clirelease` proxies it), so the Kindle can install and self-update
via `pdw update` and upload frames under `device = 'kindle'`. Because the Kindle may sit unread
for days or weeks, `kindle` is listed in `SCREEN_TIMELAPSE_INTERMITTENT_DEVICES`
(`pipeline_health.py`) so 4+ days without frames does not turn `screen_timelapse` to
`attention`.

**Daily Feed shelf on the Kindle (`pdw feed shelf`).** Using that same `linux/arm` `pdw` binary,
the `pdw-feed-shelf` Upstart job (`ops/kindle/pdw-feed-shelf.conf`, wrapper
`ops/kindle/pdw-feed-shelf.sh`, installed by `ops/kindle/install-feed-shelf.sh`) wakes every
15 minutes and, when the Kindle is awake, on Wi-Fi, and the newest
`/mnt/us/documents/pdw-feed-shelf-*.azw3` is over 20 hours old, runs `pdw feed shelf` to write
one daily reflowable AZW3 digest of up to 5 unseen `picks` long reads (≥ 600 words), prune
older shelf documents beyond the 7 newest (leaving all other books untouched), poke
`com.lab126.scanner`, and log a cardless `ui` `kindle_shelf` feed event without marking cards
seen. Turn it off by touching `/var/local/kindle-pdw/feed-shelf.paused` or running
`initctl stop pdw-feed-shelf` on the Kindle. The wrapper sources `/var/local/kindle-pdw/.env`
(for `PDW_API_URL`) and runs with `HOME=/var/local/kindle-pdw` and
`XDG_CONFIG_HOME=/var/local/kindle-pdw/config`, so `pdw` reads its bearer token from
`/var/local/kindle-pdw/config/pdw/config.json`. That token is a least-privilege `feed_shelf`
token, never `full` ([access-tokens.md](access-tokens.md#the-kindles-feed_shelf-token)):
mint it with `pdw token create --name kindle-feed-shelf --scope feed_shelf --idle 365d` and
install it on the Kindle with
`HOME=/var/local/kindle-pdw XDG_CONFIG_HOME=/var/local/kindle-pdw/config /var/local/kindle-pdw/bin/pdw login --base-url <PDW_API_URL> --client kindle-feed-shelf --token <token>`.
After a build it rescans the new document with
`lipc-set-prop com.lab126.scanner reScanFile <path>`, falling back to `doFullScan 1` and
logging when both fail: firmware 5.20.2's scanner has no `triggerUpdate` property.

**A CLI login token is not an ingestion signing key.** The installer must receive
credentials whose token is the app's `PDW_SECRET_TOKEN` (or a still-accepted
keyring secret). A working `pdw sql` login does not establish that: API access
tokens authorize CLI calls but cannot sign object uploads. Installing that token
causes `HTTP 403: invalid or expired upload link` for every screen file.

For recovery, compare SHA-256 fingerprints of the uploader token and the app's
active signing secret without printing either secret. On a device with another
working uploader, verify its token matches the active signing secret before using
it. For pichu, the Recorder config is
`/data/misc_ce/0/pdw-google-recorder/config/pdw/config.json`; the screen config is
`/data/misc_ce/0/pdw-screen-timelapse/config/pdw/config.json`. During the authorized
landing step, copy the verified config to a sibling staging file in the screen
config directory, set mode 0600, and rename it over `config.json`. Keep all
credentials in credential-encrypted storage; do not copy them into logs or Git.
Then run `/data/adb/modules/pdw-screen-timelapse/bin/screen-timelapse-upload-android`
over SSH. Verify a successful upload in the run log and a newly captured row for
`device = 'pichu'` in `base_screen_timelapse.screenshots` (both `captured_at` and
`ingested_at`), then confirm the next scheduled run succeeds too. A successful
heartbeat alone does not prove any frame landed.

**The tree is also text in the warehouse.** The app writes each tree's text, decompressed, into
`base_screen_timelapse.accessibility_trees.content_text` in the same request (NUL and invalid
UTF-8 replaced, capped at 8 MiB; an undecodable gzip leaves it empty and the bytes stay the
record). Trees stored before 2026-10-24 are filled from the object store by the enrichment
asset below, 500 a run, newest first.

**What was on the screen.** The Dagster asset `screen_timelapse_enrichment`
(`src/personal_data_warehouse/screen_timelapse_enrichment.py`; hourly at :17 plus a backlog
sensor every 2 minutes, 30 agent runs a run) has an agent read each frame captured **or
ingested** in the last `SCREEN_TIMELAPSE_ENRICHMENT_LOOKBACK_HOURS` (24 by default, newest
first — `captured_at >= since OR ingested_at >= since`, so frames delayed on a phone past 24h
are still described when they land) and write one row per frame and prompt version to
`derived_screen_timelapse.descriptions`: `screen_state` (`active`, `locked`, `off`), `app`,
`window_title`, `summary`, `screen_text`, and `evidence`, which says whether the answer came
from the accessibility tree, the screenshot, or both. The agent reads the tree first and opens
the screenshot only when the tree does not say what is on screen: on the first samples a Mac
tree named the DataGrip query and its error, while the Pixel's tree of an open Superhuman email
held the buttons and the sender but none of the email. A frame whose screenshot and tree bytes
both match a frame already read reuses that answer (`is_reused`), so an asleep iPhone's
identical black frame costs one run, not one a minute; the same black screenshot under a
different tree is read on its own. A described frame is never paid for twice: neither a tree
that lands later, re-encoded image bytes, nor a new `SCREEN_DESCRIPTION_PROMPT_VERSION` reads
it again. To re-read on purpose, run `ScreenTimelapseEnrichmentRunner` with
`force_prompt_version=True`; the older answer stays in the mart until the new one completes.
Before paying, a worker takes a claim in `ops.ai_processing_claims`; a run that finished before
a crash is recovered from `ops.ai_processing_agent_runs` instead of being bought again, unless
[its logged answer is masked](agent-sessions.md). Model and effort: the fleet model at `low` effort unless
`SCREEN_TIMELAPSE_ENRICHMENT_MODEL` / `SCREEN_TIMELAPSE_ENRICHMENT_REASONING_EFFORT` say
otherwise; `SCREEN_TIMELAPSE_ENRICHMENT_ENABLED=0` pauses it. To backfill history, raise the
lookback.

SQL starting points: `marts_screen_timelapse.active_screens` (one row per frame an agent judged
in use, with `storage_file_id` for `get_object` and `accessibility_tree_storage_file_id`),
`base_screen_timelapse.screenshots` and `base_screen_timelapse.accessibility_trees` (join on
`device, captured_at`); timeline `source = 'screen_timelapse'`, kind `screen_capture`, one
`noise` event per moment (display 1) whose `title`, `snippet`, and `search_text` fold in the
newest completed `active` descriptions across the moment's displays (undescribed, `locked`,
and `off` frames keep empty `search_text`).
