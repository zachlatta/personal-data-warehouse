# The file archive on the home NAS

PDW's Slack and Drive tables say what each file is; the bytes stay with Slack and Google.
The file archive (`src/personal_data_warehouse/file_archive.py`) keeps a second copy of the
originals Zach chose, in one dedicated folder on the home NAS, and adds new ones as they
arrive.

## What is copied and what is not

Copied, in this order: new files first, then the Drive backlog, then the Slack backlog.

1. Google Drive files that are not trashed and that PDW's own rules do not exclude.
2. Files in Slack direct messages.
3. Files in Slack group messages.
4. Zach's own files in public channels.
5. Files in Slack private channels.

Excluded:

- **Every other public-channel file, by design.** They are most of the workspace's bytes and
  are not Zach's.
- **Private channels listed in `PDW_FILE_ARCHIVE_EXCLUDED_SLACK_CHANNEL_IDS`**, reported as
  "excluded, waiting for Zach". While one is listed the archive never reports itself complete.
  Channel ids live only in that host setting: this repository is public.

The counts and bytes of both exclusions are in the archive's `_status/status.json`.

## Layout

```
<root>/objects/<source>/<account>/<last two of id>/<file id>/<sha256>        the original
<root>/objects/<source>/<account>/<last two of id>/<file id>/<sha256>.json   what it is
<root>/_status/status.json         counts per group, exclusions, problems
<root>/_status/not-stored.jsonl    every file not stored, with its reason
```

- **Nothing under `objects/` is overwritten or deleted**, also when the source changes or
  deletes the file. A changed Drive file lands beside the old version, at most once a day.
- The NAS writes to `.incoming/`, checks the size and SHA-256 of what it wrote, then renames.
  Drive files are also checked against Drive's own MD5.
- The first five tries of a failing file back off; then it is recorded as failed. Files that
  PDW cannot fetch (deleted, hosted outside Slack, a Google-native type below) are recorded at
  once.
- Google Docs, Sheets and Slides are stored as `.docx`, `.xlsx` and `.pptx`.
- **Drawings, Apps Script projects and Vids are left out because PDW does not export them, not
  because Google cannot** ([Google's list](https://developers.google.com/workspace/drive/api/guides/ref-export-formats)).
  Copying them needs new exports in the app's object store; Vids needs `files.download`, not
  `files.export`. Google's list has no export for its other types (Forms, Sites, My Maps, other
  apps' files), and a shortcut only points at another file. Each has its own reason in `not-stored.jsonl`.

## Limits

- **Slack audits every full download and flags heavy use** (`excessive_downloads`, see
  [slack.md](slack.md)). `PDW_FILE_ARCHIVE_SLACK_DAILY_LIMIT` (default 250) is a rolling
  24-hour budget for new and old files together, spread evenly; time lost is not made up. Do
  not raise it without Zach's decision.
- A rate limit, or three unexplained failures in a row, stops that source: Slack for a day,
  Drive for an hour. Drive sends its limits as a 429 or as a 403 with a reason such as
  `userRateLimitExceeded`; the app answers both as a 429. A limit on one file (its own download
  quota) is an ordinary failure of that file.
- Every hour the job reads Slack's audit log. A new flag halts Slack until someone runs
  `resume-slack`; an audit log it cannot read stops Slack too. That log arrives hours late.
- Everything pauses when the NAS volume has less than `PDW_FILE_ARCHIVE_MIN_FREE_BYTES`
  (default 2 TB) free, and the spool never takes the host's last 20 GB.
- **Files over the app's 100 MiB link cap** need a bearer token beside the signed link, and
  the app streams one such file at a time. An app without that change answers 413: the file
  stays pending, with the reason, and is tried again daily.

## Running it

It runs on the dev host, which already has the SSH login the NAS accepts. Settings are in
`~/.config/pdw/file-archive.env` (mode 600): `PDW_FILE_ARCHIVE_ROOT`,
`PDW_FILE_ARCHIVE_SSH_HOST` and `PDW_FILE_ARCHIVE_EXCLUDED_SLACK_CHANNEL_IDS` are required
(`none` when no channel is held out), so a lost setting stops the job instead of widening it.

```bash
set -a; . ~/.config/pdw/file-archive.env; set +a
uv run python -m personal_data_warehouse.file_archive sample --per-group 20   # a paced trial
uv run python -m personal_data_warehouse.file_archive status
uv run python -m personal_data_warehouse.file_archive verify                  # re-hash everything stored
uv run python -m personal_data_warehouse.file_archive resume-slack            # after a flag and a decision
```

The standing job is `ops/systemd/personal-data-warehouse-file-archive.service`, installed as a
user unit. It runs `bin/file-archive-systemd` in windows of five minutes; `Restart=always` and
lingering bring it back after a reboot. Deploy the app before the first full copy: an
older one refuses large files, HTML attachments, and PDFs and SVGs (it asks for Slack's
viewing address, which redirects, instead of the download address). Its state is `~/.local/state/pdw-file-archive/`; if
that is lost, the job reads the records on the NAS and downloads nothing twice.

## Health

Each window posts a heartbeat, so the `file_archive` row of `marts_ops.pipeline_health` reads
`failing` when a run fails, Slack is halted or paused, the NAS is low on space, a new file has
waited over two days, or nothing was stored in a day with files due. With no heartbeat it
reads `late` after an hour and `stale` after three.
