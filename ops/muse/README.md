# Muse uploader

`pdw ingest muse` uploads a Muse agent's transcripts and workspace files. It runs on the
Muse VM itself, scheduled by a Muse hook. See the Muse section of `AGENTS.md` for why.

## Install (once per Muse VM)

From a shell on the VM (the home directory, `/home/hatch`, is the only thing that
survives a VM restart, so everything lives there):

1. Put a release `pdw` at `~/.local/bin/pdw` and log it in (`pdw login`). Export
   `PDW_NO_AUTO_UPDATE=1` for interactive use; the self-update check hangs behind the
   egress proxy. The hook keeps `pdw` current itself, once a day: it installs the
   latest release from the app's release proxy (`<app>/cli/release/latest`, then the
   tarball and `SHA256SUMS` under `/cli/release/download/`), checks the SHA-256 and
   renames the new binary over the old one. It never asks GitHub: a `pdw` older than
   2026-10-09 has a `pdw update` that asks `api.github.com`, which rate-limits Muse's
   shared egress IP (`http 403`). To update now, run the hook with
   `PDW_HOOK_UPDATE_INTERVAL_SECONDS=0`; the result is in the run log.
2. Write the account label, which does not belong in this public repo:
   `printf 'MUSE_ACCOUNT=<account>\n' > ~/.config/pdw/muse.env`.
3. Copy the hook script: `mkdir -p ~/hooks/scripts && cp pdw-ingest-hook.sh
   ~/hooks/scripts/pdw-ingest.sh && chmod +x ~/hooks/scripts/pdw-ingest.sh`.
4. Ask Muse, in a chat, to register it: `hooks.add` with id `pdw-ingest`, script
   `~/hooks/scripts/pdw-ingest.sh`, poll interval 300 seconds, and a worker prompt of
   "Nothing to do; this hook always stays silent." Then `hooks.dry_run` and
   `hooks.enable`. New hooks start disabled.

A first run backfills everything and can take a few minutes; run
`~/hooks/scripts/pdw-ingest.sh` by hand once to watch it. Its log is
`~/.local/state/pdw/muse-upload.run.log`, and `marts_ops.pipeline_health` has the
`muse` row. If that row is `failing` with "no readable transcripts", Muse moved
them, or no longer keeps them on the disk: the error (whole in the run log, 500 characters in
`ops.uploader_heartbeats.error`) lists the file layouts found on the disk. The full list is the
`base_muse.files` row `.pdw/home-inventory.json`. The row reads `attention` instead while
Muse's daily copy of its main chat still arrives.

## Updating the hook

The hook's update replaces the binary, not the hook script, which is a copy. After a change to
`pdw-ingest-hook.sh`, ask Muse to fetch it again from a shell on the VM, and run it once
with the update forced so a new binary lands now rather than after the day's stamp:
`curl -fsSL https://raw.githubusercontent.com/zachlatta/personal-data-warehouse/main/ops/muse/pdw-ingest-hook.sh -o ~/hooks/scripts/pdw-ingest.sh && chmod +x ~/hooks/scripts/pdw-ingest.sh && PDW_HOOK_UPDATE_INTERVAL_SECONDS=0 ~/hooks/scripts/pdw-ingest.sh; grep 'pdw update' ~/.local/state/pdw/muse-upload.run.log | tail -n 1; ~/.local/bin/pdw version`.
