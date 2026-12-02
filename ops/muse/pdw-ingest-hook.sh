#!/usr/bin/env bash
# Muse hook: upload this Muse agent's transcripts and workspace to PDW.
#
# Muse (Meta's hosted personal agent) runs on a VM that accepts no inbound
# connections and loses every process on restart; only the home directory
# persists. A Muse *hook* is a Bash script the runtime itself runs every
# poll_interval_secs, and a hook that ends with `silent` never wakes the model.
# That makes it the scheduler: no cron job (each run would be a model turn and
# a new transcript to ingest), no daemon to lose on restart.
#
# Install once, from a shell on the VM (see ops/muse/README.md):
#   cp ops/muse/pdw-ingest-hook.sh ~/hooks/scripts/pdw-ingest.sh
# then ask Muse to register it with hooks.add (id pdw-ingest, poll interval
# 300s), dry-run it, and enable it.
#
# Settings that must not live in this public repo (the account label) go in
# ~/.config/pdw/muse.env, e.g.  MUSE_ACCOUNT=you@example.com
set -uo pipefail

MUSE_HOME_DIR="${MUSE_HOME:-/home/hatch}"
runtime="${HATCH_HOOK_RUNTIME:-$MUSE_HOME_DIR/hooks/runtime/hatch_hook_runtime.sh}"
# shellcheck source=/dev/null
[ -r "$runtime" ] && source "$runtime"
if ! declare -F silent >/dev/null; then
    # Run by hand, outside the hook runtime.
    silent() { printf '%s\n' "${1-}"; exit 0; }
fi

export HOME="$MUSE_HOME_DIR"
# The background self-update check hangs behind Muse's egress proxy.
export PDW_NO_AUTO_UPDATE=1
env_file="$MUSE_HOME_DIR/.config/pdw/muse.env"
if [ -r "$env_file" ]; then
    set -a
    # shellcheck source=/dev/null
    source "$env_file"
    set +a
fi

pdw="${PDW_BIN:-$MUSE_HOME_DIR/.local/bin/pdw}"
state_dir="$MUSE_HOME_DIR/.local/state/pdw"
mkdir -p "$state_dir"
run_log="$state_dir/muse-upload.run.log"

if [ "${HATCH_HOOK_DRY_RUN:-0}" = "1" ]; then
    if "$pdw" ingest muse --help >/dev/null 2>&1; then
        silent "dry run: $("$pdw" version 2>/dev/null | head -1) can run pdw ingest muse"
    fi
    silent "dry run: $pdw cannot run pdw ingest muse"
fi

# Keep pdw current. The background self-update is off (above), and nothing
# else updates this VM: the session manifest and source observation shipped on
# 2026-11-11 and had still not reached it three weeks later. So the hook runs
# the explicit update itself, once a day, before the ingest that will use it.
# The stamp is written first, so an update that fails or hangs behind the
# egress proxy waits a day rather than adding its timeout to every run.
update_stamp="$state_dir/pdw-update.stamp"
update_every="${PDW_HOOK_UPDATE_INTERVAL_SECONDS:-86400}"
# A malformed interval would make the test below an error, read as false, and
# switch the update off for good; fall back to a day instead.
case "$update_every" in '' | *[!0-9]*) update_every=86400 ;; esac
now=$(date +%s)
last_update=$(cat "$update_stamp" 2>/dev/null || true)
case "$last_update" in '' | *[!0-9]*) last_update=0 ;; esac
if [ $((now - last_update)) -ge "$update_every" ]; then
    printf '%s\n' "$now" >"$update_stamp"
    if command -v timeout >/dev/null 2>&1; then
        update_output=$(timeout 90 "$pdw" update 2>&1)
    else
        update_output=$("$pdw" update 2>&1)
    fi
    update_rc=$?
    {
        printf '=== %s pdw update rc=%s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$update_rc"
        printf '%s\n' "$update_output" | tail -n 5
    } >>"$run_log"
fi

started=$(date +%s)
ran_at=$(date -u +%Y-%m-%dT%H:%M:%SZ)
output=$("$pdw" ingest muse --home "$MUSE_HOME_DIR" 2>&1)
rc=$?
duration=$(( $(date +%s) - started ))
{
    printf '=== %s rc=%s %ss\n' "$ran_at" "$rc" "$duration"
    printf '%s\n' "$output" | tail -n 40
} >>"$run_log"
# Keep the run log bounded; the hook runs every five minutes forever.
if [ "$(wc -c <"$run_log")" -gt 1048576 ]; then
    tail -c 524288 "$run_log" >"$run_log.tmp" && mv "$run_log.tmp" "$run_log"
fi

error=""
if [ "$rc" -ne 0 ]; then
    error=$(printf '%s\n' "$output" | grep -v '^$' | tail -n 1)
fi
"$pdw" heartbeat --pipeline muse --device muse --exit-code "$rc" \
    --duration-seconds "$duration" --ran-at "$ran_at" --error "$error" >/dev/null 2>&1 || true

silent "pdw ingest muse exited $rc in ${duration}s: $(printf '%s\n' "$output" | tail -n 1)"
