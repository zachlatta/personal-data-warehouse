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
# 2026-11-11 and had still not reached it three weeks later. So the hook
# updates pdw itself, once a day, before the ingest that will use it.
#
# It installs the release itself rather than running `pdw update`, because
# that command is only as good as the binary already here: the VM sat on
# v0.0.739, whose `pdw update` asks api.github.com unauthenticated, and Muse's
# shared egress IP is rate-limited there (http 403, 2026-12-02). The hook reads
# the app's release proxy instead (/cli/release/latest, assets under
# /cli/release/download/), the same path install.sh and every current
# `pdw update` use; the ingest needs the app reachable anyway.
pdw_app_url() {
    local url="${PDW_API_URL:-}"
    local config="${XDG_CONFIG_HOME:-$HOME/.config}/pdw/config.json"
    if [ -z "$url" ] && [ -r "$config" ]; then
        url=$(sed -n 's/.*"base_url": *"\([^"]*\)".*/\1/p' "$config" | head -n 1)
    fi
    url="${url:-https://personal-data-warehouse.zachlatta.com}"
    printf '%s\n' "${url%/}"
}

# Runs in a subshell so its trap removes the staging directory on every exit.
# Prints one line for the run log; a nonzero status means nothing was installed.
update_pdw() (
    base=$(pdw_app_url)
    case "$(uname -s)" in
        Linux) os=linux ;;
        Darwin) os=darwin ;;
        *) echo "unsupported OS $(uname -s)"; exit 1 ;;
    esac
    case "$(uname -m)" in
        x86_64 | amd64) arch=amd64 ;;
        aarch64 | arm64) arch=arm64 ;;
        armv7*) arch=arm ;;
        *) echo "unsupported architecture $(uname -m)"; exit 1 ;;
    esac
    # Three requests, 90 seconds at most between them.
    curl_opts=(-fsSL --connect-timeout 10)
    latest=$(curl "${curl_opts[@]}" --max-time 15 "$base/cli/release/latest" 2>&1) \
        || { echo "could not read $base/cli/release/latest: $(printf '%s' "$latest" | tail -n 1)"; exit 1; }
    tag=$(printf '%s' "$latest" | sed -n 's/.*"tag_name": *"\([^"]*\)".*/\1/p' | head -n 1)
    tag_pattern='^pdw-cli/v[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.]+)?$'
    [[ "$tag" =~ $tag_pattern ]] || { echo "latest tag '$tag' is not a pdw release"; exit 1; }
    version="${tag#pdw-cli/}"
    current=$("$pdw" version 2>/dev/null | head -n 1)
    if [ "$current" = "$version" ]; then
        echo "$version is the latest release"
        exit 0
    fi

    asset="pdw-cli_${version}_${os}_${arch}.tar.gz"
    # Stage beside the binary so the final mv is a rename on one filesystem:
    # the hook never runs a half-written pdw.
    tmp=$(mktemp -d "$(dirname "$pdw")/.pdw-update.XXXXXX") || { echo "cannot stage beside $pdw"; exit 1; }
    trap 'rm -rf "$tmp"' EXIT
    download="$base/cli/release/download/$tag"
    curl "${curl_opts[@]}" --max-time 15 -o "$tmp/SHA256SUMS" "$download/SHA256SUMS" 2>/dev/null \
        || { echo "could not download $download/SHA256SUMS"; exit 1; }
    curl "${curl_opts[@]}" --max-time 60 -o "$tmp/$asset" "$download/$asset" 2>/dev/null \
        || { echo "could not download $download/$asset"; exit 1; }
    expected=$(awk -v name="$asset" '$2 == name {print $1}' "$tmp/SHA256SUMS" | head -n 1)
    [ -n "$expected" ] || { echo "no SHA256SUMS entry for $asset"; exit 1; }
    if command -v sha256sum >/dev/null 2>&1; then
        actual=$(sha256sum "$tmp/$asset" | awk '{print $1}')
    else
        actual=$(shasum -a 256 "$tmp/$asset" | awk '{print $1}')
    fi
    [ "$expected" = "$actual" ] || { echo "checksum mismatch for $asset: expected $expected, got $actual"; exit 1; }
    tar -xzf "$tmp/$asset" -C "$tmp" pdw-cli 2>/dev/null || { echo "$asset has no pdw-cli binary"; exit 1; }
    chmod 0755 "$tmp/pdw-cli"
    reports=$("$tmp/pdw-cli" version 2>/dev/null | head -n 1)
    [ "$reports" = "$version" ] || { echo "the downloaded binary reports '$reports', not $version"; exit 1; }
    mv -f "$tmp/pdw-cli" "$pdw" || { echo "could not replace $pdw"; exit 1; }
    echo "${current:-unknown} -> $version installed"
)

# The stamp is written first, so an update that fails or hangs behind the
# egress proxy waits a day rather than adding its timeout to every run.
# PDW_HOOK_UPDATE_INTERVAL_SECONDS=0 runs it now.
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
    if update_output=$(update_pdw 2>&1); then
        update_result="pdw update: $update_output"
    else
        update_result="pdw update failed: $update_output"
    fi
    printf '=== %s %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$(printf '%s' "$update_result" | tail -n 1)" >>"$run_log"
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
