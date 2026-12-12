#!/bin/sh
# Build today's PDW Feed Kindle shelf document into /mnt/us/documents when the
# Kindle is awake, online, not paused, and the newest shelf document is older
# than SHELF_MAX_AGE_SECONDS (default 20 hours).
#
# POSIX /bin/sh (Kindle BusyBox ash compatible).
# Turn off on the Kindle:
#   touch /var/local/kindle-pdw/feed-shelf.paused
#   (or: stop pdw-feed-shelf)
set -eu

PDW_DIR="${PDW_DIR:-/var/local/kindle-pdw}"
PDW_BIN="${PDW_BIN:-$PDW_DIR/bin/pdw}"
SHELF_DIR="${SHELF_DIR:-/mnt/us/documents}"
SHELF_MAX_AGE_SECONDS="${SHELF_MAX_AGE_SECONDS:-72000}"
SHELF_PAUSE_FILE="${SHELF_PAUSE_FILE:-$PDW_DIR/feed-shelf.paused}"
SHELF_LOG="${SHELF_LOG:-$PDW_DIR/logs/feed-shelf.log}"
SHELF_SOURCE="${SHELF_SOURCE:-picks}"
SHELF_MIN_WORDS="${SHELF_MIN_WORDS:-600}"
SHELF_MAX_ARTICLES="${SHELF_MAX_ARTICLES:-5}"
SHELF_KEEP="${SHELF_KEEP:-7}"

FORCE=0
if [ "${1:-}" = "--force" ]; then
    FORCE=1
fi

# The Kindle's env file (PDW_API_URL, PDW_INGEST_SECRET), as the screen
# uploader reads it. pdw's bearer token comes from its login at
# $XDG_CONFIG_HOME/pdw/config.json: a feed_shelf token
# (docs/agents/local-uploaders.md, "Daily Feed shelf on the Kindle").
PDW_ENV_FILE="${PDW_ENV_FILE:-$PDW_DIR/.env}"
if [ -r "$PDW_ENV_FILE" ]; then
    set -a
    # shellcheck disable=SC1090
    . "$PDW_ENV_FILE"
    set +a
fi

export HOME="${HOME_OVERRIDE:-$PDW_DIR}"
export XDG_CONFIG_HOME="${XDG_CONFIG_HOME:-$PDW_DIR/config}"
export TMPDIR="${TMPDIR:-$PDW_DIR/tmp}"

mkdir -p "$PDW_DIR/logs" "$TMPDIR"

log_msg() {
    # Rotate log above 256 KiB.
    if [ -f "$SHELF_LOG" ]; then
        log_size="$(stat -c %s "$SHELF_LOG" 2>/dev/null || echo 0)"
        if [ "$log_size" -gt 262144 ]; then
            mv -f "$SHELF_LOG" "$SHELF_LOG.1" 2>/dev/null || true
        fi
    fi
    printf '%s %s\n' "$(date '+%Y-%m-%dT%H:%M:%S%z' 2>/dev/null || date)" "$*" >> "$SHELF_LOG"
}

if [ -f "$SHELF_PAUSE_FILE" ] && [ "$FORCE" -ne 1 ]; then
    exit 0
fi

if [ ! -x "$PDW_BIN" ]; then
    log_msg "error: pdw binary not executable at $PDW_BIN"
    exit 1
fi

if [ "$FORCE" -ne 1 ] && command -v lipc-get-prop >/dev/null 2>&1; then
    power_state="$(lipc-get-prop com.lab126.powerd state 2>/dev/null || true)"
    if [ "$power_state" != "active" ]; then
        exit 0
    fi
    wifi_state="$(lipc-get-prop com.lab126.wifid cmState 2>/dev/null || true)"
    if [ "$wifi_state" != "CONNECTED" ]; then
        exit 0
    fi
fi

# Sets newest_doc and newest_mtime to the newest shelf document (empty and 0
# when there is none).
find_newest_shelf_doc() {
    newest_doc=""
    newest_mtime=0
    for f in "$SHELF_DIR"/pdw-feed-shelf-*.azw3; do
        [ -f "$f" ] || continue
        mtime="$(stat -c %Y "$f" 2>/dev/null || echo 0)"
        if [ "$mtime" -gt "$newest_mtime" ]; then
            newest_mtime="$mtime"
            newest_doc="$f"
        fi
    done
}

# Check age of newest existing shelf document unless --force.
if [ "$FORCE" -ne 1 ]; then
    now_epoch="$(date +%s)"
    find_newest_shelf_doc
    if [ "$newest_mtime" -gt 0 ]; then
        age=$((now_epoch - newest_mtime))
        if [ "$age" -ge 0 ] && [ "$age" -lt "$SHELF_MAX_AGE_SECONDS" ]; then
            exit 0
        fi
    fi
fi

# Simple directory lock so overlapping triggers do not race.
LOCK_DIR="$TMPDIR/feed-shelf.lock"
if ! mkdir "$LOCK_DIR" 2>/dev/null; then
    old_pid="$(cat "$LOCK_DIR/pid" 2>/dev/null || true)"
    if [ -n "$old_pid" ] && kill -0 "$old_pid" 2>/dev/null; then
        exit 0
    fi
    rm -rf "$LOCK_DIR" 2>/dev/null || true
    mkdir "$LOCK_DIR" 2>/dev/null || exit 0
fi
printf '%s\n' "$$" > "$LOCK_DIR/pid"
trap 'rm -rf "$LOCK_DIR" 2>/dev/null || true' EXIT INT TERM

log_msg "running pdw feed shelf (dir=$SHELF_DIR source=$SHELF_SOURCE)"
if out="$("$PDW_BIN" feed shelf \
    --dir "$SHELF_DIR" \
    --source "$SHELF_SOURCE" \
    --min-words "$SHELF_MIN_WORDS" \
    --max-articles "$SHELF_MAX_ARTICLES" \
    --keep "$SHELF_KEEP" \
    --device kindle 2>&1)"; then
    log_msg "ok: $out"
    # Ask the library scanner to index the new file now. Firmware 5.20.2's
    # com.lab126.scanner writes only reScanFile (a path) and doFullScan (an
    # int); it has no triggerUpdate. A refused rescan is logged, not fatal:
    # the document is on disk and the next scan finds it.
    if command -v lipc-set-prop >/dev/null 2>&1; then
        find_newest_shelf_doc
        if [ -n "$newest_doc" ] && lipc-set-prop com.lab126.scanner reScanFile "$newest_doc" >/dev/null 2>&1; then
            log_msg "rescanned $newest_doc"
        elif lipc-set-prop com.lab126.scanner doFullScan 1 >/dev/null 2>&1; then
            log_msg "reScanFile ${newest_doc:-(no shelf document)} failed; started a full library scan"
        else
            log_msg "warning: library rescan failed (reScanFile ${newest_doc:-(no shelf document)} and doFullScan 1); the document appears on the next scan"
        fi
    fi
    exit 0
else
    rc=$?
    log_msg "failed (rc=$rc): $out"
    exit "$rc"
fi
