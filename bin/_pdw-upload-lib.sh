# Shared helpers for the personal-data-warehouse upload wrappers and their
# status helpers. This file is *sourced* (never executed directly) by
# bin/*-upload-launchd, bin/*-upload-systemd, and bin/*-status* so that a single
# implementation governs how run health is recorded, credentialed, and
# reported.
#
# Why this exists: the wrappers used to stamp a bare ISO timestamp into the
# heartbeat file on *every* run, regardless of exit code. A job that fired every
# interval but failed every time (e.g. an Apple Messages/Notes/Voice Memos
# uploader after macOS silently revoked Full Disk Access on a binary change)
# therefore looked perfectly healthy: the heartbeat kept advancing while no new
# data reached the warehouse for days. The status helpers, which just `cat` the
# heartbeat, could not tell the difference.
#
# The fix is to make the heartbeat carry the exit code and to track the last
# *successful* run separately:
#
#   <heartbeat-file>        last line: "<iso8601> exit_code=<n>"  (every run)
#   <base>.last-success     "<iso8601>"                           (exit 0 only)
#
# pdw_print_health then turns those two files into an OK / FAILING / STALE
# verdict so a chronically failing uploader is obvious at a glance.
#
# POSIX sh only: this is sourced into both `#!/bin/zsh` (macOS) and
# `#!/usr/bin/env bash` (Linux/systemd) scripts, so it must avoid shell-specific
# syntax.

# pdw_success_file HEARTBEAT_FILE -> prints the sibling last-success path.
pdw_success_file() {
  case "$1" in
    *.heartbeat) printf '%s\n' "${1%.heartbeat}.last-success" ;;
    *) printf '%s\n' "$1.last-success" ;;
  esac
}

# pdw_record_run HEARTBEAT_FILE ISO EXIT_CODE
# Write the heartbeat (always) and refresh the last-success marker (exit 0 only).
pdw_record_run() {
  _hb="$1"
  _iso="$2"
  _code="$3"
  printf '%s exit_code=%s\n' "$_iso" "$_code" > "$_hb"
  if [ "$_code" -eq 0 ]; then
    printf '%s\n' "$_iso" > "$(pdw_success_file "$_hb")"
  fi
}

# _pdw_config_value FILE KEY -> prints the JSON string at FILE[KEY], or nothing.
# The file is the flat object the Go CLI writes with encoding/json (one string
# per key, no nesting), so a sed extraction is exact for it and keeps Python
# out of the wrappers entirely. A JSON escape inside the value (\" or \\) is
# not decoded; neither a URL nor a token pdw issues contains one.
_pdw_config_value() {
  [ -r "$1" ] || return 0
  { tr -d '\n' < "$1"; echo; } | sed -n "s/.*\"$2\"[[:space:]]*:[[:space:]]*\"\([^\"]*\)\".*/\1/p"
}

# pdw_resolve_bin -> prints the pdw binary every wrapper should exec.
# PDW_BIN wins (tests and operators), then the release install location
# (~/.local/bin/pdw, where `pdw update` writes), then whatever is on PATH.
# Prints nothing when none exists, so callers can decide whether that is fatal
# (an uploader) or a quiet skip (the heartbeat post).
#
# Every device-side job runs THROUGH this one binary now -- uploaders, the
# mutation workers, the browser-session publishers and the heartbeat post --
# with no uv or Python anywhere in the exec chain. That used to be avoided on
# purpose: pdw self-updates replaced its binary and macOS TCC keyed each Full
# Disk Access / Automation / Photos grant to that exact build, so an update
# silently revoked the grant. Release binaries are now signed with the stable
# `com.zachlatta.pdw` identity (see AGENTS.md "pdw CLI Full Disk Access vs
# self-updates"), so the grant follows the binary across updates and there is
# nothing left to protect by keeping pdw out of the chain. Each Mac needs the
# grants (Full Disk Access for the uploaders, Automation -> Notes/Contacts for
# the mutation workers, Photos for the photos uploader) re-issued ONCE to the
# signed pdw binary; after that they survive every `pdw update`.
pdw_resolve_bin() {
  _pdw="${PDW_BIN:-}"
  if [ -n "$_pdw" ] && [ -x "$_pdw" ]; then
    printf '%s\n' "$_pdw"
    return 0
  fi
  _pdw="$HOME/.local/bin/pdw"
  if [ -x "$_pdw" ]; then
    printf '%s\n' "$_pdw"
    return 0
  fi
  _pdw="$(command -v pdw 2>/dev/null || true)"
  if [ -n "$_pdw" ]; then
    printf '%s\n' "$_pdw"
    return 0
  fi
  return 0
}

# pdw_export_app_credentials
# Export PDW_API_URL / PDW_SECRET_TOKEN from pdw's own config file (whatever
# `pdw login` wrote), so a caller that is NOT the pdw CLI can still reach the
# app -- today that is only the wrappers' own `.env`-free environment and any
# operator tooling sourcing this lib; the CLI resolves the same file itself.
#
# Why this lives here rather than in each wrapper: when the heartbeat post was
# a `uv run python -m ...` DIRECTLY outside pdw, it inherited none of the
# URL/token `pdw ingest` resolved for the uploader beside it. The five Apple
# wrappers had each hand-rolled this same config read for their own uploaders,
# which incidentally made their heartbeats work; the two agent-sessions
# wrappers ran their uploader THROUGH pdw and so never needed to -- and their
# heartbeat consequently failed on every run from the day it shipped, ~288
# times a day per Mac, straight into a launchd error log nobody reads. The
# visible damage was on /pipelines: claude_code, codex, pi and openclaw all sat
# at last_run_at NULL, so for those four sources "the uploader died" and "Zach
# is not using this tool" were indistinguishable. The heartbeat is `pdw
# heartbeat` now and resolves the config itself, but one implementation of the
# read stays here so no wrapper ever grows its own copy again.
#
# Idempotent and non-destructive: an already-set value always wins, so an
# operator or a wrapper pointing at a different origin is never overridden, and
# a missing or unreadable config is a silent no-op (openclaw and CI have none).
pdw_export_app_credentials() {
  # Mirror the Go CLI's resolution exactly (app/internal/cliconfig/cliconfig.go):
  # $XDG_CONFIG_HOME (else ~/.config), directory "pdw", falling back to the
  # pre-rename "pdw-cli" when the canonical file is absent or empty. Checking
  # only the canonical path makes this a silent no-op on a host that logged in
  # before the rename and never re-ran `pdw login` -- which is exactly the
  # openclaw VM, whose uploader kept working (the Go CLI knows both paths)
  # while its heartbeat kept failing.
  _base="${XDG_CONFIG_HOME:-$HOME/.config}"
  _cfg="${PDW_CONFIG:-}"
  if [ -z "$_cfg" ]; then
    for _candidate in "$_base/pdw/config.json" "$_base/pdw-cli/config.json"; do
      if [ -r "$_candidate" ] && [ -s "$_candidate" ]; then
        _cfg="$_candidate"
        break
      fi
    done
  fi
  [ -n "$_cfg" ] || return 0
  [ -r "$_cfg" ] || return 0
  if [ -z "${PDW_API_URL:-}" ]; then
    _url="$(_pdw_config_value "$_cfg" base_url)"
    if [ -n "$_url" ]; then
      PDW_API_URL="$_url"
      export PDW_API_URL
    fi
  fi
  if [ -z "${PDW_SECRET_TOKEN:-}" ]; then
    _tok="$(_pdw_config_value "$_cfg" token)"
    if [ -n "$_tok" ]; then
      PDW_SECRET_TOKEN="$_tok"
      export PDW_SECRET_TOKEN
    fi
  fi
  return 0
}

# pdw_run_error LOG_FILE -> the current run's last "error: ..." line (without
# the prefix), or nothing. Only lines after the run's own "] starting " marker
# count, so an earlier run's failure is never reported as this run's. `pdw`
# prints its returned error last as "error: <text>" (the voice-memos uploader
# makes that text name the stuck file and its failure streak); the native Go
# uploaders print "pdw ingest <source>: <text>", kept whole so it names the
# source.
pdw_run_error() {
  [ -f "$1" ] || return 0
  tail -n 2000 "$1" | awk '
    /^\[[^]]*\] starting / { err = "" }
    /^error: / { err = substr($0, 8) }
    /^pdw ingest [a-z][a-z-]*: / { err = $0 }
    END { if (err != "") print err }
  '
}

# pdw_post_heartbeat PIPELINES ISO EXIT_CODE DURATION_SECONDS [LOG_FILE]
# Post the run's verdict to the warehouse (ops.uploader_heartbeats) so
# marts_ops.pipeline_health can tell a failing uploader from a quiet source.
# PIPELINES is comma-separated (the agent-sessions uploader covers several).
# On a failed run, LOG_FILE's last error line rides along as --error, which is
# what marts_ops.pipeline_health.last_error shows; without it a 37-run voice
# memo wedge read `failing` with last_error NULL.
# Runs `pdw heartbeat` (native Go; resolves the URL/token the way every other
# pdw command does). Best effort: never changes the uploader's own exit code,
# and a host with no pdw binary just skips.
# PDW_HEARTBEAT_DEVICE optionally pins the uploader's resolved device name.
# If PDW_HEARTBEAT_NEWEST_FINISHED_AT is set, send that inventory timestamp;
# an explicitly empty value means no finished local recordings remain.
# PDW_NO_AUTO_UPDATE, for this one call: the wrapper exits right after it, and
# systemd then kills whatever the wrapper left running. An updater started here
# died half way, having used up the five-minute check of the next `pdw ingest`.
# The ingest at the start of each run is what checks for updates.
pdw_post_heartbeat() {
  _pipelines="$1"
  _iso="$2"
  _code="$3"
  _duration="${4:-0}"
  _run_log="${5:-}"
  _pdw="$(pdw_resolve_bin)"
  if [ -z "$_pdw" ]; then
    return 0
  fi
  pdw_export_app_credentials
  _error=""
  if [ "$_code" != "0" ] && [ -n "$_run_log" ]; then
    _error="$(pdw_run_error "$_run_log")"
  fi
  set -- --pipeline "$_pipelines" --ran-at "$_iso" --exit-code "$_code" --duration-seconds "$_duration"
  if [ -n "${PDW_HEARTBEAT_DEVICE:-}" ]; then
    set -- "$@" --device "$PDW_HEARTBEAT_DEVICE"
  fi
  if [ "${PDW_HEARTBEAT_NEWEST_FINISHED_AT+x}" = x ]; then
    set -- "$@" --newest-finished-at "$PDW_HEARTBEAT_NEWEST_FINISHED_AT"
  fi
  if [ -n "$_error" ]; then
    set -- "$@" --error "$_error"
  fi
  PDW_NO_AUTO_UPDATE=1 "$_pdw" heartbeat "$@" \
    >/dev/null 2>&1 || echo "[$_iso] heartbeat post failed for $_pipelines (ignored)" >&2
  return 0
}

# pdw_run_stoppable HEARTBEAT_FILE LOG_FILE LABEL CMD...
# Run CMD (an Android wrapper's `"$PDW" ingest ...`) with its output appended
# to LOG_FILE, and return its exit code. If the wrapper is signalled first
# (TERM, INT or HUP), stop CMD's whole tree, record the run as exit 143 and
# exit the wrapper with 143.
#
# Why: each Magisk service bounds a run with toybox `timeout N`, which signals
# only the wrapper's shell. With pdw in the foreground the shell died and pdw
# -- plus the `content read` and Skia helpers it starts -- kept running after
# the service released its wakelock, suspended mid-run, and held the next
# run's lock (pichu, 2026-10-29). So CMD runs in the background and the trap
# sends TERM to it and its direct children (one call, with a pkill -P sweep
# for a child started in between; toybox `pkill -TERM` is broken, so the
# sweep uses the default signal), waits for CMD, gives the children
# PDW_STOP_GRACE_TICKS tenths of a second (default 20) and then KILLs what is
# left. The services hold their wakelock 30 s past the timeout to cover it.
#
# A stopped run is recorded only locally (heartbeat file and run log): the
# network heartbeat is skipped on purpose, because a hung connection is the
# usual reason for the timeout and would stall the teardown past the
# wakelock. The next finished run's post still advances the pipeline's
# freshness, so a source that keeps timing out still reads stale.
#
# Android sh (mksh) and POSIX sh only: the child lists rely on word splitting,
# which zsh does not do, so the Mac wrappers never call this.
pdw_run_stoppable() {
  _stop_hb="$1"
  _stop_log="$2"
  _stop_label="$3"
  shift 3
  _stop_started="$(date +%s)"
  _stop_pid=""
  trap _pdw_stop_run TERM INT HUP
  "$@" >> "$_stop_log" 2>&1 &
  _stop_pid=$!
  wait "$_stop_pid"
  _stop_code=$?
  trap - TERM INT HUP
  return "$_stop_code"
}

_pdw_stop_run() {
  trap - TERM INT HUP
  if [ -n "$_stop_pid" ]; then
    _children="$(pgrep -P "$_stop_pid" 2>/dev/null || true)"
    kill -TERM "$_stop_pid" $_children 2>/dev/null || true
    pkill -P "$_stop_pid" 2>/dev/null || true
    wait "$_stop_pid" 2>/dev/null || true
    _alive="$(_pdw_alive $_children)"
    _tick=0
    while [ -n "$_alive" ] && [ "$_tick" -lt "${PDW_STOP_GRACE_TICKS:-20}" ]; do
      sleep 0.1
      _tick=$((_tick + 1))
      _alive="$(_pdw_alive $_alive)"
    done
    if [ -n "$_alive" ]; then
      kill -KILL $_alive 2>/dev/null || true
      _tick=0
      while [ -n "$_alive" ] && [ "$_tick" -lt 10 ]; do
        sleep 0.1
        _tick=$((_tick + 1))
        _alive="$(_pdw_alive $_alive)"
      done
    fi
  fi
  _stop_iso="$(date -Iseconds)"
  pdw_record_run "$_stop_hb" "$_stop_iso" 143
  echo "[$_stop_iso] finished $_stop_label upload exit_code=143 duration_seconds=$(($(date +%s) - _stop_started))" >> "$_stop_log"
  exit 143
}

# _pdw_alive PID... -> prints the PIDs that still exist.
_pdw_alive() {
  for _p in "$@"; do
    if kill -0 "$_p" 2>/dev/null; then
      printf '%s ' "$_p"
    fi
  done
}

# _pdw_file_mtime FILE -> epoch seconds of the file's mtime (GNU then BSD stat).
_pdw_file_mtime() {
  stat -c %Y "$1" 2>/dev/null || stat -f %m "$1" 2>/dev/null
}

# _pdw_humanize_age SECONDS -> compact "3d" / "4h" / "12m" / "9s".
_pdw_humanize_age() {
  _s="$1"
  if [ "$_s" -lt 0 ]; then _s=0; fi
  if [ "$_s" -ge 86400 ]; then
    printf '%dd\n' "$((_s / 86400))"
  elif [ "$_s" -ge 3600 ]; then
    printf '%dh\n' "$((_s / 3600))"
  elif [ "$_s" -ge 60 ]; then
    printf '%dm\n' "$((_s / 60))"
  else
    printf '%ds\n' "$_s"
  fi
}

# pdw_print_health HEARTBEAT_FILE [STALE_SECONDS]
# Print a "Health:" verdict plus last-run / last-success detail. STALE_SECONDS
# (default 1800) flags a successful-but-not-recently-run job; a non-zero last
# exit code is always reported as FAILING regardless of age.
pdw_print_health() {
  _hb="$1"
  _stale_after="${2:-1800}"
  _now="$(date +%s)"

  if [ ! -f "$_hb" ]; then
    echo "Health: UNKNOWN (no heartbeat yet at $_hb)"
    return
  fi

  _line="$(tail -n 1 "$_hb" 2>/dev/null)"
  # Parse the trailing "exit_code=<n>" if present (older heartbeats lack it).
  case "$_line" in
    *exit_code=*) _code="${_line##*exit_code=}" ;;
    *) _code="" ;;
  esac
  _run_mtime="$(_pdw_file_mtime "$_hb")"
  _run_age=""
  if [ -n "$_run_mtime" ]; then
    _run_age="$(_pdw_humanize_age "$((_now - _run_mtime))")"
  fi

  _success="$(pdw_success_file "$_hb")"
  _success_line="never"
  _success_age=""
  if [ -f "$_success" ]; then
    _success_line="$(tail -n 1 "$_success" 2>/dev/null)"
    _success_mtime="$(_pdw_file_mtime "$_success")"
    if [ -n "$_success_mtime" ]; then
      _success_age="$(_pdw_humanize_age "$((_now - _success_mtime))")"
    fi
  fi

  if [ -n "$_code" ] && [ "$_code" != "0" ]; then
    echo "Health: FAILING - last run exited $_code"
  elif [ -z "$_code" ]; then
    echo "Health: UNKNOWN (legacy heartbeat without exit_code; restart the agent to refresh)"
  elif [ -n "$_run_mtime" ] && [ "$((_now - _run_mtime))" -gt "$_stale_after" ]; then
    echo "Health: STALE - last run ${_run_age:-?} ago (> $((_stale_after / 60))m)"
  else
    echo "Health: OK"
  fi

  if [ -n "$_run_age" ]; then
    echo "  last run:     $_line (${_run_age} ago)"
  else
    echo "  last run:     $_line"
  fi
  if [ "$_success_line" = "never" ]; then
    echo "  last success: never"
  elif [ -n "$_success_age" ]; then
    echo "  last success: $_success_line (${_success_age} ago)"
  else
    echo "  last success: $_success_line"
  fi
}
