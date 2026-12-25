"""Contract for the device-side wrappers in bin/ and their launchd/systemd units.

Every job that runs on one of Zach's Macs or on the openclaw VM -- the
uploaders, the two resident mutation workers, the browser-session publishers,
the Claude Desktop auth push -- is native Go inside the signed ``pdw`` binary.
The wrappers exist only to pin the environment, record the run verdict and
post the heartbeat. Two things used to be true and are now false, and this is
where they are held false:

* the wrappers do not run ``uv`` or Python anywhere in the exec chain (the
  Python client packages are gone), and
* pdw is IN the chain on purpose. It was kept out to protect TCC grants from
  self-updates; release binaries are signed with a stable identity now, so the
  grants survive and the one binary is the whole client.
"""

from __future__ import annotations

import os
import plistlib
import re
import signal
import subprocess
import time
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
BIN = REPO_ROOT / "bin"
LAUNCHD = REPO_ROOT / "ops" / "launchd"
SYSTEMD = REPO_ROOT / "ops" / "systemd"
ANDROID_MODULE = REPO_ROOT / "ops" / "android" / "pdw-google-recorder"
NOTIFICATIONS_MODULE = REPO_ROOT / "ops" / "android" / "pdw-android-notifications"
MESSAGES_MODULE = REPO_ROOT / "ops" / "android" / "pdw-android-messages"
SCREEN_TIME_MODULE = REPO_ROOT / "ops" / "android" / "pdw-android-screen-time"
OPENWHOOP_MODULE = REPO_ROOT / "ops" / "android" / "pdw-openwhoop"
SCREEN_TIMELAPSE_MODULE = REPO_ROOT / "ops" / "android" / "pdw-screen-timelapse"
PHOTOS_MODULE = REPO_ROOT / "ops" / "android" / "pdw-android-photos"
LIB = "_pdw-upload-lib.sh"

# wrapper -> (the pdw invocation it must contain, heartbeat pipelines or None)
WRAPPERS: dict[str, tuple[str, str | None]] = {
    "call-recordings-upload-android": ('"$PDW" ingest android-call-recordings', "android_call_recordings"),
    "voicemails-upload-android": ('"$PDW" ingest android-voicemails', "android_voicemails"),
    "android-location-upload-android": ('"$PDW" ingest android-location', "android_location"),
    "agent-sessions-upload-launchd": ('"$PDW" ingest agent-sessions --mode incremental --watch', "claude_code,codex,pi,muse_code,argon"),
    "agent-sessions-upload-systemd": ('"$PDW" ingest agent-sessions --mode incremental --watch', "${AGENT_SESSIONS_HEARTBEAT_PIPELINES:-openclaw}"),
    "apple-contacts-upload-launchd": ('"$PDW" ingest apple-contacts --mode incremental', "apple_contacts"),
    "apple-messages-upload-launchd": ('"$PDW" ingest apple-messages --mode incremental', "apple_messages"),
    "browser-history-upload-launchd": ('"$PDW" ingest browser-history --mode incremental', "browser_history"),
    "x-upload-launchd": ('"$PDW" ingest x --mode incremental', "x"),
    "screen-timelapse-upload-launchd": ('"$PDW" ingest screen-timelapse', "screen_timelapse"),
    "screen-timelapse-upload-android": ('"$PDW" ingest screen-timelapse', "screen_timelapse"),
    "apple-notes-upload-launchd": ('"$PDW" ingest apple-notes --mode incremental', "apple_notes"),
    "voice-memos-upload-launchd": ('"$PDW" ingest voice-memos --mode incremental', "apple_voice_memos"),
    "google-recorder-upload-android": ('"$PDW" ingest google-recorder', "google_recorder"),
    "android-notifications-upload-android": ('"$PDW" ingest android-notifications', "android_notifications"),
    "android-messages-upload-android": ('"$PDW" ingest android-messages', "android_messages"),
    "android-screen-time-upload-android": ('"$PDW" ingest android-screen-time', "android_screen_time"),
    "openwhoop-upload-android": ('"$PDW" ingest openwhoop', "openwhoop"),
    "android-photos-upload-android": ('"$PDW" ingest android-photos', "android_photos"),
    "photos-upload-launchd": ('"$PDW" ingest apple-photos --mode incremental --limit', "apple_photos"),
    "apple-notes-mutation-worker-launchd": ('exec "$PDW" mutations apple-notes', None),
    "apple-contacts-mutation-worker-launchd": ('exec "$PDW" mutations apple-contacts', None),
    "apple-messages-mutation-worker-launchd": ('exec "$PDW" mutations apple-messages', None),
    "android-messages-mutation-worker-launchd": ('exec "$PDW" mutations android-messages', None),
    "chatgpt-auth-launchd": ('"$PDW" chatgpt publish-session --non-interactive', None),
    "claude-desktop-auth-launchd": ('"$PDW" ingest claude-desktop', None),
}

# Wrappers that run Python from a checkout, each with why it may. The signed-binary
# rule is for device uploaders, whose hosts have no checkout.
CHECKOUT_WRAPPERS: dict[str, str] = {
    "file-archive-systemd": "runs only on the dev host, from its checkout, and reads no device data",
}

# LaunchAgent label -> (wrapper, resident?)
LAUNCH_AGENTS: dict[str, tuple[str, bool]] = {
    "agent-sessions-upload": ("agent-sessions-upload-launchd", True),
    "apple-contacts-upload": ("apple-contacts-upload-launchd", False),
    "apple-messages-upload": ("apple-messages-upload-launchd", False),
    "browser-history-upload": ("browser-history-upload-launchd", False),
    "x-upload": ("x-upload-launchd", False),
    "screen-timelapse-upload": ("screen-timelapse-upload-launchd", False),
    "apple-notes-upload": ("apple-notes-upload-launchd", False),
    "voice-memos-upload": ("voice-memos-upload-launchd", False),
    "photos-upload": ("photos-upload-launchd", False),
    "apple-notes-mutation-worker": ("apple-notes-mutation-worker-launchd", True),
    "apple-contacts-mutation-worker": ("apple-contacts-mutation-worker-launchd", True),
    "apple-messages-mutation-worker": ("apple-messages-mutation-worker-launchd", True),
    "android-messages-mutation-worker": ("android-messages-mutation-worker-launchd", True),
    "chatgpt-auth": ("chatgpt-auth-launchd", False),
    "claude-desktop-auth": ("claude-desktop-auth-launchd", False),
}

_INTERPRETER_INVOCATION = re.compile(r"(?m)^[^#\n]*(\buv\s+run\b|\bpython3?\b\s+-m|/bin/uv\b|\bUV_BIN\b|\bPDW_UV_BIN\b)")


def _wrapper(name: str) -> str:
    return (BIN / name).read_text()


@pytest.mark.parametrize("name", sorted(WRAPPERS))
def test_wrapper_runs_the_signed_pdw_binary_and_nothing_else(name: str) -> None:
    text = _wrapper(name)
    invocation, _ = WRAPPERS[name]
    assert invocation in text, f"{name} must invoke {invocation!r}"
    assert 'PDW="$(pdw_resolve_bin)"' in text, f"{name} must resolve pdw through the lib"
    assert f"bin/{LIB}" in text or f"/{LIB}" in text, f"{name} must source {LIB}"
    offenders = [m.group(0).strip() for m in _INTERPRETER_INVOCATION.finditer(text)]
    assert offenders == [], f"{name} still runs uv/python: {offenders}"


@pytest.mark.parametrize("name", sorted(WRAPPERS))
def test_wrapper_fails_loudly_without_a_pdw_binary(name: str) -> None:
    assert 'if [ -z "$PDW" ]' in _wrapper(name), name


@pytest.mark.parametrize("name", sorted(n for n, (_, p) in WRAPPERS.items() if p))
def test_uploader_wrapper_posts_its_heartbeat_through_pdw_heartbeat(name: str) -> None:
    text = _wrapper(name)
    _, pipelines = WRAPPERS[name]
    assert f'pdw_post_heartbeat "{pipelines}"' in text
    assert "pdw_record_run" in text
    lib = (BIN / LIB).read_text()
    assert '"$_pdw" heartbeat' in lib


def test_no_wrapper_is_missing_from_the_contract() -> None:
    present = sorted(
        p.name for p in BIN.iterdir() if p.name.endswith(("-launchd", "-systemd", "-android")) and "-status" not in p.name
    )
    assert present == sorted([*WRAPPERS, *CHECKOUT_WRAPPERS])


@pytest.mark.parametrize("label", sorted(LAUNCH_AGENTS))
def test_launch_agent_points_at_its_wrapper(label: str) -> None:
    wrapper, resident = LAUNCH_AGENTS[label]
    full_label = f"com.zachlatta.personal-data-warehouse.{label}"
    with (LAUNCHD / f"{full_label}.plist").open("rb") as handle:
        plist = plistlib.load(handle)
    assert plist["Label"] == full_label
    assert plist["ProgramArguments"] == [f"/Users/zrl/.local/share/personal-data-warehouse/bin/{wrapper}"]
    assert plist["RunAtLoad"] is True
    if resident:
        assert plist["KeepAlive"] is True
        assert "StartInterval" not in plist
    else:
        assert plist["StartInterval"] in (300, 900, 1800, 3600), label
    env = plist.get("EnvironmentVariables", {})
    assert not any("uv" in k.lower() or "python" in v.lower() for k, v in env.items()), env


def test_every_launch_agent_plist_is_in_the_contract() -> None:
    present = sorted(p.stem.removeprefix("com.zachlatta.personal-data-warehouse.") for p in LAUNCHD.glob("*.plist"))
    assert present == sorted(LAUNCH_AGENTS)


def test_uploaders_run_every_five_minutes_and_photos_every_thirty() -> None:
    def interval(label: str) -> int:
        with (LAUNCHD / f"com.zachlatta.personal-data-warehouse.{label}.plist").open("rb") as handle:
            return plistlib.load(handle)["StartInterval"]

    for label in ("apple-contacts-upload", "apple-messages-upload", "apple-notes-upload", "voice-memos-upload", "screen-timelapse-upload"):
        assert interval(label) == 300, label
    assert interval("photos-upload") == 1800
    # History lands in the browser's own database continuously; fifteen
    # minutes keeps the copy of a large History file off the hot path.
    assert interval("browser-history-upload") == 900
    # X spends the browser's own session; every thirty minutes keeps its
    # request volume near a person's, which is the line between a reader and
    # the automation X locks accounts for.
    assert interval("x-upload") == 1800
    for label in ("chatgpt-auth", "claude-desktop-auth"):
        assert interval(label) == 3600, label


def test_nothing_schedules_the_slack_session_publisher() -> None:
    """The Slack session is pasted by hand, never captured on a schedule.

    Until 2026-09-29 an hourly LaunchAgent on crobat read the Slack desktop
    app's own login and called auth.test + client.counts with it from Go.
    Slack flagged every run as `unexpected_scraping` ("Go-based tool") and
    signed Zach out of every device -- four times on 09-29, each to the second
    of a run. Re-adding a scheduled capture brings that back.
    """
    offenders = [
        p.name
        for directory in (BIN, LAUNCHD, SYSTEMD)
        for p in directory.iterdir()
        if p.is_file() and ("slack publish-session" in p.read_text(errors="ignore") or "slack-auth" in p.name)
    ]
    assert offenders == [], offenders


def test_systemd_unit_runs_the_self_locating_wrapper() -> None:
    service = (SYSTEMD / "personal-data-warehouse-agent-sessions-upload.service").read_text()
    assert "ExecStart=%h/dev/zachlatta/personal-data-warehouse/bin/agent-sessions-upload-systemd" in service
    assert not _INTERPRETER_INVOCATION.search(service)


def test_agent_sessions_uploader_is_resident_and_ships_within_seconds() -> None:
    """An agent turn should land in under a minute, so its uploader cannot wait for a tick.

    Measured 2026-11-08 over seven days, Claude Code, Codex, OpenClaw and Argon
    turns landed p50 3-4 min, p99 6-7 min, and the device's share was the
    five-minute timer (systemd) or StartInterval (launchd). The wrapper now
    runs `--watch`: a pass every two seconds while transcripts are active
    (backing off up to 30 s once idle for 10 min) for five minutes, then it
    exits so the heartbeat is posted, and the supervisor starts the next window
    at once.
    There is no timer left to disarm: on 2026-11-06 a restarted user manager
    left the old one "active (elapsed)" and mew-dev uploaded nothing for 13 h.
    """
    assert not (SYSTEMD / "personal-data-warehouse-agent-sessions-upload.timer").exists()
    service = (SYSTEMD / "personal-data-warehouse-agent-sessions-upload.service").read_text()
    directives = [line for line in service.splitlines() if not line.startswith("#")]
    assert "Type=simple" in directives
    assert "Restart=always" in directives
    assert any(line.startswith("RestartSec=") for line in directives)
    assert "WantedBy=default.target" in directives
    with (LAUNCHD / "com.zachlatta.personal-data-warehouse.agent-sessions-upload.plist").open("rb") as handle:
        plist = plistlib.load(handle)
    assert plist["ThrottleInterval"] == 10
    for wrapper in ("agent-sessions-upload-launchd", "agent-sessions-upload-systemd"):
        text = (BIN / wrapper).read_text()
        assert '--watch "${AGENT_SESSIONS_WATCH_WINDOW:-300s}"' in text, wrapper


def test_message_and_note_uploaders_also_fire_when_the_store_changes() -> None:
    """The five-minute tick is a floor; a new message should not wait for it.

    Measured 2026-09-25, iMessage landed p50 5 min / p95 9 min and the whole
    of it was two serial five-minute clocks. launchd WatchPaths on the store's
    WAL fires the upload seconds after Messages.app writes; ThrottleInterval
    keeps a chatty WAL to one run a minute.
    """
    expected = {
        "apple-messages-upload": "/Users/zrl/Library/Messages/chat.db-wal",
        "apple-notes-upload": "/Users/zrl/Library/Group Containers/group.com.apple.notes/NoteStore.sqlite-wal",
    }
    for label, path in expected.items():
        with (LAUNCHD / f"com.zachlatta.personal-data-warehouse.{label}.plist").open("rb") as handle:
            plist = plistlib.load(handle)
        assert plist["WatchPaths"] == [path], label
        assert plist["ThrottleInterval"] == 60, label
        assert plist["StartInterval"] == 300, label


def test_voice_memos_uploader_fires_within_seconds_of_a_new_memo() -> None:
    """A voice memo should land in ~30 s, so its uploader cannot wait for a tick.

    Measured 2026-10-16, Mac-file-to-uploaded was p50 5.4 min: a 120 s file-age
    gate plus the five-minute StartInterval. The store's WAL changes when a memo
    arrives from iCloud and again when its audio finishes downloading, and the
    directory changes when the file appears, so either fires a run. The run
    itself waits out a few seconds of settle, which is why the throttle is
    10 s rather than the 60 s a chatty message store needs.
    """
    recordings = "/Users/zrl/Library/Group Containers/group.com.apple.VoiceMemos.shared/Recordings"
    with (LAUNCHD / "com.zachlatta.personal-data-warehouse.voice-memos-upload.plist").open("rb") as handle:
        plist = plistlib.load(handle)
    assert plist["WatchPaths"] == [f"{recordings}/CloudRecordings.db-wal", recordings]
    assert plist["ThrottleInterval"] == 10
    assert plist["StartInterval"] == 300


# The Pixel's Google Recorder uploader runs under Magisk, not launchd: Android's
# /system/bin/sh (mksh), no checkout on the phone, and the phone suspends
# within seconds of the screen going off.
_BASHISMS = re.compile(r"(?m)^[^#\n]*(\[\[\s|\bfunction\b|\$\{[A-Za-z_]+\[|\bsource\b|<<<|\bdeclare\b)")


def test_the_android_scripts_are_plain_sh_for_android() -> None:
    scripts = [
        BIN / "google-recorder-upload-android",
        BIN / "android-notifications-upload-android",
        BIN / "android-messages-upload-android",
        BIN / "android-screen-time-upload-android",
        BIN / "openwhoop-upload-android",
        BIN / "screen-timelapse-upload-android",
        BIN / "android-photos-upload-android",
        BIN / LIB,
        *sorted(ANDROID_MODULE.iterdir()),
        *sorted(NOTIFICATIONS_MODULE.iterdir()),
        *sorted(MESSAGES_MODULE.iterdir()),
        *sorted(SCREEN_TIME_MODULE.iterdir()),
        *sorted(OPENWHOOP_MODULE.iterdir()),
        *sorted(PHOTOS_MODULE.iterdir()),
        SCREEN_TIMELAPSE_MODULE / "service.sh",
        SCREEN_TIMELAPSE_MODULE / "screen-timelapse-upload-wake",
    ]
    for script in scripts:
        text = script.read_text()
        if script.name != LIB:
            assert text.startswith("#!/system/bin/sh\n"), script.name
            assert script.stat().st_mode & 0o111, f"{script.name} must be executable"
        offenders = [m.group(0).strip() for m in _BASHISMS.finditer(text)]
        assert offenders == [], f"{script.name} uses shell features mksh lacks: {offenders}"


def test_the_screen_timelapse_android_service_runs_every_five_minutes_and_compresses_pngs() -> None:
    service = (SCREEN_TIMELAPSE_MODULE / "service.sh").read_text()
    assert '"$MODDIR/bin/screen-timelapse-upload-android"' in service
    assert "FLOOR=300" in service
    state = re.search(r"(?m)^STATE=(\S+)$", service).group(1)
    assert state == "/data/misc_ce/0/pdw-screen-timelapse"
    text = _wrapper("screen-timelapse-upload-android")
    assert 'STATE_DIR="${PDW_SCREEN_TIMELAPSE_STATE_DIR:-/data/misc_ce/0/pdw-screen-timelapse}"' in text
    assert 'SOURCES="${SCREEN_TIMELAPSE_SOURCES:-pichu=/data/adb/screen-timelapse/out}"' in text
    assert '--sources "$SOURCES"' in text
    assert '--state-file "$STATE_DIR/screen-timelapse-upload-state.sqlite"' in text
    assert "--compress-png" in text
    assert "--delete-after-upload" in text


# Every Magisk service bounds a run with toybox `timeout N`, which sends TERM
# to the wrapper's shell alone. A wrapper that ran pdw in the foreground died
# there and left pdw (and the `content read` / Skia helper children it starts)
# running with the wakelock released, so it suspended mid-run and held the
# next run's lock (pichu, 2026-10-29). Each wrapper therefore runs pdw through
# the lib's pdw_run_stoppable, and each service holds its wakelock 30 s past
# the timeout so the phone stays awake while that teardown finishes.
# module -> (wrapper, state-dir env var, timeout seconds)
ANDROID_UPLOADERS: dict[str, tuple[str, str, int]] = {
    "pdw-call-recordings": ("call-recordings-upload-android", "PDW_ANDROID_CALL_RECORDINGS_STATE_DIR", 960),
    "pdw-voicemails": ("voicemails-upload-android", "PDW_ANDROID_VOICEMAILS_STATE_DIR", 960),
    "pdw-android-location": ("android-location-upload-android", "PDW_ANDROID_LOCATION_STATE_DIR", 120),
    "pdw-google-recorder": ("google-recorder-upload-android", "PDW_GOOGLE_RECORDER_STATE_DIR", 960),
    "pdw-android-notifications": ("android-notifications-upload-android", "PDW_ANDROID_NOTIFICATIONS_STATE_DIR", 660),
    "pdw-android-messages": ("android-messages-upload-android", "PDW_ANDROID_MESSAGES_STATE_DIR", 660),
    "pdw-android-screen-time": ("android-screen-time-upload-android", "PDW_ANDROID_SCREEN_TIME_STATE_DIR", 360),
    "pdw-openwhoop": ("openwhoop-upload-android", "PDW_OPENWHOOP_STATE_DIR", 360),
    "pdw-screen-timelapse": ("screen-timelapse-upload-android", "PDW_SCREEN_TIMELAPSE_STATE_DIR", 360),
    "pdw-android-photos": ("android-photos-upload-android", "PDW_ANDROID_PHOTOS_STATE_DIR", 960),
}
STOP_WAKELOCK_MARGIN_SECONDS = 30


def test_every_android_wrapper_is_in_the_stoppable_run_contract() -> None:
    present = sorted(p.name for p in BIN.iterdir() if p.name.endswith("-upload-android"))
    assert present == sorted(w for w, _, _ in ANDROID_UPLOADERS.values())
    modules = sorted(p.name for p in (REPO_ROOT / "ops" / "android").iterdir() if (p / "service.sh").exists())
    assert modules == sorted(ANDROID_UPLOADERS)


@pytest.mark.parametrize("module", sorted(ANDROID_UPLOADERS))
def test_android_service_holds_its_wakelock_past_the_timeout_under_platform_sh(module: str) -> None:
    wrapper, _, seconds = ANDROID_UPLOADERS[module]
    service = (REPO_ROOT / "ops" / "android" / module / "service.sh").read_text()
    # Magisk's standalone BusyBox ash would shadow toybox timeout/pgrep/pkill.
    assert "unset ASH_STANDALONE" in service
    assert 'exec /system/bin/sh "$0" "$@"' in service
    run = f'timeout {seconds} sh "$MODDIR/bin/{wrapper}"'
    assert [line.removesuffix(" &") for line in re.findall(r"(?m)^\s*timeout \d+ .*$", service)] == [f"    {run} >/dev/null 2>&1"]
    wakelock_ns = (seconds + STOP_WAKELOCK_MARGIN_SECONDS) * 1_000_000_000
    lock = f'echo "$WAKE {wakelock_ns}" > /sys/power/wake_lock'
    assert re.findall(r'echo "\$WAKE \d+" > /sys/power/wake_lock', service) == [lock]
    assert service.index(lock) < service.index(run) < service.index('echo "$WAKE" > /sys/power/wake_unlock', service.index(run))


# pichu's Android 17 build has no `cmd user is-user-unlocked` ("Unknown
# command"), so a supervisor waiting on it never left its wait loop and the
# call recordings module never uploaded (2026-11-16). The platform's own
# signal for credential-encrypted storage being readable is the
# `sys.user.0.ce_available` property, which the other CE-state modules use.
@pytest.mark.parametrize("module", sorted(ANDROID_UPLOADERS))
def test_android_service_waits_for_the_unlock_with_a_command_the_phone_has(module: str) -> None:
    service = (REPO_ROOT / "ops" / "android" / module / "service.sh").read_text()
    assert "is-user-unlocked" not in service


def test_call_recordings_service_waits_for_credential_encrypted_storage() -> None:
    service = (REPO_ROOT / "ops" / "android" / "pdw-call-recordings" / "service.sh").read_text()
    wait = re.search(r"(?m)^until (.*); do$", service)
    assert wait is not None
    assert '[ "$(getprop sys.boot_completed)" = 1 ]' in wait.group(1)
    assert '[ "$(getprop sys.user.0.ce_available)" = true ]' in wait.group(1)
    assert '[ -d "$STATE" ]' in wait.group(1)


def test_voicemails_service_waits_for_the_provider_and_never_creates_its_directory() -> None:
    service = (REPO_ROOT / "ops" / "android" / "pdw-voicemails" / "service.sh").read_text()
    wait = re.search(r"(?m)^until (.*); do$", service)
    assert wait is not None
    assert '[ "$(getprop sys.user.0.ce_available)" = true ]' in wait.group(1)
    assert '[ -d "$VM" ]' in wait.group(1)
    assert "/data/data/com.android.providers.contacts/app_voicemail-data" in service
    assert 'mkdir -p "$VM"' not in service and "mkdir -p \"$STATE/logs\" \"$VM\"" not in service
    assert 'inotifyd "$MODDIR/bin/voicemails-upload-wake" "$VM:wnyd"' in service


def test_android_location_service_does_not_set_ineffective_throttle_allowlist() -> None:
    service = (REPO_ROOT / "ops" / "android" / "pdw-android-location" / "service.sh").read_text()
    assert "location_background_throttle_package_whitelist" not in service


@pytest.mark.parametrize("module", sorted(ANDROID_UPLOADERS))
def test_android_wrapper_runs_pdw_through_the_shared_stoppable_runner(module: str) -> None:
    wrapper, _, _ = ANDROID_UPLOADERS[module]
    text = _wrapper(wrapper)
    invocation, _ = WRAPPERS[wrapper]
    runner = r'pdw_run_stoppable "\$HEARTBEAT_FILE" "\$LOG_FILE" "[a-z ]+" \\\n\s+' + re.escape(invocation)
    assert re.search(runner, text), f"{wrapper} must run {invocation!r} through pdw_run_stoppable"
    assert text.count('"$PDW" ingest') == 1, f"{wrapper} must not run pdw outside the runner"
    # The stop routine lives once, in the lib.
    assert "trap " not in text and "pgrep" not in text and "pkill" not in text


def test_the_stop_routine_lives_only_in_the_lib() -> None:
    lib = (BIN / LIB).read_text()
    assert "pdw_run_stoppable() {" in lib
    owners = sorted(p.name for p in BIN.iterdir() if p.is_file() and re.search(r"\bpgrep -P\b|\bpkill -P\b", p.read_text()))
    assert owners == [LIB]


_FAKE_PDW = """#!/bin/sh
set -u
if [ "${1:-}" != "ingest" ]; then
  echo "pdw_$1" >> "$FAKE_DIR/events.log"
  exit 0
fi
lock_file="$FAKE_DIR/run.lock"
events_file="$FAKE_DIR/events.log"
echo "$$" > "$lock_file"
echo "$$" > "$FAKE_DIR/pdw.pid"
sleep 60 &
echo "$!" > "$FAKE_DIR/child_term.pid"
sh -c 'trap "" TERM; : > "$FAKE_DIR/stubborn_ready"; exec sleep 60' &
echo "$!" > "$FAKE_DIR/child_stubborn.pid"
cleanup() {
  # The runner sweeps children again after signalling the parent. Its
  # pkill can otherwise terminate the cleanup sleep or rm itself.
  trap '' TERM
  sleep 0.2
  rm -f "$lock_file"
  echo "pdw_exited" >> "$events_file"
  exit 143
}
trap cleanup TERM
while [ ! -f "$FAKE_DIR/stubborn_ready" ]; do sleep 0.01; done
sleep 60 &
child=$!
: > "$FAKE_DIR/ready"
wait "$child"
"""


@pytest.mark.parametrize("module", sorted(ANDROID_UPLOADERS))
def test_android_wrapper_timeout_stops_process_tree_and_waits_for_pdw_exit(tmp_path: Path, module: str) -> None:
    wrapper, state_env, _ = ANDROID_UPLOADERS[module]
    state_dir = tmp_path / "state"
    state_dir.mkdir()
    fake_dir = tmp_path / "fake"
    fake_dir.mkdir()
    fake_pdw = tmp_path / "fake-pdw"
    fake_pdw.write_text(_FAKE_PDW)
    fake_pdw.chmod(0o755)

    env = os.environ.copy()
    env[state_env] = str(state_dir)
    env["FAKE_DIR"] = str(fake_dir)
    env["PDW_BIN"] = str(fake_pdw)
    env["PDW_STOP_GRACE_TICKS"] = "3"

    proc = subprocess.Popen(
        ["sh", str(BIN / wrapper)],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        deadline = time.monotonic() + 5.0
        while not (fake_dir / "ready").exists():
            assert time.monotonic() < deadline, "fake pdw did not reach ready state"
            time.sleep(0.05)

        pids = [int((fake_dir / f"{name}.pid").read_text()) for name in ("pdw", "child_term", "child_stubborn")]
        lock_file = fake_dir / "run.lock"
        assert lock_file.exists()

        proc.send_signal(signal.SIGTERM)
        proc.wait(timeout=5.0)
        with (fake_dir / "events.log").open("a") as handle:
            handle.write("wrapper_exited\n")
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=2.0)

    assert proc.returncode == 143
    assert not lock_file.exists(), "lock file must be released before wrapper exits"
    assert (fake_dir / "events.log").read_text().splitlines() == ["pdw_exited", "wrapper_exited"]
    for pid in pids:
        with pytest.raises(ProcessLookupError):
            os.kill(pid, 0)

    # Recorded locally only: events.log above has no "pdw_heartbeat", so a
    # hung network cannot stall the teardown inside the wakelock margin.
    base = wrapper.removesuffix("-android")
    logs = state_dir / "logs"
    assert (logs / f"{base}.heartbeat").read_text().strip().endswith(" exit_code=143")
    assert not (logs / f"{base}.last-success").exists()
    run_log = (logs / f"{base}.run.log").read_text()
    assert re.search(r"(?m)^\[[^]]+\] finished .* upload exit_code=143 duration_seconds=\d+$", run_log)


def test_the_stoppable_runner_returns_the_exit_code_and_clears_its_trap(tmp_path: Path) -> None:
    script = tmp_path / "run.sh"
    log = tmp_path / "run.log"
    script.write_text(
        f'. "{BIN / LIB}"\n'
        f'pdw_run_stoppable "{tmp_path}/hb" "{log}" test sh -c "echo hello; exit 7"\n'
        'echo "code=$?"\n'
        "trap\n"
    )
    out = subprocess.run(["sh", str(script)], capture_output=True, text=True, timeout=10).stdout
    assert out.splitlines() == ["code=7"]
    assert log.read_text() == "hello\n"
    assert not (tmp_path / "hb").exists()


def test_android_screen_batches_leave_time_for_the_service_deadline() -> None:
    # Compression and upload happen serially on the phone. The CLI default
    # (300 files) can outlive the supervisor's six-minute timeout.
    # Forty files still drain faster than the capture loop produces them.
    text = _wrapper("screen-timelapse-upload-android")
    assert "--limit 40" in text
    service = (SCREEN_TIMELAPSE_MODULE / "service.sh").read_text()
    assert "timeout 360" in service


def test_a_screen_capture_can_ask_for_an_upload_run_now() -> None:
    # The screenshot pichu takes when a voice memo starts must reach the
    # warehouse before the memo's transcript (about 30 s after a short memo
    # ends), so the voice memo workflow can look at it. The capture runs the
    # wake handler; the loop runs the wrapper once the file has settled.
    service = (SCREEN_TIMELAPSE_MODULE / "service.sh").read_text()
    wake = (SCREEN_TIMELAPSE_MODULE / "screen-timelapse-upload-wake").read_text()
    state = re.search(r"(?m)^STATE=(\S+)$", service).group(1)
    assert f": > {state}/due" in wake
    assert "/sys/power/wake_lock" in wake
    assert '"$STATE/due"' in service
    settle = int(re.search(r"(?m)^DUE_DELAY=(\d+)$", service).group(1))
    text = _wrapper("screen-timelapse-upload-android")
    wrapper_settle = int(re.search(r"--settle-age (\d+)s", text).group(1))
    # A run started before the capture has settled sends nothing.
    assert settle > wrapper_settle
    # The phone renames each file into place whole, tree before screenshot,
    # so a tree-less screenshot never waits ten minutes for one.
    assert re.search(r"--no-tree-wait \d+s", text)
    assert int(re.search(r"(?m)^\s*sleep (\d+)$", service.split("while :; do", 1)[1]).group(1)) <= 2


def test_the_android_service_runs_the_wrapper_on_every_recorder_write_and_holds_the_phone_awake() -> None:
    service = (ANDROID_MODULE / "service.sh").read_text()
    wake = (ANDROID_MODULE / "google-recorder-upload-wake").read_text()
    assert '"$MODDIR/bin/google-recorder-upload-android"' in service
    assert 'inotifyd "$MODDIR/bin/google-recorder-upload-wake" "$REC/databases:c" "$REC/files/recordings:' in service
    # The handler's marker and wakelock are what the loop waits on.
    state = re.search(r"(?m)^STATE=(\S+)$", service).group(1)
    assert f": > {state}/due" in wake
    assert "/sys/power/wake_lock" in wake


def test_the_android_wrapper_keeps_its_state_out_of_recorders_directory() -> None:
    text = _wrapper("google-recorder-upload-android")
    # Credential-encrypted storage: the token is the master secret and the
    # bootloader is unlocked, so it must not sit in /data/adb.
    assert 'STATE_DIR="${PDW_GOOGLE_RECORDER_STATE_DIR:-/data/misc_ce/0/pdw-google-recorder}"' in text
    assert '--state-file "$STATE_DIR/google-recorder-upload-state.sqlite"' in text
    assert 'export PDW_BIN="${PDW_BIN:-$SCRIPT_DIR/pdw}"' in text


def test_the_notification_service_sends_the_spool_on_every_finished_event_and_holds_the_phone_awake() -> None:
    service = (NOTIFICATIONS_MODULE / "service.sh").read_text()
    wake = (NOTIFICATIONS_MODULE / "android-notifications-upload-wake").read_text()
    assert '"$MODDIR/bin/android-notifications-upload-android"' in service
    # The listener renames each finished event into the spool: moved_to.
    assert 'inotifyd "$MODDIR/bin/android-notifications-upload-wake" "$SPOOL:y"' in service
    assert 'cmd notification allow_listener "$LISTENER"' in service
    state = re.search(r"(?m)^STATE=(\S+)$", service).group(1)
    assert f": > {state}/due" in wake
    assert "/sys/power/wake_lock" in wake
    text = _wrapper("android-notifications-upload-android")
    assert 'STATE_DIR="${PDW_ANDROID_NOTIFICATIONS_STATE_DIR:-/data/misc_ce/0/pdw-android-notifications}"' in text
    assert state == "/data/misc_ce/0/pdw-android-notifications"


def test_the_messages_service_runs_on_every_messages_write_and_holds_the_phone_awake() -> None:
    service = (MESSAGES_MODULE / "service.sh").read_text()
    wake = (MESSAGES_MODULE / "android-messages-upload-wake").read_text()
    assert '"$MODDIR/bin/android-messages-upload-android"' in service
    assert 'inotifyd "$MODDIR/bin/android-messages-upload-wake" "$DBDIR/bugle_db-wal:c"' in service
    state = re.search(r"(?m)^STATE=(\S+)$", service).group(1)
    assert f": > {state}/due" in wake
    assert "/sys/power/wake_lock" in wake
    text = _wrapper("android-messages-upload-android")
    assert 'STATE_DIR="${PDW_ANDROID_MESSAGES_STATE_DIR:-/data/misc_ce/0/pdw-android-messages}"' in text
    assert '--state-file "$STATE_DIR/android-messages-upload.json"' in text
    assert state == "/data/misc_ce/0/pdw-android-messages"


def test_the_screen_time_service_runs_every_five_minutes_and_keeps_usage_access() -> None:
    service = (SCREEN_TIME_MODULE / "service.sh").read_text()
    assert '"$MODDIR/bin/android-screen-time-upload-android"' in service
    assert 'appops set "$PKG" GET_USAGE_STATS allow' in service
    assert "FLOOR=300" in service
    state = re.search(r"(?m)^STATE=(\S+)$", service).group(1)
    assert state == "/data/misc_ce/0/pdw-android-screen-time"
    text = _wrapper("android-screen-time-upload-android")
    assert 'STATE_DIR="${PDW_ANDROID_SCREEN_TIME_STATE_DIR:-/data/misc_ce/0/pdw-android-screen-time}"' in text
    assert '--state-file "$STATE_DIR/android-screen-time-upload.json"' in text


def test_the_openwhoop_service_runs_every_five_minutes_after_unlock() -> None:
    service = (OPENWHOOP_MODULE / "service.sh").read_text()
    assert '"$MODDIR/bin/openwhoop-upload-android"' in service
    assert "FLOOR=300" in service
    assert 'getprop sys.user.0.ce_available' in service
    state = re.search(r"(?m)^STATE=(\S+)$", service).group(1)
    assert state == "/data/misc_ce/0/pdw-openwhoop"
    text = _wrapper("openwhoop-upload-android")
    assert 'STATE_DIR="${PDW_OPENWHOOP_STATE_DIR:-/data/misc_ce/0/pdw-openwhoop}"' in text
    assert '--state-file "$STATE_DIR/openwhoop-upload.json"' in text
    assert '--lock-file "$STATE_DIR/openwhoop-upload.lock"' in text


def test_recorder_supervisor_retries_settled_audio_without_another_write(tmp_path: Path) -> None:
    """Execute the shipped loop and wrapper; only OS/provider boundaries are fake.

    A recording is active at 1000, finishes at 1002, and settles at 1007.
    The last write at 1002 is consumed by an unsettled run. No later write
    arrives, so the wrapper must requeue it. A write during upload must survive.
    """
    import shutil

    state = tmp_path / "state"
    state.mkdir()
    module = tmp_path / "module"
    commands = module / "bin"
    commands.mkdir(parents=True)
    recorder = tmp_path / "recorder"
    (recorder / "databases").mkdir(parents=True)
    (recorder / "files/recordings").mkdir(parents=True)
    (state / "clock").write_text("1000")
    (state / "due").touch()
    service = (ANDROID_MODULE / "service.sh").read_text()
    # Redirect device-only paths, keeping the actual scheduling loop unchanged.
    service = service.replace("/data/misc_ce/0/pdw-google-recorder", str(state))
    service = service.replace("/data/data/com.google.android.apps.recorder", str(recorder))
    service = service.replace("/sys/power/wake_lock", str(state / "wake_lock"))
    service = service.replace("/sys/power/wake_unlock", str(state / "wake_unlock"))
    (module / "service.sh").write_text(service)
    shutil.copy(BIN / "google-recorder-upload-android", commands)
    (commands / LIB).write_text('''
 pdw_export_app_credentials() { :; }
 pdw_resolve_bin() { echo "$PDW_BIN"; }
 pdw_run_stoppable() { shift 3; "$@" >> "$LOG_FILE" 2>&1; }
 pdw_record_run() { :; }
 pdw_post_heartbeat() { :; }
''')
    fake = commands / "fake"
    fake.write_text('''#!/usr/bin/env python3
import os, pathlib, signal, sys, time
s = pathlib.Path(os.environ["PDW_GOOGLE_RECORDER_STATE_DIR"])
n = int((s / "clock").read_text())
cmd = pathlib.Path(sys.argv[0]).name
if cmd == "getprop": print("1")
elif cmd == "date": print(n)
elif cmd == "inotifyd": time.sleep(60)
elif cmd == "sleep":
    n += int(sys.argv[1])
    # Fast-forward idle time to the recovery floor; no writes occur here.
    if n == 1024: n = 1322
    (s / "clock").write_text(str(n))
    if n == 1002: (s / "due").touch()
    if n == 1016:
        (s / "paused").touch(); (s / "due").touch()
    if n == 1022: (s / "paused").unlink()
    if n >= 1330: os.kill(os.getppid(), signal.SIGTERM)
elif cmd == "pdw":
    with (s / "runs").open("a") as f: f.write(str(n) + "\\n")
    if n == 1008:
        # A save during the synchronous upload must not be erased afterwards.
        (s / "due").touch(); (s / "clock").write_text(str(n + 2))
    print("Google Recorder upload complete: audio=0 sidecars=0 in_progress=%d unsettled=%d missing_audio=0" %
          (int(n < 1002), 12 if n in (1004, 1012) else int(1002 <= n < 1007)))
    if n == 1012: sys.exit(1)
''')
    fake.chmod(0o755)
    for name in ("getprop", "date", "inotifyd", "sleep", "pdw"):
        (commands / name).symlink_to(fake)
    env = {**os.environ, "PATH": f"{commands}:{os.environ['PATH']}",
           "PDW_GOOGLE_RECORDER_STATE_DIR": str(state), "PDW_BIN": str(commands / "pdw")}
    process = subprocess.Popen(["sh", str(module / "service.sh")], env=env, start_new_session=True)
    try:
        process.wait(timeout=45)
    finally:
        os.killpg(process.pid, signal.SIGKILL)
        process.wait()
    runs = [int(n) for n in (state / "runs").read_text().splitlines()]
    assert runs == [1000, 1002, 1004, 1006, 1008, 1012, 1022, 1322]


def test_the_photos_service_runs_on_every_camera_and_screenshot_write_and_holds_the_phone_awake() -> None:
    service = (PHOTOS_MODULE / "service.sh").read_text()
    wake = (PHOTOS_MODULE / "android-photos-upload-wake").read_text()
    assert '"$MODDIR/bin/android-photos-upload-android"' in service
    # The camera renames a finished shot into place (moved_to); a screenshot
    # is closed after writing.
    assert 'inotifyd "$MODDIR/bin/android-photos-upload-wake" "$MEDIA/DCIM/Camera:wy" "$MEDIA/Pictures/Screenshots:wy"' in service
    assert "FLOOR=300" in service
    # Root must never create a gallery folder SystemUI or the camera writes to.
    assert "mkdir -p \"$MEDIA" not in service
    state = re.search(r"(?m)^STATE=(\S+)$", service).group(1)
    assert state == "/data/misc_ce/0/pdw-android-photos"
    assert f": > {state}/due" in wake
    assert "/sys/power/wake_lock" in wake
    # The camera's in-progress file is hidden; only the finished name counts.
    assert ".*) exit 0" in wake
    text = _wrapper("android-photos-upload-android")
    assert 'STATE_DIR="${PDW_ANDROID_PHOTOS_STATE_DIR:-/data/misc_ce/0/pdw-android-photos}"' in text
    assert '--state-file "$STATE_DIR/android-photos-upload-state.sqlite"' in text
    assert 'export PDW_BIN="${PDW_BIN:-$SCRIPT_DIR/pdw}"' in text


@pytest.mark.parametrize(
    ("summary", "exit_code", "requeued"),
    [
        ("seen=600 uploaded=25 already_landed=0 unsettled=0 missing=0 remaining=1 deferred=false dry_run=false", 0, True),
        ("seen=600 uploaded=0 already_landed=599 unsettled=1 missing=0 remaining=0 deferred=false dry_run=false", 0, True),
        ("seen=600 uploaded=3 already_landed=597 unsettled=0 missing=0 remaining=0 deferred=false dry_run=false", 0, False),
        # The app unreachable: wait for the floor, never spin every two seconds.
        ("seen=600 uploaded=0 already_landed=575 unsettled=0 missing=0 remaining=25 deferred=true dry_run=false", 0, False),
        ("seen=600 uploaded=10 already_landed=0 unsettled=0 missing=0 remaining=1 deferred=false dry_run=false", 1, False),
    ],
)
def test_the_photos_wrapper_asks_for_the_next_run_only_for_a_backlog_it_can_drain(
    tmp_path: Path, summary: str, exit_code: int, requeued: bool
) -> None:
    import shutil

    state = tmp_path / "state"
    commands = tmp_path / "bin"
    commands.mkdir()
    shutil.copy(BIN / "android-photos-upload-android", commands)
    (commands / LIB).write_text("""
 pdw_export_app_credentials() { :; }
 pdw_resolve_bin() { echo "$PDW_BIN"; }
 pdw_run_stoppable() { shift 3; "$@" >> "$LOG_FILE" 2>&1; }
 pdw_record_run() { :; }
 pdw_post_heartbeat() { echo "$1" >> "$PDW_ANDROID_PHOTOS_STATE_DIR/posted"; }
""")
    fake = commands / "pdw"
    fake.write_text(f"#!/bin/sh\necho 'Android photo upload complete: {summary}'\nexit {exit_code}\n")
    fake.chmod(0o755)
    env = {**os.environ, "PDW_ANDROID_PHOTOS_STATE_DIR": str(state), "PDW_BIN": str(fake)}
    result = subprocess.run(["sh", str(commands / "android-photos-upload-android")], env=env, check=False)
    assert result.returncode == exit_code
    assert (state / "due").exists() == requeued
    assert (state / "posted").read_text().split() == ["android_photos"]


def _fake_linux_host(tmp_path: Path, *, active: bool) -> tuple[Path, Path, dict[str, str]]:
    """Stub ssh/rsync/systemctl so bin/sync-linux-device-runtime runs against a
    directory standing in for the remote home. ssh runs its command in that
    home; rsync maps host:path into it; systemctl records its arguments."""
    home = tmp_path / "home"
    home.mkdir()
    stubs = tmp_path / "stubs"
    stubs.mkdir()
    calls = tmp_path / "systemctl.calls"
    (stubs / "ssh").write_text('#!/usr/bin/env bash\nshift\ncd "$FAKE_HOME" && HOME="$FAKE_HOME" exec bash -c "$*"\n')
    (stubs / "rsync").write_text(
        "#!/usr/bin/env bash\nargs=()\nfor a in \"$@\"; do\n"
        '  case "$a" in fakehost:*) args+=("$FAKE_HOME/${a#fakehost:}") ;; *) args+=("$a") ;; esac\ndone\n'
        'exec /usr/bin/env -u PATH "$REAL_RSYNC" "${args[@]}"\n'
    )
    (stubs / "systemctl").write_text(
        '#!/usr/bin/env bash\necho "$*" >> "$SYSTEMCTL_CALLS"\n'
        'if [ "$2" = is-active ]; then [ "$FAKE_ACTIVE" = 1 ]; exit $?; fi\nexit 0\n'
    )
    for stub in stubs.iterdir():
        stub.chmod(0o755)
    real_rsync = subprocess.run(["bash", "-c", "command -v rsync"], capture_output=True, text=True).stdout.strip()
    env = {
        **os.environ,
        "PATH": f"{stubs}:{os.environ['PATH']}",
        "FAKE_HOME": str(home),
        "REAL_RSYNC": real_rsync,
        "SYSTEMCTL_CALLS": str(calls),
        "FAKE_ACTIVE": "1" if active else "0",
    }
    return home, calls, env


@pytest.mark.skipif(not Path("/usr/bin/rsync").exists() and not Path("/opt/homebrew/bin/rsync").exists(), reason="rsync")
def test_linux_device_runtime_installs_the_uploader_without_a_checkout(tmp_path: Path) -> None:
    home, calls, env = _fake_linux_host(tmp_path, active=False)
    script = str(BIN / "sync-linux-device-runtime")
    result = subprocess.run([script, "fakehost", "--enable"], env=env, capture_output=True, text=True)
    assert result.returncode == 0, result.stderr

    runtime_bin = home / ".local/share/personal-data-warehouse/bin"
    shipped = sorted(p.name for p in runtime_bin.iterdir())
    assert shipped == sorted([LIB, *(p.name for p in BIN.iterdir() if p.name.endswith("-systemd"))])
    unit = (home / ".config/systemd/user/personal-data-warehouse-agent-sessions-upload.service").read_text()
    template = (SYSTEMD / "personal-data-warehouse-agent-sessions-upload.service").read_text()
    assert unit == template.replace("%h/dev/zachlatta/personal-data-warehouse", "%h/.local/share/personal-data-warehouse")
    assert "ExecStart=%h/.local/share/personal-data-warehouse/bin/agent-sessions-upload-systemd" in unit
    assert "dev/zachlatta" not in unit
    assert "--user enable --now personal-data-warehouse-agent-sessions-upload.service" in calls.read_text()
    # A first install is started by enable --now alone, not restarted on top.
    assert "restart" not in calls.read_text()
    # The wrapper finds its lib and its .env beside it, not in a checkout.
    assert (runtime_bin / "agent-sessions-upload-systemd").stat().st_mode & 0o111

    # A second run with nothing changed rewrites and restarts nothing.
    calls.write_text("")
    result = subprocess.run([script, "fakehost"], env=env, capture_output=True, text=True)
    assert result.returncode == 0, result.stderr
    assert "wrote" not in result.stdout
    assert "restart" not in calls.read_text()


def test_linux_device_runtime_refuses_a_checkout_host(tmp_path: Path) -> None:
    home, _, env = _fake_linux_host(tmp_path, active=True)
    unit_dir = home / ".config/systemd/user"
    unit_dir.mkdir(parents=True)
    checkout_unit = (SYSTEMD / "personal-data-warehouse-agent-sessions-upload.service").read_text()
    (unit_dir / "personal-data-warehouse-agent-sessions-upload.service").write_text(checkout_unit)
    result = subprocess.run([str(BIN / "sync-linux-device-runtime"), "fakehost"], env=env, capture_output=True, text=True)
    assert result.returncode == 1
    assert "refusing" in result.stderr
    assert (unit_dir / "personal-data-warehouse-agent-sessions-upload.service").read_text() == checkout_unit
    assert not (home / ".local/share/personal-data-warehouse").exists()


def test_mac_device_runtime_does_not_ship_the_linux_or_android_pieces() -> None:
    text = (BIN / "sync-mac-device-runtime").read_text()
    for pattern in ("'*-systemd'", "'*-android'", "'sync-*-device-runtime'"):
        assert f"--exclude {pattern}" in text, pattern


def test_linux_device_runtime_restarts_a_running_service_whose_unit_changed(tmp_path: Path) -> None:
    home, calls, env = _fake_linux_host(tmp_path, active=True)
    unit_dir = home / ".config/systemd/user"
    unit_dir.mkdir(parents=True)
    stale = "[Service]\nExecStart=%h/.local/share/personal-data-warehouse/bin/agent-sessions-upload-systemd\n"
    (unit_dir / "personal-data-warehouse-agent-sessions-upload.service").write_text(stale)
    result = subprocess.run([str(BIN / "sync-linux-device-runtime"), "fakehost"], env=env, capture_output=True, text=True)
    assert result.returncode == 0, result.stderr
    assert "--user restart personal-data-warehouse-agent-sessions-upload.service" in calls.read_text()
    assert "enable" not in calls.read_text()


@pytest.mark.parametrize("pdw", ["exits at once", "cannot run at all"])
def test_a_reader_that_dies_at_once_is_retried_every_five_seconds_with_bounded_logs(tmp_path, pdw) -> None:
    """The whole notification service, run against a pdw that never survives.

    `sleep` records what it was asked for and returns at once, so hundreds of
    restarts pass in seconds. Both logs start just under their 256 KiB cap.
    """
    root = tmp_path / "phone"
    state = root / "data/misc_ce/0/pdw-android-notifications"
    module = root / "module"
    stubs = tmp_path / "stubs"
    for directory in (state / "logs", module / "bin", stubs, root / "data/data/com.zachlatta.pdw.notifications"):
        directory.mkdir(parents=True)
    trace = tmp_path / "trace"
    service = (NOTIFICATIONS_MODULE / "service.sh").read_text()
    assert "/data/" in service and "/sys/power/" in service
    (module / "service.sh").write_text(
        service.replace("/data/", f"{root}/data/").replace("/sys/power/", f"{root}/power-")
    )

    def script(path: Path, body: str) -> None:
        path.write_text("#!/bin/sh\n" + body)
        path.chmod(0o755)

    script(stubs / "getprop", "echo 1\n")
    script(stubs / "cmd", "exit 0\n")
    script(stubs / "settings", "exit 0\n")
    script(stubs / "timeout", 'shift; exec "$@"\n')
    script(stubs / "sleep", f'echo "sleep $1" >> {trace}\nexec /bin/sleep 0.002\n')
    script(module / "bin/android-notifications-upload-android", "exit 1\n")
    noise = "x" * 4000
    if pdw == "exits at once":
        script(module / "bin/pdw", f'echo "tail $2 $3" >> {trace}\necho {noise}\nexit 1\n')
    else:
        # Executable by its mode, but nothing the kernel or the shell can run.
        (module / "bin/pdw").write_bytes(b"\x7fELF" + b"\0" * 60)
        (module / "bin/pdw").chmod(0o755)
    cap = 262144
    tail_log, service_log = state / "logs/system-log-tail.log", state / "logs/service.log"
    for log in (tail_log, service_log):
        log.write_text("y" * (cap - 200) + "\n")

    process = subprocess.Popen(
        ["/bin/sh", str(module / "service.sh")],
        env={"PATH": f"{stubs}:/usr/bin:/bin"},
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        start_new_session=True,
    )

    def size(log: Path) -> int:
        try:
            return log.stat().st_size
        except FileNotFoundError:  # moved aside, and not written again yet
            return 0

    largest = 0
    try:
        deadline = time.monotonic() + 40
        while time.monotonic() < deadline:
            largest = max([largest, *(size(log) for log in (state / "logs").iterdir())])
            if trace.exists() and trace.read_text().count("sleep 5\n") >= 200:
                break
            time.sleep(0.05)
        assert process.poll() is None, "the supervisor gave up"
    finally:
        os.killpg(process.pid, signal.SIGKILL)
        process.wait()

    steps = [line for line in trace.read_text().splitlines() if line.startswith("tail") or line == "sleep 5"]
    assert steps.count("sleep 5") >= 200, "it stopped trying"
    if pdw == "exits at once":
        # One start, one five-second wait, and so on: never two starts in a row.
        assert set(steps[::2]) == {"tail android-notifications tail-system-log"}
        assert set(steps[1::2]) == {"sleep 5"}
    # Each log is moved aside at the cap and only one old copy is kept. The
    # kill can land before a log just moved aside is written again.
    kept = {"service.log.1", "system-log-tail.log.1"}
    names = {p.name for p in (state / "logs").iterdir()}
    assert kept <= names <= kept | {"service.log", "system-log-tail.log"}
    # Over the cap by at most what is written between two looks at the size.
    assert largest < cap + 32 * 1024
