"""A failed uploader run reads failing in its source's detector and its pipeline.

The four recording sources are judged by views that compare what the device last
saw with what landed, and a run that could not read the device saw nothing: that
read as an empty device (calls, voicemails) or a quiet one (memos). The first half
runs the real wrappers and the real ``pdw`` against a stub app and feeds what they
post to the warehouse; the second pins the views on synthetic heartbeats.
"""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import threading
from urllib.parse import urlsplit

import pytest

from personal_data_warehouse.pipeline_health import PipelineHealthCollector
from personal_data_warehouse.schema import (
    ANDROID_CALL_RECORDINGS_RECORDING_COLUMNS,
    ANDROID_VOICEMAILS_COLUMNS,
    GOOGLE_RECORDER_RECORDING_COLUMNS,
    VOICE_MEMO_FILE_COLUMNS,
)
from tests.go_test_runner import compiled_go_binary
from tests.test_marts_layering import _row, warehouse  # noqa: F401
from tests.test_schema_reorg_contract import _provision_everything

BIN = Path(__file__).resolve().parents[1] / "bin"

CALLS, VOICEMAILS, RECORDER, MEMOS = SOURCES = (
    "android_call_recordings",
    "android_voicemails",
    "google_recorder",
    "apple_voice_memos",
)
#: Judged per device against the phone's own inventory; the memos are judged per source.
INVENTORY_VIEWS = {
    CALLS: "marts_ops_android_call_recordings_health",
    VOICEMAILS: "marts_ops_android_voicemails_health",
}
#: What the detector says of a source with nothing recorded and nothing wrong.
CALM = {CALLS: "ok", VOICEMAILS: "ok", RECORDER: "quiet", MEMOS: "quiet"}
#: The text of a refusal as an uploader may post it: with a path, and so a name.
REFUSED = "open /Users/examplename/Private Folder/20260520 101010.m4a: permission denied"


def _beat(wh, pipeline, device="phone-a", *, error="", exit_code=None, ago=timedelta(0), newest_ago=None) -> None:
    """The row the app keeps for a device's latest run."""
    now = datetime.now(tz=UTC)
    if exit_code is None:
        exit_code = 1 if error else 0
    newest = now - newest_ago if newest_ago is not None else datetime(1970, 1, 1, tzinfo=UTC)
    wh._command(
        """
        INSERT INTO @uploader_heartbeats
            (pipeline, device, ran_at, status, error, exit_code, newest_finished_at, updated_at, sync_version)
        VALUES (%(pipeline)s, %(device)s, %(ran_at)s, %(status)s, %(error)s, %(exit_code)s, %(newest)s, now(), 1)
        ON CONFLICT (pipeline, device) DO UPDATE SET
            ran_at = EXCLUDED.ran_at, status = EXCLUDED.status, error = EXCLUDED.error,
            exit_code = EXCLUDED.exit_code, newest_finished_at = EXCLUDED.newest_finished_at
        """,
        {"pipeline": pipeline, "device": device, "ran_at": now - ago, "error": error, "exit_code": exit_code,
         "status": "error" if exit_code else "ok", "newest": newest},
    )


def _pipelines(wh) -> dict[str, dict]:
    collector = PipelineHealthCollector(wh)
    pipelines, tables = collector.collect()
    wh.write_pipeline_health(pipelines, tables, collected_at=collector._now())
    return {
        row["pipeline"]: row
        for row in wh._query_dicts(
            "SELECT pipeline, status, data_status, run_status, event_status, last_error,"
            " sla_detector_status, sla_detector_reason FROM @marts_pipeline_health"
        )
    }


def _verdict(wh, source) -> tuple[str, str, str]:
    row = _pipelines(wh)[source]
    return row["status"], row["sla_detector_status"], row["sla_detector_reason"] or ""


def _land(wh, source, *, ended_ago: timedelta) -> None:
    """One recording PDW holds, which ended ended_ago and has no transcript."""
    recorded = datetime.now(tz=UTC) - ended_ago - timedelta(seconds=10)
    columns, insert = {
        CALLS: (ANDROID_CALL_RECORDINGS_RECORDING_COLUMNS, wh.insert_android_call_recordings_recordings),
        VOICEMAILS: (ANDROID_VOICEMAILS_COLUMNS, wh.insert_android_voicemails_voicemails),
        RECORDER: (GOOGLE_RECORDER_RECORDING_COLUMNS, wh.insert_google_recorder_recordings),
        MEMOS: (VOICE_MEMO_FILE_COLUMNS, wh.insert_apple_voice_memos_files),
    }[source]
    values = dict(
        account="owner@example.com", recording_id=f"example-{ended_ago.total_seconds():.0f}", device="phone-a",
        filename="example.m4a", content_type="audio/mp4", content_sha256=f"sha-{ended_ago.total_seconds():.0f}",
        size_bytes=42, recorded_at=recorded, duration_seconds=10, storage_key="library/example",
        raw_metadata_json='{"recording": {"duration_seconds": 10}}', file_created_at=recorded, ingested_at=recorded,
        call_log_id=1, presentation=1, is_read=1, is_new=0, transcription_state=0, sync_version=1,
    )
    insert([_row(columns, **{name: value for name, value in values.items() if name in columns})])


# --- from the device to the health tables -----------------------------------------


@pytest.fixture
def app() -> Iterator[tuple[str, list[tuple[str, dict]]]]:
    """A stub of the app: it accepts every signed post and keeps it."""
    posts: list[tuple[str, dict]] = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
            try:
                posts.append((urlsplit(self.path).path, json.loads(body)))
            except ValueError:
                posts.append((urlsplit(self.path).path, {}))
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(b"{}")

        def log_message(self, *args) -> None:
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        yield f"http://127.0.0.1:{server.server_address[1]}", posts
    finally:
        server.shutdown()
        server.server_close()


def _device_env(home: Path, url: str, **extra: object) -> dict[str, str]:
    """A device's environment, with nothing of this machine's own login or settings."""
    home.mkdir(parents=True, exist_ok=True)
    return {
        "PATH": os.environ["PATH"], "HOME": str(home), "XDG_CONFIG_HOME": str(home / ".config"), "TMPDIR": str(home),
        "PDW_API_URL": url, "PDW_SECRET_TOKEN": "example-token", "PDW_NO_AUTO_UPDATE": "1",
        "PDW_BIN": str(compiled_go_binary("./cmd/pdw-cli")), **{name: str(value) for name, value in extra.items()},
    }


def _sqlite(path: Path, *statements: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(path) as db:
        for statement in statements:
            db.execute(statement)
    db.close()


#: Per source: its wrapper, the setting that names what it reads, and how that
#: comes to exist with nothing in it.
DEVICES = {
    CALLS: ("call-recordings-upload-android", "ANDROID_CALL_RECORDINGS_DIR", lambda root: root.mkdir()),
    VOICEMAILS: (
        "voicemails-upload-android",
        "ANDROID_VOICEMAILS_PROVIDER_DIR",
        lambda root: _sqlite(root / "databases" / "calllog.db", "CREATE TABLE calls (_id INTEGER, date INTEGER, type INTEGER)"),
    ),
    RECORDER: (
        "google-recorder-upload-android",
        "GOOGLE_RECORDER_DIR",
        lambda root: _sqlite(
            root / "databases" / "recording_database",
            "CREATE TABLE recording_meta (uuid, account, title, loc_lat, loc_lng, loc_name, loc_place_id,"
            " created_time, duration, file_path, recording_config, recording_state, parent_uuid)",
        ),
    ),
    MEMOS: ("voice-memos-upload-launchd", "VOICE_MEMOS_RECORDINGS_PATH", lambda root: root.mkdir()),
}


@pytest.mark.parametrize("source", SOURCES)
def test_a_device_whose_source_cannot_be_read_is_failing_until_a_run_reads_it(warehouse, app, tmp_path, source):  # noqa: F811
    url, posts = app
    wrapper, setting, create = DEVICES[source]
    device_bin = tmp_path / "device" / "bin"
    device_bin.mkdir(parents=True)
    for name in (wrapper, "_pdw-upload-lib.sh"):
        shutil.copyfile(BIN / name, device_bin / name)
    root = tmp_path / "examplename" / "store"
    root.parent.mkdir()
    state = tmp_path / "state"
    env = _device_env(
        tmp_path / "home", url, **{setting: root},
        PDW_ANDROID_CALL_RECORDINGS_STATE_DIR=state, PDW_ANDROID_VOICEMAILS_STATE_DIR=state,
        PDW_GOOGLE_RECORDER_STATE_DIR=state, VOICE_MEMOS_ACCOUNT="owner@example.com",
        VOICE_MEMOS_WRITEBACK_ENABLED="0",
    )
    _provision_everything(warehouse)

    def run() -> int:
        """One run of the wrapper; its post becomes the device's row, as the app makes it."""
        posts.clear()
        # The recorder's wrapper posts a clean run at most every four minutes.
        (state / "logs" / "google-recorder-upload.heartbeat-posted").unlink(missing_ok=True)
        result = subprocess.run(["/bin/sh", str(device_bin / wrapper)], env=env, capture_output=True, text=True, timeout=60)
        [beat] = [body for path, body in posts if path == "/ingest/heartbeat"]
        assert (beat["pipeline"], beat["exit_code"]) == (source, result.returncode)
        _beat(warehouse, source, beat["device"], error=beat.get("error") or "", exit_code=beat["exit_code"])
        return result.returncode

    assert run() != 0
    status, detector, reason = _verdict(warehouse, source)
    assert (status, detector) == ("failing", "failing")
    assert "the last uploader run failed: the source was not found" in reason
    assert "examplename" not in reason
    assert _pipelines(warehouse)[source]["last_error"]

    create(root)
    assert run() == 0
    assert _verdict(warehouse, source) == ("ok", CALM[source], "")


def test_a_refused_argon_run_export_root_is_failing_until_it_can_be_read(warehouse, app, tmp_path):  # noqa: F811
    url, posts = app
    _provision_everything(warehouse)
    exports = tmp_path.resolve() / "examplename" / "antigravity-sessions"
    session = "intelligence-run-0a0a0a0a-1111-4222-8333-444444444444-5e55e55e-aaaa-4bbb-8ccc-dddddddddddd"
    logs = exports / session / ".system_generated" / "logs"
    logs.mkdir(parents=True)
    for folder in (logs, logs.parent, logs.parent.parent):
        folder.chmod(0o700)
    transcript = logs / "transcript_full.jsonl"
    transcript.write_text(json.dumps({"created_at": datetime.now(tz=UTC).isoformat()}) + "\n")
    transcript.chmod(0o600)
    env = _device_env(
        tmp_path / "home", url, AGENT_SESSIONS_ACCOUNT="owner@example.com", AGENT_SESSIONS_DEVICE="host-a",
        AGENT_SESSIONS_ARGON_RUN_EXPORTS_DIR=exports, PDW_INGEST_PROJECT_DIR=tmp_path,
    )

    def look(number: int) -> str:
        """One uploader window; what it observed becomes the source's row, as the app makes it."""
        posts.clear()
        subprocess.run(
            [env["PDW_BIN"], "ingest", "agent-sessions", "--state-file", str(tmp_path / "state.sqlite"),
             "--lock-file", str(tmp_path / "state.lock")],
            env=env, capture_output=True, text=True, timeout=60, check=True,
        )
        [seen] = [body for path, body in posts if path == "/ingest/source-observation" and body["pipeline"] == "argon"]
        observed_at = datetime.now(tz=UTC) + timedelta(microseconds=number)
        warehouse.record_source_upstream_observation(
            pipeline="argon", scope=seen["scope"], upstream_newest_id=seen["upstream_newest_id"], observed_at=observed_at,
            upstream_newest_at=datetime.fromisoformat(seen["upstream_newest_at"]) if seen["upstream_newest_at"] else None,
        )
        warehouse._command(
            "UPDATE @source_upstream_observations SET read_error = %s WHERE pipeline = 'argon'", (seen["read_error"],)
        )
        return seen["read_error"]

    # The uploader refuses a root others can enter, whoever runs it.
    exports.chmod(0o755)
    reason = look(1)
    assert "Argon run export root" in reason and "examplename" not in reason
    row = _pipelines(warehouse)["argon"]
    assert row["sla_detector_status"] == "failing"
    assert reason in row["sla_detector_reason"]

    exports.chmod(0o700)
    assert look(2) == ""
    assert _pipelines(warehouse)["argon"]["sla_detector_status"] == "ok"


# --- the views and the reported status --------------------------------------------


@pytest.mark.parametrize("source", SOURCES)
def test_a_failed_run_is_failing_whatever_was_seen_before_and_a_success_clears_only_it(warehouse, source):  # noqa: F811
    _provision_everything(warehouse)
    _beat(warehouse, source)
    assert _verdict(warehouse, source) == ("ok", CALM[source], "")

    # Nothing recorded yet: a refusal is not an empty device.
    _beat(warehouse, source, error=REFUSED)
    status, detector, reason = _verdict(warehouse, source)
    assert (status, detector) == ("failing", "failing")
    assert reason.startswith("phone-a: the last uploader run failed: access was refused")
    for private in ("examplename", "Private Folder", "20260520"):
        assert private not in reason

    # Nor does the last good inventory, all of it landed, outlive the refusal.
    _land(warehouse, source, ended_ago=timedelta(minutes=2))
    _beat(warehouse, source, error=REFUSED, newest_ago=timedelta(minutes=2, seconds=5))
    assert _verdict(warehouse, source)[:2] == ("failing", "failing")

    # Any failure, not only a refusal; and going to sleep after it does not lift it.
    for exit_code, words in ((124, "it ran past its time limit"), (3, "exit code 3")):
        _beat(warehouse, source, error="boom", exit_code=exit_code, ago=timedelta(hours=9))
        status, detector, reason = _verdict(warehouse, source)
        assert (status, detector) == ("failing", "failing") and words in reason and "boom" not in reason

    _beat(warehouse, source, newest_ago=timedelta(minutes=2, seconds=5))
    assert _verdict(warehouse, source) == ("ok", CALM[source], "")


@pytest.mark.parametrize("source", SOURCES)
def test_a_working_device_does_not_hide_a_failed_one(warehouse, source):  # noqa: F811
    _provision_everything(warehouse)
    for failed_ago, good_ago in ((timedelta(minutes=10), timedelta(0)), (timedelta(0), timedelta(minutes=10))):
        _beat(warehouse, source, "phone-a", ago=good_ago)
        _beat(warehouse, source, "phone-b", error=REFUSED, ago=failed_ago)
        status, detector, reason = _verdict(warehouse, source)
        assert (status, detector) == ("failing", "failing")
        assert "phone-b" in reason and "phone-a" not in reason
    _beat(warehouse, source, "phone-b")
    assert _verdict(warehouse, source) == ("ok", CALM[source], "")


@pytest.mark.parametrize("source", SOURCES)
def test_quiet_deferred_asleep_and_absent_devices_are_not_failures(warehouse, source):  # noqa: F811
    _provision_everything(warehouse)
    # No device has reported: nothing says a run failed.
    status, detector, _reason = _verdict(warehouse, source)
    assert status != "failing" and detector != "failing"
    # A recording seen a moment ago and left for a later run.
    _beat(warehouse, source, newest_ago=timedelta(minutes=1))
    assert _verdict(warehouse, source) == ("ok", CALM[source], "")
    # Asleep: the run is late, which is the pipeline's to say.
    _beat(warehouse, source, ago=timedelta(minutes=70))
    assert _verdict(warehouse, source) == ("late", CALM[source], "")


@pytest.mark.parametrize("source", SOURCES)
def test_a_success_does_not_hide_a_recording_that_is_missing_or_late(warehouse, source):  # noqa: F811
    _provision_everything(warehouse)
    if source in INVENTORY_VIEWS:
        # The device has a recording PDW does not.
        missing, words = dict(newest_ago=timedelta(minutes=20)), "has not landed"
    else:
        # PDW has a recording it has not transcribed.
        _land(warehouse, source, ended_ago=timedelta(hours=1))
        missing, words = {}, "1 recording(s) with no transcript"
    _beat(warehouse, source, error=REFUSED, **missing)
    reason = _verdict(warehouse, source)[2]
    assert "access was refused" in reason and words in reason
    _beat(warehouse, source, **missing)
    _status, detector, reason = _verdict(warehouse, source)
    assert detector == "failing"
    assert words in reason and "run failed" not in reason


@pytest.mark.parametrize("source", sorted(INVENTORY_VIEWS))
def test_the_device_view_names_each_device_on_its_own(warehouse, source):  # noqa: F811
    _provision_everything(warehouse)
    _beat(warehouse, source, "phone-a")
    _beat(warehouse, source, "phone-b", error=REFUSED)
    _beat(warehouse, source, "phone-c", ago=timedelta(hours=1), newest_ago=timedelta(hours=2))
    rows = {
        row["device"]: (row["status"], row["status_reason"])
        for row in warehouse._query_dicts(f"SELECT device, status, status_reason FROM @{INVENTORY_VIEWS[source]}")
    }
    assert rows["phone-a"] == ("ok", None)
    assert rows["phone-b"][0] == "failing" and "access was refused" in rows["phone-b"][1]
    assert rows["phone-c"][0] == "failing" and "no run for over 30 minutes" in rows["phone-c"][1]


def test_the_recording_sources_failures_move_no_other_source(warehouse):  # noqa: F811
    _provision_everything(warehouse)
    others = ("browser_history", "claude_code", "mac_screenshots")
    for pipeline in (*SOURCES, *others):
        _beat(warehouse, pipeline)
    landing = "SELECT source, status, status_reason FROM @marts_ops_voice_memo_landing_health ORDER BY source"
    _pipelines(warehouse)  # the collector's own row exists from its second run on
    before = _pipelines(warehouse)
    for pipeline in (*SOURCES, "alice_voice_recordings"):
        _beat(warehouse, pipeline, error=REFUSED)
    after = _pipelines(warehouse)
    changed = {name for name in before if before[name] != after[name]}
    assert changed == {*SOURCES}
    # The landing view judges the three sources it has a speed target for, and no other.
    assert {row["source"] for row in warehouse._query_dicts(landing) if row["status"] == "failing"} == {
        CALLS, RECORDER, MEMOS,
    }
