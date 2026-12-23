"""The ingest's reading of Android's alert and adjusted lines, and the one-off
correction of the rows the phone's version 1 reader misread."""

from __future__ import annotations

from datetime import UTC, datetime
import json
import os
from pathlib import Path
import re

import pytest

from personal_data_warehouse import android_system_log_correction as correction
from personal_data_warehouse.android_notifications_drive_ingest import (
    AndroidNotificationsDriveIngestRunner,
    record_to_event_row,
)
from personal_data_warehouse.android_system_log import reread_system_log_record
from personal_data_warehouse.timeline import TIMELINE_ADAPTERS
from tests.conftest import cleanup_test_warehouse, open_test_warehouse

CASES = json.loads((Path(__file__).parent / "fixtures" / "android_system_log_lines.json").read_text())
GO_READER = Path(__file__).parents[1] / "app/internal/uploaders/androidnotifications/systemlog.go"
IDENTITY = {
    "event_id", "event_type", "event_source", "event_at_ms", "listener_version", "log_tag", "log_line",
    "unknown_shape",
}
#: 2026-11-20T07:11:16Z, when the seven-value alert first appeared.
FIRST_AT_MS = 1795158676341


class Logger:
    def __init__(self) -> None:
        self.warnings: list[str] = []

    def info(self, *_args, **_kwargs) -> None:
        pass

    def warning(self, message, *args) -> None:
        self.warnings.append(message % args)


@pytest.fixture
def warehouse():
    wh = open_test_warehouse(os.environ["POSTGRES_DATABASE_URL"])
    try:
        wh.ensure_android_notifications_tables()
        yield wh
    finally:
        cleanup_test_warehouse(wh)


def version_1_record(line: str, event_id: str, at_ms: int = FIRST_AT_MS) -> dict[str, object]:
    """What the version 1 reader sent: fields counted from the right, numbers as
    the uploader's floats."""
    tag, payload = re.search(r" I ([a-z_]+): (.*)$", line).groups()
    names = {
        "notification_alert": ("buzz", "beep", "blink", "politeness", "mute_reason"),
        "notification_adjusted": ("adjustment_type", "new_value"),
    }[tag]
    parts = payload.removeprefix("[").removesuffix("]").split(",")
    key = ",".join(parts[: -len(names)])
    record: dict[str, object] = {
        "event_id": event_id,
        "event_type": tag.removeprefix("notification_"),
        "event_source": "system_log",
        "event_at_ms": float(at_ms),
        "listener_version": 1.0,
        "log_tag": tag,
        "log_line": line.strip(),
        "notification_key": key,
    }
    pieces = key.split("|")
    if len(pieces) >= 5:
        record |= {"user_id": float(pieces[0]), "package_name": pieces[1], "notification_id": float(pieces[2])}
        if (shown := "|".join(pieces[3:-1])) != "null":
            record["tag"] = shown
    for name, value in zip(names, parts[-len(names) :], strict=True):
        record[name] = float(value) if re.fullmatch(r"-?\d+", value) and tag == "notification_alert" else value
    return record


def envelope(record, exported_at: str = "2026-11-20T08:00:00+00:00") -> dict[str, object]:
    return {
        "account": "owner@example.test", "device": "testphone", "exported_at": exported_at,
        "record_type": "notification_event", "record": record,
    }


def ingest(warehouse, *envelopes, logger=None):
    return AndroidNotificationsDriveIngestRunner(
        warehouse=warehouse, batch_source=lambda: [{"records": list(envelopes)}], logger=logger or Logger()
    ).sync()


def store_as_misread(warehouse, records) -> None:
    """Rows as the ingest wrote them before it read the line itself."""
    rows = []
    for record in records:
        row = record_to_event_row(envelope({**record, "event_source": "listener"}))
        rows.append({**row, "event_source": "system_log", "raw_json": record})
    warehouse.insert_android_notification_events(rows)


def table(warehouse) -> dict[str, dict[str, object]]:
    rows = warehouse._query_dicts("SELECT t.*, t.raw_json::text AS raw_text FROM @android_notification_events t")
    return {row["event_id"]: row for row in rows}


def line(name: str) -> str:
    return next(case["line"] for case in CASES if case["name"] == name)


VIBRATION = line("alert with seven values, a vibration")
MUTED = line("alert with seven values, muted")
FIVE = line("alert with five values")
REPLIES = line("adjusted with a list value")
ONE_VALUE = line("adjusted with one value")
SIX = line("alert with six values")


@pytest.mark.parametrize("case", CASES, ids=lambda case: case["name"])
def test_each_line_is_read_as_the_phones_reader_reads_it(case) -> None:
    record = reread_system_log_record(version_1_record(case["line"], "e"))
    assert {key: value for key, value in record.items() if key not in IDENTITY} == case["fields"]
    assert record.get("unknown_shape", False) is case["unknown_shape"]
    assert record["log_line"] == case["line"].strip()
    # Reading again changes nothing.
    assert reread_system_log_record(record) == record


def test_the_two_readers_have_one_key_grammar_and_the_same_field_names() -> None:
    from personal_data_warehouse import android_system_log

    go = GO_READER.read_text()
    assert f"const notificationKey = `{android_system_log.NOTIFICATION_KEY}`" in go
    for shape in android_system_log.SHAPES["notification_alert"]:
        assert "numbers(" + ", ".join(f'"{name}"' for name, _ in shape) + ")" in go


def test_only_alert_and_adjusted_system_log_records_are_read_again() -> None:
    listener = {"event_id": "l", "event_type": "posted", "notification_key": "k", "title": "Hello"}
    assert reread_system_log_record(listener) is listener
    clicked = {"event_id": "c", "event_source": "system_log", "log_tag": "notification_clicked", "log_line": "x"}
    assert reread_system_log_record(clicked) is clicked


def test_a_batch_from_the_old_reader_lands_right_and_a_replay_keeps_it_right(warehouse) -> None:
    old_batch = envelope(version_1_record(VIBRATION, "syslog-1"))
    ingest(warehouse, old_batch)
    for exported_at in ("2026-11-20T08:00:00+00:00", "2026-12-24T08:00:00+00:00"):
        ingest(warehouse, {**old_batch, "exported_at": exported_at})
        row = table(warehouse)["syslog-1"]
        assert row["notification_key"] == "0|com.example.chat|7|null|10123"
        assert (row["raw_json"]["buzz"], row["raw_json"]["mute_reason"]) == (1, 0)
        assert row["raw_json"]["priority_light_reason"] == 201
        # Written as the uploader writes numbers, so ->> reads one way.
        assert '"buzz": 1.0' in row["raw_text"]


def test_an_unknown_shape_keeps_its_line_and_turns_the_pipeline_red_until_a_day_after(warehouse) -> None:
    now_ms = int(datetime.now(tz=UTC).timestamp() * 1000)

    def heartbeat():
        return warehouse._query(
            "SELECT status, error FROM @uploader_heartbeats WHERE pipeline = 'android_notifications'"
        )

    ingest(warehouse, envelope(version_1_record(MUTED, "known", now_ms)))
    assert heartbeat() == [("ok", "")]
    logger = Logger()
    summary = ingest(warehouse, envelope(version_1_record(SIX, "odd", now_ms)), logger=logger)
    assert summary.unknown_shapes == 1
    assert "notification_alert" in logger.warnings[0]
    row = table(warehouse)["odd"]
    assert row["notification_key"] == "" and "buzz" not in row["raw_json"]
    assert row["raw_json"]["log_line"] == SIX.strip()
    # A later good batch does not hide it.
    ingest(warehouse, envelope(version_1_record(MUTED, "known-2", now_ms)))
    [(status, error)] = heartbeat()
    assert status == "error" and "notification_alert" in error
    warehouse._command(
        "UPDATE @android_notification_events SET event_at = event_at - interval '2 days' WHERE event_id = 'odd'"
    )
    ingest(warehouse, envelope(version_1_record(MUTED, "known-3", now_ms)))
    assert heartbeat() == [("ok", "")]


def misread_corpus() -> list[dict[str, object]]:
    lines = [VIBRATION, MUTED, FIVE, REPLIES, ONE_VALUE, SIX] + [
        case["line"] for case in CASES if "longer key" in case["name"] or "commas" in case["name"]
    ]
    return [version_1_record(text, f"syslog-{n:02d}", FIRST_AT_MS + n) for n, text in enumerate(lines)]


def test_a_dry_run_counts_and_writes_nothing(warehouse) -> None:
    store_as_misread(warehouse, misread_corpus())
    before = table(warehouse)
    summary = correction.correct(warehouse, apply=False, batch_size=3)
    assert summary.changed > 0 and summary.changed == sum(summary.changed_by_type.values())
    assert table(warehouse) == before


@pytest.mark.parametrize("batch_size", [1, 3, 1000])
def test_the_correction_matches_a_fresh_ingest_and_restore_puts_every_old_value_back(warehouse, batch_size) -> None:
    records = misread_corpus()
    store_as_misread(warehouse, records)
    before = table(warehouse)
    planned = correction.correct(warehouse, apply=False, batch_size=batch_size)
    done = correction.correct(warehouse, apply=True, batch_size=batch_size)
    after = table(warehouse)

    assert done.scanned == len(records) and done.changed == planned.changed
    changed = {event_id for event_id in before if after[event_id] != before[event_id]}
    assert len(changed) == done.changed
    # The five-value alert and the one-value adjustment were right already.
    assert {"syslog-02", "syslog-04"}.isdisjoint(changed)
    derived = ("notification_key", "package_name", "notification_id", "notification_tag", "user_id")
    for record in records:
        event_id = record["event_id"]
        fresh = record_to_event_row(envelope(record))
        row = after[event_id]
        raw = {k: v for k, v in row["raw_json"].items() if k != correction.BEFORE}
        assert raw == fresh["raw_json"]
        assert {column: row[column] for column in derived} == {column: fresh[column] for column in derived}
        # Nothing else moves: not the line, the id, the times, or synced_at,
        # which is what the timeline re-reads rows by.
        untouched = set(row) - {*derived, "raw_json", "raw_text"}
        assert {c: row[c] for c in untouched} == {c: before[event_id][c] for c in untouched}
        assert row["raw_json"]["log_line"] == record["log_line"]

    # Twice is once.
    again = correction.correct(warehouse, apply=True, batch_size=batch_size)
    assert again.changed == 0 and table(warehouse) == after

    assert correction.restore(warehouse, apply=False, batch_size=batch_size).changed == done.changed
    assert table(warehouse) == after
    assert correction.restore(warehouse, apply=True, batch_size=batch_size).changed == done.changed
    # Every column of every row, and raw_json to the character.
    assert table(warehouse) == before
    assert correction.restore(warehouse, apply=True, batch_size=batch_size).changed == 0
    # And forward again.
    assert correction.correct(warehouse, apply=True, batch_size=batch_size).changed == done.changed
    assert table(warehouse) == after


def test_a_second_run_changes_only_the_misread_rows_written_since(warehouse) -> None:
    store_as_misread(warehouse, misread_corpus())
    correction.correct(warehouse, apply=True)
    settled = table(warehouse)
    # Between the runs: two rows misread, one already right from the new reader.
    store_as_misread(
        warehouse,
        [version_1_record(VIBRATION, "late-1", FIRST_AT_MS + 5000), version_1_record(REPLIES, "late-2", FIRST_AT_MS + 6000)],
    )
    ingest(warehouse, envelope(version_1_record(MUTED, "late-right", FIRST_AT_MS + 7000)))
    between = table(warehouse)
    summary = correction.correct(warehouse, apply=True)
    after = table(warehouse)
    assert summary.changed == 2 and summary.changed_by_type == {"alert": 1, "adjusted": 1}
    assert {event_id for event_id in after if after[event_id] != between[event_id]} == {"late-1", "late-2"}
    assert {event_id: after[event_id] for event_id in settled} == settled


def test_a_row_rewritten_while_a_batch_is_open_is_left_as_the_ingest_wrote_it(warehouse, monkeypatch) -> None:
    store_as_misread(warehouse, [version_1_record(VIBRATION, "syslog-1"), version_1_record(MUTED, "syslog-2", FIRST_AT_MS + 1)])
    plan = correction._plan

    def plan_then_replay(rows):
        planned = plan(rows)
        ingest(warehouse, envelope(version_1_record(VIBRATION, "syslog-1"), "2026-12-24T08:00:00+00:00"))
        return planned

    monkeypatch.setattr(correction, "_plan", plan_then_replay)
    summary = correction.correct(warehouse, apply=True)
    assert (summary.changed, summary.skipped) == (1, 1)
    rows = table(warehouse)
    assert correction.BEFORE not in rows["syslog-1"]["raw_json"] and rows["syslog-1"]["raw_json"]["buzz"] == 1
    assert correction.BEFORE in rows["syslog-2"]["raw_json"]


def test_the_command_only_writes_with_apply(warehouse, capsys) -> None:
    store_as_misread(warehouse, [version_1_record(VIBRATION, "syslog-1")])
    before = table(warehouse)
    assert correction.main([], warehouse=warehouse) == 0
    assert "would change 1" in capsys.readouterr().out and table(warehouse) == before
    assert correction.main(["--apply"], warehouse=warehouse) == 0
    assert "changed 1" in capsys.readouterr().out and table(warehouse) != before
    assert correction.main(["--restore"], warehouse=warehouse) == 0
    assert table(warehouse) != before
    assert correction.main(["--restore", "--apply"], warehouse=warehouse) == 0
    assert table(warehouse) == before


def test_no_timeline_adapter_carries_the_corrected_rows() -> None:
    """The correction leaves synced_at alone, so the incremental sync never sees
    it; nor would it matter, since no adapter takes these two event types."""
    adapters = [a for a in TIMELINE_ADAPTERS if a.source_table == "android_notification_events"]
    assert len(adapters) == 3
    for adapter in adapters:
        assert "'alert'" not in adapter.incremental_sql and "'adjusted'" not in adapter.incremental_sql
        assert "t.synced_at" in adapter.incremental_sql


def test_nothing_starts_the_correction_by_itself() -> None:
    package = Path(correction.__file__).parent
    users = [
        path.name for path in package.rglob("*.py")
        if "android_system_log_correction" in path.read_text() and path.name != "android_system_log_correction.py"
    ]
    assert users == []
