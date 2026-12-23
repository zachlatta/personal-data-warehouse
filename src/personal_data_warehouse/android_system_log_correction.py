"""Correct the stored alert and adjusted rows the phone's old reader misread.

Until 2026-12 the system-log tail counted a line's values from the right. From
2026-11-20T07:11Z every ``alert`` row in ``base_android_notifications.events``
therefore has its values two names over and ``,<buzz>,<beep>`` on the end of its
key, and an ``adjusted`` row whose new value holds a comma has part of it in the
key. This reads each row's own ``log_line`` again, with the rules the ingest uses
(android_system_log.py), and writes the fields, the key and the columns made from
the key. ``log_line``, the event's id and every time stay as they are.

Nothing runs this by itself. In the Dagster container:

    # Count what would change; write nothing (the default).
    /app/.venv/bin/python -m personal_data_warehouse.android_system_log_correction

    # Correct, in batches.
    /app/.venv/bin/python -m personal_data_warehouse.android_system_log_correction --apply

    # Put the old values back (count first, then write).
    /app/.venv/bin/python -m personal_data_warehouse.android_system_log_correction --restore
    /app/.venv/bin/python -m personal_data_warehouse.android_system_log_correction --restore --apply

A corrected row keeps what it replaced in ``raw_json.before_correction``, written
by the same UPDATE, so a restore needs no file and works after any deploy. Each
batch is one transaction; a run that stops part way is finished by running it
again, and a second run changes only rows still misread. A row the ingest rewrote
while its batch was being read is skipped: the ingest wrote it right.

``synced_at`` does not move, so the timeline does not read these rows again.
"""

from __future__ import annotations

import argparse
from collections import Counter
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
import json
import logging
import time
from typing import Any

from psycopg2.extras import execute_values

from personal_data_warehouse.android_notifications_drive_ingest import record_to_event_row
from personal_data_warehouse.android_system_log import READ_FIELDS, reread_system_log_record

logger = logging.getLogger(__name__)

#: The raw_json field that holds what a correction replaced.
BEFORE = "before_correction"
DEFAULT_BATCH_SIZE = 1000
#: The columns made from the notification key.
KEY_COLUMNS = ("notification_key", "package_name", "notification_id", "notification_tag", "user_id")
_COLUMN_TYPES = {"notification_id": "bigint"}


@dataclass
class CorrectionSummary:
    applied: bool
    scanned: int = 0
    #: Rows changed, or that a dry run would change.
    changed: int = 0
    #: Rows the ingest rewrote between the read and the write.
    skipped: int = 0
    batches: int = 0
    changed_by_type: Counter[str] = field(default_factory=Counter)
    unknown_shapes: int = 0
    first_event_at: datetime | None = None
    last_event_at: datetime | None = None
    seconds: float = 0.0


@dataclass(frozen=True)
class _Change:
    row: Mapping[str, Any]
    columns: Mapping[str, Any]
    drop: Sequence[str]
    put: Mapping[str, Any]


def _plan(rows: Sequence[Mapping[str, Any]]) -> list[_Change]:
    """What the line says against what the row holds, for the rows that differ."""
    changes = []
    for row in rows:
        raw = row["raw_json"]
        read = reread_system_log_record(raw)
        fresh = record_to_event_row({"record": read})
        columns = {name: fresh[name] for name in KEY_COLUMNS}
        if read == raw and all(columns[name] == row[name] for name in KEY_COLUMNS):
            continue
        names = READ_FIELDS[str(raw["log_tag"])]
        old = {name: raw[name] for name in names if name in raw and (name not in read or read[name] != raw[name])}
        new = {name: read[name] for name in names if name in read and (name not in raw or read[name] != raw[name])}
        before = {
            "columns": {name: row[name] for name in KEY_COLUMNS if row[name] != columns[name]},
            "fields": old,
            "added": sorted(name for name in new if name not in raw),
        }
        changes.append(_Change(row, columns, sorted(old), {**new, BEFORE: before}))
    return changes


def _plan_restore(rows: Sequence[Mapping[str, Any]]) -> list[_Change]:
    changes = []
    for row in rows:
        before = row["raw_json"][BEFORE]
        columns = {name: before["columns"].get(name, row[name]) for name in KEY_COLUMNS}
        changes.append(_Change(row, columns, [BEFORE, *before["added"]], before["fields"]))
    return changes


def correct(warehouse, *, apply: bool, batch_size: int = DEFAULT_BATCH_SIZE) -> CorrectionSummary:
    """Correct every misread row that has not been corrected yet."""
    return _run(warehouse, _plan, f"NOT raw_json ? '{BEFORE}'", apply=apply, batch_size=batch_size)


def restore(warehouse, *, apply: bool, batch_size: int = DEFAULT_BATCH_SIZE) -> CorrectionSummary:
    """Put back exactly what ``correct`` replaced."""
    return _run(warehouse, _plan_restore, f"raw_json ? '{BEFORE}'", apply=apply, batch_size=batch_size)


def _run(
    warehouse,
    plan: Callable[[Sequence[Mapping[str, Any]]], list[_Change]],
    which: str,
    *,
    apply: bool,
    batch_size: int,
) -> CorrectionSummary:
    if batch_size < 1:
        raise ValueError("batch size must be 1 or more")
    started = time.monotonic()
    summary = CorrectionSummary(applied=apply)
    # The whole primary key pages, so no two rows can share a page boundary.
    after = (datetime.fromtimestamp(0, tz=UTC), "", "", "")
    while True:
        rows = warehouse._query_dicts(
            f"""
            SELECT account, device, event_id, event_type, event_at, raw_json, {", ".join(KEY_COLUMNS)}
            FROM @android_notification_events
            WHERE event_source = 'system_log' AND event_type IN ('alert', 'adjusted')
              AND event_at >= %s AND (event_at, account, device, event_id) > (%s, %s, %s, %s) AND {which}
            ORDER BY event_at, account, device, event_id
            LIMIT %s
            """,
            (after[0], *after, batch_size),
        )
        if not rows:
            break
        last = rows[-1]
        after = (last["event_at"], last["account"], last["device"], last["event_id"])
        changes = plan(rows)
        written = _write(warehouse, changes) if apply and changes else {_key(change.row) for change in changes}
        summary.scanned += len(rows)
        summary.batches += 1
        summary.skipped += len(changes) - len(written)
        for change in changes:
            if _key(change.row) not in written:
                continue
            summary.changed += 1
            summary.changed_by_type[change.row["event_type"]] += 1
            summary.unknown_shapes += change.put.get("unknown_shape") is True
            summary.first_event_at = summary.first_event_at or change.row["event_at"]
            summary.last_event_at = change.row["event_at"]
        logger.info("batch %s: %s rows read, %s %s so far", summary.batches, summary.scanned, summary.changed,
                    "changed" if apply else "to change")
    summary.seconds = round(time.monotonic() - started, 1)
    return summary


def _key(row: Mapping[str, Any]) -> tuple[str, str, str]:
    return (row["account"], row["device"], row["event_id"])


def _write(warehouse, changes: Sequence[_Change]) -> set[tuple[str, str, str]]:
    """One batch in one statement; returns the keys of the rows it wrote.

    ``raw_json`` is compared whole, so a row the ingest has rewritten since it was
    read is left alone. It is patched in place, never sent back, so what the
    correction does not name cannot change.
    """
    sets = ", ".join(f"{name} = v.{name}" for name in KEY_COLUMNS)
    sql = warehouse._expand_relations(
        f"""
        UPDATE @android_notification_events AS t
        SET {sets}, raw_json = (t.raw_json - v.drop_fields) || v.put_fields
        FROM (VALUES %s) AS v (account, device, event_id, seen, {", ".join(KEY_COLUMNS)}, drop_fields, put_fields)
        WHERE t.account = v.account AND t.device = v.device AND t.event_id = v.event_id AND t.raw_json = v.seen
        RETURNING t.account, t.device, t.event_id
        """
    )
    template = (
        "(%s, %s, %s, %s::jsonb, "
        + ", ".join(f"%s::{_COLUMN_TYPES.get(name, 'text')}" for name in KEY_COLUMNS)
        + ", %s::text[], %s::jsonb)"
    )
    values = [
        (
            *_key(change.row),
            json.dumps(change.row["raw_json"]),
            *(change.columns[name] for name in KEY_COLUMNS),
            list(change.drop),
            json.dumps(change.put),
        )
        for change in changes
    ]
    with warehouse._connection.cursor() as cursor:
        # One page, so one statement and one transaction (autocommit).
        return set(execute_values(cursor, sql, values, template=template, page_size=len(values), fetch=True))


def format_summary(summary: CorrectionSummary, *, what: str) -> str:
    verb = "changed" if summary.applied else "would change"
    by_type = ", ".join(f"{name} {count}" for name, count in sorted(summary.changed_by_type.items()))
    return "\n".join(
        [
            f"{what}: {verb} {summary.changed} of {summary.scanned} rows read ({by_type or 'none'})",
            f"event_at of those: {summary.first_event_at} .. {summary.last_event_at}",
            f"lines of an unknown shape among them: {summary.unknown_shapes}",
            f"skipped, rewritten by the ingest meanwhile: {summary.skipped}",
            f"batches: {summary.batches}, seconds: {summary.seconds}",
            "" if summary.applied else "dry run; pass --apply to write",
        ]
    ).rstrip()


def main(argv: list[str] | None = None, *, warehouse=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--apply", action="store_true", help="write (default: count only)")
    parser.add_argument("--restore", action="store_true", help="put back the values a correction replaced")
    parser.add_argument("--batch-size", type=int, default=DEFAULT_BATCH_SIZE, help="rows per transaction")
    args = parser.parse_args(argv)
    if args.batch_size < 1:
        parser.error("--batch-size must be 1 or more")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    if warehouse is None:
        from personal_data_warehouse.config import load_settings
        from personal_data_warehouse.warehouse import warehouse_from_settings

        warehouse = warehouse_from_settings(load_settings(require_gmail=False))
    run, what = (restore, "restore") if args.restore else (correct, "correction")
    print(format_summary(run(warehouse, apply=args.apply, batch_size=args.batch_size), what=what))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
