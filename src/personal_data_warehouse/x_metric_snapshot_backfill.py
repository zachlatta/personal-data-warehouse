"""Backfill base_x.post_metric_snapshots from the X batches already in the Drive library.

base_x.posts upserts each read's counts, so until the snapshot table existed
every earlier count was overwritten. Every batch the uploader ever sent is
still in the Drive library (``x/library/batches/...``), and each carries the
counts as they were at its ``exported_at``. This replays those batches, oldest
first, through the same row mapping and the same insert the live ingest uses
(``batch_post_metric_snapshot_rows`` + ``insert_x_post_metric_snapshots``), and
writes nothing else: base_x.posts and every other table are untouched, and no
batch is moved.

    # Dry run (the default): read every library batch, write nothing, and say
    # what an empty table would receive.
    /app/.venv/bin/python -m personal_data_warehouse.x_metric_snapshot_backfill

    # Write the snapshots.
    /app/.venv/bin/python -m personal_data_warehouse.x_metric_snapshot_backfill --apply

It is idempotent: the insert never overwrites a (account, post_id,
observed_at) row and skips a read whose counts equal the post's previous
snapshot, so a second ``--apply`` writes 0. ``--apply`` holds the X Drive
ingest's lock while it runs so a live batch cannot interleave with the replay.
"""

from __future__ import annotations

import argparse
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime
import logging
import sys
import time
from typing import Any

from personal_data_warehouse.browser_history_drive_ingest import batch_records, nested_mapping
from personal_data_warehouse.schema import X_POST_METRIC_COUNT_COLUMNS
from personal_data_warehouse.x_drive_ingest import batch_post_metric_snapshot_rows

logger = logging.getLogger(__name__)

#: How long ``--apply`` waits for a live X ingest run to release the lock.
LOCK_WAIT_SECONDS = 900


@dataclass(frozen=True)
class XMetricSnapshotBackfillSummary:
    applied: bool
    batches_seen: int
    post_records: int
    own_post_reads: int
    distinct_own_posts: int
    #: Own-post readings that came only from an embedded copy (a quote's
    #: quoted_status_result, a notification's tweet).
    embedded_only_reads: int
    #: Rows an empty table would receive (dry run) or rows written (--apply).
    snapshots: int
    first_observed_at: datetime | None
    last_observed_at: datetime | None
    seconds: float


class XMetricSnapshotBackfill:
    def __init__(
        self,
        *,
        warehouse,
        batch_source: Callable[[], Iterable[Mapping[str, Any]]],
        apply: bool,
        max_batches: int = 0,
    ) -> None:
        self._warehouse = warehouse
        self._batch_source = batch_source
        self._apply = apply
        self._max_batches = max_batches

    def run(self) -> XMetricSnapshotBackfillSummary:
        started = time.monotonic()
        if self._apply:
            self._warehouse.ensure_x_tables()
        batches = post_records = own_reads = embedded_only = snapshots = 0
        posts_seen: set[tuple[str, str]] = set()
        # Dry run: the last counts per post, to count what the insert would keep.
        last_counts: dict[tuple[str, str], tuple[int, ...]] = {}
        first_at: datetime | None = None
        last_at: datetime | None = None
        for batch in self._batch_source():
            if self._max_batches and batches >= self._max_batches:
                break
            batches += 1
            envelopes = list(batch_records(batch))
            post_records += sum(1 for e in envelopes if str(e.get("record_type", "")) == "post")
            # The live ingest's own extraction: top-level own posts plus his
            # posts embedded in quotes and notifications.
            rows = batch_post_metric_snapshot_rows(envelopes)
            own_reads += len(rows)
            top_level_ids = {
                str(nested_mapping(e, "record").get("post_id", ""))
                for e in envelopes
                if str(e.get("record_type", "")) == "post"
            }
            embedded_only += sum(1 for r in rows if r["post_id"] not in top_level_ids)
            for row in rows:
                posts_seen.add((row["account"], row["post_id"]))
                observed = row["observed_at"]
                first_at = observed if first_at is None or observed < first_at else first_at
                last_at = observed if last_at is None or observed > last_at else last_at
            if self._apply:
                snapshots += self._warehouse.insert_x_post_metric_snapshots(rows)
            else:
                for row in sorted(rows, key=lambda r: r["observed_at"]):
                    key = (row["account"], row["post_id"])
                    counts = tuple(int(row[c]) for c in X_POST_METRIC_COUNT_COLUMNS)
                    if last_counts.get(key) != counts:
                        last_counts[key] = counts
                        snapshots += 1
            if batches % 50 == 0:
                logger.info("replayed %s X batches, %s snapshots so far", batches, snapshots)
        return XMetricSnapshotBackfillSummary(
            applied=self._apply,
            batches_seen=batches,
            post_records=post_records,
            own_post_reads=own_reads,
            embedded_only_reads=embedded_only,
            distinct_own_posts=len(posts_seen),
            snapshots=snapshots,
            first_observed_at=first_at,
            last_observed_at=last_at,
            seconds=round(time.monotonic() - started, 1),
        )


def format_summary(summary: XMetricSnapshotBackfillSummary) -> str:
    verb = "written" if summary.applied else "an empty table would receive"
    return "\n".join(
        [
            f"library batches replayed: {summary.batches_seen}",
            f"post records read: {summary.post_records}",
            f"own-post reads: {summary.own_post_reads} across {summary.distinct_own_posts} posts "
            f"({summary.embedded_only_reads} only embedded in a quote or notification)",
            f"snapshots {verb}: {summary.snapshots}",
            f"observed_at range: {summary.first_observed_at} .. {summary.last_observed_at}",
            f"seconds: {summary.seconds}",
            "" if summary.applied else "dry run; pass --apply to write",
        ]
    ).rstrip()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--apply", action="store_true", help="write the snapshots (default: dry run)")
    parser.add_argument("--max-batches", type=int, default=0, help="stop after this many batches (0 = all)")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    from personal_data_warehouse.config import load_settings
    from personal_data_warehouse.defs.x_drive_ingest import X_DRIVE_INGEST_POSTGRES_LOCK_ID
    from personal_data_warehouse.sync_locks import exclusive_sync_lock
    from personal_data_warehouse.warehouse import warehouse_from_settings
    from personal_data_warehouse.x_drive_ingest import iter_batch_payloads, x_object_store

    settings = load_settings(require_gmail=False, require_x=True)
    if settings.x is None:
        print("X sync is not configured", file=sys.stderr)
        return 2
    object_store = x_object_store(settings)

    def backfill(warehouse) -> XMetricSnapshotBackfillSummary:
        return XMetricSnapshotBackfill(
            warehouse=warehouse,
            batch_source=lambda: iter_batch_payloads(object_store=object_store, stage="library"),
            apply=args.apply,
            max_batches=args.max_batches,
        ).run()

    if not args.apply:
        print(format_summary(backfill(warehouse=None)))
        return 0
    with exclusive_sync_lock(
        name="x_drive_ingest",
        postgres_lock_id=X_DRIVE_INGEST_POSTGRES_LOCK_ID,
        wait_seconds=LOCK_WAIT_SECONDS,
    ) as acquired:
        if not acquired:
            print("the X Drive ingest is still running; try again", file=sys.stderr)
            return 1
        print(format_summary(backfill(warehouse_from_settings(settings))))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
