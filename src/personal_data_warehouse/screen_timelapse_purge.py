"""Execute `screen_timelapse.purge_moment`: delete one captured screen moment.

The proposal half is Go (app/internal/mutations/screen_timelapse_purge.go);
this is the cloud worker's half. A purge runs in two phases, and the order is
the point:

1. **Rows, in one transaction.** The moment's screenshots (one display or all),
   its accessibility tree (one per moment, so it goes whichever display is
   named), the agent readings of those frames, what the agent runs that read
   the moment kept (output, event stream, tool calls), the moment's search
   chunks, and
   the moment's `screen_capture` timeline event: deleted when display 1 goes,
   otherwise rewritten from the remaining displays by the adapter's own query.
   The same transaction writes
   the storage ids it removed into the mutation's own `result_json`, so the
   object list survives a crash or a failed Drive call.
2. **Objects, after the commit.** Each stored file is deleted through the
   object store and read back until Drive answers not-found. A failure leaves
   the mutation `failed_retryable` with phase `rows_deleted`; the next claim
   skips straight to the objects. Deleting a Drive file that is already gone is
   a no-op, so a retry is always safe, and no row ever points at a deleted file.

Nothing that is deleted comes back by itself:

- The timeline sync is held off by its own advisory lock while the rows go, so
  no run holding a snapshot from before the purge can write the event back.
- The enrichment pass writes a reading, a run's output or a preview only while
  its screenshot row still exists (`insert_screen_timelapse_descriptions`,
  `insert_screen_timelapse_agent_run`).
- The uploader re-sends a file only when its size or mtime changed; that is how
  a redacted copy comes back in, as a new row.

A moment whose rows went before purges cleared agent runs still has the run's
output: the same operation on the same moment clears that alone.

Local files on the device and pgBackRest backups on slowking are not touched;
the result says so. No content (screen text, tree text, readings) is recorded.
"""

from __future__ import annotations

import argparse
from collections.abc import Callable, Mapping
from contextlib import AbstractContextManager
from dataclasses import dataclass
from datetime import datetime, timedelta
import json
import os
import sys
from typing import Any

from personal_data_warehouse.objectstore import ObjectNotFoundError
from personal_data_warehouse.postgres import PostgresWarehouse, _jsonb_param
from personal_data_warehouse.screen_timelapse_enrichment import (
    SCREEN_DESCRIPTION_TASK_TYPE,
    moment_subject_prefix,
)
from personal_data_warehouse.sync_locks import exclusive_sync_lock
from personal_data_warehouse.timeline import TIMELINE_ADAPTERS


SCREEN_TIMELAPSE_PROVIDER = "screen_timelapse"
SCREEN_TIMELAPSE_PURGE_MOMENT_OPERATION = "screen_timelapse.purge_moment"

# The timeline sync's own lock (defs/timeline_sync.py).
TIMELINE_SYNC_LOCK_NAME = "timeline_sync"
# A sync run takes up to its 240s budget every five minutes; waiting a little
# catches the gap often, and a miss is a retry on the next worker tick.
TIMELINE_SYNC_LOCK_WAIT_SECONDS = 30.0

PHASE_ROWS_DELETED = "rows_deleted"
PHASE_COMPLETE = "complete"
NOT_TOUCHED = (
    "local source files on the device",
    "pgBackRest backups on slowking",
)
STAYS_READABLE = (
    "pgBackRest backups on slowking (and historical WAL)",
    "local source files on the device",
    "separate source records such as incoming text messages and phone notifications",
)

_SCREEN_CAPTURE_ADAPTER = next(adapter for adapter in TIMELINE_ADAPTERS if adapter.name == "screen_capture")
_ENRICHMENT_RUN_ADAPTER = next(adapter for adapter in TIMELINE_ADAPTERS if adapter.name == "enrichment_run")


@dataclass(frozen=True)
class ScreenTimelapsePurgeResult:
    status: str
    result_json: dict[str, Any]
    error: str = ""


def _timeline_sync_lock() -> AbstractContextManager[bool]:
    # Imported here: the defs module pulls in Dagster definitions.
    from personal_data_warehouse.defs.timeline_sync import TIMELINE_SYNC_POSTGRES_LOCK_ID

    return exclusive_sync_lock(
        name=TIMELINE_SYNC_LOCK_NAME,
        postgres_lock_id=TIMELINE_SYNC_POSTGRES_LOCK_ID,
        wait_seconds=TIMELINE_SYNC_LOCK_WAIT_SECONDS,
    )


class ScreenTimelapsePurgeExecutor:
    def __init__(
        self,
        *,
        warehouse,
        object_store_factory: Callable[[], Any],
        timeline_lock: Callable[[], AbstractContextManager[bool]] = _timeline_sync_lock,
    ) -> None:
        self._warehouse = warehouse
        self._object_store_factory = object_store_factory
        self._timeline_lock = timeline_lock
        self._object_store = None

    def execute(self, mutation: Mapping[str, Any]) -> ScreenTimelapsePurgeResult:
        if (
            mutation.get("provider") != SCREEN_TIMELAPSE_PROVIDER
            or mutation.get("operation") != SCREEN_TIMELAPSE_PURGE_MOMENT_OPERATION
        ):
            return ScreenTimelapsePurgeResult(
                status="failed_terminal",
                result_json={},
                error=f"unsupported screen timelapse mutation {mutation.get('operation')!r}",
            )
        prior = dict(mutation.get("result_json") or {})
        if prior.get("phase") == PHASE_ROWS_DELETED:
            return self._delete_objects(prior)
        try:
            target = _target(mutation.get("payload_json") or {})
        except ValueError as exc:
            return ScreenTimelapsePurgeResult(status="failed_terminal", result_json={}, error=str(exc))
        with self._timeline_lock() as acquired:
            if not acquired:
                return ScreenTimelapsePurgeResult(
                    status="failed_retryable",
                    result_json={},
                    error="the timeline sync is running; the rows are deleted once it finishes",
                )
            recorded = self._delete_rows(str(mutation["id"]), target)
        if recorded is None:
            return ScreenTimelapsePurgeResult(
                status="failed_terminal",
                result_json={"device": target["device"], "captured_at": target["captured_at"].isoformat()},
                error="no screen timelapse rows match this moment any more; nothing was deleted",
            )
        return self._delete_objects(recorded)

    def _delete_rows(self, mutation_id: str, target: Mapping[str, Any]) -> dict[str, Any] | None:
        """Phase 1. Returns the recorded result, or None when nothing matched."""
        warehouse = self._warehouse
        device = target["device"]
        captured_at = target["captured_at"]
        display = int(target["display_index"])
        storage_columns = "content_sha256, size_bytes, storage_backend, storage_key, storage_file_id"
        with warehouse._connection.cursor() as cursor:
            cursor.execute("BEGIN")
            try:
                # Screenshots first: their row locks are what a concurrent
                # enrichment write waits on before it finds the frame gone.
                cursor.execute(
                    warehouse._expand_relations(
                        f"""
                        DELETE FROM @screen_timelapse_screenshots
                        WHERE device = %s AND captured_at = %s AND (%s = 0 OR display_index = %s)
                        RETURNING display_index, {storage_columns}
                        """
                    ),
                    (device, captured_at, display, display),
                )
                screenshots = [_object_row(row, relation="screen_timelapse_screenshots") for row in cursor.fetchall()]
                cursor.execute(
                    warehouse._expand_relations(
                        f"""
                        DELETE FROM @screen_timelapse_accessibility_trees
                        WHERE device = %s AND captured_at = %s
                        RETURNING NULL::bigint, {storage_columns}
                        """
                    ),
                    (device, captured_at),
                )
                trees = [_object_row(row, relation="screen_timelapse_accessibility_trees") for row in cursor.fetchall()]
                cursor.execute(
                    warehouse._expand_relations(
                        """
                        DELETE FROM @screen_timelapse_descriptions
                        WHERE device = %s AND captured_at = %s AND (%s = 0 OR display_index = %s)
                        RETURNING display_index, content_sha256, 0::bigint,
                                  preview_storage_backend, preview_storage_key, preview_storage_file_id,
                                  agent_run_id
                        """
                    ),
                    (device, captured_at, display, display),
                )
                desc_rows = cursor.fetchall()
                descriptions = len(desc_rows)
                previews = [
                    _object_row(row[:6], relation="screen_timelapse_descriptions")
                    for row in desc_rows
                    if row[5]
                ]
                agent_runs, agent_claims = self._clear_agent_runs(
                    cursor, device, captured_at, run_ids=[str(row[6]) for row in desc_rows if row[6]]
                )
                timeline_event_ids: list[str] = []
                search_chunks = 0
                if warehouse._relation_exists("timeline_events"):
                    event_id = _capture_event_id(cursor, device, captured_at)
                    # Always clear search_chunks (whose AFTER DELETE trigger
                    # removes search_chunk_vectors in the same transaction) so
                    # purged text from ANY display vanishes atomically.
                    if warehouse._relation_exists("search_chunks"):
                        cursor.execute(
                            warehouse._expand_relations(
                                "DELETE FROM @search_chunks WHERE adapter = %s AND event_id = %s"
                            ),
                            (_SCREEN_CAPTURE_ADAPTER.name, event_id),
                        )
                        search_chunks = cursor.rowcount or 0
                    # Check whether display 1 still exists in screenshots. If
                    # display 1 was just deleted OR was already gone before this
                    # purge ran, remove any remaining screen_capture event.
                    cursor.execute(
                        warehouse._expand_relations(
                            """
                            SELECT 1 FROM @screen_timelapse_screenshots
                            WHERE device = %s AND captured_at = %s AND display_index = 1
                            LIMIT 1
                            """
                        ),
                        (device, captured_at),
                    )
                    display_one_remains = cursor.fetchone() is not None
                    if not display_one_remains:
                        cursor.execute(
                            warehouse._expand_relations(
                                "DELETE FROM @timeline_events WHERE adapter = %s AND event_id = %s RETURNING event_id"
                            ),
                            (_SCREEN_CAPTURE_ADAPTER.name, event_id),
                        )
                        timeline_event_ids = [str(row[0]) for row in cursor.fetchall()]
                    elif screenshots or trees or descriptions:
                        # Display 1 remains, but the moment's timeline event
                        # aggregates active descriptions across all displays:
                        # recompute it from the remaining rows in the same
                        # transaction so purged display-2+ text never lingers.
                        self._refresh_remaining_timeline_event(cursor, device, captured_at, event_id)
                if (
                    not screenshots
                    and not trees
                    and not descriptions
                    and not agent_runs
                    and not agent_claims
                    and not timeline_event_ids
                    and not search_chunks
                ):
                    cursor.execute("ROLLBACK")
                    return None
                recorded = {
                    "phase": PHASE_ROWS_DELETED,
                    "device": device,
                    "captured_at": captured_at.isoformat(),
                    "display_index": display or "all",
                    "deleted": {
                        "screen_timelapse_screenshots": len(screenshots),
                        "screen_timelapse_accessibility_trees": len(trees),
                        "screen_timelapse_descriptions": descriptions,
                        "agent_runs_cleared": agent_runs,
                        "agent_claims": agent_claims,
                        "timeline_events": len(timeline_event_ids),
                        "search_chunks": search_chunks,
                    },
                    "timeline_event_ids": timeline_event_ids,
                    "objects": [*screenshots, *trees, *previews],
                    "not_touched": list(NOT_TOUCHED),
                }
                cursor.execute(
                    warehouse._expand_relations(
                        "UPDATE @upstream_mutations SET result_json = %s, updated_at = now() WHERE id = %s"
                    ),
                    (_jsonb_param(recorded), mutation_id),
                )
                cursor.execute("COMMIT")
            except BaseException:
                cursor.execute("ROLLBACK")
                raise
        return recorded

    def _clear_agent_runs(
        self, cursor, device: str, captured_at: datetime, *, run_ids: list[str]
    ) -> tuple[int, int]:
        """Empty what the runs that read this moment kept of it, and release their claims.

        A run's output is the reading, and its events and tool calls can hold
        the tree it read. Every display's runs go: each was given the moment's
        one tree. The run row stays, so attempts and timings still count, while
        its claim in ops.ai_processing_claims is deleted so a later frame with
        identical bytes is never blocked by a completed claim pointing at `{}`.
        Returns (runs_cleared, claims_deleted).
        """
        warehouse = self._warehouse
        prefix = moment_subject_prefix(device, captured_at)
        found: list[str] = []
        held: set[str] = set()
        if warehouse._relation_exists("agent_runs"):
            cursor.execute(
                warehouse._expand_relations(
                    """
                    SELECT run_id FROM @agent_runs
                    WHERE task_type = %s AND (starts_with(subject_id, %s) OR run_id = ANY(%s))
                    FOR UPDATE
                    """
                ),
                (SCREEN_DESCRIPTION_TASK_TYPE, prefix, run_ids),
            )
            found = [str(row[0]) for row in cursor.fetchall()]
            if found:
                for statement in (
                    "DELETE FROM @agent_run_events WHERE run_id = ANY(%s) RETURNING run_id",
                    "DELETE FROM @agent_run_tool_calls WHERE run_id = ANY(%s) RETURNING run_id",
                    "UPDATE @agent_runs SET final_output_json = '{}', error = '' WHERE run_id = ANY(%s) "
                    "AND (final_output_json NOT IN ('', '{}', 'null') OR error <> '') RETURNING run_id",
                ):
                    cursor.execute(warehouse._expand_relations(statement), (found,))
                    held.update(str(row[0]) for row in cursor.fetchall())
                if warehouse._relation_exists("timeline_events"):
                    # A run's timeline event quotes its error.
                    cursor.execute(
                        warehouse._expand_relations(
                            "UPDATE @timeline_events SET snippet = '', seq = nextval(%s::regclass), updated_at = now() "
                            "WHERE adapter = %s AND event_id = ANY(%s) AND snippet <> ''"
                        ),
                        (warehouse.sql_relation("timeline_events_seq"), _ENRICHMENT_RUN_ADAPTER.name, found),
                    )
                    if warehouse._relation_exists("search_chunks"):
                        cursor.execute(
                            warehouse._expand_relations(
                                "DELETE FROM @search_chunks WHERE adapter = %s AND event_id = ANY(%s)"
                            ),
                            (_ENRICHMENT_RUN_ADAPTER.name, found),
                        )
        claims_deleted = 0
        if warehouse._relation_exists("agent_claims"):
            claim_run_ids = sorted(set(found) | set(run_ids))
            cursor.execute(
                warehouse._expand_relations(
                    """
                    DELETE FROM @agent_claims
                    WHERE task_type = %s
                      AND (starts_with(subject_id, %s) OR run_id = ANY(%s))
                    """
                ),
                (SCREEN_DESCRIPTION_TASK_TYPE, prefix, claim_run_ids),
            )
            claims_deleted = cursor.rowcount or 0
        return len(held), claims_deleted

    def _refresh_remaining_timeline_event(self, cursor, device: str, captured_at: datetime, event_id: str) -> None:
        """Rewrite the moment's event from the remaining displays, in this transaction.

        The rows come from the adapter's own ``refresh_sql`` and are written by
        the sync engine's own ``_upsert`` (masking included) on this connection,
        the way ``scrub_conversation_cards`` regenerates agent events, so the
        purge can never write an event the sync would not.
        """
        from personal_data_warehouse.timeline import TimelineSyncEngine

        warehouse = self._warehouse
        engine = TimelineSyncEngine(
            source_url=warehouse._database_url,
            source_schema=warehouse._schema,
            dest_schema=warehouse._schema,
        )
        # Borrow this transaction for the read and the write; never connect.
        engine._source_conn = engine._dest_conn = warehouse._connection
        # The window is the one instant: event_ts == captured_at for every
        # device, and the keyset bound sits just past it, so any event_id passes.
        rows = engine._fetch(
            _SCREEN_CAPTURE_ADAPTER.refresh_sql,
            {
                "cutoff_ts": captured_at,
                "cursor_ts": captured_at + timedelta(microseconds=1),
                "cursor_id": "",
                "limit": 100,
            },
        )
        engine._upsert(_SCREEN_CAPTURE_ADAPTER, [row for row in rows if row[0] == event_id])
        # The chunks were deleted above. The upsert bumps seq only when the
        # event's content changed, so bump it here too: the chunk builder
        # rebuilds the remaining display's chunks either way.
        cursor.execute(
            warehouse._expand_relations(
                "UPDATE @timeline_events SET seq = nextval(%s::regclass), updated_at = now() "
                "WHERE adapter = %s AND event_id = %s"
            ),
            (warehouse.sql_relation("timeline_events_seq"), _SCREEN_CAPTURE_ADAPTER.name, event_id),
        )

    def _delete_objects(self, recorded: Mapping[str, Any]) -> ScreenTimelapsePurgeResult:
        """Phase 2: delete each stored object and read back that it is gone."""
        objects = [dict(item) for item in recorded.get("objects") or []]
        failures: list[str] = []
        for item in objects:
            if item.get("status") in {"deleted", "absent", "still_referenced"}:
                continue
            if not item.get("storage_file_id"):
                item["status"] = "absent"
                continue
            if self._still_referenced(item["storage_file_id"]):
                # Another row still names this file; deleting it would leave
                # that row pointing at nothing.
                item["status"] = "still_referenced"
                continue
            try:
                store = self._store()
                ref = _storage_ref(item)
                store.delete_object(ref)
                try:
                    store.get_metadata(ref)
                except ObjectNotFoundError:
                    item["status"] = "deleted"
                else:
                    failures.append(f"{item['storage_file_id']}: still present after delete")
            except Exception as exc:  # noqa: BLE001 - recorded and retried
                failures.append(f"{item['storage_file_id']}: {exc}")
        result = {**dict(recorded), "objects": objects}
        if failures:
            result["phase"] = PHASE_ROWS_DELETED
            return ScreenTimelapsePurgeResult(
                status="failed_retryable",
                result_json=result,
                error="rows deleted; stored objects not yet confirmed gone: " + "; ".join(failures)[:1500],
            )
        result["phase"] = PHASE_COMPLETE
        return ScreenTimelapsePurgeResult(status="succeeded", result_json=result)

    def _still_referenced(self, storage_file_id: str) -> bool:
        rows = self._warehouse._query(
            """
            SELECT 1 FROM @screen_timelapse_screenshots WHERE storage_file_id = %s
            UNION ALL
            SELECT 1 FROM @screen_timelapse_accessibility_trees WHERE storage_file_id = %s
            UNION ALL
            SELECT 1 FROM @screen_timelapse_descriptions WHERE preview_storage_file_id = %s
            LIMIT 1
            """,
            (storage_file_id, storage_file_id, storage_file_id),
        )
        return bool(rows)

    def _store(self):
        if self._object_store is None:
            self._object_store = self._object_store_factory()
        return self._object_store


def _target(payload: Mapping[str, Any]) -> dict[str, Any]:
    device = str(payload.get("device") or "").strip()
    if not device:
        raise ValueError("payload has no device")
    try:
        captured_at = datetime.fromisoformat(str(payload.get("captured_at") or "").replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError(f"payload captured_at is not a timestamp: {payload.get('captured_at')!r}") from exc
    if captured_at.tzinfo is None:
        raise ValueError("payload captured_at has no time zone")
    display = payload.get("display_index")
    display_index = 0 if display in (None, "") else int(display)
    if display_index < 0:
        raise ValueError("payload display_index must be at least 1")
    return {"device": device, "captured_at": captured_at, "display_index": display_index}


def _object_row(row, *, relation: str) -> dict[str, Any]:
    display_index, content_sha256, size_bytes, backend, key, file_id = row
    out = {
        "relation": relation,
        "content_sha256": str(content_sha256 or ""),
        "size_bytes": int(size_bytes or 0),
        "storage_backend": str(backend or ""),
        "storage_key": str(key or ""),
        "storage_file_id": str(file_id or ""),
        "status": "pending",
    }
    if display_index is not None:
        out["display_index"] = int(display_index)
    return out


def _storage_ref(item: Mapping[str, Any]) -> dict[str, str]:
    return {
        "storage_backend": str(item.get("storage_backend") or ""),
        "storage_key": str(item.get("storage_key") or ""),
        "storage_file_id": str(item.get("storage_file_id") or ""),
        "storage_url": "",
    }


def _capture_event_id(cursor, device: str, captured_at: datetime) -> str:
    """The screen_capture adapter's own event_id expression, not a copy of it."""
    cursor.execute(
        f"SELECT {_SCREEN_CAPTURE_ADAPTER.event_id_expression} "
        "FROM (SELECT %s::text AS device, %s::timestamptz AS captured_at) AS t",
        (device, captured_at),
    )
    return str(cursor.fetchone()[0])


def _other_reference_exists(warehouse, storage_file_id: str, *, device: str, captured_at: datetime, display: int) -> bool:
    """True when another moment (or kept display) still names this stored object."""
    if not storage_file_id:
        return False
    rows = warehouse._query(
        """
        SELECT 1 FROM @screen_timelapse_screenshots
        WHERE storage_file_id = %s
          AND NOT (device = %s AND captured_at = %s AND (%s = 0 OR display_index = %s))
        UNION ALL
        SELECT 1 FROM @screen_timelapse_accessibility_trees
        WHERE storage_file_id = %s
          AND NOT (device = %s AND captured_at = %s)
        UNION ALL
        SELECT 1 FROM @screen_timelapse_descriptions
        WHERE preview_storage_file_id = %s
          AND NOT (device = %s AND captured_at = %s AND (%s = 0 OR display_index = %s))
        LIMIT 1
        """,
        (
            storage_file_id, device, captured_at, display, display,
            storage_file_id, device, captured_at,
            storage_file_id, device, captured_at, display, display,
        ),
    )
    return bool(rows)


def plan_moment_purge(
    warehouse,
    *,
    device: str,
    captured_at: datetime,
    display_index: int = 0,
) -> dict[str, Any]:
    """Read-only plan of every row and stored file a moment purge would clear.

    Never mutates any row or object and never returns screen text, accessibility
    tree text, model output, or secrets: only counts and storage metadata.
    """
    target = _target({"device": device, "captured_at": captured_at.isoformat(), "display_index": display_index or None})
    dev = target["device"]
    at = target["captured_at"]
    disp = int(target["display_index"])
    prefix = moment_subject_prefix(dev, at)
    with warehouse._connection.cursor() as cursor:
        event_id = _capture_event_id(cursor, dev, at)
    storage_cols = "content_sha256, size_bytes, storage_backend, storage_key, storage_file_id"

    shot_rows = warehouse._query(
        f"""
        SELECT display_index, {storage_cols}
        FROM @screen_timelapse_screenshots
        WHERE device = %s AND captured_at = %s AND (%s = 0 OR display_index = %s)
        ORDER BY display_index
        """,
        (dev, at, disp, disp),
    )
    screenshots = [_object_row(row, relation="base_screen_timelapse.screenshots") for row in shot_rows]

    tree_rows = warehouse._query(
        f"""
        SELECT NULL::bigint, {storage_cols}
        FROM @screen_timelapse_accessibility_trees
        WHERE device = %s AND captured_at = %s
        """,
        (dev, at),
    )
    trees = [_object_row(row, relation="base_screen_timelapse.accessibility_trees") for row in tree_rows]

    desc_rows = warehouse._query(
        """
        SELECT display_index, content_sha256, 0::bigint,
               preview_storage_backend, preview_storage_key, preview_storage_file_id,
               agent_run_id
        FROM @screen_timelapse_descriptions
        WHERE device = %s AND captured_at = %s AND (%s = 0 OR display_index = %s)
        ORDER BY display_index, prompt_version
        """,
        (dev, at, disp, disp),
    )
    previews = [
        _object_row(row[:6], relation="derived_screen_timelapse.descriptions")
        for row in desc_rows
        if row[5]
    ]
    desc_run_ids = [str(row[6]) for row in desc_rows if row[6]]

    run_ids: list[str] = []
    runs_with_output_or_error = 0
    run_events_count = 0
    run_tool_calls_count = 0
    if warehouse._relation_exists("agent_runs"):
        run_rows = warehouse._query(
            """
            SELECT run_id,
                   (final_output_json NOT IN ('', '{}', 'null') OR error <> '') AS has_text
            FROM @agent_runs
            WHERE task_type = %s AND (starts_with(subject_id, %s) OR run_id = ANY(%s))
            ORDER BY run_id
            """,
            (SCREEN_DESCRIPTION_TASK_TYPE, prefix, desc_run_ids),
        )
        run_ids = [str(row[0]) for row in run_rows]
        runs_with_output_or_error = sum(1 for row in run_rows if row[1])
        if run_ids:
            run_events_count = int(
                warehouse._query("SELECT count(*) FROM @agent_run_events WHERE run_id = ANY(%s)", (run_ids,))[0][0]
            )
            run_tool_calls_count = int(
                warehouse._query("SELECT count(*) FROM @agent_run_tool_calls WHERE run_id = ANY(%s)", (run_ids,))[0][0]
            )

    agent_claims_count = 0
    if warehouse._relation_exists("agent_claims"):
        all_run_ids = sorted(set(run_ids) | set(desc_run_ids))
        agent_claims_count = int(
            warehouse._query(
                """
                SELECT count(*) FROM @agent_claims
                WHERE task_type = %s
                  AND (starts_with(subject_id, %s) OR run_id = ANY(%s))
                """,
                (SCREEN_DESCRIPTION_TASK_TYPE, prefix, all_run_ids),
            )[0][0]
        )

    screen_timeline_count = 0
    enrichment_timeline_count = 0
    screen_chunks_count = 0
    enrichment_chunks_count = 0
    chunk_vectors_count = 0
    if warehouse._relation_exists("timeline_events"):
        display_one_kept = bool(
            disp > 1
            and warehouse._query(
                """
                SELECT 1 FROM @screen_timelapse_screenshots
                WHERE device = %s AND captured_at = %s AND display_index = 1
                LIMIT 1
                """,
                (dev, at),
            )
        )
        if not display_one_kept:
            screen_timeline_count = int(
                warehouse._query(
                    "SELECT count(*) FROM @timeline_events WHERE adapter = %s AND event_id = %s",
                    (_SCREEN_CAPTURE_ADAPTER.name, event_id),
                )[0][0]
            )
        if run_ids:
            enrichment_timeline_count = int(
                warehouse._query(
                    """
                    SELECT count(*) FROM @timeline_events
                    WHERE adapter = %s AND event_id = ANY(%s) AND snippet <> ''
                    """,
                    (_ENRICHMENT_RUN_ADAPTER.name, run_ids),
                )[0][0]
            )
        if warehouse._relation_exists("search_chunks"):
            screen_chunks_count = int(
                warehouse._query(
                    "SELECT count(*) FROM @search_chunks WHERE adapter = %s AND event_id = %s",
                    (_SCREEN_CAPTURE_ADAPTER.name, event_id),
                )[0][0]
            )
            if run_ids:
                enrichment_chunks_count = int(
                    warehouse._query(
                        "SELECT count(*) FROM @search_chunks WHERE adapter = %s AND event_id = ANY(%s)",
                        (_ENRICHMENT_RUN_ADAPTER.name, run_ids),
                    )[0][0]
                )
            if warehouse._relation_exists("search_chunk_vectors") and (screen_chunks_count or enrichment_chunks_count):
                chunk_vectors_count = int(
                    warehouse._query(
                        """
                        SELECT count(*) FROM @search_chunk_vectors v
                        JOIN @search_chunks c ON c.chunk_id = v.chunk_id
                        WHERE (c.adapter = %s AND c.event_id = %s)
                           OR (c.adapter = %s AND c.event_id = ANY(%s))
                        """,
                        (_SCREEN_CAPTURE_ADAPTER.name, event_id, _ENRICHMENT_RUN_ADAPTER.name, run_ids),
                    )[0][0]
                )

    objects: list[dict[str, Any]] = []
    seen_file_ids: set[str] = set()
    for item in [*screenshots, *trees, *previews]:
        file_id = str(item.get("storage_file_id") or "")
        entry = {
            "relation": item["relation"],
            "storage_backend": item["storage_backend"],
            "storage_key": item["storage_key"],
            "storage_file_id": file_id,
            "size_bytes": item["size_bytes"],
            "content_sha256": item["content_sha256"],
        }
        if "display_index" in item:
            entry["display_index"] = item["display_index"]
        if not file_id:
            entry["action"] = "absent"
        elif file_id in seen_file_ids:
            entry["action"] = "deduped_with_above"
        elif _other_reference_exists(warehouse, file_id, device=dev, captured_at=at, display=disp):
            entry["action"] = "keep_still_referenced"
        else:
            entry["action"] = "delete"
            seen_file_ids.add(file_id)
        objects.append(entry)

    shot_shas = sorted({str(row["content_sha256"]) for row in screenshots if row.get("content_sha256")})
    same_content_other_frames = 0
    if shot_shas:
        same_content_other_frames = int(
            warehouse._query(
                """
                SELECT count(*) FROM @screen_timelapse_screenshots
                WHERE content_sha256 = ANY(%s)
                  AND NOT (device = %s AND captured_at = %s AND (%s = 0 OR display_index = %s))
                """,
                (shot_shas, dev, at, disp, disp),
            )[0][0]
        )

    counts = {
        "base_screen_timelapse.screenshots": len(screenshots),
        "base_screen_timelapse.accessibility_trees": len(trees),
        "derived_screen_timelapse.descriptions": len(desc_rows),
        "ops.ai_processing_agent_runs_matching": len(run_ids),
        "ops.ai_processing_agent_runs_to_clear": runs_with_output_or_error,
        "ops.ai_processing_agent_run_events": run_events_count,
        "ops.ai_processing_agent_run_tool_calls": run_tool_calls_count,
        "ops.ai_processing_claims": agent_claims_count,
        "timeline.events.screen_capture": screen_timeline_count,
        "timeline.events.enrichment_run_to_clear": enrichment_timeline_count,
        "derived_search.chunks.screen_capture": screen_chunks_count,
        "derived_search.chunks.enrichment_run": enrichment_chunks_count,
        "derived_search.chunk_vectors": chunk_vectors_count,
    }
    actionable_model_output = (
        runs_with_output_or_error
        + run_events_count
        + run_tool_calls_count
        + agent_claims_count
        + enrichment_timeline_count
        + enrichment_chunks_count
    )
    actionable_capture_rows = (
        len(screenshots)
        + len(trees)
        + len(desc_rows)
        + screen_timeline_count
        + screen_chunks_count
    )
    if actionable_capture_rows == 0 and actionable_model_output == 0:
        state = "already_clean"
    elif len(screenshots) == 0 and len(trees) == 0 and len(desc_rows) == 0 and actionable_model_output > 0:
        state = "model_output_only"
    elif len(screenshots) > 0:
        state = "full_moment"
    else:
        state = "partial_moment"

    return {
        "mode": "dry_run",
        "device": dev,
        "captured_at": at.isoformat(),
        "display_index": disp or "all",
        "event_id": event_id,
        "subject_prefix": prefix,
        "state": state,
        "nothing_left": state == "already_clean",
        "counts": counts,
        "objects": objects,
        "objects_to_delete_count": sum(1 for obj in objects if obj["action"] == "delete"),
        "same_content_other_frames": same_content_other_frames,
        "stays_readable": list(STAYS_READABLE),
    }


def format_moment_plan_markdown(plan: Mapping[str, Any]) -> str:
    """Render a read-only moment purge plan as markdown (counts and file IDs only)."""
    lines = [
        f"# Screen Moment Purge Plan (`{plan['device']}` @ `{plan['captured_at']}`)",
        "",
        f"- **Mode**: `{plan['mode']}` (strictly read-only; no data modified)",
        f"- **State**: `{plan['state']}`",
        f"- **Display**: `{plan['display_index']}`",
        f"- **Timeline event ID**: `{plan['event_id']}`",
        f"- **Agent subject prefix**: `{plan['subject_prefix']}`",
        "",
        "## Counts per table",
        "",
        "| Table / scope | Rows to clear or delete |",
        "| --- | ---: |",
    ]
    for key, count in (plan.get("counts") or {}).items():
        lines.append(f"| `{key}` | {count} |")
    lines.extend(["", "## Stored files", ""])
    objects = plan.get("objects") or []
    if not objects:
        lines.append("- None (0 stored objects matched).")
    else:
        lines.append("| Relation | Display | Storage backend | Storage file ID | Size (bytes) | Action |")
        lines.append("| --- | --- | --- | --- | ---: | --- |")
        for obj in objects:
            disp = obj.get("display_index", "-")
            lines.append(
                f"| `{obj['relation']}` | {disp} | `{obj['storage_backend']}` | "
                f"`{obj['storage_file_id']}` | {obj['size_bytes']} | `{obj['action']}` |"
            )
    lines.extend(["", "## What stays readable", ""])
    for item in plan.get("stays_readable") or STAYS_READABLE:
        lines.append(f"- {item}")
    return "\n".join(lines) + "\n"


def _build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Read-only dry-run planner for one named screen timelapse moment. "
            "Reports counts and storage IDs only; execution runs exclusively "
            "through the reviewed screen_timelapse.purge_moment mutation."
        )
    )
    parser.add_argument("--device", required=True, help="Exact base_screen_timelapse device name.")
    parser.add_argument("--captured-at", required=True, help="Exact RFC 3339 UTC timestamp of the moment.")
    parser.add_argument("--display-index", type=int, default=0, help="Optional display_index (0 = all displays).")
    parser.add_argument("--format", choices=("json", "markdown"), default="json", help="Output format for dry run.")
    parser.add_argument("--database-url", default="", help="Optional Postgres URL (defaults to env).")
    parser.add_argument("--schema", default="public", help="Optional warehouse schema namespace (defaults to public).")
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = _build_arg_parser()
    args = parser.parse_args(argv)
    target = _target(
        {
            "device": args.device,
            "captured_at": args.captured_at,
            "display_index": args.display_index or None,
        }
    )
    db_url = args.database_url or os.environ.get("POSTGRES_DATABASE_URL", "")
    warehouse = PostgresWarehouse(db_url, schema=args.schema, initialize=False)
    try:
        # Strictly read-only: execution goes exclusively through reviewed mutations.
        with warehouse._connection.cursor() as cursor:
            cursor.execute("SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY")
        plan = plan_moment_purge(
            warehouse,
            device=target["device"],
            captured_at=target["captured_at"],
            display_index=target["display_index"],
        )
        if args.format == "markdown":
            sys.stdout.write(format_moment_plan_markdown(plan))
        else:
            sys.stdout.write(json.dumps(plan, indent=2, sort_keys=True) + "\n")
        return 0
    finally:
        warehouse.close()


if __name__ == "__main__":
    raise SystemExit(main())

