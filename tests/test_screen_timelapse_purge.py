"""screen_timelapse.purge_moment: one reviewed step deletes a leaked screen capture.

A frame that caught something that must not be kept used to need superuser SQL
and a one-off Drive script. The purge is now a reviewed mutation: the Go app refuses a moment that matches nothing, and
the cloud worker deletes the moment's rows in one transaction, then each stored
object, read back until Drive says it is gone. These tests pin the order (rows
first, objects after the commit, retried without redoing the rows), that what is
deleted is not written back by the timeline sync or the enrichment pass, and
that the record keeps storage ids and no content.
"""
from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
import json
import os
import threading

import psycopg2
from psycopg2 import sql
from psycopg2.extensions import make_dsn
import pytest

from personal_data_warehouse.defs.upstream_mutations import (
    CloudMutationExecutors,
    RECLAIMABLE_IDEMPOTENT_OPERATIONS,
    process_upstream_mutation_batch,
)
from personal_data_warehouse.objectstore import ObjectNotFoundError
from personal_data_warehouse.postgres import PostgresWarehouse
from personal_data_warehouse.screen_timelapse_enrichment import load_screen_description_candidates
from personal_data_warehouse.screen_timelapse_purge import (
    SCREEN_TIMELAPSE_PROVIDER,
    SCREEN_TIMELAPSE_PURGE_MOMENT_OPERATION,
    ScreenTimelapsePurgeExecutor,
    format_moment_plan_markdown,
    main as purge_cli_main,
    plan_moment_purge,
)
from personal_data_warehouse.timeline import TIMELINE_ADAPTERS, TimelineSyncEngine
from tests.conftest import cleanup_test_warehouse, make_test_schema
from tests.lock_waits import waits_for_a_lock
from tests.test_marts_layering import _postgres_url
from tests.test_upstream_mutations_postgres import _seed_mutation_request


MOMENT = datetime(2026, 10, 25, 14, 3, tzinfo=UTC)
NEIGHBOUR = datetime(2026, 10, 25, 14, 4, tzinfo=UTC)
DEVICE = "laptop"
# What the leaked frame showed. It must never reach the mutation record.
LEAKED_TEXT = "4111 1111 1111 1111"
ENRICHMENT_RUN = next(adapter for adapter in TIMELINE_ADAPTERS if adapter.name == "enrichment_run")
SCREEN_CAPTURE = next(adapter for adapter in TIMELINE_ADAPTERS if adapter.name == "screen_capture")


class FakeDrive:
    """An object store that deletes like Drive: a missing file is a no-op."""

    def __init__(self, file_ids, *, failing_deletes: int = 0, deletes_stick: bool = True) -> None:
        self.objects = {file_id: b"bytes" for file_id in file_ids}
        self.failing_deletes = failing_deletes
        self.deletes_stick = deletes_stick
        self.deleted: list[str] = []

    def delete_object(self, ref) -> None:
        if self.failing_deletes > 0:
            self.failing_deletes -= 1
            raise RuntimeError("Drive answered 503")
        self.deleted.append(ref["storage_file_id"])
        if self.deletes_stick:
            self.objects.pop(ref["storage_file_id"], None)

    def get_metadata(self, ref):
        if ref["storage_file_id"] not in self.objects:
            raise ObjectNotFoundError(ref["storage_file_id"])
        return {"storage_file_id": ref["storage_file_id"]}


@contextmanager
def _lock(acquired: bool = True) -> Iterator[bool]:
    yield acquired


def _ensure(wh: PostgresWarehouse) -> None:
    wh.ensure_screen_timelapse_tables()
    wh.ensure_upstream_mutation_tables()
    wh.ensure_timeline_tables()
    wh.ensure_agent_tables()


@pytest.fixture()
def warehouse():
    wh = PostgresWarehouse(_postgres_url(), schema=make_test_schema("screen_purge"))
    try:
        _ensure(wh)
        yield wh
    finally:
        cleanup_test_warehouse(wh)


def _screenshot(wh, captured_at, display, *, sha, file_id) -> None:
    wh._command(
        """
        INSERT INTO @screen_timelapse_screenshots (device, captured_at, display_index,
            source_filename, content_sha256, mime_type, size_bytes, storage_backend,
            storage_key, storage_file_id, storage_url, ingested_at)
        VALUES (%s, %s, %s, %s, %s, 'image/png', 1000, 'google_drive', %s, %s, '', %s)
        """,
        (DEVICE, captured_at, display, f"{file_id}.png", sha, f"key/{file_id}", file_id, captured_at),
    )


def _tree(wh, captured_at, *, file_id) -> None:
    wh._command(
        """
        INSERT INTO @screen_timelapse_accessibility_trees (device, captured_at, source_filename,
            content_sha256, mime_type, size_bytes, storage_backend, storage_key, storage_file_id,
            storage_url, ingested_at, content_text)
        VALUES (%s, %s, %s, %s, 'application/gzip', 100, 'google_drive', %s, %s, '', %s, %s)
        """,
        (DEVICE, captured_at, f"{file_id}.ax", f"sha-{file_id}", f"key/{file_id}", file_id, captured_at, LEAKED_TEXT),
    )


def _reading(captured_at, display, *, sha, prompt_version="v1") -> dict:
    return {
        "device": DEVICE,
        "captured_at": captured_at,
        "display_index": display,
        "prompt_version": prompt_version,
        "content_sha256": sha,
        "status": "completed",
        "screen_state": "active",
        "screen_text": LEAKED_TEXT,
        "agent_run_id": _run_id(captured_at, display, prompt_version),
        "created_at": captured_at,
    }


def _run_id(captured_at, display, prompt_version="v1") -> str:
    return f"agent-{captured_at:%H%M}-{display}-{prompt_version}"


def _agent_run(captured_at, display, *, run_id="", task_type="screen_timelapse_description", error="") -> tuple:
    """One run that read the frame: its row, one event and one tool call, each holding what it read."""
    run_id = run_id or _run_id(captured_at, display)
    stamps = {"started_at": captured_at, "completed_at": captured_at, "sync_version": 1}
    row = {
        "run_id": run_id, "provider": "codex", "model": "m", "task_type": task_type,
        "subject_id": f"{DEVICE}/{captured_at.isoformat()}/{display}", "prompt_version": "v1",
        "status": "completed", "input_sha256": "i",
        "final_output_json": json.dumps({"screen_text": LEAKED_TEXT}), "error": error, "exit_code": 0, **stamps,
    }
    event = {
        "run_id": run_id, "event_index": 1, "stream": "stdout", "event_type": "item.completed",
        "event_json": json.dumps({"text": LEAKED_TEXT}), "text": LEAKED_TEXT, "created_at": captured_at,
        "sync_version": 1,
    }
    call = {
        "run_id": run_id, "event_index": 1, "tool_name": "cat", "arguments_json": "{}",
        "result_json": json.dumps({"out": LEAKED_TEXT}), "error": "", **stamps,
    }
    return row, event, call


def _seed_run(wh, captured_at, display, **kwargs) -> str:
    row, event, call = _agent_run(captured_at, display, **kwargs)
    wh.insert_agent_runs([row])
    wh.insert_agent_run_events([event])
    wh.insert_agent_run_tool_calls([call])
    return row["run_id"]


def _runs_holding_text(wh) -> set[str]:
    """Every run of which any table still holds what the frame showed."""
    found: set[str] = set()
    for relation in ("agent_runs", "agent_run_events", "agent_run_tool_calls"):
        found |= {
            row["run_id"]
            for row in wh._query_dicts(
                f"SELECT run_id FROM @{relation} t WHERE to_jsonb(t)::text LIKE %s", (f"%{LEAKED_TEXT}%",)
            )
        }
    return found


def _seed_moments(wh) -> None:
    """The leaked moment (two displays, a tree, three readings) and its neighbour."""
    _screenshot(wh, MOMENT, 1, sha="sha-main", file_id="drive-shot-1")
    _screenshot(wh, MOMENT, 2, sha="sha-side", file_id="drive-shot-2")
    _tree(wh, MOMENT, file_id="drive-tree")
    _screenshot(wh, NEIGHBOUR, 1, sha="sha-side", file_id="drive-next-1")
    _tree(wh, NEIGHBOUR, file_id="drive-next-tree")
    wh.insert_screen_timelapse_descriptions(
        [
            _reading(MOMENT, 1, sha="sha-main"),
            _reading(MOMENT, 1, sha="sha-main", prompt_version="v2"),
            _reading(MOMENT, 2, sha="sha-side"),
            _reading(NEIGHBOUR, 1, sha="sha-side"),
        ]
    )


def _sync_timeline(wh) -> None:
    engine = TimelineSyncEngine(
        source_url=_postgres_url(), source_schema=wh._schema, dest_schema=wh._schema, adapters=[SCREEN_CAPTURE]
    )
    try:
        engine.run()
    finally:
        engine.close()


def _events(wh) -> list[str]:
    return [
        row["event_id"]
        for row in wh._query_dicts(
            "SELECT event_id FROM @timeline_events WHERE adapter = 'screen_capture' ORDER BY event_id"
        )
    ]


def _count(wh, relation: str, captured_at) -> int:
    return int(wh._query(f"SELECT count(*) FROM @{relation} WHERE device = %s AND captured_at = %s", (DEVICE, captured_at))[0][0])


def _propose(wh, request_id: str, **payload) -> str:
    request = _seed_mutation_request(
        wh,
        request_id=request_id,
        title="Delete a leaked frame",
        account=DEVICE,
        mutations=[
            {
                "provider": SCREEN_TIMELAPSE_PROVIDER,
                "operation": SCREEN_TIMELAPSE_PURGE_MOMENT_OPERATION,
                "payload": {"device": DEVICE, "captured_at": "2026-10-25T14:03:00Z", "reason": "card number on screen", **payload},
            }
        ],
    )
    return request["mutations"][0]["id"]


def _work(wh, drive: FakeDrive, *, lock_acquired: bool = True):
    executor = ScreenTimelapsePurgeExecutor(
        warehouse=wh, object_store_factory=lambda: drive, timeline_lock=lambda: _lock(lock_acquired)
    )
    return process_upstream_mutation_batch(
        warehouse=wh,
        executors=CloudMutationExecutors(
            gmail=None,  # type: ignore[arg-type]
            google_people=None,  # type: ignore[arg-type]
            calendar=None,  # type: ignore[arg-type]
            slack=None,  # type: ignore[arg-type]
            screen_timelapse=executor,
            resideo=None,  # type: ignore[arg-type]
            google_drive=None,  # type: ignore[arg-type]
            on_gmail_settings_changed=lambda accounts: None,
        ),
        limit=10,
        claimed_by="purge-test",
        ensure_tables=False,
    )


def _all_drive_ids() -> list[str]:
    return ["drive-shot-1", "drive-shot-2", "drive-tree", "drive-next-1", "drive-next-tree"]


def test_a_purge_deletes_the_moment_everywhere_and_records_ids_not_content(warehouse) -> None:
    _seed_moments(warehouse)
    _sync_timeline(warehouse)
    assert _events(warehouse) == ["laptop|2026-10-25T14:03:00Z", "laptop|2026-10-25T14:04:00Z"]
    mutation_id = _propose(warehouse, "req_purge_all")
    drive = FakeDrive(_all_drive_ids())

    summary = _work(warehouse, drive)

    assert summary.succeeded == 1
    for relation in ("screen_timelapse_screenshots", "screen_timelapse_accessibility_trees", "screen_timelapse_descriptions"):
        assert _count(warehouse, relation, MOMENT) == 0, relation
        assert _count(warehouse, relation, NEIGHBOUR) == 1, relation
    assert _events(warehouse) == ["laptop|2026-10-25T14:04:00Z"]
    assert sorted(drive.deleted) == ["drive-shot-1", "drive-shot-2", "drive-tree"]
    assert sorted(drive.objects) == ["drive-next-1", "drive-next-tree"]

    mutation = warehouse.get_upstream_mutation(mutation_id)
    result = mutation["result_json"]
    assert mutation["status"] == "succeeded"
    assert result["phase"] == "complete"
    assert result["deleted"] == {
        "screen_timelapse_screenshots": 2,
        "screen_timelapse_accessibility_trees": 1,
        "screen_timelapse_descriptions": 3,
        "agent_runs_cleared": 0,
        "agent_claims": 0,
        "timeline_events": 1,
        "search_chunks": 0,
    }
    assert result["timeline_event_ids"] == ["laptop|2026-10-25T14:03:00Z"]
    assert {(o["storage_file_id"], o["status"]) for o in result["objects"]} == {
        ("drive-shot-1", "deleted"),
        ("drive-shot-2", "deleted"),
        ("drive-tree", "deleted"),
    }
    assert result["not_touched"] == ["local source files on the device", "pgBackRest backups on slowking"]
    events = warehouse._query_dicts(
        "SELECT event_json FROM @upstream_mutation_events WHERE mutation_id = %s", (mutation_id,)
    )
    assert LEAKED_TEXT not in json.dumps(mutation, default=str) + json.dumps(events, default=str)

    # Nothing writes it back: the timeline sync and the enrichment pass see no frame.
    _sync_timeline(warehouse)
    assert _events(warehouse) == ["laptop|2026-10-25T14:04:00Z"]
    candidates = load_screen_description_candidates(
        warehouse,
        prompt_version="v3",
        since=datetime(2026, 1, 1, tzinfo=UTC),
        limit=None,
        force_prompt_version=True,
    )
    assert [(c["captured_at"], c["display_index"]) for c in candidates] == [(NEIGHBOUR, 1)]


def test_a_purge_clears_what_the_agent_runs_that_read_the_moment_kept(warehouse) -> None:
    _seed_moments(warehouse)
    first = _seed_run(warehouse, MOMENT, 1, error=f"could not parse {LEAKED_TEXT}")
    side = _seed_run(warehouse, MOMENT, 2)
    # A failed first attempt: no reading names it, only its subject does.
    retried = _seed_run(warehouse, MOMENT, 1, run_id="agent-failed-attempt")
    neighbour = _seed_run(warehouse, NEIGHBOUR, 1)
    other_task = _seed_run(warehouse, MOMENT, 1, run_id="agent-other-task", task_type="photo_caption")
    engine = TimelineSyncEngine(
        source_url=_postgres_url(), source_schema=warehouse._schema, dest_schema=warehouse._schema,
        adapters=[SCREEN_CAPTURE, ENRICHMENT_RUN],
    )
    try:
        engine.run()
    finally:
        engine.close()
    assert _runs_holding_text(warehouse) == {first, side, retried, neighbour, other_task}
    mutation_id = _propose(warehouse, "req_purge_runs")

    assert _work(warehouse, FakeDrive(_all_drive_ids())).succeeded == 1

    assert _runs_holding_text(warehouse) == {neighbour, other_task}
    assert warehouse.get_upstream_mutation(mutation_id)["result_json"]["deleted"]["agent_runs_cleared"] == 3
    # The run itself stays: attempts and timings are not what the frame showed.
    kept = warehouse._query_dicts("SELECT status, final_output_json, error FROM @agent_runs WHERE run_id = %s", (first,))
    assert kept == [{"status": "completed", "final_output_json": "{}", "error": ""}]
    # The run's timeline event quoted its error.
    assert warehouse._query(
        "SELECT snippet FROM @timeline_events WHERE adapter = 'enrichment_run' AND event_id = %s", (first,)
    ) == [("",)]


def test_a_moment_purged_before_runs_were_cleared_can_be_purged_again_for_its_run(warehouse) -> None:
    _seed_moments(warehouse)
    _propose(warehouse, "req_purge_then")
    assert _work(warehouse, FakeDrive(_all_drive_ids())).succeeded == 1
    leftover = _seed_run(warehouse, MOMENT, 1)
    drive = FakeDrive(_all_drive_ids())

    mutation_id = _propose(warehouse, "req_purge_again")
    assert _work(warehouse, drive).succeeded == 1

    result = warehouse.get_upstream_mutation(mutation_id)["result_json"]
    assert result["phase"] == "complete"
    assert result["deleted"]["agent_runs_cleared"] == 1
    assert leftover not in _runs_holding_text(warehouse)
    assert drive.deleted == []
    # Nothing is left to clear, so a third purge is refused as matching nothing.
    third = _propose(warehouse, "req_purge_third")
    assert _work(warehouse, drive).failed_terminal == 1
    assert "no screen timelapse rows match" in warehouse.get_upstream_mutation(third)["error"]


def test_a_run_that_ends_after_its_frame_was_purged_is_recorded_without_what_it_read(warehouse) -> None:
    _seed_moments(warehouse)
    _propose(warehouse, "req_purge_during_run")
    assert _work(warehouse, FakeDrive(_all_drive_ids())).succeeded == 1

    for captured_at in (MOMENT, NEIGHBOUR):
        row, event, call = _agent_run(captured_at, 1)
        warehouse.insert_screen_timelapse_agent_run(
            row, events=[event], tool_calls=[call],
            frame={"device": DEVICE, "captured_at": captured_at, "display_index": 1},
        )

    assert _runs_holding_text(warehouse) == {_run_id(NEIGHBOUR, 1)}
    assert warehouse._query("SELECT count(*) FROM @agent_runs WHERE run_id = %s", (_run_id(MOMENT, 1),)) == [(1,)]


def test_a_failed_drive_delete_retries_only_the_objects(warehouse) -> None:
    _seed_moments(warehouse)
    mutation_id = _propose(warehouse, "req_purge_retry")
    drive = FakeDrive(_all_drive_ids(), failing_deletes=1)

    first = _work(warehouse, drive)

    assert first.failed_retryable == 1
    mutation = warehouse.get_upstream_mutation(mutation_id)
    assert mutation["status"] == "failed_retryable"
    assert mutation["result_json"]["phase"] == "rows_deleted"
    assert "not yet confirmed gone" in mutation["error"]
    # The rows went in their own transaction before Drive was asked.
    assert _count(warehouse, "screen_timelapse_screenshots", MOMENT) == 0
    assert "drive-shot-1" in drive.objects

    second = _work(warehouse, drive)

    assert second.succeeded == 1
    assert warehouse.get_upstream_mutation(mutation_id)["result_json"]["phase"] == "complete"
    assert sorted(drive.objects) == ["drive-next-1", "drive-next-tree"]
    # The neighbour, a later frame, was never touched by the retry.
    assert _count(warehouse, "screen_timelapse_screenshots", NEIGHBOUR) == 1


def test_an_object_still_present_after_delete_is_not_a_success(warehouse) -> None:
    _seed_moments(warehouse)
    mutation_id = _propose(warehouse, "req_purge_sticky")

    summary = _work(warehouse, FakeDrive(_all_drive_ids(), deletes_stick=False))

    assert summary.failed_retryable == 1
    assert "still present after delete" in warehouse.get_upstream_mutation(mutation_id)["error"]


def test_one_display_keeps_the_timeline_event_but_not_the_moments_tree(warehouse) -> None:
    _seed_moments(warehouse)
    _sync_timeline(warehouse)
    _propose(warehouse, "req_purge_side", display_index=2)
    drive = FakeDrive(_all_drive_ids())

    assert _work(warehouse, drive).succeeded == 1

    shots = warehouse._query("SELECT display_index FROM @screen_timelapse_screenshots WHERE captured_at = %s", (MOMENT,))
    assert shots == [(1,)]
    readings = warehouse._query(
        "SELECT display_index, prompt_version FROM @screen_timelapse_descriptions WHERE captured_at = %s ORDER BY 2",
        (MOMENT,),
    )
    assert readings == [(1, "v1"), (1, "v2")]
    # The tree is one per moment and can hold what display 2 showed.
    assert _count(warehouse, "screen_timelapse_accessibility_trees", MOMENT) == 0
    assert _events(warehouse) == ["laptop|2026-10-25T14:03:00Z", "laptop|2026-10-25T14:04:00Z"]
    assert sorted(drive.deleted) == ["drive-shot-2", "drive-tree"]


def test_a_moment_gone_by_execution_time_fails_and_deletes_nothing(warehouse) -> None:
    _seed_moments(warehouse)
    mutation_id = _propose(warehouse, "req_purge_none", captured_at="2026-10-25T15:00:00Z")
    drive = FakeDrive(_all_drive_ids())

    assert _work(warehouse, drive).failed_terminal == 1

    assert "no screen timelapse rows match" in warehouse.get_upstream_mutation(mutation_id)["error"]
    assert drive.deleted == []
    assert _count(warehouse, "screen_timelapse_screenshots", MOMENT) == 2


def test_a_running_timeline_sync_defers_the_purge(warehouse) -> None:
    _seed_moments(warehouse)
    mutation_id = _propose(warehouse, "req_purge_locked")
    drive = FakeDrive(_all_drive_ids())

    assert _work(warehouse, drive, lock_acquired=False).failed_retryable == 1

    assert _count(warehouse, "screen_timelapse_screenshots", MOMENT) == 2
    assert drive.deleted == []
    assert warehouse.get_upstream_mutation(mutation_id)["result_json"] == {}
    assert _work(warehouse, drive).succeeded == 1


def test_a_reading_written_after_its_frame_was_purged_is_dropped(warehouse) -> None:
    _seed_moments(warehouse)
    _propose(warehouse, "req_purge_stale")
    assert _work(warehouse, FakeDrive(_all_drive_ids())).succeeded == 1

    # An enrichment run that paged the frame before the purge writes its answer.
    warehouse.insert_screen_timelapse_descriptions([_reading(MOMENT, 1, sha="sha-main", prompt_version="v9")])
    # A reading of bytes the frame no longer has is dropped too.
    warehouse.insert_screen_timelapse_descriptions([_reading(NEIGHBOUR, 1, sha="sha-old", prompt_version="v9")])
    warehouse.insert_screen_timelapse_descriptions([_reading(NEIGHBOUR, 1, sha="sha-side", prompt_version="v9")])

    assert _count(warehouse, "screen_timelapse_descriptions", MOMENT) == 0
    assert warehouse._query(
        "SELECT content_sha256 FROM @screen_timelapse_descriptions WHERE captured_at = %s AND prompt_version = 'v9'",
        (NEIGHBOUR,),
    ) == [("sha-side",)]


def test_a_reading_racing_the_purge_waits_for_it_and_then_writes_nothing(warehouse) -> None:
    _seed_moments(warehouse)
    enrichment = PostgresWarehouse(_postgres_url(), schema=warehouse._schema)
    written = threading.Event()
    try:
        with warehouse._connection.cursor() as cursor:
            cursor.execute("BEGIN")
            cursor.execute(
                warehouse._expand_relations("DELETE FROM @screen_timelapse_screenshots WHERE captured_at = %s"),
                (MOMENT,),
            )
            writer = threading.Thread(
                target=lambda: (
                    enrichment.insert_screen_timelapse_descriptions(
                        [_reading(MOMENT, 1, sha="sha-main", prompt_version="v9")]
                    ),
                    written.set(),
                )
            )
            writer.start()
            # The write waits on the purge's row lock instead of reading
            # the frame as still there.
            assert waits_for_a_lock(writer)
            cursor.execute("COMMIT")
        writer.join(10)
        assert written.is_set()
    finally:
        enrichment.close()
    assert warehouse._query(
        "SELECT count(*) FROM @screen_timelapse_descriptions WHERE captured_at = %s AND prompt_version = 'v9'",
        (MOMENT,),
    ) == [(0,)]


def test_a_stale_executing_purge_is_reclaimable() -> None:
    assert (SCREEN_TIMELAPSE_PROVIDER, SCREEN_TIMELAPSE_PURGE_MOMENT_OPERATION) in RECLAIMABLE_IDEMPOTENT_OPERATIONS


def test_purging_display_two_only_removes_display_two_text_chunks_and_vectors_atomically(warehouse) -> None:
    warehouse.ensure_search_index_tables()
    _screenshot(warehouse, MOMENT, 1, sha="sha-main", file_id="drive-shot-1")
    _screenshot(warehouse, MOMENT, 2, sha="sha-side", file_id="drive-shot-2")
    _tree(warehouse, MOMENT, file_id="drive-tree")
    warehouse.insert_screen_timelapse_descriptions(
        [
            {
                "device": DEVICE,
                "captured_at": MOMENT,
                "display_index": 1,
                "prompt_version": "v1",
                "content_sha256": "sha-main",
                "status": "completed",
                "screen_state": "active",
                "app": "Example Browser",
                "window_title": "Safe Primary Tab",
                # Long and with runs of spaces, so a recompute that cuts or
                # collapses the snippet differently from the adapter fails below.
                "summary": "Primary monitor  shows safe workspace. " * 12,
                "screen_text": "safe-display-one-text",
                "created_at": MOMENT,
            },
            {
                "device": DEVICE,
                "captured_at": MOMENT,
                "display_index": 2,
                "prompt_version": "v1",
                "content_sha256": "sha-side",
                "status": "completed",
                "screen_state": "active",
                "app": "Example Wallet",
                "window_title": "Sensitive Secondary Tab",
                "summary": "Secondary monitor shows sensitive info.",
                "screen_text": LEAKED_TEXT,
                "created_at": MOMENT,
            },
        ]
    )
    _sync_timeline(warehouse)

    event_id = "laptop|2026-10-25T14:03:00Z"
    before = warehouse._query_dicts(
        "SELECT title, snippet, search_text, seq FROM @timeline_events WHERE adapter = 'screen_capture' AND event_id = %s",
        (event_id,),
    )
    assert len(before) == 1
    # Card digits in display 2 are masked on sync, while display 2's other text
    # is present until display 2 is purged.
    assert LEAKED_TEXT not in before[0]["search_text"]
    assert "Sensitive Secondary Tab" in before[0]["search_text"]
    assert "safe-display-one-text" in before[0]["search_text"]

    # Seed a search chunk + embedding (which triggers search_chunk_vectors insert).
    warehouse._command(
        """
        INSERT INTO @search_chunks (chunk_id, anchor, adapter, event_id, source, context,
            occurred_at, chunk_index, text, text_sha256, char_count, built_at)
        VALUES ('chunk-disp2', 'a', 'screen_capture', %s, 'screen_timelapse', 'laptop|2026-10-25',
            %s, 0, %s, 'sha-chunk-disp2', %s, %s)
        """,
        (event_id, MOMENT, LEAKED_TEXT, len(LEAKED_TEXT), MOMENT),
    )
    if warehouse.pgvector_available() and warehouse._relation_exists("search_chunk_vectors"):
        vec = "[" + ",".join(["0.01"] * 512) + "]"
        warehouse._command(
            """
            INSERT INTO @search_chunk_embeddings (text_sha256, model, embedding, embedded_at)
            VALUES ('sha-chunk-disp2', 'test-model', %s::halfvec, %s)
            """,
            (vec, MOMENT),
        )
        assert warehouse._query(
            "SELECT count(*) FROM @search_chunk_vectors WHERE adapter = 'screen_capture' AND event_id = %s",
            (event_id,),
        ) == [(1,)]

    mutation_id = _propose(warehouse, "req_purge_display_2", display_index=2)
    drive = FakeDrive(["drive-shot-1", "drive-shot-2", "drive-tree"])
    summary = _work(warehouse, drive)

    assert summary.succeeded == 1
    result = warehouse.get_upstream_mutation(mutation_id)["result_json"]
    assert result["deleted"]["screen_timelapse_screenshots"] == 1
    assert result["deleted"]["screen_timelapse_descriptions"] == 1
    assert result["deleted"]["search_chunks"] == 1
    assert result["deleted"]["timeline_events"] == 0

    # Display 1 stays, display 2 is gone, and the timeline event was recomputed
    # atomically with no trace of LEAKED_TEXT and a bumped seq.
    after = warehouse._query_dicts(
        "SELECT title, snippet, search_text, seq FROM @timeline_events WHERE adapter = 'screen_capture' AND event_id = %s",
        (event_id,),
    )
    assert len(after) == 1
    assert LEAKED_TEXT not in after[0]["title"]
    assert LEAKED_TEXT not in after[0]["snippet"]
    assert LEAKED_TEXT not in after[0]["search_text"]
    assert "Sensitive Secondary Tab" not in after[0]["search_text"]
    assert "safe-display-one-text" in after[0]["search_text"]
    assert after[0]["seq"] > before[0]["seq"]

    # Both search_chunks and search_chunk_vectors were cleared in the same transaction.
    assert warehouse._query(
        "SELECT count(*) FROM @search_chunks WHERE adapter = 'screen_capture' AND event_id = %s",
        (event_id,),
    ) == [(0,)]
    if warehouse.pgvector_available() and warehouse._relation_exists("search_chunk_vectors"):
        assert warehouse._query(
            "SELECT count(*) FROM @search_chunk_vectors WHERE adapter = 'screen_capture' AND event_id = %s",
            (event_id,),
        ) == [(0,)]

    # Recomputed (title, snippet, search_text, ingest_ts) must match a fresh
    # _SCREEN_CAPTURE adapter sync bit-for-bit so the two queries cannot drift.
    recomputed = warehouse._query_dicts(
        "SELECT title, snippet, search_text, ingest_ts FROM @timeline_events WHERE adapter = 'screen_capture' AND event_id = %s",
        (event_id,),
    )[0]
    warehouse._command(
        "DELETE FROM @timeline_events WHERE adapter = 'screen_capture' AND event_id = %s",
        (event_id,),
    )
    warehouse._command("DELETE FROM @timeline_sync_state WHERE adapter = 'screen_capture'")
    _sync_timeline(warehouse)
    fresh = warehouse._query_dicts(
        "SELECT title, snippet, search_text, ingest_ts FROM @timeline_events WHERE adapter = 'screen_capture' AND event_id = %s",
        (event_id,),
    )[0]
    assert recomputed == fresh


def test_purge_deletes_unreferenced_preview_and_keeps_shared_preview(warehouse) -> None:
    _screenshot(warehouse, MOMENT, 1, sha="sha-main", file_id="drive-shot-1")
    _screenshot(warehouse, NEIGHBOUR, 1, sha="sha-shared", file_id="drive-next-1")
    warehouse.insert_screen_timelapse_descriptions(
        [
            {
                **_reading(MOMENT, 1, sha="sha-main", prompt_version="v1"),
                "preview_storage_backend": "google_drive",
                "preview_storage_key": "screen_timelapse/previews/unshared.jpg",
                "preview_storage_file_id": "drive-preview-unique",
            },
            {
                **_reading(MOMENT, 1, sha="sha-main", prompt_version="v2"),
                "preview_storage_backend": "google_drive",
                "preview_storage_key": "screen_timelapse/previews/shared.jpg",
                "preview_storage_file_id": "drive-preview-shared",
            },
            {
                **_reading(NEIGHBOUR, 1, sha="sha-shared", prompt_version="v2"),
                "preview_storage_backend": "google_drive",
                "preview_storage_key": "screen_timelapse/previews/shared.jpg",
                "preview_storage_file_id": "drive-preview-shared",
            },
        ]
    )
    _propose(warehouse, "req_purge_previews")
    drive = FakeDrive(["drive-shot-1", "drive-next-1", "drive-preview-unique", "drive-preview-shared"])
    assert _work(warehouse, drive).succeeded == 1
    assert "drive-preview-unique" in drive.deleted
    assert "drive-preview-shared" not in drive.deleted
    assert "drive-preview-shared" in drive.objects


@contextmanager
def _isolated_database() -> Iterator[tuple[PostgresWarehouse, str]]:
    """A database of its own at the default layout, which the Go store reads."""
    admin = psycopg2.connect(os.environ["POSTGRES_DATABASE_URL"])
    admin.autocommit = True
    database = make_test_schema("purge")
    warehouse = None
    with admin.cursor() as cursor:
        cursor.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(database)))
    try:
        url = make_dsn(os.environ["POSTGRES_DATABASE_URL"], dbname=database)
        warehouse = PostgresWarehouse(url)
        _ensure(warehouse)
        yield warehouse, url
    finally:
        if warehouse is not None:
            warehouse.close()
        with admin.cursor() as cursor:
            cursor.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(database)))
        admin.close()


@pytest.mark.local_integration
def test_the_app_refuses_an_empty_moment_and_the_worker_purges_the_approved_one() -> None:
    with _isolated_database() as (warehouse, url):
        _seed_moments(warehouse)
        _seed_run(warehouse, MOMENT, 1)
        name = "TestScreenTimelapsePurgeProposalReviewApproval"
        from tests.go_test_runner import run_go_test

        result = run_go_test(
            "./internal/mutations",
            run_pattern=f"^{name}$",
            env={**os.environ, "PDW_SCREEN_TIMELAPSE_PURGE_TEST_URL": url},
            verbose=True,
            timeout=180,
        )
        assert result.returncode == 0, result.stdout + result.stderr
        # A skipped Go test exits 0 too; the proposal half must actually run.
        assert f"--- PASS: {name}" in result.stdout, result.stdout + result.stderr

        drive = FakeDrive(_all_drive_ids())
        assert _work(warehouse, drive).succeeded == 1
        assert _count(warehouse, "screen_timelapse_screenshots", MOMENT) == 0
        assert sorted(drive.objects) == ["drive-next-1", "drive-next-tree"]
        assert _runs_holding_text(warehouse) == set()


def test_a_purge_deletes_the_moments_ai_processing_claims(warehouse) -> None:
    _seed_moments(warehouse)
    run_id = _seed_run(warehouse, MOMENT, 1)
    neighbour_run = _seed_run(warehouse, NEIGHBOUR, 1)
    warehouse.claim_ai_processing(
        content_sha256="claim-sha-moment",
        task_type="screen_timelapse_description",
        prompt_version="v1",
        run_id=run_id,
        subject_id=f"{DEVICE}/{MOMENT.isoformat()}/1",
        claimed_at=MOMENT,
        lease_seconds=600,
    )
    warehouse.complete_ai_processing_claim(
        content_sha256="claim-sha-moment",
        task_type="screen_timelapse_description",
        prompt_version="v1",
        run_id=run_id,
        completed_at=MOMENT,
    )
    warehouse.claim_ai_processing(
        content_sha256="claim-sha-neighbour",
        task_type="screen_timelapse_description",
        prompt_version="v1",
        run_id=neighbour_run,
        subject_id=f"{DEVICE}/{NEIGHBOUR.isoformat()}/1",
        claimed_at=NEIGHBOUR,
        lease_seconds=600,
    )

    mutation_id = _propose(warehouse, "req_purge_claims")
    assert _work(warehouse, FakeDrive(_all_drive_ids())).succeeded == 1

    assert warehouse.get_upstream_mutation(mutation_id)["result_json"]["deleted"]["agent_claims"] == 1
    remaining = warehouse._query("SELECT content_sha256 FROM @agent_claims ORDER BY 1")
    assert remaining == [("claim-sha-neighbour",)]


def test_plan_moment_purge_matches_executor_and_leaks_no_content(warehouse) -> None:
    warehouse.ensure_search_index_tables()
    _seed_moments(warehouse)
    run_one = _seed_run(warehouse, MOMENT, 1)
    _seed_run(warehouse, MOMENT, 2)
    _seed_run(warehouse, NEIGHBOUR, 1)
    warehouse.claim_ai_processing(
        content_sha256="claim-sha-plan",
        task_type="screen_timelapse_description",
        prompt_version="v1",
        run_id=run_one,
        subject_id=f"{DEVICE}/{MOMENT.isoformat()}/1",
        claimed_at=MOMENT,
        lease_seconds=600,
    )
    _sync_timeline(warehouse)
    event_id = "laptop|2026-10-25T14:03:00Z"
    warehouse._command(
        """
        INSERT INTO @search_chunks (chunk_id, anchor, adapter, event_id, source, context,
            occurred_at, chunk_index, text, text_sha256, char_count, built_at)
        VALUES ('chunk-plan-sc', 'a', 'screen_capture', %s, 'screen_timelapse', 'laptop|2026-10-25',
            %s, 0, %s, 'sha-chunk-plan-sc', %s, %s)
        """,
        (event_id, MOMENT, LEAKED_TEXT, len(LEAKED_TEXT), MOMENT),
    )

    plan = plan_moment_purge(warehouse, device=DEVICE, captured_at=MOMENT)
    assert plan["mode"] == "dry_run"
    assert plan["state"] == "full_moment"
    assert plan["nothing_left"] is False
    assert plan["event_id"] == event_id
    assert plan["objects_to_delete_count"] == 3
    assert plan["same_content_other_frames"] == 1
    assert plan["counts"] == {
        "base_screen_timelapse.screenshots": 2,
        "base_screen_timelapse.accessibility_trees": 1,
        "derived_screen_timelapse.descriptions": 3,
        "ops.ai_processing_agent_runs_matching": 2,
        "ops.ai_processing_agent_runs_to_clear": 2,
        "ops.ai_processing_agent_run_events": 2,
        "ops.ai_processing_agent_run_tool_calls": 2,
        "ops.ai_processing_claims": 1,
        "timeline.events.screen_capture": 1,
        "timeline.events.enrichment_run_to_clear": 0,
        "derived_search.chunks.screen_capture": 1,
        "derived_search.chunks.enrichment_run": 0,
        "derived_search.chunk_vectors": 0,
    }
    md = format_moment_plan_markdown(plan)
    assert LEAKED_TEXT not in json.dumps(plan)
    assert LEAKED_TEXT not in md
    assert "pgBackRest backups" in md

    mutation_id = _propose(warehouse, "req_plan_matches_exec")
    drive = FakeDrive(_all_drive_ids())
    assert _work(warehouse, drive).succeeded == 1

    deleted = warehouse.get_upstream_mutation(mutation_id)["result_json"]["deleted"]
    assert deleted["screen_timelapse_screenshots"] == plan["counts"]["base_screen_timelapse.screenshots"]
    assert deleted["screen_timelapse_accessibility_trees"] == plan["counts"]["base_screen_timelapse.accessibility_trees"]
    assert deleted["screen_timelapse_descriptions"] == plan["counts"]["derived_screen_timelapse.descriptions"]
    assert deleted["agent_runs_cleared"] == plan["counts"]["ops.ai_processing_agent_runs_to_clear"]
    assert deleted["agent_claims"] == plan["counts"]["ops.ai_processing_claims"]
    assert deleted["timeline_events"] == plan["counts"]["timeline.events.screen_capture"]
    assert deleted["search_chunks"] == plan["counts"]["derived_search.chunks.screen_capture"]
    assert len(drive.deleted) == plan["objects_to_delete_count"]

    # After execution, nothing actionable remains; a moment never seen has all zero counts.
    after = plan_moment_purge(warehouse, device=DEVICE, captured_at=MOMENT)
    assert after["state"] == "already_clean"
    assert after["nothing_left"] is True
    assert after["objects_to_delete_count"] == 0
    assert all(v == 0 for k, v in after["counts"].items() if k != "ops.ai_processing_agent_runs_matching")

    never_seen = plan_moment_purge(warehouse, device=DEVICE, captured_at=datetime(2026, 10, 25, 16, 0, tzinfo=UTC))
    assert never_seen["state"] == "already_clean"
    assert never_seen["nothing_left"] is True
    assert all(v == 0 for v in never_seen["counts"].values())


def test_plan_moment_purge_reports_leftover_model_output_only(warehouse) -> None:
    _seed_moments(warehouse)
    _propose(warehouse, "req_purge_before_plan")
    assert _work(warehouse, FakeDrive(_all_drive_ids())).succeeded == 1

    run_id = _seed_run(warehouse, MOMENT, 1, error=f"parse failed: {LEAKED_TEXT}")
    warehouse.claim_ai_processing(
        content_sha256="claim-sha-leftover",
        task_type="screen_timelapse_description",
        prompt_version="v1",
        run_id=run_id,
        subject_id=f"{DEVICE}/{MOMENT.isoformat()}/1",
        claimed_at=MOMENT,
        lease_seconds=600,
    )

    plan = plan_moment_purge(warehouse, device=DEVICE, captured_at=MOMENT)
    assert plan["state"] == "model_output_only"
    assert plan["nothing_left"] is False
    assert plan["objects_to_delete_count"] == 0
    assert plan["counts"]["base_screen_timelapse.screenshots"] == 0
    assert plan["counts"]["base_screen_timelapse.accessibility_trees"] == 0
    assert plan["counts"]["derived_screen_timelapse.descriptions"] == 0
    assert plan["counts"]["ops.ai_processing_agent_runs_to_clear"] == 1
    assert plan["counts"]["ops.ai_processing_agent_run_events"] == 1
    assert plan["counts"]["ops.ai_processing_agent_run_tool_calls"] == 1
    assert plan["counts"]["ops.ai_processing_claims"] == 1
    assert LEAKED_TEXT not in json.dumps(plan)

    _propose(warehouse, "req_purge_leftover_run")
    assert _work(warehouse, FakeDrive(_all_drive_ids())).succeeded == 1
    assert plan_moment_purge(warehouse, device=DEVICE, captured_at=MOMENT)["state"] == "already_clean"


def test_plan_moment_purge_for_one_display_of_two(warehouse) -> None:
    _seed_moments(warehouse)
    _sync_timeline(warehouse)

    disp2 = plan_moment_purge(warehouse, device=DEVICE, captured_at=MOMENT, display_index=2)
    assert disp2["state"] == "full_moment"
    assert disp2["display_index"] == 2
    assert disp2["counts"]["base_screen_timelapse.screenshots"] == 1
    assert disp2["counts"]["base_screen_timelapse.accessibility_trees"] == 1
    assert disp2["counts"]["derived_screen_timelapse.descriptions"] == 1
    assert disp2["counts"]["timeline.events.screen_capture"] == 0
    assert disp2["objects_to_delete_count"] == 2

    disp1 = plan_moment_purge(warehouse, device=DEVICE, captured_at=MOMENT, display_index=1)
    assert disp1["state"] == "full_moment"
    assert disp1["display_index"] == 1
    assert disp1["counts"]["base_screen_timelapse.screenshots"] == 1
    assert disp1["counts"]["base_screen_timelapse.accessibility_trees"] == 1
    assert disp1["counts"]["derived_screen_timelapse.descriptions"] == 2
    assert disp1["counts"]["timeline.events.screen_capture"] == 1
    assert disp1["objects_to_delete_count"] == 2


def test_purge_cli_main_runs_read_only_plan_and_refuses_writes(warehouse, capsys, monkeypatch) -> None:
    import personal_data_warehouse.screen_timelapse_purge as purge_mod

    _seed_moments(warehouse)
    _seed_run(warehouse, MOMENT, 1)
    _sync_timeline(warehouse)

    write_refused = False
    real_plan = purge_mod.plan_moment_purge

    def _plan_asserting_read_only(wh, **kwargs):
        nonlocal write_refused
        with pytest.raises(psycopg2.errors.ReadOnlySqlTransaction):
            wh._command("DELETE FROM @screen_timelapse_screenshots")
        write_refused = True
        return real_plan(wh, **kwargs)

    monkeypatch.setattr(purge_mod, "plan_moment_purge", _plan_asserting_read_only)
    rc = purge_cli_main(
        [
            "--device",
            DEVICE,
            "--captured-at",
            MOMENT.isoformat(),
            "--database-url",
            _postgres_url(),
            "--schema",
            warehouse.schema_namespace,
            "--format",
            "json",
        ]
    )
    assert rc == 0
    assert write_refused is True

    stdout = capsys.readouterr().out
    assert LEAKED_TEXT not in stdout
    payload = json.loads(stdout)
    assert payload["mode"] == "dry_run"
    assert payload["state"] == "full_moment"
    assert payload["counts"]["base_screen_timelapse.screenshots"] == 2
    assert payload["objects_to_delete_count"] == 3

    # Every seeded row remains untouched after the CLI returns.
    assert _count(warehouse, "screen_timelapse_screenshots", MOMENT) == 2
    assert _count(warehouse, "screen_timelapse_accessibility_trees", MOMENT) == 1
    assert _count(warehouse, "screen_timelapse_descriptions", MOMENT) == 3

    with pytest.raises(SystemExit) as exc:
        purge_cli_main(["--device", DEVICE, "--captured-at", MOMENT.isoformat(), "--apply"])
    assert exc.value.code == 2
