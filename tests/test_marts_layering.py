"""The marts layer's cross-source contract, and its agreement with live prod.

Zach's C5 contract: a concept fed by several sources gets each source synced
into ``base_<source>``, modelled in ``derived_<domain>``, published through a
``marts_<domain>`` read interface, and surfaced on the timeline. An agent walks
timeline → marts → base. Two domains had no middle: voice memos (two unrelated
sources, a full derived layer, and no mart at all) and messages (two per-source
views sharing exactly one column name), so every consumer hand-rolled the
UNION and the "latest enrichment per recording" de-duplication.

The last three tests are different in kind: they diff the *live* warehouse
against the catalog. ``tests/test_schema_reorg_contract.py`` provisions a fresh
throwaway schema, so it structurally cannot see an object that exists only in
production — which is how ``search_lab``, six shadow copies of the entire search
API, sat in prod uncataloged. The same shape (a stale duplicate of
``search_text``) returned zero rows for sixteen days in July.
"""

from __future__ import annotations

import hashlib
import math
import os
import struct
from datetime import UTC, datetime, timedelta

import pytest
from dotenv import load_dotenv

from tests.conftest import cleanup_test_warehouse, open_test_warehouse
from tests.local_test_runtime import active_database, provisions_template

from personal_data_warehouse.postgres import (
    ARRAY_COLUMNS,
    DATE_COLUMNS,
    FLOAT_COLUMNS,
    INTEGER_COLUMNS,
    JSONB_ARRAY_COLUMNS_BY_TABLE,
    OPENWHOOP_VALID_HR_SOURCES,
    TIMESTAMP_COLUMNS,
    PostgresWarehouse,
)
from personal_data_warehouse.relations import CATALOG, relation
from personal_data_warehouse.schema import (
    ALICE_VOICE_RECORDING_COLUMNS,
    APPLE_MESSAGE_CHAT_COLUMNS,
    APPLE_MESSAGE_CHAT_MESSAGE_COLUMNS,
    APPLE_MESSAGE_COLUMNS,
    APPLE_MESSAGE_HANDLE_COLUMNS,
    CALENDAR_EVENT_COLUMNS,
    CONTACT_CARD_COLUMNS,
    GOOGLE_RECORDER_RECORDING_COLUMNS,
    MEDIA_FINGERPRINT_COLUMNS,
    OPENWHOOP_HR_SAMPLE_COLUMNS,
    OPENWHOOP_RAW_BLE_FRAME_COLUMNS,
    PLAID_LIABILITY_COLUMNS,
    SLACK_FILE_COLUMNS,
    SLACK_FILE_FINGERPRINT_COLUMNS,
    VOICE_MEMO_ENRICHMENT_COLUMNS,
    VOICE_MEMO_FILE_COLUMNS,
    VOICE_MEMO_TRANSCRIPTION_RUN_COLUMNS,
    VOICE_MEMO_TRANSCRIPT_SEGMENT_COLUMNS,
    WHATSAPP_CHAT_COLUMNS,
    WHATSAPP_MESSAGE_COLUMNS,
    WHOOP_CYCLE_COLUMNS,
    WHOOP_PRIVATE_CYCLE_COLUMNS,
    WHOOP_PRIVATE_HEART_RATE_SAMPLE_COLUMNS,
    WHOOP_PRIVATE_RECOVERY_COLUMNS,
    WHOOP_PRIVATE_SLEEP_COLUMNS,
    WHOOP_PRIVATE_SPORT_COLUMNS,
    WHOOP_PRIVATE_WORKOUT_COLUMNS,
    WHOOP_RECOVERY_COLUMNS,
    WHOOP_SLEEP_COLUMNS,
    WHOOP_WORKOUT_COLUMNS,
)
from personal_data_warehouse.warehouse_catalog import CatalogObject

TS = datetime(2026, 8, 1, 12, 0, tzinfo=UTC)
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def _row(columns: tuple[str, ...], *, table: str = "", **overrides):
    """A fully-defaulted row for one table spec, like the warehouse writes."""
    jsonb_arrays = JSONB_ARRAY_COLUMNS_BY_TABLE.get(table, set())
    row: dict = {}
    for column in columns:
        if column in ARRAY_COLUMNS or column in jsonb_arrays:
            row[column] = []
        elif column in TIMESTAMP_COLUMNS:
            row[column] = EPOCH
        elif column in DATE_COLUMNS:
            row[column] = EPOCH.date()
        elif column in INTEGER_COLUMNS:
            row[column] = 0
        elif column in FLOAT_COLUMNS:
            row[column] = 0.0
        else:
            row[column] = ""
    row.update(overrides)
    return row


def _postgres_url() -> str:
    load_dotenv()
    url = os.environ.get("POSTGRES_DATABASE_URL")
    if not url:
        if os.environ.get("CI"):
            pytest.fail("POSTGRES_DATABASE_URL must be configured in CI")
        pytest.skip("POSTGRES_DATABASE_URL is not set")
    return url


@pytest.fixture()
def warehouse():
    wh = open_test_warehouse(_postgres_url())
    try:
        yield wh
    finally:
        cleanup_test_warehouse(wh)


def _rows(wh: PostgresWarehouse, logical: str, order_by: str = "") -> list[tuple]:
    sql = f"SELECT * FROM {wh.sql_relation(logical)}"
    if order_by:
        sql += f" ORDER BY {order_by}"
    return wh._query(sql)


def _columns(wh: PostgresWarehouse, logical: str) -> list[str]:
    rel = relation(logical).with_namespace(wh.schema_namespace)
    return [
        row[0]
        for row in wh._query(
            """
            SELECT column_name
            FROM information_schema.columns
            WHERE table_schema = %s AND table_name = %s
            ORDER BY ordinal_position
            """,
            (rel.schema, rel.name),
        )
    ]


def _column_types(wh: PostgresWarehouse, logical: str) -> list[tuple[str, str]]:
    rel = relation(logical).with_namespace(wh.schema_namespace)
    return [
        (row[0], row[1])
        for row in wh._query(
            """
            SELECT column_name, data_type
            FROM information_schema.columns
            WHERE table_schema = %s AND table_name = %s
            ORDER BY ordinal_position
            """,
            (rel.schema, rel.name),
        )
    ]


def _dicts(wh: PostgresWarehouse, logical: str, order_by: str = "") -> list[dict]:
    columns = _columns(wh, logical)
    return [dict(zip(columns, row)) for row in _rows(wh, logical, order_by)]


# ---------------------------------------------------------------------------
# catalog contract
# ---------------------------------------------------------------------------


def _obj(logical: str) -> CatalogObject:
    return CATALOG.object(logical)


def test_new_cross_source_marts_are_cataloged_as_public_marts_views() -> None:
    for logical, location in (
        ("marts_voice_memos_recordings", ("marts_voice_memos", "recordings")),
        ("marts_voice_memos_transcript_segments", ("marts_voice_memos", "transcript_segments")),
        ("marts_messages_messages", ("marts_messages", "messages")),
    ):
        obj = _obj(logical)
        assert (obj.schema, obj.name) == location, logical
        assert obj.kind == "view", logical
        assert obj.layer == "marts", logical
        assert obj.discoverable and obj.query_access == "public", logical


def test_every_marts_schema_names_its_entry_point_relation() -> None:
    """A schema comment that says only "start with timeline" wastes the slot.

    The reader is already in ``marts_photos``; what they need next is which of
    its relations to read first.
    """
    for schema in CATALOG.schemas:
        if schema.layer != "marts":
            continue
        relations = [obj for obj in CATALOG.objects if obj.schema == schema.name]
        assert relations, schema.name
        assert any(
            f"{schema.name}.{obj.name}" in schema.comment for obj in relations
        ), f"{schema.name} comment names no relation in the schema: {schema.comment!r}"


def test_marts_entry_points_and_honest_limits_carry_relation_comments() -> None:
    """``obj_description`` was NULL for every marts relation before this.

    The three Plaid-only ``marts_finance`` passthroughs are the sharpest case:
    a domain-mart name promises cross-source and the SQL reads one source, so
    the comment has to say so.
    """
    for logical in (
        "marts_messages_messages",
        "marts_voice_memos_recordings",
        "clean_contacts",
        "clean_photos",
        "timeline_events",
        "apple_voice_memos_enrichments",
    ):
        assert _obj(logical).comment.strip(), logical

    for logical in (
        "marts_finance_investment_holdings",
        "marts_finance_investment_transactions",
        "marts_finance_liabilities",
    ):
        comment = _obj(logical).comment
        assert "Plaid" in comment, logical
        assert "base_plaid" in comment, logical


def test_catalog_comments_reach_postgres(warehouse: PostgresWarehouse) -> None:
    warehouse.ensure_apple_messages_tables()
    warehouse.ensure_whatsapp_tables()

    rel = relation("marts_messages_messages").with_namespace(warehouse.schema_namespace)
    comment = warehouse._query(
        "SELECT obj_description(to_regclass(%s), 'pg_class')",
        (f'"{rel.schema}"."{rel.name}"',),
    )[0][0]
    assert comment == _obj("marts_messages_messages").comment


# ---------------------------------------------------------------------------
# marts_voice_memos.recordings
# ---------------------------------------------------------------------------


@provisions_template
def _provision_voice_memos(wh: PostgresWarehouse) -> None:
    wh.ensure_apple_voice_memos_tables(backfill_content_hashes=False)
    wh.ensure_alice_voice_recordings_tables()
    wh.ensure_google_recorder_tables()


def _seed_voice_memos(wh: PostgresWarehouse) -> None:
    _provision_voice_memos(wh)

    wh.insert_apple_voice_memos_files(
        [
            _row(
                VOICE_MEMO_FILE_COLUMNS,
                account="zach",
                recording_id="rec-1",
                title="New Recording 3",
                filename="1.m4a",
                content_type="audio/mp4",
                content_sha256="sha-1",
                recorded_at=TS,
                # The uploader carries the app's own duration here.
                raw_metadata_json='{"recording": {"duration_seconds": 90.5}}',
                ingested_at=TS,
                sync_version=1,
            ),
            _row(
                VOICE_MEMO_FILE_COLUMNS,
                account="zach",
                recording_id="rec-2",
                title="Hand typed title",
                filename="2.m4a",
                content_type="audio/mp4",
                content_sha256="sha-2",
                recorded_at=TS,
                ingested_at=TS,
                sync_version=1,
            ),
        ]
    )
    # Two completed enrichments for one recording, plus a failed one for
    # another: the mart must expose the newest completed attempt, once.
    older = datetime(2026, 8, 2, tzinfo=UTC)
    newer = datetime(2026, 8, 3, tzinfo=UTC)
    wh.insert_apple_voice_memos_enrichments(
        [
            _row(
                VOICE_MEMO_ENRICHMENT_COLUMNS,
                source="apple_voice_memos",
                account="zach",
                recording_id="rec-1",
                content_sha256="sha-1",
                provider="agent",
                model="m",
                prompt_version="v1",
                status="completed",
                calendar_event_id="cal-old",
                calendar_confidence=0.4,
                title="Stale title",
                transcript="old transcript",
                summary="old summary",
                participants_json='["a"]',
                action_items_json="[]",
                created_at=older,
                sync_version=1,
            ),
            _row(
                VOICE_MEMO_ENRICHMENT_COLUMNS,
                source="apple_voice_memos",
                account="zach",
                recording_id="rec-1",
                content_sha256="sha-1",
                provider="agent",
                model="m",
                prompt_version="v2",
                status="completed",
                calendar_event_id="cal-1",
                calendar_confidence=0.9,
                title="Quarterly planning",
                transcript="new transcript",
                summary="new summary",
                participants_json='["a","b"]',
                action_items_json='[{"item":"ship it"}]',
                created_at=newer,
                sync_version=2,
            ),
            _row(
                VOICE_MEMO_ENRICHMENT_COLUMNS,
                source="apple_voice_memos",
                account="zach",
                recording_id="rec-2",
                content_sha256="sha-2",
                provider="agent",
                model="m",
                prompt_version="v2",
                status="error",
                error="boom",
                title="Never use me",
                created_at=newer,
                sync_version=2,
            ),
        ]
    )
    wh.insert_apple_voice_memos_transcription_runs(
        [
            _row(
                VOICE_MEMO_TRANSCRIPTION_RUN_COLUMNS,
                source="apple_voice_memos",
                account="zach",
                recording_id="rec-2",
                content_sha256="sha-2",
                provider="assemblyai",
                provider_transcript_id="tid-2",
                status="completed",
                transcript_text="run transcript",
                requested_at=TS,
                completed_at=TS,
                sync_version=1,
            )
        ]
    )
    wh.insert_apple_voice_memos_transcript_segments(
        [
            _row(
                VOICE_MEMO_TRANSCRIPT_SEGMENT_COLUMNS,
                source="apple_voice_memos",
                account="zach",
                recording_id="rec-1",
                provider="assemblyai",
                provider_transcript_id="tid-1",
                segment_index=0,
                speaker_label="A",
                start_ms=0,
                end_ms=1000,
                confidence=0.9,
                text="hello",
                created_at=TS,
                sync_version=1,
            ),
            _row(
                VOICE_MEMO_TRANSCRIPT_SEGMENT_COLUMNS,
                source="apple_voice_memos",
                account="zach",
                recording_id="rec-1",
                provider="assemblyai",
                provider_transcript_id="tid-1",
                segment_index=1,
                speaker_label="B",
                start_ms=60000,
                end_ms=61000,
                confidence=0.9,
                text="goodbye",
                created_at=TS,
                sync_version=1,
            ),
        ]
    )
    wh.insert_alice_voice_recordings(
        [
            _row(
                ALICE_VOICE_RECORDING_COLUMNS,
                account="zach",
                recording_id="alice-1",
                title="Standup",
                filename="standup.m4a",
                content_type="audio/mp4",
                content_sha256="sha-3",
                recorded_at=TS,
                duration_seconds=300,
                recording_page_url="https://example.invalid/r/alice-1",
                recovery_source="gmail",
                ingested_at=TS,
                sync_version=1,
            )
        ]
    )
    wh.insert_google_recorder_recordings(
        [
            _row(
                GOOGLE_RECORDER_RECORDING_COLUMNS,
                table="google_recorder_recordings",
                account="zach",
                recording_id="pixel-1",
                device="pichu",
                title="Jan 15 at 1:23 PM",
                recorded_at=TS,
                duration_seconds=4.35,
                location_name="Springfield Park",
                filename="pixel-1.m4a",
                extension=".m4a",
                content_type="audio/mp4",
                size_bytes=29742,
                content_sha256="sha-pixel-1",
                storage_backend="google_drive",
                storage_file_id="drive-pixel-1",
                raw_metadata_json="{}",
                ingested_at=TS,
                sync_version=1,
            )
        ]
    )


def test_voice_memo_mart_is_one_row_per_recording_across_both_sources(
    warehouse: PostgresWarehouse,
) -> None:
    _seed_voice_memos(warehouse)
    rows = _dicts(warehouse, "marts_voice_memos_recordings", "source, recording_id")

    assert [(row["source"], row["recording_id"]) for row in rows] == [
        ("alice_voice_recordings", "alice-1"),
        ("apple_voice_memos", "rec-1"),
        ("apple_voice_memos", "rec-2"),
        ("google_recorder", "pixel-1"),
    ]


def test_voice_memo_mart_drops_a_pixel_copy_of_an_iphone_memo(
    warehouse: PostgresWarehouse,
) -> None:
    """The Pixel's Recorder library holds the iPhone memos copied over in the
    phone migration. A Pixel file with the same bytes as an iPhone memo is the
    same recording: it must not be transcribed again or land twice."""
    _seed_voice_memos(warehouse)
    warehouse.insert_google_recorder_recordings(
        [
            _row(
                GOOGLE_RECORDER_RECORDING_COLUMNS,
                table="google_recorder_recordings",
                account="zach",
                recording_id="pixel-copy-of-rec-1",
                device="pichu",
                title="Copied from the iPhone",
                recorded_at=TS,
                duration_seconds=60,
                filename="rec-1.m4a",
                extension=".m4a",
                content_type="audio/mp4",
                size_bytes=1000,
                content_sha256="sha-1",
                storage_backend="google_drive",
                storage_file_id="drive-pixel-copy",
                raw_metadata_json="{}",
                ingested_at=TS,
                sync_version=1,
            )
        ]
    )
    rows = _dicts(warehouse, "marts_voice_memos_recordings", "source, recording_id")

    assert [(row["source"], row["recording_id"]) for row in rows] == [
        ("alice_voice_recordings", "alice-1"),
        ("apple_voice_memos", "rec-1"),
        ("apple_voice_memos", "rec-2"),
        ("google_recorder", "pixel-1"),
    ]


def test_voice_memo_mart_keeps_the_first_copy_of_identical_audio_whatever_its_source(
    warehouse: PostgresWarehouse,
) -> None:
    """Identity is the bytes, not a source pairing: when the copy ingested
    first came through the Pixel, the later iPhone file with the same bytes is
    the duplicate. A recording with no hash is never collapsed."""
    _seed_voice_memos(warehouse)
    earlier = TS - timedelta(days=1)
    warehouse.insert_google_recorder_recordings(
        [
            _row(
                GOOGLE_RECORDER_RECORDING_COLUMNS,
                table="google_recorder_recordings",
                account="zach",
                recording_id=recording_id,
                device="pichu",
                title="Pixel recording",
                recorded_at=TS,
                duration_seconds=60,
                filename=f"{recording_id}.m4a",
                extension=".m4a",
                content_type="audio/mp4",
                size_bytes=1000,
                content_sha256=sha,
                storage_backend="google_drive",
                storage_file_id=f"drive-{recording_id}",
                raw_metadata_json="{}",
                ingested_at=earlier,
                sync_version=1,
            )
            for recording_id, sha in (("pixel-first-copy-of-rec-2", "sha-2"), ("pixel-unhashed", ""))
        ]
    )
    rows = _dicts(warehouse, "marts_voice_memos_recordings", "source, recording_id")

    assert [(row["source"], row["recording_id"]) for row in rows] == [
        ("alice_voice_recordings", "alice-1"),
        ("apple_voice_memos", "rec-1"),
        ("google_recorder", "pixel-1"),
        ("google_recorder", "pixel-first-copy-of-rec-2"),
        ("google_recorder", "pixel-unhashed"),
    ]


def test_voice_memo_mart_never_collapses_two_empty_recordings(
    warehouse: PostgresWarehouse,
) -> None:
    """Empty bytes are not an identity: the SHA-256 of nothing is one value.

    Zero-byte memos (iCloud stubs) shared that hash and read as one recording
    in the mart.
    """
    _seed_voice_memos(warehouse)
    empty_sha = hashlib.sha256(b"").hexdigest()
    warehouse.insert_google_recorder_recordings(
        [
            _row(
                GOOGLE_RECORDER_RECORDING_COLUMNS,
                table="google_recorder_recordings",
                account="zach",
                recording_id=recording_id,
                device="pichu",
                title="Empty",
                recorded_at=TS,
                duration_seconds=0,
                filename=f"{recording_id}.m4a",
                extension=".m4a",
                content_type="audio/mp4",
                size_bytes=0,
                content_sha256=empty_sha,
                raw_metadata_json="{}",
                ingested_at=TS,
                sync_version=1,
            )
            for recording_id in ("empty-a", "empty-b")
        ]
    )
    rows = _dicts(warehouse, "marts_voice_memos_recordings", "source, recording_id")

    assert [(row["source"], row["recording_id"]) for row in rows if row["source"] == "google_recorder"] == [
        ("google_recorder", "empty-a"),
        ("google_recorder", "empty-b"),
        ("google_recorder", "pixel-1"),
    ]


def test_voice_memo_mart_carries_a_pixel_recording_like_any_other(
    warehouse: PostgresWarehouse,
) -> None:
    """Google Recorder on the Pixel is the fourth voice source, and the mart is
    what transcription and enrichment read, so a Pixel memo is transcribed and
    enriched by the existing passes the moment its row lands."""
    _seed_voice_memos(warehouse)
    pixel = next(
        row
        for row in _dicts(warehouse, "marts_voice_memos_recordings")
        if row["source"] == "google_recorder"
    )
    assert pixel["title"] == "Jan 15 at 1:23 PM"
    assert pixel["recorded_at"] == TS
    # Recorder stores milliseconds; the mart keeps the fraction.
    assert float(pixel["duration_seconds"]) == 4.35
    assert pixel["storage_file_id"] == "drive-pixel-1"
    assert pixel["size_bytes"] == 29742
    assert pixel["is_deleted"] == 0
    assert pixel["recording_url"] is None
    assert pixel["transcript"] is None


def _screenshot(wh: PostgresWarehouse, device: str, captured_at: datetime, file_id: str) -> None:
    wh._command(
        """
        INSERT INTO @screen_timelapse_screenshots (device, captured_at, display_index,
            source_filename, content_sha256, mime_type, size_bytes, storage_backend,
            storage_key, storage_file_id, storage_url, ingested_at)
        VALUES (%s, %s, 1, %s, %s, 'image/webp', 1000, 'google_drive', %s, %s, '', %s)
        """,
        (device, captured_at, f"{file_id}.webp", f"sha-{file_id}", f"key-{file_id}", file_id, TS),
    )


def _pixel_recording(wh: PostgresWarehouse, recording_id: str, recorded_at: datetime) -> None:
    wh.insert_google_recorder_recordings(
        [
            _row(
                GOOGLE_RECORDER_RECORDING_COLUMNS,
                table="google_recorder_recordings",
                account="zach",
                recording_id=recording_id,
                device="pichu",
                recorded_at=recorded_at,
                content_sha256=f"sha-{recording_id}",
                raw_metadata_json="{}",
                ingested_at=TS,
                sync_version=1,
            )
        ]
    )


def test_a_pixel_memo_carries_the_screenshot_taken_as_it_started(
    warehouse: PostgresWarehouse,
) -> None:
    """Holding volume up on pichu screenshots the main screen while Recorder
    starts on its hidden display, and the frame's stamp is whole seconds. On
    the first live tests (2026-11-19 22:38 and 22:52 ET) the stamp read 0.10
    and 0.14 s after Recorder's created_time, so the newest pichu frame from
    15 s before the start to 2 s after it is what Zach was looking at; a later
    frame, another device's, or an older one is not."""
    warehouse.ensure_google_recorder_tables()
    _pixel_recording(warehouse, "with-shot", TS)
    _pixel_recording(warehouse, "without-shot", TS + timedelta(hours=1))
    # A recording with no known start is the epoch, and matches nothing.
    _pixel_recording(warehouse, "no-start", EPOCH)
    _screenshot(warehouse, "pichu", TS - timedelta(seconds=40), "periodic-old")
    _screenshot(warehouse, "pichu", TS - timedelta(seconds=2), "memo-start")
    _screenshot(warehouse, "pichu", TS - timedelta(seconds=9), "periodic-recent")
    _screenshot(warehouse, "pichu", TS + timedelta(seconds=3), "too-late")
    # The live case: Recorder's created_time has milliseconds, the stamp none.
    live_start = TS + timedelta(hours=2) - timedelta(milliseconds=135)
    _pixel_recording(warehouse, "stamp-after-start", live_start)
    _screenshot(warehouse, "pichu", TS + timedelta(hours=2), "live-gesture")
    _screenshot(warehouse, "crobat", TS - timedelta(seconds=1), "the-mac")
    _screenshot(warehouse, "pichu", EPOCH, "epoch-frame")
    _screenshot(
        warehouse, "pichu", TS + timedelta(hours=1) - timedelta(seconds=16), "too-early"
    )

    rows = _dicts(warehouse, "marts_voice_memos_start_screenshots", "recording_id")
    assert [(r["recording_id"], r["storage_file_id"]) for r in rows] == [
        ("stamp-after-start", "live-gesture"),
        ("with-shot", "memo-start"),
    ]
    assert float(rows[0]["seconds_before_start"]) == -0.135
    row = rows[1]
    assert row["source"] == "google_recorder"
    assert row["account"] == "zach"
    assert row["device"] == "pichu"
    assert row["recorded_at"] == TS
    assert row["captured_at"] == TS - timedelta(seconds=2)
    assert float(row["seconds_before_start"]) == 2.0
    assert row["mime_type"] == "image/webp"
    assert row["storage_backend"] == "google_drive"
    assert row["storage_key"] == "key-memo-start"
    assert row["content_sha256"] == "sha-memo-start"
    # The memo itself is untouched: a memo with no screenshot is an ordinary memo.
    ids = {r["recording_id"] for r in _dicts(warehouse, "marts_voice_memos_recordings")}
    assert {"with-shot", "without-shot", "no-start"} <= ids


def test_voice_memo_mart_resolves_the_latest_completed_enrichment_once(
    warehouse: PostgresWarehouse,
) -> None:
    """802 enrichment rows cover 597 recordings; the mart owns the DISTINCT ON.

    Before this the de-duplication was copy-pasted into the timeline adapter and
    both marts_calendar views, so a change to the tie-break had three homes.
    """
    _seed_voice_memos(warehouse)
    by_id = {
        (row["source"], row["recording_id"]): row
        for row in _dicts(warehouse, "marts_voice_memos_recordings")
    }

    enriched = by_id[("apple_voice_memos", "rec-1")]
    assert enriched["title"] == "Quarterly planning"
    assert enriched["summary"] == "new summary"
    assert enriched["transcript"] == "new transcript"
    assert enriched["calendar_event_id"] == "cal-1"
    assert enriched["enrichment_prompt_version"] == "v2"
    assert enriched["duration_seconds"] == 90.5

    # An enrichment that failed is not an enrichment: rec-2 keeps its own title
    # and falls back to the transcription run for text.
    unenriched = by_id[("apple_voice_memos", "rec-2")]
    assert unenriched["title"] == "Hand typed title"
    assert unenriched["summary"] is None
    assert unenriched["calendar_event_id"] is None
    assert unenriched["transcript"] == "run transcript"


def test_voice_memo_mart_emits_null_where_a_source_has_no_equivalent(
    warehouse: PostgresWarehouse,
) -> None:
    _seed_voice_memos(warehouse)
    alice = next(
        row
        for row in _dicts(warehouse, "marts_voice_memos_recordings")
        if row["source"] == "alice_voice_recordings"
    )
    assert alice["title"] == "Standup"
    assert alice["duration_seconds"] == 300
    assert alice["recording_url"] == "https://example.invalid/r/alice-1"
    # NULL because nothing has enriched THIS recording yet -- not because the
    # source is structurally excluded. The mart used to hardcode NULL for the
    # whole Alice branch, and both enrichment passes scanned
    # base_apple_voice_memos.files, so the NULLs were self-fulfilling:
    # 53 recordings, 0 transcripts, 0 summaries, every registry green.
    for column in (
        "summary",
        "transcript",
        "participants_json",
        "action_items_json",
        "calendar_event_id",
        "calendar_confidence",
        "enriched_at",
    ):
        assert alice[column] is None, column


def test_voice_memo_mart_surfaces_a_second_sources_transcript_and_summary(
    warehouse: PostgresWarehouse,
) -> None:
    """The defect that made this contract necessary, as a test.

    Enrichment output is keyed by source, so a non-Apple recording's transcript
    and summary reach the mart through exactly the same columns Apple's do. If
    the union ever hardcodes NULL for a branch again, this fails.
    """
    _seed_voice_memos(warehouse)
    warehouse.insert_apple_voice_memos_transcription_runs(
        [
            _row(
                VOICE_MEMO_TRANSCRIPTION_RUN_COLUMNS,
                source="alice_voice_recordings",
                account="zach",
                recording_id="alice-1",
                content_sha256="sha-3",
                provider="assemblyai",
                status="completed",
                transcript_text="alice run transcript",
                requested_at=TS,
                completed_at=TS,
                sync_version=1,
            )
        ]
    )
    warehouse.insert_apple_voice_memos_enrichments(
        [
            _row(
                VOICE_MEMO_ENRICHMENT_COLUMNS,
                source="alice_voice_recordings",
                account="zach",
                recording_id="alice-1",
                content_sha256="sha-3",
                provider="agent",
                model="m",
                prompt_version="v2",
                status="completed",
                title="Morning walk debrief",
                transcript="alice enriched transcript",
                summary="alice summary",
                created_at=TS,
                sync_version=1,
            )
        ]
    )

    rows = {
        (row["source"], row["recording_id"]): row
        for row in _dicts(warehouse, "marts_voice_memos_recordings")
    }
    alice = rows[("alice_voice_recordings", "alice-1")]
    assert alice["title"] == "Morning walk debrief"
    assert alice["summary"] == "alice summary"
    assert alice["transcript"] == "alice enriched transcript"
    assert alice["transcript_provider"] == "assemblyai"
    assert alice["transcribed_at"] == TS

    # Same recording_id in another source must not borrow this one's work.
    assert rows[("apple_voice_memos", "rec-1")]["summary"] == "new summary"


def test_derived_voice_tables_are_keyed_by_source(
    warehouse: PostgresWarehouse,
) -> None:
    """Two sources can hold the same recording_id without colliding.

    Before ``source`` joined the key, a second voice source's transcription run
    upserted onto the Apple run for the same (account, recording_id, provider)
    -- so the domain could not have stored a second source's transcript even if
    something had produced one.
    """
    warehouse.ensure_apple_voice_memos_tables(backfill_content_hashes=False)
    for source, text in (
        ("apple_voice_memos", "apple text"),
        ("alice_voice_recordings", "alice text"),
    ):
        warehouse.insert_apple_voice_memos_transcription_runs(
            [
                _row(
                    VOICE_MEMO_TRANSCRIPTION_RUN_COLUMNS,
                    source=source,
                    account="zach",
                    recording_id="shared-id",
                    provider="assemblyai",
                    status="completed",
                    transcript_text=text,
                    requested_at=TS,
                    completed_at=TS,
                    sync_version=1,
                )
            ]
        )
    rows = warehouse._query(
        "SELECT source, transcript_text FROM @apple_voice_memos_transcription_runs "
        "WHERE recording_id = 'shared-id' ORDER BY source"
    )
    assert rows == [
        ("alice_voice_recordings", "alice text"),
        ("apple_voice_memos", "apple text"),
    ]


def test_voice_memo_transcript_segments_carry_recording_context(
    warehouse: PostgresWarehouse,
) -> None:
    _seed_voice_memos(warehouse)
    rows = _dicts(warehouse, "marts_voice_memos_transcript_segments", "recording_id, segment_index")
    assert [row["text"] for row in rows] == ["hello", "goodbye"]
    assert {row["recording_title"] for row in rows} == {"Quarterly planning"}
    # spoken_at turns a millisecond offset into a real wall-clock instant.
    assert rows[1]["spoken_at"] == TS.replace(minute=1)


def test_voice_memo_marts_name_the_speech_model_that_transcribed_each_recording(
    warehouse: PostgresWarehouse,
) -> None:
    """Which AssemblyAI model produced a transcript is an answerable question.

    transcription_runs.model has stored speech_model_used since the first run,
    but neither read mart exposed it, so a question like "which model labelled
    the speakers on this recording?" was answered "the warehouse doesn't
    record it". The recording mart names the model and transcript id of the
    transcript it serves, and every segment names the model that produced it.
    """
    _seed_voice_memos(warehouse)
    warehouse.insert_apple_voice_memos_transcription_runs(
        [
            _row(
                VOICE_MEMO_TRANSCRIPTION_RUN_COLUMNS,
                source="apple_voice_memos",
                account="zach",
                recording_id="rec-1",
                content_sha256="sha-1",
                provider="assemblyai",
                provider_transcript_id="tid-1",
                model="universal-3-5-pro",
                status="completed",
                transcript_text="run transcript",
                requested_at=TS,
                completed_at=TS,
                sync_version=1,
            )
        ]
    )

    recordings = {
        row["recording_id"]: row
        for row in _dicts(warehouse, "marts_voice_memos_recordings")
        if row["source"] == "apple_voice_memos"
    }
    assert recordings["rec-1"]["transcript_model"] == "universal-3-5-pro"
    assert recordings["rec-1"]["provider_transcript_id"] == "tid-1"
    # A run that stored no model reads NULL, not an empty string.
    assert recordings["rec-2"]["transcript_model"] is None
    assert recordings["rec-2"]["provider_transcript_id"] == "tid-2"

    segments = _dicts(warehouse, "marts_voice_memos_transcript_segments", "recording_id, segment_index")
    assert [row["transcript_model"] for row in segments] == ["universal-3-5-pro", "universal-3-5-pro"]


def test_a_segment_from_a_superseded_transcript_does_not_borrow_the_new_runs_model(
    warehouse: PostgresWarehouse,
) -> None:
    _seed_voice_memos(warehouse)
    warehouse.insert_apple_voice_memos_transcription_runs(
        [
            _row(
                VOICE_MEMO_TRANSCRIPTION_RUN_COLUMNS,
                source="apple_voice_memos",
                account="zach",
                recording_id="rec-1",
                content_sha256="sha-1",
                provider="assemblyai",
                provider_transcript_id="tid-newer",
                model="universal-3-5-pro",
                status="completed",
                requested_at=TS,
                completed_at=TS,
                sync_version=1,
            )
        ]
    )
    segments = _dicts(warehouse, "marts_voice_memos_transcript_segments", "recording_id, segment_index")
    assert [row["transcript_model"] for row in segments] == [None, None]


def test_untranscribed_candidates_carry_the_recording_duration(
    warehouse: PostgresWarehouse,
) -> None:
    """The speaker ceiling is chosen per recording, so the duration must reach the runner."""
    _seed_voice_memos(warehouse)
    warehouse.insert_apple_voice_memos_files(
        [
            _row(
                VOICE_MEMO_FILE_COLUMNS,
                account="zach",
                recording_id="rec-long",
                filename="long.m4a",
                content_type="audio/mp4",
                content_sha256="sha-long",
                size_bytes=1000,
                recorded_at=TS,
                raw_metadata_json='{"recording": {"duration_seconds": 20394.5}}',
                ingested_at=TS,
                sync_version=1,
            )
        ]
    )

    candidates = {
        row["recording_id"]: row
        for row in warehouse.load_untranscribed_voice_recordings(provider="assemblyai", limit=50)
    }
    assert float(candidates["rec-long"]["duration_seconds"]) == 20394.5


def test_replacing_a_recordings_segments_drops_the_superseded_transcripts_segments(
    warehouse: PostgresWarehouse,
) -> None:
    """A re-transcription with fewer segments must not leave the old tail behind.

    Segments are keyed by segment_index, so an upsert of a 3-segment transcript
    over a 585-segment one would leave segments 3..584 of the old transcript in
    place -- and the enrichment agent reads every segment for the recording.
    """
    _seed_voice_memos(warehouse)
    warehouse.replace_voice_recording_transcript_segments(
        source="apple_voice_memos",
        account="zach",
        recording_id="rec-1",
        provider="assemblyai",
        provider_transcript_id="tid-new",
        rows=[
            _row(
                VOICE_MEMO_TRANSCRIPT_SEGMENT_COLUMNS,
                source="apple_voice_memos",
                account="zach",
                recording_id="rec-1",
                provider="assemblyai",
                provider_transcript_id="tid-new",
                segment_index=0,
                speaker_label="C",
                start_ms=0,
                end_ms=500,
                confidence=0.95,
                text="fresh",
                created_at=TS,
                sync_version=2,
            )
        ],
    )

    rows = warehouse._query(
        "SELECT segment_index, provider_transcript_id, text FROM @apple_voice_memos_transcript_segments "
        "WHERE recording_id = 'rec-1' ORDER BY segment_index"
    )
    assert rows == [(0, "tid-new", "fresh")]


def test_a_recording_transcribed_again_after_its_enrichment_is_enriched_again(
    warehouse: PostgresWarehouse,
) -> None:
    """Re-transcription flows on to enrichment without a prompt-version bump.

    The enrichment was keyed only by the audio's hash, so a better transcript of
    the same audio left the summary, speakers and participants built from the
    old one forever.
    """
    from personal_data_warehouse.apple_voice_memos_enrichment import load_enrichment_candidates

    _seed_voice_memos(warehouse)

    def candidates() -> set[str]:
        return {
            row["recording_id"]
            for row in load_enrichment_candidates(
                warehouse, provider="agent", prompt_version="v2", limit=None, max_error_attempts=0
            )
        }

    def transcribe(completed_at: datetime) -> None:
        warehouse.insert_apple_voice_memos_transcription_runs(
            [
                _row(
                    VOICE_MEMO_TRANSCRIPTION_RUN_COLUMNS,
                    source="apple_voice_memos",
                    account="zach",
                    recording_id="rec-1",
                    content_sha256="sha-1",
                    provider="assemblyai",
                    provider_transcript_id="tid-1",
                    status="completed",
                    transcript_text="run transcript",
                    requested_at=completed_at,
                    completed_at=completed_at,
                    sync_version=int(completed_at.timestamp()),
                )
            ]
        )

    # rec-1's newest enrichment was created 2026-08-03; a transcript from
    # before it is the one it consumed.
    transcribe(datetime(2026, 8, 1, tzinfo=UTC))
    assert "rec-1" not in candidates()

    transcribe(datetime(2026, 10, 4, tzinfo=UTC))
    assert "rec-1" in candidates()


def test_attachment_enrichments_record_the_speech_model(
    warehouse: PostgresWarehouse,
) -> None:
    from personal_data_warehouse.schema import ATTACHMENT_ENRICHMENT_COLUMNS

    warehouse.ensure_file_attachment_enrichment_tables()
    warehouse.insert_attachment_enrichments(
        [
            _row(
                ATTACHMENT_ENRICHMENT_COLUMNS,
                content_sha256="audio-sha",
                ai_provider="agent_codex",
                ai_model="",
                ai_prompt_version="apple-messages-audio-agent-v1",
                transcription_model="universal-3-5-pro",
                updated_at=TS,
                sync_version=1,
            )
        ]
    )
    rows = warehouse._query(
        "SELECT transcription_model FROM @file_attachment_enrichments WHERE content_sha256 = 'audio-sha'"
    )
    assert rows == [("universal-3-5-pro",)]

    # A warehouse created before the column existed gains it on the next ensure.
    warehouse._command("ALTER TABLE @file_attachment_enrichments DROP COLUMN transcription_model")
    warehouse.ensure_file_attachment_enrichment_tables()
    assert "transcription_model" in _columns(warehouse, "file_attachment_enrichments")


def test_calendar_transcript_views_read_the_voice_memo_mart(
    warehouse: PostgresWarehouse,
) -> None:
    """The calendar views must not re-derive "latest enrichment" themselves."""
    _seed_voice_memos(warehouse)
    warehouse.ensure_calendar_tables()
    warehouse.insert_calendar_events(
        [
            _row(
                CALENDAR_EVENT_COLUMNS,
                account="zach",
                calendar_id="primary",
                event_id="cal-1",
                status="confirmed",
                summary="Planning",
                start_at=TS,
                end_at=TS,
                organizer_email="zach@example.invalid",
                html_link="https://example.invalid/e",
                synced_at=TS,
                sync_version=1,
            )
        ]
    )
    warehouse._ensure_clean_calendar_transcript_views_if_possible()

    matched = _dicts(warehouse, "clean_calendar_with_transcripts")
    assert [(row["event_id"], row["recording_id"]) for row in matched] == [("cal-1", "rec-1")]
    assert matched[0]["summary"] == "new summary"

    unmatched = _dicts(warehouse, "clean_transcripts_no_calendar_match")
    assert [row["recording_id"] for row in unmatched] == []
    assert matched[0]["recording_source"] == "apple_voice_memos"


def test_calendar_voice_memo_views_cover_every_voice_source(
    warehouse: PostgresWarehouse,
) -> None:
    """Both calendar views read every enriched recording in the voice mart.

    They once kept only `source = 'apple_voice_memos'`, so Pixel, Alice and
    Apple Notes recordings never reached a meeting. One meeting recorded on two
    devices is one row per recording, keyed by (event_id, recording_source,
    recording_account, recording_id): picking one would drop a transcript.
    """
    _seed_voice_memos(warehouse)
    warehouse.insert_apple_voice_memos_enrichments(
        [
            _row(
                VOICE_MEMO_ENRICHMENT_COLUMNS,
                source=source,
                account="zach",
                recording_id=recording_id,
                content_sha256=sha,
                provider="agent",
                model="m",
                prompt_version="v2",
                status="completed",
                calendar_event_id=event_id,
                calendar_confidence=confidence,
                title=f"{source} title",
                transcript=f"{source} transcript",
                summary=f"{source} summary",
                participants_json="[]",
                action_items_json="[]",
                created_at=TS,
                sync_version=1,
            )
            for source, recording_id, sha, event_id, confidence in (
                ("google_recorder", "pixel-1", "sha-pixel-1", "cal-1", 0.8),
                ("alice_voice_recordings", "alice-1", "sha-3", "", 0.0),
            )
        ]
    )
    warehouse.ensure_calendar_tables()
    warehouse.insert_calendar_events(
        [
            _row(
                CALENDAR_EVENT_COLUMNS,
                account="zach",
                calendar_id="primary",
                event_id="cal-1",
                status="confirmed",
                summary="Planning",
                start_at=TS,
                end_at=TS,
                organizer_email="zach@example.invalid",
                html_link="https://example.invalid/e",
                synced_at=TS,
                sync_version=1,
            )
        ]
    )
    warehouse._ensure_clean_calendar_transcript_views_if_possible()

    matched = _dicts(warehouse, "clean_calendar_with_transcripts", "recording_source, recording_id")
    assert [
        (row["event_id"], row["recording_source"], row["recording_id"], row["transcript"])
        for row in matched
    ] == [
        ("cal-1", "apple_voice_memos", "rec-1", "new transcript"),
        ("cal-1", "google_recorder", "pixel-1", "google_recorder transcript"),
    ]

    unmatched = _dicts(warehouse, "clean_transcripts_no_calendar_match", "source, recording_id")
    assert [(row["source"], row["recording_id"], row["calendar_match_issue"]) for row in unmatched] == [
        ("alice_voice_recordings", "alice-1", "no_calendar_event_id"),
    ]

    # Neither definition may narrow the mart back to one source.
    for view in ("clean_calendar_with_transcripts", "clean_transcripts_no_calendar_match"):
        (definition,) = warehouse._query(
            f"SELECT pg_get_viewdef('{warehouse.sql_relation(view)}'::regclass)"
        )[0]
        assert "'apple_voice_memos'" not in definition, view


# ---------------------------------------------------------------------------
# marts_messages.messages
# ---------------------------------------------------------------------------


def _landed_memo(
    wh: PostgresWarehouse,
    recording_id: str,
    *,
    ended_ago: timedelta,
    duration_seconds: float,
    delivery_seconds: float,
    landing_seconds: float | None,
) -> None:
    """An Apple memo that reached the Mac delivery_seconds after it ended and
    had a transcript landing_seconds after that (None: not transcribed)."""
    now = datetime.now(tz=UTC)
    ended = now - ended_ago
    recorded = ended - timedelta(seconds=duration_seconds)
    arrived = ended + timedelta(seconds=delivery_seconds)
    wh.insert_apple_voice_memos_files(
        [
            _row(
                VOICE_MEMO_FILE_COLUMNS,
                account="zach",
                recording_id=recording_id,
                filename=f"{recording_id}.m4a",
                content_type="audio/mp4",
                content_sha256=f"sha-{recording_id}",
                size_bytes=1000,
                recorded_at=recorded,
                file_created_at=arrived,
                raw_metadata_json=f'{{"recording": {{"duration_seconds": {duration_seconds}}}}}',
                ingested_at=arrived,
                sync_version=1,
            )
        ]
    )
    if landing_seconds is None:
        return
    wh.insert_apple_voice_memos_transcription_runs(
        [
            _row(
                VOICE_MEMO_TRANSCRIPTION_RUN_COLUMNS,
                source="apple_voice_memos",
                account="zach",
                recording_id=recording_id,
                content_sha256=f"sha-{recording_id}",
                provider="assemblyai",
                provider_transcript_id=f"tid-{recording_id}",
                status="completed",
                transcript_text="hello",
                requested_at=arrived,
                completed_at=arrived + timedelta(seconds=landing_seconds),
                sync_version=1,
            )
        ]
    )


def test_recording_ids_by_audio_sha_skip_empty_and_deleted_audio(warehouse: PostgresWarehouse) -> None:
    _provision_voice_memos(warehouse)
    rows = [
        ("a", "sha-1", 10, 0),
        ("b", "sha-1", 10, 0),
        ("c", "sha-2", 0, 0),
        ("d", "sha-3", 10, 1),
    ]
    warehouse.insert_apple_voice_memos_files(
        [
            _row(VOICE_MEMO_FILE_COLUMNS, account="zach", recording_id=rid, content_sha256=sha,
                 size_bytes=size, is_deleted=deleted, recorded_at=TS, ingested_at=TS, sync_version=1)
            for rid, sha, size, deleted in rows
        ]
    )
    assert warehouse.load_apple_voice_memo_recording_ids_by_sha(["sha-1", "sha-2", "sha-3", ""]) == {
        ("zach", "sha-1"): ["a", "b"],
    }


def _landing(wh: PostgresWarehouse, source: str = "apple_voice_memos") -> dict:
    rows = {row["source"]: row for row in _dicts(wh, "marts_ops_voice_memo_landing_health")}
    return rows[source]


def _landed_pixel_memo(
    wh: PostgresWarehouse,
    recording_id: str,
    *,
    ended_ago: timedelta,
    duration_seconds: float,
    upload_seconds: float,
    transcript_seconds: float | None,
) -> None:
    """A Pixel Recorder memo whose row landed upload_seconds after it ended and
    whose transcript was stored transcript_seconds after it ended."""
    now = datetime.now(tz=UTC)
    ended = now - ended_ago
    recorded = ended - timedelta(seconds=duration_seconds)
    wh.insert_google_recorder_recordings(
        [
            _row(
                GOOGLE_RECORDER_RECORDING_COLUMNS,
                table="google_recorder_recordings",
                account="zach",
                recording_id=recording_id,
                filename=f"{recording_id}.m4a",
                content_type="audio/mp4",
                content_sha256=f"sha-{recording_id}",
                size_bytes=1000,
                recorded_at=recorded,
                duration_seconds=duration_seconds,
                raw_metadata_json="{}",
                ingested_at=ended + timedelta(seconds=upload_seconds),
                sync_version=1,
            )
        ]
    )
    if transcript_seconds is None:
        return
    wh.insert_apple_voice_memos_transcription_runs(
        [
            _row(
                VOICE_MEMO_TRANSCRIPTION_RUN_COLUMNS,
                source="google_recorder",
                account="zach",
                recording_id=recording_id,
                content_sha256=f"sha-{recording_id}",
                provider="assemblyai",
                provider_transcript_id=f"tid-{recording_id}",
                status="completed",
                transcript_text="hello",
                requested_at=ended + timedelta(seconds=upload_seconds),
                completed_at=ended + timedelta(seconds=transcript_seconds),
                sync_version=1,
            )
        ]
    )


def test_voice_memo_landing_health_judges_a_pixel_memo_from_the_end_of_the_recording(
    warehouse: PostgresWarehouse,
) -> None:
    """On the Pixel the uploader is PDW's own, on the phone itself: no third
    party carries the file anywhere, so every second from the end of the
    recording to the stored transcript is PDW's and is judged against the
    same 30 s p50. There is no device-delivery leg to report beside it."""
    warehouse.ensure_google_recorder_tables()
    _landed_pixel_memo(warehouse, "p-1", ended_ago=timedelta(hours=1), duration_seconds=8, upload_seconds=9, transcript_seconds=22)
    _landed_pixel_memo(warehouse, "p-2", ended_ago=timedelta(hours=2), duration_seconds=40, upload_seconds=12, transcript_seconds=26)
    _landed_pixel_memo(warehouse, "p-3", ended_ago=timedelta(hours=3), duration_seconds=4.35, upload_seconds=6, transcript_seconds=18)

    row = _landing(warehouse, "google_recorder")
    assert row["short_recordings_7d"] == 3
    assert float(row["pdw_landing_p50_seconds"]) == 22.0
    assert float(row["end_to_transcript_p50_seconds"]) == 22.0
    assert row["device_delivery_p50_seconds"] is None
    assert row["status"] == "ok"

    _landed_pixel_memo(warehouse, "p-slow-1", ended_ago=timedelta(minutes=50), duration_seconds=8, upload_seconds=200, transcript_seconds=240)
    _landed_pixel_memo(warehouse, "p-slow-2", ended_ago=timedelta(minutes=40), duration_seconds=8, upload_seconds=200, transcript_seconds=250)
    _landed_pixel_memo(warehouse, "p-slow-3", ended_ago=timedelta(minutes=30), duration_seconds=8, upload_seconds=200, transcript_seconds=260)
    assert _landing(warehouse, "google_recorder")["status"] == "attention"


def test_voice_memo_landing_health_counts_a_pixel_memo_with_no_transcript_as_stuck(
    warehouse: PostgresWarehouse,
) -> None:
    warehouse.ensure_google_recorder_tables()
    _landed_pixel_memo(warehouse, "p-ok", ended_ago=timedelta(hours=1), duration_seconds=8, upload_seconds=9, transcript_seconds=22)
    _landed_pixel_memo(warehouse, "p-stuck", ended_ago=timedelta(minutes=30), duration_seconds=8, upload_seconds=9, transcript_seconds=None)
    row = _landing(warehouse, "google_recorder")
    assert row["stuck_untranscribed"] == 1
    assert row["status"] == "failing"


def test_voice_memo_landing_health_splits_icloud_delivery_from_pdws_own_landing(
    warehouse: PostgresWarehouse,
) -> None:
    """A short memo should be a searchable transcript ~30 s after it reaches the Mac.

    Measured 2026-10-16: end of recording to transcript p50 9 min, nearly all
    of it schedule waits inside PDW. iCloud's phone-to-Mac delivery (p50 17 s,
    p90 10 min for short memos) is Apple's and is reported beside PDW's part,
    never folded into the status, so a slow iCloud day cannot hide a slow PDW.
    """
    _provision_voice_memos(warehouse)
    _landed_memo(warehouse, "fast-1", ended_ago=timedelta(hours=2), duration_seconds=12, delivery_seconds=20, landing_seconds=25)
    _landed_memo(warehouse, "fast-2", ended_ago=timedelta(hours=3), duration_seconds=30, delivery_seconds=600, landing_seconds=20)
    # Recorded on the Mac itself: the file is born when recording STARTS, so
    # PDW's clock starts at the end of the recording, not the file's birth.
    _landed_memo(warehouse, "mac", ended_ago=timedelta(hours=4), duration_seconds=60, delivery_seconds=-60, landing_seconds=15)
    # A long memo is reported, but the target is judged on short ones.
    _landed_memo(warehouse, "long", ended_ago=timedelta(hours=5), duration_seconds=3600, delivery_seconds=120, landing_seconds=300)
    # Older than the window.
    _landed_memo(warehouse, "old", ended_ago=timedelta(days=9), duration_seconds=10, delivery_seconds=5, landing_seconds=9999)

    row = _landing(warehouse)
    assert row["recordings_7d"] == 4
    assert row["short_recordings_7d"] == 3
    assert float(row["pdw_landing_p50_seconds"]) == 20.0
    assert float(row["device_delivery_p50_seconds"]) == 20.0
    assert float(row["target_p50_seconds"]) == 30
    assert row["status"] == "ok"

    _landed_memo(warehouse, "slow-1", ended_ago=timedelta(hours=1), duration_seconds=10, delivery_seconds=5, landing_seconds=200)
    _landed_memo(warehouse, "slow-2", ended_ago=timedelta(hours=1, minutes=5), duration_seconds=10, delivery_seconds=5, landing_seconds=210)
    _landed_memo(warehouse, "slow-3", ended_ago=timedelta(hours=1, minutes=10), duration_seconds=10, delivery_seconds=5, landing_seconds=220)
    row = _landing(warehouse)
    assert float(row["pdw_landing_p50_seconds"]) > 30
    assert row["status"] == "attention"


def test_voice_memo_landing_health_counts_a_memo_still_waiting_for_its_transcript(
    warehouse: PostgresWarehouse,
) -> None:
    _provision_voice_memos(warehouse)
    _landed_memo(warehouse, "ok", ended_ago=timedelta(hours=1), duration_seconds=12, delivery_seconds=20, landing_seconds=25)
    _landed_memo(warehouse, "stuck", ended_ago=timedelta(minutes=30), duration_seconds=12, delivery_seconds=20, landing_seconds=None)

    row = _landing(warehouse)
    assert row["stuck_untranscribed"] == 1
    assert row["status"] == "failing", "a short memo with no transcript after ten minutes is not slow, it is stuck"


def test_voice_memo_landing_health_is_quiet_with_no_recent_short_memo(warehouse: PostgresWarehouse) -> None:
    _provision_voice_memos(warehouse)
    _landed_memo(warehouse, "long", ended_ago=timedelta(hours=5), duration_seconds=3600, delivery_seconds=120, landing_seconds=300)
    assert _landing(warehouse)["status"] == "quiet"


def test_voice_memo_landing_health_keeps_a_quiet_source_with_its_last_active_week(
    warehouse: PostgresWarehouse,
) -> None:
    """A source with no memo in the last 7 days still has its row.

    Until 2026-11-29 the view grouped the 7-day window only, so Apple Voice
    Memos, quiet since Zach moved to the Pixel, had no row at all; the
    pipeline's detector then read ``unknown`` (a detector that says nothing)
    instead of ``quiet``. The row says quiet and carries the last week that
    had memos, so the speed claim stays checkable while nothing is recorded.
    """
    _provision_voice_memos(warehouse)
    _landed_memo(warehouse, "old-1", ended_ago=timedelta(days=20), duration_seconds=10, delivery_seconds=5, landing_seconds=20)
    _landed_memo(warehouse, "old-2", ended_ago=timedelta(days=21), duration_seconds=10, delivery_seconds=5, landing_seconds=30)
    _landed_memo(warehouse, "old-3", ended_ago=timedelta(days=22), duration_seconds=10, delivery_seconds=5, landing_seconds=40)
    # Outside the 7 days that end at the newest memo: not part of its last active week.
    _landed_memo(warehouse, "older", ended_ago=timedelta(days=40), duration_seconds=10, delivery_seconds=5, landing_seconds=900)

    row = _landing(warehouse)
    assert row["recordings_7d"] == 0
    assert row["status"] == "quiet"
    assert row["pdw_landing_p50_seconds"] is None
    assert row["last_active_short_recordings"] == 3
    assert float(row["last_active_pdw_landing_p50_seconds"]) == 30.0
    assert row["newest_recording_ended_at"] is not None
    assert row["newest_recording_ended_at"] < datetime.now(tz=UTC) - timedelta(days=19)

    # A measured source with no memo ever still has a row, and no last week.
    pixel = _landing(warehouse, "google_recorder")
    assert pixel["recordings_7d"] == 0
    assert pixel["status"] == "quiet"
    assert pixel["newest_recording_ended_at"] is None
    assert pixel["last_active_pdw_landing_p50_seconds"] is None


@provisions_template
def _provision_messages(wh: PostgresWarehouse) -> None:
    wh.ensure_apple_messages_tables()
    wh.ensure_whatsapp_tables()


def _seed_messages(wh: PostgresWarehouse) -> None:
    _provision_messages(wh)

    wh.insert_apple_contact_cards(
        [
            _row(
                CONTACT_CARD_COLUMNS,
                table="apple_contact_cards",
                source="apple_contacts",
                account="zach",
                source_kind="local",
                address_book_id="ab",
                card_id="card-1",
                display_name="Sample Contact",
                given_name="Sample",
                family_name="Contact",
                primary_phone="+15550001111",
                phones=[{"value": "+15550001111"}],
                source_updated_at=TS,
                synced_at=TS,
                sync_version=1,
            )
        ]
    )
    wh._ensure_clean_contacts_view()
    wh._ensure_clean_contact_points_view()

    wh.insert_apple_message_handles(
        [
            _row(
                APPLE_MESSAGE_HANDLE_COLUMNS,
                account="zach",
                handle_id="h1",
                handle_rowid=1,
                address="+15550001111",
                country="us",
                service="iMessage",
                ingested_at=TS,
                sync_version=1,
            )
        ]
    )
    wh.insert_apple_message_chats(
        [
            # chat.db style 45 = 1:1 conversation, 43 = group.
            _row(
                APPLE_MESSAGE_CHAT_COLUMNS,
                account="zach",
                chat_id="chat-1",
                chat_rowid=1,
                chat_identifier="+15550001111",
                service_name="iMessage",
                style=45,
                ingested_at=TS,
                sync_version=1,
            ),
            _row(
                APPLE_MESSAGE_CHAT_COLUMNS,
                account="zach",
                chat_id="chat-2",
                chat_rowid=2,
                chat_identifier="chat2",
                service_name="iMessage",
                display_name="Weekend plans",
                style=43,
                ingested_at=TS,
                sync_version=1,
            ),
        ]
    )
    wh.insert_apple_messages(
        [
            _row(
                APPLE_MESSAGE_COLUMNS,
                account="zach",
                message_id="m1",
                message_rowid=1,
                handle_id="h1",
                service="iMessage",
                body_text="hi there",
                body_source="text",
                body_decode_status="ok",
                is_from_me=0,
                message_at=TS,
                ingested_at=TS,
                sync_version=1,
            ),
            _row(
                APPLE_MESSAGE_COLUMNS,
                account="zach",
                message_id="m2",
                message_rowid=2,
                handle_id="h1",
                service="iMessage",
                body_text="sounds good",
                body_source="text",
                body_decode_status="ok",
                is_from_me=1,
                message_at=TS,
                ingested_at=TS,
                sync_version=1,
            ),
        ]
    )
    wh.insert_apple_message_chat_messages(
        [
            _row(
                APPLE_MESSAGE_CHAT_MESSAGE_COLUMNS,
                account="zach",
                chat_id="chat-1",
                message_id="m1",
                message_date=TS,
                ingested_at=TS,
                sync_version=1,
            ),
            _row(
                APPLE_MESSAGE_CHAT_MESSAGE_COLUMNS,
                account="zach",
                chat_id="chat-2",
                message_id="m2",
                message_date=TS,
                ingested_at=TS,
                sync_version=1,
            ),
        ]
    )
    wh.insert_whatsapp_chats(
        [
            _row(
                WHATSAPP_CHAT_COLUMNS,
                account="zach",
                chat_id="123@g.us",
                name="Family",
                chat_type="group",
                last_message_at=TS,
                ingested_at=TS,
                sync_version=1,
            )
        ]
    )
    wh.insert_whatsapp_messages(
        [
            _row(
                WHATSAPP_MESSAGE_COLUMNS,
                account="zach",
                chat_id="123@g.us",
                message_id="w1",
                sender_jid="15550002222@s.whatsapp.net",
                push_name="Group Member One",
                is_from_me=0,
                body_text="see you soon",
                message_kind="text",
                message_at=TS,
                ingested_at=TS,
                sync_version=1,
            ),
            _row(
                WHATSAPP_MESSAGE_COLUMNS,
                account="zach",
                chat_id="123@g.us",
                message_id="w2",
                sender_jid="15550003333@s.whatsapp.net",
                push_name="Group Member Two",
                is_from_me=0,
                message_kind="voice",
                media_type="audio/ogg",
                quoted_message_id="w1",
                message_at=TS,
                ingested_at=TS,
                sync_version=1,
            ),
        ]
    )
    wh._ensure_clean_apple_messages_view()
    wh._ensure_clean_whatsapp_messages_view()


def test_unified_messages_mart_conforms_both_sources(warehouse: PostgresWarehouse) -> None:
    _seed_messages(warehouse)
    columns = _columns(warehouse, "marts_messages_messages")
    for required in (
        "source",
        "account",
        "chat_id",
        "chat_name",
        "chat_kind",
        "message_id",
        "sender_name",
        "sender_address",
        "is_from_me",
        "body_text",
        "message_at",
    ):
        assert required in columns, required

    rows = {
        (row["source"], row["message_id"]): row
        for row in _dicts(warehouse, "marts_messages_messages")
    }
    assert len(rows) == 4

    imessage = rows[("apple_messages", "m1")]
    assert imessage["chat_id"] == "chat-1"
    assert imessage["chat_kind"] == "direct"
    assert imessage["sender_name"] == "Sample Contact"
    assert imessage["sender_address"] == "+15550001111"
    assert imessage["is_from_me"] == 0
    assert imessage["service"] == "iMessage"
    assert imessage["message_kind"] == "text"

    group = rows[("apple_messages", "m2")]
    assert group["chat_kind"] == "group"
    assert group["chat_name"] == "Weekend plans"
    assert group["sender_name"] == "me"
    assert group["is_from_me"] == 1

    whatsapp = rows[("whatsapp", "w1")]
    assert whatsapp["chat_kind"] == "group"
    assert whatsapp["chat_name"] == "Family"
    assert whatsapp["sender_address"] == "15550002222@s.whatsapp.net"
    assert whatsapp["message_at"] == TS

    voice = rows[("whatsapp", "w2")]
    assert voice["message_kind"] == "audio"
    assert voice["source_message_kind"] == "voice"
    assert voice["media_type"] == "audio/ogg"
    assert voice["reply_to_message_id"] == "w1"


def test_unified_messages_mart_reports_every_sentinel_timestamp_as_null(
    warehouse: PostgresWarehouse,
) -> None:
    """Absence is stored as 1970-01-01, and the mart is where that is undone.

    The base columns are NOT NULL, so "never read" / "never edited" / "no send
    time" are all written as the epoch — 41% of recent iMessage rows have a
    sentinel date_read and 83% a sentinel date_delivered. A view that
    translated some of them and not others would be the real hazard: one
    conformed column with two spellings of unknown. So this asserts EVERY
    timestamp the view exposes, per column.
    """
    _seed_messages(warehouse)
    warehouse.insert_apple_messages(
        [
            _row(
                APPLE_MESSAGE_COLUMNS,
                account="zach",
                message_id="m-sentinel",
                message_rowid=3,
                handle_id="h1",
                service="iMessage",
                body_text="never read, never delivered, no send time",
                is_from_me=0,
                # every timestamp left at the epoch default
                ingested_at=TS,
                sync_version=1,
            )
        ]
    )
    warehouse.insert_whatsapp_messages(
        [
            _row(
                WHATSAPP_MESSAGE_COLUMNS,
                account="zach",
                chat_id="123@g.us",
                message_id="w-sentinel",
                sender_jid="15550002222@s.whatsapp.net",
                is_from_me=0,
                body_text="never edited",
                message_kind="text",
                ingested_at=TS,
                sync_version=1,
            )
        ]
    )

    rows = {
        (row["source"], row["message_id"]): row
        for row in _dicts(warehouse, "marts_messages_messages")
    }
    timestamps = [
        column
        for column in _columns(warehouse, "marts_messages_messages")
        if column.endswith("_at")
    ]
    assert timestamps == ["message_at", "edited_at", "read_at", "delivered_at"]
    for key in (("apple_messages", "m-sentinel"), ("whatsapp", "w-sentinel")):
        for column in timestamps:
            assert rows[key][column] is None, f"{key} {column}"

    # And a real timestamp still comes through untouched.
    assert rows[("apple_messages", "m1")]["message_at"] == TS


APPLE_MESSAGE_SENTINEL_COLUMNS = (
    "message_at",
    "date_read",
    "date_delivered",
    "date_played",
    "date_edited",
    "date_retracted",
    "date_recovered",
)


def _view_oid(wh: PostgresWarehouse, logical: str) -> int:
    rel = relation(logical).with_namespace(wh.schema_namespace)
    return wh._query("SELECT %s::regclass::oid", (f"{rel.schema}.{rel.name}",))[0][0]


def test_apple_messages_view_reports_every_sentinel_timestamp_as_null(
    warehouse: PostgresWarehouse,
) -> None:
    """marts_messages.apple_messages undoes the epoch sentinel, per column.

    Production on 2026-10-25 still showed 1970-01-01 here for every unset
    timestamp (date_played on 176,289 rows) while marts_messages.messages,
    built on top of it, already said NULL.
    """
    _seed_messages(warehouse)
    warehouse.insert_apple_messages(
        [
            _row(
                APPLE_MESSAGE_COLUMNS,
                account="zach",
                message_id="m-sentinel",
                message_rowid=3,
                handle_id="h1",
                service="iMessage",
                body_text="never read, never delivered, no send time",
                ingested_at=TS,
                sync_version=1,
            ),
            _row(
                APPLE_MESSAGE_COLUMNS,
                account="zach",
                message_id="m-real",
                message_rowid=4,
                handle_id="h1",
                service="iMessage",
                body_text="every timestamp real",
                ingested_at=TS,
                sync_version=1,
                **{column: TS for column in APPLE_MESSAGE_SENTINEL_COLUMNS},
            ),
        ]
    )

    rows = {
        row["message_id"]: row
        for row in _dicts(warehouse, "clean_apple_messages")
        if row["message_id"] in {"m-sentinel", "m-real"}
    }
    for column in APPLE_MESSAGE_SENTINEL_COLUMNS:
        assert rows["m-sentinel"][column] is None, column
        assert rows["m-real"][column] == TS, column
    # ingested_at is a write time, always real, and is not translated.
    assert rows["m-sentinel"]["ingested_at"] == TS


def test_apple_messages_view_keeps_the_base_column_order_so_it_replaces_in_place(
    warehouse: PostgresWarehouse,
) -> None:
    """The explicit select list must match what `m.*` produced.

    CREATE OR REPLACE VIEW refuses to reorder, rename or retype a column, so a
    list that drifted from the base table would force a DROP of the view and
    of marts_messages.messages on top of it. Same oid across a second ensure
    proves the replacement happened in place.
    """
    _seed_messages(warehouse)
    assert _columns(warehouse, "clean_apple_messages") == [
        *APPLE_MESSAGE_COLUMNS,
        "sender_address",
        "sender_name",
        "contact_source",
        "contact_card_id",
    ]
    before = _view_oid(warehouse, "clean_apple_messages")
    mart_before = _view_oid(warehouse, "marts_messages_messages")
    warehouse._ensure_clean_apple_messages_view()
    assert _view_oid(warehouse, "clean_apple_messages") == before
    assert _view_oid(warehouse, "marts_messages_messages") == mart_before


def test_whatsapp_messages_view_reports_sentinel_timestamps_as_null(
    warehouse: PostgresWarehouse,
) -> None:
    _seed_messages(warehouse)
    warehouse.insert_whatsapp_messages(
        [
            _row(
                WHATSAPP_MESSAGE_COLUMNS,
                account="zach",
                chat_id="123@g.us",
                message_id="w-sentinel",
                sender_jid="15550002222@s.whatsapp.net",
                body_text="never edited, no send time",
                message_kind="text",
                ingested_at=TS,
                sync_version=1,
            ),
            _row(
                WHATSAPP_MESSAGE_COLUMNS,
                account="zach",
                chat_id="123@g.us",
                message_id="w-edited",
                sender_jid="15550002222@s.whatsapp.net",
                body_text="edited",
                message_kind="text",
                message_at=TS,
                edited_at=TS,
                ingested_at=TS,
                sync_version=1,
            ),
        ]
    )

    rows = {row["message_id"]: row for row in _dicts(warehouse, "clean_whatsapp_messages")}
    assert rows["w-sentinel"]["message_at"] is None
    assert rows["w-sentinel"]["edited_at"] is None
    assert rows["w-edited"]["message_at"] == TS
    assert rows["w-edited"]["edited_at"] == TS


def test_liabilities_mart_reports_a_sentinel_next_payment_due_as_null(
    warehouse: PostgresWarehouse,
) -> None:
    warehouse.ensure_plaid_tables()
    warehouse.insert_plaid_liabilities(
        [
            _row(
                PLAID_LIABILITY_COLUMNS,
                account="zach",
                item_id="item",
                account_id="no-due-date",
                liability_type="credit",
                synced_at=TS,
                sync_version=1,
            ),
            _row(
                PLAID_LIABILITY_COLUMNS,
                account="zach",
                item_id="item",
                account_id="due",
                liability_type="mortgage",
                next_payment_due_at=TS,
                synced_at=TS,
                sync_version=1,
            ),
        ]
    )

    rows = {row["account_id"]: row for row in _dicts(warehouse, "marts_finance_liabilities")}
    assert rows["no-due-date"]["next_payment_due_at"] is None
    assert rows["due"]["next_payment_due_at"] == TS


def test_slack_image_fingerprints_view_reports_a_sentinel_created_at_as_null(
    warehouse: PostgresWarehouse,
) -> None:
    warehouse.ensure_slack_file_fingerprint_tables()
    sha = "c" * 64
    files = [
        _row(
            SLACK_FILE_COLUMNS,
            account="zach",
            team_id="T1",
            file_id=file_id,
            conversation_id="D1",
            message_ts="1786000000.000100",
            name=f"{file_id}.png",
            mimetype="image/png",
            raw_json="{}",
            synced_at=TS,
            sync_version=1,
            **extra,
        )
        for file_id, extra in (("F-no-date", {}), ("F-dated", {"created_at": TS}))
    ]
    warehouse.insert_slack_files(files)
    warehouse.insert_media_fingerprints(
        [
            _row(
                MEDIA_FINGERPRINT_COLUMNS,
                content_sha256=sha,
                hash_version="dhash16-v1",
                dhash="0" * 64,
                created_at=TS,
                sync_version=1,
            )
        ]
    )
    warehouse.upsert_slack_file_fingerprints(
        [
            _row(
                SLACK_FILE_FINGERPRINT_COLUMNS,
                account="zach",
                team_id="T1",
                file_id=file_id,
                content_sha256=sha,
                hash_version="dhash16-v1",
                status="ok",
                attempts=1,
                created_at=TS,
                updated_at=TS,
                sync_version=1,
            )
            for file_id in ("F-no-date", "F-dated")
        ]
    )

    rows = {row["file_id"]: row for row in _dicts(warehouse, "slack_image_fingerprints")}
    assert rows["F-no-date"]["created_at"] is None
    assert rows["F-dated"]["created_at"] == TS


def test_voice_memo_mart_reports_every_sentinel_timestamp_as_null(
    warehouse: PostgresWarehouse,
) -> None:
    _seed_voice_memos(warehouse)
    warehouse.insert_apple_voice_memos_files(
        [
            _row(
                VOICE_MEMO_FILE_COLUMNS,
                account="zach",
                recording_id="rec-undated",
                filename="3.m4a",
                content_sha256="sha-4",
                # recorded_at left at the epoch default
                ingested_at=TS,
                sync_version=1,
            )
        ]
    )
    warehouse.insert_apple_voice_memos_enrichments(
        [
            _row(
                VOICE_MEMO_ENRICHMENT_COLUMNS,
                source="apple_voice_memos",
                account="zach",
                recording_id="rec-undated",
                content_sha256="sha-4",
                provider="agent",
                model="m",
                prompt_version="v1",
                status="completed",
                title="No meeting window",
                # start_at / end_at left at the epoch default
                created_at=TS,
                sync_version=1,
            )
        ]
    )
    warehouse.insert_alice_voice_recordings(
        [
            _row(
                ALICE_VOICE_RECORDING_COLUMNS,
                account="zach",
                recording_id="alice-undated",
                filename="undated.m4a",
                content_sha256="sha-5",
                ingested_at=TS,
                sync_version=1,
            )
        ]
    )
    warehouse.insert_google_recorder_recordings(
        [
            _row(
                GOOGLE_RECORDER_RECORDING_COLUMNS,
                table="google_recorder_recordings",
                account="zach",
                recording_id="pixel-undated",
                filename="undated.m4a",
                content_sha256="sha-6",
                raw_metadata_json="{}",
                # recorded_at and ingested_at left at the epoch default
                sync_version=1,
            )
        ]
    )
    warehouse.insert_apple_voice_memos_transcript_segments(
        [
            _row(
                VOICE_MEMO_TRANSCRIPT_SEGMENT_COLUMNS,
                source="apple_voice_memos",
                account="zach",
                recording_id="rec-undated",
                provider="assemblyai",
                segment_index=0,
                start_ms=5000,
                end_ms=6000,
                text="who knows when",
                created_at=TS,
                sync_version=1,
            )
        ]
    )

    rows = {
        (row["source"], row["recording_id"]): row
        for row in _dicts(warehouse, "marts_voice_memos_recordings")
    }
    timestamps = [
        column
        for column in _columns(warehouse, "marts_voice_memos_recordings")
        if column.endswith("_at")
    ]
    assert timestamps == [
        "recorded_at",
        "meeting_start_at",
        "meeting_end_at",
        "enriched_at",
        "ingested_at",
        "transcribed_at",
    ]
    for key in (
        ("apple_voice_memos", "rec-undated"),
        ("alice_voice_recordings", "alice-undated"),
        ("google_recorder", "pixel-undated"),
    ):
        assert rows[key]["recorded_at"] is None, key
    undated = rows[("apple_voice_memos", "rec-undated")]
    assert undated["meeting_start_at"] is None
    assert undated["meeting_end_at"] is None
    # An Alice recording has no enrichment at all, so its enriched_at is NULL
    # for the other reason — and a sentinel ingested_at is NULL too.
    assert rows[("alice_voice_recordings", "alice-undated")]["ingested_at"] == TS
    assert rows[("google_recorder", "pixel-undated")]["ingested_at"] is None
    assert rows[("alice_voice_recordings", "alice-1")]["enriched_at"] is None
    assert rows[("apple_voice_memos", "rec-1")]["recorded_at"] == TS

    # A segment of an undated recording has no wall-clock instant either —
    # never 1970 plus the offset.
    segment = next(
        row
        for row in _dicts(warehouse, "marts_voice_memos_transcript_segments")
        if row["recording_id"] == "rec-undated"
    )
    assert segment["recorded_at"] is None
    assert segment["spoken_at"] is None


def test_unified_messages_mart_uses_one_conformed_chat_kind_vocabulary(
    warehouse: PostgresWarehouse,
) -> None:
    """WhatsApp calls a DM ``user`` and Apple encodes it as ``style = 45``.

    An agent must not have to know either to ask "my direct messages".
    """
    _seed_messages(warehouse)
    kinds = {
        (row["source"], row["chat_kind"])
        for row in _dicts(warehouse, "marts_messages_messages")
    }
    assert kinds == {
        ("apple_messages", "direct"),
        ("apple_messages", "group"),
        ("whatsapp", "group"),
    }


def test_apple_messages_view_resolves_contacts_per_handle_not_per_message(
    warehouse: PostgresWarehouse,
) -> None:
    """Sender resolution depends only on the handle, so it must be joined once.

    Resolving it inside a per-row LATERAL over marts_contacts.contact_points
    (itself a jsonb-expanding view) cost ~30 ms per message: a 30-day window of
    marts_messages.apple_messages took 59 s in production, past every query
    timeout the CLI and the app impose. Joining at the handle level returns the
    identical rows in under a second.
    """
    _seed_messages(warehouse)
    rel = relation("clean_apple_messages").with_namespace(warehouse.schema_namespace)
    definition = warehouse._query(
        "SELECT pg_get_viewdef(to_regclass(%s), true)", (f'"{rel.schema}"."{rel.name}"',)
    )[0][0]
    assert "LATERAL" not in definition.upper()

    names = {
        row["message_id"]: row["sender_name"]
        for row in _dicts(warehouse, "clean_apple_messages")
    }
    assert names == {"m1": "Sample Contact", "m2": "me"}


# ---------------------------------------------------------------------------
# live production drift
# ---------------------------------------------------------------------------


def _live_connection():
    import psycopg2

    connection = psycopg2.connect(
        _postgres_url(), options="-c default_transaction_read_only=on"
    )
    connection.autocommit = True
    return connection


def _provision_canonical_warehouse() -> None:
    """Provision the full warehouse into canonical schemas in a disposable DB."""
    from tests.test_schema_reorg_contract import _provision_everything

    wh = PostgresWarehouse(_postgres_url())
    try:
        _provision_everything.__wrapped__(wh)
    finally:
        wh.close()


def _require_deployed_warehouse() -> None:
    """Verify the canonical schemas exist before running the live drift checks.

    Against a real deployment (``timeline.events`` already present), the checks
    run read-only without touching the database. Against an empty per-test
    disposable database (local or CI owned Postgres), provision the full
    canonical schema so these three checks always run rather than silently
    skipping everywhere. Only an unowned empty external URL skips, so tests
    never pollute a shared external database with canonical schemas.
    """
    if _live("SELECT to_regclass('timeline.events') IS NOT NULL")[0][0]:
        return
    if active_database() is not None:
        _provision_canonical_warehouse()
        return
    pytest.skip("no warehouse deployed in the canonical schemas of this database")


def _live(sql: str, params: tuple = ()) -> list[tuple]:
    connection = _live_connection()
    try:
        with connection.cursor() as cursor:
            cursor.execute(sql, params)
            return cursor.fetchall()
    finally:
        connection.close()


def test_live_warehouse_has_no_uncataloged_schema() -> None:
    """Prod had grown a ``search_lab`` schema holding six shadow search
    functions — search_text, search_text_exact, search_hybrid, context,
    search_text_sources, search_text_preview — and no tables.

    The fresh-provisioning contract in test_schema_reorg_contract.py could not
    see it: that test builds a throwaway namespace from the catalog, so
    anything existing only in the real database is invisible to it. A shadow
    copy of the search API is exactly the failure that silently returned zero
    rows for sixteen days in July. search_lab was dropped from production on
    2026-08-23; this is what keeps the next one from living there unnoticed.
    """
    _require_deployed_warehouse()
    live = {
        name
        for (name,) in _live(
            """
            SELECT nspname FROM pg_namespace
            WHERE nspname NOT LIKE 'pg\\_%%'
              AND nspname NOT IN ('information_schema', 'public')
              AND nspname NOT LIKE 'pdw\\_test\\_%%'
            """
        )
    }
    uncataloged = sorted(live - set(CATALOG.all_schemas()))
    assert uncataloged == [], (
        "schemas exist in the live warehouse that the catalog does not declare; "
        "add them to warehouse_catalog.json or drop them in production: "
        + ", ".join(uncataloged)
    )


def test_live_warehouse_relations_and_functions_match_the_catalog() -> None:
    _require_deployed_warehouse()
    schemas = sorted(CATALOG.all_schemas())
    live_relations = {
        (schema, name)
        for schema, name in _live(
            """
            SELECT n.nspname, c.relname
            FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = ANY(%s) AND c.relkind IN ('r', 'v', 'm', 'p', 'S')
            """,
            (schemas,),
        )
    }
    cataloged_relations = {
        (obj.schema, obj.name)
        for obj in CATALOG.objects
        if obj.kind in {"table", "view", "sequence"}
    }
    assert sorted(live_relations - cataloged_relations) == [], (
        "uncataloged relations in the live warehouse"
    )

    live_functions = {
        (schema, name)
        for schema, name in _live(
            """
            SELECT n.nspname, p.proname
            FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
            WHERE n.nspname = ANY(%s)
            """,
            (schemas,),
        )
    }
    cataloged_functions = {
        (obj.schema, obj.name) for obj in CATALOG.objects if obj.kind == "function"
    }
    assert sorted(live_functions - cataloged_functions) == [], (
        "uncataloged functions in the live warehouse"
    )


def test_live_public_schema_holds_no_warehouse_objects() -> None:
    """``public.search_text`` once shadowed the real function for 16 days.

    Everything legitimately in ``public`` belongs to an extension (pgvector,
    pg_trgm, vchord_bm25, pg_stat_statements), so an object there that no
    extension owns is a stray copy of ours.
    """
    _require_deployed_warehouse()
    strays = _live(
        """
        SELECT 'relation', c.relname
        FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = 'public' AND c.relkind IN ('r', 'v', 'm', 'p', 'S')
          AND NOT EXISTS (
              SELECT 1 FROM pg_depend d
              WHERE d.classid = 'pg_class'::regclass AND d.objid = c.oid AND d.deptype = 'e'
          )
        UNION ALL
        SELECT 'function', p.proname
        FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
        WHERE n.nspname = 'public'
          AND NOT EXISTS (
              SELECT 1 FROM pg_depend d
              WHERE d.classid = 'pg_proc'::regclass AND d.objid = p.oid AND d.deptype = 'e'
          )
        """
    )
    assert strays == [], f"non-extension objects in public: {strays}"


# ---------------------------------------------------------------------------
# marts_health.* — the first read interface over BOTH WHOOP sources
# ---------------------------------------------------------------------------


@provisions_template
def _provision_health(wh: PostgresWarehouse) -> None:
    wh.ensure_whoop_tables()
    wh.ensure_whoop_private_tables()
    wh.ensure_hacker_news_tables()
    wh.ensure_github_tables()
    wh.ensure_browser_history_tables()
    wh.ensure_x_tables()
    wh.ensure_android_notifications_tables()
    wh.ensure_android_messages_tables()
    wh.ensure_android_location_tables()
    wh.ensure_android_screen_time_tables()
    wh.ensure_openwhoop_tables()
    wh.ensure_screen_timelapse_tables()
    wh.ensure_simplefin_tables()


def _seed_health(wh: PostgresWarehouse) -> None:
    _provision_health(wh)

    wh.insert_whoop_cycles(
        [
            _row(
                WHOOP_CYCLE_COLUMNS,
                account="zach",
                cycle_id="cycle-done",
                start_at=TS,
                end_at=TS.replace(hour=23),
                score_state="SCORED",
                strain=14.2,
                kilojoule=9000.0,
                average_heart_rate=61,
                max_heart_rate=170,
                synced_at=TS,
                sync_version=1,
            ),
            _row(
                WHOOP_CYCLE_COLUMNS,
                account="zach",
                cycle_id="cycle-running",
                start_at=TS.replace(day=2),
                # end_at left at the epoch: the cycle is still running.
                score_state="PENDING_SCORE",
                strain=3.1,
                synced_at=TS,
                sync_version=1,
            ),
        ]
    )
    wh.insert_whoop_private_cycles(
        [
            _row(
                WHOOP_PRIVATE_CYCLE_COLUMNS,
                account="zach",
                cycle_id="cycle-done",
                start_at=TS,
                end_at=TS.replace(hour=23),
                # day_strain is the RAW unscaled value; scaled_strain is what
                # WHOOP displays and what base_whoop.cycles.strain matches.
                day_strain=0.019,
                scaled_strain=14.2,
                # Upstream sends sleep_need as null on every cycle and the
                # sync stores that as 0; the mart must not publish it.
                sleep_need=0.0,
                data_state="complete",
                synced_at=TS,
                sync_version=1,
            )
        ]
    )
    wh.insert_whoop_sleeps(
        [
            _row(
                WHOOP_SLEEP_COLUMNS,
                account="zach",
                sleep_id="sleep-1",
                cycle_id="cycle-done",
                start_at=TS,
                end_at=TS.replace(hour=20),
                nap=0,
                score_state="SCORED",
                sleep_performance_percentage=88.0,
                total_in_bed_time_milli=28_800_000,
                total_rem_sleep_time_milli=5_400_000,
                # The public API's sleep need, in MILLISECONDS. The nap term
                # is a reduction and arrives negative.
                sleep_needed_json={
                    "baseline_milli": 27_000_000,
                    "need_from_sleep_debt_milli": 1_800_000,
                    "need_from_recent_strain_milli": 900_000,
                    "need_from_recent_nap_milli": -300_000,
                },
                synced_at=TS,
                sync_version=1,
            )
        ]
    )
    wh.insert_whoop_private_sleeps(
        [
            _row(
                WHOOP_PRIVATE_SLEEP_COLUMNS,
                account="zach",
                activity_id="sleep-1",
                cycle_id="cycle-done",
                start_at=TS,
                end_at=TS.replace(hour=20),
                # The private API's sleep durations are MILLISECONDS too: they
                # equal the public sleep_needed_json values exactly.
                debt_pre=1_800_000.0,
                debt_post=900_000.0,
                habitual_sleep_need=27_000_000.0,
                need_from_strain=900_000.0,
                credit_from_naps=300_000.0,
                latency=420_000.0,
                light_sleep_duration=14_400_000.0,
                time_in_bed=28_800_000.0,
                synced_at=TS,
                sync_version=1,
            )
        ]
    )
    wh.insert_whoop_recoveries(
        [
            _row(
                WHOOP_RECOVERY_COLUMNS,
                account="zach",
                cycle_id="cycle-done",
                sleep_id="sleep-1",
                score_state="SCORED",
                recovery_score=71,
                resting_heart_rate=52,
                # The public API's unit: MILLISECONDS.
                hrv_rmssd_milli=84.5,
                synced_at=TS,
                sync_version=1,
            )
        ]
    )
    wh.insert_whoop_private_recoveries(
        [
            _row(
                WHOOP_PRIVATE_RECOVERY_COLUMNS,
                account="zach",
                activity_id="sleep-1",
                recovery_score=71,
                resting_heart_rate=52,
                # The private API's unit: SECONDS. Same measurement, 1000x apart.
                hrv_rmssd_seconds=0.0845,
                hrv_rmssd_milli=84.5,
                hrv_component=0.6,
                rhr_component=0.3,
                synced_at=TS,
                sync_version=1,
            )
        ]
    )
    wh.insert_whoop_workouts(
        [
            _row(
                WHOOP_WORKOUT_COLUMNS,
                account="zach",
                workout_id="workout-1",
                start_at=TS,
                end_at=TS.replace(hour=13),
                sport_id=1,
                # The public row's own token is a slug, when it has one at all.
                sport_name="hiking-rucking",
                score_state="SCORED",
                strain=9.4,
                synced_at=TS,
                sync_version=1,
            )
        ]
    )
    wh.insert_whoop_private_workouts(
        [
            _row(
                WHOOP_PRIVATE_WORKOUT_COLUMNS,
                account="zach",
                activity_id="workout-1",
                sport_id=1,
                start_at=TS,
                end_at=TS.replace(hour=13),
                total_steps=4200,
                synced_at=TS,
                sync_version=1,
            )
        ]
    )
    wh.insert_whoop_private_sports(
        [
            _row(
                WHOOP_PRIVATE_SPORT_COLUMNS,
                account="zach",
                sport_id=1,
                name="Running",
                category="Cardio",
                synced_at=TS,
                sync_version=1,
            )
        ]
    )


def test_the_workout_heart_rate_view_windows_the_one_series_by_the_workout(
    warehouse: PostgresWarehouse,
) -> None:
    """The replacement for the retired workout-scoped table.

    Continuous heart rate is collected at the same six-second grain that table
    held, for every hour rather than only inside a workout, so a second copy of
    those readings was two things to ask and one of them would have rotted.
    "HR during workout X" is now this join, and it must select exactly the
    workout's own bounds -- end-exclusive, or the first sample of whatever came
    next is attributed to the workout.
    """
    _seed_health(warehouse)
    # TS..TS+1h is workout-1's window; the seeded workout ends at 13:00.
    warehouse.insert_whoop_private_heart_rate_samples(
        [
            _row(
                WHOOP_PRIVATE_HEART_RATE_SAMPLE_COLUMNS,
                account="zach",
                sample_at=sample_at,
                heart_rate=heart_rate,
                step_seconds=6,
                synced_at=TS,
                sync_version=1,
            )
            for sample_at, heart_rate in (
                (TS - timedelta(minutes=1), 58),  # before it started
                (TS, 121),
                (TS + timedelta(minutes=30), 154),
                (TS.replace(hour=13), 96),  # exactly the end bound: excluded
                (TS.replace(hour=14), 61),  # after it ended
            )
        ]
    )

    rows = sorted(
        (row for row in _dicts(warehouse, "marts_health_workout_heart_rate_samples")),
        key=lambda row: row["sample_at"],
    )

    assert [row["heart_rate"] for row in rows] == [121, 154]
    assert [row["elapsed_seconds"] for row in rows] == [0, 1800]
    assert {row["workout_id"] for row in rows} == {"workout-1"}
    # The readable name comes through the mart, not the public row's slug.
    assert {row["sport_name"] for row in rows} == {"Running"}
    assert {row["step_seconds"] for row in rows} == {6}


#: The phone uploads under its own configured account, not the WHOOP one.
PHONE_ACCOUNT = "phone"


def _seed_heart_rate(wh: PostgresWarehouse) -> None:
    """WHOOP's six-second series plus the phone's 1 Hz series, in workout-1's window.

    workout-1 runs TS..13:00. The phone rows include the old decoder's
    ``ble_v0`` and an unknown marker, both of which must stay out of every mart.
    """
    _seed_health(wh)
    wh.insert_whoop_private_heart_rate_samples(
        [
            _row(
                WHOOP_PRIVATE_HEART_RATE_SAMPLE_COLUMNS,
                account="zach",
                sample_at=sample_at,
                heart_rate=heart_rate,
                step_seconds=6,
                synced_at=TS,
                sync_version=1,
            )
            for sample_at, heart_rate in (
                (TS - timedelta(minutes=1), 58),  # before the workout
                (TS, 121),
                (TS + timedelta(minutes=30), 154),
            )
        ]
    )
    wh.insert_openwhoop_hr_samples(
        [
            _row(
                OPENWHOOP_HR_SAMPLE_COLUMNS,
                account=PHONE_ACCOUNT,
                device="pixel",
                sample_at=sample_at,
                bpm=bpm,
                rr_intervals_ms=rr,
                source=source,
                synced_at=TS,
                sync_version=1,
            )
            for sample_at, bpm, rr, source in (
                (TS - timedelta(seconds=5), 60, [1000.0], "ble"),  # before the workout
                (TS + timedelta(seconds=1), 122, [495.0, 490.5, 501.25], "ble"),
                (TS + timedelta(seconds=2), 123, [], "ble"),  # a sample with no beats
                (TS + timedelta(seconds=3), 107, [700.0, 710.0], "ble_v0"),  # old decoder
                (TS + timedelta(seconds=4), 99, [650.0], "ble_v9"),  # unchecked marker
                (TS.replace(hour=13), 97, [610.0], "ble"),  # the end bound: excluded
            )
        ]
    )


def test_openwhoop_allow_lists_only_the_fixed_decoder() -> None:
    """The pre-2026-11-30 decoder's rows read a timestamp byte as bpm."""
    assert OPENWHOOP_VALID_HR_SOURCES == ("ble",)


def test_heart_rate_samples_lists_both_series_unmerged_and_only_valid_phone_rows(
    warehouse: PostgresWarehouse,
) -> None:
    """One row per reading per source: the two series are never deduplicated.

    ``ble_v0`` (the old decoder) and any marker not on the allow-list stay out,
    so a new invalid marker cannot be read as heart rate by default.
    """
    _seed_heart_rate(warehouse)
    rows = _dicts(warehouse, "marts_health_heart_rate_samples", order_by="source, sample_at")

    assert [
        (row["source"], row["account"], row["device"], row["sample_at"], row["heart_rate"])
        for row in rows
    ] == [
        ("openwhoop", PHONE_ACCOUNT, "pixel", TS - timedelta(seconds=5), 60),
        ("openwhoop", PHONE_ACCOUNT, "pixel", TS + timedelta(seconds=1), 122),
        ("openwhoop", PHONE_ACCOUNT, "pixel", TS + timedelta(seconds=2), 123),
        ("openwhoop", PHONE_ACCOUNT, "pixel", TS.replace(hour=13), 97),
        ("whoop_cloud", "zach", None, TS - timedelta(minutes=1), 58),
        ("whoop_cloud", "zach", None, TS, 121),
        ("whoop_cloud", "zach", None, TS + timedelta(minutes=30), 154),
    ]
    cloud = [row for row in rows if row["source"] == "whoop_cloud"]
    phone = [row for row in rows if row["source"] == "openwhoop"]
    assert {row["step_seconds"] for row in cloud} == {6}
    assert {row["rr_intervals_ms"] is None for row in cloud} == {True}
    assert {row["step_seconds"] for row in phone} == {None}
    assert phone[1]["rr_intervals_ms"] == [495.0, 490.5, 501.25]
    assert phone[2]["rr_intervals_ms"] == []
    assert _column_types(warehouse, "marts_health_heart_rate_samples") == [
        ("account", "text"),
        ("source", "text"),
        ("device", "text"),
        ("sample_at", "timestamp with time zone"),
        ("heart_rate", "bigint"),
        ("step_seconds", "bigint"),
        ("rr_intervals_ms", "ARRAY"),
    ]


def test_rr_intervals_is_one_row_per_beat_in_the_order_the_strap_sent_them(
    warehouse: PostgresWarehouse,
) -> None:
    """beat_index is 1..N within its sample; an empty array yields no row.

    The old decoder's and an unchecked marker's intervals never appear.
    """
    _seed_heart_rate(warehouse)
    rows = _dicts(warehouse, "marts_health_rr_intervals", order_by="sample_at, beat_index")

    assert [
        (row["account"], row["device"], row["sample_at"], row["beat_index"], row["rr_ms"])
        for row in rows
    ] == [
        (PHONE_ACCOUNT, "pixel", TS - timedelta(seconds=5), 1, 1000.0),
        (PHONE_ACCOUNT, "pixel", TS + timedelta(seconds=1), 1, 495.0),
        (PHONE_ACCOUNT, "pixel", TS + timedelta(seconds=1), 2, 490.5),
        (PHONE_ACCOUNT, "pixel", TS + timedelta(seconds=1), 3, 501.25),
        (PHONE_ACCOUNT, "pixel", TS.replace(hour=13), 1, 610.0),
    ]
    total_beats = warehouse._query(
        "SELECT sum(cardinality(rr_intervals_ms)) FROM "
        f"{warehouse.sql_relation('marts_health_heart_rate_samples')} WHERE source = 'openwhoop'"
    )[0][0]
    assert total_beats == len(rows)


def _strap_record(
    *,
    accel: tuple[float, float, float] = (0.6, 0.0, 0.8),
    movement: float = 0.25,
    skin_raw: int = 3000,
    spo2_raw: int = 0,
    steps: int = 0,
    flags: int = 128,
    version: int = 18,
    packet_type: int = 47,
    size: int = 112,
) -> bytes:
    """A made-up WHOOP 5.0 history record; every value here is invented."""
    record = bytearray(max(size, 112))
    record[0:3] = bytes((packet_type, version, flags))
    struct.pack_into("<f3f", record, 33, movement, *accel)
    struct.pack_into("<H", record, 49, steps)
    struct.pack_into("<h", record, 65, skin_raw)
    record[74] = spo2_raw
    return bytes(record[:size])


def _seed_strap_records(wh: PostgresWarehouse, records: list[tuple[int, bytes, str]]) -> None:
    """(seconds after TS, payload, parsed_as), received in list order."""
    _seed_health(wh)
    wh.insert_openwhoop_raw_ble_frames(
        [
            _row(
                OPENWHOOP_RAW_BLE_FRAME_COLUMNS,
                account=PHONE_ACCOUNT,
                device="pixel",
                received_at=TS + timedelta(hours=1, seconds=number),
                phone_row_id=number,
                strap_time=TS + timedelta(seconds=second) if parsed_as == "historical" else None,
                characteristic="fd4b0005",
                packet_type=47,
                command_or_event=128,
                parsed_as=parsed_as,
                payload=payload,
                payload_bytes=len(payload),
                synced_at=TS,
                sync_version=1,
            )
            for number, (second, payload, parsed_as) in enumerate(records)
        ]
    )


def test_strap_sensor_samples_decodes_each_field_of_a_history_record(
    warehouse: PostgresWarehouse,
) -> None:
    axes = (-0.123456, 1.75, 2.5e-7)
    _seed_strap_records(
        warehouse,
        [
            (0, _strap_record(accel=axes, movement=3.625, skin_raw=3125, spo2_raw=97, steps=65535),
             "historical"),
            (1, _strap_record(skin_raw=-150, flags=130), "historical"),
        ],
    )
    first, second = _dicts(warehouse, "marts_health_strap_sensor_samples", order_by="sample_at")

    assert (first["account"], first["device"], first["sample_at"]) == (PHONE_ACCOUNT, "pixel", TS)
    assert (first["accel_x_g"], first["accel_y_g"], first["accel_z_g"]) == pytest.approx(axes)
    assert first["movement"] == 3.625
    assert first["skin_temp_celsius"] == 31.25
    assert first["spo2_percentage"] == 97
    assert first["step_counter"] == 65535
    assert first["on_battery_pack"] == 0
    assert second["skin_temp_celsius"] == -1.5  # signed, not +653.86
    assert second["on_battery_pack"] == 1
    assert _column_types(warehouse, "marts_health_strap_sensor_samples") == [
        ("account", "text"),
        ("device", "text"),
        ("sample_at", "timestamp with time zone"),
        ("accel_x_g", "real"),
        ("accel_y_g", "real"),
        ("accel_z_g", "real"),
        ("movement", "real"),
        ("skin_temp_celsius", "double precision"),
        ("spo2_percentage", "bigint"),
        ("step_counter", "bigint"),
        ("on_battery_pack", "bigint"),
    ]


@pytest.mark.parametrize(
    ("raw", "percent"),
    [(0, None), (2, None), (32, None), (69, None), (70, 70), (100, 100), (101, None),
     (128, None), (168, None), (255, None)],
)
def test_strap_spo2_status_codes_are_never_a_percentage(
    warehouse: PostgresWarehouse, raw: int, percent: int | None
) -> None:
    _seed_strap_records(warehouse, [(0, _strap_record(spo2_raw=raw), "historical")])
    assert _dicts(warehouse, "marts_health_strap_sensor_samples")[0]["spo2_percentage"] == percent


def test_strap_values_that_cannot_be_readings_are_null_and_keep_the_rest(
    warehouse: PostgresWarehouse,
) -> None:
    _seed_strap_records(
        warehouse,
        [
            (0, _strap_record(accel=(math.nan, math.inf, 1e30), movement=-math.inf,
                              skin_raw=-5000, steps=7), "historical"),
            (1, _strap_record(accel=(0.0, -0.0, 1e-42), movement=0.0), "historical"),
        ],
    )
    broken, still = _dicts(warehouse, "marts_health_strap_sensor_samples", order_by="sample_at")
    assert [broken[c] for c in ("accel_x_g", "accel_y_g", "accel_z_g", "movement",
                                "skin_temp_celsius")] == [None] * 5
    assert broken["step_counter"] == 7
    assert [still[c] for c in ("accel_x_g", "accel_y_g", "accel_z_g", "movement")] == [0.0] * 4


def test_strap_records_of_any_other_shape_are_left_undecoded(
    warehouse: PostgresWarehouse,
) -> None:
    """Short, long, unknown-version and other-type frames neither decode nor raise.

    The filter on a decoded column is the case that matters: Postgres may test
    it before the shape check, and get_byte past the end of a payload is an error.
    """
    _seed_strap_records(
        warehouse,
        [
            (0, b"", "historical"),
            (1, b"/", "historical"),
            (2, _strap_record(size=66), "historical"),
            (3, _strap_record(size=111), "historical"),
            (4, _strap_record(size=113), "historical"),
            (5, _strap_record(version=19), "historical"),
            (6, _strap_record(version=26, size=76), "historical"),
            (7, _strap_record(packet_type=48), "historical"),
            (8, _strap_record(), "unknown"),
            (9, _strap_record(movement=0.5), "historical"),
        ],
    )
    relation = warehouse.sql_relation("marts_health_strap_sensor_samples")
    rows = warehouse._query(
        f"SELECT sample_at FROM {relation} WHERE movement > 0.1 AND skin_temp_celsius > 0"
    )
    assert [row[0] for row in rows] == [TS + timedelta(seconds=9)]


def test_a_strap_record_sent_twice_is_one_sample(warehouse: PostgresWarehouse) -> None:
    _seed_strap_records(
        warehouse,
        [(0, _strap_record(steps=5), "historical"), (0, _strap_record(steps=5), "historical"),
         (1, _strap_record(steps=6), "historical")],
    )
    rows = _dicts(warehouse, "marts_health_strap_sensor_samples", order_by="sample_at")
    assert [row["step_counter"] for row in rows] == [5, 6]


def test_workout_heart_rate_adds_the_phone_series_after_the_existing_columns(
    warehouse: PostgresWarehouse,
) -> None:
    """Cloud rows and the deployed column prefix are unchanged.

    The phone's valid readings inside the window join on time alone (it
    uploads under its own account name), end-exclusive like the cloud side.
    """
    _seed_heart_rate(warehouse)
    columns = _columns(warehouse, "marts_health_workout_heart_rate_samples")
    assert columns == [
        # Deployed before 2026-12-01; CREATE OR REPLACE VIEW only appends.
        "account",
        "workout_id",
        "sport_name",
        "workout_start_at",
        "workout_end_at",
        "sample_at",
        "elapsed_seconds",
        "heart_rate",
        "step_seconds",
        "source",
        "device",
        "rr_intervals_ms",
    ]
    rows = _dicts(
        warehouse, "marts_health_workout_heart_rate_samples", order_by="source, sample_at"
    )
    assert [
        (
            row["source"],
            row["account"],
            row["workout_id"],
            row["elapsed_seconds"],
            row["heart_rate"],
            row["step_seconds"],
            row["device"],
            row["rr_intervals_ms"],
        )
        for row in rows
    ] == [
        ("openwhoop", "zach", "workout-1", 1, 122, None, "pixel", [495.0, 490.5, 501.25]),
        ("openwhoop", "zach", "workout-1", 2, 123, None, "pixel", []),
        ("whoop_cloud", "zach", "workout-1", 0, 121, 6, None, None),
        ("whoop_cloud", "zach", "workout-1", 1800, 154, 6, None, None),
    ]


def test_health_mart_conforms_both_whoop_sources(warehouse: PostgresWarehouse) -> None:
    """One read interface over the public API and the app API.

    Reading either alone is wrong in a different direction: the public source
    has no strain components, sleep debt, steps or sport catalog, and the
    private source is missing rows the public one has (measured 2026-08-26:
    305 public sleeps vs 294 private, 268 public workouts vs 257).
    """
    _seed_health(warehouse)

    cycles = {row["cycle_id"]: row for row in _dicts(warehouse, "marts_health_cycles")}
    assert cycles["cycle-done"]["strain"] == 14.2
    # baseline + debt + strain + (negative) nap, from the cycle's main sleep.
    assert cycles["cycle-done"]["sleep_need_seconds"] == 29400.0
    # No main sleep to read a need from: NULL, never the upstream null-as-0.
    assert cycles["cycle-running"]["sleep_need_seconds"] is None
    assert cycles["cycle-done"]["has_private_detail"] == 1
    assert cycles["cycle-running"]["has_private_detail"] == 0

    sleep = _dicts(warehouse, "marts_health_sleeps")[0]
    # Every private duration arrives in milliseconds and leaves in seconds.
    assert sleep["sleep_debt_pre_seconds"] == 1800.0
    assert sleep["sleep_debt_post_seconds"] == 900.0
    assert sleep["habitual_sleep_need_seconds"] == 27000.0
    assert sleep["need_from_strain_seconds"] == 900.0
    assert sleep["sleep_latency_seconds"] == 420.0
    assert sleep["is_nap"] == 0

    workout = _dicts(warehouse, "marts_health_workouts")[0]
    # The readable name comes from the private source's 204-sport catalog; the
    # provider's own slug stays available beside it.
    assert workout["sport_name"] == "Running"
    assert workout["sport_slug"] == "hiking-rucking"
    assert workout["sport_category"] == "Cardio"
    assert workout["total_steps"] == 4200


def test_health_mart_exposes_one_hrv_unit(warehouse: PostgresWarehouse) -> None:
    """The unit trap, as a test.

    base_whoop_private.recoveries.hrv_rmssd_seconds is SECONDS and
    base_whoop.recoveries.hrv_rmssd_milli is milliseconds. Exposing both under
    similar names in one view is how a 1000x error gets written, so the mart
    publishes exactly one HRV column and it is the milliseconds one.
    """
    _seed_health(warehouse)
    columns = _columns(warehouse, "marts_health_recoveries")
    hrv = [column for column in columns if "hrv_rmssd" in column]
    assert hrv == ["hrv_rmssd_milli"]
    assert "hrv_rmssd_seconds" not in columns

    recovery = _dicts(warehouse, "marts_health_recoveries")[0]
    assert recovery["hrv_rmssd_milli"] == 84.5


def test_health_mart_conforms_sleep_stage_durations_to_one_unit(
    warehouse: PostgresWarehouse,
) -> None:
    """Both sources record sleep durations in milliseconds.

    Every duration the mart exposes is seconds and says so in its name, so a
    caller never meets a millisecond value under a seconds name.
    """
    _seed_health(warehouse)
    sleep = _dicts(warehouse, "marts_health_sleeps")[0]
    assert sleep["time_in_bed_seconds"] == 28800.0
    assert sleep["rem_sleep_seconds"] == 5400.0
    assert not [
        column
        for column in _columns(warehouse, "marts_health_sleeps")
        if column.endswith("_milli")
    ]


def test_health_mart_reads_cycle_sleep_need_from_the_main_sleep_not_a_nap(
    warehouse: PostgresWarehouse,
) -> None:
    """A nap scored inside the cycle carries its own sleep_needed_json.

    The cycle's need is the one WHOOP scored for its main sleep, so a nap that
    starts earlier in the same cycle must not be read instead.
    """
    _seed_health(warehouse)
    warehouse.insert_whoop_sleeps(
        [
            _row(
                WHOOP_SLEEP_COLUMNS,
                account="zach",
                sleep_id="sleep-nap",
                cycle_id="cycle-done",
                start_at=TS.replace(hour=10),
                end_at=TS.replace(hour=11),
                nap=1,
                score_state="SCORED",
                sleep_needed_json={
                    "baseline_milli": 3_600_000,
                    "need_from_sleep_debt_milli": 0,
                    "need_from_recent_strain_milli": 0,
                    "need_from_recent_nap_milli": 0,
                },
                synced_at=TS,
                sync_version=1,
            )
        ]
    )
    cycles = {row["cycle_id"]: row for row in _dicts(warehouse, "marts_health_cycles")}
    assert cycles["cycle-done"]["sleep_need_seconds"] == 29400.0


def test_health_mart_reports_a_running_cycle_as_null_not_the_epoch(
    warehouse: PostgresWarehouse,
) -> None:
    """The sibling of the voice-memo sentinel test, for the sharpest case.

    base_whoop.cycles.end_at holds 1970-01-01 for the cycle still in progress,
    so ORDER BY end_at DESC on the raw table ranks the RUNNING cycle as the
    oldest row in it.
    """
    _seed_health(warehouse)
    cycles = {row["cycle_id"]: row for row in _dicts(warehouse, "marts_health_cycles")}
    assert cycles["cycle-running"]["end_at"] is None
    assert cycles["cycle-running"]["predicted_end"] is None
    assert cycles["cycle-done"]["end_at"] == TS.replace(hour=23)


@pytest.mark.parametrize(
    "logical",
    [
        "marts_health_cycles",
        "marts_health_sleeps",
        "marts_health_recoveries",
        "marts_health_workouts",
    ],
)
def test_health_mart_translates_every_exposed_timestamp_or_none(
    warehouse: PostgresWarehouse, logical: str
) -> None:
    """Per column, because a partial translation MANUFACTURES an inconsistency.

    The sources are internally consistent: every absent timestamp is the epoch.
    A view that NULLIFs one column and forgets its sibling does not inherit a
    problem, it invents one — and then ORDER BY, MIN(), COALESCE and IS NULL
    each disagree depending on which column was asked. Seeding a row whose
    every timestamp is the sentinel and asserting the whole column set comes
    back NULL is the only check that scales with the column list.
    """
    _seed_health(warehouse)
    # Every seeded row above already carries the sentinel in the timestamps its
    # source did not set; the row below carries it in ALL of them.
    warehouse.insert_whoop_cycles(
        [_row(WHOOP_CYCLE_COLUMNS, account="sentinel", cycle_id="c", sync_version=1)]
    )
    warehouse.insert_whoop_sleeps(
        [_row(WHOOP_SLEEP_COLUMNS, account="sentinel", sleep_id="s", sync_version=1)]
    )
    warehouse.insert_whoop_recoveries(
        [_row(WHOOP_RECOVERY_COLUMNS, account="sentinel", cycle_id="c", sync_version=1)]
    )
    warehouse.insert_whoop_workouts(
        [_row(WHOOP_WORKOUT_COLUMNS, account="sentinel", workout_id="w", sync_version=1)]
    )

    timestamps = [
        column
        for column, data_type in _column_types(warehouse, logical)
        if data_type == "timestamp with time zone"
    ]
    assert timestamps, logical
    row = next(row for row in _dicts(warehouse, logical) if row["account"] == "sentinel")
    for column in timestamps:
        assert row[column] is None, f"{logical}.{column} still exposes the epoch sentinel"


def test_voice_memo_mart_column_order_only_ever_grows_at_the_end(
    warehouse: PostgresWarehouse,
) -> None:
    """The deployed view must be replaceable in place.

    ``CREATE OR REPLACE VIEW`` refuses to drop, rename, retype or reorder an
    existing view's columns; it will only accept new ones appended. When it
    refuses, ``_ensure_view`` falls back to dropping and recreating, which on
    this view means taking the two marts_calendar transcript views down with
    it. Pinning the exact prefix — read from the live production view on
    2026-08-26 — keeps a routine edit from turning into that.
    """
    _seed_voice_memos(warehouse)
    deployed = [
        ("source", "text"),
        ("account", "text"),
        ("recording_id", "text"),
        ("recorded_at", "timestamp with time zone"),
        ("duration_seconds", "numeric"),
        ("title", "text"),
        ("source_title", "text"),
        ("filename", "text"),
        ("summary", "text"),
        ("transcript", "text"),
        ("participants_json", "text"),
        ("action_items_json", "text"),
        ("evidence_json", "text"),
        ("calendar_event_id", "text"),
        ("calendar_confidence", "double precision"),
        ("meeting_start_at", "timestamp with time zone"),
        ("meeting_end_at", "timestamp with time zone"),
        ("enrichment_title", "text"),
        ("enrichment_provider", "text"),
        ("enrichment_model", "text"),
        ("enrichment_prompt_version", "text"),
        ("enriched_at", "timestamp with time zone"),
        ("transcript_provider", "text"),
        ("content_type", "text"),
        ("size_bytes", "bigint"),
        ("content_sha256", "text"),
        ("storage_backend", "text"),
        ("storage_key", "text"),
        ("storage_file_id", "text"),
        ("storage_url", "text"),
        ("recording_url", "text"),
        ("is_deleted", "bigint"),
        ("ingested_at", "timestamp with time zone"),
    ]
    actual = _column_types(warehouse, "marts_voice_memos_recordings")
    assert actual[: len(deployed)] == deployed
    assert actual[len(deployed) :] == [
        ("transcribed_at", "timestamp with time zone"),
        ("transcript_model", "text"),
        ("provider_transcript_id", "text"),
        ("call_metadata_json", "text"),
    ]


def test_enrichment_failures_against_an_older_transcript_do_not_block_a_new_one(
    warehouse: PostgresWarehouse,
) -> None:
    """The error budget counts failures against the CURRENT transcript only.

    Two recordings failed enrichment five times in April and then succeeded, so
    after a 2026-10-04 re-transcription (repairing a corrupted transcript) the
    lifetime count kept them out of the queue for good.
    """
    from personal_data_warehouse.apple_voice_memos_enrichment import load_enrichment_candidates

    _seed_voice_memos(warehouse)
    warehouse.ensure_agent_tables()

    def fail(at: datetime, attempt: int) -> None:
        warehouse.insert_apple_voice_memos_enrichments(
            [
                _row(
                    VOICE_MEMO_ENRICHMENT_COLUMNS,
                    source="apple_voice_memos",
                    account="zach",
                    recording_id="rec-1",
                    content_sha256="sha-1",
                    provider="agent",
                    model="m",
                    prompt_version=f"failed-{at.isoformat()}-{attempt}",
                    status="error",
                    error="boom",
                    created_at=at,
                    sync_version=attempt,
                )
            ]
        )

    def transcribe(completed_at: datetime) -> None:
        warehouse.insert_apple_voice_memos_transcription_runs(
            [
                _row(
                    VOICE_MEMO_TRANSCRIPTION_RUN_COLUMNS,
                    source="apple_voice_memos",
                    account="zach",
                    recording_id="rec-1",
                    content_sha256="sha-1",
                    provider="assemblyai",
                    provider_transcript_id="tid-1",
                    status="completed",
                    transcript_text="run transcript",
                    requested_at=completed_at,
                    completed_at=completed_at,
                    sync_version=int(completed_at.timestamp()),
                )
            ]
        )

    def candidates() -> set[str]:
        return {
            row["recording_id"]
            for row in load_enrichment_candidates(
                warehouse, provider="agent", prompt_version="v2", limit=None, max_error_attempts=5
            )
        }

    for attempt in range(5):
        fail(datetime(2026, 4, 20, tzinfo=UTC), attempt)
    transcribe(datetime(2026, 10, 4, tzinfo=UTC))
    assert "rec-1" in candidates()

    for attempt in range(5):
        fail(datetime(2026, 10, 5, tzinfo=UTC), attempt)
    assert "rec-1" not in candidates()
