"""Exercise the actual HTTP feed's SQL against the unified voice mart."""
from datetime import UTC, datetime, timedelta
from pathlib import Path
import os
import subprocess
import json
import socket
import time
import psycopg2
import pytest
from personal_data_warehouse import postgres as postgres_module
from personal_data_warehouse.postgres import PostgresWarehouse
from personal_data_warehouse.schema import (
    VOICE_MEMO_ENRICHMENT_COLUMNS,
    VOICE_MEMO_TRANSCRIPT_SEGMENT_COLUMNS,
    VOICE_MEMO_TRANSCRIPTION_RUN_COLUMNS,
)

pytestmark = pytest.mark.local_integration

from tests.test_marts_layering import _row
from tests.test_voice_memo_continuity import warehouse, _seed, _transcribe


def test_feed_only_exposes_recent_transcribed_and_enriched_recordings(warehouse):
    now = datetime.now(UTC)
    _seed(warehouse, [
        ("ready", now - timedelta(hours=1), 20, "Complete contents"),
        ("old", now - timedelta(hours=49), 20, "Old contents"),
        ("future", now + timedelta(hours=1), 20, "Future contents"),
        ("pending", now - timedelta(hours=2), 20, "Pending contents"),
        ("untranscribed", now - timedelta(hours=3), 20, "No transcript yet"),
        ("deleted", now - timedelta(hours=4), 20, "Deleted contents"),
        ("retranscribed", now - timedelta(hours=5), 20, "Stale enrichment"),
    ])
    warehouse._command("DELETE FROM @apple_voice_memos_enrichments WHERE recording_id = 'pending'")
    warehouse._command("DELETE FROM @apple_voice_memos_transcription_runs WHERE recording_id = 'untranscribed'")
    warehouse._command("UPDATE @apple_voice_memos_files SET is_deleted = 1 WHERE recording_id = 'deleted'")
    _transcribe(warehouse, "retranscribed", "new-transcript", now)
    warehouse._ensure_voice_memos_mart_views()
    source = Path("app/internal/externalfeeds/registry.go").read_text()
    sql = source.split("const voiceFeedSQL = `", 1)[1].split("`", 1)[0]
    rows = [json.loads(row["payload_json"]) for row in warehouse._query_dicts(sql)]
    assert [row["recording_id"] for row in rows] == ["ready"]
    assert rows[0]["transcript"] == "Complete contents"
    assert rows[0]["summary"] == "Summary ready"
    assert rows[0]["calendar_event_id"] is None  # unmatched is a valid completed outcome


def test_existing_token_table_gains_usage_counter(warehouse):
    warehouse.ensure_app_access_token_tables()
    warehouse._command("ALTER TABLE @app_access_tokens DROP COLUMN request_count")
    warehouse.ensure_app_access_token_tables()
    columns = warehouse._query_dicts("SELECT request_count FROM @app_access_tokens LIMIT 1")
    assert columns == []


def test_go_token_persistence_and_usage_against_disposable_postgres():
    from tests.go_test_runner import run_go_test

    result = run_go_test(
        "./internal/accesstokens",
        run_pattern="^TestPostgresStoreRoundTripsTheTokenLifecycle$",
        env={**os.environ, "PDW_TEST_POSTGRES_URL": os.environ["POSTGRES_DATABASE_URL"]},
        verbose=True,
        timeout=120,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert "SKIP" not in result.stdout


def test_go_projection_cursor_with_concurrent_and_backdated_arrivals():
    from tests.go_test_runner import run_go_test

    # Use the same physical names and real expander as the running app. Each
    # integration test owns a disposable database; no SQL rewriting is needed.
    wh = PostgresWarehouse(os.environ["POSTGRES_DATABASE_URL"])
    wh.ensure_external_feed_tables()
    result = run_go_test(
        "./internal/externalfeeds",
        run_pattern="^(TestPostgresProjectionCursor|TestPostgresRefreshIsRateLimited)$",
        env={**os.environ, "PDW_EXTERNAL_FEED_TEST_URL": os.environ["POSTGRES_DATABASE_URL"]},
        verbose=True,
        timeout=120,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert "SKIP" not in result.stdout
    assert "--- PASS: TestPostgresRefreshIsRateLimited" in result.stdout


def test_real_go_app_serves_python_provisioned_memos_with_an_issued_key(tmp_path):
    """Real catalog expansion, real app process and real HTTP via curl."""
    from tests.go_test_runner import compiled_go_binary

    wh = PostgresWarehouse(os.environ["POSTGRES_DATABASE_URL"])
    now = datetime.now(UTC)
    _seed(wh, [
        ("ready", now - timedelta(hours=1), 20, "Expected memo contents"),
        ("old", now - timedelta(hours=49), 20, "Expired window"),
        ("stale", now - timedelta(hours=2), 20, "Stale enrichment"),
    ])
    _transcribe(wh, "stale", "new-transcript", now)
    wh.ensure_upstream_mutation_tables()
    wh.ensure_timeline_tables()
    binary = compiled_go_binary("./cmd/pdw-mcp", timeout=180)
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    base = f"http://127.0.0.1:{port}"
    master = "disposable-feed-test-master-secret-32-chars"
    env = {"PATH": os.environ["PATH"], "POSTGRES_DATABASE_URL": os.environ["POSTGRES_DATABASE_URL"],
           "MCP_ADDR": f"127.0.0.1:{port}", "MCP_BASE_URL": base, "PDW_SECRET_TOKEN": master}
    body_path, headers_path = tmp_path / "response.json", tmp_path / "headers.txt"

    def curl(path, key="", data=None, etag=None):
        args = ["curl", "--silent", "--show-error", "--max-time", "5", "--output", str(body_path),
                "--dump-header", str(headers_path), "--write-out", "%{http_code}"]
        if key:
            args += ["--header", f"Authorization: Bearer e2e:{key}"]
        if etag:
            args += ["--header", f"If-None-Match: {etag}"]
        if data is not None:
            args += ["--header", "Content-Type: application/json", "--data-binary", "@-"]
        result = subprocess.run([*args, base + path], input=json.dumps(data) if data is not None else None,
                                text=True, capture_output=True, timeout=10)
        return result.returncode, result.stdout, body_path.read_text() if body_path.exists() else ""

    with (tmp_path / "server.log").open("w+") as log:
        process = subprocess.Popen([str(binary)], env=env, stdout=log, stderr=log)
        try:
            deadline = time.monotonic() + 30
            while True:
                _, status, _ = curl("/healthz")
                if status == "204":
                    break
                if process.poll() is not None or time.monotonic() >= deadline:
                    log.seek(0)
                    pytest.fail("disposable app did not start: " + log.read()[-4000:])
                time.sleep(0.05)
            _, status, body = curl("/api/auth/tokens", master, {
                "client_name": "e2e-consumer", "scope": "feed:voice-memos", "expires_at": "2030-01-02T03:04:00Z"})
            assert status == "201", body
            issued = json.loads(body)
            assert issued["info"]["expires_at"] == "2030-01-02T03:04:00Z"
            key = issued["token"]
            _, status, body = curl("/api/external-feeds/voice-memos", key)
            assert status == "200", body
            page = json.loads(body)
            assert [row["recording_id"] for row in page["recordings"]] == ["ready"]
            assert page["recordings"][0]["transcript"] == "Expected memo contents"
            path = "/api/external-feeds/voice-memos?since=" + page["next_cursor"]
            _, status, body = curl(path, key)
            assert status == "200", body
            assert json.loads(body)["recordings"] == []
            etag = next(line.split(":", 1)[1].strip() for line in headers_path.read_text().splitlines() if line.lower().startswith("etag:"))
            assert curl(path, key, etag=etag)[1] == "304"
            print("Disposable cmd/pdw-mcp + Python ensure + issued key + curl: HTTP 200, expected memo; idle poll HTTP 304")
        finally:
            process.terminate()
            try:
                process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)


FILES_BY_SOURCE = {
    "apple_voice_memos": "apple_voice_memos_files",
    "google_recorder": "google_recorder_recordings",
    "alice_voice_recordings": "alice_voice_recordings",
    "android_call_recordings": "android_call_recordings_recordings",
    "android_voicemails": "android_voicemails_voicemails",
}


def _recording(wh, recording_id, *, source="google_recorder", labels=("A",), text="Raw words", title="Quick note"):
    """One recent recording with a completed transcript and NO enrichment yet.

    ``labels`` holds one speaker label per transcript segment; None means the
    run row is stored and its segments are not.
    """
    recorded_at = datetime.now(UTC) - timedelta(minutes=10)
    row = {
        "account": "owner", "recording_id": recording_id, "title": title, "filename": f"{recording_id}.m4a",
        "content_type": "audio/mp4", "content_sha256": f"sha-{recording_id}", "recorded_at": recorded_at,
        "ingested_at": recorded_at, "sync_version": 1,
    }
    wh._insert_rows(FILES_BY_SOURCE[source], [row], tuple(row))
    _run(wh, recording_id, source=source, text=text, completed_at=recorded_at + timedelta(minutes=1))
    if labels is not None:
        _labels(wh, recording_id, labels, source=source)


def _run(wh, recording_id, *, completed_at, source="google_recorder", text="Raw words", transcript_id="t1", sha=None):
    wh.insert_apple_voice_memos_transcription_runs([_row(
        VOICE_MEMO_TRANSCRIPTION_RUN_COLUMNS, source=source, account="owner", recording_id=recording_id,
        content_sha256=sha or f"sha-{recording_id}", provider="assemblyai", provider_transcript_id=transcript_id,
        status="completed", transcript_text=text, requested_at=completed_at, completed_at=completed_at,
        sync_version=1,
    )])


def _labels(wh, recording_id, labels, *, source="google_recorder", transcript_id="t1"):
    wh.replace_voice_recording_transcript_segments(
        source=source, account="owner", recording_id=recording_id, provider="assemblyai",
        provider_transcript_id=transcript_id,
        rows=[_row(
            VOICE_MEMO_TRANSCRIPT_SEGMENT_COLUMNS, source=source, account="owner", recording_id=recording_id,
            provider="assemblyai", provider_transcript_id=transcript_id, segment_index=index, speaker_label=label,
            text="words", words_json="[]", sync_version=1,
        ) for index, label in enumerate(labels)],
    )


def _enrich(wh, recording_id, *, created_at, source="google_recorder"):
    wh.insert_apple_voice_memos_enrichments([_row(
        VOICE_MEMO_ENRICHMENT_COLUMNS, source=source, account="owner", recording_id=recording_id,
        content_sha256=f"sha-{recording_id}", provider="agent", model="m", prompt_version="v1", status="completed",
        title="AI title", transcript="AI words", summary="AI summary", participants_json='["Speaker One"]',
        action_items_json='["Do it"]', evidence_json='["Heard it"]', calendar_event_id="event-1",
        calendar_confidence=0.9, start_at=created_at, end_at=created_at, created_at=created_at, sync_version=1,
    )])


def _feed(wh):
    """The feed's rows by recording id, from the SQL literal the Go app runs."""
    source = Path("app/internal/externalfeeds/registry.go").read_text()
    sql = source.split("const voiceFeedSQL = `", 1)[1].split("`", 1)[0]
    rows = [json.loads(row["payload_json"]) for row in wh._query_dicts(sql)]
    assert len({(r["source"], r["account"], r["recording_id"]) for r in rows}) == len(rows)
    return {row["recording_id"]: row for row in rows}


@pytest.fixture()
def voice(warehouse):
    warehouse.ensure_apple_voice_memos_tables(backfill_content_hashes=False)
    warehouse.ensure_alice_voice_recordings_tables()
    # A one-speaker memo beside every waiting case: "nothing is listed" alone
    # would also pass for a feed that lists no memo early at all.
    _recording(warehouse, "control")
    return warehouse


ENRICHMENT_FIELDS = (
    "summary", "participants_json", "action_items_json", "evidence_json", "calendar_event_id",
    "calendar_confidence", "meeting_start_at", "meeting_end_at", "enriched_at",
)


@pytest.mark.parametrize("source", ["google_recorder", "apple_voice_memos"])
def test_one_speaker_owner_memo_is_listed_before_enrichment(voice, source):
    _recording(voice, "solo", source=source, labels=("A", "A"))
    _recording(voice, "untitled", source=source, title="")

    rows = _feed(voice)

    assert set(rows) == {"control", "solo", "untitled"}
    assert (rows["solo"]["source"], rows["solo"]["title"], rows["solo"]["transcript"]) == (
        source, "Quick note", "Raw words")
    assert rows["untitled"]["title"] == "untitled.m4a"
    assert rows["solo"]["transcribed_at"] is not None
    assert {field: rows["solo"][field] for field in ENRICHMENT_FIELDS} == dict.fromkeys(ENRICHMENT_FIELDS)


def test_two_speakers_wait_for_enrichment(voice):
    _recording(voice, "talk", labels=("A", "B", "A"))
    assert set(_feed(voice)) == {"control"}
    _enrich(voice, "talk", created_at=datetime.now(UTC))
    rows = _feed(voice)
    assert set(rows) == {"control", "talk"}
    assert rows["talk"]["transcript"] == "AI words"


@pytest.mark.parametrize(
    "labels",
    [None, ("",), ("  ",), ("A", ""), ("", "A")],
    ids=["segments-not-written", "empty", "blank", "label-then-empty", "empty-then-label"],
)
def test_transcript_without_complete_speaker_labels_waits(voice, labels):
    _recording(voice, "unlabelled", labels=labels)
    assert set(_feed(voice)) == {"control"}


def test_labels_of_another_transcript_never_count(voice):
    # The run row lands before its segments, so for a moment the recording's
    # only labels are those of the transcript it replaced.
    _recording(voice, "replaced", labels=("A",))
    assert set(_feed(voice)) == {"control", "replaced"}
    _run(voice, "replaced", completed_at=datetime.now(UTC), transcript_id="t2")
    assert set(_feed(voice)) == {"control"}


def test_transcript_of_replaced_audio_waits(voice):
    _recording(voice, "grown")
    assert set(_feed(voice)) == {"control", "grown"}
    _run(voice, "grown", completed_at=datetime.now(UTC), sha="sha-of-the-shorter-file")
    assert set(_feed(voice)) == {"control"}


@pytest.mark.parametrize("text", ["", "   ", "\n\t "], ids=["empty", "spaces", "newlines"])
def test_empty_transcript_is_never_listed_early(voice, text):
    _recording(voice, "silent", text=text)
    assert set(_feed(voice)) == {"control"}


def test_deleted_memo_is_never_listed(voice):
    _recording(voice, "gone")
    assert set(_feed(voice)) == {"control", "gone"}
    voice._command("UPDATE @google_recorder_recordings SET is_deleted = 1 WHERE recording_id = 'gone'")
    assert set(_feed(voice)) == {"control"}
    _enrich(voice, "gone", created_at=datetime.now(UTC))
    assert set(_feed(voice)) == {"control"}


@pytest.mark.parametrize("source", ["android_call_recordings", "android_voicemails", "alice_voice_recordings"])
def test_other_sources_wait_for_enrichment_even_with_one_speaker(voice, source):
    _recording(voice, "other", source=source)
    assert set(_feed(voice)) == {"control"}
    _enrich(voice, "other", source=source, created_at=datetime.now(UTC))
    assert set(_feed(voice)) == {"control", "other"}


def test_new_transcript_of_an_enriched_memo_is_listed_without_the_stale_enrichment(voice):
    now = datetime.now(UTC)
    _recording(voice, "again")
    _enrich(voice, "again", created_at=now - timedelta(minutes=5))
    assert _feed(voice)["again"]["title"] == "AI title"

    # One speaker again: the new raw words, never the enrichment of the old ones.
    _run(voice, "again", completed_at=now - timedelta(minutes=4), transcript_id="t2", text="New raw words")
    _labels(voice, "again", ("A",), transcript_id="t2")
    row = _feed(voice)["again"]
    assert (row["title"], row["transcript"]) == ("Quick note", "New raw words")
    assert {field: row[field] for field in ENRICHMENT_FIELDS} == dict.fromkeys(ENRICHMENT_FIELDS)
    _enrich(voice, "again", created_at=now - timedelta(minutes=3))
    assert _feed(voice)["again"]["title"] == "AI title"

    # Two speakers now: it waits, like any conversation.
    _run(voice, "again", completed_at=now - timedelta(minutes=2), transcript_id="t3")
    _labels(voice, "again", ("A", "B"), transcript_id="t3")
    assert set(_feed(voice)) == {"control"}
    _enrich(voice, "again", created_at=now - timedelta(minutes=1))
    assert set(_feed(voice)) == {"control", "again"}


def test_a_transcripts_segments_are_stored_all_or_nothing(voice, monkeypatch):
    # A long transcript is inserted in pages. Half of a conversation's segments
    # can hold one speaker, which the feed would read as a one-speaker memo.
    monkeypatch.setitem(postgres_module.POSTGRES_INSERT_PAGE_SIZES, "apple_voice_memos_transcript_segments", 1)
    voice._command("ALTER TABLE @apple_voice_memos_transcript_segments ADD CHECK (speaker_label <> 'B')")
    _recording(voice, "long", labels=None)
    with pytest.raises(psycopg2.errors.CheckViolation):
        _labels(voice, "long", ("A", "B"))
    assert voice._query(
        "SELECT count(*) FROM @apple_voice_memos_transcript_segments WHERE recording_id = 'long'"
    ) == [(0,)]
    assert set(_feed(voice)) == {"control"}


def test_a_failed_segment_write_reports_its_own_error_when_the_rollback_fails_too(voice, monkeypatch):
    # On a lost connection the ROLLBACK fails as well; the first error is the
    # one to report.
    def lost(_rows):
        raise RuntimeError("the insert failed")

    def command(sql, params=None):
        if sql == "ROLLBACK":
            raise psycopg2.InterfaceError("connection already closed")

    with monkeypatch.context() as patched:
        patched.setattr(voice, "insert_apple_voice_memos_transcript_segments", lost)
        patched.setattr(voice, "_command", command)
        with pytest.raises(RuntimeError, match="the insert failed"):
            _labels(voice, "control", ("A",))


def test_go_feed_delivers_an_early_memo_once_more_when_it_is_enriched():
    from tests.go_test_runner import run_go_test

    # The Go app has no test namespace, so neither does this warehouse.
    wh = PostgresWarehouse(os.environ["POSTGRES_DATABASE_URL"])
    wh.ensure_apple_voice_memos_tables(backfill_content_hashes=False)
    wh.ensure_alice_voice_recordings_tables()
    wh.ensure_external_feed_tables()
    result = run_go_test(
        "./internal/externalfeeds",
        run_pattern="^TestPostgresOneSpeakerMemoArrivesEarlyThenRevised$",
        env={**os.environ, "PDW_EXTERNAL_FEED_TEST_URL": os.environ["POSTGRES_DATABASE_URL"]},
        verbose=True,
        timeout=120,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert "--- PASS: TestPostgresOneSpeakerMemoArrivesEarlyThenRevised" in result.stdout
