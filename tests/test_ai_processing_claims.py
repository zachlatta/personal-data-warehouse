"""Tests for durable per-(checksum, task, prompt_version) AI processing claims."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
import hashlib
from io import BytesIO

from PIL import Image
import pytest

from personal_data_warehouse.agent_runner import AgentRunRequest, AgentRunResult
from personal_data_warehouse.file_attachment_enrichment import (
    GMAIL_SOURCE,
    STATUS_OK,
    FileAttachmentEnrichmentRunner,
)
from personal_data_warehouse.postgres import PostgresWarehouse
from tests.conftest import cleanup_test_warehouse, make_test_schema
from tests.test_marts_layering import _postgres_url

NOW = datetime(2026, 6, 11, 12, 0, tzinfo=UTC)


@pytest.fixture()
def warehouse():
    wh = PostgresWarehouse(_postgres_url(), schema=make_test_schema("ai_claims"))
    try:
        wh.ensure_agent_tables()
        yield wh
    finally:
        cleanup_test_warehouse(wh)


def _png_bytes() -> bytes:
    img = Image.new("RGB", (64, 64))
    img.putdata([((x * 7) % 256, (y * 11) % 256, ((x + y) * 5) % 256) for y in range(64) for x in range(64)])
    buf = BytesIO()
    img.save(buf, format="PNG")
    return buf.getvalue()


def test_postgres_claim_lifecycle_and_lease_expiry(warehouse) -> None:
    first = warehouse.claim_ai_processing(
        content_sha256="sha-item-1",
        task_type="gmail_attachment_enrichment",
        prompt_version="v1",
        run_id="agent-1",
        subject_id="sha-item-1",
        claimed_at=NOW,
        lease_seconds=300,
    )
    assert first["acquired"] is True
    assert first["claim"]["status"] == "in_progress"

    # Concurrent worker while lease is live cannot acquire.
    concurrent = warehouse.claim_ai_processing(
        content_sha256="sha-item-1",
        task_type="gmail_attachment_enrichment",
        prompt_version="v1",
        run_id="agent-2",
        subject_id="sha-item-1",
        claimed_at=NOW + timedelta(seconds=60),
        lease_seconds=300,
    )
    assert concurrent["acquired"] is False
    assert concurrent["claim"]["run_id"] == "agent-1"

    # After lease expiry (crashed worker), a new worker reclaims and sees prior_run_id.
    reclaimed = warehouse.claim_ai_processing(
        content_sha256="sha-item-1",
        task_type="gmail_attachment_enrichment",
        prompt_version="v1",
        run_id="agent-3",
        subject_id="sha-item-1",
        claimed_at=NOW + timedelta(seconds=301),
        lease_seconds=300,
    )
    assert reclaimed["acquired"] is True
    assert reclaimed["prior_status"] == "in_progress"
    assert reclaimed["prior_run_id"] == "agent-1"

    # Completing the claim permanently blocks re-acquisition for that key.
    warehouse.complete_ai_processing_claim(
        content_sha256="sha-item-1",
        task_type="gmail_attachment_enrichment",
        prompt_version="v1",
        run_id="agent-3",
        completed_at=NOW + timedelta(seconds=310),
    )
    after_done = warehouse.claim_ai_processing(
        content_sha256="sha-item-1",
        task_type="gmail_attachment_enrichment",
        prompt_version="v1",
        run_id="agent-4",
        subject_id="sha-item-1",
        claimed_at=NOW + timedelta(hours=2),
        lease_seconds=300,
    )
    assert after_done["acquired"] is False
    assert after_done["claim"]["status"] == "completed"
    assert after_done["claim"]["run_id"] == "agent-3"


def test_attachment_runner_claim_prevents_duplicate_payment_and_recovers_after_crash(warehouse) -> None:
    content = _png_bytes()
    sha = hashlib.sha256(content).hexdigest()
    warehouse.ensure_tables()
    warehouse.ensure_file_attachment_enrichment_tables()
    warehouse._command(
        """
        INSERT INTO @gmail_attachments (
            account, message_id, part_id, attachment_id, filename, mime_type, size,
            content_sha256, storage_backend, storage_key, storage_file_id, storage_url,
            storage_status, internal_date, synced_at, is_deleted, sync_version
        ) VALUES (
            'user@example.com', 'msg-claim-1', '1', 'att-claim-1', 'receipt.png',
            'image/png', %s, %s, 'google_drive', 'gmail-attachments/library/receipt.png',
            'drive-claim-1', '', 'stored', %s, %s, 0, 1
        )
        """,
        (max(len(content), 2048), sha, NOW, NOW),
    )

    class FakeStore:
        def get_object(self, _ref) -> bytes:
            return content

    class FakeLogger:
        def info(self, *_args) -> None:
            pass

        def warning(self, *_args) -> None:
            pass

    class FakeAgent:
        def __init__(self) -> None:
            self.requests: list[AgentRunRequest] = []

        def _reply(self, request: AgentRunRequest) -> AgentRunResult:
            self.requests.append(request)
            return AgentRunResult(
                run_id=request.run_id,
                provider=request.provider or "codex",
                model=request.model or "fake-model",
                task_type=request.task_type,
                subject_id=request.subject_id,
                prompt_version=request.prompt_version,
                input_sha256=request.input_sha256,
                status="completed",
                final_output_json={
                    "is_useful": True,
                    "document_type": "receipt",
                    "summary": "Example receipt image.",
                    "visible_text": ["TOTAL 12.00"],
                    "entities": ["Example Shop"],
                    "search_keywords": ["receipt"],
                    "uncertainties": [],
                },
                error="",
                exit_code=0,
                started_at=NOW,
                completed_at=NOW + timedelta(seconds=5),
                events=[],
            )

        def run(self, request: AgentRunRequest) -> AgentRunResult:
            return self._reply(request)

        def run_with_pdw(self, request: AgentRunRequest, **_kwargs) -> AgentRunResult:
            return self._reply(request)

    agent = FakeAgent()

    # 1. Active claim held by another worker skips without calling the agent.
    warehouse.claim_ai_processing(
        content_sha256=sha,
        task_type=GMAIL_SOURCE.task_type,
        prompt_version=GMAIL_SOURCE.prompt_version,
        run_id="agent-other-worker",
        subject_id=sha,
        claimed_at=NOW,
        lease_seconds=300,
    )
    runner_during = FileAttachmentEnrichmentRunner(
        source=GMAIL_SOURCE,
        warehouse=warehouse,
        agent=agent,
        object_store_factory=lambda _account: FakeStore(),
        logger=FakeLogger(),
        provider="codex",
        now=lambda: NOW + timedelta(seconds=60),
        claim_lease_seconds=300,
    )
    skipped = runner_during.sync(limit=10)
    assert skipped.attachments_enriched == 0
    assert skipped.attachments_failed == 0
    assert agent.requests == []

    # 2. Once expired, worker reclaims, pays once, and crashes before persisting enrichment row.
    original_insert = warehouse.insert_attachment_enrichments
    fail_once = {"triggered": False}

    def crash_on_first_insert(rows):
        if not fail_once["triggered"]:
            fail_once["triggered"] = True
            raise RuntimeError("simulated restart before enrichment insert")
        return original_insert(rows)

    warehouse.insert_attachment_enrichments = crash_on_first_insert
    runner_after = FileAttachmentEnrichmentRunner(
        source=GMAIL_SOURCE,
        warehouse=warehouse,
        agent=agent,
        object_store_factory=lambda _account: FakeStore(),
        logger=FakeLogger(),
        provider="codex",
        now=lambda: NOW + timedelta(seconds=301),
        claim_lease_seconds=300,
    )
    try:
        failed = runner_after.sync(limit=10)
    finally:
        warehouse.insert_attachment_enrichments = original_insert

    assert failed.attachments_failed == 1
    assert len(agent.requests) == 1

    # 3. Retry recovers from completed claim / agent_runs without calling the agent again.
    recovered = runner_after.sync(limit=10)
    assert recovered.attachments_enriched == 1
    assert len(agent.requests) == 1
    rows = warehouse._query_dicts(
        "SELECT text_extraction_status, text FROM @file_attachment_enrichments "
        "WHERE content_sha256 = %s AND ai_provider = 'agent_codex'",
        (sha,),
    )
    assert any(r["text_extraction_status"] == STATUS_OK and "Example receipt" in r["text"] for r in rows)


def test_attachment_runner_retries_after_completed_run_with_invalid_output(warehouse) -> None:
    content = _png_bytes()
    sha = hashlib.sha256(content).hexdigest()
    warehouse.ensure_tables()
    warehouse.ensure_file_attachment_enrichment_tables()
    warehouse._command(
        """
        INSERT INTO @gmail_attachments (
            account, message_id, part_id, attachment_id, filename, mime_type, size,
            content_sha256, storage_backend, storage_key, storage_file_id, storage_url,
            storage_status, internal_date, synced_at, is_deleted, sync_version
        ) VALUES (
            'user@example.com', 'msg-invalid-1', '1', 'att-invalid-1', 'receipt.png',
            'image/png', %s, %s, 'google_drive', 'gmail-attachments/library/receipt-invalid.png',
            'drive-invalid-1', '', 'stored', %s, %s, 0, 1
        )
        """,
        (max(len(content), 2048), sha, NOW, NOW),
    )

    class FakeStore:
        def get_object(self, _ref) -> bytes:
            return content

    class FakeLogger:
        def info(self, *_args) -> None:
            pass

        def warning(self, *_args) -> None:
            pass

    good_output = {
        "is_useful": True,
        "document_type": "receipt",
        "summary": "Example receipt image.",
        "visible_text": ["TOTAL 12.00"],
        "entities": ["Example Shop"],
        "search_keywords": ["receipt"],
        "uncertainties": [],
    }

    class FlakyOutputAgent:
        def __init__(self) -> None:
            self.calls = 0

        def _reply(self, request: AgentRunRequest) -> AgentRunResult:
            self.calls += 1
            if self.calls == 1:
                # Exits 0 (status='completed') but fails validation (empty summary).
                return AgentRunResult(
                    run_id=request.run_id,
                    provider="codex",
                    model="fake-model",
                    task_type=request.task_type,
                    subject_id=request.subject_id,
                    prompt_version=request.prompt_version,
                    input_sha256=request.input_sha256,
                    status="completed",
                    final_output_json={**good_output, "summary": ""},
                    error="",
                    exit_code=0,
                    started_at=NOW,
                    completed_at=NOW + timedelta(seconds=5),
                    events=[],
                )
            if self.calls == 2:
                # Second attempt raises a transient container error while the older
                # invalid completed run is still in ops.ai_processing_agent_runs.
                return AgentRunResult(
                    run_id=request.run_id,
                    provider="codex",
                    model="fake-model",
                    task_type=request.task_type,
                    subject_id=request.subject_id,
                    prompt_version=request.prompt_version,
                    input_sha256=request.input_sha256,
                    status="error",
                    final_output_json={},
                    error="transient container failure",
                    exit_code=1,
                    started_at=NOW + timedelta(hours=1),
                    completed_at=NOW + timedelta(hours=1, seconds=5),
                    events=[],
                )
            return AgentRunResult(
                run_id=request.run_id,
                provider="codex",
                model="fake-model",
                task_type=request.task_type,
                subject_id=request.subject_id,
                prompt_version=request.prompt_version,
                input_sha256=request.input_sha256,
                status="completed",
                final_output_json=good_output,
                error="",
                exit_code=0,
                started_at=NOW + timedelta(hours=2),
                completed_at=NOW + timedelta(hours=2, seconds=5),
                events=[],
            )

        def run(self, request: AgentRunRequest) -> AgentRunResult:
            return self._reply(request)

        def run_with_pdw(self, request: AgentRunRequest, **_kwargs) -> AgentRunResult:
            return self._reply(request)

    agent = FlakyOutputAgent()

    # Attempt 1: invalid output must fail the claim (not mark completed).
    r1 = FileAttachmentEnrichmentRunner(
        source=GMAIL_SOURCE,
        warehouse=warehouse,
        agent=agent,
        object_store_factory=lambda _account: FakeStore(),
        logger=FakeLogger(),
        provider="codex",
        now=lambda: NOW,
    ).sync(limit=10)
    assert r1.attachments_failed == 1
    assert r1.attachments_enriched == 0
    claims_after_1 = warehouse._query_dicts(
        "SELECT status FROM @agent_claims WHERE content_sha256 = %s", (sha,)
    )
    assert claims_after_1 == [{"status": "failed"}]

    # Attempt 2: transient error with older invalid completed run must ALSO keep claim failed.
    r2 = FileAttachmentEnrichmentRunner(
        source=GMAIL_SOURCE,
        warehouse=warehouse,
        agent=agent,
        object_store_factory=lambda _account: FakeStore(),
        logger=FakeLogger(),
        provider="codex",
        now=lambda: NOW + timedelta(hours=1),
    ).sync(limit=10)
    assert r2.attachments_failed == 1
    assert r2.attachments_enriched == 0
    claims_after_2 = warehouse._query_dicts(
        "SELECT status FROM @agent_claims WHERE content_sha256 = %s", (sha,)
    )
    assert claims_after_2 == [{"status": "failed"}]

    # Attempt 3: valid output succeeds and completes the claim.
    r3 = FileAttachmentEnrichmentRunner(
        source=GMAIL_SOURCE,
        warehouse=warehouse,
        agent=agent,
        object_store_factory=lambda _account: FakeStore(),
        logger=FakeLogger(),
        provider="codex",
        now=lambda: NOW + timedelta(hours=2),
    ).sync(limit=10)
    assert r3.attachments_enriched == 1
    assert r3.attachments_failed == 0
    assert agent.calls == 3
    claims_after_3 = warehouse._query_dicts(
        "SELECT status FROM @agent_claims WHERE content_sha256 = %s", (sha,)
    )
    assert claims_after_3 == [{"status": "completed"}]
