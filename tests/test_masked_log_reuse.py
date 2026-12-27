"""A masked log line of an agent run is never stored as the reading of Zach's own file.

The workers log a run before they store its reading, and recover a crash from
that log. The log is masked, so a masked answer is read again (or copied from a
full reading already stored), while an unmasked one is still never paid twice.
Every secret here is made up when the test runs.
"""
from __future__ import annotations

from datetime import UTC, datetime, timedelta
import hashlib
from io import BytesIO
import random
import secrets

from PIL import Image
import pytest

from personal_data_warehouse import screen_timelapse_enrichment as screens
from personal_data_warehouse.agent_runner import AgentRunRequest, AgentRunResult
from personal_data_warehouse.file_attachment_enrichment import GMAIL_SOURCE, STATUS_OK, FileAttachmentEnrichmentRunner
from personal_data_warehouse.postgres import PostgresWarehouse
from tests.conftest import cleanup_test_warehouse, make_test_schema
from tests.test_marts_layering import _postgres_url

NOW = datetime(2026, 6, 11, 12, 0, tzinfo=UTC)
LEASE = 300
LATER = NOW + timedelta(seconds=LEASE + 1)


class WorkerKilled(BaseException):
    """Not an Exception: nothing in the worker gets to clean up."""


class Logger:
    def info(self, *_args) -> None:
        pass

    warning = info


class Agent:
    def __init__(self, output: dict) -> None:
        self.output = output
        self.calls = 0

    def run(self, request: AgentRunRequest) -> AgentRunResult:
        self.calls += 1
        at = NOW + timedelta(seconds=self.calls)
        return AgentRunResult(
            run_id=request.run_id, provider="codex", model="fake-model", task_type=request.task_type,
            subject_id=request.subject_id, prompt_version=request.prompt_version, input_sha256="",
            status="completed", final_output_json=self.output, error="", exit_code=0, started_at=at, completed_at=at,
            events=[],
        )

    def run_with_pdw(self, request: AgentRunRequest, **_kwargs) -> AgentRunResult:
        return self.run(request)


def _png() -> bytes:
    image = Image.effect_noise((64, 64), 80)
    buffer = BytesIO()
    image.save(buffer, format="PNG")
    return buffer.getvalue()


class Pass:
    """One enrichment pass over one file, on a real warehouse."""

    task_type: str
    prompt_version: str
    insert_method: str

    def __init__(self, warehouse: PostgresWarehouse, secret_text: str) -> None:
        self.warehouse = warehouse
        self.secret_text = secret_text
        self.content = _png()
        self.sha = hashlib.sha256(self.content).hexdigest()
        self.agent = Agent(self.output())

    def get_object(self, _ref) -> bytes:
        return self.content

    def sync_and_die_before_storing(self) -> None:
        """A worker that logs its paid run and is killed before it stores the reading."""
        original = getattr(self.warehouse, self.insert_method)

        def killed(_rows):
            raise WorkerKilled

        setattr(self.warehouse, self.insert_method, killed)
        try:
            with pytest.raises(WorkerKilled):
                self.sync()
        finally:
            setattr(self.warehouse, self.insert_method, original)
        assert self.agent.calls == 1
        assert self.readings() == []
        (logged,) = self.logged()
        assert (self.secret_text in logged) is ("[REDACTED:" not in logged)

    def logged(self) -> list[str]:
        return [row["final_output_json"] for row in self.warehouse._query_dicts(
            "SELECT final_output_json FROM @agent_runs WHERE task_type = %s ORDER BY completed_at", (self.task_type,))]

    def claims(self) -> list[dict]:
        return self.warehouse._query_dicts(
            "SELECT content_sha256, status, run_id FROM @agent_claims WHERE task_type = %s", (self.task_type,))

    def complete_claim(self) -> None:
        (claim,) = self.claims()
        self.warehouse.complete_ai_processing_claim(
            content_sha256=claim["content_sha256"], task_type=self.task_type, prompt_version=self.prompt_version,
            run_id=claim["run_id"], completed_at=NOW)
        # A worker that lived to complete its claim also let go of the original file.
        self.warehouse._command("DELETE FROM @agent_claims WHERE task_type = 'original_file_reading'")


class AttachmentPass(Pass):
    task_type = GMAIL_SOURCE.task_type
    prompt_version = GMAIL_SOURCE.prompt_version
    insert_method = "insert_attachment_enrichments"

    def __init__(self, warehouse: PostgresWarehouse, secret_text: str) -> None:
        super().__init__(warehouse, secret_text)
        warehouse.ensure_tables()
        warehouse.ensure_file_attachment_enrichment_tables()
        warehouse._command(
            """
            INSERT INTO @gmail_attachments (
                account, message_id, part_id, attachment_id, filename, mime_type, size, content_sha256,
                storage_backend, storage_key, storage_file_id, storage_url, storage_status, internal_date,
                synced_at, is_deleted, sync_version
            ) VALUES ('user@example.com', 'm1', '1', 'a1', 'form.png', 'image/png', 4096, %s,
                'google_drive', 'form.png', 'f1', '', 'stored', %s, %s, 0, 1)
            """,
            (self.sha, NOW, NOW),
        )

    def output(self) -> dict:
        return {"is_useful": True, "document_type": "form", "summary": "Example form.",
                "visible_text": [self.secret_text], "entities": [], "search_keywords": ["form"], "uncertainties": []}

    def sync(self, *, at: datetime = NOW, provider: str = "codex") -> None:
        FileAttachmentEnrichmentRunner(
            source=GMAIL_SOURCE, warehouse=self.warehouse, agent=self.agent, object_store_factory=lambda _account: self,
            logger=Logger(), provider=provider, now=lambda: at, claim_lease_seconds=LEASE,
        ).sync(limit=10)

    def readings(self) -> list[str]:
        return [row["text"] for row in self.warehouse._query_dicts(
            "SELECT text FROM @file_attachment_enrichments WHERE content_sha256 = %s AND ai_provider <> '' "
            "AND text_extraction_status = %s", (self.sha, STATUS_OK))]


class ScreenPass(Pass):
    task_type = screens.SCREEN_DESCRIPTION_TASK_TYPE
    prompt_version = screens.SCREEN_DESCRIPTION_PROMPT_VERSION
    insert_method = "insert_screen_timelapse_descriptions"

    def __init__(self, warehouse: PostgresWarehouse, secret_text: str) -> None:
        super().__init__(warehouse, secret_text)
        warehouse.ensure_screen_timelapse_tables()
        self.add_frame(1)

    def add_frame(self, minutes_ago: int) -> None:
        from tests.test_screen_timelapse_enrichment import _screenshot

        _screenshot(self.warehouse, "workstation-a", NOW - timedelta(minutes=minutes_ago), sha=self.sha,
                    file_id=f"frame-{minutes_ago}")

    def output(self) -> dict:
        return {"screen_state": "locked", "evidence": "screenshot", "app": "Notes", "window_title": "Form",
                "summary": "Example form.", "screen_text": self.secret_text, "uncertainties": []}

    def runner(self, *, at: datetime = NOW) -> screens.ScreenTimelapseEnrichmentRunner:
        return screens.ScreenTimelapseEnrichmentRunner(
            warehouse=self.warehouse, agent=self.agent, object_store=self, logger=Logger(), provider="codex",
            now=lambda: at, claim_lease_seconds=LEASE,
        )

    def sync(self, *, at: datetime = NOW) -> None:
        self.runner(at=at).sync(limit=10)

    def readings(self) -> list[str]:
        return [row["screen_text"] for row in self.warehouse._query_dicts(
            "SELECT screen_text FROM @screen_timelapse_descriptions WHERE status = 'completed'")]


@pytest.fixture
def warehouse():
    wh = PostgresWarehouse(_postgres_url(), schema=make_test_schema("masked_log"))
    try:
        wh.ensure_agent_tables()
        yield wh
    finally:
        cleanup_test_warehouse(wh)


def _tax_id() -> str:
    return f"SSN {random.randint(300, 599)}-{random.randint(10, 99)}-{random.randint(1000, 9999)}"


def _password() -> str:
    return f"password: k7{secrets.token_hex(6)}"


both_passes = pytest.mark.parametrize("pass_type", [AttachmentPass, ScreenPass])
both_secrets = pytest.mark.parametrize("secret", [_tax_id, _password])


def _assert_read_again_once(one: Pass) -> None:
    (reading,) = one.readings()
    assert one.secret_text in reading and "[REDACTED" not in reading
    assert one.agent.calls == 2
    assert all(one.secret_text not in logged for logged in one.logged())
    assert {claim["status"] for claim in one.claims()} == {"completed"}
    # Done: no loop and no third payment, now or after the lease.
    one.sync(at=LATER)
    one.sync(at=LATER + timedelta(days=1))
    assert one.agent.calls == 2


@both_passes
@both_secrets
def test_a_worker_killed_after_the_masked_log_leaves_a_file_that_is_read_again(warehouse, pass_type, secret) -> None:
    one = pass_type(warehouse, secret())
    one.sync_and_die_before_storing()

    one.sync()  # the dead worker's lease still runs
    assert one.agent.calls == 1

    one.sync(at=LATER)
    _assert_read_again_once(one)


@both_passes
@both_secrets
def test_a_completed_claim_with_a_masked_log_is_read_again(warehouse, pass_type, secret) -> None:
    one = pass_type(warehouse, secret())
    one.sync_and_die_before_storing()
    one.complete_claim()

    one.sync()
    _assert_read_again_once(one)


@both_passes
@both_secrets
def test_a_masked_run_found_by_subject_alone_is_read_again(warehouse, pass_type, secret) -> None:
    one = pass_type(warehouse, secret())
    one.sync_and_die_before_storing()
    warehouse._command("DELETE FROM @agent_claims")
    assert warehouse.load_completed_agent_run_for_subject(
        task_type=one.task_type, prompt_version=one.prompt_version,
        subject_id=warehouse._query_dicts("SELECT subject_id FROM @agent_runs")[0]["subject_id"])

    one.sync()
    _assert_read_again_once(one)


@both_passes
@both_secrets
def test_a_failed_store_after_a_masked_log_is_read_again(warehouse, pass_type, secret) -> None:
    one = pass_type(warehouse, secret())
    original = getattr(warehouse, one.insert_method)
    failures = iter([RuntimeError("no connection")])

    def fail_once(rows):
        if error := next(failures, None):
            raise error
        original(rows)

    setattr(warehouse, one.insert_method, fail_once)
    one.sync()
    assert one.readings() == [] and one.agent.calls == 1

    one.sync()
    _assert_read_again_once(one)


@both_passes
def test_a_second_failure_keeps_a_reopened_file_retryable(warehouse, pass_type) -> None:
    one = pass_type(warehouse, _tax_id())
    one.sync_and_die_before_storing()
    one.complete_claim()
    good, one.agent.output = one.agent.output, {}  # an answer that fails validation

    one.sync()
    assert one.readings() == [] and one.agent.calls == 2
    assert [claim["status"] for claim in one.claims()] == ["failed"]

    one.agent.output = good
    one.sync()
    (reading,) = one.readings()
    assert one.secret_text in reading


@both_passes
@pytest.mark.parametrize("completed", [False, True])
def test_an_unmasked_log_is_still_reused_and_never_paid_twice(warehouse, pass_type, completed) -> None:
    one = pass_type(warehouse, "TOTAL 12.00")
    one.sync_and_die_before_storing()
    if completed:
        one.complete_claim()

    one.sync(at=LATER)
    (reading,) = one.readings()
    assert "TOTAL 12.00" in reading
    assert one.agent.calls == 1


def test_an_attachments_stored_full_reading_is_copied_instead_of_paid_for(warehouse) -> None:
    one = AttachmentPass(warehouse, _tax_id())
    one.sync(provider="claude")
    assert one.agent.calls == 1

    # The claim is shared by every provider, so this finds it completed and its log masked.
    one.sync(provider="codex")

    assert one.agent.calls == 1
    first, copy = one.readings()
    assert first == copy and one.secret_text in copy


def test_a_screens_stored_full_reading_is_copied_instead_of_paid_for(warehouse, monkeypatch) -> None:
    one = ScreenPass(warehouse, _tax_id())
    one.sync()
    one.add_frame(2)
    # Another worker stored the first frame's reading just after this one looked for it.
    real = screens.load_reusable_description
    misses = iter([None])
    monkeypatch.setattr(screens, "load_reusable_description",
                        lambda *args, **kwargs: next(misses) if misses.__length_hint__() else real(*args, **kwargs))

    one.sync()

    assert one.agent.calls == 1
    assert one.readings() == [one.secret_text] * 2


def test_a_frame_read_meanwhile_is_not_paid_for_again_when_its_tree_lands_late(warehouse) -> None:
    from tests.test_screen_timelapse_enrichment import _tree

    one = ScreenPass(warehouse, _tax_id())
    _tree(warehouse, "workstation-a", NOW - timedelta(minutes=1), sha="sha-tree", file_id="tree", text='{"a": 1}')
    # Picked before another worker read the frame without its tree.
    (picked,) = screens.load_screen_description_candidates(
        warehouse, prompt_version=one.prompt_version, since=NOW - timedelta(days=1), limit=10)
    warehouse._command("DELETE FROM @screen_timelapse_accessibility_trees")
    one.sync()

    row, paid = one.runner()._describe(picked)

    assert not paid and row["screen_text"] == one.secret_text
    assert one.agent.calls == 1
    assert one.readings() == [one.secret_text]


def test_only_one_worker_reopens_a_completed_claim(warehouse) -> None:
    def claim(run_id: str, **reopen):
        return warehouse.claim_ai_processing(
            content_sha256="sha", task_type="t", prompt_version="v1", run_id=run_id, subject_id="sha",
            claimed_at=NOW, lease_seconds=LEASE, **reopen)["acquired"]

    assert claim("run-1")
    warehouse.complete_ai_processing_claim(
        content_sha256="sha", task_type="t", prompt_version="v1", run_id="run-1", completed_at=NOW)

    assert not claim("run-2")
    assert not claim("run-2", reopen_completed_run_id="another-run")
    assert claim("run-2", reopen_completed_run_id="run-1")
    assert not claim("run-3", reopen_completed_run_id="run-1")
