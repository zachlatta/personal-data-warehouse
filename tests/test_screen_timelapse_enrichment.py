"""What was on a screen, frame by frame, and only the frames where it was in use.

The screen timelapse stores a whole-screen image about once a minute and, when
the capture loop could read one, the accessibility tree of the same moment. An
agent reads each frame: the tree first, and the screenshot only when the tree
does not say what is on screen. It decides whether the device was in use at
all (an iPhone face down writes a black frame every minute), and
marts_screen_timelapse.active_screens is the frames where it was, with how to
fetch each one. These tests pin that the agent gets the tree before the
pixels, that a byte-identical frame is judged once, that only the recent
window is read, and that a failure or a new prompt does not lose a frame.
"""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime, timedelta
import gzip
from io import BytesIO
import json

from PIL import Image
import pytest

from personal_data_warehouse.agent_runner import AgentRunEvent, AgentRunRequest, AgentRunResult
from personal_data_warehouse.file_attachment_enrichment import sniff_content_type
from personal_data_warehouse.objectstore.base import StoredObject
from personal_data_warehouse.postgres import PostgresWarehouse
from personal_data_warehouse.screen_timelapse_enrichment import (
    SCREEN_DESCRIPTION_PROMPT_VERSION,
    SCREEN_DESCRIPTION_TASK_TYPE,
    ScreenTimelapseEnrichmentRunner,
    accessibility_tree_text,
    backfill_accessibility_tree_text,
    backfill_screen_timelapse_previews,
    load_screen_description_candidates,
    screen_description_schema,
)
from tests.conftest import cleanup_test_warehouse, make_test_schema
from tests.test_marts_layering import _postgres_url

NOW = datetime(2026, 10, 24, 14, 0, tzinfo=UTC)


@pytest.fixture()
def warehouse():
    wh = PostgresWarehouse(_postgres_url(), schema=make_test_schema("screen_enrich"))
    try:
        wh.ensure_screen_timelapse_tables()
        yield wh
    finally:
        cleanup_test_warehouse(wh)


class Logger:
    def info(self, *args, **kwargs) -> None:
        pass

    def warning(self, *args, **kwargs) -> None:
        pass


def _png(color: tuple[int, int, int], size: tuple[int, int] = (60, 130)) -> bytes:
    output = BytesIO()
    Image.new("RGB", size, color=color).save(output, format="PNG")
    return output.getvalue()


BLACK = _png((0, 0, 0))
MAIL = _png((240, 240, 250))
MAC_TREE = gzip.compress(
    json.dumps(
        {
            "frontmost_app": {"name": "Mail"},
            "apps": [{"name": "Mail", "windows": [{"title": "Inbox", "children": [{"value": "Quarterly plan"}]}]}],
        }
    ).encode()
)


class FakeStore:
    def __init__(self, objects: dict[str, bytes]) -> None:
        self.objects = objects
        self.fetched: list[str] = []

    def get_object(self, ref) -> bytes:
        self.fetched.append(ref["storage_file_id"])
        return self.objects[ref["storage_file_id"]]


class FakeAgent:
    """Answers like the agent would, keyed by what it was given."""

    def __init__(self, *, fail: bool = False) -> None:
        self.requests: list[AgentRunRequest] = []
        self.fail = fail

    def run(self, request: AgentRunRequest) -> AgentRunResult:
        self.requests.append(request)
        names = set(request.input_files)
        screenshot = request.input_files["screenshot.jpg"]
        with Image.open(BytesIO(screenshot)) as image:
            dark = max(image.convert("L").getextrema()) < 10
        if dark:
            output = {
                "screen_state": "off",
                "evidence": "screenshot",
                "app": "",
                "window_title": "",
                "summary": "The display is black.",
                "screen_text": "",
                "uncertainties": [],
            }
        elif "accessibility_tree.json" in names:
            output = {
                "screen_state": "active",
                "evidence": "accessibility_tree",
                "app": "Mail",
                "window_title": "Inbox",
                "summary": "Reading the inbox in Mail.",
                "screen_text": "Quarterly plan",
                "uncertainties": [],
            }
        else:
            output = {
                "screen_state": "active",
                "evidence": "screenshot",
                "app": "Messages",
                "window_title": "",
                "summary": "A conversation in Messages.",
                "screen_text": "see you at 6",
                "uncertainties": [],
            }
        return AgentRunResult(
            run_id=request.run_id,
            provider=request.provider or "codex",
            model=request.model or "fake-model",
            task_type=request.task_type,
            subject_id=request.subject_id,
            prompt_version=request.prompt_version,
            input_sha256=request.input_sha256,
            status="error" if self.fail else "completed",
            final_output_json={} if self.fail else output,
            error="agent exploded" if self.fail else "",
            exit_code=1 if self.fail else 0,
            started_at=NOW,
            completed_at=NOW + timedelta(seconds=12),
            events=[],
        )


def _screenshot(
    wh,
    device,
    captured_at,
    *,
    display=1,
    sha,
    file_id,
    mime="image/png",
    ingested_at=None,
):
    wh._command(
        """
        INSERT INTO @screen_timelapse_screenshots (device, captured_at, display_index,
            source_filename, content_sha256, mime_type, size_bytes, storage_backend,
            storage_key, storage_file_id, storage_url, ingested_at)
        VALUES (%s, %s, %s, %s, %s, %s, 1000, 'google_drive', %s, %s, '', %s)
        ON CONFLICT (device, captured_at, display_index) DO UPDATE SET
            source_filename = EXCLUDED.source_filename,
            content_sha256 = EXCLUDED.content_sha256,
            mime_type = EXCLUDED.mime_type,
            storage_key = EXCLUDED.storage_key,
            storage_file_id = EXCLUDED.storage_file_id,
            ingested_at = EXCLUDED.ingested_at
        """,
        (
            device,
            captured_at,
            display,
            f"{file_id}.png",
            sha,
            mime,
            f"key/{file_id}",
            file_id,
            ingested_at or captured_at,
        ),
    )


def _tree(wh, device, captured_at, *, sha, file_id, mime="application/gzip", text=""):
    """A tree row; ``text`` empty is a tree stored before the app wrote it inline."""
    wh._command(
        """
        INSERT INTO @screen_timelapse_accessibility_trees (device, captured_at, source_filename,
            content_sha256, mime_type, size_bytes, storage_backend, storage_key, storage_file_id,
            storage_url, ingested_at, content_text)
        VALUES (%s, %s, %s, %s, %s, 100, 'google_drive', %s, %s, '', %s, %s)
        """,
        (device, captured_at, f"{file_id}.ax", sha, mime, f"key/{file_id}", file_id, captured_at, text),
    )


def _tree_text(wh) -> dict[str, str]:
    return {
        r["storage_file_id"]: r["content_text"]
        for r in wh._query_dicts("SELECT storage_file_id, content_text FROM @screen_timelapse_accessibility_trees")
    }


def _runner(wh, store, agent, *, at: datetime = NOW, **kwargs) -> ScreenTimelapseEnrichmentRunner:
    return ScreenTimelapseEnrichmentRunner(
        warehouse=wh,
        agent=agent,
        object_store=store,
        logger=Logger(),
        provider="codex",
        model="fake-model",
        now=lambda: at,
        **kwargs,
    )


def _mart(wh) -> list[dict]:
    return wh._query_dicts(
        "SELECT * FROM @marts_screen_timelapse_active_screens ORDER BY device, captured_at, display_index"
    )


def test_the_agent_reads_the_tree_first_and_the_mart_holds_only_frames_in_use(warehouse) -> None:
    mac_at = NOW - timedelta(hours=1)
    phone_at = NOW - timedelta(hours=2)
    _screenshot(warehouse, "crobat", mac_at, sha="sha-mail", file_id="fid-mail")
    _tree(warehouse, "crobat", mac_at, sha="sha-tree", file_id="fid-tree")
    _screenshot(warehouse, "joltik", phone_at, sha="sha-black", file_id="fid-black")
    store = FakeStore({"fid-mail": MAIL, "fid-tree": MAC_TREE, "fid-black": BLACK})
    agent = FakeAgent()

    summary = _runner(warehouse, store, agent).sync(limit=10)

    assert summary.frames_described == 2
    mac_request = next(r for r in agent.requests if "accessibility_tree.json" in r.input_files)
    # The tree reaches the agent decompressed, beside the screenshot it may open.
    assert json.loads(mac_request.input_files["accessibility_tree.json"])["frontmost_app"]["name"] == "Mail"
    assert mac_request.task_type == SCREEN_DESCRIPTION_TASK_TYPE
    prompt = json.loads(mac_request.prompt)
    assert prompt["accessibility_tree"]["path"] == "inputs/accessibility_tree.json"
    assert prompt["screenshot"]["path"] == "inputs/screenshot.jpg"

    rows = _mart(warehouse)
    assert [(r["device"], r["app"], r["evidence"]) for r in rows] == [("crobat", "Mail", "accessibility_tree")]
    mac = rows[0]
    # How to get the frame itself, and its tree.
    assert mac["storage_file_id"] == "fid-mail"
    assert mac["mime_type"] == "image/png"
    assert mac["accessibility_tree_storage_file_id"] == "fid-tree"
    assert mac["summary"] == "Reading the inbox in Mail."
    assert mac["screen_text"] == "Quarterly plan"
    assert mac["prompt_version"] == SCREEN_DESCRIPTION_PROMPT_VERSION
    # The tree predated its inline copy, so reading it fetched it once and kept its text.
    assert json.loads(_tree_text(warehouse)["fid-tree"])["frontmost_app"]["name"] == "Mail"

    # The black frame was judged (off) and is kept out of the mart, not lost.
    states = warehouse._query_dicts(
        "SELECT device, screen_state, status FROM @screen_timelapse_descriptions ORDER BY device"
    )
    assert states == [
        {"device": "crobat", "screen_state": "active", "status": "completed"},
        {"device": "joltik", "screen_state": "off", "status": "completed"},
    ]
    # Agent runs are recorded like every other enrichment's.
    runs = warehouse._query_dicts("SELECT task_type, status FROM @agent_runs")
    assert runs == [{"task_type": SCREEN_DESCRIPTION_TASK_TYPE, "status": "completed"}] * 2


def test_a_frame_without_a_tree_is_read_from_the_screenshot(warehouse) -> None:
    at = NOW - timedelta(minutes=30)
    _screenshot(warehouse, "pichu", at, sha="sha-chat", file_id="fid-chat", mime="image/avif")
    agent = FakeAgent()

    _runner(warehouse, FakeStore({"fid-chat": _png((10, 120, 200))}), agent).sync(limit=10)

    (request,) = agent.requests
    assert set(request.input_files) == {"screenshot.jpg"}
    assert "accessibility_tree" not in json.loads(request.prompt)
    (row,) = _mart(warehouse)
    assert row["evidence"] == "screenshot"
    assert row["accessibility_tree_storage_file_id"] is None


def test_byte_identical_frames_without_a_tree_are_judged_once(warehouse) -> None:
    for minutes in range(5):
        _screenshot(
            warehouse, "joltik", NOW - timedelta(minutes=minutes + 1), sha="sha-black", file_id=f"fid-{minutes}"
        )
    store = FakeStore({f"fid-{minutes}": BLACK for minutes in range(5)})
    agent = FakeAgent()

    summary = _runner(warehouse, store, agent).sync(limit=10)

    assert len(agent.requests) == 1
    assert summary.frames_described == 5
    assert summary.frames_reused == 4
    rows = warehouse._query_dicts(
        "SELECT screen_state, is_reused, agent_run_id FROM @screen_timelapse_descriptions ORDER BY captured_at"
    )
    assert {r["screen_state"] for r in rows} == {"off"}
    assert sorted(r["is_reused"] for r in rows) == [0, 1, 1, 1, 1]
    assert len({r["agent_run_id"] for r in rows}) == 1
    # A later run finds the judgment already made and runs nothing.
    _screenshot(warehouse, "joltik", NOW, sha="sha-black", file_id="fid-new")
    store.objects["fid-new"] = BLACK
    _runner(warehouse, store, agent).sync(limit=10)
    assert len(agent.requests) == 1
    assert _mart(warehouse) == []


def test_only_the_recent_window_is_read_newest_first(warehouse) -> None:
    _screenshot(warehouse, "crobat", NOW - timedelta(hours=30), sha="sha-old", file_id="fid-old")
    _screenshot(
        warehouse,
        "pichu",
        NOW - timedelta(hours=36),
        sha="sha-late",
        file_id="fid-late",
        ingested_at=NOW - timedelta(minutes=10),
    )
    _screenshot(warehouse, "crobat", NOW - timedelta(hours=3), sha="sha-a", file_id="fid-a")
    _screenshot(warehouse, "crobat", NOW - timedelta(hours=1), sha="sha-b", file_id="fid-b")

    candidates = load_screen_description_candidates(
        warehouse,
        prompt_version=SCREEN_DESCRIPTION_PROMPT_VERSION,
        since=NOW - timedelta(hours=24),
        limit=None,
    )

    assert [c["storage_file_id"] for c in candidates] == ["fid-b", "fid-a", "fid-late"]


def test_a_reencoded_image_for_an_already_described_frame_is_not_redescribed(warehouse) -> None:
    at = NOW - timedelta(hours=30)
    _screenshot(
        warehouse,
        "pichu",
        at,
        sha="sha-avif",
        file_id="fid-avif",
        mime="image/avif",
        ingested_at=NOW - timedelta(minutes=20),
    )
    store = FakeStore({"fid-avif": MAIL, "fid-webp": _png((20, 140, 220))})
    agent = FakeAgent()

    first = _runner(warehouse, store, agent).sync(limit=10)
    assert first.frames_described == 1
    assert len(agent.requests) == 1

    # Switchover uploads a differently encoded image for the same moment; the
    # completed description stands and is not re-run.
    _screenshot(
        warehouse,
        "pichu",
        at,
        sha="sha-webp",
        file_id="fid-webp",
        mime="image/webp",
        ingested_at=NOW - timedelta(minutes=5),
    )
    second = _runner(warehouse, store, agent).sync(limit=10)
    assert second.frames_seen == 0
    assert second.frames_described == 0
    assert len(agent.requests) == 1


def test_a_tree_that_lands_after_its_frame_was_described_does_not_pay_twice(warehouse) -> None:
    at = NOW - timedelta(minutes=10)
    _screenshot(warehouse, "workstation-a", at, sha="sha-mail", file_id="fid-mail")
    store = FakeStore({"fid-mail": MAIL, "fid-tree": MAC_TREE})
    agent = FakeAgent()
    _runner(warehouse, store, agent).sync(limit=10)
    assert _mart(warehouse)[0]["evidence"] == "screenshot"

    # A late-arriving accessibility tree must not pay for a second agent run on
    # an already-described frame.
    _tree(warehouse, "workstation-a", at, sha="sha-tree", file_id="fid-tree")
    second = _runner(warehouse, store, agent).sync(limit=10)

    assert second.frames_seen == 0
    assert len(agent.requests) == 1
    (row,) = _mart(warehouse)
    assert row["evidence"] == "screenshot"


def test_a_tree_that_arrives_after_batch_load_is_used_on_the_single_paid_run(warehouse) -> None:
    at_first = NOW - timedelta(minutes=5)
    at_second = NOW - timedelta(minutes=10)
    _screenshot(warehouse, "workstation-a", at_first, sha="sha-first", file_id="fid-first")
    _screenshot(warehouse, "workstation-a", at_second, sha="sha-second", file_id="fid-second")
    store = FakeStore({"fid-first": MAIL, "fid-second": MAIL, "fid-tree": MAC_TREE})

    class TreeLandingAgent(FakeAgent):
        def run(self, request: AgentRunRequest) -> AgentRunResult:
            if len(self.requests) == 0:
                # While the first frame is running, the second frame's tree lands.
                _tree(warehouse, "workstation-a", at_second, sha="sha-tree", file_id="fid-tree")
            return super().run(request)

    agent = TreeLandingAgent()
    _runner(warehouse, store, agent).sync(limit=10)

    assert len(agent.requests) == 2
    assert "accessibility_tree.json" in agent.requests[1].input_files
    # A subsequent run has nothing left to re-read.
    follow_up = _runner(warehouse, store, agent).sync(limit=10)
    assert follow_up.frames_seen == 0
    assert len(agent.requests) == 2


def test_claim_recovers_after_crash_between_paid_run_and_saved_description(warehouse) -> None:
    at = NOW - timedelta(minutes=8)
    _screenshot(warehouse, "workstation-a", at, sha="sha-crash", file_id="fid-crash", mime="image/heic")
    store = FakeStore({"fid-crash": MAIL})
    agent = FakeAgent()

    # Simulate a worker crash after the paid run and claim completion, before the
    # description row is written (e.g. deploy restart or preview upload failure).
    original_insert = warehouse.insert_screen_timelapse_descriptions
    fail_once = {"done": False}

    def crash_on_first_save(rows):
        if not fail_once["done"]:
            fail_once["done"] = True
            raise RuntimeError("simulated restart before description insert")
        return original_insert(rows)

    warehouse.insert_screen_timelapse_descriptions = crash_on_first_save
    try:
        first = _runner(warehouse, store, agent).sync(limit=10)
    finally:
        warehouse.insert_screen_timelapse_descriptions = original_insert

    assert first.frames_failed == 1
    assert len(agent.requests) == 1

    # Retry recovers the completed paid run from the durable claim without
    # calling the agent a second time.
    second = _runner(warehouse, store, agent, at=NOW + timedelta(seconds=30)).sync(limit=10)
    assert second.frames_described == 1
    assert second.frames_reused == 1
    assert len(agent.requests) == 1
    (row,) = _mart(warehouse)
    assert row["summary"] == "A conversation in Messages."


def test_live_claim_blocks_concurrent_worker_and_expired_claim_is_reclaimed(warehouse) -> None:
    from personal_data_warehouse.screen_timelapse_enrichment import screen_description_claim_checksum

    at = NOW - timedelta(minutes=8)
    _screenshot(warehouse, "workstation-a", at, sha="sha-lease", file_id="fid-lease")
    store = FakeStore({"fid-lease": MAIL})
    agent = FakeAgent()
    claim_key = screen_description_claim_checksum(content_sha256="sha-lease", tree_sha256="")

    warehouse.ensure_agent_tables()
    acquired = warehouse.claim_ai_processing(
        content_sha256=claim_key,
        task_type=SCREEN_DESCRIPTION_TASK_TYPE,
        prompt_version=SCREEN_DESCRIPTION_PROMPT_VERSION,
        run_id="agent-crashed-worker",
        subject_id="workstation-a/t/1",
        claimed_at=NOW,
        lease_seconds=600,
    )
    assert acquired["acquired"] is True

    # While the lease is live, another worker skips without paying or recording an error.
    during = _runner(warehouse, store, agent, at=NOW + timedelta(seconds=120), claim_lease_seconds=600).sync(limit=10)
    assert during.frames_described == 0
    assert during.frames_failed == 0
    assert agent.requests == []

    # Once the lease expires (crashed worker), a later worker reclaims and finishes cleanly.
    after = _runner(warehouse, store, agent, at=NOW + timedelta(seconds=601), claim_lease_seconds=600).sync(limit=10)
    assert after.frames_described == 1
    assert len(agent.requests) == 1


def test_expired_claim_with_completed_agent_run_recovers_without_paying_twice(warehouse) -> None:
    from personal_data_warehouse.screen_timelapse_enrichment import screen_description_claim_checksum

    at = NOW - timedelta(minutes=8)
    _screenshot(warehouse, "workstation-a", at, sha="sha-half-crash", file_id="fid-half-crash")
    store = FakeStore({"fid-half-crash": MAIL})
    agent = FakeAgent()
    claim_key = screen_description_claim_checksum(content_sha256="sha-half-crash", tree_sha256="")

    warehouse.ensure_agent_tables()
    warehouse.claim_ai_processing(
        content_sha256=claim_key,
        task_type=SCREEN_DESCRIPTION_TASK_TYPE,
        prompt_version=SCREEN_DESCRIPTION_PROMPT_VERSION,
        run_id="agent-completed-before-crash",
        subject_id="workstation-a/t/1",
        claimed_at=NOW,
        lease_seconds=60,
    )
    warehouse.insert_agent_runs(
        [
            {
                "run_id": "agent-completed-before-crash",
                "provider": "codex",
                "model": "fake-model",
                "task_type": SCREEN_DESCRIPTION_TASK_TYPE,
                "subject_id": "workstation-a/t/1",
                "prompt_version": SCREEN_DESCRIPTION_PROMPT_VERSION,
                "status": "completed",
                "input_sha256": "input-sha",
                "final_output_json": json.dumps(
                    {
                        "screen_state": "active",
                        "evidence": "screenshot",
                        "app": "Notes",
                        "window_title": "Draft",
                        "summary": "Editing notes.",
                        "screen_text": "hello",
                        "uncertainties": [],
                    }
                ),
                "error": "",
                "exit_code": 0,
                "started_at": NOW,
                "completed_at": NOW + timedelta(seconds=10),
                "sync_version": 1,
            }
        ]
    )

    recovered = _runner(warehouse, store, agent, at=NOW + timedelta(seconds=61)).sync(limit=10)
    assert recovered.frames_described == 1
    assert recovered.frames_reused == 1
    assert agent.requests == []
    (row,) = _mart(warehouse)
    assert row["app"] == "Notes"


def test_identical_screenshot_with_distinct_accessibility_trees_still_runs_each_tree(warehouse) -> None:
    # A secure phone screen reuses identical black screenshot bytes across
    # distinct active accessibility trees (e.g. different calls/apps).
    at1 = NOW - timedelta(minutes=10)
    at2 = NOW - timedelta(minutes=9)
    _screenshot(warehouse, "phone-a", at1, sha="sha-black-secure", file_id="fid-1")
    _tree(warehouse, "phone-a", at1, sha="sha-tree-1", file_id="fid-tree-1", text='{"frontmost_app":{"name":"Mail"}}')
    _screenshot(warehouse, "phone-a", at2, sha="sha-black-secure", file_id="fid-2")
    _tree(warehouse, "phone-a", at2, sha="sha-tree-2", file_id="fid-tree-2", text='{"frontmost_app":{"name":"Calendar"}}')
    store = FakeStore({"fid-1": MAIL, "fid-2": MAIL})
    agent = FakeAgent()

    summary = _runner(warehouse, store, agent).sync(limit=10)
    assert summary.frames_described == 2
    assert len(agent.requests) == 2


def test_crash_after_paid_run_then_late_tree_recovers_without_paying_twice(warehouse) -> None:
    # Regression for M3: worker 1 crashes after recording the completed agent run
    # (before saving the description row), then the accessibility tree lands
    # before retry (changing the composite screenshot+tree claim checksum).
    at = NOW - timedelta(minutes=8)
    _screenshot(warehouse, "workstation-a", at, sha="sha-crash-late-tree", file_id="fid-crash")
    store = FakeStore({"fid-crash": MAIL, "fid-tree": MAC_TREE})
    agent = FakeAgent()

    original_insert = warehouse.insert_screen_timelapse_descriptions

    def crash_on_save(rows):
        raise RuntimeError("simulated restart before description insert")

    warehouse.insert_screen_timelapse_descriptions = crash_on_save
    try:
        first = _runner(warehouse, store, agent).sync(limit=10)
    finally:
        warehouse.insert_screen_timelapse_descriptions = original_insert

    assert first.frames_failed == 1
    assert len(agent.requests) == 1

    # Late accessibility tree arrives before the retry.
    _tree(warehouse, "workstation-a", at, sha="sha-tree", file_id="fid-tree")
    second = _runner(warehouse, store, agent, at=NOW + timedelta(minutes=5)).sync(limit=10)

    assert second.frames_described == 1
    assert second.frames_reused == 1
    assert len(agent.requests) == 1
    completed = warehouse._query_dicts(
        "SELECT subject_id, count(*) AS n FROM @agent_runs WHERE status = 'completed' GROUP BY 1"
    )
    assert completed == [{"subject_id": f"workstation-a/{at.isoformat()}/1", "n": 1}]
    (row,) = _mart(warehouse)
    assert row["evidence"] == "screenshot"


def test_live_claim_on_frame_blocks_concurrent_worker_even_if_tree_arrives(warehouse) -> None:
    from personal_data_warehouse.screen_timelapse_enrichment import screen_description_claim_checksum

    at = NOW - timedelta(minutes=8)
    subject_id = f"workstation-a/{at.isoformat()}/1"
    _screenshot(warehouse, "workstation-a", at, sha="sha-race", file_id="fid-race")
    store = FakeStore({"fid-race": MAIL, "fid-tree": MAC_TREE})
    agent = FakeAgent()

    warehouse.ensure_agent_tables()
    warehouse.claim_ai_processing(
        content_sha256=screen_description_claim_checksum(content_sha256="sha-race", tree_sha256=""),
        task_type=SCREEN_DESCRIPTION_TASK_TYPE,
        prompt_version=SCREEN_DESCRIPTION_PROMPT_VERSION,
        run_id="agent-live-worker",
        subject_id=subject_id,
        claimed_at=NOW,
        lease_seconds=600,
    )
    # Tree arrives while worker 1 is still running; worker 2 must not start a duplicate run.
    _tree(warehouse, "workstation-a", at, sha="sha-tree", file_id="fid-tree")
    during = _runner(warehouse, store, agent, at=NOW + timedelta(seconds=60)).sync(limit=10)
    assert during.frames_described == 0
    assert during.frames_failed == 0
    assert agent.requests == []


def test_a_failure_is_retried_up_to_the_cap_and_never_reaches_the_mart(warehouse) -> None:
    _screenshot(warehouse, "crobat", NOW - timedelta(minutes=5), sha="sha-mail", file_id="fid-mail")
    store = FakeStore({"fid-mail": MAIL})
    failing = FakeAgent(fail=True)

    for _ in range(3):
        summary = _runner(warehouse, store, failing, max_error_attempts=2).sync(limit=10)
    assert summary.frames_seen == 0
    assert len(failing.requests) == 2
    (row,) = warehouse._query_dicts("SELECT status, attempts, error FROM @screen_timelapse_descriptions")
    assert row == {"status": "error", "attempts": 2, "error": "agent exploded"}
    assert _mart(warehouse) == []


def test_a_new_prompt_version_skips_completed_frames_unless_forced(warehouse) -> None:
    _screenshot(warehouse, "workstation-a", NOW - timedelta(minutes=5), sha="sha-mail", file_id="fid-mail")
    store = FakeStore({"fid-mail": MAIL})
    _runner(warehouse, store, FakeAgent()).sync(limit=10)

    later = NOW + timedelta(minutes=1)
    # By default, bumping prompt_version does NOT re-read already completed frames.
    skipped_agent = FakeAgent()
    skipped = _runner(
        warehouse, store, skipped_agent, at=later, prompt_version="screen-description-test-v2"
    ).sync(limit=10)
    assert skipped.frames_seen == 0
    assert skipped_agent.requests == []

    # An explicit force_prompt_version backfill re-reads and keeps the old answer until it succeeds.
    _runner(
        warehouse,
        store,
        FakeAgent(fail=True),
        at=later,
        prompt_version="screen-description-test-v2",
        force_prompt_version=True,
    ).sync(limit=10)
    (row,) = _mart(warehouse)
    assert row["prompt_version"] == SCREEN_DESCRIPTION_PROMPT_VERSION

    _runner(
        warehouse,
        store,
        FakeAgent(),
        at=later,
        prompt_version="screen-description-test-v2",
        force_prompt_version=True,
    ).sync(limit=10)
    (row,) = _mart(warehouse)
    assert row["prompt_version"] == "screen-description-test-v2"


def test_the_output_schema_is_strict_for_codex() -> None:
    schema = screen_description_schema()
    assert schema["additionalProperties"] is False
    assert set(schema["required"]) == set(schema["properties"])
    assert schema["properties"]["screen_state"]["enum"] == ["active", "locked", "off"]


def test_the_pixel_phones_avif_frames_are_identified_as_images() -> None:
    avif_header = b"\x00\x00\x00\x1cftypavif" + b"\x00" * 16
    assert sniff_content_type(avif_header) == "image/avif"


def test_a_tree_stored_inline_is_read_from_the_warehouse_not_the_object_store(warehouse) -> None:
    at = NOW - timedelta(minutes=3)
    _screenshot(warehouse, "pichu", at, sha="sha-mail", file_id="fid-mail", mime="image/avif")
    xml = '<?xml version="1.0"?><hierarchy><node text="Inbox" package="com.example.mail"/></hierarchy>'
    _tree(warehouse, "pichu", at, sha="sha-tree", file_id="fid-tree", mime="application/gzip", text=xml)
    store = FakeStore({"fid-mail": MAIL})
    agent = FakeAgent()

    _runner(warehouse, store, agent).sync(limit=10)

    assert store.fetched == ["fid-mail"]
    (request,) = agent.requests
    assert request.input_files["accessibility_tree.xml"] == xml
    assert json.loads(request.prompt)["accessibility_tree"]["path"] == "inputs/accessibility_tree.xml"


def test_backfill_writes_every_older_trees_text_inline_once(warehouse) -> None:
    old = NOW - timedelta(days=40)
    _tree(warehouse, "crobat", old, sha="sha-mac", file_id="fid-mac")
    _tree(warehouse, "joltik", old, sha="sha-phone", file_id="fid-phone", mime="application/json")
    _tree(warehouse, "pichu", old, sha="sha-done", file_id="fid-done", text="<hierarchy/>")
    phone_tree = b'[{"caption": "Messages"}, {"caption": "a\x00b \xff"}]'
    store = FakeStore({"fid-mac": MAC_TREE, "fid-phone": phone_tree})

    filled = backfill_accessibility_tree_text(warehouse, store, limit=100, logger=Logger())

    assert filled == 2
    texts = _tree_text(warehouse)
    assert json.loads(texts["fid-mac"])["frontmost_app"]["name"] == "Mail"
    # NUL and invalid UTF-8 are replaced, as the app's ingest does.
    assert texts["fid-phone"] == '[{"caption": "Messages"}, {"caption": "a\ufffdb \ufffd"}]'
    assert texts["fid-done"] == "<hierarchy/>"
    assert backfill_accessibility_tree_text(warehouse, store, limit=100, logger=Logger()) == 0
    assert sorted(store.fetched) == ["fid-mac", "fid-phone"]


def test_the_inline_text_column_reaches_a_tree_table_that_predates_it(warehouse) -> None:
    warehouse._command("ALTER TABLE @screen_timelapse_accessibility_trees DROP COLUMN content_text")

    warehouse.ensure_screen_timelapse_tables()

    columns = {
        r["column_name"]
        for r in warehouse._query_dicts(
            "SELECT column_name FROM information_schema.columns WHERE table_schema = %s AND table_name = %s",
            (warehouse.physical_schema_name("base_screen_timelapse"), "accessibility_trees"),
        )
    }
    assert "content_text" in columns


def test_tree_text_matches_what_the_app_writes() -> None:
    assert accessibility_tree_text(gzip.compress(b'{"a": "x\x00y"}')) == '{"a": "x\ufffdy"}'
    assert accessibility_tree_text(b"<hierarchy/>") == "<hierarchy/>"


def test_active_frame_writes_preview_jpeg_and_backfill_fills_older_active_frames(warehouse) -> None:
    from io import BytesIO
    from PIL import Image
    from personal_data_warehouse.objectstore.base import StoredObject
    from personal_data_warehouse.screen_timelapse_enrichment import (
        SCREEN_PREVIEW_MAX_EDGE,
        backfill_screen_timelapse_previews,
        count_screen_timelapse_previews_pending,
    )

    buf = BytesIO()
    Image.new("RGB", (2400, 1200), (40, 80, 120)).save(buf, format="PNG")
    big_png = buf.getvalue()

    class PutFakeStore:
        def __init__(self) -> None:
            self.blobs: dict[str, bytes] = {"fid-raw": big_png, "fid-old": big_png, "fid-webp": big_png}
            self.puts: list[tuple[str, bytes]] = []

        def get_object(self, ref) -> bytes:
            return self.blobs[ref["storage_file_id"]]

        def put_file(self, *, path, object_key, content_sha256, content_type, skip_existing_check=False, **_):
            data = path.read_bytes()
            self.puts.append((object_key, data))
            fid = f"fid-prev-{len(self.puts)}"
            self.blobs[fid] = data
            return StoredObject(
                storage_backend="google_drive",
                storage_key=object_key,
                storage_file_id=fid,
                storage_url="",
            )

    store = PutFakeStore()
    now = datetime(2026, 11, 24, 15, 0, 0, tzinfo=UTC)
    _screenshot(
        warehouse, "crobat", now - timedelta(minutes=2),
        sha="sha-new-active", file_id="fid-raw", mime="image/heic", ingested_at=now,
    )
    _screenshot(
        warehouse, "pichu", now - timedelta(days=5),
        sha="sha-old-active", file_id="fid-old", mime="image/avif", ingested_at=now - timedelta(days=5),
    )
    _screenshot(
        warehouse, "pichu", now - timedelta(days=4),
        sha="sha-webp-active", file_id="fid-webp", mime="image/webp", ingested_at=now - timedelta(days=4),
    )
    warehouse.insert_screen_timelapse_descriptions(
        [
            {
                "device": "pichu",
                "captured_at": now - timedelta(days=5),
                "display_index": 1,
                "prompt_version": "screen-description-v1",
                "content_sha256": "sha-old-active",
                "status": "completed",
                "screen_state": "active",
                "app": "Terminal",
                "window_title": "Shell",
                "summary": "Older AVIF active frame without preview.",
                "screen_text": "hello world",
                "created_at": now - timedelta(days=5),
            },
            {
                "device": "pichu",
                "captured_at": now - timedelta(days=4),
                "display_index": 1,
                "prompt_version": "screen-description-v1",
                "content_sha256": "sha-webp-active",
                "status": "completed",
                "screen_state": "active",
                "app": "Chrome",
                "window_title": "Page",
                "summary": "WebP active frame already MCP-viewable.",
                "screen_text": "webp text",
                "created_at": now - timedelta(days=4),
            },
        ]
    )

    runner = ScreenTimelapseEnrichmentRunner(
        warehouse=warehouse,
        agent=FakeAgent(),
        object_store=store,
        logger=Logger(),
        provider="codex",
        now=lambda: now,
    )
    summary = runner.sync(limit=5)
    assert summary.frames_active == 1
    assert len(store.puts) == 1
    with Image.open(BytesIO(store.puts[0][1])) as prev_img:
        assert max(prev_img.size) == SCREEN_PREVIEW_MAX_EDGE
        assert prev_img.format == "JPEG"

    active_rows = {
        r["content_sha256"]: r
        for r in warehouse._query_dicts("SELECT content_sha256, preview_storage_file_id FROM @marts_screen_timelapse_active_screens")
    }
    assert active_rows["sha-new-active"]["preview_storage_file_id"] == "fid-prev-1"
    # Unpreviewed HEIC/AVIF frame exposes '' (never pretends the raw HEIC/AVIF is a preview).
    assert active_rows["sha-old-active"]["preview_storage_file_id"] == ""
    # WebP is directly viewable over MCP, so it exposes its own storage_file_id without needing backfill.
    assert active_rows["sha-webp-active"]["preview_storage_file_id"] == "fid-webp"
    assert count_screen_timelapse_previews_pending(warehouse) == 1

    filled = backfill_screen_timelapse_previews(warehouse, store, limit=10, logger=Logger())
    assert filled == 1
    assert count_screen_timelapse_previews_pending(warehouse) == 0
    active_after = {
        r["content_sha256"]: r
        for r in warehouse._query_dicts("SELECT content_sha256, preview_storage_file_id FROM @marts_screen_timelapse_active_screens")
    }
    assert active_after["sha-old-active"]["preview_storage_file_id"] == "fid-prev-2"


class PurgingStore(FakeStore):
    """Stores what it is given, and loses the frame to a purge just before."""

    def __init__(self, warehouse, objects: dict[str, bytes]) -> None:
        super().__init__(objects)
        self.warehouse = warehouse

    def put_file(self, *, path, object_key, **_):
        for relation in ("@screen_timelapse_screenshots", "@screen_timelapse_descriptions"):
            self.warehouse._command(f"DELETE FROM {relation}")
        self.objects["preview"] = path.read_bytes()
        return StoredObject(storage_backend="google_drive", storage_key=object_key, storage_file_id="preview", storage_url="")

    def delete_object(self, ref) -> None:
        del self.objects[ref["storage_file_id"]]


def test_a_frame_purged_while_it_was_read_leaves_nothing_of_it(warehouse) -> None:
    """The agent read the frame before the purge and answered after it."""

    class PurgedMeanwhile(FakeAgent):
        def run(self, request):
            result = super().run(request)
            warehouse._command("DELETE FROM @screen_timelapse_screenshots")
            event = AgentRunEvent(1, "stdout", "agent_message", {}, "see you at 6", NOW)
            return replace(result, events=[event])

    warehouse.ensure_agent_tables()
    _screenshot(warehouse, "phone", NOW, sha="sha-mail", file_id="fid-mail")
    agent = PurgedMeanwhile()
    _runner(warehouse, FakeStore({"fid-mail": MAIL}), agent).sync(limit=5)

    assert warehouse._query("SELECT count(*) FROM @screen_timelapse_descriptions") == [(0,)]
    # The run itself stays on record, without what it read.
    assert warehouse._query("SELECT run_id, status, final_output_json, error FROM @agent_runs") == [
        (agent.requests[0].run_id, "completed", "{}", "")
    ]
    assert warehouse._query("SELECT count(*) FROM @agent_run_events") == [(0,)]


def test_a_preview_made_during_a_purge_is_deleted(warehouse) -> None:
    warehouse.ensure_agent_tables()
    _screenshot(warehouse, "laptop", NOW, sha="sha-mail", file_id="fid-mail", mime="image/heic")
    store = PurgingStore(warehouse, {"fid-mail": MAIL})
    _runner(warehouse, store, FakeAgent()).sync(limit=5)
    assert set(store.objects) == {"fid-mail"}

    # The same for the backfill of an older frame's preview.
    _screenshot(warehouse, "laptop", NOW, sha="sha-mail", file_id="fid-mail", mime="image/heic")
    warehouse.insert_screen_timelapse_descriptions(
        [
            {
                "device": "laptop",
                "captured_at": NOW,
                "display_index": 1,
                "prompt_version": SCREEN_DESCRIPTION_PROMPT_VERSION,
                "content_sha256": "sha-mail",
                "status": "completed",
                "screen_state": "active",
                "created_at": NOW,
            }
        ]
    )
    assert backfill_screen_timelapse_previews(warehouse, store, limit=5, logger=Logger()) == 0
    assert set(store.objects) == {"fid-mail"}


def test_screen_capture_and_photo_mask_credentials_and_cards_in_timeline_and_chunks(warehouse) -> None:
    from personal_data_warehouse.search_index import SearchChunkBuilder
    from personal_data_warehouse.timeline import TIMELINE_ADAPTERS, TimelineSyncEngine

    warehouse.ensure_timeline_tables()
    warehouse.ensure_search_index_tables()
    warehouse.ensure_photos_tables()
    warehouse.ensure_file_attachment_enrichment_tables()

    fake_secret = "a1b2c3d4" * 5
    fake_token = f"pdw_testkey123456_{fake_secret}"
    fake_card = "4111 1111 1111 1111"
    now = datetime(2026, 11, 24, 16, 0, 0, tzinfo=UTC)

    _screenshot(warehouse, "crobat", now, sha="sha-secret-screen", file_id="fid-secret-screen", mime="image/heic", ingested_at=now)
    warehouse.insert_screen_timelapse_descriptions(
        [
            {
                "device": "crobat",
                "captured_at": now,
                "display_index": 1,
                "prompt_version": "screen-description-v1",
                "content_sha256": "sha-secret-screen",
                "status": "completed",
                "screen_state": "active",
                "app": "Browser",
                "window_title": f"API Key {fake_token}",
                "summary": f"Created token {fake_token} and card {fake_card}",
                "screen_text": f"token={fake_token} card={fake_card} visible-safe-word",
                "created_at": now,
            }
        ]
    )
    # Luhn-valid fractional digits on latitude (0.4111111111111111 -> 16-digit Visa Luhn)
    # must stay a JSON number in metadata (never rewritten into a string by card masking).
    luhn_lat = 0.4111111111111111
    warehouse._command(
        """
        INSERT INTO @photo_assets (
            photo_id, account, kind, capture_ts, latitude, longitude, best_file_sha256,
            best_file_filename, best_file_mime_type, created_at, updated_at
        ) VALUES (
            'photo-secret-1', 'user@example.test', 'photo', %s, %s, -73.2121, 'sha-secret-photo',
            'Screenshot 2026-11-24.png', 'image/png', %s, %s
        )
        """,
        (now, luhn_lat, now, now),
    )
    warehouse.insert_attachment_enrichments(
        [
            {
                "content_sha256": "sha-secret-photo",
                "ai_provider": "agent_codex",
                "ai_model": "test",
                "ai_prompt_version": "v1",
                "text": f"Screenshot showing token {fake_token} and card {fake_card} safe-photo-word",
                "text_extraction_status": "ok",
                "text_extraction_error": "",
                "ai_base_url": "",
                "ai_prompt_sha256": "",
                "ai_prompt": "",
                "ai_source_status": "",
                "ai_elapsed_ms": 0,
                "ai_processed_at": now,
                "updated_at": now,
                "sync_version": 1,
            }
        ]
    )

    by_name = {a.name: a for a in TIMELINE_ADAPTERS}
    engine = TimelineSyncEngine(
        source_url=_postgres_url(),
        source_schema=warehouse._schema,
        dest_schema=warehouse._schema,
        adapters=[by_name["screen_capture"], by_name["photo"]],
    )
    try:
        engine.run()
    finally:
        engine.close()
    SearchChunkBuilder(warehouse).run()

    for adapter_name in ("screen_capture", "photo"):
        ev = warehouse._query_dicts(
            "SELECT title, snippet, metadata, search_text FROM @timeline_events WHERE adapter = %s",
            (adapter_name,),
        )
        assert len(ev) == 1
        combined = f"{ev[0]['title']} {ev[0]['snippet']} {ev[0]['search_text']}"
        assert fake_secret not in combined, f"{adapter_name} leaked token in timeline.events"
        assert fake_card not in combined, f"{adapter_name} leaked card in timeline.events"
        assert "[REDACTED:pdw_token:" in combined
        assert "[card ****1111]" in combined
        if adapter_name == "photo":
            meta = ev[0]["metadata"]
            assert isinstance(meta["lat"], (int, float))
            assert meta["lat"] == pytest.approx(luhn_lat)

        chunks = warehouse._query_dicts(
            "SELECT text FROM @search_chunks WHERE adapter = %s",
            (adapter_name,),
        )
        assert chunks, f"{adapter_name} produced no search chunks"
        chunk_text = " ".join(c["text"] for c in chunks)
        assert fake_secret not in chunk_text
        assert fake_card not in chunk_text


class _InMemoryEnrichmentWarehouse:
    """Minimal in-memory warehouse double for unit-only claim and ordering tests."""

    def __init__(self, *, frame_exists: bool = True, fail_on_insert_description: bool = False) -> None:
        self.frame_exists = frame_exists
        self.fail_on_insert_description = fail_on_insert_description
        self.calls: list[str] = []
        self.claims: dict[tuple[str, str, str], dict[str, object]] = {}
        self.agent_runs: dict[str, dict[str, object]] = {}
        self.descriptions: list[dict[str, object]] = []

    def _query(self, sql: str, params=()):
        if "preview_storage_file_id" in sql:
            fid = params[0]
            return [(1,)] if any(d.get("preview_storage_file_id") == fid for d in self.descriptions) else []
        return []

    def _query_dicts(self, sql: str, params=()):
        return []

    def load_completed_agent_run_for_subject(self, *, task_type: str, subject_id: str, prompt_version: str):
        for run in self.agent_runs.values():
            if (
                run.get("status") == "completed"
                and run.get("task_type") == task_type
                and run.get("subject_id") == subject_id
                and run.get("prompt_version") == prompt_version
            ):
                return dict(run)
        return None

    def load_completed_agent_run(self, run_id: str):
        run = self.agent_runs.get(run_id)
        if run and run.get("status") == "completed":
            return dict(run)
        return None

    def has_active_ai_processing_claim_for_subject(
        self, *, task_type: str, prompt_version: str, subject_id: str, now: datetime, exclude_content_sha256: str
    ) -> bool:
        return False

    def claim_ai_processing(
        self,
        *,
        content_sha256: str,
        task_type: str,
        prompt_version: str,
        run_id: str,
        subject_id: str,
        claimed_at: datetime,
        lease_seconds: int,
        reopen_completed_run_id: str | None = None,
    ) -> dict[str, object]:
        self.calls.append("claim_ai_processing")
        key = (content_sha256, task_type, prompt_version)
        existing = self.claims.get(key)
        if existing is not None:
            can_reclaim = (
                existing["status"] == "failed"
                or (existing["status"] == "in_progress" and existing["expires_at"] <= claimed_at)
                or (existing["status"] == "completed" and existing["run_id"] == reopen_completed_run_id)
            )
            if not can_reclaim:
                return {"acquired": False, "claim": dict(existing), "prior_run_id": "", "prior_status": ""}
            prior_run_id = str(existing["run_id"])
            prior_status = str(existing["status"])
        else:
            prior_run_id = ""
            prior_status = ""
        row = {
            "content_sha256": content_sha256,
            "task_type": task_type,
            "prompt_version": prompt_version,
            "status": "in_progress",
            "run_id": run_id,
            "subject_id": subject_id,
            "claimed_at": claimed_at,
            "expires_at": claimed_at + timedelta(seconds=lease_seconds),
        }
        self.claims[key] = row
        return {"acquired": True, "claim": dict(row), "prior_run_id": prior_run_id, "prior_status": prior_status}

    def insert_screen_timelapse_agent_run(self, run, *, events, tool_calls, frame):
        self.calls.append("insert_screen_timelapse_agent_run")
        row = dict(run)
        kept = self.frame_exists
        if not kept:
            row["final_output_json"] = "{}"
            row["error"] = ""
        self.agent_runs[str(row["run_id"])] = row
        return kept

    def insert_screen_timelapse_descriptions(self, rows):
        self.calls.append("insert_screen_timelapse_descriptions")
        if self.fail_on_insert_description:
            raise RuntimeError("simulated insert failure")
        if not self.frame_exists:
            return 0
        self.descriptions.extend(dict(r) for r in rows)
        return len(rows)

    def complete_ai_processing_claim(self, *, content_sha256: str, task_type: str, prompt_version: str, run_id: str, completed_at: datetime) -> None:
        self.calls.append("complete_ai_processing_claim")
        key = (content_sha256, task_type, prompt_version)
        if key in self.claims:
            self.claims[key]["status"] = "completed"
            self.claims[key]["run_id"] = run_id

    def fail_ai_processing_claim(self, *, content_sha256: str, task_type: str, prompt_version: str, run_id: str, error: str, updated_at: datetime) -> None:
        self.calls.append("fail_ai_processing_claim")
        key = (content_sha256, task_type, prompt_version)
        if key in self.claims and self.claims[key]["status"] == "in_progress" and self.claims[key]["run_id"] == run_id:
            self.claims[key]["status"] = "failed"

    def release_ai_processing_claim(self, *, content_sha256: str, task_type: str, prompt_version: str, run_id: str) -> None:
        self.calls.append("release_ai_processing_claim")
        key = (content_sha256, task_type, prompt_version)
        if key in self.claims and self.claims[key]["run_id"] == run_id:
            del self.claims[key]


def _unit_candidate(*, device: str = "device-a", captured_at: datetime = NOW, sha: str = "sha-same", mime: str = "image/png") -> dict[str, object]:
    return {
        "device": device,
        "captured_at": captured_at,
        "display_index": 1,
        "source_filename": "frame.png",
        "content_sha256": sha,
        "mime_type": mime,
        "storage_backend": "google_drive",
        "storage_key": "k",
        "storage_file_id": "fid-1",
        "storage_url": "",
        "tree_sha256": "",
        "tree_content_text": "",
    }


def test_unit_purged_completed_claim_does_not_skip_identical_frame_forever() -> None:
    """A completed claim whose run was emptied to '{}' by a purge must not block a later identical frame."""
    from personal_data_warehouse.screen_timelapse_enrichment import screen_description_claim_checksum

    wh = _InMemoryEnrichmentWarehouse()
    claim_key = screen_description_claim_checksum(content_sha256="sha-same", tree_sha256="")
    wh.claims[(claim_key, SCREEN_DESCRIPTION_TASK_TYPE, SCREEN_DESCRIPTION_PROMPT_VERSION)] = {
        "content_sha256": claim_key,
        "task_type": SCREEN_DESCRIPTION_TASK_TYPE,
        "prompt_version": SCREEN_DESCRIPTION_PROMPT_VERSION,
        "status": "completed",
        "run_id": "run-purged-earlier",
        "subject_id": "device-a/2026-10-24T13:00:00+00:00/1",
        "claimed_at": NOW - timedelta(hours=1),
        "expires_at": NOW,
    }
    wh.agent_runs["run-purged-earlier"] = {
        "run_id": "run-purged-earlier",
        "provider": "codex",
        "model": "fake-model",
        "task_type": SCREEN_DESCRIPTION_TASK_TYPE,
        "subject_id": "device-a/2026-10-24T13:00:00+00:00/1",
        "prompt_version": SCREEN_DESCRIPTION_PROMPT_VERSION,
        "status": "completed",
        "final_output_json": "{}",
        "error": "",
    }
    agent = FakeAgent()
    runner = _runner(wh, FakeStore({"fid-1": MAIL}), agent)

    row, paid = runner._describe(_unit_candidate())

    assert row is not None, "later identical frame was skipped forever because purged run left a completed claim"
    assert paid is True
    assert len(agent.requests) == 1
    assert len(wh.descriptions) == 1


def test_unit_in_flight_purge_releases_claim_so_later_identical_frame_is_described() -> None:
    """If a frame is purged while an agent run or preview upload is in flight, its claim must not be marked completed."""
    wh = _InMemoryEnrichmentWarehouse(frame_exists=True)

    class _PurgeDuringPreviewStore(FakeStore):
        def put_file(self, *, path, object_key, **_):
            wh.frame_exists = False
            self.objects["preview-1"] = path.read_bytes()
            return StoredObject(storage_backend="google_drive", storage_key=object_key, storage_file_id="preview-1", storage_url="")

        def delete_object(self, ref) -> None:
            self.objects.pop(ref["storage_file_id"], None)

    store = _PurgeDuringPreviewStore({"fid-1": MAIL})
    agent = FakeAgent()
    runner = _runner(wh, store, agent)

    row, paid = runner._describe(_unit_candidate(captured_at=NOW, mime="image/heic"))

    assert row is None
    assert paid is False
    assert "preview-1" not in store.objects
    assert "complete_ai_processing_claim" not in wh.calls

    # A later frame with identical bytes arrives and must be described cleanly.
    wh.frame_exists = True
    later_row, later_paid = runner._describe(_unit_candidate(captured_at=NOW + timedelta(minutes=2), mime="image/png"))
    assert later_row is not None
    assert later_paid is True
    assert len(agent.requests) == 2


def test_unit_describe_completes_claim_strictly_after_storing_description() -> None:
    """Preserve write ordering: complete_ai_processing_claim runs only after insert_screen_timelapse_descriptions."""
    wh = _InMemoryEnrichmentWarehouse(frame_exists=True)
    runner = _runner(wh, FakeStore({"fid-1": MAIL}), FakeAgent())

    row, paid = runner._describe(_unit_candidate())
    assert row is not None and paid is True
    assert wh.calls.index("insert_screen_timelapse_descriptions") < wh.calls.index("complete_ai_processing_claim")

    # If storing the description fails, the claim must fail, never complete.
    wh_fail = _InMemoryEnrichmentWarehouse(frame_exists=True, fail_on_insert_description=True)
    runner_fail = _runner(wh_fail, FakeStore({"fid-1": MAIL}), FakeAgent())
    with pytest.raises(RuntimeError, match="simulated insert failure"):
        runner_fail._describe(_unit_candidate())
    assert "complete_ai_processing_claim" not in wh_fail.calls
    assert "fail_ai_processing_claim" in wh_fail.calls
