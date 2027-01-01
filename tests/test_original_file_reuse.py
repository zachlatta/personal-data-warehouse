"""Exercise the photo and attachment workers against Postgres with a fake agent."""
from __future__ import annotations

from datetime import UTC, datetime, timedelta
import hashlib
from io import BytesIO
import secrets

from PIL import Image
import pytest

from personal_data_warehouse.agent_runner import AgentRunRequest, AgentRunResult
from personal_data_warehouse.file_attachment_enrichment import (
    APPLE_MESSAGES_SOURCE,
    GMAIL_SOURCE,
    PHOTOS_SOURCE,
    STATUS_ERROR,
    STATUS_OK,
    STATUS_UNREADABLE,
    STATUS_UNSUPPORTED,
    WHATSAPP_SOURCE,
    FileAttachmentEnrichmentRunner,
    normalized_model_image,
)
from personal_data_warehouse.postgres import PostgresWarehouse
from tests.conftest import cleanup_test_warehouse, make_test_schema
from tests.test_photos_warehouse import _link_row, _photo_asset_row, _photo_file_row, _postgres_url

NOW = datetime(2026, 6, 11, 12, 0, tzinfo=UTC)
LEASE = 300
LATER = NOW + timedelta(seconds=LEASE + 1)
# Made up when the test runs.
SECRET = f"password: k7{secrets.token_hex(6)}"


class WorkerKilled(BaseException):
    """Not an Exception: nothing in the worker gets to clean up."""


class Logger:
    def info(self, *_args) -> None:
        pass

    warning = info


def _sha(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()


def _png(seed: int) -> bytes:
    image = Image.new("RGB", (64, 64))
    image.putdata([((x * seed) % 256, (y * 11) % 256, (x + y) % 256) for y in range(64) for x in range(64)])
    buffer = BytesIO()
    image.save(buffer, format="PNG")
    return buffer.getvalue()


class World:
    """The warehouse, the stored bytes, and one fake agent that counts what is paid for."""

    def __init__(self, warehouse: PostgresWarehouse) -> None:
        self.warehouse = warehouse
        self.blobs: dict[str, bytes] = {}
        self.paid: list[str] = []
        self.during_run = None
        self.fail = False
        self.visible_text = "TOTAL 12.00"

    # --- the object store and the agent
    def get_object(self, ref) -> bytes:
        return self.blobs[ref["storage_file_id"]]

    def run_with_pdw(self, request: AgentRunRequest, **_kwargs) -> AgentRunResult:
        self.paid.append(request.task_type)
        during, self.during_run = self.during_run, None
        if during:
            during()
        at = NOW + timedelta(seconds=len(self.paid))
        return AgentRunResult(
            run_id=request.run_id, provider="codex", model="fake-model", task_type=request.task_type,
            subject_id=request.subject_id, prompt_version=request.prompt_version, input_sha256="",
            status="error" if self.fail else "completed",
            final_output_json={} if self.fail else {
                "is_useful": True, "document_type": "receipt", "summary": f"Read by {request.task_type}.",
                "visible_text": [self.visible_text], "entities": [], "search_keywords": [], "uncertainties": []},
            error="container failed" if self.fail else "", exit_code=int(self.fail),
            started_at=at, completed_at=at, events=[],
        )

    # --- fixtures
    def add_photo(self, photo_id: str, *stills: bytes, thumbnail_of: bytes | None = None, recorded: bool = True) -> str:
        """One logical photo; its thumbnail was rendered from ``thumbnail_of`` (default: the first still)."""
        source = thumbnail_of or stills[0]
        thumbnail = normalized_model_image(source)
        self.blobs[f"thumb-{photo_id}"] = thumbnail
        for index, still in enumerate(stills):
            native = {"source_native_id": f"{photo_id}-{index}", "content_sha256": _sha(still)}
            self.warehouse.insert_photo_source_files("apple_photos_files", [_photo_file_row(**native)])
            self.warehouse.insert_photo_asset_files([_link_row(**native, photo_id=photo_id)])
        self.warehouse.insert_photo_assets([_photo_asset_row(
            photo_id=photo_id, best_file_sha256=_sha(stills[-1]), thumbnail_content_sha256=_sha(thumbnail),
            thumbnail_storage_file_id=f"thumb-{photo_id}",
            thumbnail_source_sha256=_sha(source) if recorded else "")])
        return _sha(thumbnail)

    def add_gmail(self, content: bytes, *, name: str = "a.png", mime: str = "image/png") -> str:
        self.blobs[f"gmail-{name}"] = content
        self.warehouse._command(
            """
            INSERT INTO @gmail_attachments (
                account, message_id, part_id, attachment_id, filename, mime_type, size, content_sha256,
                storage_backend, storage_key, storage_file_id, storage_url, storage_status, internal_date,
                synced_at, is_deleted, sync_version
            ) VALUES ('user@example.com', %s, '1', %s, %s, %s, 4096, %s,
                'google_drive', '', %s, '', 'stored', %s, %s, 0, 1)
            """,
            (name, name, name, mime, _sha(content), f"gmail-{name}", NOW, NOW),
        )
        return _sha(content)

    def add_imessage(self, content: bytes) -> str:
        self.blobs["imessage"] = content
        self.warehouse._command(
            """
            INSERT INTO @apple_message_attachments (
                account, attachment_id, message_id, filename, mime_type, size_bytes, content_sha256,
                is_missing, created_at, storage_backend, storage_file_id, ingested_at
            ) VALUES ('user@example.com', 'i1', 'im1', 'i.png', 'image/png', 4096, %s,
                0, %s, 'google_drive', 'imessage', %s)
            """,
            (_sha(content), NOW, NOW),
        )
        return _sha(content)

    # --- running and reading back
    def runner(self, source, *, at: datetime = NOW, warehouse=None, **options) -> FileAttachmentEnrichmentRunner:
        return FileAttachmentEnrichmentRunner(
            source=source, warehouse=warehouse or self.warehouse, agent=self,
            object_store_factory=lambda _account: self, logger=Logger(), provider="codex",
            now=lambda: at, claim_lease_seconds=LEASE, **options,
        )

    def sync(self, source, **options):
        return self.runner(source, **options).sync(limit=10)

    def readings(self, sha: str) -> list[dict]:
        return self.warehouse._query_dicts(
            "SELECT * FROM @file_attachment_enrichments WHERE content_sha256 = %s AND ai_provider = 'agent_codex' "
            "ORDER BY ai_prompt_version", (sha,))

    def reading(self, sha: str) -> dict:
        (row,) = self.readings(sha)
        assert row["text_extraction_status"] == STATUS_OK
        return row

    def held(self) -> int:
        return self.warehouse._query(
            "SELECT count(*) FROM @agent_claims WHERE task_type = 'original_file_reading'")[0][0]

    def sync_and_die(self, source, *, logged: bool) -> None:
        """A worker killed inside its paid run, or after logging it and before storing its reading."""
        def killed(*_args):
            raise WorkerKilled

        original = self.warehouse.insert_attachment_enrichments
        if logged:
            self.warehouse.insert_attachment_enrichments = killed
        else:
            self.during_run = killed
        try:
            with pytest.raises(WorkerKilled):
                self.sync(source)
        finally:
            self.warehouse.insert_attachment_enrichments = original


@pytest.fixture
def world():
    warehouse = PostgresWarehouse(_postgres_url(), schema=make_test_schema("original_reuse"))
    try:
        warehouse.ensure_tables()
        warehouse.ensure_agent_tables()
        warehouse.ensure_apple_messages_tables()
        warehouse.ensure_whatsapp_tables()
        warehouse.ensure_photos_tables()
        yield World(warehouse)
    finally:
        cleanup_test_warehouse(warehouse)


attachments = pytest.mark.parametrize(
    ("source", "add"), [(GMAIL_SOURCE, World.add_gmail), (APPLE_MESSAGES_SOURCE, World.add_imessage)],
    ids=["gmail", "imessage"])


@attachments
@pytest.mark.parametrize("recorded", [True, False], ids=["recorded-link", "only-still"])
def test_photo_first_the_attachment_reuses_its_reading(world, source, add, recorded) -> None:
    original = _png(7)
    thumb = world.add_photo("ph1", original, recorded=recorded)
    sha = add(world, original)

    world.sync(PHOTOS_SOURCE)
    world.sync(source)

    assert world.paid == [PHOTOS_SOURCE.task_type]
    paid, copy = world.reading(thumb), world.reading(sha)
    assert copy["text"] == paid["text"]
    assert (paid["is_reused"], copy["is_reused"]) == (0, 1)
    assert copy["ai_prompt_version"] == source.prompt_version and copy["ai_elapsed_ms"] == 0
    assert copy["ai_processed_at"] == paid["ai_processed_at"]
    assert world.held() == 0
    assert world.sync(source, at=LATER).attachments_seen == 0


@attachments
def test_attachment_first_the_photo_reuses_its_reading(world, source, add) -> None:
    original = _png(7)
    thumb = world.add_photo("ph1", original)
    sha = add(world, original)

    world.sync(source)
    world.sync(PHOTOS_SOURCE)

    assert world.paid == [source.task_type]
    assert world.reading(thumb)["text"] == world.reading(sha)["text"]
    assert (world.reading(sha)["is_reused"], world.reading(thumb)["is_reused"]) == (0, 1)
    assert world.sync(PHOTOS_SOURCE, at=LATER).attachments_seen == 0


@pytest.mark.parametrize(("first", "second"), [
    (PHOTOS_SOURCE, GMAIL_SOURCE), (GMAIL_SOURCE, PHOTOS_SOURCE), (GMAIL_SOURCE, APPLE_MESSAGES_SOURCE),
], ids=["photo-holds", "attachment-holds", "two-attachment-sources"])
def test_both_at_once_pay_once(world, first, second) -> None:
    original = _png(7)
    world.add_photo("ph1", original)
    world.add_gmail(original)
    world.add_imessage(original)
    # The second worker, on its own connection, runs while the first is paying.
    other = PostgresWarehouse(_postgres_url(), schema=world.warehouse._schema)
    try:
        world.during_run = lambda: world.sync(second, warehouse=other)
        world.sync(first)
        assert world.paid == [first.task_type]
        world.sync(second, warehouse=other)
    finally:
        other.close()
    assert world.paid == [first.task_type]


@pytest.mark.parametrize(("first", "second"), [
    (PHOTOS_SOURCE, GMAIL_SOURCE), (GMAIL_SOURCE, PHOTOS_SOURCE), (GMAIL_SOURCE, APPLE_MESSAGES_SOURCE),
], ids=["photo-first", "attachment-first", "two-attachment-sources"])
def test_a_reading_that_lands_after_the_candidates_were_listed_is_found(world, monkeypatch, first, second) -> None:
    from personal_data_warehouse import file_attachment_enrichment as module

    original = _png(7)
    world.add_photo("ph1", original)
    world.add_gmail(original)
    sha = world.add_imessage(original)
    real = module.load_file_enrichment_candidates

    def list_then_lose_the_race(*args, **kwargs):
        listed = real(*args, **kwargs)
        monkeypatch.setattr(module, "load_file_enrichment_candidates", real)
        world.sync(first)
        return listed

    monkeypatch.setattr(module, "load_file_enrichment_candidates", list_then_lose_the_race)
    world.sync(second)

    assert world.paid == [first.task_type]
    # Two sources of the same bytes share one stored reading, never two copies of its text.
    assert len(world.readings(sha)) == 1


@pytest.mark.parametrize(("first", "second"), [(PHOTOS_SOURCE, GMAIL_SOURCE), (GMAIL_SOURCE, PHOTOS_SOURCE)],
                         ids=["photo-died", "attachment-died"])
def test_a_crashed_holder_blocks_only_until_its_lease_ends(world, first, second) -> None:
    original = _png(7)
    shas = {PHOTOS_SOURCE: world.add_photo("ph1", original), GMAIL_SOURCE: world.add_gmail(original)}
    world.sync_and_die(first, logged=False)

    world.sync(second)
    assert world.paid == [first.task_type]

    world.sync(second, at=LATER)
    assert world.paid == [first.task_type, second.task_type]
    world.sync(first, at=LATER)
    assert world.paid == [first.task_type, second.task_type]
    assert world.reading(shas[first])["is_reused"] == 1
    assert world.held() == 0


@pytest.mark.parametrize(("first", "second"), [(PHOTOS_SOURCE, GMAIL_SOURCE), (GMAIL_SOURCE, PHOTOS_SOURCE)],
                         ids=["photo-died", "attachment-died"])
@pytest.mark.parametrize("masked", [False, True])
def test_a_dead_workers_logged_answer_is_used_unless_it_is_masked(world, first, second, masked) -> None:
    original = _png(7)
    world.add_photo("ph1", original)
    world.add_gmail(original)
    if masked:
        world.visible_text = SECRET
    world.sync_and_die(first, logged=True)

    world.sync(second, at=LATER)

    assert world.paid == [first.task_type] + [second.task_type] * masked


def test_an_emptied_log_is_not_an_answer(world) -> None:
    original = _png(7)
    world.add_photo("ph1", original)
    sha = world.add_gmail(original)
    world.sync_and_die(PHOTOS_SOURCE, logged=True)
    world.warehouse._command("UPDATE @agent_runs SET final_output_json = '{}'")

    world.sync(GMAIL_SOURCE, at=LATER)

    assert world.paid == [PHOTOS_SOURCE.task_type, GMAIL_SOURCE.task_type]
    assert world.reading(sha)["is_reused"] == 0


def test_a_similar_photo_that_is_not_the_same_file_is_read_on_its_own(world) -> None:
    shot, similar = _png(7), _png(8)
    # Both files merged into one photo. Its thumbnail came from the first and
    # its best file became the second, which is also the attachment.
    thumb = world.add_photo("ph1", shot, similar, thumbnail_of=shot)
    sha = world.add_gmail(similar)

    world.sync(PHOTOS_SOURCE)
    world.sync(GMAIL_SOURCE)

    assert world.paid == [PHOTOS_SOURCE.task_type, GMAIL_SOURCE.task_type]
    assert world.reading(thumb)["is_reused"] == world.reading(sha)["is_reused"] == 0
    # The file the thumbnail did come from is shared.
    exact = world.add_gmail(shot, name="exact.png")
    world.sync(GMAIL_SOURCE)
    assert len(world.paid) == 2
    assert world.reading(exact)["text"] == world.reading(thumb)["text"]


def test_an_old_photo_with_two_stills_shares_with_neither(world) -> None:
    first, second = _png(7), _png(8)
    world.add_photo("ph1", first, second, recorded=False)
    world.add_gmail(first, name="1.png")
    world.add_gmail(second, name="2.png")

    world.sync(PHOTOS_SOURCE)
    world.sync(GMAIL_SOURCE)

    assert len(world.paid) == 3


def _twins() -> tuple[bytes, bytes]:
    """Two different files that render to the same thumbnail."""
    first = _png(7)
    with Image.open(BytesIO(first)) as image:
        image.putpixel((0, 0), (1, 0, 0))
        buffer = BytesIO()
        image.save(buffer, format="PNG")
    second = buffer.getvalue()
    assert first != second and normalized_model_image(first) == normalized_model_image(second)
    return first, second


@pytest.mark.parametrize("before", ["attachment", "photo"])
def test_a_thumbnails_reading_does_not_reach_an_original_that_joined_it_later(world, before) -> None:
    first, second = _twins()
    thumb = world.add_photo("ph1", first)
    one = world.add_gmail(first, name="1.png")
    order = [GMAIL_SOURCE, PHOTOS_SOURCE] if before == "attachment" else [PHOTOS_SOURCE, GMAIL_SOURCE]
    for source in order:
        world.sync(source)
    assert len(world.paid) == 1
    assert world.add_photo("ph2", second) == thumb
    two = world.add_gmail(second, name="2.png")
    world.visible_text = "Only in the second."

    world.sync(GMAIL_SOURCE)

    assert world.paid == [order[0].task_type, GMAIL_SOURCE.task_type]
    assert world.reading(two)["is_reused"] == 0
    assert "Only in the second." not in world.reading(one)["text"]


@pytest.mark.parametrize("recorded", [True, False], ids=["other-original", "unknown-original"])
def test_a_shared_thumbnail_takes_no_attachments_reading(world, recorded) -> None:
    first, second = _twins()
    thumb = world.add_photo("ph1", first)
    if recorded:
        world.add_photo("ph2", second)
    else:
        world.add_photo("ph2", second, _png(8), recorded=False)
    world.add_gmail(first, name="1.png")
    world.add_gmail(second, name="2.png")

    world.sync(GMAIL_SOURCE)
    world.sync(PHOTOS_SOURCE)

    assert world.paid == [GMAIL_SOURCE.task_type] * 2 + [PHOTOS_SOURCE.task_type]
    assert world.reading(thumb)["is_reused"] == 0


@pytest.mark.parametrize("died", [PHOTOS_SOURCE, GMAIL_SOURCE], ids=["photo-died", "attachment-died"])
def test_a_dead_workers_answer_does_not_cross_a_shared_thumbnail(world, died) -> None:
    first, second = _twins()
    thumb = world.add_photo("ph1", first)
    if died is GMAIL_SOURCE:
        world.add_gmail(first)
    world.sync_and_die(died, logged=True)
    world.add_photo("ph2", second)

    if died is PHOTOS_SOURCE:
        two = world.add_gmail(second)
        world.sync(GMAIL_SOURCE, at=LATER)
        assert world.reading(two)["is_reused"] == 0
    else:
        world.sync(PHOTOS_SOURCE, at=LATER)
        assert world.reading(thumb)["is_reused"] == 0
    assert len(world.paid) == 2


def test_a_copied_reading_is_not_copied_on_to_another_form(world) -> None:
    # The first photo's thumbnail is itself saved as a file and photographed again.
    original = Image.effect_noise((1400, 1400), 80)
    buffer = BytesIO()
    original.save(buffer, format="PNG")
    thumbnail = normalized_model_image(buffer.getvalue())
    thumb = world.add_photo("ph1", buffer.getvalue())
    world.add_gmail(buffer.getvalue())
    world.sync(GMAIL_SOURCE)
    world.sync(PHOTOS_SOURCE)
    assert world.reading(thumb)["is_reused"] == 1

    again = world.add_photo("ph2", thumbnail)
    assert again != thumb
    world.sync(PHOTOS_SOURCE)

    assert world.reading(again)["is_reused"] == 0
    assert world.paid == [GMAIL_SOURCE.task_type, PHOTOS_SOURCE.task_type]


def test_a_reading_copied_to_a_photo_is_redacted(world) -> None:
    original = _png(7)
    thumb = world.add_photo("ph1", original)
    sha = world.add_gmail(original)
    world.visible_text = SECRET

    world.sync(GMAIL_SOURCE)
    world.sync(PHOTOS_SOURCE)

    assert world.paid == [GMAIL_SOURCE.task_type]
    assert SECRET in world.reading(sha)["text"]
    copied = world.reading(thumb)["text"]
    assert SECRET.split()[-1] not in copied and "[REDACTED" in copied


@pytest.mark.parametrize("status", [STATUS_ERROR, STATUS_UNREADABLE, STATUS_UNSUPPORTED])
def test_a_failure_in_one_form_leaves_the_other_readable(world, status) -> None:
    original = _png(7)
    thumb = world.add_photo("ph1", original)
    sha = world.add_gmail(original)
    good = dict(world.blobs)
    if status == STATUS_ERROR:
        world.fail = True
    else:
        broken = b"not an image" if status == STATUS_UNREADABLE else b"PK\x03\x04" + b"0" * 40
        world.blobs = dict.fromkeys(good, broken)

    world.sync(GMAIL_SOURCE)
    assert [row["text_extraction_status"] for row in world.readings(sha)] == [status]
    assert world.held() == 0
    world.fail, world.blobs = False, good
    world.sync(PHOTOS_SOURCE)
    assert world.reading(thumb)["is_reused"] == 0

    if status == STATUS_ERROR:
        # Still due, and now free.
        paid = len(world.paid)
        world.sync(GMAIL_SOURCE, at=LATER)
        assert len(world.paid) == paid
        assert world.reading(sha)["is_reused"] == 1


def test_a_forced_reread_does_not_settle_for_a_copy(world) -> None:
    original = _png(7)
    world.add_photo("ph1", original)
    world.add_gmail(original)
    world.sync(PHOTOS_SOURCE)

    world.sync(GMAIL_SOURCE, force_prompt_version=True)

    assert world.paid == [PHOTOS_SOURCE.task_type, GMAIL_SOURCE.task_type]


def test_an_attachment_pass_upgrades_a_warehouse_without_the_photo_link(world) -> None:
    warehouse = world.warehouse
    warehouse._command("DROP VIEW @photo_canonical_renditions")
    warehouse._command("ALTER TABLE @photo_assets DROP COLUMN thumbnail_source_sha256")

    world.add_gmail(_png(7))
    assert world.sync(GMAIL_SOURCE).attachments_enriched == 1
    assert "original_content_sha256" in warehouse._present_columns("photo_canonical_renditions")


def test_whatsapp_is_one_of_the_attachment_tasks_whose_runs_are_recovered() -> None:
    from personal_data_warehouse.file_attachment_enrichment import FILE_ENRICHMENT_SOURCES

    assert {source.name for source in FILE_ENRICHMENT_SOURCES} == {
        "gmail", "whatsapp", "apple_messages", "apple_notes", "scans", "claude_duet", "photos"}
    assert WHATSAPP_SOURCE in FILE_ENRICHMENT_SOURCES
