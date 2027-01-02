"""Every pass an agent makes over stored attachments, through the one job that runs them all."""

from __future__ import annotations

from contextlib import contextmanager
import inspect
import logging
from types import SimpleNamespace

from dagster import AssetKey, DagsterInstance, RunRequest, SkipReason, build_asset_context, build_sensor_context
import pytest

from personal_data_warehouse.agent_resource import AgentResource
from personal_data_warehouse.audio_attachment_enrichment import APPLE_MESSAGES_AUDIO_SOURCE, WHATSAPP_AUDIO_SOURCE
from personal_data_warehouse.definitions import defs
from personal_data_warehouse.defs import attachment_enrichments as module
from personal_data_warehouse.defs.attachment_enrichments import ATTACHMENT_JOBS, AttachmentJob
from personal_data_warehouse.defs.drive_inboxes import DriveInbox
from personal_data_warehouse.file_attachment_enrichment import APPLE_MESSAGES_SOURCE, GMAIL_SOURCE, WHATSAPP_SOURCE

# What each job is called, reads, follows and is triggered as. Names, tags and
# environment variables are an operator's interface, so they are spelled out.
EXPECTED = {
    "gmail_attachment_enrichment": (
        GMAIL_SOURCE, "gmail_mailbox_sync", "ensure_tables", 41, 25, {"gmail_attachment_trigger": "enrichment_backlog"},
    ),
    "whatsapp_media_enrichment": (
        WHATSAPP_SOURCE, "whatsapp_drive_ingest", "ensure_whatsapp_tables", 47, 25,
        {"whatsapp_media_trigger": "enrichment_backlog"},
    ),
    "apple_messages_attachment_enrichment": (
        APPLE_MESSAGES_SOURCE, "apple_messages_drive_ingest", "ensure_apple_messages_tables", 53, 25,
        {"apple_messages_attachment_trigger": "enrichment_backlog"},
    ),
    "whatsapp_audio_transcription": (
        WHATSAPP_AUDIO_SOURCE, "whatsapp_drive_ingest", "ensure_whatsapp_tables", 13, 10,
        {"whatsapp_audio_trigger": "transcription_backlog"},
    ),
    "apple_messages_audio_transcription": (
        APPLE_MESSAGES_AUDIO_SOURCE, "apple_messages_drive_ingest", "ensure_apple_messages_tables", 59, 10,
        {"apple_messages_audio_trigger": "transcription_backlog"},
    ),
}
AUDIO = {"whatsapp_audio_transcription", "apple_messages_audio_transcription"}


@pytest.fixture(params=sorted(EXPECTED))
def job(request) -> AttachmentJob:
    return ATTACHMENT_JOBS[request.param]


@pytest.fixture
def world(monkeypatch, job):
    """The job's settings, warehouse, lock, backlog and runner, all in memory."""
    agent = SimpleNamespace(provider="codex", model="gpt-agent")
    settings = SimpleNamespace(
        agent=agent, assemblyai=object(), whatsapp=object(), apple_messages=object(), gmail_attachment_text_max_chars=77
    )
    state = SimpleNamespace(
        settings=settings, required=[], ensured=[], locks=[], closed=0, acquired=True, waiting=True, asked=[], runs=[],
        stores=[],
    )

    class Warehouse:
        def close(self) -> None:
            state.closed += 1

        def __getattr__(self, name: str):
            assert name.startswith("ensure_"), name
            return lambda: state.ensured.append(name)

    @contextmanager
    def lock(**kwargs):
        state.locks.append(kwargs)
        yield state.acquired

    def has_candidate(kind: str, real):
        def candidate(warehouse, **kwargs):
            inspect.signature(real).bind(warehouse, **kwargs)  # the real scan takes exactly these
            state.asked.append((kind, kwargs))
            if isinstance(state.waiting, Exception):
                raise state.waiting
            return state.waiting

        return candidate

    def runner(kind: str, real):
        class Runner:
            def __init__(self, **kwargs) -> None:
                inspect.signature(real).bind(**kwargs)
                self.arguments = kwargs

            def sync(self, *, limit):
                state.runs.append((kind, self.arguments, limit))
                return SimpleNamespace(**dict(zip(module.COUNTS, (4, 3, 2, 1), strict=True)))

        return Runner

    monkeypatch.setattr(module, "load_settings", lambda **kwargs: state.required.append(kwargs) or settings)
    monkeypatch.setattr(module, "warehouse_from_settings", lambda _settings: Warehouse())
    monkeypatch.setattr(module, "exclusive_sync_lock", lock)
    monkeypatch.setattr(module, "assemblyai_client_from_settings", lambda _settings: "assemblyai")
    monkeypatch.setattr(AgentResource, "from_config", classmethod(lambda cls, config: ("agent", config)))
    monkeypatch.setattr(DriveInbox, "object_store", lambda self, _settings: state.stores.append(self.name) or self.name)
    monkeypatch.setattr(
        module, "build_attachment_object_store_factory",
        lambda *, settings, logger: lambda account: account.email_address,
    )
    for kind in ("file", "audio"):
        name = f"has_{kind}_enrichment_candidate"
        monkeypatch.setattr(module, name, has_candidate(kind, getattr(module, name)))
    for kind, name in (("file", "FileAttachmentEnrichmentRunner"), ("audio", "AudioAttachmentTranscriptionRunner")):
        monkeypatch.setattr(module, name, runner(kind, getattr(module, name)))
    return state


def sense(job: AttachmentJob):
    sensor = defs().get_repository_def().get_sensor_def(f"{job.name}_backlog_sensor")
    with DagsterInstance.ephemeral() as instance:
        return sensor(build_sensor_context(instance=instance))


def run(job: AttachmentJob):
    (asset,) = module._definitions(job).assets
    return asset(build_asset_context(), agent=AgentResource())


def test_every_job_is_registered_under_its_own_names(job) -> None:
    _, upstream, _, minute, _, _ = EXPECTED[job.name]
    repository = defs().get_repository_def()
    asset = repository.assets_defs_by_key[AssetKey(job.name)]
    assert asset.asset_deps[AssetKey(job.name)] == {AssetKey(upstream)}
    assert asset.op.retry_policy.max_retries == 1
    assert repository.has_job(f"{job.name}_job")
    schedule = repository.get_schedule_def(f"{job.name}_hourly")
    assert (schedule.cron_schedule, schedule.default_status.value) == (f"{minute} * * * *", "RUNNING")
    sensor = repository.get_sensor_def(f"{job.name}_backlog_sensor")
    assert (sensor.minimum_interval_seconds, sensor.default_status.value) == (120, "RUNNING")


def test_the_table_holds_exactly_the_expected_jobs() -> None:
    assert ATTACHMENT_JOBS.keys() == EXPECTED.keys()
    assert all(ATTACHMENT_JOBS[name].source is expected[0] for name, expected in EXPECTED.items())


def test_a_run_reads_one_batch_under_the_jobs_lock_and_reports_it(world, job) -> None:
    source, _, ensure, _, batch, _ = EXPECTED[job.name]
    result = run(job)

    assert {name: value.value for name, value in result.metadata.items()} == {
        "attachments_seen": 4, "attachments_enriched": 3, "attachments_not_useful": 2, "attachments_failed": 1,
    }
    assert world.ensured == [ensure]
    assert world.locks == [{"name": job.name, "postgres_lock_id": job.lock_id}]
    assert world.closed == 1
    ((kind, arguments, limit),) = world.runs
    assert (kind, limit) == ("audio" if job.name in AUDIO else "file", batch)
    assert arguments["source"] is source
    assert (arguments["provider"], arguments["model"]) == ("codex", "gpt-agent")
    assert arguments["agent"] == ("agent", world.settings.agent)
    assert arguments.get("transcription_client") == ("assemblyai" if job.name in AUDIO else None)
    assert arguments.get("text_max_chars") == (77 if source is GMAIL_SOURCE else None)


def test_files_come_from_the_sources_own_store(world, job) -> None:
    """One store serves every account of an inbox; Gmail's is by mailbox."""
    store = job.object_store_factory(settings=world.settings, logger=logging.getLogger(__name__))
    opened = store("one@example.com"), store("two@example.com")
    if job.source is GMAIL_SOURCE:
        assert (opened, world.stores) == (("one@example.com", "two@example.com"), [])
    else:
        inbox = job.name.partition("_media")[0].partition("_audio")[0].partition("_attachment")[0]
        assert (opened, world.stores) == ((inbox, inbox), [inbox])


def test_gmail_without_blob_storage_fails_rather_than_reading_nothing(monkeypatch) -> None:
    monkeypatch.setattr(module, "build_attachment_object_store_factory", lambda **_: None)
    with pytest.raises(RuntimeError, match="GMAIL_ATTACHMENT_GOOGLE_DRIVE_FOLDER_ID"):
        ATTACHMENT_JOBS["gmail_attachment_enrichment"].object_store_factory(settings=None, logger=None)


def test_a_run_that_finds_the_lock_held_reads_nothing(world, job) -> None:
    world.acquired = False
    assert {value.value for value in run(job).metadata.values()} == {0}
    assert (world.runs, world.closed) == ([], 1)


def test_the_sensor_launches_only_when_a_blob_is_waiting(world, job) -> None:
    source, _, _, _, _, tags = EXPECTED[job.name]
    launched = sense(job)
    assert isinstance(launched, RunRequest) and launched.tags == tags
    world.waiting = False
    assert isinstance(sense(job), SkipReason)
    assert world.closed == 2
    kind, asked = world.asked[0]
    assert kind == ("audio" if job.name in AUDIO else "file")
    assert asked["source"] is source
    assert (asked["provider"], asked["prompt_version"]) == ("agent_codex", source.prompt_version)
    assert world.ensured == [], "a sensor must never run DDL"


def test_the_sensor_waits_for_tables_an_ingest_has_not_created(world, job) -> None:
    world.waiting = RuntimeError('relation "attachments" does not exist')
    if job.inbox:
        skipped = sense(job)
        assert isinstance(skipped, SkipReason) and "not ready yet" in skipped.skip_message
    else:
        with pytest.raises(RuntimeError, match="does not exist"):
            job.evaluate(SimpleNamespace(instance=SimpleNamespace(get_runs=lambda **_: [])))
    assert world.closed == 1


def test_a_source_that_is_not_configured_is_skipped_by_the_sensor_and_refused_by_a_run(world, job) -> None:
    needs = {"require_gmail": False, "require_agent": True}
    if job.inbox:
        needs[f"require_{job.inbox}"] = True
    if job.name in AUDIO:
        needs["require_assemblyai"] = True
    job.load_settings()
    assert world.required == [needs]
    for name in ({"assemblyai"} if job.name in AUDIO else set()) | ({job.inbox} if job.inbox else {"agent"}):
        kept = getattr(world.settings, name)
        setattr(world.settings, name, None)
        with pytest.raises(RuntimeError, match=f"needs {name}"):
            run(job)
        if job.inbox:
            skipped = sense(job)
            assert isinstance(skipped, SkipReason) and "not configured" in skipped.skip_message
        setattr(world.settings, name, kept)
    assert world.runs == []


def test_limits_come_from_the_jobs_own_environment(world, job, monkeypatch) -> None:
    """The run and the sensor must hold one view of what is due, or a retry never starts."""
    prefix = job.name.upper()
    defaults = {"max_error_attempts": 3, "error_window_days": 14}
    assert job.retries() == defaults | ({} if job.name in AUDIO else {"retry_terminal": False})
    for name, value in (("BATCH_SIZE", "7"), ("MAX_ERROR_ATTEMPTS", "9"), ("ERROR_WINDOW_DAYS", "0")):
        monkeypatch.setenv(f"{prefix}_{name}", value)
    expected = {"max_error_attempts": 9, "error_window_days": 0}
    if job.name not in AUDIO:
        monkeypatch.setenv(f"{prefix}_RETRY_TERMINAL", "TRUE")
        expected["retry_terminal"] = True
    run(job)
    sense(job)
    ((_, arguments, limit),) = world.runs
    ((_, asked),) = world.asked
    assert limit == 7
    assert expected.items() <= arguments.items() and expected.items() <= asked.items()

    monkeypatch.setenv(f"{prefix}_BATCH_SIZE", "0")
    run(job)
    assert world.runs[-1][2] is None, "0 reads the whole backlog"
    monkeypatch.setenv(f"{prefix}_ERROR_WINDOW_DAYS", "-1")
    with pytest.raises(ValueError, match=f"{prefix}_ERROR_WINDOW_DAYS must be non-negative"):
        job.retries()


@pytest.mark.parametrize(("value", "on"), [("1", True), ("yes", True), ("on", True), ("0", False), ("off", False), ("", False)])
def test_retired_blobs_are_read_again_only_when_asked(monkeypatch, value: str, on: bool) -> None:
    monkeypatch.setenv("APPLE_MESSAGES_ATTACHMENT_ENRICHMENT_RETRY_TERMINAL", value)
    assert ATTACHMENT_JOBS["apple_messages_attachment_enrichment"].retries()["retry_terminal"] is on
