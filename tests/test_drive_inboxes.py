"""Every Drive inbox, through the one path that looks in it, promotes it and lands it."""

from __future__ import annotations

from collections import Counter
from contextlib import contextmanager
from dataclasses import fields
import inspect
import logging
from pathlib import Path
import re
from types import SimpleNamespace

from dagster import DagsterInstance, RunRequest, SkipReason, build_asset_context, build_sensor_context
import pytest

from personal_data_warehouse.definitions import defs
from personal_data_warehouse.defs import drive_inboxes as module
from personal_data_warehouse.defs.attachment_enrichments import ATTACHMENT_JOBS
from personal_data_warehouse.defs.drive_inboxes import DRIVE_INBOX_DEFINITIONS, DRIVE_INBOXES, DRIVE_INGEST_ASSETS

URL = "postgresql://example/warehouse"
VOICE = {"apple_voice_memos", "google_recorder", "android_call_recordings", "android_voicemails"}
# What a run writes that must reach the timeline at once, and under which source.
LANDS = {
    "apple_messages": ({"messages_written", "attachments_written"}, "apple_messages"),
    "whatsapp": ({"messages_written"}, "whatsapp"),
    "scans": ({"scans_written"}, "scans"),
    **{name: ({"rows_written"}, "voice_memos") for name in VOICE},
}
LIMITS = {
    "android_location": 200, "android_messages": 200, "android_notifications": 200, "android_screen_time": 200,
    "openwhoop": 50, "browser_history": 40, "x": 40, "scans": 200, "photos": 500,
}


@pytest.fixture(params=sorted(DRIVE_INBOXES))
def inbox(request):
    return DRIVE_INBOXES[request.param]


class FakeStore:
    """An inbox that lists ``objects``, whatever kind is asked for."""

    def __init__(self, objects=()) -> None:
        self.objects, self.asked = list(objects), []

    def find_object(self, *, kind, stage, **_):
        self.asked.append((kind, stage))
        return self.objects[0] if self.objects else None

    def list_objects(self, *, kind, stage, **_):
        self.asked.append((kind, stage))
        return list(self.objects)


@pytest.fixture
def world(monkeypatch, inbox):
    """The inbox's settings, stores, lock and warehouse, all in memory."""
    config = SimpleNamespace(google_drive_folder_id="folder", google_drive_account="drive@example.com", account="me@example.com")
    state = SimpleNamespace(
        settings=SimpleNamespace(postgres_database_url=URL, **{inbox.config or inbox.name: config}),
        store=FakeStore(), specs=[], required=[], locks=[], closed=0, landed=[], acquired=True,
    )

    @contextmanager
    def lock(**kwargs):
        state.locks.append(kwargs)
        yield state.acquired

    def close():
        state.closed += 1

    def land(*, postgres_url, sources, logger):
        state.landed.append((postgres_url, sources))
        return {"enabled": True, "rows": 1}

    monkeypatch.setattr(module, "load_settings", lambda **kwargs: state.required.append(kwargs) or state.settings)
    monkeypatch.setattr(module, "build_object_store", lambda spec, **_: state.specs.append(spec) or state.store)
    monkeypatch.setattr(module, "warehouse_from_settings", lambda _settings: SimpleNamespace(close=close))
    monkeypatch.setattr(module, "exclusive_sync_lock", lock)
    monkeypatch.setattr(module, "land_sources_on_timeline", land)
    return state


def sense(inbox):
    (sensor,) = DRIVE_INBOX_DEFINITIONS[inbox.name].sensors
    with DagsterInstance.ephemeral() as instance:
        return sensor(build_sensor_context(instance=instance))


def materialize(inbox, monkeypatch, **written):
    """Run the asset with a runner that reports ``written``; returns its result and arguments."""
    arguments: dict[str, object] = {}
    signature = inspect.signature(inbox.runner)
    summary_type = inbox.runner.summary

    class Runner:
        summary = summary_type

        def __init__(self, **kwargs) -> None:
            signature.bind(**kwargs)  # the real runner takes exactly these
            arguments.update(kwargs)

        def sync(self):
            return summary_type(**{f.name: written.get(f.name, 0) for f in fields(summary_type)})

    with monkeypatch.context() as patch:
        patch.setitem(inbox.__dict__, "runner", Runner)
        return DRIVE_INGEST_ASSETS[inbox.name](build_asset_context()), arguments


def test_each_inbox_is_registered_under_its_own_names(inbox) -> None:
    repository = defs().get_repository_def()
    assert repository.has_job(f"{inbox.name}_drive_ingest_job")
    sensor = repository.get_sensor_def(f"{inbox.name}_drive_inbox_sensor")
    assert sensor.minimum_interval_seconds == (30 if inbox.name == "scans" else 60)
    assert sensor.default_status.value == "RUNNING"
    asset = DRIVE_INGEST_ASSETS[inbox.name]
    assert asset.key.path == [f"{inbox.name}_drive_ingest"]
    assert asset.op.retry_policy.max_retries == 3


def test_each_voice_source_keeps_its_own_prefix() -> None:
    """The app writes under these (app/internal/server), so a wrong one strands every upload."""
    prefixes = {name: getattr(row.reader, "inbox_prefix", None) for name, row in DRIVE_INBOXES.items()}
    assert {name: prefix for name, prefix in prefixes.items() if prefix} == {
        "android_call_recordings": "android-call-recordings/inbox/",
        "android_voicemails": "android-voicemails/inbox/",
        "google_recorder": "google-recorder/inbox/",
    }


def test_no_two_jobs_share_an_advisory_lock() -> None:
    """Two jobs on one lock id silently skip each other's runs."""
    source = Path(module.__file__).resolve().parents[1]
    constants = re.compile(r"^(?:[A-Z_]+_)?LOCK_ID = ([\d_]+)", re.M)
    locks = [int(number) for path in source.rglob("*.py") for number in constants.findall(path.read_text())]
    assert len(locks) > 50
    locks += [row.lock_id for row in [*DRIVE_INBOXES.values(), *ATTACHMENT_JOBS.values()]]
    assert [lock for lock, uses in Counter(locks).items() if uses > 1] == []


def test_the_sensor_launches_only_when_its_own_inbox_holds_something(world, inbox) -> None:
    assert isinstance(sense(inbox), SkipReason)
    assert world.store.asked == [(inbox.metadata_kind, "inbox")]
    assert world.required == [{"require_gmail": False, f"require_{inbox.config or inbox.name}": True}]

    world.store.objects.append(object())
    result = sense(inbox)
    assert isinstance(result, RunRequest)
    assert result.tags == {f"{'finance' if inbox.name == 'manual_finance' else inbox.name}_trigger": "drive_inbox"}


def test_the_store_is_the_sources_own_folder_account_and_tags(world, inbox) -> None:
    inbox.object_store(world.settings)
    (spec,) = world.specs
    assert (spec.namespace, spec.source) == ("folder", inbox.name)
    assert (spec.blob_kind, spec.metadata_kind) == (inbox.blob_kind, inbox.metadata_kind)
    assert spec.google_drive.account == ("me@example.com" if inbox.name in VOICE else "drive@example.com")
    assert spec.legacy_sources == (("voice_memos",) if inbox.name == "apple_voice_memos" else ())


def test_a_run_reads_the_inbox_under_the_sources_lock_and_closes_the_warehouse(world, inbox, monkeypatch) -> None:
    _, arguments = materialize(inbox, monkeypatch)
    assert world.locks == [{"name": f"{inbox.name}_drive_ingest", "postgres_lock_id": inbox.lock_id}]
    assert world.closed == 1

    (read,) = [value for name, value in arguments.items() if name.endswith("_source")]
    assert list(read()) == []
    assert (inbox.metadata_kind, "inbox") in world.store.asked
    # Without a store the runner would record the files and leave them in the inbox.
    factory = arguments.get("object_store_factory")
    assert (factory() if factory else arguments["object_store"]) is world.store
    limits = [value for name, value in arguments.items() if name.startswith("max_")]
    assert limits == ([LIMITS[inbox.name]] if inbox.name in LIMITS else [])


def test_parallel_promotion_takes_its_worker_count_from_the_environment(world, inbox, monkeypatch) -> None:
    monkeypatch.setenv(f"{inbox.name.upper()}_DRIVE_INGEST_PROMOTION_WORKERS", "3")
    _, arguments = materialize(inbox, monkeypatch)
    parallel = inbox.name in {"apple_messages", "apple_notes", "whatsapp"}
    assert arguments.get("promotion_workers") == (3 if parallel else None)


def test_a_run_reports_every_count_and_lands_only_what_it_wrote(world, inbox, monkeypatch) -> None:
    counts = [f.name for f in fields(inbox.runner.summary)]
    triggers, source = LANDS.get(inbox.name, (set(), ""))

    result, _ = materialize(inbox, monkeypatch)
    assert world.landed == []
    for name in counts:
        world.landed.clear()
        result, _ = materialize(inbox, monkeypatch, **{name: 7})
        assert result.metadata[name].value == 7
        assert world.landed == ([(URL, [source])] if name in triggers else [])
    assert ("timeline_fast_lane" in result.metadata) == bool(triggers)


def test_a_run_that_finds_the_lock_held_does_nothing(world, inbox, monkeypatch) -> None:
    world.acquired = False
    result, arguments = materialize(inbox, monkeypatch, rows_written=5)
    assert arguments == {} and world.landed == [] and world.closed == 1
    assert {metadata.value for name, metadata in result.metadata.items() if name.endswith(("_written", "_seen"))} == {0}


def test_an_unconfigured_source_fails_unless_it_is_optional(world, inbox) -> None:
    setattr(world.settings, inbox.config or inbox.name, None)
    assert inbox.has_pending(world.settings) is False
    with pytest.raises(RuntimeError, match="not configured"):
        inbox.ingest(settings=world.settings, logger=logging.getLogger(__name__))
    if inbox.name in {"manual_finance", "whatsapp"}:
        assert isinstance(sense(inbox), SkipReason)
    else:
        with pytest.raises(RuntimeError, match="not configured"):
            sense(inbox)
