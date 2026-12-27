"""Dagster wiring for photo vision enrichment (mirrors the WhatsApp pipeline)."""

from __future__ import annotations

from dagster import AssetKey, DagsterInstance, RunRequest, SkipReason, build_sensor_context

from personal_data_warehouse.defs import photo_enrichment as photo_enrichment_defs
from personal_data_warehouse.defs.photo_enrichment import (
    DEFAULT_PHOTO_ENRICHMENT_BATCH_SIZE,
    photo_enrichment,
    photo_enrichment_batch_size,
    photo_enrichment_hourly,
    photo_enrichment_job,
    photo_enrichment_max_error_attempts,
)
from personal_data_warehouse.file_attachment_enrichment import PHOTOS_SOURCE


def test_photo_enrichment_job_selects_asset() -> None:
    assert photo_enrichment_job.name == "photo_enrichment_job"


def test_photo_enrichment_depends_on_identity() -> None:
    assert photo_enrichment.asset_deps[AssetKey("photo_enrichment")] == {
        AssetKey("photo_identity"),
    }


def test_photo_enrichment_schedule_runs_hourly() -> None:
    assert photo_enrichment_hourly.cron_schedule == "23 * * * *"
    assert photo_enrichment_hourly.default_status.value == "RUNNING"


def test_photo_enrichment_backlog_sensor_runs_every_two_minutes() -> None:
    sensor = photo_enrichment_defs.photo_enrichment_backlog_sensor
    assert sensor.minimum_interval_seconds == 120
    assert sensor.default_status.value == "RUNNING"


def test_photo_enrichment_source_targets_canonical_renditions() -> None:
    # One enrichment per LOGICAL photo: the source scans the marts view whose
    # rows are the identity layer's per-asset thumbnails, with its own
    # task_type + prompt_version and a photo-tuned instructions block.
    assert PHOTOS_SOURCE.table == "photo_canonical_renditions"
    assert PHOTOS_SOURCE.task_type == "photo_enrichment"
    assert PHOTOS_SOURCE.prompt_version == "photo-agent-v3"
    assert PHOTOS_SOURCE.order_column == "capture_ts"
    assert not PHOTOS_SOURCE.pdf_requires_prior_extraction
    assert "personal photo" in PHOTOS_SOURCE.vision_instructions
    assert "capture_context" in PHOTOS_SOURCE.vision_instructions
    assert "`pdw`" in PHOTOS_SOURCE.vision_instructions
    assert PHOTOS_SOURCE.extra_columns == ("photo_id", "original_content_sha256")


def test_photo_enrichment_runner_wires_capture_context(monkeypatch) -> None:
    # The runner must receive the photo context builder so captions can say
    # "taken at <calendar event>"; context failures degrade, never block.
    import personal_data_warehouse.defs.photo_enrichment as defs_module
    from personal_data_warehouse.photo_context import photo_enrichment_context

    captured = {}

    class FakeRunner:
        def __init__(self, **kwargs):
            captured.update(kwargs)

    monkeypatch.setattr(defs_module, "FileAttachmentEnrichmentRunner", FakeRunner)
    monkeypatch.setattr(
        defs_module, "photo_object_store_factory", lambda *, settings: (lambda _account: object())
    )

    class FakeAgent:
        is_configured = True

    defs_module.photo_enrichment_runner(
        settings=FakeSettings(), warehouse=object(), logger=object(), agent=FakeAgent()
    )
    assert captured["context_builder"] is photo_enrichment_context
    assert captured["source"] is PHOTOS_SOURCE


def test_attachment_vision_prompt_embeds_capture_context() -> None:
    import json

    from personal_data_warehouse.file_attachment_enrichment import attachment_vision_prompt

    payload = json.loads(
        attachment_vision_prompt(
            image_name="attachment.jpg",
            candidate={"filename": "IMG_0001.HEIC", "mime_type": "image/heic"},
            source_label="personal photo",
            context={"captured_at_local": "2026-06-01T14:30:00-07:00", "gps": {"latitude": 1.0, "longitude": 2.0}},
        )
    )
    assert payload["capture_context"]["captured_at_local"] == "2026-06-01T14:30:00-07:00"
    # And without context the key is absent entirely (other sources unchanged).
    bare = json.loads(
        attachment_vision_prompt(
            image_name="attachment.jpg",
            candidate={"filename": "x.png", "mime_type": "image/png"},
        )
    )
    assert "capture_context" not in bare


def test_photo_enrichment_batch_size_defaults(monkeypatch) -> None:
    monkeypatch.delenv("PHOTO_ENRICHMENT_BATCH_SIZE", raising=False)
    assert photo_enrichment_batch_size() == DEFAULT_PHOTO_ENRICHMENT_BATCH_SIZE

    monkeypatch.setenv("PHOTO_ENRICHMENT_BATCH_SIZE", "7")
    assert photo_enrichment_batch_size() == 7


def test_photo_enrichment_max_error_attempts_env(monkeypatch) -> None:
    monkeypatch.delenv("PHOTO_ENRICHMENT_MAX_ERROR_ATTEMPTS", raising=False)
    assert photo_enrichment_max_error_attempts() == 3

    monkeypatch.setenv("PHOTO_ENRICHMENT_MAX_ERROR_ATTEMPTS", "9")
    assert photo_enrichment_max_error_attempts() == 9


def test_photo_agent_config_override(monkeypatch) -> None:
    import dataclasses

    from personal_data_warehouse.config import AgentConfig
    from personal_data_warehouse.defs.photo_enrichment import photo_agent_config

    base = AgentConfig(provider="codex", model="gpt-5.6-sol", docker_image="img")
    monkeypatch.delenv("PHOTO_ENRICHMENT_MODEL", raising=False)
    monkeypatch.delenv("PHOTO_ENRICHMENT_REASONING_EFFORT", raising=False)
    # Unset: the exact fleet config object comes back (shared resource reused).
    assert photo_agent_config(base) is base

    monkeypatch.setenv("PHOTO_ENRICHMENT_MODEL", "gpt-5.6-luna")
    monkeypatch.setenv("PHOTO_ENRICHMENT_REASONING_EFFORT", "xhigh")
    overridden = photo_agent_config(base)
    assert overridden.model == "gpt-5.6-luna"
    assert overridden.reasoning_effort == "xhigh"
    # Everything else inherits the fleet config.
    assert dataclasses.replace(overridden, model=base.model, reasoning_effort=base.reasoning_effort) == base


def test_photo_enrichment_runner_applies_model_override(monkeypatch) -> None:
    import personal_data_warehouse.defs.photo_enrichment as defs_module
    from personal_data_warehouse.config import AgentConfig

    captured = {}

    class FakeRunner:
        def __init__(self, **kwargs):
            captured.update(kwargs)

    monkeypatch.setattr(defs_module, "FileAttachmentEnrichmentRunner", FakeRunner)
    monkeypatch.setattr(
        defs_module, "photo_object_store_factory", lambda *, settings: (lambda _account: object())
    )
    monkeypatch.setenv("PHOTO_ENRICHMENT_MODEL", "gpt-5.6-luna")
    monkeypatch.setenv("PHOTO_ENRICHMENT_REASONING_EFFORT", "xhigh")

    class Settings:
        agent = AgentConfig(provider="codex", model="gpt-5.6-sol", docker_image="img")

    class SharedFleetAgent:
        is_configured = True
        model = "gpt-5.6-sol"

    defs_module.photo_enrichment_runner(
        settings=Settings(), warehouse=object(), logger=object(), agent=SharedFleetAgent()
    )
    # The shared fleet resource (sol) must NOT be reused when the override is
    # set, and the recorded ai_model must be the override.
    assert captured["model"] == "gpt-5.6-luna"
    assert captured["agent"].model == "gpt-5.6-luna"
    assert captured["agent"].reasoning_effort == "xhigh"


def test_photo_enrichment_backlog_sensor_skips_when_backlog_is_empty(monkeypatch) -> None:
    calls = []
    warehouse = FakeWarehouse()
    monkeypatch.setattr(photo_enrichment_defs, "load_settings", lambda **_kwargs: FakeSettings())
    monkeypatch.setattr(photo_enrichment_defs, "warehouse_from_settings", lambda _settings: warehouse)
    monkeypatch.setattr(
        photo_enrichment_defs,
        "has_file_enrichment_candidate",
        lambda *args, **kwargs: calls.append((args, kwargs)) or False,
    )

    with DagsterInstance.ephemeral() as instance:
        result = photo_enrichment_defs.photo_enrichment_backlog_sensor(
            build_sensor_context(instance=instance)
        )

    assert isinstance(result, SkipReason)
    assert "No photos" in result.skip_message
    assert calls[0][1]["source"] is PHOTOS_SOURCE
    assert calls[0][1]["prompt_version"] == PHOTOS_SOURCE.prompt_version
    assert warehouse.closed


def test_photo_enrichment_backlog_sensor_launches_when_backlog_exists(monkeypatch) -> None:
    warehouse = FakeWarehouse()
    monkeypatch.setattr(photo_enrichment_defs, "load_settings", lambda **_kwargs: FakeSettings())
    monkeypatch.setattr(photo_enrichment_defs, "warehouse_from_settings", lambda _settings: warehouse)
    monkeypatch.setattr(photo_enrichment_defs, "has_file_enrichment_candidate", lambda *a, **k: True)

    with DagsterInstance.ephemeral() as instance:
        result = photo_enrichment_defs.photo_enrichment_backlog_sensor(
            build_sensor_context(instance=instance)
        )

    assert isinstance(result, RunRequest)
    assert result.tags == {"photos_trigger": "enrichment_backlog"}
    assert warehouse.closed


def test_photo_enrichment_backlog_sensor_skips_when_tables_missing(monkeypatch) -> None:
    warehouse = FakeWarehouse()
    monkeypatch.setattr(photo_enrichment_defs, "load_settings", lambda **_kwargs: FakeSettings())
    monkeypatch.setattr(photo_enrichment_defs, "warehouse_from_settings", lambda _settings: warehouse)

    def boom(*_args, **_kwargs):
        raise RuntimeError('relation "photo_canonical_renditions" does not exist')

    monkeypatch.setattr(photo_enrichment_defs, "has_file_enrichment_candidate", boom)

    with DagsterInstance.ephemeral() as instance:
        result = photo_enrichment_defs.photo_enrichment_backlog_sensor(
            build_sensor_context(instance=instance)
        )

    assert isinstance(result, SkipReason)
    assert "not ready yet" in result.skip_message
    assert warehouse.closed


def test_photo_enrichment_registered_in_repository() -> None:
    from personal_data_warehouse.definitions import defs

    repository = defs().get_repository_def()
    assert "photo_enrichment_backlog_sensor" in {sensor.name for sensor in repository.sensor_defs}
    assert "photo_enrichment_hourly" in {schedule.name for schedule in repository.schedule_defs}
    assert repository.has_job("photo_enrichment_job")


class FakeSettings:
    photos = object()
    agent = type("FakeAgentConfig", (), {"provider": "codex", "model": "gpt-5.6"})()


class FakeWarehouse:
    def __init__(self) -> None:
        self.closed = False

    def close(self) -> None:
        self.closed = True
