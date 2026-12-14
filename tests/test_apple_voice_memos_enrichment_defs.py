from __future__ import annotations

from datetime import UTC, datetime

from dagster import AssetKey, DagsterInstance, Definitions, RunRequest, SkipReason, build_sensor_context

from personal_data_warehouse.defs.calendar_sync import calendar_event_sync
from personal_data_warehouse.defs import apple_voice_memos_enrichment as apple_voice_memos_enrichment_defs
from personal_data_warehouse.defs.apple_voice_memos_drive_ingest import apple_voice_memos_drive_ingest
from personal_data_warehouse.defs.apple_voice_memos_enrichment import (
    DEFAULT_VOICE_MEMOS_ENRICHMENT_BATCH_SIZE,
    UNCONFIGURED_AGENT_RESOURCE,
    apple_voice_memos_enrichment,
    apple_voice_memos_enrichment_force_prompt_version,
    apple_voice_memos_enrichment_force_prompt_version_since,
    apple_voice_memos_enrichment_job,
    apple_voice_memos_enrichment_hourly,
    apple_voice_memos_enrichment_max_error_attempts,
    apple_voice_memos_enrichment_prompt_version,
    apple_voice_memos_enrichment_provider,
    defs,
)
from personal_data_warehouse.defs.apple_voice_memos_transcription import apple_voice_memos_transcription
from personal_data_warehouse.apple_voice_memos_enrichment import AGENT_ENRICHMENT_PROMPT_VERSION
from personal_data_warehouse.config import AgentConfig


def test_apple_voice_memos_enrichment_job_selects_asset() -> None:
    assert apple_voice_memos_enrichment_job.name == "apple_voice_memos_enrichment_job"


def test_apple_voice_memos_enrichment_drains_all_history_in_bounded_batches() -> None:
    assert DEFAULT_VOICE_MEMOS_ENRICHMENT_BATCH_SIZE == 10
    assert not hasattr(apple_voice_memos_enrichment_defs, "apple_voice_memos_enrichment_recorded_after")


def test_apple_voice_memos_enrichment_uses_agent_provider_and_prompt() -> None:
    settings = FakeSettings()

    assert apple_voice_memos_enrichment_provider(settings) == "agent_codex"
    assert apple_voice_memos_enrichment_prompt_version() == AGENT_ENRICHMENT_PROMPT_VERSION


def test_apple_voice_memos_enrichment_force_prompt_version_env(monkeypatch) -> None:
    monkeypatch.setenv("VOICE_MEMOS_ENRICHMENT_FORCE_PROMPT_VERSION", "true")

    assert apple_voice_memos_enrichment_force_prompt_version() is True


def test_apple_voice_memos_enrichment_force_prompt_version_since_env(monkeypatch) -> None:
    monkeypatch.delenv("VOICE_MEMOS_ENRICHMENT_FORCE_PROMPT_VERSION_SINCE", raising=False)
    assert apple_voice_memos_enrichment_force_prompt_version_since() is None

    monkeypatch.setenv("VOICE_MEMOS_ENRICHMENT_FORCE_PROMPT_VERSION_SINCE", "2026-09-14")
    assert apple_voice_memos_enrichment_force_prompt_version_since() == datetime(2026, 9, 14, tzinfo=UTC)

    monkeypatch.setenv("VOICE_MEMOS_ENRICHMENT_FORCE_PROMPT_VERSION_SINCE", "2026-09-14T00:00:00-04:00")
    assert apple_voice_memos_enrichment_force_prompt_version_since() == datetime(2026, 9, 14, 4, tzinfo=UTC)


def test_apple_voice_memos_enrichment_max_error_attempts_env(monkeypatch) -> None:
    monkeypatch.delenv("VOICE_MEMOS_ENRICHMENT_MAX_ERROR_ATTEMPTS", raising=False)
    assert apple_voice_memos_enrichment_max_error_attempts() == 5

    monkeypatch.setenv("VOICE_MEMOS_ENRICHMENT_MAX_ERROR_ATTEMPTS", "9")
    assert apple_voice_memos_enrichment_max_error_attempts() == 9


def test_apple_voice_memos_enrichment_client_uses_configured_agent_over_unconfigured_resource() -> None:
    client = apple_voice_memos_enrichment_defs.apple_voice_memos_enrichment_client(
        settings=FakeSettings(),
        warehouse=object(),
        logger=None,
        agent=UNCONFIGURED_AGENT_RESOURCE,
    )

    assert client._agent.docker_image == "pdw-agent:latest"


def test_apple_voice_memos_enrichment_runs_on_astra_not_the_fleet_default(monkeypatch) -> None:
    monkeypatch.delenv("VOICE_MEMOS_ENRICHMENT_MODEL", raising=False)
    monkeypatch.delenv("VOICE_MEMOS_ENRICHMENT_REASONING_EFFORT", raising=False)

    client = apple_voice_memos_enrichment_defs.apple_voice_memos_enrichment_client(
        settings=FakeSettings(),
        warehouse=object(),
        logger=None,
        agent=UNCONFIGURED_AGENT_RESOURCE,
    )

    assert apple_voice_memos_enrichment_defs.DEFAULT_VOICE_MEMOS_ENRICHMENT_MODEL == "gpt-6.3-astra"
    assert client.model == "gpt-6.3-astra"
    assert client._agent.model == "gpt-6.3-astra"
    assert client._agent.reasoning_effort == "medium"


def test_apple_voice_memos_enrichment_does_not_reuse_the_fleet_resource_when_the_model_differs(monkeypatch) -> None:
    monkeypatch.delenv("VOICE_MEMOS_ENRICHMENT_MODEL", raising=False)
    fleet = apple_voice_memos_enrichment_defs.AgentResource.from_config(FakeSettings().agent)

    client = apple_voice_memos_enrichment_defs.apple_voice_memos_enrichment_client(
        settings=FakeSettings(),
        warehouse=object(),
        logger=None,
        agent=fleet,
    )

    assert fleet.model == "gpt-agent"
    assert client._agent.model == "gpt-6.3-astra"


def test_apple_voice_memos_enrichment_model_and_effort_env_override(monkeypatch) -> None:
    monkeypatch.setenv("VOICE_MEMOS_ENRICHMENT_MODEL", "gpt-5.6-terra")
    monkeypatch.setenv("VOICE_MEMOS_ENRICHMENT_REASONING_EFFORT", "high")

    client = apple_voice_memos_enrichment_defs.apple_voice_memos_enrichment_client(
        settings=FakeSettings(),
        warehouse=object(),
        logger=None,
        agent=UNCONFIGURED_AGENT_RESOURCE,
    )

    assert client.model == "gpt-5.6-terra"
    assert client._agent.model == "gpt-5.6-terra"
    assert client._agent.reasoning_effort == "high"


def test_apple_voice_memos_defs_provides_default_agent_resource() -> None:
    repository = defs().get_repository_def()

    assert "agent" in repository.get_top_level_resources()


def test_apple_voice_memos_enrichment_depends_on_transcription_and_calendar() -> None:
    assert apple_voice_memos_enrichment.asset_deps[AssetKey("apple_voice_memos_enrichment")] == {
        AssetKey("calendar_event_sync"),
        AssetKey("apple_voice_memos_transcription"),
    }


def test_apple_voice_memos_enrichment_job_selects_full_upstream_lineage() -> None:
    repository = Definitions(
        assets=[
            calendar_event_sync,
            apple_voice_memos_drive_ingest,
            apple_voice_memos_transcription,
            apple_voice_memos_enrichment,
        ],
        resources={"agent": UNCONFIGURED_AGENT_RESOURCE},
    ).get_repository_def()

    assert apple_voice_memos_enrichment_job.selection.resolve(repository.asset_graph) == {
        AssetKey("calendar_event_sync"),
        AssetKey("apple_voice_memos_drive_ingest"),
        AssetKey("apple_voice_memos_transcription"),
        AssetKey("apple_voice_memos_enrichment"),
    }


def test_apple_voice_memos_enrichment_schedule_runs_hourly() -> None:
    assert apple_voice_memos_enrichment_hourly.cron_schedule == "17 * * * *"
    assert apple_voice_memos_enrichment_hourly.default_status.value == "RUNNING"


def test_apple_voice_memos_enrichment_backlog_sensor_runs_every_minute() -> None:
    sensor = apple_voice_memos_enrichment_defs.apple_voice_memos_enrichment_backlog_sensor

    assert sensor.minimum_interval_seconds == 60
    assert sensor.default_status.value == "RUNNING"


def test_apple_voice_memos_enrichment_backlog_sensor_skips_when_backlog_is_empty(monkeypatch) -> None:
    calls = []
    settings_calls = []
    warehouse = FakeWarehouse()
    monkeypatch.setattr(
        apple_voice_memos_enrichment_defs,
        "load_settings",
        lambda **kwargs: settings_calls.append(kwargs) or FakeSettings(),
    )
    monkeypatch.setattr(apple_voice_memos_enrichment_defs, "warehouse_from_settings", lambda _settings: warehouse)
    monkeypatch.setattr(
        apple_voice_memos_enrichment_defs,
        "load_enrichment_candidates",
        lambda *args, **kwargs: calls.append((args, kwargs)) or [],
    )

    with DagsterInstance.ephemeral() as instance:
        result = apple_voice_memos_enrichment_defs.apple_voice_memos_enrichment_backlog_sensor(
            build_sensor_context(instance=instance)
        )

    assert isinstance(result, SkipReason)
    assert "No unenriched Voice Memos" in result.skip_message
    assert settings_calls[0]["require_agent"] is True
    assert calls[0][1]["limit"] == 1
    assert "model" not in calls[0][1]
    assert "recorded_after" not in calls[0][1]
    assert calls[0][1]["force_prompt_version"] is False
    assert calls[0][1]["force_prompt_version_since"] is None
    assert calls[0][1]["max_error_attempts"] == 5
    assert warehouse.closed


def test_apple_voice_memos_enrichment_backlog_sensor_launches_when_backlog_exists(monkeypatch) -> None:
    warehouse = FakeWarehouse()
    monkeypatch.setattr(
        apple_voice_memos_enrichment_defs,
        "load_settings",
        lambda **_kwargs: FakeSettings(),
    )
    monkeypatch.setattr(apple_voice_memos_enrichment_defs, "warehouse_from_settings", lambda _settings: warehouse)
    monkeypatch.setattr(
        apple_voice_memos_enrichment_defs,
        "load_enrichment_candidates",
        lambda *args, **kwargs: [{"recording_id": "memo-1"}],
    )

    with DagsterInstance.ephemeral() as instance:
        result = apple_voice_memos_enrichment_defs.apple_voice_memos_enrichment_backlog_sensor(
            build_sensor_context(instance=instance)
        )

    assert isinstance(result, RunRequest)
    assert result.tags == {"apple_voice_memos_trigger": "enrichment_backlog"}
    assert warehouse.closed


class FakeSettings:
    postgres_database_url = "postgresql://example"
    agent = AgentConfig(
        provider="codex",
        model="gpt-agent",
        reasoning_effort="medium",
        docker_image="pdw-agent:latest",
        auth_volume="auth-vol",
        runs_volume="runs-vol",
        runs_dir="/tmp/runs",
        docker_network="bridge",
        docker_memory="4g",
        docker_cpus="2",
        docker_pids_limit=512,
        timeout_seconds=1800,
        tool_proxy_bind_host="127.0.0.1",
        tool_proxy_public_host="127.0.0.1",
    )


class FakeWarehouse:
    def __init__(self) -> None:
        self.closed = False

    def close(self) -> None:
        self.closed = True
