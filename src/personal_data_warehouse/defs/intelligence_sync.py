"""Poll Intelligence for bot metadata, turns, messages, container transcripts and Channels."""

from __future__ import annotations

import os
import time

from dagster import (
    DefaultSensorStatus,
    Definitions,
    MaterializeResult,
    MetadataValue,
    RetryPolicy,
    RunRequest,
    SkipReason,
    asset,
    define_asset_job,
    definitions,
    sensor,
)

from personal_data_warehouse.config import load_settings
from personal_data_warehouse.intelligence_sync import (
    IntelligenceSqlClient,
    IntelligenceSyncRunner,
    IntelligenceSyncSummary,
    public_summary,
)
from personal_data_warehouse.schedule_guards import skip_if_job_in_progress
from personal_data_warehouse.sync_locks import exclusive_sync_lock
from personal_data_warehouse.timeline_fast_lane import land_sources_on_timeline
from personal_data_warehouse.warehouse import warehouse_from_settings

# Unique across every *_POSTGRES_LOCK_ID (tests/test_sync_locks.py).
INTELLIGENCE_SYNC_POSTGRES_LOCK_ID = 8_407_112_973
INTELLIGENCE_SENSOR_TICK_SECONDS = 60
INTELLIGENCE_JOB_MAX_RUNTIME_SECONDS = 900


def intelligence_configured() -> bool:
    return bool(
        os.getenv("INTELLIGENCE_BASE_URL")
        and os.getenv("INTELLIGENCE_API_KEY")
        and os.getenv("POSTGRES_DATABASE_URL")
    )


def fast_lane_sources(summary: IntelligenceSyncSummary) -> list[str]:
    """The timeline sources this sync wrote rows for."""
    sources: list[str] = []
    if summary.events_written:
        sources.append("agent_sessions")
    # A topic and a channel label the timeline rows of their messages.
    comms = ("comms_messages", "comms_topics", "comms_channels")
    if summary.messages_written or any(summary.comms_changed.get(name) for name in comms):
        sources.append("intelligence")
    return sources


@asset(
    group_name="intelligence",
    retry_policy=RetryPolicy(max_retries=2, delay=60),
)
def intelligence_sync(context) -> MaterializeResult:
    settings = load_settings(require_gmail=False, require_intelligence=True)
    config = settings.intelligence
    if config is None:
        raise RuntimeError("Intelligence sync is not configured")
    if not config.enabled:
        return MaterializeResult(metadata={"skipped": MetadataValue.text("INTELLIGENCE_ENABLED=0")})

    with exclusive_sync_lock(
        name="intelligence_sync",
        postgres_lock_id=INTELLIGENCE_SYNC_POSTGRES_LOCK_ID,
    ) as acquired:
        if not acquired:
            context.log.warning("Skipping Intelligence sync because another run is already active")
            return MaterializeResult(metadata={"skipped": MetadataValue.text("another run active")})

        warehouse = warehouse_from_settings(settings)
        try:
            client = IntelligenceSqlClient(
                base_url=config.base_url,
                api_key=config.api_key,
                timeout_seconds=config.request_timeout_seconds,
                verify_tls=config.verify_tls,
            )
            summary = IntelligenceSyncRunner(
                warehouse=warehouse,
                client=client,
                account=config.account,
                page_size=config.page_size,
                logger=context.log,
            ).sync()
        finally:
            warehouse.close()

    sources = fast_lane_sources(summary)
    if sources and settings.postgres_database_url:
        land_sources_on_timeline(
            postgres_url=settings.postgres_database_url,
            sources=sources,
            logger=context.log,
        )

    return MaterializeResult(
        metadata={
            "intelligence": MetadataValue.json(public_summary(summary)),
            "bots_written": MetadataValue.int(summary.bots_written),
            "turns_written": MetadataValue.int(summary.turns_written),
            "messages_written": MetadataValue.int(summary.messages_written),
            "events_written": MetadataValue.int(summary.events_written),
        }
    )


intelligence_sync_job = define_asset_job(
    "intelligence_sync_job",
    selection=[intelligence_sync],
    tags={"dagster/max_runtime": str(INTELLIGENCE_JOB_MAX_RUNTIME_SECONDS)},
)


@sensor(
    job=intelligence_sync_job,
    default_status=DefaultSensorStatus.RUNNING,
    minimum_interval_seconds=INTELLIGENCE_SENSOR_TICK_SECONDS,
)
def intelligence_sync_sensor(context):
    active = skip_if_job_in_progress(context, job_name="intelligence_sync_job")
    if isinstance(active, SkipReason):
        return active
    if not intelligence_configured():
        return SkipReason("Intelligence sync is not configured")
    if os.getenv("INTELLIGENCE_ENABLED", "1").strip().lower() in {"0", "false", "no", "off"}:
        return SkipReason("INTELLIGENCE_ENABLED=0")

    interval = max(60, int(os.getenv("INTELLIGENCE_POLL_INTERVAL_SECONDS", "300")))
    now = int(time.time())
    last_launched = int(context.cursor) if (context.cursor and context.cursor.isdigit()) else 0
    if last_launched and (now - last_launched) < interval:
        return SkipReason(f"Next Intelligence poll in {interval - (now - last_launched)}s")
    context.update_cursor(str(now))
    return RunRequest(run_key=f"intelligence-sync-{now}")


@definitions
def defs():
    return Definitions(
        assets=[intelligence_sync],
        jobs=[intelligence_sync_job],
        sensors=[intelligence_sync_sensor],
    )
