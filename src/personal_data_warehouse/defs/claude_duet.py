"""Duet pulls directly into the warehouse, under a cross-run advisory lock."""

from dagster import (
    DefaultSensorStatus,
    Definitions,
    MaterializeResult,
    RunRequest,
    SkipReason,
    asset,
    define_asset_job,
    definitions,
    sensor,
)

from personal_data_warehouse.config import load_settings
from personal_data_warehouse.objectstore import build_object_store, google_drive_spec
from personal_data_warehouse.schedule_guards import skip_if_job_in_progress
from personal_data_warehouse.sync_locks import exclusive_sync_lock
from personal_data_warehouse.warehouse import warehouse_from_settings


def claude_duet_object_store(settings):
    """Duet files share the agent sessions folder; their own kind keeps the two apart."""
    return build_object_store(
        google_drive_spec(
            folder_id=settings.agent_sessions.google_drive_folder_id,
            account=settings.agent_sessions.google_drive_account,
            source="claude_duet",
            blob_kind="claude_duet_file",
            metadata_kind="claude_duet_file_metadata",
        ),
        settings=settings,
    )


@asset(group_name="claude_duet")
def claude_duet_sync(context) -> MaterializeResult:
    from personal_data_warehouse.claude_duet import LoginRequired, RateLimited, poll

    with exclusive_sync_lock(name="claude_duet", postgres_lock_id=8_407_112_495) as acquired:
        if not acquired:
            return MaterializeResult(metadata={"skipped": True})
        settings = load_settings(require_gmail=False, require_agent_sessions=True)
        wh = warehouse_from_settings(settings)
        try:
            wh.ensure_agent_sessions_tables()
            try:
                poll(wh, files=lambda: claude_duet_object_store(settings))
            except (LoginRequired, RateLimited) as exc:
                context.log.warning("%s", exc)
                raise
        finally:
            wh.close()
    return MaterializeResult()


claude_duet_job = define_asset_job("claude_duet_job", selection=[claude_duet_sync])


@sensor(job=claude_duet_job, default_status=DefaultSensorStatus.RUNNING, minimum_interval_seconds=300)
def claude_duet_sensor(context):
    from personal_data_warehouse import duet_store
    from personal_data_warehouse.claude_duet import should_wait

    running = skip_if_job_in_progress(context, job_name="claude_duet_job")
    if isinstance(running, SkipReason):
        return running
    wh = warehouse_from_settings(load_settings(require_gmail=False))
    try:
        if wh._relation_exists("claude_duet_credentials") and should_wait(duet_store.login(wh)):
            return SkipReason(duet_store.HINT)
    finally:
        wh.close()
    return RunRequest(tags={"claude_duet_trigger": "keepalive"})


@definitions
def defs() -> Definitions:
    return Definitions(assets=[claude_duet_sync], jobs=[claude_duet_job], sensors=[claude_duet_sensor])
