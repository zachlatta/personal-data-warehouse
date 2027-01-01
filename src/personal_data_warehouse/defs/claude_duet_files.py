"""Vision and text extraction for Claude Duet files. Both read ``marts_files.attachments``."""

from __future__ import annotations

from dagster import (
    DefaultScheduleStatus,
    Definitions,
    MaterializeResult,
    RetryPolicy,
    asset,
    define_asset_job,
    definitions,
    schedule,
)

from personal_data_warehouse.agent_resource import AgentResource
from personal_data_warehouse.attachment_text_extraction import (
    CLAUDE_DUET_TEXT_SOURCE,
    DEFAULT_TEXT_EXTRACTION_BATCH_SIZE,
    AttachmentTextExtractionRunner,
)
from personal_data_warehouse.config import load_settings
from personal_data_warehouse.defs.claude_duet import claude_duet_sync
from personal_data_warehouse.file_attachment_enrichment import (
    CLAUDE_DUET_SOURCE,
    DEFAULT_ATTACHMENT_ENRICHMENT_ERROR_WINDOW_DAYS,
    DEFAULT_ATTACHMENT_ENRICHMENT_MAX_ERROR_ATTEMPTS,
    FileAttachmentEnrichmentRunner,
)
from personal_data_warehouse.objectstore import build_object_store, google_drive_spec
from personal_data_warehouse.schedule_guards import skip_if_job_active
from personal_data_warehouse.sync_locks import exclusive_sync_lock
from personal_data_warehouse.warehouse import warehouse_from_settings

ENRICHMENT_LOCK_ID = 8_407_112_518
TEXT_LOCK_ID = 8_407_112_519
ENRICHMENT_BATCH_SIZE = 25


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


def _object_store_factory(settings):
    store = claude_duet_object_store(settings)
    return lambda _account: store


@asset(group_name="claude_duet", deps=[claude_duet_sync], retry_policy=RetryPolicy(max_retries=1, delay=120))
def claude_duet_file_enrichment(context, agent: AgentResource) -> MaterializeResult:
    settings = load_settings(require_gmail=False, require_agent_sessions=True, require_agent=True)
    with exclusive_sync_lock(name="claude_duet_file_enrichment", postgres_lock_id=ENRICHMENT_LOCK_ID) as acquired:
        if not acquired:
            return MaterializeResult(metadata={"skipped": True})
        warehouse = warehouse_from_settings(settings)
        try:
            warehouse.ensure_agent_sessions_tables()
            summary = FileAttachmentEnrichmentRunner(
                source=CLAUDE_DUET_SOURCE,
                warehouse=warehouse,
                agent=agent if agent.is_configured else AgentResource.from_config(settings.agent),
                object_store_factory=_object_store_factory(settings),
                logger=context.log,
                provider=settings.agent.provider,
                model=settings.agent.model,
                max_error_attempts=DEFAULT_ATTACHMENT_ENRICHMENT_MAX_ERROR_ATTEMPTS,
                error_window_days=DEFAULT_ATTACHMENT_ENRICHMENT_ERROR_WINDOW_DAYS,
            ).sync(limit=ENRICHMENT_BATCH_SIZE)
        finally:
            warehouse.close()
    return MaterializeResult(
        metadata={"enriched": summary.attachments_enriched, "failed": summary.attachments_failed}
    )


@asset(group_name="claude_duet", deps=[claude_duet_sync], retry_policy=RetryPolicy(max_retries=1, delay=120))
def claude_duet_file_text(context) -> MaterializeResult:
    settings = load_settings(require_gmail=False, require_agent_sessions=True)
    with exclusive_sync_lock(name="claude_duet_file_text", postgres_lock_id=TEXT_LOCK_ID) as acquired:
        if not acquired:
            return MaterializeResult(metadata={"skipped": True})
        warehouse = warehouse_from_settings(settings)
        try:
            warehouse.ensure_agent_sessions_tables()
            summary = AttachmentTextExtractionRunner(
                source=CLAUDE_DUET_TEXT_SOURCE,
                warehouse=warehouse,
                object_store_factory=_object_store_factory(settings),
                logger=context.log,
            ).sync(limit=DEFAULT_TEXT_EXTRACTION_BATCH_SIZE)
        finally:
            warehouse.close()
    return MaterializeResult(metadata={"extracted": summary.extracted, "failed": summary.failed})


claude_duet_file_enrichment_job = define_asset_job(
    "claude_duet_file_enrichment_job", selection=[claude_duet_file_enrichment]
)
claude_duet_file_text_job = define_asset_job("claude_duet_file_text_job", selection=[claude_duet_file_text])


@schedule(
    cron_schedule="13 * * * *",
    job=claude_duet_file_enrichment_job,
    default_status=DefaultScheduleStatus.RUNNING,
)
def claude_duet_file_enrichment_hourly(context):
    return skip_if_job_active(context, job_name="claude_duet_file_enrichment_job")


@schedule(
    cron_schedule="43 * * * *", job=claude_duet_file_text_job, default_status=DefaultScheduleStatus.RUNNING
)
def claude_duet_file_text_hourly(context):
    return skip_if_job_active(context, job_name="claude_duet_file_text_job")


@definitions
def defs() -> Definitions:
    return Definitions(
        assets=[claude_duet_file_enrichment, claude_duet_file_text],
        jobs=[claude_duet_file_enrichment_job, claude_duet_file_text_job],
        schedules=[claude_duet_file_enrichment_hourly, claude_duet_file_text_hourly],
    )
