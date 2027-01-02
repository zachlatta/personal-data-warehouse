"""Every attachment an agent reads off Drive: one asset, job, schedule and sensor for each source.

A row of ``ATTACHMENT_JOBS`` is a pass over one source's attachments, named by
its task type. The sensor starts a run when a blob is waiting; the hourly
schedule also picks up what an earlier run left.
"""

from __future__ import annotations

from dataclasses import dataclass
import os

from dagster import (
    DefaultScheduleStatus,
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
    schedule,
    sensor,
)

from personal_data_warehouse.agent_resource import AgentResource
from personal_data_warehouse.apple_voice_memos_transcription import assemblyai_client_from_settings
from personal_data_warehouse.audio_attachment_enrichment import (
    APPLE_MESSAGES_AUDIO_SOURCE,
    WHATSAPP_AUDIO_SOURCE,
    AudioAttachmentTranscriptionRunner,
    AudioEnrichmentSource,
    has_audio_enrichment_candidate,
)
from personal_data_warehouse.config import GmailAccount, load_settings
from personal_data_warehouse.defs.drive_inboxes import DRIVE_INBOXES, DRIVE_INGEST_ASSETS
from personal_data_warehouse.defs.gmail_sync import build_attachment_object_store_factory, gmail_mailbox_sync
from personal_data_warehouse.file_attachment_enrichment import (
    APPLE_MESSAGES_SOURCE,
    DEFAULT_ATTACHMENT_ENRICHMENT_ERROR_WINDOW_DAYS,
    DEFAULT_ATTACHMENT_ENRICHMENT_MAX_ERROR_ATTEMPTS,
    GMAIL_SOURCE,
    WHATSAPP_SOURCE,
    FileAttachmentEnrichmentRunner,
    FileEnrichmentSource,
    has_file_enrichment_candidate,
)
from personal_data_warehouse.schedule_guards import skip_if_job_active, skip_if_job_in_progress
from personal_data_warehouse.sync_locks import exclusive_sync_lock
from personal_data_warehouse.warehouse import warehouse_from_settings

COUNTS = ("attachments_seen", "attachments_enriched", "attachments_not_useful", "attachments_failed")


@dataclass(frozen=True)
class AttachmentJob:
    source: FileEnrichmentSource | AudioEnrichmentSource
    label: str
    lock_id: int
    minute: int
    trigger: str
    ensure_tables: str
    # The Drive inbox whose folder holds the files; Gmail keeps its own, by account.
    inbox: str = ""

    @property
    def name(self) -> str:
        return self.source.task_type

    @property
    def audio(self) -> bool:
        return isinstance(self.source, AudioEnrichmentSource)

    def _env(self, setting: str) -> str:
        """A per-job override, e.g. WHATSAPP_MEDIA_ENRICHMENT_BATCH_SIZE."""
        return os.getenv(f"{self.name.upper()}_{setting}", "").strip()

    def _count(self, setting: str, default: int) -> int:
        value = int(self._env(setting) or default)
        if value < 0:
            raise ValueError(f"{self.name.upper()}_{setting} must be non-negative")
        return value

    def batch_size(self) -> int:
        return int(self._env("BATCH_SIZE") or (10 if self.audio else 25))

    def retries(self) -> dict[str, int | bool]:
        """Which failed blobs are due again. The sensor and the run must agree, or one never sees the other's work."""
        limits: dict[str, int | bool] = {
            "max_error_attempts": self._count("MAX_ERROR_ATTEMPTS", DEFAULT_ATTACHMENT_ENRICHMENT_MAX_ERROR_ATTEMPTS),
            "error_window_days": self._count("ERROR_WINDOW_DAYS", DEFAULT_ATTACHMENT_ENRICHMENT_ERROR_WINDOW_DAYS),
        }
        if not self.audio:
            # A terminal classification describes immutable bytes, so an ordinary
            # run never revisits one. Turn this on for one deliberate run after
            # the preparation pipeline learns a new format, then back off.
            limits["retry_terminal"] = self._env("RETRY_TERMINAL").lower() in {"1", "true", "yes", "on"}
        return limits

    def load_settings(self):
        required = [self.inbox] if self.inbox else []
        required += ["assemblyai"] if self.audio else []
        settings = load_settings(require_gmail=False, require_agent=True, **{f"require_{name}": True for name in required})
        for name in [*required, "agent"]:
            if getattr(settings, name) is None:
                raise RuntimeError(f"{self.label} needs {name}, which is not configured")
        return settings

    def object_store_factory(self, *, settings, logger):
        if self.inbox:
            return DRIVE_INBOXES[self.inbox].store_for_any_account(settings)
        by_account = build_attachment_object_store_factory(settings=settings, logger=logger)
        if by_account is None:
            raise RuntimeError(
                "Gmail attachment blob storage is not configured; agent enrichment reads attachment bytes "
                "from the object store (set GMAIL_ATTACHMENT_GOOGLE_DRIVE_FOLDER_ID)"
            )
        return lambda account_email: by_account(GmailAccount(email_address=account_email))

    def runner(self, *, settings, warehouse, logger, agent: AgentResource | None = None):
        arguments = {
            "source": self.source,
            "warehouse": warehouse,
            "agent": agent if agent is not None and agent.is_configured else AgentResource.from_config(settings.agent),
            "object_store_factory": self.object_store_factory(settings=settings, logger=logger),
            "logger": logger,
            "provider": settings.agent.provider,
            "model": settings.agent.model,
            **self.retries(),
        }
        if self.audio:
            return AudioAttachmentTranscriptionRunner(
                transcription_client=assemblyai_client_from_settings(settings), **arguments
            )
        if self.source is GMAIL_SOURCE:
            arguments["text_max_chars"] = settings.gmail_attachment_text_max_chars
        return FileAttachmentEnrichmentRunner(**arguments)

    def materialize(self, context, agent: AgentResource) -> MaterializeResult:
        settings = self.load_settings()
        warehouse = warehouse_from_settings(settings)
        try:
            # The candidate scan reads the source's own tables, which a fresh
            # deployment has not filled yet.
            getattr(warehouse, self.ensure_tables)()
            with exclusive_sync_lock(name=self.name, postgres_lock_id=self.lock_id) as acquired:
                if acquired:
                    runner = self.runner(settings=settings, warehouse=warehouse, logger=context.log, agent=agent)
                    summary = runner.sync(limit=max(self.batch_size(), 0) or None)
                else:
                    context.log.warning(f"Skipping {self.label} because another run is already active")
                    summary = None
        finally:
            warehouse.close()
        return MaterializeResult(metadata={name: MetadataValue.int(getattr(summary, name, 0)) for name in COUNTS})

    def evaluate(self, context) -> SkipReason | RunRequest:
        active = skip_if_job_in_progress(context, job_name=f"{self.name}_job")
        if isinstance(active, SkipReason):
            return active
        try:
            settings = self.load_settings()
        except (RuntimeError, ValueError) as error:
            # Gmail is always set up, so its failure is a fault and fails the tick.
            if not self.inbox:
                raise
            return SkipReason(f"{self.label} is not configured: {error}")
        has_candidate = has_audio_enrichment_candidate if self.audio else has_file_enrichment_candidate
        warehouse = warehouse_from_settings(settings)
        try:
            waiting = has_candidate(
                warehouse,
                source=self.source,
                provider=f"agent_{settings.agent.provider}",
                prompt_version=self.source.prompt_version,
                **self.retries(),
            )
        except Exception as error:
            # The source's first ingest creates these tables, and a sensor never runs DDL.
            if not self.inbox:
                raise
            return SkipReason(f"{self.label} tables are not ready yet: {error}")
        finally:
            warehouse.close()
        if not waiting:
            return SkipReason(f"Nothing is waiting for {self.label}.")
        backlog = "transcription_backlog" if self.audio else "enrichment_backlog"
        return RunRequest(tags={f"{self.trigger}_trigger": backlog})


ATTACHMENT_JOBS = {
    job.name: job
    for job in (
        AttachmentJob(
            GMAIL_SOURCE, "Gmail attachment enrichment", 7_403_111_844, 41, "gmail_attachment", "ensure_tables"
        ),
        AttachmentJob(
            WHATSAPP_SOURCE, "WhatsApp media enrichment", 8_407_112_467, 47, "whatsapp_media",
            "ensure_whatsapp_tables", "whatsapp",
        ),
        AttachmentJob(
            APPLE_MESSAGES_SOURCE, "Apple Messages attachment enrichment", 8_407_112_462, 53,
            "apple_messages_attachment", "ensure_apple_messages_tables", "apple_messages",
        ),
        AttachmentJob(
            WHATSAPP_AUDIO_SOURCE, "WhatsApp audio transcription", 8_407_112_464, 13, "whatsapp_audio",
            "ensure_whatsapp_tables", "whatsapp",
        ),
        AttachmentJob(
            APPLE_MESSAGES_AUDIO_SOURCE, "Apple Messages audio transcription", 8_407_112_463, 59,
            "apple_messages_audio", "ensure_apple_messages_tables", "apple_messages",
        ),
    )
}


def _definitions(row: AttachmentJob) -> Definitions:
    @asset(
        name=row.name,
        group_name=row.inbox or "gmail",
        deps=[DRIVE_INGEST_ASSETS[row.inbox] if row.inbox else gmail_mailbox_sync],
        retry_policy=RetryPolicy(max_retries=1, delay=120),
    )
    def enrichment(context, agent: AgentResource) -> MaterializeResult:
        return row.materialize(context, agent)

    job = define_asset_job(f"{row.name}_job", selection=[enrichment])

    @schedule(
        name=f"{row.name}_hourly",
        cron_schedule=f"{row.minute} * * * *",
        job=job,
        default_status=DefaultScheduleStatus.RUNNING,
    )
    def hourly(context):
        return skip_if_job_active(context, job_name=f"{row.name}_job")

    @sensor(
        name=f"{row.name}_backlog_sensor",
        job=job,
        default_status=DefaultSensorStatus.RUNNING,
        minimum_interval_seconds=120,
    )
    def backlog_sensor(context):
        return row.evaluate(context)

    return Definitions(assets=[enrichment], jobs=[job], schedules=[hourly], sensors=[backlog_sensor])


@definitions
def defs() -> Definitions:
    # The shared "agent" resource is registered once, by apple_voice_memos_enrichment.py:
    # the merged code location rejects a second one.
    return Definitions.merge(*map(_definitions, ATTACHMENT_JOBS.values()))
