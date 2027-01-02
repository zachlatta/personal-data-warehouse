"""Every source whose client leaves files in a Drive inbox: one asset, job and sensor each.

A row of ``DRIVE_INBOXES`` is a source. Its sensor looks in the inbox, and its
asset promotes what is there into the source's raw tables under a lock. Agent
sessions are apart (``agent_sessions_drive_ingest``): that ingest takes no lock
and shares its inbox with a resident worker.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field, fields
import os
from typing import Any, get_type_hints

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

from personal_data_warehouse import (
    android_call_recordings_drive_ingest as call_recordings,
    android_location_drive_ingest as location,
    android_messages_drive_ingest as android_messages,
    android_notifications_drive_ingest as notifications,
    android_screen_time_drive_ingest as screen_time,
    android_voicemails_drive_ingest as voicemails,
    apple_contacts_drive_ingest as apple_contacts,
    apple_messages_drive_ingest as apple_messages,
    apple_notes_drive_ingest as apple_notes,
    apple_voice_memos_drive_ingest as voice_memos,
    browser_history_drive_ingest as browser_history,
    google_recorder_drive_ingest as google_recorder,
    manual_finance_drive_ingest as manual_finance,
    openwhoop_drive_ingest as openwhoop,
    photos_drive_ingest as photos,
    scans_drive_ingest as scans,
    whatsapp_drive_ingest as whatsapp,
    x_drive_ingest as x,
)
from personal_data_warehouse.config import load_settings
from personal_data_warehouse.objectstore import build_object_store, google_drive_spec
from personal_data_warehouse.paired_audio_inbox import PairedAudioInbox, PairedAudioIngestRunner
from personal_data_warehouse.schedule_guards import skip_if_job_in_progress
from personal_data_warehouse.sync_locks import exclusive_sync_lock
from personal_data_warehouse.timeline_fast_lane import land_sources_on_timeline
from personal_data_warehouse.warehouse import warehouse_from_settings


@dataclass(frozen=True)
class DriveInbox:
    name: str
    label: str
    lock_id: int
    # Holds iter_<payloads>_payloads and has_<payloads>_payloads.
    reader: Any
    runner: type
    blob_kind: str
    metadata_kind: str
    payloads: str = "batch"
    group: str = ""
    # The Settings attribute with the folder and account, when it is not the name.
    config: str = ""
    legacy_sources: tuple[str, ...] = ()
    # Passed to the runner. A max_* bounds a run, so a backlog (a phone offline
    # for a day, a first backfill) drains over several runs, not one long one.
    options: Mapping[str, Any] = field(default_factory=dict)
    # The runner moves files on a pool, each worker with a store of its own.
    parallel: bool = False
    # A run that wrote any of these counts lands the source on the timeline
    # itself, not at the next five-minute timeline_sync.
    lands_when_written: tuple[str, ...] = ()
    lands_as: str = ""
    interval_seconds: int = 60
    job_tags: Mapping[str, str] = field(default_factory=dict)
    skip_when_unconfigured: bool = False

    def load_settings(self):
        config = self.config or self.name
        settings = load_settings(require_gmail=False, **{f"require_{config}": True})
        if getattr(settings, config) is None:
            raise RuntimeError(f"{self.label} sync is not configured")
        return settings

    def object_store(self, settings):
        config = getattr(settings, self.config or self.name)
        # Voice uploads name the account alone; every other source has one for Drive.
        account = config.account if self.config == "voice_memos" else config.google_drive_account
        return build_object_store(
            google_drive_spec(
                folder_id=config.google_drive_folder_id,
                account=account,
                source=self.name,
                blob_kind=self.blob_kind,
                metadata_kind=self.metadata_kind,
                legacy_sources=self.legacy_sources,
            ),
            settings=settings,
        )

    def has_pending(self, settings) -> bool:
        if getattr(settings, self.config or self.name) is None:
            return False
        has_payloads = getattr(self.reader, f"has_{self.payloads}_payloads")
        return has_payloads(object_store=self.object_store(settings), stage="inbox")

    def _workers(self, work: str) -> int:
        return int(os.getenv(f"{self.name.upper()}_DRIVE_INGEST_{work}_WORKERS", "8"))

    def ingest(self, *, settings, logger):
        """Promote the inbox under the source's lock; None when another run holds it.

        The one ingest path: the asset and the resident voice landing worker both call it.
        """
        if getattr(settings, self.config or self.name) is None:
            raise RuntimeError(f"{self.label} sync is not configured")
        warehouse = warehouse_from_settings(settings)
        try:
            with exclusive_sync_lock(name=f"{self.name}_drive_ingest", postgres_lock_id=self.lock_id) as acquired:
                if not acquired:
                    logger.warning(f"Skipping {self.label} Drive ingest because another run is already active")
                    return None
                store = self.object_store(settings)
                stores: dict[str, Any] = {"object_store": store}
                reading: dict[str, Any] = {}
                if self.parallel:
                    factory = {"object_store_factory": lambda: self.object_store(settings)}
                    stores = {**factory, "promotion_workers": self._workers("PROMOTION")}
                    if self.payloads == "metadata":
                        reading = {**factory, "download_workers": self._workers("DOWNLOAD")}
                read = getattr(self.reader, f"iter_{self.payloads}_payloads")
                return self.runner(
                    warehouse=warehouse,
                    logger=logger,
                    **{f"{self.payloads}_source": lambda: read(object_store=store, **reading)},
                    **stores,
                    **self.options,
                ).sync()
        finally:
            warehouse.close()

    def materialize(self, context) -> MaterializeResult:
        settings = self.load_settings()
        summary = self.ingest(settings=settings, logger=context.log)
        counts = {
            count.name: int(getattr(summary, count.name, 0))
            for count in fields(get_type_hints(self.runner.sync)["return"])
        }
        metadata = {name: MetadataValue.int(count) for name, count in counts.items()}
        metadata |= {
            f"{name}_per_run": MetadataValue.int(limit)
            for name, limit in self.options.items()
            if name.startswith("max_")
        }
        if self.lands_when_written:
            landed = {"enabled": False, "rows": 0}
            if any(counts[name] for name in self.lands_when_written):
                landed = land_sources_on_timeline(
                    postgres_url=settings.postgres_database_url or "",
                    sources=[self.lands_as or self.name],
                    logger=context.log,
                )
            metadata["timeline_fast_lane"] = MetadataValue.json(landed)
        return MaterializeResult(metadata=metadata)

    def evaluate(self, context) -> SkipReason | RunRequest:
        active = skip_if_job_in_progress(context, job_name=f"{self.name}_drive_ingest_job")
        if isinstance(active, SkipReason):
            return active
        try:
            settings = self.load_settings()
        except (RuntimeError, ValueError) as error:
            if not self.skip_when_unconfigured:
                raise
            return SkipReason(f"{self.label} is not configured: {error}")
        if not self.has_pending(settings):
            return SkipReason(f"Nothing is waiting in the {self.label} inbox.")
        return RunRequest(tags={f"{self.group or self.name}_trigger": "drive_inbox"})


def _voice(inbox: PairedAudioInbox, lock_id: int) -> DriveInbox:
    """A device that uploads audio with a sidecar, to the folder Voice Memos uses."""
    return DriveInbox(
        inbox.source, inbox.label, lock_id, inbox, PairedAudioIngestRunner,
        inbox.audio_kind, inbox.metadata_kind, "metadata",
        config="voice_memos", options={"inbox": inbox},
        lands_when_written=("rows_written",), lands_as="voice_memos",
    )


DRIVE_INBOXES: dict[str, DriveInbox] = {
    inbox.name: inbox
    for inbox in (
        DriveInbox(
            "android_location", "Android location", 8_407_112_617, location,
            location.AndroidLocationDriveIngestRunner, location.BLOB_KIND, location.BATCH_KIND,
            options={"max_batches": 200},
        ),
        DriveInbox(
            "android_messages", "Android message", 8_407_112_612, android_messages,
            android_messages.AndroidMessagesDriveIngestRunner, android_messages.BLOB_KIND, android_messages.BATCH_KIND,
            options={"max_batches": 200},
        ),
        DriveInbox(
            "android_notifications", "Android notification", 8_407_112_611, notifications,
            notifications.AndroidNotificationsDriveIngestRunner, notifications.BLOB_KIND, notifications.BATCH_KIND,
            options={"max_batches": 200},
        ),
        DriveInbox(
            "android_screen_time", "Android screen time", 8_407_112_614, screen_time,
            screen_time.AndroidScreenTimeDriveIngestRunner, screen_time.BLOB_KIND, screen_time.BATCH_KIND,
            options={"max_batches": 200},
        ),
        DriveInbox(
            "openwhoop", "OpenWhoop", 8_407_113_041, openwhoop,
            openwhoop.OpenWhoopDriveIngestRunner, openwhoop.BLOB_KIND, openwhoop.BATCH_KIND,
            options={"max_batches": 50},
        ),
        DriveInbox(
            "browser_history", "browser history", 8_407_112_503, browser_history,
            browser_history.BrowserHistoryDriveIngestRunner, "browser_history_blob", browser_history.BATCH_KIND,
            options={"max_batches": 40},
        ),
        DriveInbox(
            "x", "X", 8_407_112_517, x, x.XDriveIngestRunner, x.BLOB_KIND, x.BATCH_KIND,
            options={"max_batches": 40},
        ),
        # Someone stands at the scanner waiting for the notification, which the
        # scan's timeline row sends.
        DriveInbox(
            "scans", "scans", 8_407_112_615, scans, scans.ScansDriveIngestRunner, scans.BLOB_KIND, scans.BATCH_KIND,
            options={"max_batches": 200}, lands_when_written=("scans_written",),
            interval_seconds=30, job_tags={"dagster/max_runtime": str(30 * 60)},
        ),
        DriveInbox(
            "apple_contacts", "Apple Contacts", 8_407_112_470, apple_contacts,
            apple_contacts.AppleContactsDriveIngestRunner, "apple_contact_blob", apple_contacts.BATCH_KIND,
        ),
        DriveInbox(
            "apple_messages", "Apple Messages", 8_407_112_440, apple_messages,
            apple_messages.AppleMessagesDriveIngestRunner, apple_messages.ATTACHMENT_KIND, apple_messages.BATCH_KIND,
            parallel=True, lands_when_written=("messages_written", "attachments_written"),
        ),
        DriveInbox(
            "whatsapp", "WhatsApp", 8_407_112_441, whatsapp,
            whatsapp.WhatsAppDriveIngestRunner, whatsapp.MEDIA_KIND, whatsapp.BATCH_KIND,
            parallel=True, lands_when_written=("messages_written",), skip_when_unconfigured=True,
        ),
        DriveInbox(
            "apple_notes", "Apple Notes", 8_407_112_439, apple_notes,
            apple_notes.AppleNotesDriveIngestRunner, apple_notes.HTML_KIND, apple_notes.METADATA_KIND, "metadata",
            parallel=True,
        ),
        DriveInbox(
            "photos", "photo", 7_403_111_850, photos,
            photos.PhotosDriveIngestRunner, photos.FILE_KIND, photos.METADATA_KIND, "metadata",
            options={"max_payloads": photos.PHOTOS_DRIVE_INGEST_MAX_PAYLOADS_PER_RUN},
        ),
        DriveInbox(
            "manual_finance", "manual finance", 7_403_111_852, manual_finance,
            manual_finance.ManualFinanceDriveIngestRunner, manual_finance.FILE_KIND, manual_finance.METADATA_KIND,
            "metadata", group="finance", skip_when_unconfigured=True,
        ),
        DriveInbox(
            "apple_voice_memos", "Voice Memos", 7_403_111_839, voice_memos,
            voice_memos.VoiceMemosDriveIngestRunner, "voice_memo_audio", "voice_memo_metadata", "metadata",
            config="voice_memos", legacy_sources=("voice_memos",),
            lands_when_written=("rows_written",), lands_as="voice_memos",
        ),
        _voice(google_recorder.INBOX, 7_403_111_855),
        _voice(call_recordings.INBOX, 7_403_111_856),
        _voice(voicemails.INBOX, 7_403_111_857),
    )
}


def _definitions(inbox: DriveInbox) -> Definitions:
    @asset(
        name=f"{inbox.name}_drive_ingest",
        group_name=inbox.group or inbox.name,
        retry_policy=RetryPolicy(max_retries=3, delay=60),
    )
    def ingest(context) -> MaterializeResult:
        return inbox.materialize(context)

    job = define_asset_job(f"{inbox.name}_drive_ingest_job", selection=[ingest], tags=inbox.job_tags)

    @sensor(
        name=f"{inbox.name}_drive_inbox_sensor",
        job=job,
        default_status=DefaultSensorStatus.RUNNING,
        minimum_interval_seconds=inbox.interval_seconds,
    )
    def inbox_sensor(context):
        return inbox.evaluate(context)

    return Definitions(assets=[ingest], jobs=[job], sensors=[inbox_sensor])


DRIVE_INBOX_DEFINITIONS = {name: _definitions(inbox) for name, inbox in DRIVE_INBOXES.items()}
# What an asset downstream of an ingest names in its deps.
DRIVE_INGEST_ASSETS = {name: next(iter(built.assets)) for name, built in DRIVE_INBOX_DEFINITIONS.items()}


@definitions
def defs() -> Definitions:
    return Definitions.merge(*DRIVE_INBOX_DEFINITIONS.values())
