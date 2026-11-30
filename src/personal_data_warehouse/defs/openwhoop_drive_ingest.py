from __future__ import annotations

from dagster import (
    DefaultSensorStatus,
    Definitions,
    MaterializeResult,
    MetadataValue,
    RunRequest,
    RetryPolicy,
    SkipReason,
    asset,
    define_asset_job,
    definitions,
    sensor,
)

from personal_data_warehouse.openwhoop_drive_ingest import (
    BATCH_KIND,
    BLOB_KIND,
    SOURCE,
    OpenWhoopDriveIngestRunner,
    has_batch_payloads,
    iter_batch_payloads,
)
from personal_data_warehouse.config import load_settings
from personal_data_warehouse.objectstore import build_object_store, google_drive_spec
from personal_data_warehouse.schedule_guards import skip_if_job_in_progress
from personal_data_warehouse.sync_locks import exclusive_sync_lock
from personal_data_warehouse.warehouse import warehouse_from_settings

OPENWHOOP_DRIVE_INGEST_POSTGRES_LOCK_ID = 8_407_113_041
# The phone sends a batch every five minutes; its first run sends the app's
# whole database (~86k samples a day, ~9 batches a day of history). Bound a
# run so a backlog drains over several runs instead of one long one.
OPENWHOOP_MAX_BATCHES_PER_RUN = 50
OPENWHOOP_SENSOR_INTERVAL_SECONDS = 60


def _openwhoop_object_store(settings):
    return build_object_store(
        google_drive_spec(
            folder_id=settings.openwhoop.google_drive_folder_id,
            account=settings.openwhoop.google_drive_account,
            source=SOURCE,
            blob_kind=BLOB_KIND,
            metadata_kind=BATCH_KIND,
        ),
        settings=settings,
    )


def _settings():
    settings = load_settings(require_gmail=False, require_openwhoop=True)
    if settings.openwhoop is None:
        raise RuntimeError("OpenWhoop sync is not configured")
    return settings


@asset(
    group_name="openwhoop",
    retry_policy=RetryPolicy(max_retries=3, delay=60),
)
def openwhoop_drive_ingest(context) -> MaterializeResult:
    settings = _settings()
    warehouse = warehouse_from_settings(settings)
    with exclusive_sync_lock(
        name="openwhoop_drive_ingest",
        postgres_lock_id=OPENWHOOP_DRIVE_INGEST_POSTGRES_LOCK_ID,
    ) as acquired:
        if not acquired:
            context.log.warning(
                "Skipping OpenWhoop Drive ingest because another run is already active"
            )
            summary = None
        else:
            object_store = _openwhoop_object_store(settings)
            summary = OpenWhoopDriveIngestRunner(
                warehouse=warehouse,
                batch_source=lambda: iter_batch_payloads(object_store=object_store),
                object_store=object_store,
                logger=context.log,
                max_batches=OPENWHOOP_MAX_BATCHES_PER_RUN,
            ).sync()
    return MaterializeResult(
        metadata={
            "batches_seen": MetadataValue.int(summary.batches_seen if summary else 0),
            "samples_written": MetadataValue.int(summary.samples_written if summary else 0),
            "cycles_written": MetadataValue.int(summary.cycles_written if summary else 0),
            "activities_written": MetadataValue.int(summary.activities_written if summary else 0),
            "files_promoted": MetadataValue.int(summary.files_promoted if summary else 0),
        }
    )


openwhoop_drive_ingest_job = define_asset_job(
    "openwhoop_drive_ingest_job",
    selection=[openwhoop_drive_ingest],
)


@sensor(
    job=openwhoop_drive_ingest_job,
    default_status=DefaultSensorStatus.RUNNING,
    minimum_interval_seconds=OPENWHOOP_SENSOR_INTERVAL_SECONDS,
)
def openwhoop_drive_inbox_sensor(context):
    active = skip_if_job_in_progress(context, job_name="openwhoop_drive_ingest_job")
    if isinstance(active, SkipReason):
        return active
    settings = _settings()
    if not has_batch_payloads(object_store=_openwhoop_object_store(settings), stage="inbox"):
        return SkipReason("No OpenWhoop inbox batches found in object storage.")
    return RunRequest(tags={"openwhoop_trigger": "drive_inbox"})


@definitions
def defs() -> Definitions:
    return Definitions(
        assets=[openwhoop_drive_ingest],
        jobs=[openwhoop_drive_ingest_job],
        sensors=[openwhoop_drive_inbox_sensor],
    )
