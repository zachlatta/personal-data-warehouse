from __future__ import annotations

import os

from dagster import (
    DefaultScheduleStatus,
    Definitions,
    MaterializeResult,
    MetadataValue,
    SkipReason,
    asset,
    define_asset_job,
    definitions,
    schedule,
)

from personal_data_warehouse.config import load_settings
from personal_data_warehouse.google_reconciliation import GoogleReconciliationRunner
from personal_data_warehouse.schedule_guards import skip_if_job_in_progress
from personal_data_warehouse.sync_locks import exclusive_sync_lock
from personal_data_warehouse.warehouse import warehouse_from_settings

#: Its own lock: it must never hold one a Gmail, Calendar or Drive sync waits for.
GOOGLE_RECONCILIATION_POSTGRES_LOCK_ID = 8_407_112_492
GOOGLE_RECONCILIATION_ENABLED_ENV = "GOOGLE_RECONCILIATION_ENABLED"

# Weekly, Sunday 10:23 UTC (05:23 or 06:23 in New York), after the daily heap
# checks of 09:41 and in the quiet hours for search. One call per page of a
# listing, at one a second (mail: one every two): expect an hour or two.
GOOGLE_RECONCILIATION_CRON = "23 10 * * 0"


def google_reconciliation_enabled() -> bool:
    raw = os.getenv(GOOGLE_RECONCILIATION_ENABLED_ENV, "1").strip().lower()
    return raw not in {"0", "false", "no", "off"}


@asset(group_name="warehouse")
def google_reconciliation(context) -> MaterializeResult:
    """Compare Gmail, Calendar and Drive counts and oldest dates with base_*.

    Read-only at Google and in ``base_*``. The run stays green on a gap or an
    incomplete listing: both are rows of ``marts_ops.google_reconciliation``.
    No retry policy: a second pass over everything Google holds is not worth a
    week's freshness, and every finished comparison is already stored.
    """
    if not google_reconciliation_enabled():
        context.log.info("Google reconciliation is off (%s)", GOOGLE_RECONCILIATION_ENABLED_ENV)
        return MaterializeResult(metadata={"skipped": MetadataValue.text("switched off")})
    settings = load_settings(require_gmail=False)
    warehouse = warehouse_from_settings(settings)
    rows = []
    quota_pauses: dict[str, int] = {}
    try:
        with exclusive_sync_lock(
            name="google_reconciliation",
            postgres_lock_id=GOOGLE_RECONCILIATION_POSTGRES_LOCK_ID,
        ) as acquired:
            if not acquired:
                context.log.warning("Skipping the Google reconciliation because another run is already active")
            else:
                warehouse.ensure_pipeline_health_tables()
                runner = GoogleReconciliationRunner(settings=settings, warehouse=warehouse, logger=context.log)
                rows = runner.run()
                quota_pauses = dict(runner.quota_pauses)
    finally:
        warehouse.close()
    return MaterializeResult(
        metadata={
            "compared": MetadataValue.int(sum(1 for row in rows if row.listing_complete)),
            "incomplete": MetadataValue.int(sum(1 for row in rows if not row.listing_complete)),
            "quota_pauses": MetadataValue.json(quota_pauses),
            "pages_read": MetadataValue.int(sum(row.pages_read for row in rows)),
            "missing_in_pdw": MetadataValue.int(sum(row.missing_in_pdw or 0 for row in rows)),
            "missing_at_google": MetadataValue.int(sum(row.missing_at_google or 0 for row in rows)),
        }
    )


google_reconciliation_job = define_asset_job(
    "google_reconciliation_job",
    selection=[google_reconciliation],
    # The runner stops listing after RUN_BUDGET_SECONDS (3 h) and stores why;
    # this is the backstop for a hung call, below the global 4-hour one.
    tags={"dagster/max_runtime": "12600"},
)


@schedule(
    cron_schedule=GOOGLE_RECONCILIATION_CRON,
    job=google_reconciliation_job,
    default_status=DefaultScheduleStatus.RUNNING,
)
def google_reconciliation_weekly(context):
    if not google_reconciliation_enabled():
        return SkipReason(f"switched off by {GOOGLE_RECONCILIATION_ENABLED_ENV}")
    return skip_if_job_in_progress(context, job_name="google_reconciliation_job")


@definitions
def defs() -> Definitions:
    return Definitions(
        assets=[google_reconciliation],
        jobs=[google_reconciliation_job],
        schedules=[google_reconciliation_weekly],
    )
