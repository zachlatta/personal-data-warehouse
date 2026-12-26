from __future__ import annotations

from collections import Counter
from collections.abc import Callable, Sequence
from dataclasses import asdict, dataclass, field, fields
from datetime import UTC, datetime, timedelta
from itertools import groupby
import json
import logging
import os
import socket
import time
from typing import TypeVar

from dagster import (
    DefaultSensorStatus,
    Definitions,
    RunRequest,
    SkipReason,
    definitions,
    job,
    op,
    sensor,
)
import psycopg2

from personal_data_warehouse.upstream_mutation_schedule import precondition_failure
from personal_data_warehouse.resideo_mutations import (
    RESIDEO_PROVIDER,
    RESIDEO_SET_THERMOSTAT_OPERATION,
    ResideoMutationExecutor,
    resideo_mutation_executor,
)
from personal_data_warehouse.calendar_mutations import (
    CALENDAR_CREATE_EVENT_OPERATION,
    CALENDAR_DELETE_EVENT_OPERATION,
    CALENDAR_PROVIDER,
    CALENDAR_UPDATE_EVENT_OPERATION,
    CalendarMutationExecutor,
)
from personal_data_warehouse.config import load_settings
from personal_data_warehouse.google_drive_mutations import (
    GOOGLE_DRIVE_OPERATIONS,
    GOOGLE_DRIVE_PROVIDER,
    GoogleDriveMutationExecutor,
)
from personal_data_warehouse.contact_mutations import (
    GOOGLE_CONTACTS_BATCH_MUTATION_OPERATION,
    GoogleContactMutationExecutor,
)
from personal_data_warehouse.gmail_mutations import (
    GMAIL_ARCHIVE_OPERATION,
    GMAIL_MODIFY_THREAD_LABELS_OPERATION,
    GMAIL_SEND_EMAIL_OPERATION,
    GMAIL_UNARCHIVE_OPERATION,
    GmailMutationExecutor,
    GmailMutationResult,
)
from personal_data_warehouse.gmail_settings_mutations import GMAIL_SETTINGS_OPERATIONS
from personal_data_warehouse.gmail_settings_sync import GmailSettingsSyncRunner
from personal_data_warehouse.slack_mutations import (
    SLACK_MARK_CONVERSATION_READ_OPERATION,
    SLACK_PROVIDER,
    SLACK_SEND_MESSAGE_OPERATION,
    SlackMutationExecutor,
)
from personal_data_warehouse.schedule_guards import skip_if_job_in_progress
from personal_data_warehouse.screen_timelapse_purge import (
    SCREEN_TIMELAPSE_PROVIDER,
    SCREEN_TIMELAPSE_PURGE_MOMENT_OPERATION,
    ScreenTimelapsePurgeExecutor,
)
from personal_data_warehouse.sync_locks import exclusive_sync_lock
from personal_data_warehouse.warehouse import warehouse_from_settings


logger = logging.getLogger(__name__)

T = TypeVar("T")

UPSTREAM_MUTATION_WORKER_POSTGRES_LOCK_ID = 7_403_111_843
UPSTREAM_MUTATION_OBSERVER_POSTGRES_LOCK_ID = 8_407_112_481
UPSTREAM_MUTATION_SENSOR_INTERVAL_SECONDS = 10
UPSTREAM_MUTATION_OBSERVATION_SENSOR_INTERVAL_SECONDS = 30
UPSTREAM_MUTATION_OBSERVATION_RETRY_DELAYS_SECONDS = (60, 300, 900, 3_600, 21_600)
DEFAULT_UPSTREAM_MUTATION_BATCH_SIZE = 500
DEFAULT_UPSTREAM_MUTATION_RECLAIM_AFTER_SECONDS = 900
# Waits before each new try to store what a mutation did: a write that happened must not be lost to a blip.
RECORD_RETRY_DELAYS_SECONDS = (0.5, 2.0, 5.0)
GMAIL_THREAD_LABEL_OPERATIONS = {
    GMAIL_ARCHIVE_OPERATION,
    GMAIL_UNARCHIVE_OPERATION,
    GMAIL_MODIFY_THREAD_LABELS_OPERATION,
}
# Operations whose retry semantics make it safe to reclaim a stale `executing` row without
# risking duplicate user-visible side effects. Gmail's batchModify is idempotent for label
# add/remove, and explicit label creation re-lists/reuses same-name labels (including a 409
# race) before modifying messages. tests/formal/mutation_worker_model.py fails if an entry of
# NON_RECLAIMABLE_SEND_OPERATIONS is added here: a reclaim races a worker still mid-send.
RECLAIMABLE_IDEMPOTENT_OPERATIONS: tuple[tuple[str, str], ...] = (
    ("gmail", GMAIL_ARCHIVE_OPERATION),
    ("gmail", GMAIL_UNARCHIVE_OPERATION),
    ("gmail", GMAIL_MODIFY_THREAD_LABELS_OPERATION),
    (SLACK_PROVIDER, SLACK_MARK_CONVERSATION_READ_OPERATION),
    # A purge's rows go in one transaction that also records the storage ids
    # it removed, and a Drive delete of a file already gone is a no-op, so a
    # replay finishes the same purge instead of doing a second one.
    (SCREEN_TIMELAPSE_PROVIDER, SCREEN_TIMELAPSE_PURGE_MOMENT_OPERATION),
    # A setpoint already held writes nothing, so a replay is a no-op.
    (RESIDEO_PROVIDER, RESIDEO_SET_THERMOSTAT_OPERATION),
)
# Writes that make an item or email people, which a second run would do twice.
NON_RECLAIMABLE_SEND_OPERATIONS: tuple[tuple[str, str], ...] = (
    ("gmail", GMAIL_SEND_EMAIL_OPERATION),
    (SLACK_PROVIDER, SLACK_SEND_MESSAGE_OPERATION),
    (CALENDAR_PROVIDER, CALENDAR_CREATE_EVENT_OPERATION),
    (CALENDAR_PROVIDER, CALENDAR_UPDATE_EVENT_OPERATION),
    (CALENDAR_PROVIDER, CALENDAR_DELETE_EVENT_OPERATION),
    ("google_people", GOOGLE_CONTACTS_BATCH_MUTATION_OPERATION),
    *((GOOGLE_DRIVE_PROVIDER, operation) for operation in sorted(GOOGLE_DRIVE_OPERATIONS)),
)


def is_claimed_in_batches(provider: str, operation: str) -> bool:
    """Whether a worker may claim rows of this kind before it gets to them.

    A worker that dies leaves everything it claimed ``executing``. A reclaimable row is then
    queued again; any other kind waits for a person, so it is claimed alone, right before it runs.
    """
    return (provider, operation) in RECLAIMABLE_IDEMPOTENT_OPERATIONS


# Providers whose upstream has no server API, so the only write path is an app running on
# one of Zach's machines. The cloud worker must not claim these: it cannot execute them, and
# a claim it then fails as unknown-provider both bumps attempt_count and hides the row from
# the local worker that could have applied it. Each entry needs a local worker -- the Go
# `pdw mutations apple-notes` / `apple-contacts` / `apple-messages` / `android-messages`
# / `printer` resident workers (app/internal/mutationworkers, run by the
# *-mutation-worker LaunchAgents on porygon; android-messages sends through the Pixel over
# SSH; printer runs beside the scanner on mew-coolify, app/scanner-compose.yaml) -- or its
# rows sit approved forever. The provider names are mirrored from the Go executors
# (app/internal/mutations/apple_notes.go, apple_contacts.go, apple_messages_read.go,
# android_messages.go, printer.go); they are the `provider` column value the proposal API
# writes.
APPLE_NOTES_PROVIDER = "apple_notes"
APPLE_CONTACTS_PROVIDER = "apple_contacts"
APPLE_MESSAGES_PROVIDER = "apple_messages"
ANDROID_MESSAGES_PROVIDER = "android_messages"
PRINTER_PROVIDER = "printer"
LOCAL_ONLY_MUTATION_PROVIDERS: tuple[str, ...] = (
    APPLE_NOTES_PROVIDER,
    APPLE_CONTACTS_PROVIDER,
    APPLE_MESSAGES_PROVIDER,
    ANDROID_MESSAGES_PROVIDER,
    PRINTER_PROVIDER,
)

# Bootstrap guard for the sensor's table-ensure. The sensor evaluates every
# UPSTREAM_MUTATION_SENSOR_INTERVAL_SECONDS in the long-lived user-code server,
# and ensure_upstream_mutation_tables() runs heavy DDL — CREATE TABLE/INDEX IF
# NOT EXISTS plus timeline.search_text support refreshes — which can take ACCESS
# EXCLUSIVE locks. Running that on every tick intermittently
# blocked the tick behind concurrent searches/ingestion past Dagster's 60s
# sensor timeout (~170 failed ticks/day in prod). We bootstrap the tables once
# per process instead; the worker job still re-ensures them whenever it runs.
_upstream_mutation_tables_ensured = False


def _ensure_upstream_mutation_tables_once(warehouse) -> None:
    global _upstream_mutation_tables_ensured
    if _upstream_mutation_tables_ensured:
        return
    warehouse.ensure_upstream_mutation_tables()
    _upstream_mutation_tables_ensured = True


@dataclass(frozen=True)
class UpstreamMutationWorkerSummary:
    claimed: int = 0
    succeeded: int = 0
    failed_retryable: int = 0
    failed_terminal: int = 0
    blocked_missing_credentials: int = 0
    observed: int = 0
    reclaimed: int = 0
    # Ran, but the database would not take the outcome: the row stays `executing` until it is
    # reclaimed or a person closes it.
    unrecorded: int = 0
    skipped_due_to_lock: bool = False


@dataclass(frozen=True)
class UpstreamMutationObservationSummary:
    observed: int = 0
    skipped_due_to_lock: bool = False


@op
def process_upstream_mutations(context) -> dict[str, object]:
    settings = load_settings(require_gmail=False)
    warehouse = warehouse_from_settings(settings)
    batch_size = _upstream_mutation_batch_size()
    reclaim_after = _upstream_mutation_reclaim_after()
    claimed_by = f"dagster:{socket.gethostname()}:upstream_mutation_worker"

    try:
        with exclusive_sync_lock(
            name="upstream_mutation_worker",
            postgres_lock_id=UPSTREAM_MUTATION_WORKER_POSTGRES_LOCK_ID,
        ) as acquired:
            if not acquired:
                context.log.warning("Skipping upstream mutation worker because another run is active")
                return asdict(UpstreamMutationWorkerSummary(skipped_due_to_lock=True))
            summary = process_upstream_mutation_batch(
                warehouse=warehouse,
                executors=build_cloud_mutation_executors(settings=settings, warehouse=warehouse, logger=context.log),
                limit=batch_size,
                claimed_by=claimed_by,
                reclaim_after=reclaim_after,
            )
    finally:
        warehouse.close()

    context.log.info("Processed upstream mutations: %s", summary)
    return asdict(summary)


def _provider(name: str):
    return field(metadata={"provider": name})


@dataclass(frozen=True)
class CloudMutationExecutors:
    """Every provider the cloud workers execute, one required field each.

    The resident worker and the Dagster fallback both build this through
    build_cloud_mutation_executors, and a worker claims only the providers
    named here. A provider added here therefore reaches both workers at once,
    and a provider missing here is never claimed by a worker that would have
    to defer it (de20a4b, 24b156c, 3fdaf1a, 35c0ad9 each fixed one caller
    that had been left without an executor or hook).
    """

    gmail: GmailMutationExecutor = _provider("gmail")
    google_people: GoogleContactMutationExecutor = _provider("google_people")
    calendar: CalendarMutationExecutor = _provider(CALENDAR_PROVIDER)
    slack: SlackMutationExecutor = _provider(SLACK_PROVIDER)
    screen_timelapse: ScreenTimelapsePurgeExecutor = _provider(SCREEN_TIMELAPSE_PROVIDER)
    resideo: ResideoMutationExecutor = _provider(RESIDEO_PROVIDER)
    google_drive: GoogleDriveMutationExecutor = _provider(GOOGLE_DRIVE_PROVIDER)
    on_gmail_settings_changed: Callable[[set[str]], None] = field()

    def by_provider(self) -> dict[str, object]:
        return {f.metadata["provider"]: getattr(self, f.name) for f in fields(self) if "provider" in f.metadata}


CLOUD_MUTATION_PROVIDERS: tuple[str, ...] = tuple(
    f.metadata["provider"] for f in fields(CloudMutationExecutors) if "provider" in f.metadata
)
# pdw.mutation_policy rows are applied by the Go app inside the approving
# transaction (app/internal/mutations/policy_change.go) and never wait approved.
# onepassword.get_credential rows are claimed directly by the Go app when the
# approved requester calls onepassword_get_credential (never by a worker, and
# secrets are never persisted in Postgres).
APPLIED_AT_APPROVAL_MUTATION_PROVIDERS: tuple[str, ...] = ("pdw", "onepassword")


def build_cloud_mutation_executors(*, settings, warehouse, logger) -> CloudMutationExecutors:
    return CloudMutationExecutors(
        gmail=GmailMutationExecutor(settings=settings),
        google_people=GoogleContactMutationExecutor(settings=settings),
        calendar=CalendarMutationExecutor(settings=settings),
        slack=SlackMutationExecutor(warehouse=warehouse),
        screen_timelapse=screen_timelapse_purge_executor(settings=settings, warehouse=warehouse),
        resideo=resideo_mutation_executor(settings=settings, warehouse=warehouse),
        google_drive=GoogleDriveMutationExecutor(settings=settings),
        on_gmail_settings_changed=lambda accounts: resync_gmail_settings(
            settings=settings, warehouse=warehouse, accounts=accounts, logger=logger
        ),
    )


def screen_timelapse_purge_executor(*, settings, warehouse) -> ScreenTimelapsePurgeExecutor:
    """The purge executor over the Drive store the app files the frames in.

    The store is built on first use, so a worker tick with no purge never
    touches Drive credentials.
    """
    from personal_data_warehouse.defs.screen_timelapse_enrichment import screen_timelapse_object_store

    return ScreenTimelapsePurgeExecutor(
        warehouse=warehouse,
        object_store_factory=lambda: screen_timelapse_object_store(settings),
    )


def resync_gmail_settings(*, settings, warehouse, accounts: set[str], logger) -> None:
    """Re-snapshot the labels and filters a just-succeeded mutation changed.

    The review of the next proposal reads base_gmail.labels/filters, so this
    runs inline (two API calls per account) instead of waiting up to half an
    hour for the schedule. A failure here never fails the mutation: it already
    succeeded upstream, and the schedule catches up.
    """
    try:
        warehouse.ensure_tables()
        GmailSettingsSyncRunner.from_settings(
            settings=settings, warehouse=warehouse, logger=logger, accounts=sorted(accounts)
        ).run()
    except Exception as exc:  # noqa: BLE001
        logger.warning("Gmail settings re-sync after a mutation failed: %s", exc)


@op
def observe_upstream_mutations(context) -> dict[str, object]:
    settings = load_settings(require_gmail=False)
    warehouse = warehouse_from_settings(settings)
    try:
        with exclusive_sync_lock(
            name="upstream_mutation_observer",
            postgres_lock_id=UPSTREAM_MUTATION_OBSERVER_POSTGRES_LOCK_ID,
        ) as acquired:
            if not acquired:
                context.log.warning("Skipping upstream mutation observer because another run is active")
                return asdict(UpstreamMutationObservationSummary(skipped_due_to_lock=True))
            summary = observe_upstream_mutation_batch(
                warehouse=warehouse, drive_executor=GoogleDriveMutationExecutor(settings=settings)
            )
    finally:
        warehouse.close()
    context.log.info("Observed upstream mutations: %s", summary)
    return asdict(summary)


@job
def upstream_mutation_worker_job():
    process_upstream_mutations()


@job
def upstream_mutation_observer_job():
    observe_upstream_mutations()


@sensor(
    job=upstream_mutation_worker_job,
    default_status=DefaultSensorStatus.RUNNING,
    minimum_interval_seconds=UPSTREAM_MUTATION_SENSOR_INTERVAL_SECONDS,
)
def upstream_mutation_sensor(context):
    active = skip_if_job_in_progress(context, job_name="upstream_mutation_worker_job")
    if isinstance(active, SkipReason):
        return active

    settings = load_settings(require_gmail=False)
    warehouse = warehouse_from_settings(settings)
    try:
        _ensure_upstream_mutation_tables_once(warehouse)
        count = warehouse.approved_upstream_mutation_count(
            ensure_tables=False,
            providers=CLOUD_MUTATION_PROVIDERS,
        )
        if count <= 0:
            reclaimable_count = warehouse.stale_reclaimable_upstream_mutation_count(
                stale_after=_upstream_mutation_reclaim_after(),
                idempotent_operations=RECLAIMABLE_IDEMPOTENT_OPERATIONS,
                ensure_tables=False,
            )
        else:
            reclaimable_count = 0
    finally:
        warehouse.close()
    if count <= 0:
        if reclaimable_count <= 0:
            return SkipReason("No approved or stale reclaimable upstream mutations found.")
        return RunRequest(
            tags={
                "upstream_mutation_trigger": "stale_executing_reclaim",
                "approved_mutation_count": "0",
                "reclaimable_mutation_count": str(reclaimable_count),
            }
        )

    return RunRequest(tags={"upstream_mutation_trigger": "approved_backlog", "approved_mutation_count": str(count)})


@sensor(
    job=upstream_mutation_observer_job,
    default_status=DefaultSensorStatus.RUNNING,
    minimum_interval_seconds=UPSTREAM_MUTATION_OBSERVATION_SENSOR_INTERVAL_SECONDS,
)
def upstream_mutation_observation_sensor(context):
    active = skip_if_job_in_progress(context, job_name="upstream_mutation_observer_job")
    if isinstance(active, SkipReason):
        return active
    settings = load_settings(require_gmail=False)
    warehouse = warehouse_from_settings(settings)
    try:
        _ensure_upstream_mutation_tables_once(warehouse)
        count, newest_updated_at = warehouse.succeeded_upstream_mutation_observation_state(
            ensure_tables=False,
            exclude_providers=LOCAL_ONLY_MUTATION_PROVIDERS,
        )
    finally:
        warehouse.close()
    if count <= 0:
        context.update_cursor(json.dumps({"watermark": None, "attempts": 0, "next_retry_at": 0}))
        return SkipReason("No succeeded upstream mutations await source observation.")

    watermark = newest_updated_at.isoformat() if newest_updated_at is not None else None
    cursor: dict[str, object] = {}
    if context.cursor:
        try:
            loaded_cursor = json.loads(context.cursor)
            if isinstance(loaded_cursor, dict):
                cursor = loaded_cursor
        except (TypeError, ValueError):
            pass
    unchanged = cursor.get("watermark") == watermark
    attempts = int(cursor.get("attempts", 0)) if unchanged else 0
    next_retry_at = float(cursor.get("next_retry_at", 0)) if unchanged else 0
    now = time.time()
    if next_retry_at > now:
        return SkipReason(
            f"Waiting {int(next_retry_at - now)}s for the next observation retry of an unchanged backlog."
        )

    retry_delay = UPSTREAM_MUTATION_OBSERVATION_RETRY_DELAYS_SECONDS[
        min(attempts, len(UPSTREAM_MUTATION_OBSERVATION_RETRY_DELAYS_SECONDS) - 1)
    ]
    context.update_cursor(
        json.dumps(
            {
                "watermark": watermark,
                "attempts": attempts + 1,
                "next_retry_at": now + retry_delay,
            }
        )
    )
    return RunRequest(
        tags={
            "upstream_mutation_trigger": "observation_backlog",
            "succeeded_mutation_count": str(count),
        }
    )


def process_upstream_mutation_batch(
    *,
    warehouse,
    executors: CloudMutationExecutors,
    limit: int,
    claimed_by: str,
    reclaim_after: timedelta = timedelta(seconds=DEFAULT_UPSTREAM_MUTATION_RECLAIM_AFTER_SECONDS),
    ensure_tables: bool = True,
) -> UpstreamMutationWorkerSummary:
    if ensure_tables:
        warehouse.ensure_upstream_mutation_tables()
    reclaimed = warehouse.reclaim_stale_executing_mutations(
        stale_after=reclaim_after,
        idempotent_operations=RECLAIMABLE_IDEMPOTENT_OPERATIONS,
        actor_id=claimed_by,
        ensure_tables=False,
    )
    warehouse.repair_upstream_mutation_request_statuses()
    run = _MutationPass(warehouse=warehouse, executors=executors, claimed_by=claimed_by)
    run.process(warehouse.approved_upstream_mutation_queue(limit=limit, providers=CLOUD_MUTATION_PROVIDERS))
    return UpstreamMutationWorkerSummary(
        claimed=run.counts["claimed"],
        succeeded=run.counts["succeeded"],
        failed_retryable=run.counts["failed_retryable"],
        failed_terminal=run.counts["failed_terminal"],
        blocked_missing_credentials=run.counts["blocked_missing_credentials"],
        unrecorded=run.counts["unrecorded"],
        reclaimed=reclaimed,
    )


class _MutationPass:
    """One pass over the approved queue in which no mutation can stop another.

    Whatever a mutation raises becomes that row's outcome. Only a database that stays
    unreachable ends the pass, and then nothing more is claimed.
    """

    def __init__(self, *, warehouse, executors: CloudMutationExecutors, claimed_by: str) -> None:
        self._warehouse = warehouse
        self._executors = executors
        self._executor_for = executors.by_provider()
        self._claimed_by = claimed_by
        self._database_lost = False
        self.counts: Counter[str] = Counter()

    def process(self, queue: list[dict]) -> None:
        # Label and filter changes first, in proposal order: a request that
        # creates a label and moves threads under it needs the label to exist
        # before the thread batch below resolves it.
        settings = [row for row in queue if _kind(row) in _GMAIL_SETTINGS_KINDS]
        threads = [row for row in queue if _kind(row) in _GMAIL_THREAD_LABEL_KINDS]
        others = [row for row in queue if _kind(row) not in _GMAIL_SETTINGS_KINDS | _GMAIL_THREAD_LABEL_KINDS]

        changed_accounts = {
            str(mutation.get("account") or "")
            for row in settings
            for mutation in self._claim([row])
            if self._run(mutation) == "succeeded"
        }
        if changed_accounts:
            try:
                self._executors.on_gmail_settings_changed(changed_accounts)
            except Exception:  # noqa: BLE001 - the changes are made; the schedule catches up
                logger.exception("could not re-read the Gmail settings the mutations changed")

        if threads:
            claimed = self._claim(threads)
            done: set[str] = set()
            for group in _gmail_thread_label_mutation_groups(claimed):
                try:
                    self._run_thread_label_group(group, done)
                except Exception:  # noqa: BLE001 - its rows are run one by one below
                    logger.exception("a Gmail thread batch failed; running its mutations one by one")
            self._run_batch([mutation for mutation in claimed if str(mutation["id"]) not in done])

        for in_batches, rows in groupby(others, key=lambda row: is_claimed_in_batches(*_kind(row))):
            if in_batches:
                self._run_batch(self._claim(list(rows)))
                continue
            for row in rows:
                for mutation in self._claim([row]):
                    self._run(mutation)

    def _claim(self, rows: list[dict]) -> list[dict]:
        """Claim these queued rows, less any that are no longer waiting."""
        try:
            claimed = self._with_database(
                lambda: self._warehouse.claim_approved_upstream_mutations(
                    limit=len(rows),
                    claimed_by=self._claimed_by,
                    providers=CLOUD_MUTATION_PROVIDERS,
                    ids=[str(row["id"]) for row in rows],
                    ensure_tables=False,
                ),
                retry_delays=(0,),
            )
        except Exception as exc:
            if _connection_lost(exc):
                raise
            logger.exception("could not claim %d upstream mutation(s)", len(rows))
            # One bad row fails the whole claim, so the others are claimed without it.
            return [] if len(rows) == 1 else [mutation for row in rows for mutation in self._claim([row])]
        self._database_lost = False
        self.counts["claimed"] += len(claimed)
        return claimed

    def _run_batch(self, claimed: list[dict]) -> None:
        """Run rows claimed ahead of their turn, less any a person closed since."""
        for mutation in claimed:
            if self._database_lost:
                # Reclaimable, so a later pass does it and can say so.
                self.counts["unrecorded"] += 1
            elif self._still_held([mutation]):
                self._run(mutation)

    def _still_held(self, mutations: list[dict]) -> list[dict]:
        ids = [str(mutation["id"]) for mutation in mutations]
        try:
            held = self._with_database(
                lambda: self._warehouse.held_upstream_mutation_claims(ids, claimed_by=self._claimed_by),
                retry_delays=(0,),
            )
        except Exception:  # noqa: BLE001 - not run, so the claim is left to go stale and be reclaimed
            logger.exception("could not check %d claimed mutation(s)", len(ids))
            self.counts["unrecorded"] += len(ids)
            return []
        return [mutation for mutation in mutations if str(mutation["id"]) in held]

    def _run(self, mutation: dict) -> str:
        """Run one claimed mutation and store what came of it."""
        try:
            # A scheduled step checks its precondition right before it runs.
            skip_reason = self._with_database(lambda: self._precondition_failure(mutation), retry_delays=(0,))
        except Exception as exc:  # noqa: BLE001 - a check that cannot run never lets the step run
            logger.exception("could not check the precondition of mutation %s", mutation["id"])
            skip_reason = f"the precondition could not be checked ({type(exc).__name__}), so this did not run"
        if skip_reason:
            return self._store(
                mutation,
                "skipped",
                lambda: self._warehouse.skip_upstream_mutation_for_precondition(
                    str(mutation["id"]), reason=skip_reason, actor_id=self._claimed_by
                ),
            )
        try:
            result = self._executor_for[str(mutation["provider"])].execute(mutation)
        except Exception as exc:  # noqa: BLE001 - one mutation's failure is that mutation's outcome
            logger.exception("mutation %s raised", mutation["id"])
            return self._record_raised(mutation, exc)
        return self._record(mutation, result)

    def _precondition_failure(self, mutation: dict) -> str | None:
        if not mutation.get("precondition_json"):
            return None
        return precondition_failure(
            self._warehouse._query_dicts,
            mutation,
            now=datetime.now(tz=UTC),
            relation_exists=self._warehouse._relation_exists,
        )

    def _record_raised(self, mutation: dict, exc: Exception) -> str:
        """An executor that raised never said how far it got."""
        if is_claimed_in_batches(*_kind(mutation)):
            return self._record_failure(
                mutation,
                "failed_retryable",
                f"The worker hit {type(exc).__name__}; running this again is safe, so it will be.",
            )
        return self._record_unknown(mutation, type(exc).__name__)

    def _record_unknown(self, mutation: dict, cause: str) -> str:
        happened = "may have been sent" if _reaches_people(mutation) else "may have applied"
        return self._record_failure(
            mutation,
            "failed_terminal",
            f"This {happened}: the worker hit {cause} and could not confirm it. "
            "PDW will not try again. Check the account before proposing it again.",
            outcome_unknown=True,
        )

    def _record_failure(self, mutation: dict, status: str, error: str, *, outcome_unknown: bool = False) -> str:
        # No result_json: the row keeps the progress an executor stored in it.
        return self._store(
            mutation,
            status,
            lambda: self._warehouse.fail_upstream_mutation(
                str(mutation["id"]),
                status=status,
                error=error,
                result_json=None,
                actor_id=self._claimed_by,
                outcome_unknown=outcome_unknown,
            ),
        )

    def _record(self, mutation: dict, result) -> str:
        """Store an executor's result."""
        status = result.status if result.status in _OUTCOMES else "failed_terminal"
        # An executor that lost the answer to its own write says so.
        outcome_unknown = status != "succeeded" and getattr(result, "outcome_unknown", False)

        def write() -> None:
            if status == "succeeded":
                self._warehouse.complete_upstream_mutation(
                    str(mutation["id"]), result_json=result.result_json, actor_id=self._claimed_by
                )
            else:
                self._warehouse.fail_upstream_mutation(
                    str(mutation["id"]),
                    status=status,
                    error=result.error,
                    result_json=result.result_json,
                    actor_id=self._claimed_by,
                    outcome_unknown=outcome_unknown,
                )

        return self._store(
            mutation,
            status,
            write,
            unstorable=lambda exc: self._record_without_result(mutation, status, exc, outcome_unknown),
        )

    def _record_without_result(self, mutation: dict, status: str, exc: Exception, outcome_unknown: bool) -> str:
        """Store the outcome when the database refuses the executor's own words for it."""
        refused = f"PDW could not store the full result ({type(exc).__name__})."
        if status == "succeeded":
            return self._store(
                mutation,
                status,
                lambda: self._warehouse.complete_upstream_mutation(
                    str(mutation["id"]), result_json={"result_not_stored": refused}, actor_id=self._claimed_by
                ),
            )
        if outcome_unknown or (status != "failed_terminal" and not is_claimed_in_batches(*_kind(mutation))):
            # The lost result may name what was already made, and a retry would make it again.
            return self._record_unknown(mutation, type(exc).__name__)
        return self._record_failure(mutation, status, refused)

    def _store(
        self,
        mutation: dict,
        outcome: str,
        write: Callable[[], None],
        *,
        unstorable: Callable[[Exception], str] | None = None,
    ) -> str:
        try:
            self._with_database(write)
        except Exception as exc:  # noqa: BLE001 - the claim stays, so a send is never repeated or called failed
            if unstorable is not None and not _connection_lost(exc):
                logger.exception("the database refused the result of mutation %s", mutation["id"])
                return unstorable(exc)
            logger.exception("could not store that mutation %s ended %s", mutation["id"], outcome)
            self._database_lost = _connection_lost(exc)
            self.counts["unrecorded"] += 1
            return "unrecorded"
        self.counts[outcome] += 1
        return outcome

    def _with_database(self, call: Callable[[], T], *, retry_delays: Sequence[float] | None = None) -> T:
        """Call the database, again on a new connection when this one is lost.

        Once it stayed lost, later calls of the pass do not each wait it out.
        """
        if retry_delays is None:
            retry_delays = RECORD_RETRY_DELAYS_SECONDS
        for delay in () if self._database_lost else retry_delays:
            try:
                return call()
            except Exception as exc:
                if not _connection_lost(exc):
                    raise
                logger.warning("lost the database (%s); reconnecting", type(exc).__name__)
                time.sleep(delay)
                try:
                    self._warehouse.reconnect()
                except psycopg2.Error:
                    logger.warning("the database is still unreachable")
        return call()

    def _run_thread_label_group(self, group: list[dict], done: set[str]) -> None:
        """Change the labels of many threads in one Gmail call.

        Adds to `done` each mutation that is dealt with; the caller runs the rest one by one.
        """
        mutations = self._still_held(group)
        done.update({str(mutation["id"]) for mutation in group} - {str(mutation["id"]) for mutation in mutations})
        if not mutations:
            return
        account = str(mutations[0].get("account") or "")
        operation = str(mutations[0].get("operation") or "")
        add_labels, create_and_add_labels, remove_labels = _mutation_label_changes(mutations[0])
        message_ids_by_thread = self._warehouse.gmail_message_ids_for_thread_label_mutation(
            account=account,
            thread_ids=_unique(thread_id for mutation in mutations for thread_id in _mutation_thread_ids(mutation)),
            archive={GMAIL_ARCHIVE_OPERATION: True, GMAIL_UNARCHIVE_OPERATION: False}.get(operation),
        )
        message_ids_by_mutation_id = {
            str(mutation["id"]): _unique(
                message_id
                for thread_id in _mutation_thread_ids(mutation)
                for message_id in message_ids_by_thread.get(thread_id, [])
            )
            for mutation in mutations
        }
        batch = [mutation for mutation in mutations if message_ids_by_mutation_id[str(mutation["id"])]]
        if not batch:
            return
        batch_result = self._executors.gmail.execute_message_batch_modify(
            account=account,
            operation=operation,
            message_ids=_unique(
                message_id for mutation in batch for message_id in message_ids_by_mutation_id[str(mutation["id"])]
            ),
            add_labels=add_labels,
            create_and_add_labels=create_and_add_labels,
            remove_labels=remove_labels,
        )
        if batch_result.status == "failed_terminal":
            return
        done.update(str(mutation["id"]) for mutation in batch)
        succeeded = batch_result.status == "succeeded"
        modified = set(batch_result.result_json.get("batch_modified_message_ids") or [])
        results = [
            (
                mutation,
                GmailMutationResult(
                    status=batch_result.status,
                    result_json=_gmail_thread_label_batch_result_json(
                        operation=operation,
                        mutation=mutation,
                        message_ids=[
                            message_id
                            for message_id in message_ids_by_mutation_id[str(mutation["id"])]
                            if succeeded or message_id in modified
                        ],
                        batch_result_json=batch_result.result_json,
                    ),
                    error=batch_result.error,
                ),
            )
            for mutation in batch
        ]
        if succeeded and self._record_successes(results):
            return
        for mutation, result in results:
            self._record(mutation, result)

    def _record_successes(self, results: list[tuple[dict, GmailMutationResult]]) -> bool:
        """Store many successes in one statement, or say they must be stored one by one."""
        try:
            self._with_database(
                lambda: self._warehouse.complete_upstream_mutations(
                    completions=[(str(mutation["id"]), result.result_json) for mutation, result in results],
                    actor_id=self._claimed_by,
                    ensure_tables=False,
                )
            )
        except Exception as exc:  # noqa: BLE001 - the threads are changed; only the record is missing
            logger.exception("could not store %d thread changes at once", len(results))
            self._database_lost = _connection_lost(exc)
            return False
        self.counts["succeeded"] += len(results)
        return True


def observe_upstream_mutation_batch(
    *, warehouse, drive_executor: GoogleDriveMutationExecutor, ensure_tables: bool = True
) -> UpstreamMutationObservationSummary:
    if ensure_tables:
        warehouse.ensure_upstream_mutation_tables()
    observed = warehouse.observe_succeeded_gmail_archive_mutations(ensure_tables=False)
    observed += warehouse.observe_succeeded_gmail_unarchive_mutations(ensure_tables=False)
    observed += warehouse.observe_succeeded_gmail_thread_label_mutations(ensure_tables=False)
    observed += warehouse.observe_succeeded_gmail_email_mutations(ensure_tables=False)
    observed += warehouse.observe_succeeded_contact_mutations(ensure_tables=False)
    observed += warehouse.observe_succeeded_calendar_event_mutations(ensure_tables=False)
    observed += warehouse.observe_succeeded_slack_mark_conversation_read_mutations(ensure_tables=False)
    observed += warehouse.observe_succeeded_slack_send_message_mutations(ensure_tables=False)
    observed += warehouse.observe_succeeded_gmail_settings_mutations(ensure_tables=False)
    observed += observe_drive_mutation_batch(warehouse=warehouse, drive_executor=drive_executor)
    return UpstreamMutationObservationSummary(observed=observed)


def observe_drive_mutation_batch(*, warehouse, drive_executor) -> int:
    candidates = warehouse._query_dicts(
        """SELECT * FROM @upstream_mutations
            WHERE provider = %s AND status = 'succeeded'
            ORDER BY executed_at, id LIMIT 100""",
        [GOOGLE_DRIVE_PROVIDER],
    )
    observations = [
        (str(m["id"]), {"provider": GOOGLE_DRIVE_PROVIDER, "verified_upstream": True})
        for m in candidates
        if drive_executor.observed(m)
    ]
    return warehouse.observe_upstream_mutations(
        observations=observations,
        actor_id="upstream_mutation_observer",
        ensure_tables=False,
    )


def _upstream_mutation_batch_size() -> int:
    return int(os.getenv("UPSTREAM_MUTATION_BATCH_SIZE", str(DEFAULT_UPSTREAM_MUTATION_BATCH_SIZE)))


def _upstream_mutation_reclaim_after() -> timedelta:
    return timedelta(
        seconds=int(
            os.getenv(
                "UPSTREAM_MUTATION_RECLAIM_AFTER_SECONDS",
                str(DEFAULT_UPSTREAM_MUTATION_RECLAIM_AFTER_SECONDS),
            )
        )
    )


def _gmail_thread_label_mutation_groups(claimed: list[dict]) -> list[list[dict]]:
    groups: dict[tuple[str, str, tuple[str, ...], tuple[str, ...], tuple[str, ...]], list[dict]] = {}
    for mutation in claimed:
        if not _is_gmail_thread_label_mutation(mutation):
            continue
        add_labels, create_and_add_labels, remove_labels = _mutation_label_changes(mutation)
        key = (
            str(mutation.get("account") or ""),
            str(mutation.get("operation") or ""),
            tuple(add_labels),
            tuple(create_and_add_labels),
            tuple(remove_labels),
        )
        groups.setdefault(key, []).append(mutation)
    return list(groups.values())


_GMAIL_SETTINGS_KINDS = frozenset(("gmail", operation) for operation in GMAIL_SETTINGS_OPERATIONS)
_GMAIL_THREAD_LABEL_KINDS = frozenset(("gmail", operation) for operation in GMAIL_THREAD_LABEL_OPERATIONS)
_OUTCOMES = frozenset({"succeeded", "failed_retryable", "failed_terminal", "blocked_missing_credentials"})


def _kind(mutation: dict) -> tuple[str, str]:
    return str(mutation.get("provider") or ""), str(mutation.get("operation") or "")


def _reaches_people(mutation: dict) -> bool:
    """Whether the write puts words in front of someone, so a reviewer reads "sent"."""
    provider, operation = _kind(mutation)
    payload = mutation.get("payload_json")
    payload = payload if isinstance(payload, dict) else {}
    if operation == GMAIL_SEND_EMAIL_OPERATION:
        return payload.get("delivery_mode") != "draft"
    if provider == CALENDAR_PROVIDER:
        return payload.get("send_updates") != "none"
    return operation == SLACK_SEND_MESSAGE_OPERATION


def _connection_lost(exc: Exception) -> bool:
    """Whether the database went away, rather than refused a statement."""
    if isinstance(exc, psycopg2.InterfaceError):
        return True
    code = getattr(exc, "pgcode", None)
    return isinstance(exc, psycopg2.OperationalError) and (code is None or code.startswith(("08", "57P")))


def _is_gmail_thread_label_mutation(mutation: dict) -> bool:
    return (
        mutation.get("provider") == "gmail"
        and mutation.get("operation") in GMAIL_THREAD_LABEL_OPERATIONS
        and bool(_mutation_thread_ids(mutation))
    )


def _gmail_thread_label_batch_result_json(
    *,
    operation: str,
    mutation: dict,
    message_ids: list[str],
    batch_result_json: dict,
) -> dict[str, object]:
    thread_ids = _mutation_thread_ids(mutation)
    if operation == GMAIL_ARCHIVE_OPERATION:
        progress_key = "archived_thread_ids"
    elif operation == GMAIL_UNARCHIVE_OPERATION:
        progress_key = "unarchived_thread_ids"
    else:
        progress_key = "modified_thread_ids"
    result: dict[str, object] = {
        progress_key: thread_ids,
        "batch_modified_message_ids": message_ids,
    }
    if operation == GMAIL_MODIFY_THREAD_LABELS_OPERATION:
        result["add_label_ids"] = list(batch_result_json.get("add_label_ids") or [])
        result["remove_label_ids"] = list(batch_result_json.get("remove_label_ids") or [])
        result["created_labels"] = list(batch_result_json.get("created_labels") or [])
    return result


def _mutation_thread_ids(mutation: dict) -> list[str]:
    payload = mutation.get("payload_json")
    if not isinstance(payload, dict):
        return []
    thread_ids = payload.get("thread_ids")
    if isinstance(thread_ids, str) or not isinstance(thread_ids, list):
        return []
    return _unique(str(thread_id).strip() for thread_id in thread_ids if str(thread_id).strip())


def _mutation_label_changes(mutation: dict) -> tuple[list[str], list[str], list[str]]:
    operation = str(mutation.get("operation") or "")
    if operation == GMAIL_ARCHIVE_OPERATION:
        return [], [], ["INBOX"]
    if operation == GMAIL_UNARCHIVE_OPERATION:
        return ["INBOX"], [], []
    payload = mutation.get("payload_json")
    if not isinstance(payload, dict):
        return [], [], []
    return (
        _mutation_label_tokens(payload.get("add_labels")),
        _mutation_label_tokens(payload.get("create_and_add_labels")),
        _mutation_label_tokens(payload.get("remove_labels")),
    )


def _mutation_label_tokens(value) -> list[str]:
    if isinstance(value, str) or not isinstance(value, list):
        return []
    return _unique(str(label).strip() for label in value if str(label).strip())


def _unique(values) -> list[str]:
    seen: set[str] = set()
    normalized: list[str] = []
    for value in values:
        if value and value not in seen:
            normalized.append(value)
            seen.add(value)
    return normalized


@definitions
def defs() -> Definitions:
    return Definitions(
        jobs=[upstream_mutation_worker_job, upstream_mutation_observer_job],
        sensors=[upstream_mutation_sensor, upstream_mutation_observation_sensor],
    )
