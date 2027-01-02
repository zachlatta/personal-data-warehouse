"""Pipeline freshness and health over every warehouse table.

The warehouse is fed by ~30 independent pipelines — API pollers, LaunchAgent
uploaders on Zach's Macs, a systemd timer on the openclaw VM, a linked WhatsApp
device, agent enrichment passes, and the derived/timeline builders. Each one can
stop delivering on its own, quietly: an expired session token, a revoked macOS
permission, an iCloud sync that froze, an uploader that was never loaded. The
warehouse used to have no single place that answered "what is still arriving,
what stopped, and when did Gmail last land a row?".

This module is that place. It declares, once:

* :data:`PIPELINES` — every pipeline, with how it is driven, how often data is
  expected, and where its run state lives, and
* :data:`TABLE_PIPELINES` — every warehouse table's pipeline, its role in that
  pipeline, and the column that means "the pipeline wrote this row".

:class:`PipelineHealthCollector` turns those declarations into a snapshot
(``ops.pipeline_health`` + ``ops.pipeline_table_freshness``) that
``marts_ops.pipeline_health`` / ``marts_ops.table_freshness`` present with a
live status, and that the app's ``/pipelines`` page renders.

Like ``TIMELINE_TABLE_COVERAGE``, this registry is exhaustive by test:
``tests/test_pipeline_health.py`` fails when a warehouse table exists without a
pipeline classification, so a new source cannot ship invisible to the dashboard.

Freshness has two independent meanings, and collapsing them hides real
failures:

* **data freshness** (``last_write_at``) — when the pipeline last wrote a
  *payload* row. Slack syncing its user directory daily must not make Slack look
  healthy while message ingestion is frozen, so only ``role="data"`` tables
  count toward it.
* **run freshness** (``last_run_at``) — when the pipeline last did *anything*,
  read from its ``role="state"`` cursor/credential/heartbeat tables. A poller
  that runs every five minutes and finds nothing new is healthy; the same
  pipeline silent for a day is not. Sources pushed from a laptop have no
  in-warehouse heartbeat at all, which is exactly why they need watching.

Probe cost is bounded on purpose. ``max(<column>)`` is free against an index and
a full heap scan without one, so the collector probes a column only when an
index leads with it or the table is small (:data:`PROBE_MAX_UNINDEXED_BYTES`),
and records why it skipped otherwise. That keeps a 10-minute cadence from
turning into a recurring 50 GB scan of ``timeline.events``; the timeline's own
health comes from its per-adapter sync state instead.
"""

from __future__ import annotations

import hashlib
import logging
import time
from collections.abc import Iterable, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from typing import Any

import psycopg2

from personal_data_warehouse.android_notifications_drive_ingest import READER_HEARTBEAT_DEVICE
from personal_data_warehouse.muse_conversation import (
    MUSE_COPY_ENTRYPOINT,
    conversation_copy_problem,
    parse_conversation_copy,
)
from personal_data_warehouse.relations import (
    CANONICAL_RELATIONS,
    CATALOG,
    relation as canonical_relation,
)
from personal_data_warehouse.source_sla import (
    CONTAINER_COPY_SETTLE,
    FIRST_CONTAINER_COPY_LIMIT,
    SOURCE_UPSTREAM_HEALTH_VIEW,
)
from personal_data_warehouse.screen_self_audit import run_screen_self_audit
from personal_data_warehouse import whoop_private_renewal

logger = logging.getLogger(__name__)

__all__ = [
    "ACCOUNT_BASELINE_GAPS",
    "DATA_BASIS_REQUIRED_ABOVE",
    "EXPENSIVE_MART_VIEWS",
    "INHERIT_DATA_INTERVAL",
    "MART_PROBE_STATEMENT_TIMEOUT_MS",
    "MART_VIEW_IDS",
    "MartViewSnapshot",
    "PROBE_SKIPPED_EXPENSIVE",
    "mart_view_ids",
    "ACCOUNT_BASELINE_MAX_DAYS",
    "ACCOUNT_BASELINE_PERCENTILE",
    "ACCOUNT_LATE_MULTIPLIER",
    "ACCOUNT_MIN_BASELINE_GAPS",
    "ACCOUNT_MIN_EXPECTED_GAP_SECONDS",
    "ACCOUNT_STALE_MULTIPLIER",
    "COLLECTOR_STALE_SECONDS",
    "LATE_MULTIPLIER",
    "PGBACKREST_SNAPSHOT_STALE_SECONDS",
    "PIPELINES",
    "PROBE_MAX_UNINDEXED_BYTES",
    "PROBE_STATEMENT_TIMEOUT_MS",
    "SCREEN_TIMELAPSE_ACTIVE_DEVICE_LOOKBACK",
    "SCREEN_TIMELAPSE_ACTIVE_USAGE_EVENT_TYPES",
    "SCREEN_TIMELAPSE_DEVICE_ATTENTION_AFTER",
    "SCREEN_TIMELAPSE_DEVICE_SILENT_AFTER",
    "SCREEN_TIMELAPSE_INTERMITTENT_DEVICES",
    "SCREEN_TIMELAPSE_RETIRED_DEVICES",
    "STALE_MULTIPLIER",
    "WAL_READY_ATTENTION",
    "WAL_READY_FAILING",
    "TABLE_PIPELINES",
    "Pipeline",
    "PipelineHealthCollector",
    "PipelineSnapshot",
    "StateSource",
    "TableFreshness",
    "TableSnapshot",
    "pipeline",
    "pipeline_tables",
]

#: House style stores "no timestamp" as the epoch; anything at or before this is
#: absent, not old.
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
EPOCH_GUARD = datetime(1970, 1, 2, tzinfo=UTC)

#: A pipeline is "late" past this multiple of its expected interval and "stale"
#: past the second. Bursty real-world sources need the slack: a five-minute
#: poller that legitimately finds nothing for an hour must not read as broken.
LATE_MULTIPLIER = 2
STALE_MULTIPLIER = 6

#: How stale the snapshot itself may be before the views stop trusting it. The
#: collector runs every ten minutes; past this the dashboard reports 'unknown'
#: instead of quietly presenting hour-old timestamps as current.
COLLECTOR_STALE_SECONDS = 3600
#: How old the COLLATION snapshot may be before marts_ops.collation_health stops
#: speaking for the present. Deliberately not COLLECTOR_STALE_SECONDS: that asset
#: runs daily at 09:41, not every ten minutes, because it costs a bounded
#: sequential scan of every unique index's heap. Judged against the hourly
#: window, all 252 of its rows read `unknown` for ~96% of every day -- level 4
#: was dark by construction, and a genuine finding could not be told apart from
#: the permanent state. Two days is one missed run plus margin, matching the
#: collation_health pipeline's own expected_data_interval.
COLLATION_SNAPSHOT_STALE_SECONDS = 2 * 24 * 3600

#: How old the pgBackRest snapshot may be before marts_ops.pgbackrest_health
#: stops speaking for the present. Deliberately not COLLECTOR_STALE_SECONDS:
#: the backup loop reports every PDW_PGBACKREST_BACKUP_INTERVAL_SECONDS (6h by
#: default), not every ten minutes, so judged against the hourly window this
#: view read `unknown` for five hours out of every six -- the backup surface was
#: dark by construction, in exactly the same way collation_health was. Two
#: cycles is one missed report plus margin.
PGBACKREST_SNAPSHOT_STALE_SECONDS = 2 * 6 * 3600

#: How old the last verified restore drill may be before
#: marts_ops.pgbackrest_health reads `attention`. Fulls are weekly, the
#: sysadmin runbook says "periodically", and a drill moves ~225 GB over SFTP
#: and takes about an hour of a human's attention, so monthly is the honest
#: cadence: 45 days is one missed month plus margin. The record is written by
#: `uv run python -m personal_data_warehouse.pgbackrest_restore_drill record`
#: after the restored cluster has been counted; without it the row cannot say
#: the backups restore, only that they exist.
PGBACKREST_RESTORE_DRILL_STALE_SECONDS = 45 * 24 * 3600

#: Unarchived WAL segments (.ready files) above which archiving is judged to be
#: losing ground. Steady state on this database is 0-160 segments; the
#: 2026-08-26 incident reached 5,910 (96 GB) over two days while every other
#: signal stayed green, because WAL *was* shipping, just slower than it was
#: produced. 500 segments is 8 GB: comfortably above normal churn, far below the
#: point where pg_wal threatens the volume.
WAL_READY_ATTENTION = 500
#: Above this the backlog is an outage in progress rather than a wobble: pg_wal
#: is growing without bound and the newest backup cannot be completed, because
#: `backup stop` waits on the WAL beneath it.
WAL_READY_FAILING = 2000

# --- per-account freshness (marts_finance.account_freshness) ------------------
#
# Table-level freshness cannot see one account going quiet. ``base_plaid.
# transactions`` stays current while one card contributes nothing to it,
# because the other institutions keep
# writing to the same table; ``max(posted_at)`` over the whole table is a
# max, so the loudest source hides every silent one. The statement side is
# worse than invisible — ``manual_finance`` declares ``data=None`` (a manual
# upload never goes stale), so statements that stop being uploaded are by
# construction not a detectable event. Between them a card can go
# without a transaction and nothing notices.
#
# The fix has to be per-account, and it cannot use one global threshold: a card
# used daily and an account touched twice a year are both healthy. Nor can the
# interval be declared per account — those are hand-maintained numbers that
# rot the moment habits change.
#
# So each account is judged against *its own* measured cadence. The estimator
# is the 90th percentile of the intervals between consecutive transactions,
# which absorbs the burstiness a mean cannot: brokerages trade in clusters and
# then sit idle, and a mean gap flags them constantly. Two properties matter:
#
#   * The baseline window ends at the account's LAST transaction, not at now().
#     Measuring cadence over a trailing window that includes the silence lets a
#     long outage depress its own baseline and hide itself — the longer an
#     account is broken, the more normal being broken looks.
#   * The window is counted in INTERVALS, not days. A fixed span of days cannot
#     serve both ends of the range: 180 days holds hundreds of intervals for a
#     daily-use card but at most six for a monthly one, so every slow account
#     would fall below the minimum and sit permanently unjudged — silently
#     exempt, which is the failure this exists to prevent. Taking the most
#     recent N intervals instead lets each account reach back exactly as far as
#     its own cadence requires.
#   * Accounts with too few observed intervals are reported 'sparse' rather
#     than judged. A p90 over three gaps is not a cadence, and forcing a
#     verdict there is how a monitor earns the ignore-it reflex.
#
# An invented example: an account that usually posts once a day and then stops
# is ten times past its typical gap after ten silent days, while an account
# that posts once a month is still well inside its own. The thresholds below
# are multiples of that ratio, so each account is late on its own scale.
ACCOUNT_BASELINE_PERCENTILE = 0.9
#: How many recent intervals define an account's cadence.
ACCOUNT_BASELINE_GAPS = 20
#: Outer sanity bound on how far back those intervals may reach, so a dormant
#: account is not judged against how it behaved years ago.
ACCOUNT_BASELINE_MAX_DAYS = 1095
#: Fewer measured intervals than this and the account is 'sparse', not judged.
ACCOUNT_MIN_BASELINE_GAPS = 10
#: Cadence floor. Without it an account posting several times a day is 'late'
#: after a quiet weekend, which is noise, not signal.
ACCOUNT_MIN_EXPECTED_GAP_SECONDS = 12 * 3600
#: Multiples of the account's own typical gap. Wider than the pipeline
#: multipliers above because a p90 is exceeded by 10% of normal gaps by
#: definition, so the margin has to clear routine variance.
ACCOUNT_LATE_MULTIPLIER = 6
ACCOUNT_STALE_MULTIPLIER = 15

#: ``max(col)`` on an unindexed column is a full heap scan. Tables under this
#: size are cheap enough to scan on every collection; larger ones are skipped
#: unless an index leads with the column.
PROBE_MAX_UNINDEXED_BYTES = 256 * 1024 * 1024

#: Per-probe statement budget. A pathological probe is recorded as a timeout
#: rather than being allowed to outlive the collection window.
PROBE_STATEMENT_TIMEOUT_MS = 5_000

PIPELINE_KINDS = ("source", "enrichment", "derived", "internal")
TABLE_ROLES = ("data", "support", "state")

PROBE_OK = "ok"
PROBE_EMPTY = "empty"
PROBE_NO_TIMESTAMP = "no_timestamp"
PROBE_SKIPPED_UNINDEXED = "skipped_unindexed"
#: A view the registry declares too expensive to touch every ten minutes. Same
#: contract as ``skipped_unindexed``: record why, never silently return nothing.
PROBE_SKIPPED_EXPENSIVE = "skipped_expensive"
PROBE_TIMEOUT = "timeout"
PROBE_ERROR = "error"
PROBE_MISSING = "missing"

# --- mart (view) health -------------------------------------------------------
#
# Level 2 of the health contract. The thirty-odd ``marts_*`` views are the
# warehouse's stable read interface — the relations an agent is told to start
# from — and until now not one of them had any health coverage at all:
# ``SELECT layer, count(*) FROM marts_ops.table_freshness GROUP BY 1`` returned
# base/derived/ops/private/timeline and no ``marts`` row.
#
# **The table probe genuinely cannot be pointed at a view.** ``TABLE_PIPELINES``
# measures ``max(<written_at>)`` over a heap; a view has no stamped column to
# take a max of, no ``relpages`` to bound the cost with, and no index for the
# collector's cheapness guard to consult. Pretending otherwise would mean
# either inventing a timestamp column that does not exist or running an
# unbounded aggregate over a union of six source tables every ten minutes.
#
# So a view is measured by the three things that are cheap AND true about it:
#
# 1. **Input freshness.** A view is only ever as fresh as the stalest relation
#    it reads. The inputs are resolved from ``pg_depend``/``pg_rewrite`` at
#    collection time rather than from a hand-written map, so a redefinition
#    cannot leave the map behind, and each input is judged against *its own*
#    pipeline's SLA (``marts_ai_conversations.events`` reads six agent-source
#    tables whose expectations differ by an order of magnitude). This alone
#    surfaces ``pi`` going quiet through every view that reads it.
# 2. **A bounded non-empty probe** — ``SELECT 1 FROM <view> LIMIT 1``. O(1) for
#    almost every view here: measured against production 2026-08-23, thirty-two
#    of the thirty-three returned inside ~15 ms of server time, and the one
#    outlier (``marts_inbox.gmail_threads``, ~2.3 s) is declared below rather
#    than discovered at runtime.
# 3. **Definition drift** — the sha256 of ``pg_get_viewdef()``. A redefinition
#    that silently drops a source table changes nothing measurable about the
#    rows; it changes the definition, so that is what is watched.

#: Per-view probe budget. Deliberately the same order as the table probe: a
#: view that cannot answer "is there a row?" inside this is recorded as a
#: timeout rather than being allowed to stretch the collection window.
MART_PROBE_STATEMENT_TIMEOUT_MS = 5_000

#: Views whose bounded probe is known to cost real work, so the collector does
#: not pay it every ten minutes. They are still measured on inputs and on
#: definition drift; only the row probe is skipped, and the skip is recorded.
#: Measured on the production corpus 2026-08-23 (wall clock includes ~320 ms of
#: round trip): marts_inbox.gmail_threads 2,619 ms — it groups the whole Gmail
#: thread corpus before a LIMIT can bite. Every other view came back in under
#: 540 ms end to end.
EXPENSIVE_MART_VIEWS: frozenset[str] = frozenset({"clean_gmail_inbox"})

#: Tables a trigger keeps, mapped to the tables whose writes it recomputes
#: them from. pg_depend cannot see a trigger, so without this a view over
#: derived_ai_conversations.sessions would be judged on that one table and
#: stop reporting a quiet agent source. Each input is judged on its own
#: pipeline's SLA, exactly as when the mart read the events directly.
#: Pinned to postgres._AI_CONVERSATION_EVENT_TABLES by a test.
MART_VIEW_TRIGGER_INPUTS: dict[str, tuple[str, ...]] = {
    "ai_conversation_session_rollups": (
        "chatgpt_events",
        "claude_desktop_events",
        "claude_duet_events",
        "claude_code_events",
        "codex_events",
        "openclaw_events",
        "pi_events",
        "muse_code_events",
        "argon_events",
        "muse_events",
        "intelligence_events",
    ),
}


def mart_view_ids() -> tuple[str, ...]:
    """Every ``marts_*`` view, read from the catalog rather than a second registry.

    The catalog already declares each mart's logical id, layer and physical
    location, so deriving the list from it means adding a mart is still one
    catalog edit: the health surface picks it up with no parallel list to
    forget. ``tests/test_pipeline_health.py`` asserts the collector emits a row
    for every one of them.
    """
    return tuple(
        sorted(obj.id for obj in CATALOG.objects if obj.layer == "marts" and obj.kind == "view")
    )


#: Snapshot of the above at import time, for callers that want a constant.
MART_VIEW_IDS: tuple[str, ...] = mart_view_ids()


@dataclass(frozen=True)
class StateSource:
    """A pipeline's run state: the heartbeat plus any recorded failure.

    Every sync-state table in the warehouse shares the same shape (``status``,
    ``error``, and a timestamp), so one declaration is enough to surface "this
    pipeline ran at T" and "N of its scopes are failing, most recently with
    this message".
    """

    table: str
    updated_column: str
    status_column: str = ""
    error_column: str = ""
    #: Status values that mean "this scope is broken and no retry will fix it
    #: on its own". The sync writers never agreed on one failure word —
    #: slack_sync writes ``error`` while whoop_sync, calendar_sync,
    #: contacts_sync, and google_drive_source_sync write ``failed`` — so the
    #: default classifies both dialects. (WHOOP spent 26 hours hard-down on
    #: 2026-07-30 reading 'ok' on the dashboard because only ``error`` was
    #: counted; tests/test_pipeline_health.py pins both now.) Plaid records
    #: ``action_required`` for an Item whose login expired; the run stays
    #: green by design, and the dashboard is where that has to become visible.
    #: Benign non-ok states ('gone' tombstones, 'unsupported' products) are
    #: deliberately unclassified.
    error_statuses: tuple[str, ...] = ("error", "failed")
    attention_statuses: tuple[str, ...] = ("action_required",)
    #: Restrict the aggregate to rows whose ``scope_column`` equals
    #: ``scope_value``. ``ops.uploader_heartbeats`` holds every uploader's runs
    #: in one table keyed by (pipeline, device), so each pipeline reads only
    #: its own rows; without the filter one healthy uploader would keep every
    #: other uploader's run status green.
    scope_column: str = ""
    scope_value: str = ""
    #: Only count failures newer than this. Leave unset for a genuine
    #: current-state table -- every ``ops.*_sync_state`` holds ONE upserted row
    #: per scope, so its error row IS the scope's state today and ageing it out
    #: would hide a live outage.
    #:
    #: Set it when the StateSource is a HISTORY table, one row per attempt that
    #: is never revisited. ``derived_voice_memos.transcription_runs`` is that
    #: shape, and without a window a single dead row pins the pipeline red
    #: forever: on 2026-08-27 two rows from 2026-05-02 read "Upload failed,
    #: please try again" -- a retryable message, so correctly not 'rejected' --
    #: on recordings of ``size_bytes = 0``, which the candidate query excludes,
    #: so nothing will ever retry them and clear the row. A live outage is
    #: recent by definition, because every retry re-stamps ``updated_column``;
    #: an error that has stopped being re-stamped is history, not state.
    error_window: timedelta | None = None
    #: For an append-only attempt table, identify the logical work whose most
    #: recent attempt is its current outcome.  This is deliberately opt-in:
    #: ordinary sync-state tables already store one current row per scope and
    #: must never have their distinct rows collapsed.  Raw attempt counts are
    #: still reported through ``state_rows``; only alarm counts and banners use
    #: the latest outcome for each declared work key.
    history_key_columns: tuple[str, ...] = ()
    #: Set both when a key column is a hash that covers the model that ran, as
    #: ``agent_runs.input_sha256`` does. The same work retried on another model
    #: then never shares the failure's key, so changing a refused model would
    #: leave every failure standing for the whole error window. With these, a
    #: failure is also over once a DIFFERENT model later did the work the other
    #: key columns name. The same model succeeding under another hash is a
    #: changed input and still hides nothing.
    history_model_column: str = ""
    history_model_hash_column: str = ""


#: ``expected_event_interval`` sentinel meaning "judge event time on the data
#: interval". Inheriting is the default so a new source cannot quietly opt out
#: of event-time monitoring by forgetting a field; a pipeline whose event time
#: legitimately lags its writes has to say so, and say why.
INHERIT_DATA_INTERVAL = timedelta.min

#: Above this, a data interval stops being self-evident from the cadence and
#: has to justify itself in ``data_basis``. Enforced by
#: ``test_a_long_data_sla_says_where_its_number_came_from``.
DATA_BASIS_REQUIRED_ABOVE = timedelta(days=7)


@dataclass(frozen=True)
class Pipeline:
    """One thing that keeps part of the warehouse up to date.

    Three intervals, deliberately separate, because collapsing them is how a
    monitor ends up unable to catch anything:

    * ``expected_run_interval`` — how often the pipeline **runs**. It is the
      poll cadence, and it applies only when the pipeline keeps a heartbeat in
      ``state``; an uploader pushing from a Mac has none.
    * ``expected_data_interval`` — how often **data legitimately arrives**. A
      judgement about the real world, not about the schedule: a five-minute
      uploader whose human records a voice memo twice a month is healthy at
      five minutes and healthy at two weeks. Setting this to the cadence turns
      every quiet weekend into an alarm; setting it to a blunt month (as seven
      pipelines did until 2026-08-23) means a six-week outage cannot reach
      ``late``, because ``late`` is 2x and ``stale`` is 6x. Where measurable, it
      is set from the source's own measured gap distribution — see
      ``data_basis``.
    * ``expected_event_interval`` — how far behind **the newest real-world
      event** may fall. Usually the same as the data interval, which is the
      default; a pipeline whose event time legitimately lags its writes (the
      finance ledger dates observations by day) overrides it explicitly.

    ``None`` means "no expectation": manual uploads never go stale.
    """

    id: str
    label: str
    kind: str
    #: Human-readable cadence, shown on the dashboard next to the age.
    cadence: str
    #: How the data physically gets here — the first thing to check when a
    #: pipeline goes quiet.
    transport: str
    expected_data_interval: timedelta | None
    expected_run_interval: timedelta | None = None
    #: Defaults to ``expected_data_interval``; override only with a reason.
    expected_event_interval: timedelta | None = INHERIT_DATA_INTERVAL
    #: Where ``expected_data_interval`` came from. Required once the interval
    #: reaches a week, so a long SLA is a measurement someone can re-check
    #: rather than a number someone once guessed.
    data_basis: str = ""
    state: StateSource | None = None
    note: str = ""
    #: False for a usage-driven source whose data goes quiet because Zach is
    #: not using it (an occasional coding CLI, the Alice recorder). Past its
    #: interval its data and event age read ``quiet`` -- observed, shown, never
    #: colouring ``status`` or a mart that reads it -- and its run heartbeat is
    #: the only detector, so it must declare one. ``data=None`` is not the same
    #: thing: that reads ``manual``, a claim that no cadence exists at all.
    freshness_escalates: bool = True
    #: True for a source whose data goes quiet because nothing changed in it
    #: (a contact book nobody edited) and whose own C11 ``detector`` can say so.
    #: Past its interval the data and event age read ``quiet`` only while the
    #: detector agrees PDW holds the source's newest item AND the run heartbeat
    #: is current; otherwise they escalate as usual. A detector reporting
    #: ``late``/``stale``/``failing`` (a change the source has and PDW lacks)
    #: colours ``status`` too, so a missed change is actionable even while the
    #: last landed edit is recent. Requires ``detector``, ``state`` and a run
    #: interval: ``test_exactly_the_contact_books_go_quiet_only_when_their_detector_agrees``.
    quiet_when_upstream_agrees: bool = False
    #: C11. A source's own SLA is detected by asking the source, not inferred
    #: from this row being green. Every ``kind="source"`` pipeline names either
    #: the catalog id of the ``marts_ops`` view that compares PDW with the
    #: source itself (``detector``), or says why no such comparison can exist
    #: (``sla_exemption``). Never both, never
    #: neither: ``tests/test_source_sla.py``.
    detector: str = ""
    #: An exemption is structural: no comparison with the source can exist
    #: (PDW is the source, nothing upstream keeps history, the source is
    #: retired, or every run already is the whole comparison).
    #: tests/test_source_sla.py pins which sources may claim one.
    sla_exemption: str = ""

    @property
    def event_interval(self) -> timedelta | None:
        """The interval the newest event time is judged against."""
        if self.expected_event_interval == INHERIT_DATA_INTERVAL:
            return self.expected_data_interval
        return self.expected_event_interval

    @property
    def event_interval_is_inherited(self) -> bool:
        return self.expected_event_interval == INHERIT_DATA_INTERVAL


@dataclass(frozen=True)
class TableFreshness:
    """How one warehouse table participates in its pipeline.

    role:
      - ``data``: payload rows. Their newest write IS the pipeline's data
        freshness.
      - ``support``: dimensions, entities, and sidecars (Slack users, chat
        rosters, attachment blobs) that follow the payload.
      - ``state``: cursors, watermarks, credentials, and heartbeats — the
        pipeline's run state rather than its output.

    ``written_at`` is the column the pipeline stamps when it writes a row;
    ``event_at`` is when the row's content happened in the real world (an
    email's date, a photo's capture time), which is what "current through
    2026-07-27" on the dashboard means. ``None`` for either is a declaration
    that the table has no such column, not an omission.
    """

    pipeline: str
    role: str
    written_at: str | None
    event_at: str | None = None
    note: str = ""


def _health_view_verdict(view: str, updated_column: str, *, count_attention: bool = True) -> StateSource:
    """A pipeline whose health is judged by its own ``marts_ops`` view.

    search_index, pgbackrest and collation_health each have a view that says
    whether they are healthy, and until 2026-10-03 none of their /pipelines
    rows read it: search_health said `failing` (embeddings stopped by a corrupt
    HNSW page) and every backup had copied corrupt pages, under three green
    rows. The view's per-row `status` is the state; `failing` is its word for
    an error.
    """
    return StateSource(
        table=view,
        updated_column=updated_column,
        status_column="status",
        error_column="last_error" if view != "marts_collation_health" else "detail",
        error_statuses=("error", "failed", "failing"),
        attention_statuses=("action_required", "attention") if count_attention else ("action_required",),
    )


def _uploader_heartbeat(pipeline_id: str) -> StateSource:
    """The run heartbeat a remote-device uploader posts after every run.

    The wrapper posts one row per (pipeline, device) to /ingest/heartbeat with
    the uploader's exit code, so a Mac LaunchAgent that fires and fails is
    ``failing`` here instead of merely "quiet". Status is ``ok``/``error``.
    """
    return StateSource(
        table="uploader_heartbeats",
        updated_column="ran_at",
        status_column="status",
        error_column="error",
        scope_column="pipeline",
        scope_value=pipeline_id,
    )


#: The ops.uploader_heartbeats pipeline each device's `pdw` posts under when it
#: refuses to install a release (app/cmd/pdw-cli/update_refusal.go), one row per
#: installed binary. It posts nothing while updates work.
UPDATER_HEARTBEAT_PIPELINE = "pdw_update"

#: A device repeats the report daily while it still refuses, so a row this old
#: is a device that is gone, not one that is stuck.
UPDATER_REFUSAL_WINDOW = timedelta(days=3)


def _source(
    id: str,
    label: str,
    *,
    cadence: str,
    transport: str,
    data: timedelta | None,
    run: timedelta | None = None,
    event: timedelta | None = INHERIT_DATA_INTERVAL,
    basis: str = "",
    state: StateSource | None = None,
    note: str = "",
    freshness_escalates: bool = True,
    quiet_when_upstream_agrees: bool = False,
    detector: str = "",
    exemption: str = "",
) -> Pipeline:
    return Pipeline(
        id=id,
        label=label,
        kind="source",
        cadence=cadence,
        transport=transport,
        expected_data_interval=data,
        expected_run_interval=run,
        expected_event_interval=event,
        data_basis=basis,
        state=state,
        note=note,
        freshness_escalates=freshness_escalates,
        quiet_when_upstream_agrees=quiet_when_upstream_agrees,
        detector=detector,
        sla_exemption=exemption,
    )


DAY = timedelta(days=1)

HOUR = timedelta(hours=1)
MINUTE = timedelta(minutes=1)

#: How often the five-minute uploaders must report. The ladder's 2x/6x
#: multipliers put late at one hour and stale at three: a laptop asleep for
#: an evening reads late, a LaunchAgent that stopped firing reads stale.
UPLOADER_RUN_INTERVAL = 30 * MINUTE

FIRST_AGENT_REPORT = (
    ". Each host has 15 minutes from local output or the first container copy to report."
    f" The first container copy itself may take {FIRST_CONTAINER_COPY_LIMIT // HOUR} hours from the first"
    " container output, and a container session must have a copy"
    f" {CONTAINER_COPY_SETTLE // MINUTE} minutes after its run finished: past either the host reads unknown."
    " Each nonempty copy must reach PDW within an hour of the later of run finish and copy."
    " A laptop that sleeps during grace can be away for up to four days."
    " The host list must be readable and at most 30 minutes old"
)

#: The phone's system-log reader (`pdw ingest android-notifications
#: tail-system-log`) has no heartbeat of its own: the uploader's says the phone
#: runs, and the pipeline's data age counts the notification listener's rows too.
#: So its own rows are judged alone. A phone in use logs a screen, shade or
#: notification state all day; the longest quiet stretch from 2026-11-01 to
#: 2026-12-23 was 3.5 hours, at night. Five hours and a ten-minute collector put
#: a dead reader on /pipelines within six.
ANDROID_SYSTEM_LOG_SILENT_AFTER = 5 * HOUR

#: How `pdw ingest muse` starts its error when the VM has no transcripts
#: (app/internal/uploaders/muse/missing.go).
MUSE_TRANSCRIPTS_MISSING = "no readable transcripts at agents/*/sessions/*.jsonl"

#: Muse writes a chat copy about once a day (every day from 2026-12-16 to
#: 2026-12-24). Two days without one and the partial source has stopped too.
MUSE_COPY_STOPPED_AFTER = 2 * DAY

#: Per-device freshness thresholds for screen_timelapse:
#: 1. An Android device with interactive usage events in base_android_screen_time.events
#:    within the last 6 hours must have a screen timelapse frame within 6 hours,
#:    or screen_timelapse reads attention (e.g. frames waiting on the phone or
#:    a stopped device uploader).
#: 2. Any non-retired, non-intermittent device that sent frames in the last 7 days
#:    (such as crobat Mac) must have a frame within the last 4 days (matching the
#:    pipeline's 2-day data interval, late at 4 days, which leaves room for a
#:    weekend away). Intermittent devices (such as kindle, which may go unread
#:    for days or weeks) are excluded from the 4-day silence rule.
SCREEN_TIMELAPSE_DEVICE_ATTENTION_AFTER = 6 * HOUR
SCREEN_TIMELAPSE_ACTIVE_DEVICE_LOOKBACK = 7 * DAY
SCREEN_TIMELAPSE_DEVICE_SILENT_AFTER = 4 * DAY
SCREEN_TIMELAPSE_RETIRED_DEVICES: tuple[str, ...] = ("joltik",)
SCREEN_TIMELAPSE_INTERMITTENT_DEVICES: tuple[str, ...] = ("kindle",)
SCREEN_TIMELAPSE_ACTIVE_USAGE_EVENT_TYPES: tuple[str, ...] = (
    "ACTIVITY_RESUMED",
    "USER_INTERACTION",
    "KEYGUARD_HIDDEN",
    "SCREEN_INTERACTIVE",
)

# Every ``data_basis`` below that says "measured" was taken from the production
# corpus on 2026-08-23 with this shape, over a 730-day window: the distinct
# minutes in which the pipeline's payload table was written, and the
# distribution of the gaps between consecutive ones. That is "how long has this
# pipeline ever legitimately gone without writing anything", which is exactly
# what the SLA has to sit above and the cadence cannot tell you.
#
#   WITH stamps AS (
#     SELECT DISTINCT date_trunc('minute', <written_at>) AS t FROM <table>
#     WHERE <written_at> > now() - interval '730 days'
#   ), gaps AS (
#     SELECT EXTRACT(EPOCH FROM t - lag(t) OVER (ORDER BY t))/86400.0 AS d FROM stamps
#   )
#   SELECT count(*), percentile_cont(0.95) WITHIN GROUP (ORDER BY d), max(d) FROM gaps;
#
# Re-run it before moving one of these numbers. A gap distribution changes when
# habits change, and an SLA that no longer matches the source it describes is
# the failure this registry exists to prevent, in either direction.


# Every pipeline that writes to the warehouse. Adding a source means adding an
# entry here and classifying its tables below; the tests fail otherwise.
PIPELINES: tuple[Pipeline, ...] = (
    _source(
        "gmail",
        "Gmail",
        cadence="continuous, 15 s history poll",
        transport="Dagster gmail_sync poll loop (keepalive sensor) → Gmail API (history-id incremental)",
        data=6 * HOUR,
        # The loop stamps gmail_sync_state every 15 s; ten minutes is the
        # shortest interval the ten-minute collector can honestly judge.
        run=10 * MINUTE,
        state=StateSource(
            table="gmail_sync_state",
            updated_column="updated_at",
            status_column="status",
            error_column="error",
        ),
        basis=(
            "measured 2026-11-11: p95 0.11d, max 1.04d -- mail arrives "
            "around the clock, so 6h (late at 12h) is already a real outage; the API "
            "probe in marts_ops.source_upstream_health catches a missing message in 15 "
            "min"
        ),
        detector=SOURCE_UPSTREAM_HEALTH_VIEW,
    ),
    _source(
        "gmail_settings",
        "Gmail labels and filters",
        cadence="every 30 min, and right after an approved label/filter mutation",
        transport="Dagster gmail_settings_sync → Gmail API users.labels.list + users.settings.filters.list (full snapshot)",
        # Every run restamps every row, so data lands exactly as often as the
        # half-hourly run; an hour of no heartbeat is two missed ticks.
        data=3 * HOUR,
        run=HOUR,
        state=StateSource(
            table="gmail_settings_sync_state",
            updated_column="updated_at",
            status_column="status",
            error_column="error",
        ),
        note="the review of a gmail.*_filter / *_label mutation reads these tables; a failing row means reviews show stale rules",
        basis=(
            "every half-hourly run rewrites the full label and filter snapshot, so 3h "
            "is six missed runs; a label change itself is rare and is not what this "
            "judges"
        ),
        exemption=(
            "every run is a full snapshot of users.labels.list and "
            "users.settings.filters.list, so a successful run already is the comparison "
            "with Gmail; the run heartbeat is the detector"
        ),
    ),
    _source(
        "google_calendar",
        "Google Calendar",
        cadence="every 5 min",
        transport="Dagster calendar_sync → Calendar API (sync tokens)",
        data=3 * DAY,
        run=30 * MINUTE,
        state=StateSource(
            table="calendar_sync_state",
            updated_column="updated_at",
            status_column="status",
            error_column="error",
            # calendar_sync.RESYNCED_STATUS (the pipeline_health test writes the
            # constant, so a rename fails it): a calendar whose sync
            # token Google rejected (410) or that skipped a change the runner
            # found without it was resynced in full on its own; the row reads
            # `attention` with the reason for a day (RESYNC_ALERT_WINDOW).
            attention_statuses=("action_required", "resynced"),
        ),
        note="calendar edits are bursty; the run heartbeat is the real signal",
        basis=(
            "measured 2026-11-11: p95 0.68d, max 1.42d -- edits are bursty, "
            "so 3d (late at 6d) leaves room for a quiet weekend; the calendar's own "
            "`updated` stamp in marts_ops.source_upstream_health is the sharper signal"
        ),
        detector=SOURCE_UPSTREAM_HEALTH_VIEW,
    ),
    _source(
        "google_contacts",
        "Google Contacts",
        cadence="hourly",
        transport="Dagster contacts_sync → People API (sync tokens)",
        data=60 * DAY,
        run=3 * HOUR,
        basis=(
            "measured: 4 gaps, max 51.75d — contact edits really are that rare,"
            " so the previous 30d was BELOW the source's own longest legitimate"
            " silence and would eventually have cried wolf. This pipeline runs"
            " hourly with a heartbeat, and that heartbeat, not data freshness,"
            " is what catches it breaking"
        ),
        state=StateSource(
            table="contact_sync_state",
            updated_column="updated_at",
            status_column="status",
            error_column="error",
        ),
        note=(
            "contact edits go quiet for months: past its interval the data reads"
            " 'quiet' while the People API's own newest contact has landed and the"
            " hourly run is current; a missed change, a failing run or a stopped"
            " one still escalates"
        ),
        # A quiet book and a broken sync differ in what the source says.
        quiet_when_upstream_agrees=True,
        detector=SOURCE_UPSTREAM_HEALTH_VIEW,
    ),
    _source(
        "apple_contacts",
        "Apple Contacts",
        cadence="uploader every 5 min",
        transport="Mac LaunchAgent → /ingest/apple-contacts/batch → Drive inbox → Dagster",
        data=21 * DAY,
        basis=(
            "measured: only 6 gaps, p90 8.30d, max 8.43d — a sparse sample, so"
            " the interval is set well above it rather than fitted to it. 21d"
            " (late at 42d) is the tightest honest bound; the run heartbeat in"
            " ops.uploader_heartbeats is what catches the Mac not pushing"
        ),
        note=(
            "run heartbeat posted by bin/apple-contacts-upload-launchd; past its"
            " interval the data reads 'quiet' while the Mac's AddressBook says its"
            " newest card has landed and the heartbeat is current"
        ),
        run=UPLOADER_RUN_INTERVAL,
        state=_uploader_heartbeat("apple_contacts"),
        # 2026-12-19: read `late` (and three contact marts behind it) with a
        # minutes-old heartbeat and the AddressBook agreeing: nobody had
        # edited a contact. The detector tells a quiet book from a broken sync.
        quiet_when_upstream_agrees=True,
        detector=SOURCE_UPSTREAM_HEALTH_VIEW,
    ),
    _source(
        "browser_history",
        "Browser history",
        cadence="uploader every 15 min",
        transport="Mac LaunchAgent → /ingest/browser-history/batch → Drive inbox → Dagster",
        data=2 * DAY,
        basis=(
            "a Mac in daily use browses every day; 2 days (late at 4) leaves room"
            " for a weekend away from the desk. The run heartbeat in"
            " ops.uploader_heartbeats is what catches the uploader failing,"
            " including a Safari Full Disk Access grant gone missing"
        ),
        note="run heartbeat posted by bin/browser-history-upload-launchd",
        run=UPLOADER_RUN_INTERVAL,
        state=_uploader_heartbeat("browser_history"),
        detector=SOURCE_UPSTREAM_HEALTH_VIEW,
    ),
    _source(
        "x",
        "X (Twitter)",
        cadence="uploader every 30 min",
        transport="Mac LaunchAgent (x.com GraphQL with Chrome's session) → /ingest/x/batch → Drive inbox → Dagster",
        data=2 * DAY,
        basis=(
            "every run re-reads the newest page of his posts, likes, bookmarks and"
            " mentions and rewrites those rows, so a write older than 2 days (late at 4)"
            " means the uploader stopped landing anything. The run heartbeat in"
            " ops.uploader_heartbeats is what catches x.com rejecting the session"
        ),
        note="run heartbeat posted by bin/x-upload-launchd",
        run=UPLOADER_RUN_INTERVAL,
        state=_uploader_heartbeat("x"),
        detector=SOURCE_UPSTREAM_HEALTH_VIEW,
    ),
    _source(
        "screen_timelapse",
        "Screen timelapse",
        cadence="capture every minute while in use; uploader every 5 min",
        transport=(
            "capture loop → pdw ingest screen-timelapse (Mac LaunchAgent or Android Magisk service)"
            " → /ingest/screen-timelapse/file → Drive + the row, in one request"
        ),
        data=2 * DAY,
        basis=(
            "the loop captures only while the screen is unlocked and in use, so a"
            " Mac in daily use writes frames every day (2 days, late at 4, leaves"
            " room for a weekend away), and any device with recent interactive"
            " usage events in base_android_screen_time.events must deliver frames"
            " within 6 hours (or reads attention when frames are waiting for"
            " connectivity or a device uploader is down). The run heartbeat in"
            " ops.uploader_heartbeats catches the uploader failing"
        ),
        note=(
            "run heartbeat posted by bin/screen-timelapse-upload-launchd and"
            " bin/screen-timelapse-upload-android; per-device freshness checked"
            " against base_android_screen_time.events (6h) and active non-retired devices (4d)"
        ),
        run=UPLOADER_RUN_INTERVAL,
        state=_uploader_heartbeat("screen_timelapse"),
        exemption=(
            "PDW's own capture loop makes the frames, so there is no upstream; per-"
            "device frame age against the phone's usage events is already judged on "
            "this row"
        ),
    ),
    _source(
        "feed",
        "Feed tab",
        cadence="on demand",
        transport="agents: pdw feed push / feed_* tools → app; phone Feed tab and web /feed page → /api/feed/events → base_feed",
        data=None,
        basis=(
            "no expectation: items arrive when an agent writes the feed and events"
            " only when Zach opens the feed, so a quiet week is not an outage"
        ),
        note="the Feed module (docs/feed.md)",
        exemption=(
            "PDW is the source: agents and the app write the feed directly, so there is "
            "nothing upstream to compare with"
        ),
    ),
    _source(
        "google_drive",
        "Google Drive",
        cadence="every 30 min",
        transport="Dagster google_drive_source_sync → Drive changes API",
        data=2 * DAY,
        run=2 * HOUR,
        state=StateSource(
            table="google_drive_sync_state",
            updated_column="updated_at",
            status_column="status",
            error_column="error",
        ),
        basis=(
            "measured 2026-11-11: p95 0.02d, max 0.46d -- PDW's own inbox "
            "writes keep Drive busy, so 2d is generous; the newest-file probe catches a "
            "stuck changes feed"
        ),
        detector=SOURCE_UPSTREAM_HEALTH_VIEW,
    ),
    _source(
        "slack",
        "Slack",
        cadence="staged, every 5-15 min",
        transport="Dagster slack_sync stages → Slack Web API",
        data=6 * HOUR,
        run=30 * MINUTE,
        state=StateSource(
            table="slack_sync_state",
            updated_column="updated_at",
            status_column="status",
            error_column="error",
        ),
        basis=(
            "Slack carries ~19k messages a day across public channels, so 6h with no "
            "write is an outage, not a quiet spell; per-type coverage is judged in "
            "marts_ops.slack_conversation_health"
        ),
        detector="marts_ops_slack_conversation_health",
    ),
    _source(
        "apple_messages",
        "Apple Messages",
        cadence="uploader every 5 min",
        transport="Mac LaunchAgent → /ingest/apple-messages/batch → Drive inbox → Dagster",
        data=2 * DAY,
        note="run heartbeat posted by bin/apple-messages-upload-launchd",
        run=UPLOADER_RUN_INTERVAL,
        state=_uploader_heartbeat("apple_messages"),
        basis=(
            "measured 2026-11-11: p95 1.00d, max 10.97d -- since the Pixel "
            "took SMS (2026-10-23) the Mac carries iMessage only, so 2d (late at 4d) is "
            "the floor; the Mac's own chat.db is compared in "
            "marts_ops.source_upstream_health"
        ),
        detector=SOURCE_UPSTREAM_HEALTH_VIEW,
    ),
    _source(
        "whatsapp",
        "WhatsApp",
        cadence="linked device, continuous",
        transport="in-Dagster linked-device client → Drive inbox → Dagster",
        data=2 * DAY,
        run=4 * HOUR,
        state=StateSource(
            table="whatsapp_client_sessions",
            updated_column="updated_at",
            status_column="status",
            error_column="error",
        ),
        note=(
            "the session snapshot advances every run window; action_required means the linked"
            " device was removed and needs a re-pair (WhatsApp > Settings > Linked Devices,"
            " pairing code from the newest whatsapp_client_job run log); failing with"
            " 'rejected this client's version' (405) needs a neonize bump, not a re-pair"
        ),
        basis=(
            "measured 2026-11-11: p95 0.15d, max 10.40d (the 2026-09 re-"
            "pair outage) -- 2d (late at 4d) catches that; the linked device's own "
            "newest message is compared in marts_ops.source_upstream_health"
        ),
        detector=SOURCE_UPSTREAM_HEALTH_VIEW,
    ),
    _source(
        "apple_notes",
        "Apple Notes",
        cadence="uploader every 5 min",
        transport="Mac LaunchAgent → /ingest/apple-notes/* → Drive inbox → Dagster",
        data=3 * DAY,
        note="quiet usually means iCloud stopped delivering to the Mac, not that nothing changed",
        run=UPLOADER_RUN_INTERVAL,
        state=_uploader_heartbeat("apple_notes"),
        basis=(
            "measured 2026-11-11: p95 1.65d, max 23.75d -- notes are edited "
            "most days, so 3d (late at 6d) is a real silence. The detector compares the "
            "Mac's NoteStore with PDW; a note iCloud never delivered to the Mac is "
            "beyond what any device-side check can see"
        ),
        detector=SOURCE_UPSTREAM_HEALTH_VIEW,
    ),
    _source(
        "apple_voice_memos",
        "Apple Voice Memos",
        cadence="uploader every 5 min",
        transport="Mac LaunchAgent → /ingest/voice-memos/* → Drive inbox → Dagster",
        data=7 * DAY,
        basis=(
            "measured: 145 gaps, p95 3.86d, max 6.56d — two years of iPhone"
            " history. Since the Pixel replaced the iPhone on 2026-10-23 new memos"
            " are Google Recorder recordings, and a Mac memo is occasional. So past"
            " 7d the age reads 'quiet', and the run heartbeat is the detector"
        ),
        note=(
            "usage-driven since 2026-10-23; the uploader exits non-zero when a settled,"
            " nonempty memo in the Mac's Recordings folder fails to upload, so a clean"
            " heartbeat means nothing newer is waiting there"
        ),
        run=UPLOADER_RUN_INTERVAL,
        state=_uploader_heartbeat("apple_voice_memos"),
        # Zach records on the Pixel now: a quiet Mac library is not an outage.
        freshness_escalates=False,
        detector="marts_ops_voice_memo_landing_health",
    ),
    _source(
        "google_recorder",
        "Google Recorder (Pixel)",
        cadence="uploader on every Recorder change, every 5 min as the floor",
        transport=(
            "pichu Magisk service → pdw ingest google-recorder"
            " → /ingest/google-recorder/* → Drive inbox → Dagster"
        ),
        data=7 * DAY,
        basis=(
            "the Pixel replaced the iPhone on 2026-10-23, so Apple Voice Memos'"
            " measured habit carries over: 145 gaps, p95 3.86d, max 6.56d. The run"
            " heartbeat is the tight detector: it fails when the phone cannot read"
            " Recorder's database or reach the app"
        ),
        note="run heartbeat posted by bin/google-recorder-upload-android on the phone",
        run=UPLOADER_RUN_INTERVAL,
        state=_uploader_heartbeat("google_recorder"),
        detector="marts_ops_voice_memo_landing_health",
    ),
    _source(
        "android_call_recordings",
        "Android call recordings (Pixel)",
        cadence="uploader on every BCR directory change, every 5 min as the floor",
        transport=(
            "pichu Magisk service → pdw ingest android-call-recordings"
            " → /ingest/android-call-recordings/* → Drive inbox → Dagster"
        ),
        data=7 * DAY,
        basis=(
            "calls are recorded only when resumed, so silence alone is not an outage;"
            " the run heartbeat detects uploader failure and"
            " marts_ops.android_call_recordings_health compares phone inventory with landed calls"
        ),
        note="run heartbeat posted by bin/call-recordings-upload-android on the phone",
        run=UPLOADER_RUN_INTERVAL,
        state=_uploader_heartbeat("android_call_recordings"),
        # The phone's own BCR inventory against landed calls, per device (C11).
        detector="marts_ops_android_call_recordings_health",
    ),
    _source(
        "android_voicemails",
        "Android voicemails (Pixel)",
        cadence="uploader on every voicemail download, every 5 min as the floor",
        transport=(
            "pichu Magisk service → pdw ingest android-voicemails (a copy of calllog.db)"
            " → /ingest/android-voicemails/* → Drive inbox → Dagster"
        ),
        data=14 * DAY,
        basis=(
            "voicemails arrive only when someone leaves one, irregularly and with gaps"
            " of days. So silence is"
            " not an outage; the run heartbeat detects uploader failure and"
            " marts_ops.android_voicemails_health compares the phone's newest downloaded"
            " voicemail with the newest landed one"
        ),
        note="run heartbeat posted by bin/voicemails-upload-android on the phone",
        run=UPLOADER_RUN_INTERVAL,
        state=_uploader_heartbeat("android_voicemails"),
        # Callers decide when voicemails arrive: a quiet week is not late.
        freshness_escalates=False,
        # The phone's own call log inventory against landed voicemails (C11).
        detector="marts_ops_android_voicemails_health",
    ),
    _source(
        "android_photos",
        "Pixel photos",
        cadence="uploader on every camera or screenshot write, every 5 min as the floor; Wi-Fi only",
        transport=(
            "pichu Magisk service → pdw ingest android-photos (MediaStore)"
            " → /ingest/photos/* → Drive inbox → Dagster"
        ),
        data=5 * DAY,
        basis=(
            "the Pixel replaced the iPhone on 2026-10-23, so the iPhone's photo"
            " habit carries over: over the year before, 340 days had a photo,"
            " gaps p95 2d and max 4d. Uploads go over Wi-Fi only, so a stretch"
            " away from Wi-Fi delays them. The run heartbeat is the tight detector:"
            " it fails when the phone cannot query MediaStore or reach the app"
        ),
        note="run heartbeat posted by bin/android-photos-upload-android on the phone",
        run=UPLOADER_RUN_INTERVAL,
        state=_uploader_heartbeat("android_photos"),
        detector=SOURCE_UPSTREAM_HEALTH_VIEW,
    ),
    _source(
        "mac_screenshots",
        "Mac screenshots",
        cadence="uploader every 5 min on each Mac",
        transport=(
            "Mac LaunchAgent → pdw ingest mac-screenshots (the screenshot folders)"
            " → /ingest/photos/screenshot, checked for secrets first → Drive inbox → Dagster"
        ),
        data=None,
        basis=(
            "no expectation: a screenshot exists only when someone takes one, so a"
            " quiet month is not an outage. Macs reporting browser history or screenshots"
            " are covered. The detector is each Mac's own newest"
            " screenshot, which must have landed, and the run heartbeat"
        ),
        note=(
            "run heartbeat posted by bin/mac-screenshots-upload-launchd on each Mac; a"
            " screenshot the app refused (a password, a token, a login code) stays on the Mac"
        ),
        run=UPLOADER_RUN_INTERVAL,
        state=_uploader_heartbeat("mac_screenshots"),
        detector=SOURCE_UPSTREAM_HEALTH_VIEW,
    ),
    _source(
        "android_notifications",
        "Android notifications (Pixel)",
        cadence="uploader within ~30 s of each notification, every 5 min as the floor",
        transport=(
            "pichu notification listener → spool → Magisk service → pdw ingest"
            " android-notifications → /ingest/android-notifications/batch → Drive inbox → Dagster"
        ),
        data=DAY,
        basis=(
            "a phone in daily use receives notifications every few hours at the"
            " least (the first capture on 2026-10-24 found 13 already showing),"
            " so a day without one is the phone off or the listener disconnected."
            " The run heartbeat is the tight detector: it fails when the phone"
            " cannot reach the app. The system-log reader's rows are judged alone:"
            " none for 5 hours while the uploader runs reads failing (the longest"
            " quiet stretch from 2026-11-01 to 2026-12-23 was 3.5 h)"
        ),
        note=(
            "run heartbeat posted by bin/android-notifications-upload-android on the phone;"
            " the `system-log-reader` heartbeat is the ingest's own, red for a day after"
            " a log line of an unknown shape"
        ),
        run=UPLOADER_RUN_INTERVAL,
        state=_uploader_heartbeat("android_notifications"),
        exemption=(
            "Android keeps no history of a notification once it is dismissed, so "
            "nothing upstream exists to compare with; the listener's spool is PDW's own "
            "buffer, not a source"
        ),
    ),
    _source(
        "android_messages",
        "Android messages (Pixel SMS, MMS, RCS)",
        cadence="uploader within ~2 min of each text, every 5 min as the floor",
        transport=(
            "pichu Google Messages bugle_db → Magisk service → pdw ingest"
            " android-messages → /ingest/android-messages/batch → Drive inbox → Dagster"
        ),
        data=DAY,
        basis=(
            "a phone in daily use sends or receives texts every day,"
            " so a day without one is the"
            " uploader stopped. The run heartbeat is the tight detector: it fails"
            " when the phone cannot reach the app"
        ),
        note="run heartbeat posted by bin/android-messages-upload-android on the phone",
        run=UPLOADER_RUN_INTERVAL,
        state=_uploader_heartbeat("android_messages"),
        detector=SOURCE_UPSTREAM_HEALTH_VIEW,
    ),
    _source(
        "android_location", "Android approximate location",
        cadence="target one sample every 15 min, Android may delay",
        transport="Android helper → pdw ingest android-location → authenticated app → Drive inbox → Dagster",
        data=timedelta(hours=1),
        basis="Measurement age detects unavailable or stale fixes even when uploads continue; cadence is a hardware test target",
        note="Uploader run heartbeat and measurement freshness are independent",
        run=UPLOADER_RUN_INTERVAL,
        state=_uploader_heartbeat("android_location"),
        exemption=(
            "PDW's own helper makes the samples, so there is no upstream; the "
            "measurement age in data_basis already catches stale fixes"
        ),
    ),
    _source(
        "android_screen_time",
        "Android screen time (usage events and daily totals, every Android device)",
        cadence="uploader every 5 min on each device",
        transport=(
            "Android usage stats → PDW usage exporter app → Magisk service → pdw ingest"
            " android-screen-time → /ingest/android-screen-time/batch → Drive inbox → Dagster"
        ),
        data=DAY,
        basis=(
            "A phone in use records thousands of usage events a day, so a day"
            " without one is the uploader stopped. The run heartbeat is the tight"
            " detector"
        ),
        note="run heartbeat posted by bin/android-screen-time-upload-android on each device",
        run=UPLOADER_RUN_INTERVAL,
        state=_uploader_heartbeat("android_screen_time"),
        detector=SOURCE_UPSTREAM_HEALTH_VIEW,
    ),
    _source(
        "openwhoop",
        "OpenWhoop (the phone app's WHOOP strap data: 1 Hz heart rate, RR intervals)",
        cadence="uploader every 5 min on the Pixel",
        transport=(
            "WHOOP strap → OpenWhoop app (BLE) → open_whoop.db → Magisk service → pdw ingest"
            " openwhoop → /ingest/openwhoop/batch → Drive inbox → Dagster"
        ),
        data=DAY,
        basis=(
            "A worn strap makes the app write about a sample a second while"
            " it is connected, so a day without a sample is the app or the uploader"
            " stopped. The tight detector is source_upstream_health: a sample in the"
            " phone's database that has not landed reads late after 20 min and failing"
            " after 2 h. A strap that is off or disconnected writes nothing, so it is"
            " not a fault there"
        ),
        note="run heartbeat posted by bin/openwhoop-upload-android on the phone",
        run=UPLOADER_RUN_INTERVAL,
        state=_uploader_heartbeat("openwhoop"),
        detector=SOURCE_UPSTREAM_HEALTH_VIEW,
    ),
    _source(
        "scans",
        "Scans (documents scanned from the network scanner's panel)",
        cadence="on demand: whenever Start is pressed on a PDW name",
        transport=(
            "scanner panel (Scan to PC) → pdw ingest scanner (a service on the scanner's LAN)"
            " → /ingest/scans → Drive → Dagster scans_drive_ingest"
        ),
        data=None,
        basis=(
            "no expectation: a scan exists only when someone scans, so a quiet"
            " month is not an outage. The service's heartbeat, every ten minutes,"
            " says whether its panel names are registered and its spool is"
            " sending"
        ),
        note="heartbeat posted by pdw ingest scanner itself (a long-running service, not a run)",
        run=UPLOADER_RUN_INTERVAL,
        state=_uploader_heartbeat("scans"),
        exemption=(
            "a scan that never reached the service exists nowhere else; PDW is the end "
            "of the scanner's Scan to PC"
        ),
    ),
    _source(
        "alice_voice_recordings",
        "Alice Voice Recordings",
        cadence="daily 04:17",
        transport="Dagster alice_voice_recordings → Alice API",
        data=240 * DAY,
        # Deliberately NOT overridden: the poller writes when there is a
        # recording to write, so write and event age are the same fact here,
        # and neither escalates (freshness_escalates=False below).
        basis=(
            "measured 2026-08-27 over gaps between USES: 34 days of use across"
            " 17 months (2024-12-07 to 2026-04-27), 33 gaps, p90 17d and a"
            " longest of 223d. 240d is the usual-gap reference, and past it the"
            " data reads 'quiet' without escalating: it is not an expectation"
            " about recordings, and the RUN HEARTBEAT is this pipeline's only"
            " detector. The previous 7d"
            " ingest / 30d event pair was set from the poll cadence because"
            " Alice had no heartbeat at all, and it duly reported 'stale' for"
            " weeks — holding four marts_voice_memos / marts_calendar views"
            " stale with it — while the daily poll ran and succeeded every day"
        ),
        run=2 * DAY,
        state=StateSource(
            table="alice_voice_recordings_sync_state",
            updated_column="updated_at",
            status_column="status",
            error_column="error",
        ),
        freshness_escalates=False,
        note=(
            "quiet means Zach is not recording, so data age never colours"
            " status; the daily poll's own heartbeat says the poller is alive"
        ),
        detector=SOURCE_UPSTREAM_HEALTH_VIEW,
    ),
    _source(
        "apple_photos",
        "Apple Photos",
        cadence="uploader every 30 min",
        transport="Mac LaunchAgent → PhotoKit export → /ingest/photos/* → Drive inbox → Dagster",
        data=3 * DAY,
        run=2 * HOUR,
        state=_uploader_heartbeat("apple_photos"),
        basis=(
            "measured 2026-11-11: p95 0.75d, max 7.99d -- but the Pixel "
            "replaced the iPhone on 2026-10-23, so new photos arrive via android_photos "
            "and this row going stale is the expected end of the iPhone library, not a "
            "fault"
        ),
        exemption=(
            "the iPhone library stopped growing when the Pixel replaced it on "
            "2026-10-23; new photos arrive through android_photos, so there is no live "
            "upstream left to compare with"
        ),
    ),
    _source(
        "claude_code",
        "Claude Code sessions",
        cadence="uploader every 5 min",
        transport="Device uploader tails ~/.claude/projects → /ingest/agent-sessions/batch",
        data=2 * DAY,
        run=UPLOADER_RUN_INTERVAL,
        state=_uploader_heartbeat("claude_code"),
        basis=(
            "measured 2026-11-11: p95 0.02d, max 1.96d -- 2d covers the "
            "longest pause on record" + FIRST_AGENT_REPORT
        ),
        detector=SOURCE_UPSTREAM_HEALTH_VIEW,
    ),
    _source(
        "codex",
        "Codex sessions",
        cadence="uploader every 5 min",
        transport="Device uploader tails ~/.codex/sessions → /ingest/agent-sessions/batch",
        data=7 * DAY,
        basis="measured: 2,479 gaps, p95 0.06d, max 3.94d — 7d leaves ample headroom" + FIRST_AGENT_REPORT,
        run=UPLOADER_RUN_INTERVAL,
        state=_uploader_heartbeat("codex"),
        detector=SOURCE_UPSTREAM_HEALTH_VIEW,
    ),
    _source(
        "openclaw",
        "OpenClaw sessions",
        cadence="systemd timer every 5 min",
        transport="openclaw VM systemd timer → /ingest/agent-sessions/batch",
        data=7 * DAY,
        basis="measured: 5,558 gaps, p95 0.02d, max 1.14d — 7d leaves ample headroom",
        run=UPLOADER_RUN_INTERVAL,
        state=_uploader_heartbeat("openclaw"),
        detector=SOURCE_UPSTREAM_HEALTH_VIEW,
    ),
    _source(
        "pi",
        "pi sessions",
        cadence="uploader every 5 min",
        transport="Mac LaunchAgent tails ~/.pi/agent/sessions → /ingest/agent-sessions/batch",
        data=45 * DAY,
        basis=(
            "measured 2026-08-27 over gaps BETWEEN USES, not between events: 8"
            " distinct days of use in the source's whole life (2026-05-19 to"
            " 2026-07-16), 7 gaps, longest 40d. The previous 3d came from"
            " measuring gaps between consecutive events, and an agent session"
            " emits those seconds apart — that number described how talkative a"
            " session is, never how often Zach opens the tool, so it alarmed on"
            " him simply not using pi. 45d clears the longest real gap, and past"
            " it the data reads 'quiet' without escalating: a fixed late point"
            " still alarmed on disuse, turning the agent-session marts late on"
            " 2026-10-14, 90 days after the last use. The uploader heartbeat,"
            " checked every 30 minutes, is this source's only detector"
        ),
        run=UPLOADER_RUN_INTERVAL,
        state=_uploader_heartbeat("pi"),
        freshness_escalates=False,
        note=(
            "quiet means Zach is not using pi, so data age is shown but never"
            " colours status; the run heartbeat says the uploader is alive"
        ),
        detector=SOURCE_UPSTREAM_HEALTH_VIEW,
    ),
    _source(
        "muse_code",
        "Muse Code sessions",
        cadence="uploader every 5 min",
        transport="Mac LaunchAgent tails ~/.local/share/muse/sessions → /ingest/agent-sessions/batch",
        data=45 * DAY,
        basis=(
            "no history yet: the source was added 2026-10-13, the day Zach"
            " started using the Muse coding CLI. Borrowed from pi, the other"
            " occasionally-used coding CLI on the same uploader, whose longest"
            " real gap between uses was 40d. Past it the data reads 'quiet'"
            " without escalating, because a gap between uses is Zach not using"
            " the tool; the uploader heartbeat is this source's only detector"
        ),
        run=UPLOADER_RUN_INTERVAL,
        state=_uploader_heartbeat("muse_code"),
        freshness_escalates=False,
        note=(
            "Muse Code is the Muse models' local coding CLI, not Muse (Meta's"
            " hosted agent, pipeline muse); quiet means Zach is not using it,"
            " so data age never colours status, and the run heartbeat says the"
            " uploader is alive"
        ),
        detector=SOURCE_UPSTREAM_HEALTH_VIEW,
    ),
    _source(
        "argon",
        "Argon sessions",
        cadence="uploader every 5 min",
        transport="Device uploader tails ~/.gemini/antigravity-cli/brain → /ingest/agent-sessions/batch",
        data=45 * DAY,
        basis=(
            "no history yet: the source was added 2026-10-13, the day Zach"
            " started using Google's Antigravity CLI (agy, running Gemini 4"
            " Argon). Borrowed from pi, the other occasionally-used coding CLI"
            " on the same uploader, whose longest real gap between uses was"
            " 40d. Past it the data reads 'quiet' without escalating, because a"
            " gap between uses is normal" + FIRST_AGENT_REPORT
        ),
        run=UPLOADER_RUN_INTERVAL,
        state=_uploader_heartbeat("argon"),
        freshness_escalates=False,
        note=(
            "Argon is Google's Antigravity CLI (agy) running Gemini 4 Argon;"
            " quiet means Zach is not using it, so data age never colours"
            " status, and the run heartbeat says the uploader is alive"
        ),
        detector=SOURCE_UPSTREAM_HEALTH_VIEW,
    ),
    _source(
        "muse",
        "Muse agent",
        cadence="hook every 5 min",
        transport=(
            "Muse VM hook runs pdw ingest muse → /ingest/agent-sessions/batch"
            " (transcripts + workspace text) and /ingest/muse/file (binaries)"
        ),
        data=2 * DAY,
        basis=(
            "measured 2026-09-28 over Muse's first two days: 485 transcripts, of"
            " which 313 self-improvement runs and 54 feed runs are Muse's own"
            " background loops, writing every hour whether or not Zach opens the"
            " app. Two quiet days is therefore the loops or the uploader stopping,"
            " not Zach being away; the run heartbeat is the sharper signal. The"
            " hook only runs while the Muse VM is awake: measured 2026-10-25 over"
            " 30 days of ingest, the VM wakes about every 12 hours (~01:30 and"
            " ~13:30 UTC), longest gap 18h outside the 2026-10-24 host outage, so"
            " a 30-minute run interval read stale for most of every day. It has"
            " since slept for a whole day, which the upstream detector allows"
            " (source_sla.MUSE_VM_OBSERVATION_INTERVAL)"
        ),
        run=12 * HOUR,
        state=_uploader_heartbeat("muse"),
        detector=SOURCE_UPSTREAM_HEALTH_VIEW,
    ),
    _source(
        "claude_duet", "Claude Duet", cadence="poll every 5 min",
        transport="Dagster reads Duet channels and sessions from claude.ai",
        data=7 * DAY, run=3 * HOUR,
        basis="Usage-driven conversations can be quiet. Compare provider activity with completed imports.",
        state=StateSource(table="claude_duet_credentials", updated_column="updated_at",
                          status_column="status", error_column="error"),
        note="action_required means the Duet login is missing or rejected. The poller retries hourly.",
        detector=SOURCE_UPSTREAM_HEALTH_VIEW,
    ),
    _source(
        "claude_desktop",
        "Claude Desktop",
        cadence="poller every 5 min",
        transport="Dagster claude_desktop_client → claude.ai API with a pushed session key",
        data=7 * DAY,
        run=3 * HOUR,
        basis="measured: 111 gaps, p95 1.51d, max 16.71d; the 3h run heartbeat is the sharper signal",
        state=StateSource(
            table="claude_desktop_credentials",
            updated_column="updated_at",
            status_column="status",
            error_column="error",
        ),
        note=(
            "the Mac re-pushes the session key hourly and the poller stamps its own verdict"
            " on the same row: action_required means claude.ai rejected the key and the"
            " desktop app needs a sign-in"
        ),
        detector=SOURCE_UPSTREAM_HEALTH_VIEW,
    ),
    _source(
        "chatgpt",
        "ChatGPT",
        cadence="poller every 5 min",
        transport="Dagster chatgpt_backend_ingest → chatgpt.com backend API with a published session",
        data=7 * DAY,
        run=3 * HOUR,
        basis="measured: 65 gaps, p95 5.29d, max 19.17d; the 3h run heartbeat is the sharper signal",
        state=StateSource(
            table="chatgpt_sessions",
            updated_column="updated_at",
            status_column="status",
            error_column="error",
        ),
        note=(
            "the hourly chatgpt-auth LaunchAgent re-publishes the browser session;"
            " the access token is minted only at chatgpt.com sign-in and lives 10"
            " days, so action_required means either an imminent expiry (still"
            " polling - sign in again) or a rejected token (polling stopped until"
            " a different token is published)"
        ),
        detector=SOURCE_UPSTREAM_HEALTH_VIEW,
    ),
    _source(
        "comma",
        "comma.ai drives",
        cadence="every 15 min",
        transport="Dagster comma_sync → api.commadotai.com with comma connect's JWT",
        # A car can sit for days; the poll heartbeat is what proves the poller is
        # alive, and it matters, because comma deletes a free account's drives
        # after about three days.
        data=7 * DAY,
        run=HOUR,
        basis=(
            "a drive exists only when the car is driven, so a week leaves room for days without"
            " one and still shows a source that stopped; the 1h run heartbeat is the sharper"
            " signal"
        ),
        state=StateSource(
            table="comma_sync_state",
            updated_column="updated_at",
            status_column="status",
            error_column="error",
        ),
        note=(
            "the token is a 90-day JWT with no refresh; action_required means it expires within 14 days"
            " (still polling) or was refused: sign in at connect.comma.ai and set COMMA_API_TOKEN"
        ),
        detector=SOURCE_UPSTREAM_HEALTH_VIEW,
    ),
    _source(
        "resideo",
        "Resideo thermostat",
        cadence="every 5 min",
        transport="Dagster resideo_sync → Resideo consumer API (unofficial, OAuth refresh)",
        # Readings only appear on a change, and a heating system can sit at one
        # value for hours: run freshness is what proves the poller is alive.
        data=DAY,
        run=30 * MINUTE,
        state=StateSource(
            table="resideo_sync_state",
            updated_column="updated_at",
            status_column="status",
            error_column="error",
        ),
        note="action_required means sign in again with `personal-data-warehouse-resideo-auth`",
        basis=(
            "a reading lands only on a change, and a working thermostat reports "
            "changes well inside a day, so 1d is generous"
        ),
        exemption=(
            "the API returns only the thermostat's current state, which every 5-minute "
            "run already compares with the last reading; there is no upstream history "
            "to diff"
        ),
    ),
    _source(
        "whoop",
        "WHOOP",
        cadence="every 5 min",
        transport="Dagster whoop_sync → WHOOP API (OAuth refresh)",
        data=2 * DAY,
        run=30 * MINUTE,
        state=StateSource(
            table="whoop_sync_state",
            updated_column="updated_at",
            status_column="status",
            error_column="error",
        ),
        note=(
            "action_required remains visible on /pipelines while repeated calls"
            " are skipped; re-authorize WHOOP with `personal-data-warehouse-whoop-auth --install`"
        ),
        basis=(
            "WHOOP closes about one cycle a day while a strap is worn, so 2d (late "
            "at 4d) leaves room for one late cycle and still shows a missed "
            "sync"
        ),
        detector=SOURCE_UPSTREAM_HEALTH_VIEW,
    ),
    _source(
        "whoop_private",
        "WHOOP private API",
        cadence="every 15 min",
        transport=(
            "Dagster whoop_private_sync → WHOOP private API"
            " (browser session, rotating refresh token)"
        ),
        data=2 * DAY,
        run=90 * MINUTE,
        state=StateSource(
            table="whoop_private_sync_state",
            updated_column="updated_at",
            status_column="status",
            error_column="error",
        ),
        note=(
            "an access token lives 24 h and WHOOP must renew it after that; the sync tries one"
            " renewal on a new login's first run, and attention names when the feed stops if WHOOP"
            " refused it, or says that it has stopped: then sign in at app.whoop.com and"
            " publish the login with `pdw whoop publish-session`"
        ),
        basis=(
            "WHOOP closes about one cycle a day while a strap is worn, so 2d covers "
            "the usual gap between cycles"
        ),
        detector=SOURCE_UPSTREAM_HEALTH_VIEW,
    ),
    _source(
        "github",
        "GitHub",
        cadence="every 15 min",
        transport=(
            "Dagster github_sync → GitHub REST search (issues, PRs, commits), thread lists"
            " (comments, reviews) and the /users/<login>/events feed"
        ),
        data=7 * DAY,
        run=3 * HOUR,
        basis=(
            "Zach acts on GitHub most weeks and others reply on his PRs, so a week with no"
            " new row is worth a look; run health is the per-stream state the poller"
            " stamps every 15 minutes"
        ),
        state=StateSource(
            table="github_sync_state",
            updated_column="updated_at",
            status_column="status",
            error_column="error",
            # A search that got fewer rows than GitHub counted.
            attention_statuses=("action_required", "partial"),
        ),
        note=(
            "partial means a search or a history walk came back short of GitHub's own count"
            " (one second of commits over the search cap is compared by the rows PDW holds,"
            " which can include commits GitHub no longer shows); "
            "action_required means GitHub rejected a token in GITHUB_SOURCE_TOKENS —"
            " replace it on the Dagster deployment; the other credentials keep running"
        ),
        detector=SOURCE_UPSTREAM_HEALTH_VIEW,
    ),
    _source(
        "intelligence",
        "Intelligence Bots",
        cadence="every 5 min",
        transport=(
            "Dagster intelligence_sync → Intelligence /api/sql (bots, bot_turns, bot_messages, hosts, devbox_instances,"
            " transcript_entries for container or missing-file bot turns, and Channels: comms_*,"
            " bot_comms_settings)"
        ),
        data=7 * DAY,
        run=HOUR,
        basis=(
            "bots run scheduled routines and answer chat turns every week; run health is"
            " ops.intelligence_sync_state stamped every 5 minutes, and C11 compares newest"
            " upstream bot_turns.created_at against base_intelligence.bot_turns"
        ),
        state=StateSource(
            table="intelligence_sync_state",
            updated_column="updated_at",
            status_column="status",
            error_column="error",
            # Bots, turns and messages synced, but a Channels table did not.
            attention_statuses=("action_required", "partial"),
        ),
        detector=SOURCE_UPSTREAM_HEALTH_VIEW,
    ),
    _source(
        "hacker_news",
        "Hacker News",
        cadence="every 30 min",
        transport=(
            "Dagster hacker_news_sync → Firebase HN API for items, news.ycombinator.com"
            " list pages for favorites (public) and upvoted/hidden (published session)"
        ),
        data=2 * DAY,
        run=3 * HOUR,
        basis=(
            "every run re-lists the newest page of each list and re-reads live threads,"
            " so a healthy poller writes on every run; the 2-day data SLA is the run"
            " cadence with room for HN being unreachable, not a measured posting gap"
        ),
        state=StateSource(
            table="hacker_news_sync_state",
            updated_column="updated_at",
            status_column="status",
            error_column="error",
        ),
        note=(
            "action_required on the upvoted/hidden rows means the published"
            " news.ycombinator.com session answered a login page — re-publish it with"
            " `pdw hn publish-session`; the public lists and item walk keep running"
        ),
        exemption=(
            "every run re-lists the newest page of each list, so a successful run "
            "already is the comparison with the source"
        ),
    ),
    _source(
        "plaid",
        "Plaid finance",
        cadence="every 30 min",
        transport="Dagster plaid_finance_sync → Plaid API per linked Item",
        data=2 * DAY,
        run=2 * HOUR,
        state=StateSource(
            table="plaid_sync_state",
            updated_column="updated_at",
            status_column="status",
            error_column="error",
        ),
        note="action_required means an Item needs `pdw ingest plaid link` again",
        basis=(
            "transactions arrive irregularly, and 2d is tight on purpose: a quiet "
            "spell may read late before it is an outage; each Item is judged on its "
            "own in marts_ops.plaid_item_health"
        ),
        detector="marts_ops_plaid_item_health",
    ),
    _source(
        "simplefin",
        "SimpleFIN finance",
        cadence="hourly",
        transport="Dagster simplefin_finance_sync → SimpleFIN Bridge /accounts (every connected institution in one call)",
        # The bridge refreshes each institution about once a day, so a balance
        # legitimately sits a day old; the hourly run heartbeat is what says
        # the poll itself is alive.
        data=2 * DAY,
        run=3 * HOUR,
        state=StateSource(
            table="simplefin_sync_state",
            updated_column="updated_at",
            status_column="status",
            error_column="error",
            # `attention` is the bridge's own "connection needs attention"
            # message: data still flows for every other institution, and
            # the repair is a re-login inside the SimpleFIN Bridge.
            attention_statuses=("action_required", "attention"),
        ),
        note=(
            "action_required means the access URL was refused: claim a new setup token"
            " (`python -m personal_data_warehouse.simplefin_sync claim`) and set SIMPLEFIN_ACCESS_URL"
        ),
        basis=(
            "the bridge refreshes each institution about once a day, so 2d (late at 4d) "
            "is two missed refreshes; no gap history yet (one account row, added "
            "2026-10)"
        ),
        detector="marts_ops_simplefin_account_health",
    ),
    _source(
        "manual_finance",
        "Manual finance documents",
        cadence="manual upload",
        transport="`pdw ingest manual-finance <files>` → /ingest/manual-finance/* → Drive inbox",
        data=None,
        basis=(
            "no expectation: a document exists only when one is uploaded by hand, so a "
            "quiet month is not a fault"
        ),
        exemption=(
            "manual: a document exists only when one is uploaded, so nothing upstream "
            "exists to compare with"
        ),
    ),
    Pipeline(
        id="attachment_enrichment",
        label="Attachment & media enrichment",
        kind="enrichment",
        cadence="hourly per source",
        transport="Dagster gmail/whatsapp/imessage/photo enrichment assets → agent container",
        expected_data_interval=7 * DAY,
        expected_run_interval=None,
        data_basis="measured: 32,756 gaps, p95 0.01d, max 1.04d — 7d leaves ample headroom",
        note="one shared table for every source's extracted text, captions, and transcripts",
    ),
    Pipeline(
        id="google_drive_text_extraction",
        label="Drive text extraction",
        kind="enrichment",
        cadence="with each Drive sync",
        transport="Dagster google_drive_source_sync (inline extractors)",
        expected_data_interval=7 * DAY,
        expected_run_interval=None,
        data_basis="measured: 335 gaps, p95 0.83d, max 2.32d — 7d leaves ample headroom",
    ),
    Pipeline(
        id="voice_memo_transcription",
        label="Voice memo transcription",
        kind="enrichment",
        cadence="hourly",
        transport="Dagster apple_voice_memos_transcription → AssemblyAI",
        expected_data_interval=7 * DAY,
        expected_run_interval=None,
        data_basis=(
            "measured: 463 gaps, p95 1.61d, max 6.56d. It transcribes what the"
            " voice-memo uploader delivers, so its honest SLA is its input's, not"
            " its hourly schedule; the previous 30d could not reach 'late' inside"
            " two months"
        ),
        # The runs table is also this pipeline's failure record: a provider
        # rejection lands there as status='error' with the response text. On
        # 2026-08-27 every AssemblyAI call had returned 400 "account balance is
        # negative" for hours while this row read a quiet green -- 45
        # recordings across three sources untranscribed, attributed to a quiet
        # uploader. A retry that succeeds overwrites the error row, so the
        # failure clears itself the way it should.
        #
        # Only a PROVIDER failure is written as 'error'. A recording the
        # provider will never accept -- no speech, too short, not audio -- is
        # written as 'rejected', which stays terminal for the candidate query
        # but sits outside error_statuses. Without that split this row is red
        # permanently, because the count is over the whole table with no time
        # bound: production carried eleven impossible recordings going back to
        # 2026-05-01, so the row was ALREADY failing when the balance outage
        # arrived and the outage changed nothing.
        state=StateSource(
            table="apple_voice_memos_transcription_runs",
            updated_column="requested_at",
            status_column="status",
            error_column="error",
            # This is a history table, not a current-state one, so a failure
            # that has stopped being re-stamped is history. Seven days is well
            # past the sensor's cadence: a live provider outage re-stamps its
            # rows every run and stays inside the window, while the two
            # 2026-05-02 rows that no retry can ever reach fall out of it.
            error_window=timedelta(days=7),
        ),
    ),
    Pipeline(
        id="voice_memo_enrichment",
        label="Voice memo enrichment",
        kind="enrichment",
        cadence="hourly :17",
        transport="Dagster apple_voice_memos_enrichment → agent container",
        expected_data_interval=7 * DAY,
        expected_run_interval=None,
        data_basis=(
            "measured: 794 gaps, p95 0.71d, max 6.57d — same reasoning as"
            " voice_memo_transcription: it follows its input's cadence, not the clock"
        ),
        # The enrichments table is also this pass's failure record: an agent
        # run that raises lands as status='error' with the exception text,
        # keyed by recording and prompt version, and a later success on the
        # same key overwrites it. Audit 2026-08-28: this row read
        # run_status='unmonitored', so a pass whose every agent call failed
        # looked exactly like a fortnight with nothing to enrich.
        state=StateSource(
            table="apple_voice_memos_enrichments",
            updated_column="created_at",
            status_column="status",
            error_column="error",
            # History table, one row per (recording, prompt version): a failure
            # the candidate query has stopped retrying (max_error_attempts) is
            # history, not state. Same window as voice_memo_transcription.
            error_window=timedelta(days=7),
        ),
    ),
    Pipeline(
        id="screen_timelapse_enrichment",
        label="Screen timelapse descriptions",
        kind="enrichment",
        cadence="hourly :17 + backlog sensor",
        transport="Dagster screen_timelapse_enrichment → agent container",
        expected_data_interval=None,
        expected_run_interval=None,
        note=(
            "reads frames from the last SCREEN_TIMELAPSE_ENRICHMENT_LOOKBACK_HOURS (24 by"
            " default); a day with no screen in use writes nothing"
        ),
        # One reading per frame and prompt version, overwritten on retry: an
        # agent failure lands as status='error' with the exception text.
        state=StateSource(
            table="screen_timelapse_descriptions",
            updated_column="created_at",
            status_column="status",
            error_column="error",
            error_window=timedelta(days=7),
        ),
    ),
    Pipeline(
        id="voice_memo_continuity",
        label="Voice memo continuity",
        kind="enrichment",
        cadence="hourly :47 + backlog sensor",
        transport="Dagster voice_memo_continuity → agent container",
        # Usage-driven output: a judgment is written only when Zach records two
        # memos back to back. A 7d data-age SLA (late at 14 d with no new pair)
        # would often read late with the pass healthy, and no interval at all
        # read 'manual' while a candidate bug left pairs unjudged for weeks.
        # So data age only reads 'quiet', and the RUN is judged: every run
        # posts a heartbeat that reads error when a judgment or merge failed or
        # an eligible pair waited over 2 h with room to judge it
        # (voice_memo_continuity.CONTINUITY_STUCK_AFTER_SECONDS).
        expected_data_interval=7 * DAY,
        expected_run_interval=HOUR,
        data_basis=(
            "the newest back-to-back pair is often over 14 d old with the pass"
            " healthy, so a 7d late line would fire on a healthy pass."
            " Usage-driven: past 7d it reads 'quiet' and the run heartbeat is the detector"
        ),
        note=(
            "writes only when two recordings with speech sit back to back; the run"
            " heartbeat (ops.uploader_heartbeats, device dagster) reads error on a"
            " failed judgment or merge, or an eligible pair unjudged for over 2 h"
        ),
        state=_uploader_heartbeat("voice_memo_continuity"),
        freshness_escalates=False,
    ),
    Pipeline(
        id="manual_finance_extraction",
        label="Manual finance extraction",
        kind="enrichment",
        cadence="hourly :53",
        transport="Dagster manual_finance_extraction → agent container",
        expected_data_interval=None,
        expected_run_interval=None,
        note="only runs when a statement was uploaded",
    ),
    Pipeline(
        id="capital_one_alert_review",
        label="Capital One alert review",
        kind="enrichment",
        cadence="hourly :37",
        transport="Dagster capital_one_alert_review → agent container over the ledger",
        expected_data_interval=None,
        expected_run_interval=None,
        # Like receipts, a failed review writes no decision row, so the shared
        # agent-runs table is the only record a dead pass leaves.
        state=StateSource(
            table="agent_runs",
            updated_column="started_at",
            status_column="status",
            error_column="error",
            scope_column="task_type",
            # Must equal capital_one_alert_review.ALERT_REVIEW_TASK_TYPE.
            scope_value="capital_one_alert_review",
            error_window=timedelta(days=7),
            history_key_columns=(
                "task_type",
                "subject_id",
                "prompt_version",
                "input_sha256",
            ),
        ),
        note="only runs when an alert is unresolved two days after the purchase",
    ),
    Pipeline(
        id="receipt_enrichment",
        label="Receipt research",
        kind="enrichment",
        cadence="hourly :17",
        transport="Dagster receipt_enrichment → agent container over the ledger",
        expected_data_interval=7 * DAY,
        expected_run_interval=None,
        data_basis="measured: 528 gaps, p95 0.36d, max 1.58d — 7d leaves ample headroom",
        # A failed receipt agent run writes NO receipt row -- the transaction
        # is left for the next run to retry -- so the receipts table cannot be
        # this pass's failure record. The one durable trace of every attempt,
        # successful or not, is ops.ai_processing_agent_runs, which every
        # agent-backed pass shares; scoping to the receipt task_type is what
        # keeps a vision-model outage in another pass from colouring this row.
        # Audit 2026-08-28: run_status='unmonitored' here too.
        state=StateSource(
            table="agent_runs",
            updated_column="started_at",
            status_column="status",
            error_column="error",
            scope_column="task_type",
            # Must equal receipt_enrichment.RECEIPT_AGENT_TASK_TYPE; pinned by
            # test_receipt_heartbeat_reads_only_the_receipt_agents_runs.
            scope_value="receipt_transaction_match",
            # One row per agent run, never revisited: history, so windowed.
            error_window=timedelta(days=7),
            # A retry is the same work only when the subject and the exact
            # prompt/input identity agree.  A success for another transaction,
            # prompt revision, or changed input must not hide this failure.
            history_key_columns=(
                "task_type",
                "subject_id",
                "prompt_version",
                "input_sha256",
            ),
            history_model_column="model",
            history_model_hash_column="input_sha256",
        ),
        note="the heartbeat advances only when a transaction was due; idle hours are not runs",
    ),
    Pipeline(
        id="photo_identity",
        label="Photo identity & dedup",
        kind="derived",
        cadence="hourly :29",
        transport="Dagster photo_identity over every registered photo source",
        expected_data_interval=7 * DAY,
        expected_run_interval=None,
        data_basis="measured: 215 gaps, p95 0.71d, max 2.47d — 7d leaves ample headroom",
    ),
    Pipeline(
        id="slack_file_fingerprints",
        label="Slack image fingerprints",
        kind="derived",
        cadence="hourly :19",
        transport="Dagster slack_file_fingerprints -> files.slack.com, bounded slices",
        expected_data_interval=7 * DAY,
        expected_run_interval=None,
        data_basis="measured: 428 gaps, p95 0.04d, max 0.05d — 7d leaves ample headroom",
        note=(
            "walks a ~905k-image backlog newest-first in bounded slices; the link "
            "table is the cursor, so a slow backfill is normal rather than late"
        ),
    ),
    Pipeline(
        id="finance_ledger",
        label="Finance ledger",
        kind="derived",
        cadence="every 5 minutes",
        transport="Dagster finance_ledger over Plaid + manual_finance + Capital One email alerts",
        expected_data_interval=3 * HOUR,
        expected_run_interval=None,
        # The one pipeline where event time legitimately trails write time, and
        # the reason ``expected_event_interval`` exists as a separate number at
        # all. ``derived_finance.observations.as_of`` is a DATE: an observation
        # written at 15:40 is dated 00:00 that day, so newest_event_at is behind
        # last_write_at by up to a day *while working perfectly*. Judging it on
        # the 3h data interval reported 'late' on a healthy ledger — measured
        # against production 2026-08-23, newest_event_at was 15.8h old against a
        # 6h 'late' threshold. That is the false positive this override exists
        # to prevent; 2d keeps a genuinely frozen ledger detectable at 4d.
        expected_event_interval=2 * DAY,
        note="snapshots every live account's balance, so observations advance every run",
    ),
    Pipeline(
        id="timeline",
        label="Unified timeline",
        kind="derived",
        cadence="every 5 min",
        transport="Dagster timeline_sync over every adapter",
        expected_data_interval=30 * MINUTE,
        expected_run_interval=30 * MINUTE,
        state=StateSource(
            table="timeline_sync_state",
            updated_column="updated_at",
            error_column="last_error",
        ),
        note="timeline.events is too large to probe for writes; per-adapter sync state is the signal",
    ),
    Pipeline(
        id="search_index",
        label="Search index (chunks + embeddings)",
        kind="derived",
        cadence="chunks every 5 min; embeddings every 10 min",
        transport="Dagster search_chunks / search_chunk_embeddings over timeline.events",
        expected_data_interval=2 * HOUR,
        expected_run_interval=None,
        state=_health_view_verdict("marts_search_health", "updated_at"),
        note=(
            "chunks follow the timeline seq cursor; embeddings drain through the "
            "configured OpenAI-compatible endpoint and skip (not fail) while "
            "unconfigured or pre-pgvector"
        ),
    ),
    Pipeline(
        id="timeline_notifications", label="Timeline notifications", kind="internal",
        cadence="every 5 seconds", transport="transactional timeline outbox → app push worker",
        # The worker stamps last_run_at every five seconds, but the collector
        # reads it every ten minutes; a one-minute SLA read late or stale
        # between nearly every pair of snapshots (2026-09-30). Ten minutes is
        # the shortest interval the collector can honestly judge.
        expected_data_interval=None, expected_run_interval=10 * MINUTE,
        state=StateSource(table="notification_state", updated_column="last_run_at",
                          status_column="status", error_column="error"),
        note="optional experiment; marts_ops.notification_health distinguishes paused from stale",
    ),
    Pipeline(
        # `slack` reads ok while messages write, which is how the users walk
        # went 14 days without finishing (2026-11-10..23) unseen. This row reads
        # only the stamp a walk writes when it reaches the end of users.list.
        id="slack_users",
        label="Slack workspace users",
        kind="internal",
        cadence="daily 08:11 UTC, a 3 h resumable slice; a full pass about every two runs",
        transport="Dagster slack_workspace_user_sync → Slack users.list, cursor in ops.slack_sync_state",
        # Every daily run re-stamps the users it walks; the finished-pass run
        # interval below is the tighter check, so writes are judged looser.
        expected_data_interval=3 * DAY,
        data_basis="a daily job that writes users on every run; 3d puts late at 6d, behind the 4d finished-pass check",
        # 253k users at ~200 per 14 s is ~4.9 h of walking: two daily slices.
        # Late (2x) at four days without a finished pass.
        expected_run_interval=2 * DAY,
        state=StateSource(
            table="slack_sync_state",
            updated_column="updated_at",
            status_column="status",
            error_column="error",
            scope_column="object_type",
            # personal_data_warehouse.slack_sync.SLACK_USER_LIST_PASS_STATE_TYPE
            scope_value="user_list_pass",
        ),
        note="a run that stops at its budget or is killed resumes from the users.list cursor (object_type user_list)",
    ),
    Pipeline(
        id="mcp_proxy",
        label="MCP connections",
        kind="internal",
        cadence="every 5 minutes",
        transport="Go app periodic upstream MCP tool discovery",
        expected_data_interval=None,
        expected_run_interval=timedelta(minutes=10),
        state=_uploader_heartbeat("mcp_proxy"),
        note="App sweep heartbeat includes partial discovery failures; per-connection discovery status and last success are on /connections. No source content is ingested.",
    ),
    Pipeline(
        id="upstream_mutations",
        label="Upstream mutations",
        kind="internal",
        cadence="on demand",
        transport="MCP propose_mutation → review UI → Dagster upstream_mutations worker",
        expected_data_interval=None,
        expected_run_interval=None,
    ),
    Pipeline(
        id="enrichment_agent",
        label="Enrichment agent runs",
        kind="internal",
        cadence="on demand",
        transport="agent container invocations logged by every enrichment pipeline",
        expected_data_interval=None,
        expected_run_interval=None,
    ),
    Pipeline(
        # The collector is a pipeline like any other, and it watches itself: if
        # this row is stale, every other row on the dashboard is measured from an
        # old snapshot (which the views also flag as 'unknown').
        id="pipeline_health",
        label="Pipeline freshness collector",
        kind="internal",
        cadence="every 10 min",
        transport="Dagster pipeline_health asset over every registered table",
        expected_data_interval=30 * MINUTE,
        expected_run_interval=None,
    ),
    Pipeline(
        id="agent_usage",
        label="Agent usage (contract C3)",
        kind="internal",
        cadence="daily 04:23",
        transport="Dagster agent_usage asset over marts_ai_conversations.events",
        expected_data_interval=2 * DAY,
        expected_run_interval=None,
        data_basis="a daily asset; 2d puts late at 4d, so one missed run is not an alarm",
        note="are agents starting at the timeline and scoping by tier; measured, not asserted",
    ),
    Pipeline(
        id="search_benchmark",
        label="Search benchmark (contract C8)",
        kind="internal",
        cadence="weekly Monday 05:17",
        transport="Dagster search_benchmark asset → app /api/tools/search → ops.search_benchmark_runs",
        expected_data_interval=8 * DAY,
        expected_run_interval=None,
        data_basis="a weekly asset; 8d puts late at 16d, so one missed week is late and two are stale",
        note="p50/p90 latency over fixed probes and MRR over private.search_benchmark_labels",
    ),
    Pipeline(
        id="priority_benchmark",
        label="Priority benchmark (contract C2)",
        kind="internal",
        cadence="daily 05:37 UTC",
        transport="Dagster priority_benchmark asset → private labels → ops.priority_benchmark_results",
        expected_data_interval=2 * DAY,
        expected_run_interval=None,
        data_basis="a daily measurement; one missed day is tolerated, while the correctness mart expires results after seven days",
        note="unpublished labels leave the mart failing and the scheduled asset skips without retrying",
    ),
    Pipeline(
        id="answer_benchmark",
        label="Answer benchmark",
        kind="internal",
        cadence="weekly Tuesday 06:17 UTC",
        transport="managed agent with only pdw → app /api/tools → ops.answer_benchmark_runs",
        expected_data_interval=8 * DAY,
        expected_run_interval=None,
        data_basis="a weekly asset; 8d permits the weekly cadence; the answer mart separately detects no run in ten days",
        note="real past questions graded on answer, cited source, PDW calls and time; marts_ops.answer_benchmark judges staleness",
    ),
    Pipeline(
        id="google_reconciliation",
        label="Google counts vs PDW (contract C29)",
        kind="internal",
        cadence="weekly Sunday 10:23 UTC",
        transport=(
            "Dagster google_reconciliation asset → Gmail, Calendar and Drive list calls"
            " → ops.google_reconciliation"
        ),
        expected_data_interval=8 * DAY,
        expected_run_interval=None,
        data_basis="a weekly asset; 8d puts late at 16d, so one missed week is late and two are stale",
        # Every run is kept, so only each scope's newest row is its state.
        state=replace(
            _health_view_verdict("marts_google_reconciliation", "finished_at"),
            error_column="status_reason",
            attention_statuses=("attention", "incomplete"),
            history_key_columns=("source", "account", "calendar_id"),
        ),
        note=(
            "attention: a listing was not complete, or an item is on one side only;"
            " GOOGLE_RECONCILIATION_ENABLED=0 turns it off"
        ),
    ),
    Pipeline(
        id="search_requests",
        label="Search request timings (contract C6)",
        kind="internal",
        cadence="every search, plus a ten-minute writer heartbeat",
        transport=(
            "app search tool → background writer (app/internal/server/search_timings.go)"
            " → ops.search_request_timings"
        ),
        expected_data_interval=DAY,
        expected_run_interval=30 * MINUTE,
        state=StateSource(
            table="search_request_timing_state",
            updated_column="ticked_at",
            status_column="status",
            error_column="error",
            attention_statuses=("dropped",),
        ),
        # Searches stop when nobody searches: a quiet night is not an outage.
        # The writer's own heartbeat (one row, refreshed every ten minutes
        # whatever the traffic) is the detector: 'error' when an insert or its
        # DDL fails, 'dropped' when the queue overflowed, late when it stopped.
        freshness_escalates=False,
        note=(
            "one row per search (timings and host pressure, never the query text),"
            " pruned after 30 days by the pipeline_health asset"
        ),
    ),
    Pipeline(
        id="uploader_heartbeats",
        label="Uploader run heartbeats",
        kind="internal",
        cadence="every uploader run",
        transport="bin/_pdw-upload-lib.sh → POST /ingest/heartbeat → ops.uploader_heartbeats",
        expected_data_interval=30 * MINUTE,
        expected_run_interval=None,
        note=(
            "one row per (pipeline, device); each uploader pipeline reads its own"
            " rows as its run heartbeat, this row says whether ANY device is reporting,"
            " and fails while a device's pdw refuses to install a release"
        ),
        state=replace(_uploader_heartbeat(UPDATER_HEARTBEAT_PIPELINE), error_window=UPDATER_REFUSAL_WINDOW),
    ),
    Pipeline(
        # Separate from pipeline_health on purpose: this one costs a sequential
        # scan of every unique index's heap under the size ceiling (~2 GB of
        # reads on the production shape), which is a daily amount of work, not a
        # ten-minutely one. Folding it into the freshness collector would either
        # make that collector expensive or make this check useless.
        id="collation_health",
        label="Collation drift & index integrity",
        kind="internal",
        cadence="daily 09:41",
        transport="Dagster collation_health asset over pg_database/pg_collation + unique indexes",
        expected_data_interval=2 * DAY,
        expected_run_interval=None,
        data_basis="a daily asset; 2d puts late at 4d, so one missed run is not an alarm",
        # Failing findings only: the missing collation baseline is a permanent
        # `attention` row that would otherwise pin this pipeline amber forever.
        # Corruption (data_checksums, amcheck, duplicate keys) is `failing`.
        state=_health_view_verdict("marts_collation_health", "collected_at", count_attention=False),
        note=(
            "this database has NO collation baseline (datcollversion is NULL) and"
            " REFRESH COLLATION VERSION cannot create one, so Postgres will never"
            " warn; the duplicate-key probe is corroboration only and cannot see a"
            " mis-ordered index that has no duplicates — amcheck can"
        ),
    ),
    Pipeline(
        # Written by the pgBackRest loop INSIDE the Postgres container. Nothing
        # else can: the Dagster collector runs in a different container and
        # cannot shell out to pgbackrest, which is exactly why backups appeared
        # in no health surface until 2026-08-26 -- production reported
        # `status: error (no valid backups)` for a day while WAL archiving kept
        # working, every pipeline read green, and the loop logged "backup
        # failed" every six hours where nothing escalated it.
        id="pgbackrest",
        label="Backups (pgBackRest)",
        kind="internal",
        cadence="backup loop every 6h",
        transport="pgBackRest backup loop in the Postgres container -> ops.pgbackrest_health",
        expected_data_interval=DAY,
        state=_health_view_verdict("marts_pgbackrest_health", "collected_at"),
        expected_run_interval=None,
        data_basis=(
            "the loop wakes every 6h (PDW_PGBACKREST_BACKUP_INTERVAL_SECONDS=21600) and writes a"
            " row every wake, so 1d puts late at 2d — four missed wakes, not one"
        ),
        note=(
            "status here is about whether a RESTORABLE BACKUP EXISTS, which is not the same"
            " question as whether WAL is shipping: archiving stayed perfectly healthy through"
            " the 2026-08-25 outage and you cannot restore from WAL alone. A backup you have"
            " not restored is a hypothesis"
        ),
    ),
)


def _data(pipeline_id: str, written_at: str | None, event_at: str | None = None, note: str = "") -> TableFreshness:
    return TableFreshness(
        pipeline=pipeline_id, role="data", written_at=written_at, event_at=event_at, note=note
    )


def _support(pipeline_id: str, written_at: str | None, event_at: str | None = None, note: str = "") -> TableFreshness:
    return TableFreshness(
        pipeline=pipeline_id, role="support", written_at=written_at, event_at=event_at, note=note
    )


def _state(pipeline_id: str, written_at: str | None, note: str = "") -> TableFreshness:
    return TableFreshness(pipeline=pipeline_id, role="state", written_at=written_at, note=note)


# Every warehouse table (POSTGRES_TABLES plus the raw-DDL control-plane tables)
# must appear here; tests/test_pipeline_health.py fails the suite otherwise.
TABLE_PIPELINES: dict[str, TableFreshness] = {
    # Gmail
    "gmail_messages": _data("gmail", "synced_at", "internal_date"),
    "gmail_attachments": _support("gmail", "synced_at", "internal_date"),
    "gmail_sync_state": _state("gmail", "updated_at", "per-account history-id cursor"),
    "gmail_labels": _data("gmail_settings", "synced_at"),
    "gmail_filters": _data("gmail_settings", "synced_at"),
    "gmail_settings_sync_state": _state("gmail_settings", "updated_at", "per-account snapshot status and error"),
    # Google Calendar
    "calendar_events": _data("google_calendar", "synced_at", "start_at"),
    "calendar_sync_state": _state("google_calendar", "updated_at"),
    # Contacts
    "contact_cards": _data("google_contacts", "synced_at", "source_updated_at"),
    "contact_sync_state": _state("google_contacts", "updated_at"),
    "apple_contact_cards": _data("apple_contacts", "synced_at", "source_updated_at"),
    "browser_history_visits": _data("browser_history", "synced_at", "visited_at"),
    "screen_timelapse_screenshots": _data("screen_timelapse", "ingested_at", "captured_at"),
    "screen_timelapse_accessibility_trees": _data(
        "screen_timelapse", "ingested_at", "captured_at"
    ),
    "screen_timelapse_descriptions": _data("screen_timelapse_enrichment", "created_at", "captured_at"),
    "feed_items": _support("feed", "updated_at", "created_at", "cards agents push"),
    "feed_events": _data("feed", "received_at", "occurred_at"),
    "feed_item_versions": _support("feed", "changed_at", None, "card history written by a trigger"),
    # Google Drive
    "google_drive_files": _data("google_drive", "ingested_at", "modified_time"),
    "google_drive_sync_state": _state("google_drive", "updated_at"),
    "google_drive_file_texts": _data("google_drive_text_extraction", "extracted_at", "source_modified_time"),
    # Slack
    "slack_messages": _data("slack", "synced_at", "message_datetime"),
    "slack_files": _data("slack", "synced_at", "created_at"),
    "slack_message_reactions": _support("slack", "synced_at", note="too large to probe unindexed"),
    "slack_sessions": _state(
        "slack", "updated_at", "pasted web session (xoxc token + `d` cookie) for reviewed Slack writes"
    ),
    "slack_teams": _support("slack", "synced_at"),
    "slack_account_identities": _support("slack", "synced_at"),
    # Its own pipeline: the users walk is judged by finishing, not by messages.
    "slack_users": _data("slack_users", "synced_at"),
    "slack_conversations": _support("slack", "synced_at"),
    "slack_conversation_members": _support("slack", "synced_at"),
    "slack_conversation_stats": _support("slack", "updated_at", "latest_message_at"),
    "slack_account_state_item_rows": _support("slack", "synced_at", "latest_activity_at"),
    "slack_sync_state": _state("slack", "updated_at", "per-object cursors and errors"),
    "slack_file_fingerprints": _data(
        "slack_file_fingerprints",
        "updated_at",
        note="file -> content sha link; the hash itself lives in media_fingerprints",
    ),
    # Apple Messages
    "apple_messages": _data("apple_messages", "ingested_at", "message_at"),
    "apple_message_attachments": _support("apple_messages", "ingested_at"),
    "apple_message_handles": _support("apple_messages", "ingested_at"),
    "apple_message_chats": _support("apple_messages", "ingested_at", "last_read_message_at"),
    "apple_message_chat_handles": _support("apple_messages", "ingested_at"),
    "apple_message_chat_messages": _support("apple_messages", "ingested_at"),
    # WhatsApp
    "whatsapp_messages": _data("whatsapp", "ingested_at", "message_at"),
    "whatsapp_media_items": _support("whatsapp", "ingested_at", "message_at"),
    "whatsapp_chats": _support("whatsapp", "ingested_at", "last_message_at"),
    "whatsapp_chat_participants": _support("whatsapp", "ingested_at"),
    "whatsapp_contacts": _support("whatsapp", "ingested_at"),
    "whatsapp_client_sessions": _state("whatsapp", "updated_at", "linked-device session snapshot"),
    # Apple Notes
    "apple_note_revisions": _data("apple_notes", "ingested_at", "modified_at"),
    "apple_notes": _support("apple_notes", "ingested_at", "modified_at", "current note state"),
    "apple_note_attachments": _support("apple_notes", "ingested_at"),
    # Voice memos
    "apple_voice_memos_files": _data("apple_voice_memos", "ingested_at", "recorded_at"),
    "apple_voice_memos_transcription_runs": _data("voice_memo_transcription", "requested_at"),
    "apple_voice_memos_transcript_segments": _support("voice_memo_transcription", "created_at"),
    "audio_transcripts": _support(
        "voice_memo_transcription", "created_at", note="per-sha transcript store every transcribing pass shares"
    ),
    "apple_voice_memos_enrichments": _data("voice_memo_enrichment", "created_at", "start_at"),
    "voice_memo_continuity_judgments": _data("voice_memo_continuity", "created_at"),
    "voice_memo_session_enrichments": _support("voice_memo_continuity", "created_at"),
    # Alice
    "alice_voice_recordings": _data("alice_voice_recordings", "ingested_at", "recorded_at"),
    "google_recorder_recordings": _data("google_recorder", "ingested_at", "recorded_at"),
    "android_call_recordings_recordings": _data("android_call_recordings", "ingested_at", "recorded_at"),
    "android_voicemails_voicemails": _data("android_voicemails", "ingested_at", "recorded_at"),
    # Android notifications
    "android_notification_events": _data("android_notifications", "synced_at", "event_at"),
    # Android messages
    "android_messages": _data("android_messages", "synced_at", "message_at"),
    "android_message_attachments": _support("android_messages", "ingested_at"),
    # Android screen time
    "android_location_samples": _data("android_location", "synced_at", "measured_at"),
    "android_screen_time_events": _data("android_screen_time", "synced_at", "event_at"),
    "android_screen_time_daily_usage": _support("android_screen_time", "synced_at"),
    "openwhoop_hr_samples": _data(
        "openwhoop",
        "synced_at",
        "sample_at",
        note="about one row a second while the strap is connected (~86k a day), with "
        "openwhoop_hr_samples_sample_at_idx leading on sample_at so the event-time probe stays cheap",
    ),
    "openwhoop_daily_cycles": _support(
        "openwhoop", "synced_at", "start_at", note="the app's own day estimates, re-sent as they change"
    ),
    "openwhoop_activities": _support(
        "openwhoop", "synced_at", "start_at", note="the app's activities, re-sent as they change"
    ),
    "openwhoop_raw_ble_frames": _support(
        "openwhoop",
        "synced_at",
        "received_at",
        note="raw strap frames (~110k a day) sent with the samples; the hr_samples row carries the pipeline's freshness",
    ),
    "openwhoop_strap_events": _support(
        "openwhoop", "synced_at", "event_at", note="wrist, battery and link events, a few a day"
    ),
    # Scans
    "scan_documents": _data("scans", "synced_at", "scanned_at"),
    "alice_voice_recording_artifacts": _support("alice_voice_recordings", "ingested_at"),
    "alice_voice_recordings_sync_state": _state("alice_voice_recordings", "updated_at"),
    # Photos
    "apple_photos_files": _data("apple_photos", "ingested_at", "captured_at"),
    "android_photos_files": _data("android_photos", "ingested_at", "captured_at"),
    "mac_screenshots_files": _data("mac_screenshots", "ingested_at", "captured_at"),
    "photo_assets": _data("photo_identity", "updated_at", "capture_ts"),
    "photo_asset_files": _support("photo_identity", "created_at"),
    "media_fingerprints": _support("photo_identity", "created_at", note="perceptual-hash cache"),
    # AI conversation sources
    "claude_code_events": _data("claude_code", "ingested_at", "occurred_at"),
    "codex_events": _data("codex", "ingested_at", "occurred_at"),
    "openclaw_events": _data("openclaw", "ingested_at", "occurred_at"),
    "pi_events": _data("pi", "ingested_at", "occurred_at"),
    "muse_code_events": _data("muse_code", "ingested_at", "occurred_at"),
    "argon_events": _data("argon", "ingested_at", "occurred_at"),
    "muse_events": _data("muse", "ingested_at", "occurred_at"),
    "muse_files": _data("muse", "ingested_at", "modified_at"),
    "claude_duet_events": _data("claude_duet", "ingested_at", "occurred_at"),
    "claude_duet_channels": _data("claude_duet", "ingested_at", "last_event_at"),
    "claude_duet_tasks": _data("claude_duet", "ingested_at", "updated_at"),
    "claude_duet_artifacts": _data("claude_duet", "ingested_at", "updated_at"),
    "claude_duet_sessions": _data("claude_duet", "ingested_at", "last_event_at"),
    "claude_duet_routines": _data("claude_duet", "ingested_at", "updated_at"),
    "claude_duet_versions": _data("claude_duet", "ingested_at", "recorded_at"),
    "claude_duet_files": _data("claude_duet", "ingested_at", "created_at"),
    "claude_duet_checks": _state("claude_duet", "checked_at"),
    "claude_duet_credentials": _state("claude_duet", "updated_at"),
    "claude_duet_sync_state": _state("claude_duet", "updated_at"),
    "claude_desktop_events": _data("claude_desktop", "ingested_at", "occurred_at"),
    "claude_desktop_credentials": _state("claude_desktop", "updated_at", "pushed claude.ai session key"),
    "claude_desktop_conversation_state": _state("claude_desktop", "last_synced_at"),
    "chatgpt_events": _data("chatgpt", "ingested_at", "occurred_at"),
    "chatgpt_sessions": _state("chatgpt", "updated_at", "published chatgpt.com session"),
    "chatgpt_conversation_sync": _state("chatgpt", "synced_at"),
    # Written by triggers on every agent source's event table (the row's
    # last_ingested_at is its newest event's), so its rows are only as fresh
    # as those tables; marts_ai_conversations.sessions is judged on all nine
    # through MART_VIEW_TRIGGER_INPUTS.
    "ai_conversation_session_rollups": _support(
        "claude_code",
        "last_ingested_at",
        "started_at",
        note="per-session roll-up of every agent source, recomputed by triggers on their event tables",
    ),
    # A build marker, not a heartbeat: no written column, so it can never
    # make an agent source look alive (same as search_schema_state).
    "ai_conversation_session_rollup_state": _state(
        "timeline", None, "version of the last full build of derived_ai_conversations.sessions"
    ),
    # WHOOP
    "comma_routes": _data("comma", "synced_at", "start_at"),
    "comma_devices": _support("comma", "synced_at", note="current device and totals, refreshed every poll"),
    "comma_sync_state": _state("comma", "updated_at"),
    "comma_route_points": _support("comma", "synced_at", "recorded_at", note="1 Hz GPS track of each drive"),
    "comma_route_segments": _support("comma", "synced_at", note="segments whose GPS track is stored"),
    "resideo_thermostat_readings": _data("resideo", "synced_at", "observed_at"),
    "resideo_thermostats": _support("resideo", "synced_at", note="current state, refreshed every poll"),
    "resideo_sync_state": _state("resideo", "updated_at"),
    "resideo_oauth_tokens": _state("resideo", "updated_at", "rotating OAuth credential"),
    "whoop_cycles": _data("whoop", "synced_at", "start_at"),
    "whoop_recoveries": _data("whoop", "synced_at", "created_at"),
    "whoop_sleeps": _data("whoop", "synced_at", "start_at"),
    "whoop_workouts": _data("whoop", "synced_at", "start_at"),
    "whoop_profiles": _support("whoop", "synced_at"),
    "whoop_body_measurements": _support("whoop", "synced_at"),
    "whoop_sync_state": _state("whoop", "updated_at"),
    "whoop_oauth_tokens": _state("whoop", "updated_at", "rotating OAuth credential"),
    # WHOOP private API. A separate pipeline from `whoop`, deliberately: it has
    # its own credential (a captured browser session, not the OAuth app) and
    # its own cadence, so one of them dying must not be hidden by the other
    # still writing. The cycle/sleep/recovery/workout tables here duplicate the
    # public ones at higher resolution, so they are still `data` — this
    # pipeline going quiet is a real outage even though base_whoop keeps
    # filling.
    # Hacker News
    "github_commits": _data("github", "synced_at", "authored_at"),
    "github_issues": _data("github", "synced_at", "created_at"),
    "github_comments": _data("github", "synced_at", "created_at"),
    "github_events": _data("github", "synced_at", "created_at"),
    "github_sync_state": _state("github", "updated_at"),
    "intelligence_bots": _support("intelligence", "ingested_at", note="bot metadata snapshot"),
    "intelligence_devboxes": _support("intelligence", "ingested_at", note="burst dev box lifecycle"),
    "intelligence_hosts": _support("intelligence", "ingested_at", note="host lifecycle and first agent activity"),
    "intelligence_run_agent_transcripts": _support("intelligence", "ingested_at", note="container transcript inventory"),
    "intelligence_bot_turns": _data("intelligence", "ingested_at", "created_at"),
    "intelligence_bot_messages": _data("intelligence", "ingested_at", "created_at"),
    # Channels can be quiet for weeks: support, so its age never colours the
    # pipeline. A table that cannot be read shows in intelligence_sync_state.
    "intelligence_comms_messages": _support(
        "intelligence", "ingested_at", "created_at", note="Channels messages; written only when one is new or changed"
    ),
    "intelligence_comms_topics": _support("intelligence", "ingested_at", "last_message_at", note="Channels topics"),
    "intelligence_comms_channels": _support("intelligence", "ingested_at", "created_at", note="Channels"),
    "intelligence_comms_reactions": _support("intelligence", "ingested_at", "created_at", note="Channels reactions"),
    "intelligence_comms_reads": _support("intelligence", "ingested_at", "updated_at", note="Channels read marks"),
    "intelligence_bot_comms_settings": _support(
        "intelligence", "ingested_at", "updated_at", note="Channels switch, one row per account"
    ),
    "intelligence_events": _data("intelligence", "ingested_at", "occurred_at"),
    "intelligence_sync_state": _state("intelligence", "updated_at"),
    "hacker_news_items": _data("hacker_news", "synced_at", "posted_at"),
    "hacker_news_user_items": _data("hacker_news", "synced_at"),
    "x_posts": _data("x", "synced_at", "created_at"),
    "x_user_posts": _data("x", "synced_at"),
    "x_followers": _data("x", "synced_at"),
    "x_follower_events": _data("x", "synced_at", "occurred_at"),
    "x_notifications": _data("x", "synced_at", "occurred_at"),
    "x_post_engagements": _data("x", "synced_at", "occurred_at"),
    "x_post_metric_snapshots": _data("x", "synced_at", "observed_at"),
    "hacker_news_profile": _support("hacker_news", "synced_at", note="profile snapshot"),
    "hacker_news_sync_state": _state("hacker_news", "updated_at"),
    "hacker_news_sessions": _state(
        "hacker_news", "updated_at", "published news.ycombinator.com session cookie"
    ),
    "whoop_private_cycles": _data("whoop_private", "synced_at", "start_at"),
    "whoop_private_sleeps": _data("whoop_private", "synced_at", "start_at"),
    "whoop_private_recoveries": _data(
        "whoop_private",
        "synced_at",
        "created_at",
        note="a recovery has no span of its own; it is scored against the cycle that precedes it",
    ),
    "whoop_private_workouts": _data("whoop_private", "synced_at", "start_at"),
    "whoop_private_sleep_events": _data("whoop_private", "synced_at", "started_at"),
    "whoop_private_heart_rate_samples": _data(
        "whoop_private",
        "synced_at",
        "sample_at",
        note="the one per-6-second series, every hour of every day: ~14,400 rows a day, "
        "with whoop_private_heart_rate_samples_time_idx leading on sample_at so the event-time "
        "probe stays cheap as the heap grows",
    ),
    "whoop_private_heart_rate_seconds": _support(
        "whoop_private",
        None,
        "sample_at",
        note="one-second history and the hours the strap's series misses; quiet by design once the "
        "backfill is done. When each hour was fetched is in whoop_private_heart_rate_second_hours",
    ),
    "whoop_private_heart_rate_second_hours": _support(
        "whoop_private", "fetched_at", "hour_at", note="one row per hour judged for the one-second series"
    ),
    "whoop_private_journal_entries": _data("whoop_private", "synced_at", "day"),
    "whoop_private_documents": _data(
        "whoop_private",
        "synced_at",
        "collected_at",
        note="Tier-2 UI payloads kept as raw_json; collected_at is when the page was fetched",
    ),
    "whoop_private_stress_samples": _data(
        "whoop_private",
        "synced_at",
        "sample_at",
        note="per-minute WHOOP Stress Monitor series extracted from stress documents, "
        "with whoop_private_stress_samples_time_idx leading on sample_at",
    ),
    "whoop_private_sports": _support("whoop_private", "synced_at", note="sport catalog"),
    "whoop_private_healthspan_weeks": _data(
        "whoop_private",
        "synced_at",
        "week_start",
        note="one row per weekly Healthspan update; the current week is re-fetched every run",
    ),
    "whoop_private_healthspan_contributors": _support(
        "whoop_private", "synced_at", "week_start", note="the contributors behind each Healthspan week"
    ),
    "whoop_private_lab_results": _support(
        "whoop_private",
        "synced_at",
        "tested_at",
        note="Advanced Labs results; refreshed daily, and a new row only lands when a test does",
    ),
    "whoop_private_coach_messages": _support(
        "whoop_private",
        "synced_at",
        "conversation_started_at",
        note="WHOOP Coach chat history; quiet whenever Zach does not open the coach",
    ),
    "whoop_private_sync_state": _state("whoop_private", "updated_at"),
    "whoop_private_unserved_days": _state(
        "whoop_private", "asked_at", "days WHOOP had nothing for when a catch-up asked again"
    ),
    "whoop_private_sessions": _state(
        "whoop_private", "updated_at", "rotating browser-session credential (24h access, 30d refresh)"
    ),
    # Plaid
    "plaid_transactions": _data("plaid", "synced_at", "posted_at"),
    "plaid_investment_transactions": _data("plaid", "synced_at", "transaction_at"),
    "plaid_accounts": _data("plaid", "synced_at", note="authoritative balance snapshot"),
    "plaid_investment_holdings": _data("plaid", "synced_at"),
    "plaid_liabilities": _data("plaid", "synced_at"),
    "plaid_items": _support("plaid", "synced_at", "linked_at"),
    "plaid_investment_securities": _support("plaid", "synced_at"),
    "plaid_sync_state": _state("plaid", "updated_at", "per-item/product cursor, status, and error"),
    "plaid_item_tokens": _state("plaid", "updated_at", "private access tokens"),
    # SimpleFIN
    "simplefin_transactions": _data("simplefin", "synced_at", "posted_at"),
    "simplefin_accounts": _data("simplefin", "synced_at", note="balance snapshot; balance_at is the bridge's own stamp"),
    "simplefin_holdings": _data("simplefin", "synced_at"),
    "simplefin_sync_state": _state("simplefin", "updated_at", "per-account window cursor, status, and error"),
    # Manual finance documents
    "manual_finance_documents": _data("manual_finance", "ingested_at", "file_modified_at"),
    "manual_finance_extractions": _data("manual_finance_extraction", "created_at", "ai_processed_at"),
    # Finance ledger
    "finance_observations": _data("finance_ledger", "observed_at", "as_of"),
    "finance_transactions": _data("finance_ledger", "created_at", "posted_at"),
    "finance_accounts": _support("finance_ledger", "updated_at"),
    "finance_account_links": _support("finance_ledger", "created_at", note="identity resolution audit"),
    "finance_transaction_links": _support("finance_ledger", "created_at"),
    "finance_security_transactions": _data("finance_ledger", "created_at", "trade_date"),
    "finance_security_transaction_links": _support("finance_ledger", "created_at"),
    "finance_tax_lots": _support("finance_ledger", "created_at", note="FIFO reduction of the trade ledger"),
    "receipt_transaction_receipts": _data("receipt_enrichment", "updated_at", "purchased_at"),
    "finance_alert_reviews": _data("capital_one_alert_review", "updated_at", "last_attempt_at"),
    # Shared attachment/media enrichment
    "file_attachment_enrichments": _data("attachment_enrichment", "updated_at", "ai_processed_at"),
    "gmail_attachment_backfill_state": _state("attachment_enrichment", "updated_at"),
    # Timeline
    "timeline_events": _data(
        "timeline",
        "updated_at",
        "occurred_at",
        "43M rows and no updated_at index: writes are read from timeline_sync_state instead",
    ),
    "timeline_sync_state": _state("timeline", "updated_at", "per-adapter cursors, run time, and errors"),
    "timeline_gmail_correspondents": _support("timeline", "refreshed_at"),
    # The search interface belongs to the timeline layer (timeline.search_text
    # lives beside timeline.events), so its DDL-signature marker is timeline
    # state rather than a pipeline of its own.
    "search_schema_state": _state("timeline", None, "search DDL signature marker; carries no timestamp"),
    # Derived search-retrieval layer (search_index.py)
    "search_chunks": _data("search_index", "built_at", "occurred_at"),
    "search_chunk_embeddings": _support(
        "search_index",
        "embedded_at",
        note="embedding coverage lags chunks by design; staleness here must not page while unconfigured",
    ),
    # The semantic leg's read surface: one row per (chunk, model) carrying the
    # filter columns, kept in step with chunks and embeddings by triggers.
    # No write column of its own; chunks and embeddings carry the freshness.
    **{
        table: _support(
            "search_index",
            None,
            note="trigger-maintained from search_chunks + search_chunk_embeddings",
        )
        for table in (
            "search_chunk_vectors",
            "search_chunk_vectors_gmail",
            "search_chunk_vectors_slack",
            "search_chunk_vectors_slack_file",
            "search_chunk_vectors_other",
        )
    },
    "search_chunk_sync_state": _state("search_index", "updated_at", "timeline seq watermark"),
    "search_health": _state(
        "search_index", "updated_at", "first-class chunk and embedding convergence facts"
    ),
    # Upstream mutations
    "upstream_mutations": _data("upstream_mutations", "updated_at", "created_at"),
    "upstream_mutation_requests": _data("upstream_mutations", "updated_at", "created_at"),
    "upstream_mutation_events": _support("upstream_mutations", "created_at"),
    "upstream_mutation_request_events": _support("upstream_mutations", "created_at"),
    "upstream_mutation_browser_changes": _support("upstream_mutations", "recorded_at"),
    "notification_state": _state("timeline_notifications", "last_run_at", "notification delivery instrumentation"),
    "notification_events": _data("timeline_notifications", "created_at", "event_ts", "notification delivery instrumentation"),
    "notification_deliveries": _state("timeline_notifications", "updated_at", "notification delivery instrumentation"),
    "web_push_devices": _state("timeline_notifications", "updated_at", "notification delivery instrumentation"),
    "notification_mutes": _state("timeline_notifications", "updated_at", "notification delivery instrumentation"),
    "intelligence_watch_state": _state("timeline_notifications", "updated_at", "the app's watch on Intelligence; written only while its setting is on"),
    "mcp_connections": _data("mcp_proxy", "updated_at", note="encrypted owner-managed connection configuration; not an event source"),
    "onepassword_connections": _state("mcp_proxy", "updated_at", "encrypted owner-managed 1Password Service Account connections; not an event source"),
    "app_access_tokens": _state("mcp_proxy", "updated_at", "hashed issued bearer tokens and cli_authorize codes, written by the app on issue, use and revoke"),
    "external_feed_items": _state("mcp_proxy", "recorded_at", "bounded outgoing projections refreshed on authenticated pulls; source freshness is measured by the source pipelines"),
    "push_devices": _state("upstream_mutations", "updated_at", "iOS app devices registered for push notifications"),
    "mutation_policies": _state("upstream_mutations", "created_at", "versioned auto-approval policies; a change is a new row"),
    "mutation_policy_grants": _state("upstream_mutations", "updated_at", "per-token grants on mutation policies"),
    "mutation_policy_evaluations": _state("upstream_mutations", "evaluated_at", "policy decisions on proposals and at claim time"),
    "mutation_policy_settings": _state("upstream_mutations", "updated_at", "the auto-approval kill switch"),
    "mutation_approval_tokens": _state("upstream_mutations", "updated_at", "temporary mutation approval tokens, written by the app on request, withdraw, decision, claim, use and revoke"),
    "mutation_approval_token_uses": _state("upstream_mutations", "created_at", "every approval token attempt, allowed or refused"),
    "mutation_approval_token_inline_attempts": _state("upstream_mutations", "created_at", "refused approval token authentications, inline decisions, and request withdrawals/supersessions"),
    "mutation_approval_token_secrets": _state("upstream_mutations", "updated_at", "hashed approval token claim secrets and tokens"),
    "automatic_text_blocks": _state("upstream_mutations", "updated_at", "per-recipient opt-out stop blocks and reviewer clearances for automatic texts"),
    # This snapshot itself
    "pipeline_health": _data("pipeline_health", "collected_at"),
    "pipeline_table_freshness": _support("pipeline_health", "collected_at"),
    "mart_view_health": _support(
        "pipeline_health",
        "collected_at",
        note="level 2: the marts_* read interface, measured on inputs rather than a stamped column",
    ),
    "collation_health": _data(
        "collation_health",
        "collected_at",
        note="collation baselines, duplicate-key corroboration, and scheduled amcheck",
    ),
    "uploader_heartbeats": _data("uploader_heartbeats", "updated_at", "ran_at"),
    "uploader_heartbeat_history": _state("uploader_heartbeats", "recorded_at", "30-day check-in history of uploader heartbeats"),
    # C11 evidence, written by each source's own collector (and the app for
    # device uploaders) and judged live by marts_ops.source_upstream_health,
    # which the pipeline_health collector folds into sla_detector_status.
    "source_upstream_observations": _state(
        "pipeline_health", "updated_at", note="each source's own newest item, per scope (C11)"
    ),
    "google_reconciliation": _data(
        "google_reconciliation", "finished_at", note="counts and dates at Google against PDW, per weekly run"
    ),
    "search_request_timings": _data("search_requests", "occurred_at", "occurred_at"),
    "script_runs": _support("agent_usage", "occurred_at", "occurred_at", note="traffic-dependent script telemetry; no calls is not a collector outage"),
    "search_request_timing_state": _state("search_requests", "ticked_at"),
    "timeline_priority_mix": _support("pipeline_health", "collected_at", note="per-source tier mix, last 7 days"),
    "screen_self_audit": _support("pipeline_health", "collected_at", note="daily screenshot-vs-self audit runs"),
    "priority_benchmark_labels": _support("priority_benchmark", "updated_at", note="private label file mirror"),
    "priority_benchmark_results": _data("priority_benchmark", "collected_at"),
    "agent_usage": _data("agent_usage", "collected_at", "newest_session_at"),
    "agent_usage_daily": _data("agent_usage", "collected_at"),
    "agent_failure_shapes": _data("agent_usage", "collected_at", "last_failed_at"),
    "search_benchmark_runs": _data("search_benchmark", "collected_at"),
    "search_benchmark_history": _support(
        "search_benchmark", "collected_at", note="append-only benchmark trend"
    ),
    "search_benchmark_labels": _support("search_benchmark", "updated_at", note="private labels; a mirror of the published file"),
    "answer_benchmark_runs": _data("answer_benchmark", "collected_at"),
    "answer_benchmark_results": _support(
        "answer_benchmark", "completed_at", note="private per-question answers and grades"
    ),
    "answer_benchmark_questions": _support(
        "answer_benchmark", "updated_at", note="private questions; a mirror of the published file"
    ),
    "pgbackrest_health": _data(
        "pgbackrest",
        "collected_at",
        note="does a restorable backup exist, and is WAL still shipping",
    ),
    # The warehouse's own enrichment agent
    "agent_runs": _data("enrichment_agent", "started_at", "started_at"),
    "agent_run_events": _support("enrichment_agent", "created_at"),
    "agent_run_tool_calls": _support("enrichment_agent", "started_at"),
    "agent_claims": _support("enrichment_agent", "claimed_at"),
}


_PIPELINES_BY_ID = {entry.id: entry for entry in PIPELINES}


def pipeline(pipeline_id: str) -> Pipeline:
    try:
        return _PIPELINES_BY_ID[pipeline_id]
    except KeyError as exc:
        raise KeyError(f"unknown pipeline {pipeline_id!r}") from exc


def pipeline_tables(pipeline_id: str, *, role: str | None = None) -> tuple[str, ...]:
    return tuple(
        table
        for table, coverage in TABLE_PIPELINES.items()
        if coverage.pipeline == pipeline_id and (role is None or coverage.role == role)
    )


@dataclass
class TableSnapshot:
    """One probed table, as written to ``ops.pipeline_table_freshness``."""

    table_id: str
    pipeline: str
    role: str
    layer: str
    table_schema: str
    table_name: str
    written_at_column: str
    event_at_column: str
    last_write_at: datetime | None
    newest_event_at: datetime | None
    row_estimate: int
    byte_size: int
    probe_status: str
    probe_detail: str
    probe_ms: int
    note: str


@dataclass
class PipelineSnapshot:
    """One pipeline's roll-up, as written to ``ops.pipeline_health``."""

    pipeline: str
    label: str
    kind: str
    cadence: str
    transport: str
    note: str
    data_basis: str
    expected_data_interval_seconds: int
    expected_run_interval_seconds: int
    expected_event_interval_seconds: int
    #: 1 when the pipeline declares ``freshness_escalates=False``.
    freshness_informational: int
    last_write_at: datetime | None
    newest_event_at: datetime | None
    last_run_at: datetime | None
    #: How many ``data`` tables actually yielded an event timestamp. Zero with a
    #: nonzero expected_event_interval means the event columns exist but were
    #: too expensive to probe — "unmeasured", which the view must not render as
    #: "no data has ever arrived".
    event_tables_probed: int
    row_estimate: int
    byte_size: int
    table_count: int
    tables_probed: int
    tables_skipped: int
    state_table: str
    state_rows: int
    state_error_rows: int
    state_attention_rows: int
    last_error: str
    last_error_at: datetime | None
    #: C11: the source's own detector, its worst status at collection time,
    #: or the stated reason there is none.
    sla_detector: str = ""
    sla_detector_status: str = ""
    #: Why, in the detector's own words, where it gives a reason.
    sla_detector_reason: str = ""
    sla_exemption: str = ""
    #: 1 when the pipeline declares ``quiet_when_upstream_agrees``.
    freshness_quiet_when_upstream_agrees: int = 0


@dataclass(frozen=True)
class PriorityMixSnapshot:
    """One (source, priority) cell of the last seven days of timeline.events.

    Facts only: the counts and the newest event. ``marts_ops.timeline_priority_mix``
    derives the share and the verdict, so a stale snapshot reads ``unknown``.
    """

    source: str
    priority: str
    events_7d: int
    events_1d: int
    newest_event_at: datetime | None


#: The tier-mix aggregate walks seven days of timeline.events through the
#: (occurred_at) index -- ~200k rows in production, ~1-3s. A bloated week must not
#: stretch the ten-minute collection, so it gets its own bound and a failure
#: keeps the previous snapshot rather than blanking the surface.
PRIORITY_MIX_STATEMENT_TIMEOUT_MS = 30_000


@dataclass
class MartViewSnapshot:
    """One probed ``marts_*`` view, as written to ``ops.mart_view_health``.

    Facts only, exactly like the table snapshot: what the view reads, whether
    it currently returns a row, how its definition hashes, and how fresh the
    stalest thing it reads is. The verdict is derived at read time by
    ``marts_ops.mart_view_health``, so a snapshot that stops refreshing reports
    ``unknown`` rather than yesterday's green.
    """

    view_id: str
    domain: str
    view_schema: str
    view_name: str
    #: Logical ids of the base TABLES this view reads, transitively through any
    #: intermediate views. Resolved from pg_depend, never hand-maintained.
    input_tables: list[str]
    #: The pipelines those tables belong to — what actually gets judged.
    input_pipelines: list[str]
    input_count: int
    #: The input pipeline furthest past its own SLA, and the numbers needed to
    #: re-derive that judgement live.
    stalest_pipeline: str
    stalest_pipeline_at: datetime | None
    stalest_pipeline_expected_seconds: int
    inputs_unmeasured: int
    has_rows: int
    definition_sha256: str
    #: When THIS definition sha was first observed. A change resets it, which is
    #: how a silent redefinition becomes visible.
    first_seen_at: datetime | None
    probe_status: str
    probe_detail: str
    probe_ms: int
    note: str


def _real(value: datetime | None) -> datetime | None:
    """Collapse the warehouse's epoch sentinel to a real absence."""
    if value is None:
        return None
    if isinstance(value, datetime):
        moment = value if value.tzinfo else value.replace(tzinfo=UTC)
        return None if moment <= EPOCH_GUARD else moment
    # DATE columns (finance as_of, receipt purchased_at) come back as dates.
    stamp = datetime(value.year, value.month, value.day, tzinfo=UTC)
    return None if stamp <= EPOCH_GUARD else stamp


def _newest(*values: datetime | None) -> datetime | None:
    real = [value for value in (_real(value) for value in values) if value is not None]
    return max(real) if real else None


class PipelineHealthCollector:
    """Probes every registered table and writes the freshness snapshot.

    One collection is: one catalog read for sizes, one for index leading
    columns, then a bounded ``max()`` probe per (table, column) the catalog says
    is cheap, then two upserts. Nothing here mutates source data.
    """

    def __init__(self, warehouse, *, now: Any = None) -> None:
        self._warehouse = warehouse
        self._now = now or (lambda: datetime.now(tz=UTC))
        #: Each detector view is read once per collection, then filtered.
        self._detector_rows: dict[str, list[tuple[str, str, str]]] | None = None
        self._without_a_page: set[tuple[str, str]] = set()

    # -- collection --------------------------------------------------------

    def collect(self) -> tuple[list[PipelineSnapshot], list[TableSnapshot]]:
        self._detector_rows = None
        stats = self._relation_stats()
        indexed = self._indexed_leading_columns()
        # The cost guard above keeps probes cheap in the expected case; the
        # timeout is the backstop for the unexpected one (a bloated index, a
        # concurrent rewrite holding pages hostage). A probe that trips it is
        # recorded as a timeout instead of stretching the collection window.
        with self._probe_budget(PROBE_STATEMENT_TIMEOUT_MS):
            self._advance_source_upstream_pending()
            tables = [
                self._probe_table(table_id, coverage, stats, indexed)
                for table_id, coverage in sorted(TABLE_PIPELINES.items())
            ]
            by_pipeline: dict[str, list[TableSnapshot]] = {}
            for snapshot in tables:
                by_pipeline.setdefault(snapshot.pipeline, []).append(snapshot)
            pipelines = [
                self._roll_up(entry, by_pipeline.get(entry.id, [])) for entry in PIPELINES
            ]
        return pipelines, tables

    def collect_marts(
        self, pipelines: Sequence[PipelineSnapshot], tables: Sequence[TableSnapshot]
    ) -> list[MartViewSnapshot]:
        """Measure every ``marts_*`` view against the snapshot just taken.

        Takes the pipeline and table snapshots rather than re-reading them, so a
        view's input freshness is measured at the same instant as its inputs' —
        a roll-up assembled from two different collections could report a view
        as staler than anything it reads.
        """
        by_table = {snapshot.table_id: snapshot for snapshot in tables}
        by_pipeline = {snapshot.pipeline: snapshot for snapshot in pipelines}
        inputs = self._view_input_tables()
        definitions = self._view_definitions()
        previous = self._previous_definition_shas()
        now = self._now()
        with self._probe_budget(MART_PROBE_STATEMENT_TIMEOUT_MS):
            return [
                self._probe_mart_view(
                    view_id, by_table, by_pipeline, inputs, definitions, previous, now
                )
                for view_id in mart_view_ids()
            ]

    def collect_priority_mix(self) -> list[PriorityMixSnapshot] | None:
        """Count the last seven days of timeline.events per (source, tier).

        Returns None when the aggregate could not run (timeout, missing table),
        so the caller keeps the previous snapshot: a blank surface would read
        as "every source is unclassified-free", which is the opposite of what a
        failed measurement means.
        """
        sql = """
            SELECT source, priority::text AS priority,
                   count(*)::bigint AS events_7d,
                   count(*) FILTER (WHERE occurred_at >= now() - interval '1 day')::bigint AS events_1d,
                   max(occurred_at) AS newest_event_at
            FROM @timeline_events
            WHERE occurred_at >= now() - interval '7 days'
              AND occurred_at <= now()
            GROUP BY source, priority
        """
        try:
            with self._probe_budget(PRIORITY_MIX_STATEMENT_TIMEOUT_MS):
                rows = self._warehouse._query_dicts(sql)
        except psycopg2.Error as error:
            logger.warning("timeline priority mix aggregate failed: %s", error)
            return None
        return [
            PriorityMixSnapshot(
                source=str(row["source"]),
                priority=str(row["priority"]),
                events_7d=int(row["events_7d"] or 0),
                events_1d=int(row["events_1d"] or 0),
                newest_event_at=row["newest_event_at"],
            )
            for row in rows
        ]

    def run_all(
        self,
    ) -> tuple[list[PipelineSnapshot], list[TableSnapshot], list[MartViewSnapshot]]:
        """Collect and persist everything this collector measures.

        One ``collected_at`` for every snapshot, so the views' staleness
        guard applies to the whole dashboard at once rather than letting one
        surface silently outlive another.
        """
        pipelines, tables = self.collect()
        marts = self.collect_marts(pipelines, tables)
        mix = self.collect_priority_mix()
        collected_at = self._now()
        self._warehouse.write_pipeline_health(pipelines, tables, collected_at=collected_at)
        self._warehouse.write_mart_view_health(marts, collected_at=collected_at)
        if mix is not None:
            self._warehouse.write_timeline_priority_mix(mix, collected_at=collected_at)
        self.collect_screen_self_audit(collected_at)
        return pipelines, tables, marts

    def collect_screen_self_audit(self, now: datetime) -> None:
        """Record the daily screenshot-vs-self audit when one is due.

        A failure keeps the previous runs: the mart reads ``unknown`` once the
        newest run is stale, which is what a missing measurement means.
        """
        try:
            with self._probe_budget(PRIORITY_MIX_STATEMENT_TIMEOUT_MS):
                run_screen_self_audit(self._warehouse, now=now)
        except psycopg2.Error as error:
            logger.warning("screen self audit failed: %s", error)

    def run(self) -> tuple[list[PipelineSnapshot], list[TableSnapshot]]:
        """Collect and persist the pipelines and their tables alone."""
        pipelines, tables = self.collect()
        self._warehouse.write_pipeline_health(pipelines, tables, collected_at=self._now())
        return pipelines, tables

    @contextmanager
    def _probe_budget(self, milliseconds: int):
        self._warehouse._raw_command(f"SET statement_timeout = {int(milliseconds)}")
        try:
            yield
        finally:
            self._warehouse._raw_command("SET statement_timeout = DEFAULT")

    # -- catalog reads -----------------------------------------------------

    def _relation_stats(self) -> dict[tuple[str, str], tuple[int, int]]:
        rows = self._warehouse._query(
            """
            SELECT n.nspname, c.relname, c.reltuples, pg_total_relation_size(c.oid),
                   c.relkind = 'r' AND pg_relation_size(c.oid) = 0
            FROM pg_class AS c
            INNER JOIN pg_namespace AS n ON n.oid = c.relnamespace
            WHERE n.nspname = ANY(%s) AND c.relkind IN ('r', 'p')
            """,
            (self._warehouse.physical_schema_names(include_hidden=True),),
        )
        # 'p' is a partitioned parent (search_chunk_vectors): it exists but
        # stores nothing itself; its partitions are probed as their own rows.
        # reltuples is -1 on a table that has never been analyzed.
        self._without_a_page = {(schema, name) for schema, name, _, _, no_page in rows if no_page}
        return {
            (schema, name): (max(0, int(tuples)), int(size or 0))
            for schema, name, tuples, size, _ in rows
        }

    def _indexed_leading_columns(self) -> set[tuple[str, str, str]]:
        """(schema, table, column) triples an index can serve ``max()`` from.

        Only the leading key column counts: a backward scan of
        ``(session_id, seq)`` cannot answer ``max(seq)`` cheaply.
        """
        rows = self._warehouse._query(
            """
            SELECT n.nspname, c.relname, a.attname
            FROM pg_index AS i
            INNER JOIN pg_class AS c ON c.oid = i.indrelid
            INNER JOIN pg_namespace AS n ON n.oid = c.relnamespace
            INNER JOIN pg_attribute AS a
              ON a.attrelid = c.oid AND a.attnum = i.indkey[0]
            WHERE n.nspname = ANY(%s) AND i.indisvalid
            """,
            (self._warehouse.physical_schema_names(include_hidden=True),),
        )
        return {(schema, table, column) for schema, table, column in rows}

    # -- mart (view) catalog reads ----------------------------------------

    def _relation_dependencies(self) -> dict[tuple[str, str], set[tuple[str, str, str]]]:
        """Direct relation-level dependencies of every view in our schemas.

        ``pg_depend`` records a view's dependencies against its ``pg_rewrite``
        rule, not against the view relation, which is why the join goes through
        ``pg_rewrite``. Column-level rows are collapsed to the relation and the
        view's dependency on itself is dropped, leaving one edge per
        (view, relation it reads).
        """
        rows = self._warehouse._query(
            """
            SELECT vn.nspname, vc.relname, dn.nspname, dc.relname, dc.relkind
            FROM pg_rewrite AS r
            INNER JOIN pg_class AS vc ON vc.oid = r.ev_class
            INNER JOIN pg_namespace AS vn ON vn.oid = vc.relnamespace
            INNER JOIN pg_depend AS d
              ON d.objid = r.oid
             AND d.classid = 'pg_rewrite'::regclass
             AND d.refclassid = 'pg_class'::regclass
            INNER JOIN pg_class AS dc ON dc.oid = d.refobjid
            INNER JOIN pg_namespace AS dn ON dn.oid = dc.relnamespace
            WHERE vc.relkind = 'v'
              AND vn.nspname = ANY(%s)
              AND d.refobjid <> r.ev_class
            """,
            (self._warehouse.physical_schema_names(include_hidden=True),),
        )
        edges: dict[tuple[str, str], set[tuple[str, str, str]]] = {}
        for view_schema, view_name, dep_schema, dep_name, dep_kind in rows:
            edges.setdefault((view_schema, view_name), set()).add(
                (dep_schema, dep_name, dep_kind)
            )
        return edges

    def _view_input_tables(self) -> dict[tuple[str, str], list[str]]:
        """Resolve each view to the logical ids of the base tables it reads.

        Views read views (``marts_finance.net_worth`` reads
        ``marts_derived_finance.accounts``), so the edges are closed
        transitively down to relkind 'r'. The transitive closure is done here
        rather than in a recursive CTE because it has to terminate on a cycle —
        Postgres permits mutually recursive views — and a visited set is the
        clearest way to say that.
        """
        edges = self._relation_dependencies()
        physical_to_logical = {
            (rel.with_namespace(self._warehouse.schema_namespace).schema, rel.name): logical
            for logical, rel in CANONICAL_RELATIONS.items()
            if logical in TABLE_PIPELINES
        }

        def resolve(start: tuple[str, str]) -> list[str]:
            seen: set[tuple[str, str]] = set()
            queue = [start]
            found: set[str] = set()
            while queue:
                node = queue.pop()
                if node in seen:
                    continue
                seen.add(node)
                for dep_schema, dep_name, dep_kind in edges.get(node, ()):
                    if dep_kind == "v":
                        queue.append((dep_schema, dep_name))
                        continue
                    logical = physical_to_logical.get((dep_schema, dep_name))
                    if logical is not None:
                        found.add(logical)
                        found.update(MART_VIEW_TRIGGER_INPUTS.get(logical, ()))
            return sorted(found)

        return {view: resolve(view) for view in edges}

    def _view_definitions(self) -> dict[tuple[str, str], str]:
        rows = self._warehouse._query(
            """
            SELECT n.nspname, c.relname, pg_get_viewdef(c.oid, true)
            FROM pg_class AS c
            INNER JOIN pg_namespace AS n ON n.oid = c.relnamespace
            WHERE c.relkind = 'v' AND n.nspname = ANY(%s)
            """,
            (self._warehouse.physical_schema_names(include_hidden=True),),
        )
        return {(schema, name): definition or "" for schema, name, definition in rows}

    def _previous_definition_shas(self) -> dict[str, tuple[str, datetime | None]]:
        """The last collection's definition hash per view, to detect a change.

        A first collection (or a database that predates the table) simply has
        no history, which is treated as "this definition was first seen now"
        rather than as a change — an empty table must not report the whole
        marts layer as freshly redefined.
        """
        try:
            rows = self._warehouse._query(
                "SELECT view_id, definition_sha256, first_seen_at FROM @mart_view_health"
            )
        except psycopg2.Error as error:
            logger.info("no previous mart definition hashes: %s", error)
            return {}
        return {view_id: (sha or "", _real(seen)) for view_id, sha, seen in rows}

    # -- probes ------------------------------------------------------------

    def _probe_table(
        self,
        table_id: str,
        coverage: TableFreshness,
        stats: dict[tuple[str, str], tuple[int, int]],
        indexed: set[tuple[str, str, str]],
    ) -> TableSnapshot:
        relation = canonical_relation(table_id).with_namespace(self._warehouse.schema_namespace)
        key = (relation.schema, relation.name)
        row_estimate, byte_size = stats.get(key, (0, 0))
        snapshot = TableSnapshot(
            table_id=table_id,
            pipeline=coverage.pipeline,
            role=coverage.role,
            table_schema=relation.schema,
            table_name=relation.name,
            written_at_column=coverage.written_at or "",
            event_at_column=coverage.event_at or "",
            layer=CATALOG.object(table_id).layer,
            last_write_at=None,
            newest_event_at=None,
            row_estimate=row_estimate,
            byte_size=byte_size,
            probe_status=PROBE_OK,
            probe_detail="",
            probe_ms=0,
            note=coverage.note,
        )
        if key not in stats:
            snapshot.probe_status = PROBE_MISSING
            snapshot.probe_detail = "relation does not exist in this database"
            return snapshot
        if coverage.written_at is None and coverage.event_at is None:
            snapshot.probe_status = PROBE_NO_TIMESTAMP
            snapshot.probe_detail = coverage.note or "table carries no timestamp column"
            return snapshot

        if key in self._without_a_page:  # it holds no row, so there is no newest one to ask for
            snapshot.probe_status = PROBE_EMPTY
            return snapshot

        started = time.monotonic()
        statuses: list[str] = []
        details: list[str] = []
        for column, assign, cap_to_now in (
            (coverage.written_at, "last_write_at", False),
            # Event time is capped at now(): the timeline legitimately holds
            # calendar events years in the future, and "newest data we hold"
            # must not read as 2038. An index still serves the capped max as a
            # backward scan from now().
            (coverage.event_at, "newest_event_at", True),
        ):
            if not column:
                continue
            probeable, reason = self._probeable(
                relation.schema, relation.name, column, byte_size, indexed
            )
            if not probeable:
                statuses.append(PROBE_SKIPPED_UNINDEXED)
                details.append(f"{column}: {reason}")
                continue
            value, status, detail = self._max_timestamp(
                relation.schema, relation.name, column, cap_to_now=cap_to_now
            )
            statuses.append(status)
            if detail:
                details.append(f"{column}: {detail}")
            setattr(snapshot, assign, value)
        snapshot.probe_ms = int((time.monotonic() - started) * 1000)
        snapshot.probe_detail = "; ".join(details)
        snapshot.probe_status = _worst_probe_status(statuses)
        if snapshot.probe_status == PROBE_OK and row_estimate == 0 and snapshot.last_write_at is None:
            snapshot.probe_status = PROBE_EMPTY
        return snapshot

    def _probe_mart_view(
        self,
        view_id: str,
        by_table: dict[str, TableSnapshot],
        by_pipeline: dict[str, PipelineSnapshot],
        inputs: dict[tuple[str, str], list[str]],
        definitions: dict[tuple[str, str], str],
        previous: dict[str, tuple[str, datetime | None]],
        now: datetime,
    ) -> MartViewSnapshot:
        obj = CATALOG.object(view_id)
        relation = canonical_relation(view_id).with_namespace(self._warehouse.schema_namespace)
        key = (relation.schema, relation.name)
        input_tables = inputs.get(key, [])
        definition = definitions.get(key)
        snapshot = MartViewSnapshot(
            view_id=view_id,
            domain=obj.domain,
            view_schema=relation.schema,
            view_name=relation.name,
            input_tables=input_tables,
            input_pipelines=[],
            input_count=len(input_tables),
            stalest_pipeline="",
            stalest_pipeline_at=None,
            stalest_pipeline_expected_seconds=0,
            inputs_unmeasured=0,
            has_rows=0,
            definition_sha256="",
            first_seen_at=None,
            probe_status=PROBE_OK,
            probe_detail="",
            probe_ms=0,
            note=obj.comment or "",
        )
        if definition is None:
            snapshot.probe_status = PROBE_MISSING
            snapshot.probe_detail = "view does not exist in this database"
            return snapshot

        snapshot.definition_sha256 = hashlib.sha256(definition.encode("utf-8")).hexdigest()
        seen_before = previous.get(view_id)
        if seen_before is not None and seen_before[0] == snapshot.definition_sha256:
            snapshot.first_seen_at = seen_before[1] or now
        else:
            snapshot.first_seen_at = now

        self._roll_up_inputs(snapshot, by_table, by_pipeline)

        if view_id in EXPENSIVE_MART_VIEWS:
            snapshot.probe_status = PROBE_SKIPPED_EXPENSIVE
            snapshot.probe_detail = (
                "declared too expensive to probe every collection; input freshness "
                "and definition drift still apply"
            )
            return snapshot

        started = time.monotonic()
        sql = f"SELECT 1 FROM {_ident(relation.schema)}.{_ident(relation.name)} LIMIT 1"
        try:
            rows = self._warehouse._query(sql)
        except psycopg2.errors.QueryCanceled as error:
            snapshot.probe_status = PROBE_TIMEOUT
            snapshot.probe_detail = _one_line(str(error))[:500]
        except psycopg2.Error as error:
            snapshot.probe_status = PROBE_ERROR
            snapshot.probe_detail = _one_line(str(error))[:500]
        else:
            snapshot.has_rows = 1 if rows else 0
            snapshot.probe_status = PROBE_OK if rows else PROBE_EMPTY
        snapshot.probe_ms = int((time.monotonic() - started) * 1000)
        return snapshot

    def _roll_up_inputs(
        self,
        snapshot: MartViewSnapshot,
        by_table: dict[str, TableSnapshot],
        by_pipeline: dict[str, PipelineSnapshot],
    ) -> None:
        """Pick the input PIPELINE furthest past its own SLA.

        Two decisions here, both of which were measured against production
        before being made:

        **Judge per pipeline, not per table.** The registry declares an SLA per
        pipeline and the pipeline's own freshness is a ``max()`` over its data
        tables — deliberately, because a pipeline is not broken just because one
        of its tables is quiet. Judging an individual input table against its
        pipeline's SLA breaks that: measured 2026-08-23, it reported four marts
        'stale' because ``derived_finance.transactions`` was 1.1 days old
        against ``finance_ledger``'s three-hour interval, while the ledger was
        writing balance observations every half hour exactly as designed. Those
        are false positives, and a monitoring change that cries wolf is worse
        than the gap it closes. So a mart can never be more broken than the
        pipelines feeding it; the *per-table* detail lives in
        ``marts_ops.table_freshness``, which is where to look when a quiet table
        inside a healthy pipeline is the question.

        **Rank by age relative to SLA, not by raw age.**
        ``marts_ai_conversations.events`` reads six agent sources whose
        expectations differ by an order of magnitude, so "oldest" would
        permanently nominate whichever source is legitimately the quietest
        instead of the one actually misbehaving. The interval is stored beside
        the timestamp so the view re-derives the verdict at read time rather
        than trusting a stored one.

        ``state`` tables are excluded: a cursor's write time is the pipeline's
        heartbeat, not the freshness of anything the mart shows.
        """
        pipelines: list[str] = []
        for table_id in snapshot.input_tables:
            table = by_table.get(table_id)
            if table is None or table.role == "state":
                continue
            if table.pipeline not in pipelines:
                pipelines.append(table.pipeline)
        snapshot.input_pipelines = sorted(pipelines)

        worst_ratio = -1.0
        unmeasured = 0
        for pipeline_id in snapshot.input_pipelines:
            entry = by_pipeline.get(pipeline_id)
            expected = entry.expected_data_interval_seconds if entry else 0
            written = entry.last_write_at if entry else None
            if entry is not None and entry.freshness_informational:
                # Its silence is Zach not using it, never the verdict, so it
                # must not be nominated as the stalest input either.
                continue
            if written is None or expected <= 0:
                unmeasured += 1
                continue
            ratio = (self._now() - written).total_seconds() / expected
            if ratio > worst_ratio:
                worst_ratio = ratio
                snapshot.stalest_pipeline = pipeline_id
                snapshot.stalest_pipeline_at = written
                snapshot.stalest_pipeline_expected_seconds = expected
        snapshot.inputs_unmeasured = unmeasured

    def _probeable(
        self,
        schema: str,
        table: str,
        column: str,
        byte_size: int,
        indexed: set[tuple[str, str, str]],
    ) -> tuple[bool, str]:
        if (schema, table, column) in indexed:
            return True, ""
        if byte_size <= PROBE_MAX_UNINDEXED_BYTES:
            return True, ""
        return False, (
            f"no index leads with it and the relation is {byte_size // (1024 * 1024)} MiB"
        )

    def _max_timestamp(
        self, schema: str, table: str, column: str, *, cap_to_now: bool = False
    ) -> tuple[datetime | None, str, str]:
        where = f" WHERE {_ident(column)} <= now()" if cap_to_now else ""
        sql = (
            f"SELECT max({_ident(column)})::timestamptz "
            f"FROM {_ident(schema)}.{_ident(table)}{where}"
        )
        try:
            rows = self._warehouse._query(sql)
        except psycopg2.errors.QueryCanceled as error:
            return None, PROBE_TIMEOUT, _one_line(str(error))
        except psycopg2.Error as error:
            return None, PROBE_ERROR, _one_line(str(error))
        value = rows[0][0] if rows else None
        return _real(value), PROBE_OK, ""

    # -- roll-up -----------------------------------------------------------

    def _roll_up(self, entry: Pipeline, tables: Sequence[TableSnapshot]) -> PipelineSnapshot:
        data_tables = [table for table in tables if table.role == "data"]
        state_tables = [table for table in tables if table.role == "state"]
        state = self._state_aggregate(entry)
        detector_status, detector_reason = self._detector_verdict(entry)
        # Event time is only judgeable where a data table actually declares an
        # event column. Where none does (the freshness collector's own snapshot,
        # the Slack fingerprint link table), the expectation is recorded as
        # zero — "not monitored" — rather than left to read as "no data has ever
        # arrived", which is a different and much louder claim.
        event_columns = [table for table in data_tables if table.event_at_column]
        expected_event = _seconds(entry.event_interval) if event_columns else 0
        snapshot = PipelineSnapshot(
            pipeline=entry.id,
            label=entry.label,
            kind=entry.kind,
            cadence=entry.cadence,
            transport=entry.transport,
            note=entry.note,
            data_basis=entry.data_basis,
            expected_data_interval_seconds=_seconds(entry.expected_data_interval),
            expected_run_interval_seconds=_seconds(entry.expected_run_interval),
            expected_event_interval_seconds=expected_event,
            freshness_informational=0 if entry.freshness_escalates else 1,
            last_write_at=_newest(*(table.last_write_at for table in data_tables)),
            newest_event_at=_newest(*(table.newest_event_at for table in data_tables)),
            last_run_at=_newest(
                state.get("last_run_at"), *(table.last_write_at for table in state_tables)
            ),
            event_tables_probed=sum(
                1 for table in event_columns if table.newest_event_at is not None
            ),
            row_estimate=sum(table.row_estimate for table in data_tables),
            byte_size=sum(table.byte_size for table in tables),
            table_count=len(tables),
            tables_probed=sum(
                1 for table in tables if table.probe_status in {PROBE_OK, PROBE_EMPTY}
            ),
            tables_skipped=sum(
                1
                for table in tables
                if table.probe_status
                in {PROBE_SKIPPED_UNINDEXED, PROBE_TIMEOUT, PROBE_ERROR, PROBE_MISSING}
            ),
            state_table=entry.state.table if entry.state else "",
            state_rows=int(state.get("rows", 0) or 0),
            state_error_rows=int(state.get("error_rows", 0) or 0),
            state_attention_rows=int(state.get("attention_rows", 0) or 0),
            last_error=str(state.get("last_error", "") or ""),
            last_error_at=_real(state.get("last_error_at")),
            sla_detector=_detector_relation(entry.detector),
            sla_detector_status=blind_detector_status(
                detector_status,
                state_error_rows=int(state.get("error_rows", 0) or 0),
                state_attention_rows=int(state.get("attention_rows", 0) or 0),
            ),
            sla_detector_reason=detector_reason,
            sla_exemption=entry.sla_exemption,
            freshness_quiet_when_upstream_agrees=1 if entry.quiet_when_upstream_agrees else 0,
        )
        if entry.id == "screen_timelapse":
            self._apply_screen_timelapse_device_freshness(snapshot)
        if entry.id == "android_notifications":
            self._apply_android_system_log_silence(snapshot)
        if entry.id == "muse":
            self._apply_muse_partial_source(snapshot)
        if entry.id == "whoop_private":
            self._apply_whoop_private_login(snapshot, expiry_grace=entry.expected_run_interval)
        return snapshot

    def _advance_source_upstream_pending(self) -> None:
        """Carry each source's oldest unlanded item before the detectors are read."""
        try:
            self._warehouse.advance_source_upstream_pending()
        except psycopg2.Error as error:
            # The view appears with the first ensure that sees every input
            # table; until then there is nothing to carry.
            logger.warning("source upstream pending advance failed: %s", error)

    def _detector_verdict(self, entry: Pipeline) -> tuple[str, str]:
        """The worst status the pipeline's own C11 detector reports right now, and why.

        A detector view with a ``pipeline`` or ``source`` column is shared by
        several sources and is read for this pipeline's rows only. No rows, or
        a view that cannot be read, is ``unknown``: a detector that says
        nothing is not evidence of health.
        """
        if not entry.detector:
            return "", ""
        if self._detector_rows is None:
            self._detector_rows = {}
        if entry.detector not in self._detector_rows:
            scope = DETECTOR_SCOPE_COLUMNS.get(entry.detector)
            select = f"{scope}::text AS scope" if scope else "''::text AS scope"
            # Not every view gives a reason per row, or says what the row is
            # about; to_jsonb reads both where they exist and NULL elsewhere.
            row_json = "to_jsonb(detector)"
            # Already inside collect()'s probe budget: nesting it would reset
            # statement_timeout to the default for every probe after this one.
            try:
                rows = self._warehouse._query_dicts(
                    f"SELECT {select}, status::text AS status,"
                    f" COALESCE({row_json} ->> 'scope', {row_json} ->> 'device') AS part,"
                    f" {row_json} ->> 'status_reason' AS reason"
                    f" FROM @{entry.detector} AS detector"
                )
            except psycopg2.Error as error:
                logger.warning("source detector %s unreadable: %s", entry.detector, error)
                rows = []
            self._detector_rows[entry.detector] = [
                (
                    str(row["scope"] or ""),
                    str(row["status"] or "unknown"),
                    ": ".join(filter(None, (row["part"], row["reason"]))) if row["reason"] else "",
                )
                for row in rows
            ]
        scope = DETECTOR_SCOPE_COLUMNS.get(entry.detector)
        verdicts = [
            (status, reason)
            for row_scope, status, reason in self._detector_rows[entry.detector]
            if not scope or row_scope == entry.id
        ]
        return worst_detector_status(status for status, _reason in verdicts), fold_detector_reasons(verdicts)

    def _apply_screen_timelapse_device_freshness(self, snapshot: PipelineSnapshot) -> None:
        """Flag screen_timelapse attention when one active device stops delivering frames.

        Aggregate max(captured_at) and max(ingested_at) stay green whenever any
        single device (such as crobat Mac) keeps uploading. Two per-device checks
        prevent one device from masking another:
        1. An Android device that recorded interactive usage events in
           base_android_screen_time.events within the last 6 hours must also have
           a screenshot within the last 6 hours.
        2. Any non-retired, non-intermittent device that delivered screenshots in
           the last 7 days (such as crobat) must have a screenshot within the last
           4 days (matching the pipeline's 2-day data interval, late at 4 days,
           which leaves room for a weekend away). Intermittent devices (such as
           kindle) are exempt from this silence check so going unread for 4+ days
           does not turn screen_timelapse to attention.
        """
        now = datetime.now(tz=UTC)
        usage_cutoff = now - SCREEN_TIMELAPSE_DEVICE_ATTENTION_AFTER
        active_lookback_cutoff = now - SCREEN_TIMELAPSE_ACTIVE_DEVICE_LOOKBACK
        silent_cutoff = now - SCREEN_TIMELAPSE_DEVICE_SILENT_AFTER
        retired = set(SCREEN_TIMELAPSE_RETIRED_DEVICES)
        intermittent = set(SCREEN_TIMELAPSE_INTERMITTENT_DEVICES)

        try:
            screenshot_rows = self._warehouse._query_dicts(
                """
                SELECT device, max(captured_at) AS last_captured_at
                FROM @screen_timelapse_screenshots
                WHERE device <> ''
                GROUP BY device
                """
            )
            usage_rows = self._warehouse._query_dicts(
                """
                SELECT device, max(event_at) AS last_usage_at
                FROM @android_screen_time_events
                WHERE device <> ''
                  AND event_at >= %s
                  AND usage_event_type_name = ANY(%s)
                GROUP BY device
                """,
                (usage_cutoff, list(SCREEN_TIMELAPSE_ACTIVE_USAGE_EVENT_TYPES)),
            )
        except Exception:
            logger.warning("Failed to query per-device screen_timelapse freshness", exc_info=True)
            return

        latest_screenshots: dict[str, datetime | None] = {
            str(row["device"]): _real(row["last_captured_at"]) for row in screenshot_rows
        }
        recent_usage: dict[str, datetime] = {}
        for row in usage_rows:
            moment = _real(row["last_usage_at"])
            if moment is not None:
                recent_usage[str(row["device"])] = moment

        issues: list[str] = []
        flagged_devices: set[str] = set()

        for device in sorted(recent_usage):
            if device in retired:
                continue
            last_usage_at = recent_usage[device]
            last_captured_at = latest_screenshots.get(device)
            if last_captured_at is None:
                flagged_devices.add(device)
                issues.append(
                    f"{device}: no screen timelapse frames despite device usage at "
                    f"{last_usage_at.strftime('%Y-%m-%d %H:%M UTC')} "
                    "(frames may be waiting for connectivity or the device uploader is down)"
                )
            elif last_captured_at < usage_cutoff and last_usage_at > last_captured_at:
                flagged_devices.add(device)
                lag_hours = (now - last_captured_at).total_seconds() / 3600.0
                issues.append(
                    f"{device}: no screen timelapse frames for {lag_hours:.1f}h despite device usage "
                    f"(last frame {last_captured_at.strftime('%Y-%m-%d %H:%M UTC')}, "
                    f"last usage {last_usage_at.strftime('%Y-%m-%d %H:%M UTC')}; "
                    "frames may be waiting for connectivity or the device uploader is down)"
                )

        for device in sorted(latest_screenshots):
            if device in flagged_devices or device in retired or device in intermittent:
                continue
            last_captured_at = latest_screenshots[device]
            if last_captured_at is None:
                continue
            if last_captured_at >= active_lookback_cutoff and last_captured_at < silent_cutoff:
                lag_hours = (now - last_captured_at).total_seconds() / 3600.0
                issues.append(
                    f"{device}: no screen timelapse frames for {lag_hours:.1f}h "
                    f"(last frame {last_captured_at.strftime('%Y-%m-%d %H:%M UTC')})"
                )

        if issues:
            snapshot.state_attention_rows += len(issues)
            snapshot.state_rows = max(snapshot.state_rows, snapshot.state_attention_rows)
            detail = _one_line("; ".join(issues))[:500]
            if not snapshot.last_error:
                snapshot.last_error = detail
                snapshot.last_error_at = now

    def _apply_android_system_log_silence(self, snapshot: PipelineSnapshot) -> None:
        """Fail android_notifications when the phone's system-log reader goes silent.

        Only while the uploader is current and working: a phone that is off, or
        one whose uploads fail, says so itself, and its reader cannot be judged.
        The first collection after the uploader comes back is skipped as well,
        because its heartbeat arrives a minute or two before the rows it sent.
        """
        now = self._now()
        uploader_late = UPLOADER_RUN_INTERVAL * LATE_MULTIPLIER
        try:
            [row] = self._warehouse._query_dicts(
                """
                SELECT
                    (SELECT max(event_at) FROM @android_notification_events
                     WHERE event_source = 'system_log' AND event_at <= now()) AS newest_event_at,
                    EXISTS (SELECT 1 FROM @uploader_heartbeats
                            WHERE pipeline = %(pipeline)s AND device <> %(ingest)s
                              AND status = 'ok' AND ran_at >= %(current)s) AS uploader_ok,
                    EXISTS (SELECT 1 FROM @pipeline_health
                            WHERE pipeline = %(pipeline)s
                              AND last_run_at < collected_at - %(late)s) AS uploader_was_late
                """,
                {
                    "pipeline": snapshot.pipeline,
                    "ingest": READER_HEARTBEAT_DEVICE,
                    "current": now - uploader_late,
                    "late": uploader_late,
                },
            )
        except psycopg2.Error as error:
            logger.warning("android system-log reader check failed: %s", error)
            return
        newest = _real(row["newest_event_at"])
        if newest is None or not row["uploader_ok"] or row["uploader_was_late"]:
            return
        silent = now - newest
        if silent <= ANDROID_SYSTEM_LOG_SILENT_AFTER:
            return
        problem = (
            f"the phone's system-log reader (pdw ingest android-notifications tail-system-log) has sent "
            f"nothing for {silent / HOUR:.1f} h (last row {newest:%Y-%m-%d %H:%M} UTC) while the uploader "
            f"runs; see logs/system-log-tail.log on the phone"
        )
        snapshot.state_error_rows += 1
        snapshot.state_rows = max(snapshot.state_rows, snapshot.state_error_rows)
        snapshot.last_error = "; ".join(filter(None, [problem, snapshot.last_error]))[:500]
        snapshot.last_error_at = now

    def _apply_muse_partial_source(self, snapshot: PipelineSnapshot) -> None:
        """Tell "only part of Muse arrives" (attention) from "nothing does" (failing).

        Without transcripts every uploader run fails. While Muse's daily copy of
        its chat still arrives, some of the source does, and the row says which
        part is missing; it is never ``ok``. Once the copies stop, or one comes
        that PDW cannot read, the failure stands. Any other uploader error is left alone.
        """
        if MUSE_TRANSCRIPTS_MISSING not in snapshot.last_error or not snapshot.state_error_rows:
            return
        now = self._now()
        try:
            # A copy's own time, not when PDW wrote its rows: a backfill is not
            # an arrival. Muse deletes copies, so the rows made from one count too.
            [row] = self._warehouse._query_dicts(
                """
                SELECT max(NULLIF(raw_json::jsonb->>'copied_at', '')::timestamptz) AS newest_copy_at
                FROM @muse_events
                WHERE entrypoint = %(copy)s AND ingested_at >= %(since)s
                  AND COALESCE(raw_json::jsonb->>'copy_problem', '') = ''
                """,
                {"copy": MUSE_COPY_ENTRYPOINT, "since": now - MUSE_COPY_STOPPED_AFTER},
            )
            # The newest copy on hand: one whose messages are all held already
            # made no rows, and one PDW cannot read must not pass for it.
            on_hand = self._warehouse._query_dicts(
                """
                SELECT modified_at, content_text FROM @muse_files
                WHERE is_deleted = 0 AND modified_at >= %(since)s
                  AND path ~ '(^|/)hidden_files/[^/]+/conversation[.]md$'
                ORDER BY modified_at DESC LIMIT 1
                """,
                {"since": now - MUSE_COPY_STOPPED_AFTER},
            )
        except psycopg2.Error as error:
            logger.warning("muse partial source check failed: %s", error)
            return
        newest = _real(row["newest_copy_at"])
        unread = ""
        for copy in on_hand:
            content = str(copy["content_text"])
            unread = conversation_copy_problem(content, parse_conversation_copy(content))
            if not unread:
                newest = _newest(newest, _real(copy["modified_at"]))
        if unread:
            problem = (
                f"Muse's newest chat copy ({on_hand[0]['modified_at']:%Y-%m-%d %H:%M} UTC) arrived but {unread};"
                " its format may have changed (muse_conversation.py)"
            )
        elif newest is None or now - newest > MUSE_COPY_STOPPED_AFTER:
            problem = (
                f"no readable chat copy in the last {MUSE_COPY_STOPPED_AFTER / HOUR:.0f} h either,"
                " so no Muse session arrives"
            )
        else:
            problem = (
                f"partial: only the messages in Muse's daily chat copy arrive (last copy {newest:%Y-%m-%d %H:%M} UTC);"
                " tool calls and the feed, self-improvement and scheduled sessions do not"
            )
            snapshot.state_attention_rows += snapshot.state_error_rows
            snapshot.state_error_rows = 0
        snapshot.last_error = f"{problem}; {snapshot.last_error}"[:500]

    def _apply_whoop_private_login(self, snapshot: PipelineSnapshot, *, expiry_grace: timedelta) -> None:
        """Say when a login WHOOP will not renew ends the feed, or that it has.

        The sync's own rows read ``ok`` until the access token ends, about a day
        after WHOOP first refused to renew it.
        """
        try:
            rows = self._warehouse._query_dicts(
                whoop_private_renewal.LOGIN_SQL, whoop_private_renewal.LOGIN_SQL_PARAMS
            )
        except psycopg2.Error as error:
            logger.warning("whoop_private login check failed: %s", _one_line(str(error)))
            return
        if not rows:
            return
        login = whoop_private_renewal.login_health(rows[0], now=self._now(), expiry_grace=expiry_grace)
        if login.status == "ok":
            snapshot.note = f"{snapshot.note}. {login.detail}"
            return
        # A stopped feed already counts each rejected collection.
        snapshot.state_attention_rows = max(snapshot.state_attention_rows, 1)
        snapshot.state_rows = max(snapshot.state_rows, snapshot.state_attention_rows)
        snapshot.last_error = "; ".join(filter(None, [login.detail, snapshot.last_error]))[:500]
        snapshot.last_error_at = login.at or snapshot.last_error_at

    def _state_aggregate(self, entry: Pipeline) -> dict[str, Any]:
        """Read one pipeline's heartbeat and failure counts from its state table.

        Every sync-state table shares the ``status``/``error``/timestamp shape,
        so the aggregate is built from the declaration rather than per-source
        SQL. A pipeline without a state table (a laptop uploader) returns
        nothing, which the status ladder reads as "no heartbeat available".
        """
        source = entry.state
        if source is None:
            return {}
        relation = canonical_relation(source.table).with_namespace(self._warehouse.schema_namespace)
        relation_sql = f"{_ident(relation.schema)}.{_ident(relation.name)}"
        updated = _ident(source.updated_column)
        selects = [f"max({updated})::timestamptz AS last_run_at", "count(*)::bigint AS rows"]
        current_outcome = " AND __history_rank = 1" if source.history_key_columns else ""
        if source.history_model_column:
            same_work = " AND ".join(
                f"retry.{_ident(column)} = state_history.{_ident(column)}"
                for column in source.history_key_columns
                if column != source.history_model_hash_column
            )
            model = _ident(source.history_model_column)
            # Kept last in every filter below, so the lookup is only needed for
            # the recent failures the cheaper conditions leave.
            current_outcome += (
                f" AND NOT EXISTS (SELECT 1 FROM {relation_sql} AS retry WHERE {same_work}"
                f" AND retry.{model} <> state_history.{model}"
                f" AND retry.{updated} > state_history.{updated}"
                f" AND NOT retry.{_ident(source.status_column)} = ANY(%(alarm)s))"
            )
        # A history table's old failures are not its current state -- see
        # StateSource.error_window. Unset (the ops.*_sync_state default) keeps
        # every row, because there one row IS the scope's state.
        recent = ""
        if source.error_window is not None:
            recent = f" AND {updated} >= now() - %(error_window)s::interval"
        if source.status_column:
            status = _ident(source.status_column)
            selects.append(
                f"count(*) FILTER (WHERE {status} = ANY(%(errors)s){recent}{current_outcome})::bigint AS error_rows"
            )
            selects.append(
                f"count(*) FILTER (WHERE {status} = ANY(%(attention)s){recent}{current_outcome})::bigint"
                " AS attention_rows"
            )
        else:
            selects.append("0::bigint AS error_rows")
            selects.append("0::bigint AS attention_rows")
        if source.error_column:
            error = _ident(source.error_column)
            # The newest non-empty error, with the timestamp that recorded it.
            # When the table carries a status, only alarm-worthy rows qualify:
            # a terminal expected state (slack's 'gone' channels) keeps its
            # failure text as the reason it was closed out, and that text must
            # not resurface as the pipeline's current failure banner.
            error_filter = f"COALESCE({error}, '') != ''"
            if source.status_column:
                error_filter += f" AND {_ident(source.status_column)} = ANY(%(alarm)s)"
            # Same window as the count, or the banner quotes a failure that no
            # longer colours the row.
            error_filter += recent
            error_filter += current_outcome
            selects.append(
                f"(array_agg({error} ORDER BY {updated} DESC) "
                f"FILTER (WHERE {error_filter}))[1] AS last_error"
            )
            selects.append(
                f"max({updated}) FILTER (WHERE {error_filter})::timestamptz "
                "AS last_error_at"
            )
        else:
            selects.append("'' AS last_error")
            selects.append("NULL::timestamptz AS last_error_at")
        scope_sql = ""
        if source.scope_column:
            scope_sql = f" WHERE {_ident(source.scope_column)} = %(scope)s"
        if source.history_key_columns:
            work_key = ", ".join(_ident(column) for column in source.history_key_columns)
            from_sql = (
                "(SELECT state_history_source.*, row_number() OVER ("
                f"PARTITION BY {work_key} ORDER BY {updated} DESC) AS __history_rank "
                f"FROM {relation_sql} AS state_history_source{scope_sql}) AS state_history"
            )
        else:
            from_sql = relation_sql
        sql = f"SELECT {', '.join(selects)} FROM {from_sql}"
        params: dict[str, Any] = {
            "errors": list(source.error_statuses),
            "attention": list(source.attention_statuses),
            "alarm": list(source.error_statuses) + list(source.attention_statuses),
        }
        if source.error_window is not None:
            params["error_window"] = f"{int(source.error_window.total_seconds())} seconds"
        if source.scope_column:
            params["scope"] = source.scope_value
            if not source.history_key_columns:
                sql += scope_sql
        try:
            rows = self._warehouse._query_dicts(sql, params)
        except psycopg2.Error as error:
            logger.warning("pipeline %s state aggregate failed: %s", entry.id, error)
            return {}
        row = rows[0] if rows else {}
        if row.get("last_error"):
            row["last_error"] = _one_line(str(row["last_error"]))[:500]
        return row


#: Detector views shared by several pipelines, and the column naming which
#: pipeline a row belongs to. A view absent here describes one pipeline whole.
DETECTOR_SCOPE_COLUMNS: dict[str, str] = {
    "marts_ops_source_upstream_health": "pipeline",
    "marts_ops_voice_memo_landing_health": "source",
}

#: Worst first. The detectors predate one vocabulary: Slack says stale/late,
#: Plaid action_required, SimpleFIN attention, voice memos quiet/unmeasured.
#: A word not listed ranks just above ``ok``, so a new one is never hidden.
DETECTOR_STATUS_SEVERITY: tuple[str, ...] = (
    "failing",
    "error",
    "stale",
    "action_required",
    "duplicate",
    "late",
    "attention",
    "unknown",
    "unmeasured",
    # Every host of the pipeline is a laptop that is asleep or offline.
    "away",
    # Every host of the pipeline is a dev box that has been wiped.
    "ended",
)

#: A laptop's scope while the laptop is not awake (source_sla.LAPTOP_MAX_AWAY).
#: It says nothing about the source either way, so a pipeline with other hosts
#: is judged on those; one with none reads ``away`` itself. Never healthy.
DETECTOR_AWAY_STATUS = "away"
#: A dev box Intelligence wiped, with everything it had known to be in PDW. Like
#: ``away`` it observes nothing, but for good. Never healthy either.
DETECTOR_ENDED_STATUS = "ended"
#: Left out of a pipeline's verdict while any other host is observed.
DETECTOR_ABSENT_STATUSES: frozenset[str] = frozenset({DETECTOR_AWAY_STATUS, DETECTOR_ENDED_STATUS})
DETECTOR_HEALTHY_STATUSES: frozenset[str] = frozenset({"ok", "quiet"})


def blind_detector_status(detector_status: str, *, state_error_rows: int, state_attention_rows: int) -> str:
    """A detector that went blind because the pipeline's credential failed is ``failing``.

    An expired session or a denied macOS permission stops the observations
    themselves, so the detector reads ``unknown`` -- the same word as a laptop
    asleep. Until 2026-11-29 that hid a 6-week browser history gap (Full Disk
    Access refused on the Chrome folder) and a 10-day ChatGPT gap (session
    expired). When the pipeline's own state reports an error or an
    action-required credential at the same time, the reason the detector
    cannot see is known, and it is a failure. A detector still seeing keeps
    its own verdict: an imminent expiry while the poller still polls is not.
    ``away`` and ``ended`` see as little as ``unknown``, so an uploader that was
    failing when the laptop went to sleep stays a failure.
    """
    if detector_status in ("unknown", *DETECTOR_ABSENT_STATUSES) and (state_error_rows > 0 or state_attention_rows > 0):
        return "failing"
    return detector_status


def _detector_relation(detector: str) -> str:
    """A detector's ``schema.name`` as an agent queries it, not its catalog id."""
    if not detector:
        return ""
    rel = canonical_relation(detector)
    return f"{rel.schema}.{rel.name}"


def worst_detector_status(statuses: Iterable[str]) -> str:
    """Fold a detector view's per-row statuses into the pipeline's one word.

    An ``away`` or ``ended`` row is left out while any other host was observed.
    """
    seen = [status for status in statuses if status]
    seen = [status for status in seen if status not in DETECTOR_ABSENT_STATUSES] or seen
    if not seen:
        return "unknown"

    def rank(status: str) -> int:
        if status in DETECTOR_STATUS_SEVERITY:
            return DETECTOR_STATUS_SEVERITY.index(status)
        if status in DETECTOR_HEALTHY_STATUSES:
            return len(DETECTOR_STATUS_SEVERITY) + 1
        return len(DETECTOR_STATUS_SEVERITY)

    return min(seen, key=rank)


def fold_detector_reasons(verdicts: Sequence[tuple[str, str]]) -> str:
    """Why the pipeline's detector reads as it does: the rows that decided it.

    A pipeline judged without an away laptop or a wiped dev box says so, and one
    with no host left says that nothing is being observed. Wiped boxes are only
    counted beside other hosts: they add up, and each has its own row.
    """
    worst = worst_detector_status(status for status, _reason in verdicts)
    deciding = "; ".join(sorted(reason for status, reason in verdicts if status == worst and reason))
    away = "; ".join(sorted(reason for status, reason in verdicts if status == DETECTOR_AWAY_STATUS and reason))
    ended = sum(status == DETECTOR_ENDED_STATUS for status, _reason in verdicts)
    archived = any(status == DETECTOR_ENDED_STATUS and " was wiped at " not in reason for status, reason in verdicts)
    group = "retired host" if archived else "wiped dev box"
    plural = "s" if archived else "es"
    gone = f"{ended} {group}{'' if ended == 1 else plural} left out" if ended else ""
    if worst == DETECTOR_ENDED_STATUS:
        return _one_line(f"nothing is being observed, every host is a {group}: {deciding}")[:500]
    if worst == DETECTOR_AWAY_STATUS:
        hosts = f"away or a {group}" if ended else "away"
        return _one_line(f"nothing is being observed, every host is {hosts}: {deciding}")[:500]
    if away:
        away = f"judged on its other hosts: {away}"
    return _one_line("; ".join(part for part in (deciding, gone, away) if part))[:500]


def _worst_probe_status(statuses: Iterable[str]) -> str:
    ladder = (
        PROBE_ERROR,
        PROBE_TIMEOUT,
        PROBE_SKIPPED_UNINDEXED,
        PROBE_SKIPPED_EXPENSIVE,
        PROBE_NO_TIMESTAMP,
        PROBE_EMPTY,
        PROBE_OK,
    )
    seen = set(statuses)
    for status in ladder:
        if status in seen:
            return status
    return PROBE_OK


def _seconds(interval: timedelta | None) -> int:
    return int(interval.total_seconds()) if interval else 0


def _one_line(text: str) -> str:
    return " ".join(text.split())


def _ident(value: str) -> str:
    if not value.replace("_", "a").isalnum() or value[0].isdigit():
        raise ValueError(f"invalid SQL identifier: {value!r}")
    return '"' + value + '"'
