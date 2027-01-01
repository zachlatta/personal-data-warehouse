"""Unified timeline over every warehouse source.

One physical table — ``timeline_events`` — holds one normalized row per unit
of activity anywhere in the warehouse (an email, a Slack message, an agent
session, a calendar event, a Drive file change, ...). It exists so that
cross-source features (the timeline UI, embeddings, "what came in since the
intelligence pass last ran") can consume a single stream instead of
re-implementing per-source queries:

- ``occurred_at`` orders the timeline by when things actually happened.
- ``seq`` (a monotonically increasing sequence, bumped whenever a row's
  content changes) orders by *arrival/change*, so a consumer can checkpoint
  "I have processed everything up to seq N" and never miss late backfills.
- ``source_table`` + ``source_pk`` point back at the authoritative row, so
  the timeline stays skinny (capped previews only) and detail views fetch
  the full record from the source table.

Every warehouse table must be accounted for in ``TIMELINE_TABLE_COVERAGE``:
either it feeds an adapter (role ``events``), its rows are surfaced through a
parent event's detail view (role ``detail``, e.g. attachments and reactions),
it is a dimension joined into events (role ``entity``, e.g. slack_users), or
it is internal machinery (role ``state``, e.g. sync cursors and credentials).
``tests/test_timeline.py`` enforces this against the live schema, so adding a
warehouse table without classifying it here fails the suite — the timeline is
guaranteed to represent everything, never a silent subset.

Sync strategy (``TimelineSyncEngine``): per adapter, an initial *backfill*
walks the source newest-first by event time (so the timeline is useful from
the first minutes even while history is still loading), while *incremental*
sync tails the source's ingestion timestamp forward. Both are keyset-paginated
and idempotent; upserts only bump ``seq`` when the normalized content actually
changed. The engine reads from one connection and writes through another, so
the same code serves prod (source == dest) and a local timeline built from a
read-only prod connection (see ``python -m personal_data_warehouse.timeline``).
"""

from __future__ import annotations

import argparse
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
import hashlib
import json
import logging
import time
from typing import Any

from psycopg2.errors import QueryCanceled
from psycopg2.extras import execute_values

from personal_data_warehouse.config import normalize_postgres_url
from personal_data_warehouse.agent_delivery import (
    DELIVERY_WINDOW_MINUTES,
    delivery_call_predicate,
    delivery_text,
    delivery_text_matches,
)
from personal_data_warehouse.email_delivery import (
    VOUCHED_SENDER,
    VOUCHED_SENDER_BY_INDEX,
    footer_message_ids,
    his_deliveries,
    mentions_gmail_message,
    opens_with_delivery,
)
from personal_data_warehouse.postgres_connections import connect_postgres
from personal_data_warehouse.relations import expand_relations, physical_schema_names
from personal_data_warehouse.warehouse_catalog import CATALOG

logger = logging.getLogger(__name__)

TIMELINE_SNIPPET_CHARS = 500
TIMELINE_TITLE_CHARS = 300
TIMELINE_DEFAULT_BATCH_SIZE = 2000
SOURCE_MEASUREMENT_INTERVAL = timedelta(minutes=30)

# Priority tiers, classified per row at sync time. Stored in the
# ``timeline_priority`` Postgres enum so the value is self-describing (the
# column reads 'self'/'direct'/... rather than an opaque number) and the tier
# set is discoverable straight from the schema. Declaration order in the enum
# is the sort order, highest attention first: self > direct > cc > noise >
# background (> unclassified, the not-yet-synced bucket). The lines between
# tiers are heuristics and expected to be tuned; changing an adapter's
# classification and re-running the backfill reclassifies rows (priority
# participates in the content guard, so seq bumps on change). Each constant is
# a quoted SQL label literal so interpolating it into an adapter's SELECT emits
# the enum label directly.
TIMELINE_PRIORITY_SELF = "'self'"
TIMELINE_PRIORITY_DIRECT = "'direct'"
TIMELINE_PRIORITY_CC = "'cc'"
TIMELINE_PRIORITY_NOISE = "'noise'"
TIMELINE_PRIORITY_BACKGROUND = "'background'"
# The sixth enum label is the column DEFAULT and nothing else: no adapter may
# emit it. It exists so a row inserted outside the sync engine is visibly
# unclassified instead of silently mis-tiered, and its presence in
# timeline.events is a bug, never a steady state. Dropping the label would
# rewrite a 60 GB column, so it stays — enforced by
# tests/test_timeline.py::test_no_adapter_can_emit_the_unclassified_sentinel.
TIMELINE_PRIORITY_UNCLASSIFIED = "'unclassified'"

# The definitions agents are told to filter on. Published verbatim as the
# Postgres COMMENT on the enum type (postgres.py), because an agent reading the
# schema directly never sees this module.
TIMELINE_PRIORITY_DEFINITIONS: tuple[tuple[str, str], ...] = tuple(
    (tier.name, tier.meaning)
    for tier in (*CATALOG.timeline_priorities.tiers, CATALOG.timeline_priorities.sentinel)
)
# The five tiers an adapter may emit, in enum declaration (attention) order.
TIMELINE_PRIORITY_LABELS: tuple[str, ...] = tuple(
    label
    for label, _ in TIMELINE_PRIORITY_DEFINITIONS
    if label != CATALOG.timeline_priorities.sentinel.name
)

_EPOCH = "'1970-01-01 00:00:00+00'::timestamptz"
# Sentinel guard: house style stores "no timestamp" as the epoch, so anything
# at or before this is treated as absent.
_EPOCH_GUARD = "'1970-01-02 00:00:00+00'::timestamptz"
# Where the newest-first backfill cursor starts. A finite far-future constant
# (not 'infinity') so the value roundtrips cleanly through drivers and the
# NOT NULL state row.
BACKFILL_CURSOR_START = datetime(9999, 1, 1, tzinfo=UTC)
# The warehouse-wide "absent" sentinel (see AGENTS.md): absence is the
# epoch here, never NULL.
BACKFILL_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)

# The exact output shape every adapter query must produce, in order. The
# engine prepends the adapter name and appends the source table on insert.
# The output is positional: an adapter's ``event_ts`` lands in
# ``timeline.events.occurred_at``. The name stays ``event_ts`` here and in
# every adapter's SQL on purpose, because that SQL text is hashed into
# ``adapter_signature`` and renaming it would reset every adapter's backfill.
TIMELINE_NORMALIZED_COLUMNS = (
    "event_id",
    "source",
    "kind",
    "event_ts",
    "end_ts",
    "actor",
    "title",
    "snippet",
    "context",
    "source_pk",
    "metadata",
    "search_text",
    "ingest_ts",
    "priority",
)

# The logical table every stored AI conversation is read from.
AI_CONVERSATION_SOURCE_TABLE = "ai_conversation_events"

# The text columns an agent-transcript adapter masks after its SQL cut them,
# with the character cap that cut each (None: never cut). The scrub's rebuild
# checks exactly these columns.
TIMELINE_MASKED_COLUMNS = {
    "title": TIMELINE_TITLE_CHARS,
    "snippet": TIMELINE_SNIPPET_CHARS,
    "metadata": None,
    "search_text": None,
}


def masked_rows(
    rows: list[tuple[Any, ...]], *, include_cards: bool = False, conversation: bool = True
) -> list[tuple[Any, ...]]:
    """Mask TIMELINE_MASKED_COLUMNS of normalized rows (derived_redaction).

    Payment-card masking is intentionally skipped on ``metadata`` JSON so
    high-precision numeric fields (such as GPS ``lat``/``lon`` floats on photo
    events) are never rewritten into strings; credential masking still runs on
    ``metadata``. ``conversation=False`` (photos, screen captures) leaves tax IDs
    and 1Password share links alone: those two kinds belong to AI conversations.
    """
    from personal_data_warehouse.derived_redaction import mask_cut

    positions = [
        (name, TIMELINE_NORMALIZED_COLUMNS.index(name), cap)
        for name, cap in TIMELINE_MASKED_COLUMNS.items()
    ]
    result = []
    for row in rows:
        values = list(row)
        for name, index, cap in positions:
            if isinstance(values[index], str):
                values[index] = mask_cut(
                    values[index],
                    cut_end=cap is not None and len(values[index]) >= cap,
                    include_cards=include_cards and name != "metadata",
                    conversation=conversation,
                )
        result.append(tuple(values))
    return result


@dataclass(frozen=True)
class TimelineRekey:
    """How rows stored under an adapter's older event_id get their present one.

    The SQL is over ``@timeline_events e``. The new values must equal
    what the adapter's own SELECT gives the same source row, or the re-walk
    that follows inserts the event a second time.
    """

    stale_sql: str
    event_id_sql: str
    source_pk_sql: str
    #: Matches an older event_id as a reader may still hold it. Such an id plus
    #: "|" must start the present one: timeline.context() resolves it that way.
    old_event_id_pattern: str


@dataclass(frozen=True)
class TimelineAdapter:
    """Normalizes one source table (plus dimension joins) into timeline rows.

    ``backfill_sql`` pages newest-first by ``(event_ts, event_id)`` with
    ``%(cursor_ts)s``/``%(cursor_id)s``/``%(limit)s`` params; ``incremental_sql``
    pages oldest-first by ``(ingest_ts, event_id)`` with
    ``%(watermark_ts)s``/``%(watermark_id)s``/``%(limit)s`` params. Both return
    exactly ``TIMELINE_NORMALIZED_COLUMNS``. ``max_ingest_sql`` returns the
    source's current maximum ingestion timestamp (one row, one column) and is
    used to initialize the incremental watermark before the backfill starts.
    """

    name: str
    source_table: str
    source: str
    kind: str
    backfill_sql: str
    incremental_sql: str
    max_ingest_sql: str
    # Deliberate classification expression supplied by the adapter author.
    # This is required even though the expression also appears in the SELECT:
    # registration must not be able to inherit a plausible-looking default.
    priority_expression: str
    batch_size: int = TIMELINE_DEFAULT_BATCH_SIZE
    # Zero means drain the incremental watermark until caught up. A bounded
    # value lets unusually broad dimension invalidations make steady progress
    # without starving later adapters and their refresh windows.
    max_incremental_batches_per_run: int = 0
    # When > 0, every sync pass re-walks rows whose event_ts falls in the last
    # N hours and re-upserts them. Classification signals that look forward or
    # arrive late (Zach replying in a chat promotes the surrounding window;
    # his answer to an email promotes the thread) converge through this window
    # instead of freezing at first-ingest values.
    refresh_hours: float = 0.0
    # Window-bounded normalization query used by ``_run_refresh``.  It has the
    # same output and keyset as ``backfill_sql`` plus ``%(cutoff_ts)s``.  This
    # is execution machinery, not normalized content, and is intentionally
    # absent from ``adapter_definition_signature``: adding the lower bound must
    # not reset a 47M-row adapter backfill.
    refresh_sql: str = ""
    # Name of an adapter whose rows this one's classification reads (the
    # agent turn copies its session row's tier). While that adapter walks
    # history, this one's history walk waits and then restarts after it, so
    # no row is classified against a stale parent. Execution order only, not
    # part of `adapter_signature`.
    backfill_after: str = ""
    # How far BEHIND the stored watermark each incremental pass restarts.
    #
    # The engine walks (ingest_ts, event_id) strictly ascending, so a row whose
    # ingest stamp is assigned before the watermark moves but whose transaction
    # commits after this pass has read is skipped FOREVER: the next pass starts
    # above it, and `_run_refresh` re-walks by EVENT time, which for a
    # late-backfilled old message is long past. Measured in production
    # 2026-08-26, that cost 798 of 26,217 Slack rows (3.0%) in one settled day,
    # every one stamped hours behind a watermark already sitting at "now".
    #
    # This is cheap insurance, not the guarantee -- re-reading is bounded by the
    # source's ingest index and the upsert is content-guarded, so a converged
    # window writes nothing. It is deliberately SMALL because a source that
    # restamps rows (Slack rewrites ~330k rows/day for ~25k real messages) makes
    # a wide window expensive. `reconcile_hours` is what actually closes C1.
    incremental_lag_hours: float = 0.25
    # When > 0, every sync pass asks the source which rows in the last N hours
    # of EVENT time are missing from the timeline, and inserts exactly those.
    #
    # Unlike `refresh_hours` (which re-walks a window to reconverge CONTENT),
    # this is an anti-join against the timeline's own primary key, so it returns
    # only genuine gaps and costs one index probe per source row in the window.
    # It is what makes "everything synced eventually lands on the timeline" a
    # property the engine enforces rather than a claim, because it is immune to
    # HOW a row was missed -- a lost race, a crashed pass, a watermark repair.
    reconcile_hours: float = 48.0
    # How often that sweep may run. Its cost is the window, not the gap count,
    # so it gets its own cadence instead of riding every pass.
    reconcile_interval_hours: float = 1.0
    # Opt-in orphan prune. A SELECT returning the adapter's authoritative
    # CURRENT set of event_ids (one text column). Timeline rows for this
    # adapter whose event_id is absent from that set are deleted.
    #
    # Opt-in, never global: an adapter over an append-only source must NEVER
    # prune, because a bounded incremental query legitimately does not return
    # rows it already synced -- pruning on that basis would delete history.
    # Only a RECONCILED derived source, one that is rebuilt each run and can
    # state its full current key set cheaply, may set this. Measured
    # 2026-08-23, derived_finance.transactions had been re-deduplicated and
    # re-keyed repeatedly, leaving 4,944 orphaned timeline rows (25.6%) that
    # search still returned alongside their live replacements.
    prune_sql: str = ""
    # `_simple_adapter` used to wrap every priority expression in
    # COALESCE(..., 'cc'). Removing that unsafe runtime fallback changes the
    # generated SQL text but not any adapter's intentional classification.
    # Keep the legacy generated text only for signature calculation so this
    # safety rollout does not reset all 26 production backfills (48M rows).
    signature_backfill_sql: str = ""
    signature_incremental_sql: str = ""
    # A source may provide a cheaper max-ingest probe than the SELECT generated
    # from its full normalization join.  That probe changes no normalized row,
    # so retain the former generated SQL solely for signature compatibility;
    # otherwise an operational performance fix would reset a 47M-row backfill.
    signature_max_ingest_sql: str = ""
    # Gap-only query for `reconcile_hours`, generated beside the others. It is
    # deliberately NOT part of `adapter_signature`: it changes no row's
    # normalized content, so including it would reset every adapter's backfill
    # and re-walk 48M rows to add a pass whose whole purpose is to avoid that.
    reconcile_sql: str = ""
    # The adapter's own `event_id` expression, retained verbatim so a
    # TimelineContextStream can be checked against it. A stream resolves a
    # hit's neighbours in the SOURCE table and then joins them to
    # timeline.events by (adapter, event_id), so a drift between the two
    # expressions returns SILENTLY EMPTY -- the worst failure this layer has.
    # Also not part of `adapter_signature`: it is a copy of text already
    # inside backfill_sql, not a new input to any row's content.
    event_id_expression: str = ""
    # Mask credentials in title, snippet, metadata and search_text AFTER the
    # SQL has cut them (see derived_redaction). Set for adapters over agent
    # transcripts, screen captures and photos. Not part of `adapter_signature`:
    # masking is applied in Python to every row the engine writes, so turning
    # it on masks rows as they are next written and re-walks none already stored.
    mask_credentials: bool = False
    # Also mask payment card numbers and adjacent security codes (card_redaction)
    # in title, snippet, search_text and search chunks -- not metadata, whose
    # JSON numbers (GPS lat/lon) card masking would turn into strings. Used for
    # screen captures and photos, where a screen may show a card. Not part of
    # `adapter_signature` either.
    mask_cards: bool = False
    # Optional narrow history re-walk when upgrading from one of these exact
    # completed signatures: `targeted_rewalk_page_sql` pages only the candidate
    # `(occurred_at, event_id)` keys the rule change can affect (for example,
    # rows currently `priority = 'direct'` for direct-only demotions), and
    # `targeted_rewalk_sql` normalizes those keys. Execution machinery only;
    # absent from `adapter_signature`.
    targeted_rewalk_from_signatures: tuple[str, ...] = ()
    targeted_rewalk_page_sql: str = ""
    targeted_rewalk_sql: str = ""
    # Rows per page of that walk; 0 = ``batch_size``. The budget is only looked at
    # between pages, so a page has to be small enough to finish well inside
    # TARGETED_PAGE_MAX_SECONDS.
    targeted_rewalk_batch_size: int = 0
    # Set when the adapter's event_id changed shape: stored rows are renamed
    # in place before the changed definition's re-walk, which would otherwise
    # insert each under its new id beside the old one. Absent from
    # `adapter_signature` (the new event_id is already in it).
    rekey: TimelineRekey | None = None

    @property
    def is_ai_conversation(self) -> bool:
        """Rows come from stored AI conversations, the only text where US tax
        IDs and 1Password share links are masked."""
        return self.source_table == AI_CONVERSATION_SOURCE_TABLE


def _real_ts(*exprs: str) -> str:
    """First expression that is a real (non-epoch-sentinel) timestamp."""
    parts = ", ".join(f"NULLIF({expr}, {_EPOCH})" for expr in exprs)
    return f"COALESCE({parts}, {_EPOCH})"


def _simple_adapter(
    *,
    name: str,
    source_table: str,
    source: str,
    kind: str,
    from_sql: str,
    event_id: str,
    event_ts: str,
    ingest_ts: str,
    source_pk: str,
    end_ts: str = _EPOCH,
    actor: str = "''",
    title: str = "''",
    snippet: str = "''",
    context: str = "''",
    metadata: str = "'{}'::jsonb",
    search_text: str | None = None,
    priority: str,
    where: str = "TRUE",
    changed_join_sql: str = "",
    changed_join_anchor: str = "",
    signature_changed_join_sql: str | None = None,
    targeted_rewalk_from_signatures: tuple[str, ...] = (),
    targeted_rewalk_page_sql: str = "",
    targeted_rewalk_join_sql: str = "",
    targeted_rewalk_join_anchor: str = "",
    targeted_rewalk_batch_size: int = 0,
    batch_size: int = TIMELINE_DEFAULT_BATCH_SIZE,
    max_incremental_batches_per_run: int = 0,
    refresh_hours: float = 0.0,
    prune_sql: str = "",
    max_ingest_sql: str = "",
    mask_credentials: bool = False,
    mask_cards: bool = False,
    rekey: TimelineRekey | None = None,
) -> TimelineAdapter:
    if not priority.strip():
        raise ValueError(f"timeline adapter {name!r} must declare a priority expression")
    if search_text is None:
        search_text = _search_concat(title, snippet, context, actor)

    # event_ts and ingest_ts are used raw (no defensive COALESCE): they are the
    # ORDER BY / keyset expressions, and wrapping a bare indexed column in a
    # function forces a full sort of the source table on every backfill batch
    # (measured at ~90s/batch on the 30M-row slack_messages in production).
    # Source columns are NOT NULL throughout the warehouse schema; adapters
    # that need fallback chains state them explicitly.
    def build_select(from_clause: str, *, legacy_priority_fallback: bool = False) -> str:
        priority_select = (
            f"COALESCE(({priority}), 'cc')" if legacy_priority_fallback else f"({priority})"
        )
        return f"""
        SELECT
            COALESCE(({event_id}), '') AS event_id,
            '{source}' AS source,
            '{kind}' AS kind,
            ({event_ts}) AS event_ts,
            COALESCE(({end_ts}), {_EPOCH}) AS end_ts,
            COALESCE(({actor}), '') AS actor,
            COALESCE(({title}), '') AS title,
            COALESCE(({snippet}), '') AS snippet,
            COALESCE(({context}), '') AS context,
            ({source_pk})::text AS source_pk,
            COALESCE(({metadata}), '{{}}'::jsonb)::text AS metadata,
            COALESCE(({search_text}), '') AS search_text,
            ({ingest_ts}) AS ingest_ts,
            {priority_select} AS priority
        FROM {from_clause}
        WHERE ({where})
    """

    select = build_select(from_sql)
    legacy_select = build_select(from_sql, legacy_priority_fallback=True)
    backfill_sql = f"""
        {select}
          AND ({event_ts}) <= %(cursor_ts)s
          AND (({event_ts}), COALESCE(({event_id}), ''))
              < (%(cursor_ts)s, %(cursor_id)s)
        ORDER BY 4 DESC, 1 DESC
        LIMIT %(limit)s
    """
    signature_backfill_sql = f"""
        {legacy_select}
          AND ({event_ts}) <= %(cursor_ts)s
          AND (({event_ts}), COALESCE(({event_id}), ''))
              < (%(cursor_ts)s, %(cursor_id)s)
        ORDER BY 4 DESC, 1 DESC
        LIMIT %(limit)s
    """
    # Refresh used to call ``backfill_sql`` and throw pre-cutoff rows away in
    # Python.  That is logically correct but operationally disastrous for a
    # computed event time: Slack files sorted its entire 1.7 GB heap every five
    # minutes merely to fetch one old boundary row.  Put the lower bound in the
    # source query so an event-time index can stop at the actual window.
    refresh_sql = f"""
        {select}
          AND ({event_ts}) >= %(cutoff_ts)s
          AND ({event_ts}) <= %(cursor_ts)s
          AND (({event_ts}), COALESCE(({event_id}), ''))
              < (%(cursor_ts)s, %(cursor_id)s)
        ORDER BY 4 DESC, 1 DESC
        LIMIT %(limit)s
    """
    # When ingest_ts is a computed expression (GREATEST over attachment /
    # enrichment LATERALs) no index can serve the watermark predicate, so the
    # bare incremental query re-evaluates the full join for every source row
    # on every tick. Adapters with that shape pass changed_join_sql — an
    # incremental-only inner join to a watermark-driven candidate set covering
    # every input of ingest_ts — so per-tick cost scales with what changed.
    def with_changed_join(join_sql: str) -> str:
        if not join_sql:
            return from_sql
        if changed_join_anchor:
            if from_sql.count(changed_join_anchor) != 1:
                raise ValueError(
                    f"changed join anchor must occur exactly once: {changed_join_anchor!r}"
                )
            return from_sql.replace(
                changed_join_anchor,
                f"{changed_join_anchor}\n    {join_sql}",
                1,
            )
        return f"{from_sql}\n    {join_sql}"

    incremental_from = with_changed_join(changed_join_sql)
    # Some joins are execution-plan barriers only: they preselect the exact
    # same watermark page before expensive normalization joins, without
    # changing which rows or normalized content the adapter emits. Such a
    # join must not change adapter_signature and reset a 47M-row backfill.
    # None means the join is semantic and belongs in the signature; an
    # explicit empty string preserves the prior un-prefiltered fingerprint.
    signature_incremental_from = with_changed_join(
        changed_join_sql
        if signature_changed_join_sql is None
        else signature_changed_join_sql
    )
    incremental_sql = f"""
        {build_select(incremental_from)}
          AND ({ingest_ts}) >= %(watermark_ts)s
          AND (({ingest_ts}), COALESCE(({event_id}), ''))
              > (%(watermark_ts)s, %(watermark_id)s)
        ORDER BY 13 ASC, 1 ASC
        LIMIT %(limit)s
    """
    signature_incremental_sql = f"""
        {build_select(signature_incremental_from, legacy_priority_fallback=True)}
          AND ({ingest_ts}) >= %(watermark_ts)s
          AND (({ingest_ts}), COALESCE(({event_id}), ''))
              > (%(watermark_ts)s, %(watermark_id)s)
        ORDER BY 13 ASC, 1 ASC
        LIMIT %(limit)s
    """
    generated_max_ingest_sql = (
        f"SELECT max({ingest_ts}) FROM {from_sql} WHERE ({where})"
    )
    signature_max_ingest_sql = generated_max_ingest_sql
    if not max_ingest_sql:
        max_ingest_sql = generated_max_ingest_sql
    # Rows the source has INGESTED recently that the timeline does not have.
    #
    # Windowed on ingest, never on event time: the rows most likely to be
    # missing are exactly the ones with an old event_ts and a new ingest_ts --
    # a newly discovered Slack channel backfilling years of history, a late
    # attachment, a repaired sync. An event-time window is blind to precisely
    # that population, which is the population that was actually lost.
    #
    # The anti-join probes timeline.events' primary key, (adapter, event_id),
    # so it costs one index lookup per source row in the window and returns
    # only real gaps. Newest ingest first, so a deadline-bounded run repairs
    # the freshest damage before it runs out of budget.
    reconcile_sql = f"""
        {select}
          AND ({ingest_ts}) >= %(window_start)s
          AND (({ingest_ts}), COALESCE(({event_id}), ''))
              < (%(cursor_ts)s, %(cursor_id)s)
          AND NOT EXISTS (
              SELECT 1 FROM @timeline_events tl
              WHERE tl.adapter = %(adapter)s
                AND tl.event_id = COALESCE(({event_id}), '')
          )
        ORDER BY 13 DESC, 1 DESC
        LIMIT %(limit)s
    """
    targeted_rewalk_sql = ""
    if targeted_rewalk_join_sql:
        if targeted_rewalk_join_anchor:
            if from_sql.count(targeted_rewalk_join_anchor) != 1:
                raise ValueError(
                    "targeted rewalk join anchor must occur exactly once: "
                    f"{targeted_rewalk_join_anchor!r}"
                )
            targeted_from = from_sql.replace(
                targeted_rewalk_join_anchor,
                f"{targeted_rewalk_join_anchor}\n    {targeted_rewalk_join_sql}",
                1,
            )
        else:
            targeted_from = f"{from_sql}\n    {targeted_rewalk_join_sql}"
        targeted_rewalk_sql = f"""
        {build_select(targeted_from)}
        ORDER BY 4 DESC, 1 DESC
    """
    return TimelineAdapter(
        name=name,
        source_table=source_table,
        source=source,
        kind=kind,
        backfill_sql=backfill_sql,
        incremental_sql=incremental_sql,
        max_ingest_sql=max_ingest_sql,
        priority_expression=priority,
        batch_size=batch_size,
        max_incremental_batches_per_run=max_incremental_batches_per_run,
        refresh_hours=refresh_hours,
        refresh_sql=refresh_sql,
        prune_sql=prune_sql,
        signature_backfill_sql=signature_backfill_sql,
        signature_incremental_sql=signature_incremental_sql,
        signature_max_ingest_sql=signature_max_ingest_sql,
        reconcile_sql=reconcile_sql,
        event_id_expression=event_id,
        mask_credentials=mask_credentials,
        mask_cards=mask_cards,
        targeted_rewalk_from_signatures=targeted_rewalk_from_signatures,
        targeted_rewalk_page_sql=targeted_rewalk_page_sql,
        targeted_rewalk_sql=targeted_rewalk_sql,
        targeted_rewalk_batch_size=targeted_rewalk_batch_size,
        rekey=rekey,
    )


def _snippet(expr: str) -> str:
    return f"left({expr}, {TIMELINE_SNIPPET_CHARS})"


def _search_concat(*exprs: str) -> str:
    """Build a newline-separated, BM25-indexed document for one timeline row."""
    parts = ", ".join(f"NULLIF(({expr})::text, '')" for expr in exprs)
    return f"concat_ws(E'\\n', {parts})"


def _html_unescape(expr: str) -> str:
    """Decode the common HTML entities Gmail leaves in snippets/subjects."""
    result = expr
    semicolon = " || chr(59)"
    for needle, replacement in (
        ("'&#39'" + semicolon, "chr(39)"),
        ("'&#x27'" + semicolon, "chr(39)"),
        ("'&quot'" + semicolon, "chr(34)"),
        ("'&lt'" + semicolon, "'<'"),
        ("'&gt'" + semicolon, "'>'"),
        ("'&nbsp'" + semicolon, "' '"),
        ("'&amp'" + semicolon, "'&'"),
    ):
        result = f"replace({result}, {needle}, {replacement})"
    return result


# Sender-pattern fallbacks for mail Gmail's categorizer misses (it labels
# most modern bulk mail, but pre-2016 history and some transactional senders
# carry no category). Benchmark-tuned (sampling/ 2026-07): pure machine mail
# is noise; the only automated senders kept above noise are ones RELAYING a
# real person's activity (GitHub comments, Docs comments, list mail).
_GMAIL_BULK_SENDER_PATTERN = (
    "'(no-?reply|donotreply|do-not-reply|mailer|postmaster|bounce|"
    "newsletter|(^|<)marketing@|promo)'"
)
# Mailboxes named for a job. The name must be the whole local part: a person's
# own address can end in one ("example.user.hello@gmail.com", "exampleupdates@...").
_GMAIL_ROLE_NAMES = (
    "notifications?|digest|updates|alerts?|billing|receipts?|statements?|bank|hcb|dinobox|sign|bot|"
    "metabase|info|contact|hello|support|feedback|service|security|accounts?|apply|jobs|menu|reports?|"
    "abuse|coolify|deploy|build|marketing"
)
_GMAIL_AUTOMATED_SENDER_PATTERN = (
    f"'((^|<)({_GMAIL_ROLE_NAMES}|mail|ci|system|fact\\w*)@[^<]*$|[._+-]bot@[^<]*$|"
    "invoice|verify|replies\\+|@members\\.|ebay@ebay\\.com|"
    "@(email|mail|msg|messaging|notify|notification|alert|news|marketing|info|update)[\\w-]*\\.|"
    "^(education|announce(ments)?|events?|press|community|news)@)'"
)
# A longer name ending in a job ("clientsupport@", "calendar-alerts@") is a
# machine's as often as a person's, so how the mail was made decides
# (_GMAIL_COMPOUND_ROLE_SENDER). The three short words need a separator that is
# not an underscore: "library_mail@" is a desk with a person behind it.
_GMAIL_COMPOUND_ROLE_PATTERN = (
    f"'([[:alnum:]._+-]({_GMAIL_ROLE_NAMES})|[.+-](mail|ci|fact\\w*))@[^<]*$'"
)
# Automated senders that carry a human's words to Zach (code-review comments,
# issue replies, list discussion) stay at the cc tier instead of noise.
_GMAIL_RELAY_SENDER_PATTERN = (
    "'(notifications@github\\.com|@noreply\\.github\\.com|gitlab@|"
    "comments-noreply@docs\\.google|notify@aur\\.archlinux)'"
)
# Whitelisted product notifications that relay a specific person's request or
# share to the account owner. They are still generated mail, so keep them at cc
# instead of direct, but they are not newsletter/automation noise.
_GMAIL_HUMAN_ACTION_RELAY = (
    "((t.from_address ~* '(drive-shares-dm-noreply@google\\.com|"
    "no-reply@email\\.figma\\.com|noreply@airtable\\.com|mail@signnow\\.com|"
    "notifications@vercel\\.com|notifications@letsjelly\\.com|"
    "notifications@mail\\.granola\\.ai|feedback@slack\\.com)' "
    " AND (t.subject || ' ' || t.snippet) ~* '(upgrade request|requested access|"
    "access request|signature request|shared (a |the )?(document|folder|form|file|meeting notes)|"
    "shared with you|invited you to (edit|comment|sign|review|join|build)|"
    "has invited you|wants access|action required|deletion request)') "
    "OR (t.from_address ~* '(^|<)ebay@ebay\\.com>?$' "
    "    AND (t.subject || ' ' || t.snippet) ~* '(you have a new offer|buyer sent a new offer|you.ve got an offer)') "
    "OR (t.from_address ~* '(^|<)noreply@github\\.com>?$' "
    "    AND t.subject ~* '^request to install '))"
)
# Shared support and front-desk inboxes. A person may answer from one, so
# unlike the automated senders above they stay attention mail (cc), but they
# reach `direct` only in a thread Zach has written in: their reimbursement
# notices, promotions, case updates and checkout prompts otherwise came in
# through the known-correspondent and addressed-to-me fallbacks as if a person
# had written to him (sampled 2026-11-29: forwarding receipts to a concierge@
# address made it a "correspondent"). The rule only takes rows off `direct`:
# mail the bulk fallback would have filed as noise stays noise.
_GMAIL_SUPPORT_DESK_SENDER_PATTERN = (
    "'(^|<)(help|helpdesk|care|customer[-_.]?(care|service|support|relations|success)|"
    "customerservice|[[:alnum:]._-]*reservations?|concierge|guest[-_.]?services)@'"
)
_GMAIL_AUTOMATED_BILL_SUBJECT_PATTERN = (
    "'^(guest bill|hotel folio|your folio|your stay receipt|receipt from )'"
)
_GMAIL_OTP_SUBJECT_PATTERN = (
    "'(login code|verification code|security code|confirmation code|authentication code|"
    "confirm(ation)? code|one.?time|password reset|identification code|2fa)'"
)
# Google and Outlook both prefix auto-generated RSVP/cancellation mail with the
# verb ("Accepted: ...", "Canceled: ...", "Tentative: ..."); the body is a
# calendar stub, not a person writing.
_GMAIL_RSVP_SUBJECT_PATTERN = (
    "'^(accepted|declined|tentative(ly accepted)?|updated invitation|"
    "cancell?ed( event)?|invitation)[: ]'"
)
# GitHub relays a bot's review under notifications@github.com, so the sender
# cannot say it is a bot: the payload has to. "@x[bot] commented", "x[bot] left
# a comment", Copilot's "was unable to review" all read as a reviewer to the
# old pattern and landed at direct on Zach's own PRs (sampled 2026-08-26).
_GMAIL_RELAYED_BOT_BODY_PATTERN = (
    "'(\\[bot\\]|latest updates on your projects|dependabot|"
    "copilot (commented|was unable to review))'"
)
# GitHub's X-GitHub-Reason lands in the cc list as <reason>@noreply.github.com.
# mention/author/assign/review_requested are the copies aimed at Zach;
# push/ci_activity/state_change are the machinery copies; subscribed is a
# thread he opted into but nobody addressed him in.
_GMAIL_RELAY_REASON_ADDRESSED = (
    "EXISTS (SELECT 1 FROM unnest(t.to_addresses || t.cc_addresses) a "
    "        WHERE a ~* '(mention|author|assign|review_requested)@noreply\\.github\\.com')"
)
_GMAIL_RELAY_REASON_AUTOMATED = (
    "EXISTS (SELECT 1 FROM unnest(t.to_addresses || t.cc_addresses) a "
    "        WHERE a ~* '(push|ci_activity|state_change|security_alert)@noreply\\.github\\.com')"
)
# "Merged #12 into main", "Closed #7", "@who pushed 2 commits": a human did
# something, but the mail is the platform reporting it, not the human writing.
_GMAIL_RELAY_STATE_CHANGE = (
    "((t.subject || ' ' || t.snippet) ~* "
    "'(^|\\s)(merged|closed|reopened) #\\d+|pushed \\d+ commits?')"
)
_GMAIL_CI_SUBJECT_PATTERN = (
    "'(run failed|workflow run|deploy(ment)? (failed|succeeded)|build failed)'"
)
# Normalized subject prefix used to spot mail-merge blasts: strip reply/fwd
# prefixes, lowercase, first 24 chars. Must match the expression index
# gmail_messages_merge_prefix_idx exactly.
_GMAIL_MERGE_PREFIX = (
    "left(regexp_replace(lower({col}), '^((re|fwd|fw)(\\[\\d+\\])?:\\s*)+', ''), 24)"
)


def _gmail_header(name: str, value: str = "", alias: str = "t") -> str:
    """A message header, read from the stored Gmail API payload's JSON text."""
    return f"({alias}.payload_json ~* '\"name\":\\s*\"({name})\",\\s*\"value\":\\s*\"({value})')"


def _gmail_responder(alias: str) -> str:
    """Sent by a mailbox's automatic responder, by the responder's own headers."""
    return (
        f"({_gmail_header('auto-submitted', 'auto-replied', alias)} "
        f"OR {_gmail_header('x-autoreply|x-autorespond', '', alias)})"
    )


def _gmail_zach_was_away(alias: str) -> str:
    """One of Zach's own messages that his vacation responder sent.

    Its few lines are far under the size limit, which spares reading the stored
    payload of everything large he ever sent.
    """
    return f"({alias}.size_estimate < 65536 AND {_gmail_responder(alias)})"


# From-address belongs to one of Zach's synced mailboxes (any account).
_GMAIL_FROM_SELF = (
    "(t.from_address ILIKE '%%' || t.account || '%%' "
    " OR 'SENT' = ANY(t.label_ids) "
    " OR EXISTS (SELECT 1 FROM @gmail_sync_state self "
    "            WHERE self.account <> '' AND t.from_address ILIKE '%%' || self.account || '%%'))"
)
# Addressed to Zach himself: a synced account or his personal domain in To.
_GMAIL_ADDRESSED = (
    "EXISTS (SELECT 1 FROM unnest(t.to_addresses) rcpt "
    "        WHERE rcpt ILIKE '%%' || t.account || '%%' "
    "           OR lower(rcpt) LIKE '%%@zachlatta.com%%' "
    "           OR EXISTS (SELECT 1 FROM @gmail_sync_state self "
    "                      WHERE self.account <> '' AND rcpt ILIKE '%%' || self.account || '%%'))"
)
# >=30 self-sent messages sharing a normalized subject prefix within +/-3 days
# = a mail-merge blast (quote-shopping batches stay under the threshold).
_GMAIL_MERGE_CLUSTER = (
    "(SELECT count(*) FROM ("
    " SELECT 1 FROM @gmail_messages g2"
    f" WHERE {_GMAIL_MERGE_PREFIX.format(col='g2.subject')} = {_GMAIL_MERGE_PREFIX.format(col='t.subject')}"
    "  AND g2.internal_date BETWEEN t.internal_date - interval '3 days'"
    "                           AND t.internal_date + interval '3 days'"
    "  AND g2.from_address ILIKE '%%' || g2.account || '%%'"
    " LIMIT 30) merge_probe) >= 30"
)
# A numbered drip sequence can send a smaller personalized cohort. Require
# ten distinct recipients, the same subject and a bounded time window; an
# individual reply in an existing human thread still remains self below.
_GMAIL_SEQUENCE_CLUSTER = (
    "(t.subject ~* '\\m(week|day|lesson|part|step|episode) +[0-9]+ +(of|/) +[0-9]+\\M' "
    "AND (SELECT count(*) FROM (SELECT DISTINCT rcpt FROM @gmail_messages g2 "
    "CROSS JOIN LATERAL unnest(g2.to_addresses) rcpt "
    f"WHERE {_GMAIL_MERGE_PREFIX.format(col='g2.subject')} = {_GMAIL_MERGE_PREFIX.format(col='t.subject')} "
    "AND lower(g2.subject)=lower(t.subject) AND g2.account=t.account "
    "AND g2.internal_date BETWEEN t.internal_date-interval '3 days' AND t.internal_date+interval '3 days' "
    "AND g2.from_address ILIKE '%%'||g2.account||'%%' LIMIT 10) cohort)>=10)"
)
_GMAIL_THREAD_INBOUND_BEFORE = (
    "EXISTS (SELECT 1 FROM @gmail_messages g3 "
    "        WHERE g3.thread_id = t.thread_id "
    "          AND g3.internal_date < t.internal_date "
    "          AND g3.from_address NOT ILIKE '%%' || g3.account || '%%' "
    "          AND NOT EXISTS (SELECT 1 FROM @gmail_sync_state s3 "
    "                          WHERE s3.account <> '' AND g3.from_address ILIKE '%%' || s3.account || '%%'))"
)
# Zach answered this thread after the message arrived (within 48h): the
# strongest "this conversation has his attention" signal. His vacation responder
# answers machines as readily as people, so what it sent is no sign of his: every
# check for his part in a thread, and the count of whom he writes to, leaves it out.
_GMAIL_MY_REPLY_AFTER = (
    "EXISTS (SELECT 1 FROM @gmail_messages g4 "
    "        WHERE g4.thread_id = t.thread_id "
    "          AND g4.internal_date > t.internal_date "
    "          AND g4.internal_date < t.internal_date + interval '48 hours' "
    "          AND g4.from_address ILIKE '%%' || g4.account || '%%' "
    f"          AND NOT {_gmail_zach_was_away('g4')})"
)
_GMAIL_I_POSTED_IN_THREAD = (
    "EXISTS (SELECT 1 FROM @gmail_messages g5 "
    "        WHERE g5.thread_id = t.thread_id "
    "          AND g5.from_address ILIKE '%%' || g5.account || '%%' "
    f"          AND NOT {_gmail_zach_was_away('g5')})"
)
# Sender is someone Zach has written to at least twice (relationship signal;
# the table is timeline-owned state refreshed by the sync engine).
_GMAIL_KNOWN_CORRESPONDENT = (
    "EXISTS (SELECT 1 FROM @timeline_gmail_correspondents gc "
    "        WHERE gc.addr = lower(COALESCE(NULLIF(substring(t.from_address FROM '<([^>]+)>'), ''), "
    "                                       t.from_address)) "
    "          AND gc.n_sent_to >= 2)"
)


def gmail_correspondents_sql(accounts_relation: str = '@gmail_sync_state') -> str:
    """One aggregation for the engine cache and the read-only benchmark.

    CASE keeps the order: the planner would otherwise read the stored payload
    of every message in the mailbox before asking who sent it. The accounts are
    read once, as an array: asked again for every message, they kept the whole
    scan on one worker (production, 2026-12-26: 21 s cached, 4 s as an array).
    """
    return f"""SELECT lower(COALESCE(NULLIF(substring(rcpt FROM '<([^>]+)>'), ''), rcpt)) AS addr,
                     count(*) AS n_sent_to,max(m.internal_date) AS last_sent_at
        FROM @gmail_messages m CROSS JOIN LATERAL unnest(m.to_addresses) rcpt
        WHERE CASE WHEN m.from_address ILIKE '%%' || m.account || '%%'
                     OR m.from_address ILIKE ANY (ARRAY(SELECT '%%' || s.account || '%%'
                                                        FROM {accounts_relation} s WHERE s.account <> ''))
                   THEN NOT {_gmail_zach_was_away('m')} ELSE false END
        GROUP BY 1"""


_GMAIL_BULK_CATEGORY = (
    "('CATEGORY_PROMOTIONS' = ANY(t.label_ids) OR 'CATEGORY_UPDATES' = ANY(t.label_ids) "
    " OR 'CATEGORY_FORUMS' = ANY(t.label_ids) OR 'CATEGORY_SOCIAL' = ANY(t.label_ids))"
)
# Gmail's CATEGORY_FORUMS bucket spans both real human list discussion and
# newsletter/digest/list-announcement traffic. Preserve the former at cc, but
# demote common broadcast shapes found while sampling the live timeline.
_GMAIL_FORUMS_NOISE = (
    "(t.subject ~* '(digest for .* updates? in .* topics?|recommendations from your substacks)' "
    " OR (t.subject ~* '^\\[[^\\]]+\\]' AND EXISTS ("
    "      SELECT 1 FROM unnest(t.to_addresses || t.cc_addresses) forum_addr "
    "      WHERE forum_addr ~* 'googlegroups\\.com')) "
    " OR t.snippet ~* '(google groups (logo|topic digest)|view all topics|view in browser|"
    "dear .{0,60}(members|newlisters|craigs?newlisters))' "
    " OR t.snippet LIKE '%%͏%%' OR t.snippet LIKE '%%­%%' OR t.snippet LIKE '%%‌%%')"
)
# A free mailbox anyone can open: whatever name it carries, a person has it.
_GMAIL_PERSONAL_MAILBOX = (
    "t.from_address ~* '@(gmail|googlemail|outlook|hotmail|live|msn|yahoo|ymail|aol|icloud|me|mac|"
    "proton|protonmail|pm|gmx|hey|duck|fastmail|zoho|mail|yandex|qq|163|126)\\.[a-z.]{2,8}>?\\s*$'"
)
# Gmail and Outlook give the mail they send an id of their own; mailing software
# makes one under its own domain. A bot can send through either too, so this only
# counts beside a sender that is no bot and headers that show no mailing software.
_GMAIL_TYPED_IN_MAIL_CLIENT = (
    "(t.rfc822_message_id ~* '@(mail\\.gmail\\.com|[a-z0-9.-]+\\.prod\\.outlook\\.com)>?\\s*$')"
)
# An out-of-office answer, by its subject or its headers.
_GMAIL_AUTO_REPLY = (
    "(t.subject ~* '^(automatic reply|auto(matic)?[ -]?(reply|response)|autoreply|"
    "out of (the )?office|ooo)\\M' "
    f"OR {_gmail_responder('t')})"
)
# A person at a shared mailbox types in a mail client too. A mailing list's own
# address and the mailbox's automatic answer are still no person.
_GMAIL_COMPOUND_ROLE_SENDER = (
    f"(t.from_address ~* {_GMAIL_COMPOUND_ROLE_PATTERN} "
    f"AND NOT {_GMAIL_PERSONAL_MAILBOX} "
    f"AND NOT ({_GMAIL_TYPED_IN_MAIL_CLIENT} AND t.from_address !~* '@googlegroups\\.com' "
    f"         AND NOT {_GMAIL_AUTO_REPLY}))"
)
_GMAIL_AUTOMATED_FROM = (
    f"(t.from_address ~* {_GMAIL_BULK_SENDER_PATTERN} "
    f" OR t.from_address ~* {_GMAIL_AUTOMATED_SENDER_PATTERN} "
    f" OR {_GMAIL_COMPOUND_ROLE_SENDER} "
    " OR t.from_address ~* '\\[bot\\]')"
)

# Mail a machine wrote that still reached `direct` through the in-my-thread and
# addressed-to-me fallbacks (sampled 2026-12-01): an out-of-office reply lands
# in the thread Zach started, a newsletter is addressed to him, and a calendar
# access notice or a held-message moderation notice comes from a colleague's or
# the team's own address. RFC 3834's Auto-Submitted, Precedence and the List-*
# headers say so where the sender cannot. These only take rows off `direct`
# (see _GMAIL_DIRECT_DEMOTION): an auto-reply is always machinery; list and bulk
# mail stay direct in a thread Zach has written in (a newsletter only when he
# wrote first, see _GMAIL_NEWSLETTER), and so does a relay.
_GMAIL_BULK_MAIL = (
    "(t.subject ~* '\\m(newsletter|(week|month|year) in review|weekly (digest|roundup|recap))\\M' "
    f"OR {_gmail_header('precedence', 'bulk|junk')} "
    f"OR {_gmail_header('list-unsubscribe')})"
)
_GMAIL_LIST_OR_SYSTEM_NOTICE = (
    "(t.subject ~* '^review a held message\\M' "
    f"OR {_gmail_header('list-id')} "
    f"OR {_gmail_header('precedence', 'list')} "
    f"OR {_gmail_header('auto-submitted', 'auto-(generated|notified)')})"
)
# The kinds below can still read as a person writing, each for its own
# reason; every rule is about how the mail was made, never who sent it.
#
# Mail software stamps these; a person's mail client does not.
_GMAIL_SENT_BY_SOFTWARE = _gmail_header("x-auto-response-suppress|feedback-id|auto-submitted")
# A monitoring alert is sent through the team's own mailer under a teammate's
# address, so the known-correspondent rule took it for the teammate. The subject
# opens with the alert's state ("[tool] WARNING: ...", "[FIRING:2] ..."). A
# person can write "[URGENT] ..." too, so the software stamp is required as well.
_GMAIL_MONITORING_ALERT = (
    "((t.subject ~ '^\\s*(\\[[^\\]]{1,60}\\]\\s*)*(TEST\\s+)?"
    "(WARNING|CRITICAL|ALERT|ALERTING|ERROR|FIRING|TRIGGERED|PROBLEM|DOWN|RESOLVED|RECOVERED|RECOVERY)\\s*:' "
    "  OR t.subject ~* '^\\s*\\[(firing|alerting|triggered|critical|warning|resolved|recovered)(:\\s*\\d+)?\\]') "
    f"AND {_GMAIL_SENT_BY_SOFTWARE})"
)
_GMAIL_ESIGN_SENDER_PATTERN = (
    "'[@.](docusign\\.(net|com)|hellosign\\.com|dropboxsign\\.com|pandadoc\\.(net|com)|"
    "echosign\\.com|adobesign\\.com|signnow\\.com|signwell\\.com|docuseal\\.com|boldsign\\.com)>?\\s*$'"
)
# An e-signature service reporting that a document is finished. Its request to
# sign is someone waiting on Zach, so any request wording keeps the mail direct
# whatever the document is called.
_GMAIL_ESIGN_COMPLETED = (
    f"(t.from_address ~* {_GMAIL_ESIGN_SENDER_PATTERN} "
    "AND (t.subject ~* '^\\s*completed:' "
    "     OR t.snippet ~* '(document|envelope|agreement)s? (has|have) been (completed|signed by (all|everyone))|"
    "everyone has signed|all parties have (signed|completed)') "
    "AND t.snippet !~* '(review and sign|requested your signature|needs your signature|"
    "waiting for you|sent you a document)')"
)
# The same services asking for a signature. Judged by its own words, so the first
# request needs nothing of Zach's in the thread. A notice that he is copied on
# somebody else's request asks him for nothing.
_GMAIL_SIGNATURE_WORDING = (
    "(t.subject || ' . ' || t.snippet) ~* '(review and sign|(requested|needs) your signature|"
    "sent you a document|signature (is )?requested|(a)?waiting (for )?(you to sign|your signature)|"
    "\\mplease (docu)?sign\\M|invited you to sign)'"
)
_GMAIL_SIGNATURE_REQUEST = (
    f"(t.from_address ~* {_GMAIL_ESIGN_SENDER_PATTERN} "
    "AND t.subject !~* '(^\\s*(reminder|voided|declined|expired|cancel(l)?ed|completed|signed)\\M|\\mcc.?d you\\M)' "
    f"AND {_GMAIL_SIGNATURE_WORDING})"
)
# The service repeating a request on a timer. Every one of them opens the subject
# with the word. Nobody sent this copy, so it is not a second direct request: it is
# cc, because the document still waits, and direct only in a thread Zach wrote in.
_GMAIL_SIGNATURE_REMINDER = (
    f"(t.from_address ~* {_GMAIL_ESIGN_SENDER_PATTERN} AND t.subject ~* '^\\s*reminder\\M' "
    f"AND {_GMAIL_SIGNATURE_WORDING})"
)
# Three more kinds of mail from the same services.
#
# Somebody else looked at a document. It asks Zach for nothing, whoever is addressed
# and whatever thread it is in. Its subject repeats the document's title, which can
# sound like a request ("Robin viewed Please DocuSign: ..."), so the service's own
# sentence in the text decides. A text that also asks for a signature is a request.
_GMAIL_SIGNING_VIEWED = (
    f"(t.from_address ~* {_GMAIL_ESIGN_SENDER_PATTERN} "
    "AND t.subject ~* '^[^:]+ viewed( |$)' "
    "AND (t.snippet || ' ' || t.body_text) ~* '(opened\\s+and\\s+viewed\\s+your\\s+document|"
    "document viewed:|your document has been viewed)' "
    "AND (t.snippet || ' ' || t.body_text) !~* '(your signature|signature (is )?requested|sent you|"
    "(please|kindly|and|you to) (counter)?sign)\\M')"
)
# A person's words on a document, carried by the service.
_GMAIL_SIGNING_COMMENT = (
    f"(t.from_address ~* {_GMAIL_ESIGN_SENDER_PATTERN} "
    "AND t.subject ~* '^\\s*(re:\\s*)?new comments? on\\M')"
)
# The request again, sent on a timer because it is about to lapse: a reminder.
_GMAIL_SIGNING_EXPIRATION = (
    f"(t.from_address ~* {_GMAIL_ESIGN_SENDER_PATTERN} AND t.subject ~* '^\\s*expiration pending\\s*:')"
)
# A newsletter declares the list it goes to and a one-click way off it (List-Id
# with RFC 8058). One-click alone proves nothing: a friend's party invitation, an
# event service and Gmail's multi-send all carry it. Nor does Precedence: bulk: a
# help desk puts it on a person's answer to a case. Lists people talk on have a
# List-Id without one-click (Google Groups), or Precedence: list.
_GMAIL_NEWSLETTER = (
    f"({_gmail_header('list-id')} AND {_gmail_header('list-unsubscribe-post')} "
    f"AND NOT {_gmail_header('precedence', 'list')})"
)
# Only what Zach wrote BEFORE a message can make it an answer to him. Forwarding
# a newsletter also puts his mail in its thread, and that made the newsletter
# itself read as a conversation of his.
_GMAIL_I_POSTED_BEFORE = (
    "EXISTS (SELECT 1 FROM @gmail_messages g6 "
    "        WHERE g6.account = t.account AND g6.thread_id = t.thread_id "
    "          AND g6.internal_date < t.internal_date "
    "          AND g6.from_address ILIKE '%%' || g6.account || '%%' "
    f"          AND NOT {_gmail_zach_was_away('g6')})"
)
# Zach either wrote earlier in the thread OR replied directly back to the
# sender (non-forward with the sender in To/CC). Forwarding an automated alert
# to a colleague does not satisfy this, whereas replying to a concierge or
# host does.
_GMAIL_I_ENGAGED_SENDER_IN_THREAD = (
    "EXISTS (SELECT 1 FROM @gmail_messages g6 "
    "        WHERE g6.account = t.account AND g6.thread_id = t.thread_id "
    "          AND g6.from_address ILIKE '%%' || g6.account || '%%' "
    f"          AND NOT {_gmail_zach_was_away('g6')} "
    "          AND (g6.internal_date < t.internal_date "
    "               OR (g6.subject !~* '^\\s*(fwd?|fw):' "
    "                   AND EXISTS (SELECT 1 FROM unnest(g6.to_addresses || g6.cc_addresses) rcpt "
    "                               WHERE lower(COALESCE(NULLIF(substring(rcpt FROM '<([^>]+)>'), ''), rcpt)) "
    "                                   = lower(COALESCE(NULLIF(substring(t.from_address FROM '<([^>]+)>'), ''), t.from_address))))))"
)
# Transactional, CRM and bulk-mailing delivery headers (excluding personal mail
# providers that emit Feedback-ID and eBay member relays).
_GMAIL_AUTOMATED_MAILER = (
    f"({_gmail_header('x-auto-response-suppress|auto-submitted|x-sfmc-stack|x-hs-cid|x-ses-outgoing|x-sg-eid|x-mailgun-sid|x-mandrill-user|x-postmark-id|x-mc-user|x-authentic-smtp|x-report-abuse-to|list-help|list-unsubscribe')} "
    f" OR {_gmail_header('precedence', 'bulk|junk')} "
    f" OR {_gmail_header('x-mailer', 'sendhtml|nlserver')} "
    f" OR ({_gmail_header('feedback-id')} "
    "      AND t.payload_json !~* '\"name\":\\s*\"feedback-id\",\\s*\"value\":\\s*\"[^\"]*:(fastmail|proton|duckcom|purelymail|ebaystarship)'))"
)
_GMAIL_BODY_HEAD = "left(COALESCE(NULLIF(t.body_text, ''), t.body_markdown_clean), 1500)"
# A trip that moved: a changed, delayed or rescheduled time, gate or schedule.
# "Now departs" or a clock time it moved to is always a change. Looser wording
# also turns up in policy text, so clauses that only say what might happen ("if
# your flight is delayed", "about any schedule change", "choose a new pickup
# time") are cut out before it is read. A clause ends at punctuation (\u003b is
# a semicolon, which adapter SQL may not contain) or at a line that does not go
# on in lowercase. What a fare allows, or a company disclaims, also ends at its
# reason ("because your flight is delayed"); "allow extra time" is no such clause.
_GMAIL_CONDITIONAL_CLAUSE = (
    "(\\m([Ii]f|[Ww]hen|[Ww]henever|[Ww]hether|[Oo]nce|[Uu]nless|[Ii]n (the )?(case|event)|[Ww]hose|"
    "[Ss]hould (your|the|an?|any|there)|(that|which|who) (is|are|was|were) (delayed|rescheduled|postponed)|"
    "[Aa]ny (new|schedule|time|gate)|subject to|[Ff]ree (schedule|time|date|gate)|"
    "([Cc]hoose|[Ss]elect|[Pp]ick|[Rr]equest|[Cc]hange|[Mm]ove|[Ss]witch|[Rr]eschedule) ((to|for) )?(a|another) new)\\M"
    "([^.!?,:\\u003b\\n]|\\n(?=[a-z]))*|"
    "\\m([Ww]e will notify you (of|about) an?|not (responsible|liable) for an?|"
    "([Ff]are|[Tt]icket|[Pp]lan|[Bb]ooking|[Pp]olicy) allows?|[Aa]llows? ((an?|one|free) )*((schedule|time|date) )?changes?)\\M"
    "((?!\\s(because|as|since)\\M)([^.!?,:\\u003b\\n]|\\n(?=[a-z])))*)"
)
_GMAIL_TRIP_TIME = (
    "(((scheduled|estimated)\\s+)?(departure|arrival|boarding|pick[- ]?up|drop[- ]?off|check[- ]?(in|out)|flight|"
    "reservation|booking|appointment|start)\\s+(date|time|date\\s+and\\s+time))"
)
# What "a change to your ..." must name to be a trip that moved. "Changes to your
# reservation" is how policy text opens, so a booking alone is not enough.
_GMAIL_TRIP_PART = (
    "((flight|trip|train|shuttle)\\s+)?(schedule|departure|arrival|pick[- ]?up|check[- ]?in|(flight|trip)\\s+times?)"
    "(\\s+(date|time))?"
)
_GMAIL_CLOCK_TIME = "\\d{1,2}(:\\d{2}| ?[ap]\\.?m)"
_GMAIL_TRIP_TEXT = f"(t.subject || ' . ' || t.snippet || ' . ' || {_GMAIL_BODY_HEAD})"
_GMAIL_TRIP_CHANGED = (
    f"({_GMAIL_TRIP_TEXT} ~* "
    "'(\\mnow\\s+(departs|leaves|arrives)\\M|\\mwill\\s+now\\s+(depart|leave|arrive)\\M|"
    f"\\m({_GMAIL_TRIP_TIME}|gate)\\s+is\\s+now\\M(?!\\s+(open|available|clos))|"
    f"\\minstead\\s+of\\s+(at\\s+)?{_GMAIL_CLOCK_TIME}|"
    f"\\m(departure|arrival|pick[- ]?up|check[- ]?in)\\s+is\\s+now\\s+(at\\s+)?{_GMAIL_CLOCK_TIME}|"
    f"\\m(moved?|changed?)\\s+(up|back|forward|to|from)\\s+([a-z]+\\s+){{0,2}}{_GMAIL_CLOCK_TIME}|"
    f"\\mnew\\s+(time|departure|arrival|pick[- ]?up)\\s*(:|is|at)\\s*{_GMAIL_CLOCK_TIME})' "
    f"OR regexp_replace({_GMAIL_TRIP_TEXT}, '{_GMAIL_CONDITIONAL_CLAUSE}', '', 'g') ~* "
    # "Schedule change", "gate and time change", "your gate has changed", "new gate"
    "'(\\m(schedule|gate|time)\\s+change\\M(?!\\s+(fees?|polic|requests?|is\\s+free))|"
    "\\m(schedule|gate|flight)\\s+(has\\s+)?changed\\M|\\mgate\\s+(has|was)\\s+(been\\s+)?(changed|moved)\\M|"
    "\\mnew\\s+((departure|arrival|boarding)\\s+)?gate\\M(?!\\s+code)|"
    # "is delayed", "was rescheduled", "flight 77 delayed", "we've rescheduled your ..."
    "\\m(is|are|was|were|been|will\\s+be)\\s+((now|currently|being|further)\\s+)?(delayed|rescheduled|postponed)\\M"
    "(?!\\s*(\\?|or\\M))|"
    "\\mflight\\s+([a-z]*\\s*\\d+\\s+)?(delayed|rescheduled)\\M(?!\\s*(\\?|or\\M))|"
    "\\m(delayed|rescheduled|postponed)\\s+(your|the|this)\\M|\\mhad\\s+to\\s+(delay|reschedule|postpone)\\M|"
    # "new departure time", "pickup time has been moved", "changed your check-in time"
    f"\\m(new|updated|revised|changed)\\s+{_GMAIL_TRIP_TIME}\\M|"
    f"\\m{_GMAIL_TRIP_TIME}s?\\s+((has|have|was|were)\\s+)?(now\\s+)?(been\\s+)?(changed|moved|updated|revised)\\M|"
    f"\\m(changed|moved|updated|revised)\\s+(your|the)\\s+{_GMAIL_TRIP_TIME}\\M|"
    # "a change to your flight schedule", but not one he could make or pay for
    "(?<!\\m(make|making|request|any)\\s+(an?\\s+)?)\\mchange\\s+to\\s+(your|the)\\s+"
    f"{_GMAIL_TRIP_PART}\\M(?!\\s+(date|time|costs?|fees?|is\\s+free|may|can)\\M)|"
    f"\\m(been|are|had\\s+to\\s+make|made)\\s+(an?\\s+)?changes?\\s+to\\s+(your|the)\\s+{_GMAIL_TRIP_PART}\\M|"
    # "flight delay: ...", "a delay to your flight", but not cover or liability for one
    "(?<!\\m(for|any|or)\\s+)\\mflight\\s+delay\\M"
    "(?!,?\\s+(or|and|cancel[a-z]*|insurance|cover|coverage|protection|compensation|policy|claims?)\\M)|"
    "(?<!\\m(for|any|or)\\s+)\\mdelay\\s+to\\s+(your|the)\\s+(flight|trip|train|shuttle)\\M|"
    # "your departure has changed", "your flight has been moved to Saturday"
    "\\m(departure|arrival|pick[- ]?up|check[- ]?in)\\s+has\\s+(been\\s+)?changed\\M|"
    "\\m(flight|trip|booking|reservation)\\s+has\\s+been\\s+moved\\s+to\\M"
    "(?!\\s+(your|our|an?|the)\\s+([a-z]+\\s+){0,2}(account|system|platform|app|folder|website|site)\\M))')"
)
# Guard for mail that needs Zach to act today (canceled/unconfirmed booking,
# active or impending cancellation/suspension, failed or due payment, a trip
# that moved, or a signature request). Policy boilerplate ("free cancellation
# until...", "can be canceled up to...") is excluded by requiring
# past/present/impending state or provider-initiated cancellation.
_GMAIL_URGENT_ACTION_GUARD = (
    "(t.subject ~* '\\m(cancel(l)?ed|cancellation|unable to|failed|declined|past due|overdue|"
    "payment due|balance due|expired|expiring|suspended|suspension|revoked|denied|overbooked|"
    "update your payment)\\M' "
    "OR t.subject ~* '\\maction required\\M.{0,30}\\m(payment|billing|card|cancel|suspend|verify)\\M' "
    f"OR (t.snippet || ' ' || {_GMAIL_BODY_HEAD}) ~* "
    "'(((has|have) been|was|is|will be|going to be) "
    "(cancel(l)?ed|declined|rejected|suspended|paused|stopped|disabled|revoked|denied|terminated|forfeited|released)|"
    "\\m(had to|must|forced to|need(ed)? to|we(\\s+have)?|have to)\\s+cancel\\s+(your|the|this)\\s+"
    "(booking|reservation|stay|rental|flight|order|appointment|account)\\M|"
    "unable to (confirm|process|complete|fulfill)|regret to inform|could not be (confirmed|processed)|"
    "payment (failed|declined|unsuccessful|could not be processed|is due|due (today|by|before|now|immediately))|"
    "card (was )?(declined|expired)|update your payment|past due|overdue|failed payment|"
    "balance (is )?due|pay the balance|complete payment|"
    "lose your (reservation|booking|spot|room|car|seat)|"
    "service (will|may) be (suspended|paused|stopped|interrupted|disabled|cut off)|"
    "unless you (pay|upgrade|update|confirm|renew)|"
    "re-?book(ed|ing) you|"
    "review and sign|requested your signature|needs your signature|sent you a document)' "
    f"OR {_GMAIL_TRIP_CHANGED})"
)
# Shared by the automated-notice rules below: what the mail must not be before
# its wording is read, and what keeps it direct whatever the wording says.
_GMAIL_NOT_A_PERSONS_MAIL = (
    f"NOT {_GMAIL_PERSONAL_MAILBOX} "
    "AND t.from_address !~* '@members\\.ebay\\.com>?$' "
    "AND t.subject !~* '^\\s*(re|fwd?|fw):'"
)
_GMAIL_NOTHING_WAITS_ON_ZACH = (
    f"NOT {_GMAIL_I_ENGAGED_SENDER_IN_THREAD} "
    f"AND NOT {_GMAIL_URGENT_ACTION_GUARD}"
)
# Automated booking / reservation confirmations, reminders and itineraries:
# requires a routine booking subject AND an automated delivery signal (mailer
# header, Gmail bulk category, or booking role address). A human note with no
# mailer headers, a landlord/host, a personal mailbox, a thread Zach engaged in,
# or any urgent cancellation/payment notice stays direct.
_GMAIL_AUTOMATED_BOOKING_NOTICE = (
    f"({_GMAIL_NOT_A_PERSONS_MAIL} "
    "AND (t.subject ~* '\\m(reservation|booking|parking|rental|itinerary)\\M.*"
    "\\m(confirm(ation|ed)?|reminder|receipt|processed|updated|reference)\\M' "
    "     OR t.subject ~* '\\m(confirm(ation|ed)?|reminder)\\M.*"
    "\\m(reservation|booking|parking|rental|itinerary)\\M' "
    "     OR t.subject ~* '^\\s*your (travel|trip|parking|hotel|flight|car rental|reservation|booking) "
    "(reminder|confirmation)\\M' "
    "     OR t.subject ~* '\\m(booking|itinerary)\\s*(#|no\\.?|number|ref|reference)\\s*:?\\s*[A-Z0-9-]{4,}') "
    f"AND ({_GMAIL_BULK_CATEGORY} "
    "     OR t.from_address ~* '(^|<)(bookings?|itinerary)@' "
    f"     OR {_GMAIL_AUTOMATED_MAILER}) "
    f"AND {_GMAIL_NOTHING_WAITS_ON_ZACH})"
)
# Automated travel/rental/hotel check-in reminders sent by booking or marketing
# software. Human "just checking in" / meeting check-in mail and personal host
# notes stay direct.
_GMAIL_AUTOMATED_CHECKIN_REMINDER = (
    f"({_GMAIL_NOT_A_PERSONS_MAIL} "
    "AND (t.subject ~* 'check[- ]?in' OR t.snippet ~* '(check[- ]?in|skip the counter)') "
    "AND (t.subject ~* '\\m(check[- ]?in (before (your )?(pickup|arrival|flight|stay|trip|departure)|"
    "now|online|is (now )?open|opens|reminder|available)|online check[- ]?in|mobile check[- ]?in|"
    "express check[- ]?in|(time|ready) to check[- ]?in)\\M' "
    f"     OR (t.snippet || ' ' || {_GMAIL_BODY_HEAD}) ~* "
    "'\\m(check[- ]?in before (your )?(pickup|arrival|flight|stay|trip|departure)|skip the counter|"
    "online check[- ]?in is (now )?(open|available)|mobile check[- ]?in|"
    "ready to check[- ]?in for your (flight|stay|trip|rental|pickup))\\M') "
    f"AND ({_GMAIL_BULK_CATEGORY} "
    "     OR t.from_address ~* '(^|<)(bookings?|reservations?|check-?in|itinerary)@' "
    f"     OR {_GMAIL_AUTOMATED_MAILER}) "
    f"AND {_GMAIL_NOTHING_WAITS_ON_ZACH})"
)
# Automated usage or quota limit threshold notices delivered via CRM/ESP
# software or bulk categories (even under an account rep's address or forwarded).
# Impending suspension or payment failure stays direct via the urgent guard.
_GMAIL_USAGE_LIMIT_NOTICE = (
    f"({_GMAIL_NOT_A_PERSONS_MAIL} "
    "AND (t.subject ~* '(limit|quota|allowance|overage|credits?|usage|storage|capacity)' "
    "     OR t.snippet ~* '(limit|quota|allowance|overage)') "
    "AND (t.subject ~* '(\\d+\\s*%%\\s+of\\s+(your\\s+)?([[:alnum:]_-]+\\s+){0,2}"
    "(limit|quota|allowance|credits?|usage|plan|storage|seats?|capacity)|"
    "\\m(usage|task|rate|plan|quota|spending|credit|storage|api|monthly|account|seat|token|bandwidth)\\s+"
    "(limit|quota|cap|threshold)\\s+(used|reached|exceeded|warning|alert|notice|approaching|crossed)|"
    "\\m(reached|exceeded|crossed|approaching|nearing)\\s+(your|its|the)?\\s*"
    "([[:alnum:]_-]+\\s+){0,2}(usage|task|rate|plan|quota|spending|credit|storage|api|monthly)\\s+"
    "(limit|quota|cap|allowance)|"
    "\\m(usage|quota|limit)\\s+(alert|notice|warning)\\M)' "
    f"     OR (t.snippet || ' ' || {_GMAIL_BODY_HEAD}) ~* "
    "'((account|workspace|organization|project|plan)\\s+(has\\s+)?(reached|exceeded|crossed|hit|used)\\s+"
    "(its|your|the|\\d+(\\.\\d+)?\\s*%%\\s+of(\\s+its|\\s+your)?)\\s+([[:alnum:]_-]+\\s+){0,3}"
    "(limit|quota|allowance|credits?)|"
    "\\musage\\s+(has\\s+)?(reached|exceeded|crossed)\\s+\\d+(\\.\\d+)?\\s*%%)') "
    f"AND ({_GMAIL_BULK_CATEGORY} OR {_GMAIL_AUTOMATED_MAILER}) "
    f"AND {_GMAIL_NOTHING_WAITS_ON_ZACH})"
)
# A host telling a customer that a server has used, or is about to use, the
# traffic its plan includes. Billing for more is routine; a shutdown is not, and
# the urgent guard keeps that direct.
_GMAIL_TRAFFIC_NOTICE = (
    f"({_GMAIL_NOT_A_PERSONS_MAIL} "
    "AND t.subject ~* '\\m(exceed(s|ed|ing)?|reached|used|over)\\M.{0,40}"
    "\\mincluded\\s+(monthly\\s+)?(traffic|bandwidth|(data\\s+)?transfer)\\M' "
    f"AND ({_GMAIL_BULK_CATEGORY} OR {_GMAIL_AUTOMATED_MAILER}) "
    f"AND {_GMAIL_NOTHING_WAITS_ON_ZACH})"
)
# Mass holiday / seasonal mailings sent by organizations (even through a
# corporate mailbox without bulk headers). Requires both a standalone holiday
# greeting subject AND a genuine collective-audience or bulk header signal so
# personal holiday notes ("Happy Holidays from Exampleville") and plain pitches stay
# direct.
_GMAIL_MASS_HOLIDAY_MAILING = (
    f"({_GMAIL_NOT_A_PERSONS_MAIL} "
    "AND t.subject ~* '^\\s*(happy holidays|holiday greetings|season[''’]?s greetings|"
    "merry christmas|happy new year|happy thanksgiving|warm(est)? holiday wishes|"
    "holiday wishes|happy hanukkah|happy kwanzaa|joyous holidays|"
    "wishing you (a )?(happy|wonderful|joyous|safe|peaceful) (holiday|holidays|new year|season))\\M' "
    "AND (left(COALESCE(NULLIF(t.body_text, ''), t.body_markdown_clean), 1000) ~* "
    "'(^\\s*(to (all )?our (clients|friends|community|partners|supporters|customers|members|colleagues|donors|network)|"
    "dear (clients|friends|community|partners|supporters|customers|members|valued|all))\\M|"
    "\\mfrom all of us (here )?at \\M|\\mfrom the entire team at \\M|\\mfrom everyone at \\M|"
    "\\min lieu of holiday gifts\\M|\\mour offices? will be closed\\M)' "
    f"     OR {_gmail_header('list-unsubscribe')} "
    f"     OR {_gmail_header('precedence', 'bulk|junk')}) "
    f"AND {_GMAIL_NOTHING_WAITS_ON_ZACH})"
)
# The legal pages a vendor keeps for all its customers. Never a bare "policy" or
# "agreement": those are insurance, grants, leases and contracts.
_GMAIL_VENDOR_POLICY = (
    "(sub-?processors?|terms (of (service|use)|(and|&) conditions)|\\mTOS\\M|"
    "privacy (policy|policies|notices?|statement)|(acceptable use|cookie) policy|"
    "data (processing|protection) (addendum|agreement|terms)|\\mDPA\\M)"
)
# A vendor telling every customer that its own subprocessor list, terms or
# privacy policy changed. The subject names the document, the text says "we"
# changed it (or when it takes effect), and mass-mail software sent it. A person
# can write the same words, from a legal@ address or through a sales tool, so the
# sender's address is no signal, and talking to him (any "I", a question, an
# attachment, "please send it back", "your policy"), a known correspondent or
# anything he must accept keeps the mail direct. A bare "my" is no signal: it
# sits in vendors' links. (Snippets hold &#39; for an apostrophe, matched with a
# dot because adapter SQL may not contain a semicolon.)
_GMAIL_VENDOR_POLICY_NOTICE = (
    f"({_GMAIL_NOT_A_PERSONS_MAIL} "
    f"AND t.subject ~* '{_GMAIL_VENDOR_POLICY}' "
    f"AND (t.subject || ' . ' || t.snippet || ' ' || {_GMAIL_BODY_HEAD}) ~* "
    "'(\\mwe((''|’|&#39.)(ve|re|ll)| have| are| will)? ([a-z]+ ){0,2}"
    "(updat|chang|revis|amend|modif|add(ing|ed)\\M|mak(e|ing)\\M|made\\M)[^.!?]{0,80}"
    f"{_GMAIL_VENDOR_POLICY}|"
    "\\m(changes?|updates?|revisions?|terms|policy|statement|notice|policies|they)( will)? "
    "((take|go|come)s? (in)?(to )?effect|(is|are|be) effective)\\M|"
    "\\mby continuing to use\\M|\\mif you continue (using|to use)\\M)' "
    f"AND ({_GMAIL_BULK_CATEGORY} OR {_GMAIL_AUTOMATED_MAILER} "
    f"     OR {_gmail_header('x-marketoid|x-msys-api|x-elqpod')}) "
    f"AND (t.subject || ' ' || {_GMAIL_BODY_HEAD}) !~ "
    "'\\mI\\M' "
    f"AND (t.subject || ' ' || {_GMAIL_BODY_HEAD}) !~* "
    "'(\\m(attached|enclosed|redlines?|draft|countersign|let me know|as discussed|"
    "per (your|our (call|conversation|discussion|chat))|you (asked|requested|mentioned|raised|suggested)|"
    "your (comments|feedback|edits|signature|lawyer|counsel|board)|"
    "happy to|looking forward|follow(ing)? up|(a|quick|short) (call|chat)|"
    "(good|great|nice) (talking|speaking|chatting|meeting))\\M|"
    "\\myour ((new|updated|revised|current) )?(privacy|terms|data processing|sub-?processor|DPA)|"
    "\\m(does|do|can|could|would|will) (you|this|that|it) (?!need\\M|have\\M)[^.!?]{0,80}\\?|"
    "(?<!no )(?<!no further )\\maction (is |may be )?(required|needed)\\M|"
    "\\m(must|need to|required to|have to) (re-?)?(accept|agree|consent|sign|approve)\\M|"
    "\\m(call|email|tell)\\s+me\\M|\\msend\\s+(it|this)\\s+back\\M|"
    "\\mplease\\M[^.!?]{0,40}\\m(accept|agree|approve|sign|return|send)\\M|"
    "\\many\\s+(thoughts|concerns)\\M[^.!?]{0,40}\\?|"
    "\\mto\\s+keep\\s+your\\M|\\mlose\\s+access\\M|(\\mnot|n(''|’)t)\\s+(yet\\s+)?accepted\\M)' "
    f"AND NOT {_GMAIL_KNOWN_CORRESPONDENT} "
    f"AND {_GMAIL_NOTHING_WAITS_ON_ZACH})"
)
# Bulk promotional or broadcast mailings carrying BOTH Precedence: bulk|junk
# AND RFC 8058 one-click unsubscribe (without List-Id, which _GMAIL_NEWSLETTER
# already handles untouched). Bare Precedence: bulk (help desks) and bare
# one-click (party invites) stay direct.
_GMAIL_BULK_BROADCAST = (
    f"({_gmail_header('precedence', 'bulk|junk')} "
    f"AND {_gmail_header('list-unsubscribe-post')} "
    f"AND NOT {_gmail_header('precedence', 'list')} "
    f"AND {_GMAIL_NOTHING_WAITS_ON_ZACH})"
)
# The sender's own words: quoted and forwarded text below them is cut off.
_GMAIL_QUOTED_TEXT = (
    "(-{5,}\\s*(forwarded|original) message|begin forwarded message|\\n\\s*>|"
    "\\mOn\\s[^\\n]{5,120}\\s+[^\\n]{0,80}wrote:).*$"
)
_GMAIL_OWN_WORDS = (
    "regexp_replace(COALESCE(NULLIF(t.body_text, ''), t.body_markdown_clean), "
    f"'{_GMAIL_QUOTED_TEXT}', '', 'i')"
)
# Commands to a mailing list, never a polite refusal: a person asking a favour
# also invites a "no thanks" or a "pass".
_GMAIL_LIST_COMMAND = (
    "[\"“”‘’\\u0027](please stop|stop|unsubscribe( me)?|opt out|remove( me)?)[.!]?[\"“”‘’\\u0027]"
)
_GMAIL_SCRIPTED_OPT_OUT = (
    f"({_GMAIL_OWN_WORDS} ~* '"
    # "Type X and we will leave you alone", in any wording.
    f"\\m(reply|respond|say|write|type)\\M[^.!?\\n]{{0,20}}{_GMAIL_LIST_COMMAND},?\\s+(and|to)\\s[^.!?\\n]{{0,40}}"
    "(stop|won.t|will not|not follow|close|leave|move on|last|remove|opt out)|"
    # "If it is not relevant, respond X."
    "\\mif (this|it)( is|.s)? ?(not|isn.t) (a fit|relevant|for you|a priority)[^.!?\\n]{0,20}"
    f"\\m(reply|respond|say)\\M[^.!?\\n]{{0,10}}{_GMAIL_LIST_COMMAND}')"
)
# Cold outreach that says so itself. Most of it cannot be told from a stranger
# writing to Zach personally, and that stays direct: only a quoted list command
# to send back ("stop", "unsubscribe") moves a message. A sales tool's footer or
# header does not: the same tool sends a person's answer to an enquiry, a
# sign-up or an introduction. Mail from a personal mailbox, and from anyone Zach
# has written to more than once, never counts either.
_GMAIL_COLD_OUTREACH = (
    f"(NOT {_GMAIL_PERSONAL_MAILBOX} AND NOT {_GMAIL_KNOWN_CORRESPONDENT} "
    "AND t.subject !~* '^\\s*(fwd?|fw):' "
    f"AND {_GMAIL_SCRIPTED_OPT_OUT})"
)
# A person's words that a service carried to Zach. The mail is the service's, so
# Gmail files it with its receipts; how it was made tells them apart.
#
# A marketplace passes on what a guest or host typed, with a Reply-To address
# made for that one conversation. Its receipts and reviews have no such address.
_GMAIL_JSON_TEXT = '([^"\\\\]|\\\\.)*'
_GMAIL_RELAYED_MESSAGE = (
    "(t.subject ~* '^\\s*re:' "
    f"AND {_gmail_header('x-category', 'message')} "
    f"AND {_gmail_header('reply-to', _GMAIL_JSON_TEXT + '[[:alnum:]_-]{20,}@reply[.]')})"
)
# Help-desk software stamps the comment a staff member wrote on a case. This one is read
# before the demotions; _GMAIL_DESK_ANSWER knows the other products and is asked last.
_GMAIL_STAFF_ANSWER = (
    "(t.subject ~* '^\\s*re:' "
    f"AND {_gmail_header('x-intercom-comment-id')} "
    f"AND {_gmail_header('x-intercom-notification-reason', 'support_email')} "
    f"AND NOT {_GMAIL_AUTO_REPLY})"
)
# A note someone wrote in Gmail or Outlook that Gmail filed under Updates.
_GMAIL_TYPED_NOTE = (
    "('CATEGORY_UPDATES' = ANY(t.label_ids) "
    f"AND {_GMAIL_TYPED_IN_MAIL_CLIENT} AND NOT {_GMAIL_AUTOMATED_FROM} "
    f"AND NOT {_GMAIL_AUTOMATED_MAILER} AND NOT {_GMAIL_LIST_OR_SYSTEM_NOTICE})"
)
# Mail the bulk fallback would call noise that a person wrote, or that waits on
# Zach: direct when it is to him, cc when he is only copied. A staff answer and a
# reminder to sign are direct only in a thread he took part in.
_GMAIL_BULK_FALLBACK = (
    f"CASE WHEN {_GMAIL_STAFF_ANSWER} OR {_GMAIL_SIGNATURE_REMINDER} THEN "
    f"  CASE WHEN {_GMAIL_ADDRESSED} AND {_GMAIL_I_POSTED_IN_THREAD} THEN 'direct' ELSE 'cc' END "
    f"WHEN {_GMAIL_RELAYED_MESSAGE} OR {_GMAIL_SIGNATURE_REQUEST} OR {_GMAIL_TYPED_NOTE} THEN "
    f"  CASE WHEN {_GMAIL_ADDRESSED} THEN 'direct' ELSE 'cc' END "
    "ELSE 'noise' END"
)
_GMAIL_DIRECT_DEMOTION = (
    f"CASE WHEN {_GMAIL_AUTO_REPLY} THEN 'noise' "
    # Their software puts mass-mail headers on these too.
    f"WHEN {_GMAIL_RELAYED_MESSAGE} OR {_GMAIL_STAFF_ANSWER} "
    f"  OR {_GMAIL_SIGNING_COMMENT} OR {_GMAIL_SIGNING_EXPIRATION} THEN 'direct' "
    # A relayed mention can be titled like an alert ("[repo] ERROR: ..."), and
    # GitHub and Docs put list headers on every relay; the relay rules above
    # already decided which of their copies are aimed at him.
    f"WHEN t.from_address !~* {_GMAIL_RELAY_SENDER_PATTERN} AND {_GMAIL_MONITORING_ALERT} THEN 'noise' "
    f"WHEN {_GMAIL_ESIGN_COMPLETED} THEN 'noise' "
    # Some services put mass-mail headers on a request for one signature.
    f"WHEN {_GMAIL_SIGNATURE_REQUEST} THEN 'direct' "
    f"WHEN t.from_address !~* {_GMAIL_RELAY_SENDER_PATTERN} AND {_GMAIL_NEWSLETTER} "
    f"  AND NOT {_GMAIL_I_POSTED_BEFORE} THEN 'noise' "
    f"WHEN t.from_address !~* {_GMAIL_RELAY_SENDER_PATTERN} "
    f"  AND ({_GMAIL_AUTOMATED_BOOKING_NOTICE} "
    f"       OR {_GMAIL_AUTOMATED_CHECKIN_REMINDER} "
    f"       OR {_GMAIL_USAGE_LIMIT_NOTICE} "
    f"       OR {_GMAIL_TRAFFIC_NOTICE} "
    f"       OR {_GMAIL_MASS_HOLIDAY_MAILING} "
    f"       OR {_GMAIL_VENDOR_POLICY_NOTICE} "
    f"       OR {_GMAIL_BULK_BROADCAST}) THEN 'noise' "
    f"WHEN {_GMAIL_I_POSTED_IN_THREAD} OR t.from_address ~* {_GMAIL_RELAY_SENDER_PATTERN} THEN 'direct' "
    f"WHEN {_GMAIL_SIGNATURE_REMINDER} THEN 'cc' "
    f"WHEN {_GMAIL_BULK_MAIL} THEN 'noise' "
    f"WHEN {_GMAIL_LIST_OR_SYSTEM_NOTICE} THEN 'cc' "
    f"WHEN {_GMAIL_COLD_OUTREACH} THEN 'noise' "
    "ELSE 'direct' END"
)

# A person's answer to something Zach wrote leaves noise, whatever put it there: a
# role address ("support@"), Gmail's Promotions, a help desk. Judged last, over rows
# every rule above calls noise, so it moves nothing else.
#
# "Re:" in a subject proves nothing. The message has to answer Zach (it names mail he
# sent, or continues a thread he wrote in), show that a person wrote it, and carry
# nothing that says software did. A receipt robot answers his mail in his thread too:
# without a mark of a person the message stays noise.
#
# A message with one of its own attached brings that one's headers along, which the
# stored payload keeps under "parts": only the message's own are read. Read once,
# because every mention of the payload unpacks it again.
#
# The words are the message's own: without the mail quoted below them, and on a help
# desk's page, which prints the whole case, only down to the end of the newest comment.
# An older receipt says nothing about the answer above it.
_GMAIL_COMMENT_LINE = (
    # "------ Robin, Jan 2, 10:00" or "*Robin* (Example Shop) Jan 2, 10:00".
    "(?:-{40,}\\s*([^,\\n]+),|\\*([^*\\n]+)\\*(?:\\s+\\([^)\\n]+\\))?)"
    "\\s+(?:[a-z]+\\.?\\s+\\d\\d?|\\d\\d?\\.?\\s+[a-z]+)\\M"
)
# The line above a quoted mail, in the forms _GMAIL_QUOTED_TEXT does not know. Apart from
# it, because the two as one pattern cost three times as much.
_GMAIL_QUOTED_BY_ADDRESS = (
    "(\\n[^\\n]*@[^\\n]*\\m(wrote|schrieb|a écrit|escribió|escreveu|ha scritto)\\s*:.*$|"
    "\\n\\W*(from|von|de|da|发件人)\\W*[:：][^\\n]*@.*$)"
)
_GMAIL_ANSWER_INPUTS = (
    "SELECT head, whole, regexp_replace(left(regexp_replace("
    f"array_to_string((regexp_split_to_array(whole, '{_GMAIL_COMMENT_LINE}', 'i'))[1:2], chr(10)), "
    f"'{_GMAIL_QUOTED_BY_ADDRESS}', '', 'i'), 4000), '{_GMAIL_QUOTED_TEXT}', '', 'i') AS words "
    "FROM (SELECT split_part(t.payload_json, '\"parts\":', 1) AS head, "
    # Plain text can still hold its page's tags; an address in brackets is no tag.
    "regexp_replace(left(COALESCE(NULLIF(t.body_text, ''), t.body_markdown_clean), 12000), '<[a-z/][^>@]*>', ' ', 'gi') AS whole "
    "OFFSET 0) message OFFSET 0"
)


def _gmail_own_header(name: str, value: str = "") -> str:
    """One of the message's own headers, inside _GMAIL_ANSWER_INPUTS."""
    return f"(m.head ~* '\"name\":\\s*\"({name})\",\\s*\"value\":\\s*\"({value})')"


# Programs a person types mail in, by the name they give themselves, and the companies
# that only host people's mailboxes, by the tag they add last. The name has to be a whole
# one in its own place: "BulkMailer" holds "KMail", and a robot can call itself Mozilla.
_GMAIL_WRITTEN_IN_MAIL_PROGRAM = (
    "("
    + _gmail_own_header(
        "x-mailer|user-agent",
        "\\s*(foxmail|apple mail|(iphone|ipad) mail|(microsoft (office )?|microsoft-mac)?outlook|"
        "(mozilla[^\"]* )?thunderbird|superhuman|airmail|mailspring|polymail|zoho mail|open-xchange|yamail|mail\\.ru|"
        "messagingengine\\.com webmail|zzymail|roundcube|(internet messaging program \\(imp\\) )?horde|squirrelmail|"
        "mailmate|em_?client|k-9 mail|evolution|mutt|kmail|sogomail|(qualcomm [^\"]*)?eudora)\\M",
    )
    + " OR "
    + _gmail_own_header(
        "feedback-id", "[^\"]*:(user:proton|fastmail|protonmail|duckcom|purelymail|hmail|ssnet|anonaddy)\\s*\""
    )
    + ")"
)
# Help-desk software marks what a staff member wrote; each product has its own mark,
# and its receipts and surveys do not carry it.
#
# Zendesk calls all its mail automatic, so only the line above a comment tells. The
# newest comment is first. If that is Zach's own, his mail is being read back to him.
# Surveys and reminders print old comments too, below a text of their own.
_GMAIL_FROM_ZENDESK = _gmail_own_header("x-mailer", "zendesk mailer\\M")
_GMAIL_ZENDESK_COMMENT = (
    f"({_GMAIL_FROM_ZENDESK} AND COALESCE("
    f"(SELECT COALESCE(author[1], author[2]) FROM regexp_matches(m.whole, '{_GMAIL_COMMENT_LINE}', 'i') author), "
    "'zach') !~* '(^\\s*zach|\\m(bot|robot|automation|system)\\M)')"
)
# Python 3.10 allows no backslash inside an f-string's braces, so these stand apart.
_GMAIL_DESK_PROGRAM = _gmail_own_header("x-mailer", "(zammad\\M|desk\\.com\\M|osticket\\M|cerb |front \\()")
_GMAIL_SALESFORCE_SENT = _gmail_own_header("x-sfdc-emailcategory", "(quickactionemail|emailauthoremail)\\M")
_GMAIL_DESK_ANSWER = (
    f"({_GMAIL_ZENDESK_COMMENT} "
    # Zammad and three others, by the program; Front is a mailbox a team shares.
    f"OR {_GMAIL_DESK_PROGRAM} "
    # Salesforce: a person pressed send on a case, or its software mails their comment.
    f"OR {_GMAIL_SALESFORCE_SENT} "
    f"OR ({_gmail_own_header('x-sfdc-emailcategory', 'apisinglemail')} "
    "    AND m.words ~* '^\\W*a new comment has been added to your case\\M') "
    # Intercom, as it marks a teammate's reply now and before.
    f"OR ({_gmail_own_header('x-intercom-comment-id')} "
    f"    AND ({_gmail_own_header('x-intercom-notification-reason', 'support_email')} "
    f"         OR {_gmail_own_header('x-mailgun-tag', 'user-admin_reply')})) "
    # Help Scout, Freshdesk, Groove, OTRS, HubSpot's inbox and GitHub's support desk,
    # by where the message was made.
    "OR t.rfc822_message_id ~* '(@(helpscout\\.net|email\\.freshdesk\\.com|groovehq\\.com|otrs\\.[a-z0-9.-]+|"
    "([a-z0-9-]+\\.)*hubspot-inbox\\.com)|^<discussions/[^>]*/comments/[^>]*@github\\.com)>\\s*$' "
    "OR m.words ~* '^\\s*-- (please )?reply above this line --')"
)
# Software that sends for a company. Alone it says nothing (a team's mailbox can send
# through it), but then a person's mark has to be there too.
_GMAIL_SENDING_SERVICE = (
    "("
    + _gmail_own_header(
        "x-mailer|user-agent|x-auto-response-suppress|x-ses-[a-z-]*|x-sfdc-[a-z-]*|x-sfmc-stack|x-hs-cid|"
        "x-sg-eid|x-mailgun-[a-z-]*|x-mandrill-user|x-postmark-id|x-pm-message-options|x-mc-user|x-msfbl|"
        "x-marketoid|x-job|x-campaign[a-z-]*|x-report-abuse(-to)?|x-complaints-to|feedback-id|list-[a-z-]*"
    )
    + ")"
)
_GMAIL_REPLY_SUBJECT = (
    "(t.subject ~* '^\\s*((\\[[^\\]]+\\]|\\([^)]+\\))\\s*)*:?\\s*"
    "(re|aw|sv|antw|odp|vs|r|rif|回复|答复|回覆)\\s*(\\[\\d+\\])?\\s*[:：]')"
)
_GMAIL_NAMED_MAIL = "[^\"]*<[^<>\\s\"]+>"
_GMAIL_NAMES_AN_EARLIER_MAIL = _gmail_own_header("in-reply-to", _GMAIL_NAMED_MAIL)
# What the message says when software wrote it: the marks RFC 3834 and mailbox robots
# use and the subjects of receipts and surveys. (What follows "Re:" in a subject is
# the title of the mail it answers, often Zach's own.) Then, in its text, the words of a
# receipt for his mail, a survey, a reminder, an assistant that is a program. A person
# can use some of these words, and then the mail stays noise as before. The reverse
# would put a robot in front of him.
_GMAIL_AUTO_SUBMITTED = _gmail_own_header("auto-submitted", "(?!\\s*no\\M)")
_GMAIL_BULK_PRECEDENCE = _gmail_own_header("precedence", "\\s*(bulk|junk|auto)")
_GMAIL_SAYS_AUTOMATIC = (
    f"(({_GMAIL_AUTO_SUBMITTED} AND NOT {_GMAIL_ZENDESK_COMMENT}) "
    f"OR {_GMAIL_BULK_PRECEDENCE} "
    f"OR {_gmail_own_header('x-auto-?(reply|respond)[a-z-]*|x-failed-recipients|list-unsubscribe-post')} "
    f"OR ({_gmail_own_header('list-unsubscribe')} AND NOT {_gmail_own_header('list-id')}) "
    "OR regexp_replace(t.subject, '\\m(re|aw|sv|antw)\\s*[:：].*$', '', 'i') ~* '("
    "(^|:)\\s*(automatic reply|auto(matic)?[ -]?(reply|response)|autoreply|out of (the )?office|ooo|"
    "automatische antwort|réponse automatique|respuesta automática|resposta automática)\\M|"
    "how would you rate|how did we do|how.d we do|how was your|rate your experience|"
    "(request|message|ticket|case)( #?\\d+)? (received|solved|closed|created|is pending)|^\\s*request #\\d+|due to inactivity|"
    "\\msurvey\\M|feedback about your|\\mplease rate\\M|what you think)')"
)
# Costly to compile, and Postgres keeps only a few patterns: asked last, of the few
# messages everything else would let through.
#
# Receipts in the languages Zach's mail comes in, and what a program says of itself.
_GMAIL_RECEIPT_WORDS = (
    "\\m(automated|automatic|auto-?generated)\\s+(e-?mail|message|reply|response|follow-?up|confirmation|notification)\\M|"
    "(?<!description\\s)\\mautomatically\\s+(generated|created|sent)\\M|\\mthis\\s+is\\s+an?\\s+auto|"
    "\\m(do not|don.t)\\s+reply\\s+to\\s+this\\M|"
    "\\m(received|got)\\s+your\\s+([a-z]+\\s+)?(e-?mail|message|request|inquiry|enquiry|ticket|receipt|submission|application|query)s?\\M"
    "(?!\\s+(to|for|about|that|regarding|from)\\M)|"
    "\\myour\\s+([a-z]+\\s+)?(e-?mail|message|request|inquiry|enquiry|ticket|case|query|application|receipt)\\M"
    "[^.!?]*\\m(has|have)\\s+been\\s+(successfully\\s+)?(received|created|logged|opened|closed|solved|resolved|assigned\\s+to)\\M|"
    "\\ma\\s+([a-z]+\\s+)*(ticket|case|request)\\s+has\\s+been\\s+(created|opened)\\M|"
    "\\m(thanks|thank\\s+you)\\s+for\\s+(contacting|reaching|e-?mailing|writing|getting\\s+in\\s+touch|your\\s+(e-?mail|message|inquiry|interest))\\M"
    "[^.!?]*[.!?]?[^.!?]*[.!?]?[^.!?]*\\m(will|aim\\s+to|strive\\s+to|try\\s+to|do\\s+our\\s+best\\s+to)\\s+"
    "(get\\s+back|respond|reply|be\\s+in\\s+touch|review\\s+your)\\M|"
    "^\\W*case\\s+number\\s*:|\\mmark(ed)?\\s+([a-z]+\\s+)*solved\\M|\\mclosed\\s+and\\s+merged\\M|\\mdue\\s+to\\s+inactivity\\M|"
    "\\mremember\\s+to\\s+follow\\s+us\\M|"
    "\\myour\\s+(ticket|case|request)\\s+(number|id)\\s+is\\M|"
    "\\mstatus\\s+of\\s+your\\s+(request|ticket|case|order)\\M[^.!?]*\\m(changed|updated)\\M|"
    "^\\W*((your|payment)\\s+)*receipt\\M|\\mhere(.s|\\s+is)\\s+your\\s+receipt\\M|"
    # Such a notice opens with the absence, or gives "I will be out" a sentence of its own.
    # A person mentions one in passing.
    "^[^.!?]*[.!?]?[^.!?]*\\m(I.m|I\\s+am)\\s+([a-z]+\\s+)?(out\\s+of\\s+(the\\s+)?office|on\\s+(annual\\s+leave|leave|vacation|holiday))\\M|"
    "(^|[.!?\\n])\\s*I\\s+will\\s+be\\s+out\\s+of\\s+the\\s+office\\M|"
    # The desk's promise that somebody will answer, and a mailbox nobody reads.
    "\\msomeone\\s+from\\s+our\\s+team\\s+will\\s+contact\\s+you\\M|\\mthis\\s+mailbox\\s+is\\s+not\\s+monitored\\M|"
    "\\m(I.m|I\\s+am|this\\s+is)\\s+(an?\\s+|your\\s+)?(AI|virtual|automated)\\M|"
    "\\mautomatische\\s+(antwort|nachricht|e-?mail|bestätigung)|\\mautomatisch\\s+(erstellt|generiert|versendet|verschickt)|\\meingangsbestätigung|"
    "\\m(ihre|deine)\\s+(anfrage|nachricht|e-?mail|ticket)\\M[^.!?]*\\m(eingegangen|eingetroffen|erhalten)\\M|"
    "\\mréponse\\s+automatique|\\maccusé\\s+de\\s+réception|\\mreçu\\s+votre\\s+(demande|message|courriel|e-?mail)|"
    "\\mvotre\\s+(demande|message)\\M[^.!?]*\\m(reçue?|enregistrée?)\\M|"
    "\\mrespuesta\\s+automática|\\macuse\\s+de\\s+recibo|\\mrecibido\\s+(tu|su)\\s+(solicitud|mensaje|correo|consulta)|"
    "\\m(tu|su)\\s+(solicitud|mensaje|correo|consulta)\\M[^.!?]*\\mrecibid[oa]\\M|"
    "\\mresposta\\s+automática|\\mrecebemos\\s+([oa]\\s+)?(seu|sua)\\s+(pedido|mensagem|e-?mail|solicitação)|"
    "\\m(seu|sua)\\s+(pedido|mensagem|e-?mail|solicitação)\\M[^.!?]*\\mrecebid[oa]\\M|"
    "\\m(uw|je|jouw)\\s+(bericht|aanvraag|e-?mail|vraag|verzoek)\\M[^.!?]*\\montvangen\\M|"
    "\\mricevuto\\s+(il|la)\\s+(tu|su|vostr)[oa]\\s+(richiesta|messaggio|e-?mail)\\M"
)
# A person's signature can promise an answer time or ask for a rating as well, so
# these count only above it.
_GMAIL_SURVEY_WORDS = (
    "\\m(respond|reply|get\\s+back|response)\\M[^.!?]*\\mwithin\\s+[^.!?]*\\m(hours?|days?)\\M|"
    "\\mfriendly\\s+(reminder|follow-?up)\\M|\\mhad\\s+a\\s+chance\\s+to\\s+review\\s+the\\s+latest\\M|"
    "\\mhear\\s+what\\s+you\\s+think\\s+of\\s+our\\M|\\mhow\\s+would\\s+you\\s+rate\\s+(the|your|our)\\M|"
    "\\mtake\\s+a\\s+moment\\s+to\\s+(answer|rate)\\M|\\msatisfaction\\s+survey\\M"
)
_GMAIL_SIGNATURE_BELOW = (
    "\\n\\s*(--\\s*\\n|((best|kind|kindest|warm|many|with)\\s+)*(regards|wishes|thanks|thank you|best|cheers|sincerely|"
    "mit freundlichen grüßen|cordialement|saludos|atenciosamente)\\s*[,.!]?\\s*\\n).*$"
)
_GMAIL_WORDS_OF_A_ROBOT = (
    f"(m.words ~* '({_GMAIL_RECEIPT_WORDS})' "
    f"OR regexp_replace(m.words, '{_GMAIL_SIGNATURE_BELOW}', '', 'i') ~* '({_GMAIL_SURVEY_WORDS})')"
)


def _gmail_zach_wrote(alias: str) -> str:
    """A message Zach wrote himself, from any of the addresses a mailbox sends as."""
    return (
        f"(({alias}.from_address ILIKE '%%' || {alias}.account || '%%' OR 'SENT' = ANY({alias}.label_ids)) "
        f"AND NOT {_gmail_zach_was_away(alias)})"
    )


# The message names mail Zach sent. Asked of every mailbox: an answer to one of his
# addresses can arrive at another, and in a thread of its own. The partial index
# gmail_messages_sent_message_id_idx serves it.
def _gmail_names_mail_zach_sent(which: str = "") -> str:
    return (
        "EXISTS (SELECT 1 FROM @gmail_messages g7 "
        "        WHERE g7.rfc822_message_id = ANY(ARRAY("
        "              SELECT named[1] FROM regexp_matches(m.head, "
        "                '\"name\":\\s*\"(?:in-reply-to|references)\",\\s*\"value\":\\s*\"((?:[^\"\\\\]|\\\\.)*)\"', 'gi') header, "
        "              regexp_matches(header[1], '<[^<>\\s]+>', 'g') named)) "
        f"          AND 'SENT' = ANY(g7.label_ids) {which}"
        f"          AND NOT {_gmail_zach_was_away('g7')})"
    )


_GMAIL_NAMES_MAIL_ZACH_SENT = _gmail_names_mail_zach_sent()
# Nobody reads a mail and answers it in twenty seconds. A robot does, in any language.
_GMAIL_CAME_AT_ONCE = _gmail_names_mail_zach_sent(
    "AND t.internal_date - g7.internal_date BETWEEN interval '0' AND interval '20 seconds' "
)
_GMAIL_ZACH_WROTE_EARLIER_IN_THREAD = (
    "EXISTS (SELECT 1 FROM @gmail_messages g8 "
    "        WHERE g8.account = t.account AND g8.thread_id = t.thread_id "
    f"          AND g8.internal_date < t.internal_date AND {_gmail_zach_wrote('g8')})"
)
# A desk also writes first: a renewal offer, a compliance notice, a welcome, sent by a
# program under a staff member's name and in the same mark. What tells an answer is
# that it answers something. It names a mail that is not the desk's own, or carries
# the words of somebody else below its own, or Zach wrote in the thread before it.
_GMAIL_DESK_DOMAIN = "lower(rtrim(split_part(t.rfc822_message_id, '@', 2), '> '))"
_GMAIL_NAMES_ANOTHERS_MAIL = (
    "EXISTS (SELECT 1 FROM regexp_matches(m.head, "
    "          '\"name\":\\s*\"in-reply-to\",\\s*\"value\":\\s*\"((?:[^\"\\\\]|\\\\.)*)\"', 'i') header, "
    "        regexp_matches(header[1], '<[^<>\\s@]+@([^<>\\s]+)>', 'g') named "
    # Thousands of senders share these, so the same one is no sign of the same desk.
    f"        WHERE (lower(named[1]) <> {_GMAIL_DESK_DOMAIN} "
    f"               OR {_GMAIL_DESK_DOMAIN} ~ '(^mail\\.gmail|\\.outlook|(^|\\.)amazonses)\\.com$') "
    "          AND named[1] !~* '(^|\\.)zendesk\\.com$')"
)
# The mails quoted on the page, by the address in the line above each. ("&gt." is an
# escaped bracket: adapter SQL may not contain a semicolon.)
_GMAIL_QUOTED_SENDERS = (
    "regexp_matches(m.whole, "
    "     '([[:alnum:]._+-]+@[[:alnum:].-]+)(?:&gt.|[]>)\"\\s])*(?:wrote|schrieb|a écrit|escribió|escreveu|ha scritto)\\M|"
    "\\m(?:from|von|de|da)\\s*:[^\\n@]*?([[:alnum:]._+-]+@[[:alnum:].-]+)', 'gi') quoted"
)
_GMAIL_COMMENT_AUTHORS = f"regexp_matches(m.whole, '{_GMAIL_COMMENT_LINE}', 'gi') author"
_GMAIL_CARRIES_ANOTHERS_WORDS = (
    # Comments of two people on one page.
    f"((SELECT count(DISTINCT lower(btrim(COALESCE(author[1], author[2])))) FROM {_GMAIL_COMMENT_AUTHORS}) > 1 "
    f"OR EXISTS (SELECT 1 FROM {_GMAIL_QUOTED_SENDERS} "
    "     WHERE position(lower(COALESCE(quoted[1], quoted[2])) IN lower(t.from_address)) = 0 "
    "       AND COALESCE(quoted[1], quoted[2]) !~* 'no-?reply') "
    "OR m.whole ~* '\\|\\s*original message')"
)
# Zach's own words on the page are his part in the case: he may have opened it in a
# web form, and then no mail of his is stored. A case that a company's software opens in
# his name is addressed to nobody. Zendesk's page does not show the address, so there
# such a case counts as his.
_GMAIL_ZACH_WROTE_ON_THE_PAGE = (
    f"(EXISTS (SELECT 1 FROM {_GMAIL_COMMENT_AUTHORS} WHERE COALESCE(author[1], author[2]) ~* '^\\s*zach') "
    "OR m.whole ~* '\\mzach\\M(?!@)[^\\n@]*\\mwrote\\s*:' "
    f"OR (m.whole !~* '\\n\\s*to:[ \\t\\r]*\\n\\s*subject:' AND EXISTS (SELECT 1 FROM {_GMAIL_QUOTED_SENDERS}, "
    "      (SELECT t.account UNION ALL SELECT s.account FROM @gmail_sync_state s) mailbox "
    "    WHERE mailbox.account <> '' AND lower(COALESCE(quoted[1], quoted[2])) = lower(mailbox.account))))"
)
_GMAIL_DESK_ANSWERS_SOMETHING = (
    f"({_GMAIL_NAMES_ANOTHERS_MAIL} OR {_GMAIL_NAMES_MAIL_ZACH_SENT} OR {_GMAIL_CARRIES_ANOTHERS_WORDS} "
    f"OR {_GMAIL_ZACH_WROTE_ON_THE_PAGE} "
    # Zammad threads its answers by References alone.
    f"OR ({_gmail_own_header('x-mailer', 'zammad')} AND {_gmail_own_header('references', _GMAIL_NAMED_MAIL)}) "
    # Zendesk's own thread also holds what a rule of its sent after his mail.
    f"OR ((NOT {_GMAIL_FROM_ZENDESK} OR {_gmail_own_header('x-delivery-context', 'event-id')}) "
    f"    AND {_GMAIL_ZACH_WROTE_EARLIER_IN_THREAD}))"
)
# A template goes out from a team's mailbox too, under a subject of its own and in
# answer to his last mail. Without "Re:" the text has to quote mail with him.
_GMAIL_QUOTES_THE_MAILBOX = (
    "EXISTS (SELECT 1 FROM (SELECT t.account UNION ALL SELECT s.account FROM @gmail_sync_state s) mailbox "
    "        WHERE mailbox.account <> '' "
    "          AND position(lower(mailbox.account) IN lower(COALESCE(NULLIF(t.body_text, ''), t.body_markdown_clean))) > 0)"
)
# Senders that are machines by name, whatever else the mail says. "support@" and
# "marketing@" are not here: people answer from those.
_GMAIL_MACHINE_SENDER = (
    "(t.from_address ~* '(no-?reply|donotreply|do-not-reply|mailer|postmaster|bounce|newsletter|"
    "[._+-]bot@|\\[bot\\]|replies\\+|invoice|verif(y|ication)|"
    "(^|<)(bot|notifications?|digest|alerts?|receipts?|statements?|reports?|system|ci|build|deploy|coolify|"
    "metabase|dinobox)@)' "
    f"OR t.from_address ~* {_GMAIL_RELAY_SENDER_PATTERN} OR t.from_address ~* {_GMAIL_ESIGN_SENDER_PATTERN})"
)
# A shared inbox service copies a team's conversation to everyone who follows it:
# people's messages, staff answers, receipts and forwarded alerts alike. Zach reads
# few of them and answers there almost never, so a copy is noise unless it is for him:
# the conversation was assigned to him, or somebody names him in it.
_GMAIL_SHARED_INBOX_NOTICE = "(t.from_address ~* '(^|<)notifications@letsjelly\\.com>?$' AND t.subject ~ '^\\s*\\([^)]+\\)')"
_GMAIL_SHARED_INBOX_FOR_ZACH = (
    "(m.words ~* '^[^\\n]*\\m(assigned you\\M|@?mentioned you\\M)' "
    " OR (m.words ~* '\\mzach\\M(?!@)' AND m.words !~* '\\mhas joined the team\\M'))"
)
# The cheap half, on the row alone. The upgrade walk reads the rows that pass it.
_GMAIL_MAY_LEAVE_NOISE = (
    "(NOT 'SPAM' = ANY(t.label_ids) AND NOT 'TRASH' = ANY(t.label_ids) "
    f"AND ({_GMAIL_SHARED_INBOX_NOTICE} OR (NOT {_GMAIL_MACHINE_SENDER} AND NOT {_GMAIL_FROM_SELF})))"
)
_GMAIL_DIRECT_OR_COPIED = f"CASE WHEN {_GMAIL_ADDRESSED} THEN 'direct' ELSE 'cc' END"
_GMAIL_ANSWER_TIER = (
    f"(SELECT CASE WHEN m.tier <> 'noise' AND NOT {_GMAIL_SHARED_INBOX_NOTICE} "
    f"AND ({_GMAIL_WORDS_OF_A_ROBOT} OR {_GMAIL_CAME_AT_ONCE} "
    # Nothing but quoted mail: nobody can tell who sent it.
    "  OR m.words !~ '\\S') "
    f"THEN 'noise' ELSE m.tier END FROM (SELECT m.head, m.words, CASE WHEN {_GMAIL_SHARED_INBOX_NOTICE} "
    f"  THEN CASE WHEN {_GMAIL_SHARED_INBOX_FOR_ZACH} THEN 'cc' ELSE 'noise' END "
    f"WHEN NOT ({_GMAIL_REPLY_SUBJECT} OR {_GMAIL_NAMES_AN_EARLIER_MAIL}) OR {_GMAIL_SAYS_AUTOMATIC} THEN 'noise' "
    # A staff answer in somebody else's case still is people talking: cc.
    f"WHEN {_GMAIL_DESK_ANSWER} THEN "
    f"  CASE WHEN NOT {_GMAIL_DESK_ANSWERS_SOMETHING} THEN 'noise' "
    f"       WHEN ({_GMAIL_REPLY_SUBJECT} OR {_GMAIL_ZENDESK_COMMENT} OR {_GMAIL_QUOTES_THE_MAILBOX}) "
    f"         AND {_GMAIL_NAMES_MAIL_ZACH_SENT} THEN {_GMAIL_DIRECT_OR_COPIED} "
    f"       WHEN NOT {_GMAIL_REPLY_SUBJECT} THEN 'noise' "
    f"       WHEN {_GMAIL_I_POSTED_IN_THREAD} THEN {_GMAIL_DIRECT_OR_COPIED} "
    # The older Intercom mark is on its assistant's notices as well.
    f"       WHEN {_gmail_own_header('x-mailgun-tag', 'user-admin_reply')} THEN 'noise' "
    f"       WHEN {_GMAIL_ZACH_WROTE_ON_THE_PAGE} THEN {_GMAIL_DIRECT_OR_COPIED} ELSE 'cc' END "
    # No help desk: a mail program named itself, or the message quotes what it answers
    # and is no sending service's. The second is how Gmail, Outlook and a small mail
    # server hand on what a person typed. Programs send through them too, but do not quote.
    f"WHEN {_GMAIL_WRITTEN_IN_MAIL_PROGRAM} "
    f"  OR (({_GMAIL_TYPED_IN_MAIL_CLIENT} OR NOT {_GMAIL_SENDING_SERVICE}) "
    f"      AND ({_GMAIL_QUOTES_THE_MAILBOX} OR m.whole ~* '{_GMAIL_QUOTED_TEXT}')) THEN "
    f"  CASE WHEN CASE WHEN {_GMAIL_REPLY_SUBJECT} "
    f"         THEN {_GMAIL_NAMES_MAIL_ZACH_SENT} OR {_GMAIL_ZACH_WROTE_EARLIER_IN_THREAD} "
    f"         ELSE {_GMAIL_QUOTES_THE_MAILBOX} AND {_GMAIL_NAMES_MAIL_ZACH_SENT} END "
    f"       THEN {_GMAIL_DIRECT_OR_COPIED} ELSE 'noise' END "
    f"ELSE 'noise' END AS tier FROM ({_GMAIL_ANSWER_INPUTS}) m OFFSET 0) m)"
)

# The completed gmail_email signature deployed before a person's answer could leave
# noise. That step wraps the rules before it, unchanged, and acts only where they say
# noise, on a row that passes _GMAIL_MAY_LEAVE_NOISE and either has the subject of a
# reply, names an earlier mail or is a shared inbox notice (_GMAIL_ANSWER_TIER leaves
# noise nowhere else). So upgrading walks only stored noise that passes the same
# tests. That proof holds for this one step only: the next change to this adapter's
# SQL must redo it or empty this tuple
# (test_gmail_targeted_rewalk_is_pinned_to_the_change_it_was_proven_for).
_GMAIL_TARGETED_REWALK_FROM_SIGNATURES = (
    "9711cb965fe7d0625560cf6defdd4f4b65f578418e377957852d65904d3be196",
)
_GMAIL_TARGETED_REWALK_PAGE_SQL = f"""
    SELECT tl.occurred_at, tl.event_id
    FROM (
        -- Sorted first, so the page's tests stop at its last row.
        SELECT occurred_at, event_id
        FROM @timeline_events
        WHERE source = 'gmail'
          AND adapter = 'gmail_email'
          AND priority = 'noise'
          AND occurred_at <= %(cursor_ts)s
          AND (occurred_at, event_id) < (%(cursor_ts)s, %(cursor_id)s)
        ORDER BY occurred_at DESC, event_id DESC
        OFFSET 0
    ) tl
    CROSS JOIN LATERAL (
        SELECT 1 FROM @gmail_messages t
        WHERE t.account = split_part(tl.event_id, '|', 1)
          AND t.message_id = split_part(tl.event_id, '|', 2)
          AND {_GMAIL_MAY_LEAVE_NOISE}
          AND ({_GMAIL_SHARED_INBOX_NOTICE} OR {_GMAIL_REPLY_SUBJECT}
               OR {_gmail_header("in-reply-to", _GMAIL_NAMED_MAIL)})
    ) candidate
    ORDER BY tl.occurred_at DESC, tl.event_id DESC
    LIMIT %(limit)s
"""
_GMAIL_TARGETED_REWALK_JOIN = """INNER JOIN (
        SELECT split_part(eid, '|', 1) AS account,
               split_part(eid, '|', 2) AS message_id
        FROM unnest(%(event_ids)s::text[]) AS eid
    ) pdw_targeted ON pdw_targeted.account = t.account AND pdw_targeted.message_id = t.message_id"""

_GMAIL_EMAIL = _simple_adapter(
    name="gmail_email",
    source_table="gmail_messages",
    source="gmail",
    kind="email",
    from_sql="""@gmail_messages t
    LEFT JOIN LATERAL (
        SELECT
            string_agg(
                concat_ws(E'\n', NULLIF(a.filename, ''), NULLIF(e.text, '')),
                E'\n' ORDER BY a.part_id, e.updated_at DESC
            ) AS attachment_search_text,
            max(GREATEST(a.synced_at, COALESCE(e.updated_at, a.synced_at))) AS attachment_ingest_ts
        FROM @gmail_attachments a
        LEFT JOIN @file_attachment_enrichments e ON e.content_sha256 = a.content_sha256
        WHERE a.account = t.account AND a.message_id = t.message_id AND a.is_deleted = 0
    ) att ON TRUE""",
    changed_join_sql="""JOIN (
        SELECT account, message_id FROM @gmail_messages
        WHERE synced_at >= %(watermark_ts)s
        UNION
        SELECT a.account, a.message_id FROM @gmail_attachments a
        WHERE a.synced_at >= %(watermark_ts)s
        UNION
        SELECT a.account, a.message_id FROM @gmail_attachments a
        JOIN @file_attachment_enrichments e ON e.content_sha256 = a.content_sha256
        WHERE e.updated_at >= %(watermark_ts)s
    ) pdw_changed ON pdw_changed.account = t.account AND pdw_changed.message_id = t.message_id""",
    targeted_rewalk_from_signatures=_GMAIL_TARGETED_REWALK_FROM_SIGNATURES,
    targeted_rewalk_page_sql=_GMAIL_TARGETED_REWALK_PAGE_SQL,
    targeted_rewalk_join_sql=_GMAIL_TARGETED_REWALK_JOIN,
    targeted_rewalk_batch_size=100,
    targeted_rewalk_join_anchor="@gmail_messages t",
    event_id="concat_ws('|', t.account, t.message_id)",
    # Bare column, not a COALESCE chain: event_ts is the backfill's ORDER BY
    # and keyset key, and only a plain column keeps the scan on
    # gmail_messages_internal_date_idx instead of sorting 800k rows per batch.
    # The handful of rows with an epoch-sentinel internal_date land at 1970,
    # which reads as "date unknown" rather than inventing a sync-time date.
    event_ts="t.internal_date",
    ingest_ts="GREATEST(t.synced_at, COALESCE(att.attachment_ingest_ts, t.synced_at))",
    actor="t.from_address",
    title=_html_unescape("t.subject"),
    snippet=_snippet(_html_unescape("t.snippet")),
    context="t.account",
    source_pk="jsonb_build_object('account', t.account, 'message_id', t.message_id)",
    metadata=(
        "jsonb_build_object("
        "'thread_id', t.thread_id, "
        "'labels', to_jsonb(t.label_ids), "
        "'deleted', t.is_deleted <> 0)"
    ),
    search_text=_search_concat(
        "t.subject",
        "t.from_address",
        "array_to_string(t.to_addresses || t.cc_addresses || t.bcc_addresses, ' ')",
        "t.snippet",
        "t.body_text",
        "t.body_markdown_clean",
        "att.attachment_search_text",
    ),
    # Benchmark-tuned ordering (sampling/rubric.md, 2026-07). Broadly:
    # my own mail (minus mail-merge blasts) > relayed-human notifications at
    # the cc tier > threads I engage with > known humans addressed to me >
    # starred > bulk/automated > addressed to me > everything else at cc.
    # The base tier is computed once in a scalar subquery so that only a row
    # it calls `direct` pays for _GMAIL_DIRECT_DEMOTION's header reads.
    priority=(
        "(SELECT CASE WHEN gmail_settled.tier = 'noise' "
        f"AND {_GMAIL_MAY_LEAVE_NOISE} THEN {_GMAIL_ANSWER_TIER} ELSE gmail_settled.tier END FROM ("
        "SELECT CASE WHEN gmail_base.tier = 'direct' "
        f"THEN {_GMAIL_DIRECT_DEMOTION} ELSE gmail_base.tier END AS tier FROM (SELECT CASE "
        # Mail from any of my synced mailboxes is my own action, including the
        # copy that lands in a different account (cross-account forwards) —
        # unless it is one send of a mail-merge blast nobody had replied to.
        f"WHEN {_GMAIL_FROM_SELF} THEN "
        f"  CASE WHEN ({_GMAIL_MERGE_CLUSTER} OR {_GMAIL_SEQUENCE_CLUSTER}) AND NOT {_GMAIL_THREAD_INBOUND_BEFORE} THEN 'noise' ELSE 'self' END "
        "WHEN 'SPAM' = ANY(t.label_ids) OR 'TRASH' = ANY(t.label_ids) THEN 'noise' "
        # Settled before the thread and address rules, which read all three as
        # part of a conversation.
        f"WHEN {_GMAIL_SIGNING_COMMENT} THEN CASE WHEN {_GMAIL_ADDRESSED} THEN 'direct' ELSE 'cc' END "
        f"WHEN {_GMAIL_SIGNING_EXPIRATION} THEN "
        f"  CASE WHEN {_GMAIL_ADDRESSED} AND {_GMAIL_I_POSTED_IN_THREAD} THEN 'direct' ELSE 'cc' END "
        f"WHEN {_GMAIL_SIGNING_VIEWED} THEN 'noise' "
        # Marketplace member-address messages carry one person's words to him;
        # product offers/access requests remain cc rather than direct.
        "WHEN t.from_address ~* '@members\\.ebay\\.com>?$' THEN 'direct' "
        # Relay services carrying a human's activity: mention/author copies are
        # directed at me; bot-authored payloads (CI, deploy status) are noise;
        # the rest is skim-worthy cc.
        # Bot payloads are judged BEFORE the addressed-to-me copies: a review
        # bot commenting on Zach's own PR arrives as an author copy, and it is
        # still a machine talking.
        f"WHEN t.from_address ~* {_GMAIL_RELAY_SENDER_PATTERN} THEN "
        f"  CASE WHEN t.from_address ~* '\\[bot\\]' OR t.subject ~* {_GMAIL_CI_SUBJECT_PATTERN} "
        f"         OR t.snippet ~* {_GMAIL_RELAYED_BOT_BODY_PATTERN} "
        "         OR t.subject ~* '^(re: )?\\[[^\\]]+\\] bump ' THEN 'noise' "
        f"       WHEN {_GMAIL_RELAY_STATE_CHANGE} THEN "
        f"         CASE WHEN {_GMAIL_RELAY_REASON_ADDRESSED} THEN 'cc' ELSE 'noise' END "
        f"       WHEN {_GMAIL_RELAY_REASON_ADDRESSED} THEN 'direct' "
        f"       WHEN {_GMAIL_RELAY_REASON_AUTOMATED} THEN 'noise' "
        "       ELSE 'cc' END "
        f"WHEN t.subject ~* {_GMAIL_RSVP_SUBJECT_PATTERN} THEN 'cc' "
        f"WHEN t.subject ~* {_GMAIL_OTP_SUBJECT_PATTERN} THEN 'noise' "
        f"WHEN t.subject ~* {_GMAIL_AUTOMATED_BILL_SUBJECT_PATTERN} AND NOT {_GMAIL_I_POSTED_IN_THREAD} THEN 'noise' "
        f"WHEN {_GMAIL_AUTOMATED_FROM} AND t.subject ~* '^(re: )?new comment' THEN 'cc' "
        f"WHEN {_GMAIL_HUMAN_ACTION_RELAY} THEN 'cc' "
        f"WHEN 'CATEGORY_FORUMS' = ANY(t.label_ids) AND ({_GMAIL_AUTOMATED_FROM} OR {_GMAIL_FORUMS_NOISE}) THEN 'noise' "
        f"WHEN 'CATEGORY_FORUMS' = ANY(t.label_ids) AND t.from_address !~* {_GMAIL_BULK_SENDER_PATTERN} THEN 'cc' "
        f"WHEN t.from_address ~* {_GMAIL_SUPPORT_DESK_SENDER_PATTERN} AND NOT {_GMAIL_AUTOMATED_FROM} "
        f"  AND NOT {_GMAIL_I_POSTED_IN_THREAD} THEN "
        f"  CASE WHEN {_GMAIL_BULK_CATEGORY} AND NOT ({_GMAIL_KNOWN_CORRESPONDENT} AND {_GMAIL_ADDRESSED}) "
        "  THEN 'noise' ELSE 'cc' END "
        f"WHEN NOT {_GMAIL_AUTOMATED_FROM} AND {_GMAIL_MY_REPLY_AFTER} THEN 'direct' "
        f"WHEN NOT {_GMAIL_AUTOMATED_FROM} AND {_GMAIL_I_POSTED_IN_THREAD} THEN "
        f"  CASE WHEN {_GMAIL_ADDRESSED} THEN 'direct' ELSE 'cc' END "
        f"WHEN NOT {_GMAIL_AUTOMATED_FROM} AND {_GMAIL_KNOWN_CORRESPONDENT} AND {_GMAIL_ADDRESSED} THEN 'direct' "
        f"WHEN 'STARRED' = ANY(t.label_ids) AND NOT {_GMAIL_AUTOMATED_FROM} "
        f"  AND NOT {_GMAIL_BULK_CATEGORY} THEN 'direct' "
        f"WHEN {_GMAIL_BULK_CATEGORY} OR {_GMAIL_AUTOMATED_FROM} THEN {_GMAIL_BULK_FALLBACK} "
        f"WHEN {_GMAIL_ADDRESSED} THEN 'direct' "
        "ELSE 'cc' END AS tier OFFSET 0) gmail_base OFFSET 0) gmail_settled)"
    ),
    refresh_hours=72,
)

_SLACK_JOINS = """
    LEFT JOIN @slack_users u
        ON u.account = t.account AND u.team_id = t.team_id AND u.user_id = t.user_id
    LEFT JOIN @slack_conversations c
        ON c.account = t.account AND c.team_id = t.team_id AND c.conversation_id = t.conversation_id
    LEFT JOIN @slack_account_identities ident
        ON ident.account = t.account AND ident.team_id = t.team_id
"""


def _slack_incremental_candidate_join(
    relation: str, key_columns: tuple[str, ...]
) -> str:
    """Preselect one indexed Slack watermark page before normalization.

    A Slack timeline row needs user/conversation joins plus several bounded
    priority probes.  When four million sweep-restamped messages accumulated
    behind the watermark, Postgres evaluated those joins across the whole
    eligible range before honoring the outer LIMIT; one 5,000-row page then
    consumed most of a timeline tick.  This LIMIT is a plan barrier over the
    source table alone.  The outer query repeats the same keyset predicate, so
    it changes execution shape only, never row membership or normalization.
    """

    source_alias = "changed_source"
    qualified = tuple(f"{source_alias}.{column}" for column in key_columns)
    event_id = "concat_ws('|', " + ", ".join(qualified) + ")"
    selected = ", ".join(qualified)
    match = " AND ".join(
        f"changed.{column} = t.{column}" for column in key_columns
    )
    return f"""
    INNER JOIN (
        SELECT {selected}
        FROM {relation} {source_alias}
        WHERE {source_alias}.synced_at >= %(watermark_ts)s
          AND ({source_alias}.synced_at, {event_id})
              > (%(watermark_ts)s, %(watermark_id)s)
        ORDER BY {source_alias}.synced_at ASC, {event_id} ASC
        LIMIT %(limit)s
    ) changed ON {match}
    """


_SLACK_MESSAGE_INCREMENTAL_CANDIDATES = _slack_incremental_candidate_join(
    "@slack_messages", ("account", "team_id", "conversation_id", "message_ts")
)
_SLACK_FILE_INCREMENTAL_CANDIDATES = _slack_incremental_candidate_join(
    "@slack_files", ("account", "team_id", "file_id", "conversation_id", "message_ts")
)

# The root of this thread is one of Zach's own messages: a reply to him.
# A single primary-key probe per threaded row.
_SLACK_THREAD_ROOT_MINE = (
    "(t.thread_ts <> '' AND ident.user_id <> '' AND EXISTS ("
    "SELECT 1 FROM @slack_messages z "
    "WHERE z.account = t.account AND z.team_id = t.team_id "
    "  AND z.conversation_id = t.conversation_id AND z.message_ts = t.thread_ts "
    "  AND z.user_id = ident.user_id AND z.is_deleted = 0))"
)
# Slack's own narration of membership/topic changes; never a person writing.
_SLACK_SYSTEM_SUBTYPES = (
    "('channel_join', 'channel_leave', 'channel_archive', 'channel_name', "
    "'channel_purpose', 'channel_topic', 'group_join', 'group_leave')"
)
# The thread root is a broadcast, not a conversation: an announcement with
# <!channel>/<!here>, or a thread that has grown past twenty replies. Replies
# to Zach's announcement ("First", "sigh", a Q&A between two other people) are
# not aimed at him even though he wrote the root -- measured 2026-08-26, every
# reply in a 95-reply <!here> thread of his was 'direct'.
#
# Shape matters: written as EXISTS(... AND (reply_count > 20 OR text ~ ...))
# the planner hashed the whole predicate set instead of probing the root --
# a six-worker parallel seq scan over all 46M slack rows, materialized once
# per 5,000-row backfill page (29s and 48 GB of reads per page, measured on
# prod 2026-08-26). A scalar subquery keyed on the primary key cannot be
# hashed, so the OR is evaluated on the one root row it finds.
_SLACK_THREAD_ROOT_BROADCAST = (
    "(t.thread_ts <> '' AND COALESCE(("
    "SELECT z.reply_count > 20 OR z.text ~ '<!(channel|here|everyone)>' "
    "FROM @slack_messages z "
    "WHERE z.account = t.account AND z.team_id = t.team_id "
    "  AND z.conversation_id = t.conversation_id AND z.message_ts = t.thread_ts "
    "LIMIT 1), false))"
)
# A real Slack ping: the message carries his user id, so Slack itself notified
# him. Distinct from his NAME in the text, which in a public channel is far more
# often people talking about him ("zach said it is open") than to him.
_SLACK_ID_MENTION = "(ident.user_id <> '' AND t.text LIKE '%%<@' || ident.user_id || '>%%')"
_SLACK_NAME_TEXT_MENTION = "(t.text ~* '\\m(zach|zrl|latta|zachlatta)\\M')"
# Zach posted in this thread within the preceding 12 hours: the reply lands in
# a conversation he is actively part of. (Unbounded thread participation
# over-promoted: RSVP piles in announcement threads and day-old ship threads
# read as ambient, per the labeled benchmark.)
_SLACK_MY_THREAD_RECENT = (
    "(t.thread_ts <> '' AND ident.user_id <> '' AND EXISTS ("
    "SELECT 1 FROM @slack_messages z "
    "WHERE z.user_id = ident.user_id "
    "  AND z.message_datetime BETWEEN t.message_datetime - interval '12 hours' "
    "                             AND t.message_datetime "
    "  AND z.account = t.account AND z.team_id = t.team_id "
    "  AND z.conversation_id = t.conversation_id AND z.thread_ts = t.thread_ts "
    "  AND z.is_deleted = 0))"
)


def _slack_my_msgs_in_window(*, before: str, after: str, limit: int) -> str:
    """Count (capped) of Zach's own messages in this conversation around the
    row's time; rides slack_messages_user_time_idx so each probe is a short
    range scan of his messages only. Lazy inside CASE branches, so the
    firehose rows that resolve earlier never pay for it."""
    return (
        "(SELECT count(*) FROM ("
        " SELECT 1 FROM @slack_messages z"
        " WHERE z.user_id = ident.user_id"
        f"  AND z.message_datetime BETWEEN t.message_datetime - interval '{before}'"
        f"                             AND t.message_datetime + interval '{after}'"
        "  AND z.account = t.account AND z.team_id = t.team_id"
        "  AND z.conversation_id = t.conversation_id AND z.is_deleted = 0"
        # Slack narrating "<@me> has joined the channel" under his user id is
        # not him taking part: without this, being added to a channel promoted
        # its next six hours of chatter (sampled 2026-08-26).
        f"  AND z.subtype NOT IN {_SLACK_SYSTEM_SUBTYPES}"
        f" LIMIT {limit}) win) "
    )


_SLACK_W6H = _slack_my_msgs_in_window(before="6 hours", after="6 hours", limit=4)
_SLACK_P3D = _slack_my_msgs_in_window(before="3 days", after="0 hours", limit=3)
_SLACK_P24H = _slack_my_msgs_in_window(before="24 hours", after="0 hours", limit=1)

# Channel velocity: messages from anyone in the 24h before this row. The
# "is this channel a firehose" signal — slack_conversations.num_members flaps
# to 0 in production syncs, so size cannot be trusted; behavior can.
_SLACK_CONV_VELOCITY_24H = (
    "(SELECT count(*) FROM ("
    " SELECT 1 FROM @slack_messages v"
    " WHERE v.account = t.account AND v.team_id = t.team_id"
    "  AND v.conversation_id = t.conversation_id AND v.is_deleted = 0"
    "  AND v.message_datetime BETWEEN t.message_datetime - interval '24 hours'"
    "                             AND t.message_datetime"
    " LIMIT 151) vel) "
)

_SLACK_DISPLAY_NAME = (
    "COALESCE(NULLIF(u.display_name, ''), NULLIF(u.real_name, ''), "
    "NULLIF(u.name, ''), t.username)"
)
_SLACK_IS_BOT = (
    "(t.bot_id <> '' OR t.user_id LIKE 'USLACK%%' OR u.is_bot = 1 "
    " OR t.subtype LIKE 'bot%%' OR (t.user_id = '' AND t.username <> '') "
    f" OR {_SLACK_DISPLAY_NAME} ~* 'bot\\M')"
)
_SLACK_MPIM_ROSTER = (
    "GREATEST(c.num_members, (SELECT count(*) FROM @slack_conversation_members m "
    "WHERE m.account = t.account AND m.team_id = t.team_id "
    "  AND m.conversation_id = t.conversation_id AND m.is_deleted = 0))"
)
_SLACK_ATTACHMENT_ONLY_MESSAGE = (
    "(t.text = '' AND t.raw_json LIKE '%%\"files\":[%%' AND t.raw_json NOT LIKE '%%\"files\":[]%%')"
)
_SLACK_INACCESSIBLE_FILE_STUB = (
    "(COALESCE(NULLIF(t.title, ''), NULLIF(t.name, '')) IS NULL "
    " AND COALESCE(t.size, 0) = 0 "
    " AND (t.raw_json LIKE '%%\"file_access\":\"not_visible\"%%' "
    "      OR t.raw_json LIKE '%%\"file_access\":\"file_not_found\"%%' "
    "      OR t.filetype = 'quip'))"
)
_SLACK_MESSAGE_TS_AS_TIMESTAMPTZ = (
    "(CASE WHEN t.message_ts ~ '^[0-9]+(\\.[0-9]+)?$' "
    "THEN to_timestamp(t.message_ts::numeric) ELSE NULL END)"
)
_SLACK_DM_CONTEXT = (
    "(SELECT 'DM with ' || COALESCE(NULLIF(peer.display_name, ''), NULLIF(peer.real_name, ''), "
    "                               NULLIF(peer.name, ''), NULLIF(peer.email, ''), dm_peer.user_id) "
    " FROM ("
    "   SELECT m.user_id, 0 AS source_order "
    "   FROM @slack_conversation_members m "
    "   WHERE m.account = t.account AND m.team_id = t.team_id "
    "     AND m.conversation_id = t.conversation_id AND m.is_deleted = 0 "
    "     AND (ident.user_id = '' OR m.user_id <> ident.user_id) "
    "   UNION ALL "
    "   SELECT c.name AS user_id, 1 AS source_order WHERE c.name <> ''"
    " ) dm_peer "
    " LEFT JOIN @slack_users peer "
    "   ON peer.account = t.account AND peer.team_id = t.team_id AND peer.user_id = dm_peer.user_id "
    " WHERE dm_peer.user_id <> '' "
    " ORDER BY dm_peer.source_order, dm_peer.user_id LIMIT 1)"
)

# Tier semantics (re-audited 2026-08-26 against the definitions in AGENTS.md):
# direct = a real person addressing HIM -- a DM, a real <@id> ping, a reply in
# a thread of his that is a conversation rather than an announcement, a group
# DM or channel exchange he is actively in, or his name used where addressing
# him by name is plausible (private rooms, group DMs, or while he is engaged).
# cc = real people he is peripheral to: private team channels he sits in,
# group DMs he is not engaged in, replies piling under his broadcasts, and
# people talking ABOUT him in public. noise also includes untargeted public
# community chatter, regardless of membership: the public firehose is not an
# attention queue. background = attachment shells and machinery.
# Two standing reversals from the 2026-07 sampling still
# hold: "channels I post in a lot" must NOT promote (lounge-chatter flood), and
# one drive-by message must not promote a busy channel's +/-6h -- participation
# means at least two of his messages in the window. System subtypes are judged
# before 'self': "<@me> has joined the channel" is Slack narrating, not him.

# A big group chat's tier belongs to the group's WEEK, not to the hour of the
# message. Judged by the hour, messages near one post of Zach's would get a
# different tier from the rest of the same
# conversation among the same people. He is a participant in a group that week when at
# least two of the messages within +/-7 days are his AND at least one in ten
# is, a share that separates taking part from only
# being a member. Both probes are bounded LIMIT scans over the chat's
# (account, chat_id, time) index.
_GROUP_WEEK_MINE_MIN = 2
_GROUP_WEEK_SHARE_DENOMINATOR = 10


def _group_week_engaged(mine_count_sql: str, all_count_sql: str) -> str:
    return (
        f"({mine_count_sql} >= {_GROUP_WEEK_MINE_MIN} "
        f"AND {mine_count_sql} * {_GROUP_WEEK_SHARE_DENOMINATOR} >= {all_count_sql})"
    )


_APPLE_GROUP_WEEK_MINE = (
    "(SELECT count(*) FROM ("
    "  SELECT 1 FROM @apple_message_chat_messages zc "
    "  JOIN @apple_messages z ON z.account = zc.account AND z.message_id = zc.message_id "
    "  WHERE zc.account = t.account AND zc.chat_id = cm.chat_id "
    "    AND zc.message_date BETWEEN t.message_at - interval '7 days' "
    "                            AND t.message_at + interval '7 days' "
    "    AND z.is_from_me = 1 LIMIT 500) w)"
)
_APPLE_GROUP_WEEK_ALL = (
    "(SELECT count(*) FROM ("
    "  SELECT 1 FROM @apple_message_chat_messages zc "
    "  WHERE zc.account = t.account AND zc.chat_id = cm.chat_id "
    "    AND zc.message_date BETWEEN t.message_at - interval '7 days' "
    "                            AND t.message_at + interval '7 days' "
    "  LIMIT 5000) w)"
)
_WHATSAPP_GROUP_WEEK_MINE = (
    "(SELECT count(*) FROM ("
    "  SELECT 1 FROM @whatsapp_messages z "
    "  WHERE z.account = t.account AND z.chat_id = t.chat_id AND z.is_from_me = 1 "
    "    AND z.message_at BETWEEN t.message_at - interval '7 days' "
    "                         AND t.message_at + interval '7 days' "
    "  LIMIT 500) w)"
)
_WHATSAPP_GROUP_WEEK_ALL = (
    "(SELECT count(*) FROM ("
    "  SELECT 1 FROM @whatsapp_messages z "
    "  WHERE z.account = t.account AND z.chat_id = t.chat_id "
    "    AND z.message_at BETWEEN t.message_at - interval '7 days' "
    "                         AND t.message_at + interval '7 days' "
    "  LIMIT 5000) w)"
)

_SLACK_MESSAGE_PRIORITY = (
    "CASE "
    f"WHEN {_SLACK_ATTACHMENT_ONLY_MESSAGE} THEN {TIMELINE_PRIORITY_BACKGROUND} "
    f"WHEN t.subtype IN {_SLACK_SYSTEM_SUBTYPES} THEN 'noise' "
    "WHEN t.user_id <> '' AND t.user_id = ident.user_id THEN 'self' "
    f"WHEN {_SLACK_IS_BOT} THEN "
    "  CASE WHEN c.is_im = 1 AND t.text ~* '(commented on|shared an item|replied to|"
    "mentioned you|upgrade request|invited you|assigned you)' THEN 'cc' ELSE 'noise' END "
    "WHEN c.is_im = 1 THEN 'direct' "
    f"WHEN {_SLACK_ID_MENTION} THEN 'direct' "
    f"WHEN {_SLACK_NAME_TEXT_MENTION} AND (c.is_mpim = 1 OR c.is_private = 1 "
    f"  OR {_SLACK_W6H} >= 1 OR {_SLACK_THREAD_ROOT_MINE} OR {_SLACK_MY_THREAD_RECENT}) "
    "  THEN 'direct' "
    f"WHEN {_SLACK_THREAD_ROOT_MINE} OR {_SLACK_MY_THREAD_RECENT} THEN "
    f"  CASE WHEN {_SLACK_THREAD_ROOT_BROADCAST} THEN 'cc' ELSE 'direct' END "
    f"WHEN {_SLACK_NAME_TEXT_MENTION} THEN 'cc' "
    f"WHEN c.is_mpim = 1 THEN "
    f"  CASE WHEN {_SLACK_W6H} >= 1 OR {_SLACK_MPIM_ROSTER} BETWEEN 1 AND 5 "
    f"        OR {_SLACK_P3D} >= 3 THEN 'direct' ELSE 'cc' END "
    "WHEN c.is_member = 1 THEN "
    f"  CASE WHEN {_SLACK_W6H} >= 2 AND ({_SLACK_CONV_VELOCITY_24H} <= 150 "
    f"         OR ({_SLACK_W6H} >= 3 AND {_SLACK_P3D} >= 2)) THEN 'direct' "
    f"       WHEN c.is_private = 1 AND {_SLACK_MPIM_ROSTER} <= 20 "
    f"         AND {_SLACK_P24H} >= 1 THEN 'direct' "
    "       WHEN c.is_private = 1 THEN 'cc' "
    f"       WHEN {_SLACK_W6H} >= 1 THEN 'cc' "
    "       ELSE 'noise' END "
    "ELSE 'noise' END"
)

_SLACK_FILE_PRIORITY = (
    "CASE "
    f"WHEN {_SLACK_INACCESSIBLE_FILE_STUB} THEN {TIMELINE_PRIORITY_BACKGROUND} "
    "WHEN t.user_id <> '' AND t.user_id = ident.user_id THEN 'self' "
    # Slackbot (USLACKBOT, is_bot = 0 in users.list) posts the Zoom/huddle
    # join notices as files: 6,052 of the last 30 days' uploads, every one a
    # machine talking, and until 2026-08-27 every one was cc.
    "WHEN t.user_id LIKE 'USLACK%%' OR u.is_bot = 1 THEN 'noise' "
    "WHEN c.is_im = 1 THEN 'direct' "
    f"WHEN c.is_mpim = 1 THEN "
    "  CASE WHEN (SELECT count(*) FROM (SELECT 1 FROM @slack_messages z "
    "       WHERE z.user_id = ident.user_id "
    "         AND z.message_datetime BETWEEN t.created_at - interval '6 hours' "
    "                                    AND t.created_at + interval '6 hours' "
    "         AND z.account = t.account AND z.team_id = t.team_id "
    "         AND z.conversation_id = t.conversation_id AND z.is_deleted = 0 "
    f"       LIMIT 1) fw) >= 1 OR {_SLACK_MPIM_ROSTER} BETWEEN 1 AND 5 THEN 'direct' ELSE 'cc' END "
    "WHEN c.is_member = 1 THEN "
    "  CASE WHEN (SELECT count(*) FROM (SELECT 1 FROM @slack_messages z "
    "       WHERE z.user_id = ident.user_id "
    "         AND z.message_datetime BETWEEN t.created_at - interval '6 hours' "
    "                                    AND t.created_at + interval '6 hours' "
    "         AND z.account = t.account AND z.team_id = t.team_id "
    "         AND z.conversation_id = t.conversation_id AND z.is_deleted = 0 "
    "       LIMIT 2) fw) >= 2 THEN 'direct' "
    "       WHEN c.is_private = 1 THEN 'cc' ELSE 'noise' END "
    "ELSE 'noise' END"
)
# IM/MPIM checks come first: slack stores a user-id-ish "name" on DM
# conversations, which otherwise renders as a channel called #U0xxxx.
_SLACK_CONTEXT = (
    f"CASE WHEN c.is_im = 1 THEN COALESCE({_SLACK_DM_CONTEXT}, 'DM') "
    "WHEN c.is_mpim = 1 THEN 'group DM' "
    "WHEN NULLIF(c.name, '') IS NOT NULL THEN '#' || c.name "
    "ELSE t.conversation_id END"
)

_SLACK_MESSAGE = _simple_adapter(
    name="slack_message",
    source_table="slack_messages",
    source="slack",
    kind="message",
    from_sql="@slack_messages t" + _SLACK_JOINS,
    event_id="concat_ws('|', t.account, t.team_id, t.conversation_id, t.message_ts)",
    # Bare column so the 30M+-row backfill pages via slack_messages_time_idx;
    # an expression here forces a full sort per batch (see gmail_email).
    event_ts="t.message_datetime",
    ingest_ts="t.synced_at",
    actor=(
        "COALESCE(NULLIF(u.display_name, ''), NULLIF(u.real_name, ''), NULLIF(u.name, ''), "
        "NULLIF(t.username, ''), NULLIF(t.user_id, ''), NULLIF(t.bot_id, ''), '')"
    ),
    snippet=_snippet("t.text"),
    context=_SLACK_CONTEXT,
    source_pk=(
        "jsonb_build_object('account', t.account, 'team_id', t.team_id, "
        "'conversation_id', t.conversation_id, 'message_ts', t.message_ts)"
    ),
    metadata=(
        "jsonb_build_object("
        "'thread_ts', t.thread_ts, "
        "'subtype', t.subtype, "
        "'reply_count', t.reply_count, "
        "'bot', t.bot_id <> '', "
        "'edited', t.edited_ts <> '', "
        "'deleted', t.is_deleted <> 0)"
    ),
    search_text=_search_concat(_SLACK_DISPLAY_NAME, _SLACK_CONTEXT, "t.text"),
    priority=_SLACK_MESSAGE_PRIORITY,
    batch_size=5000,
    # 12h covers the +/-6h engagement window with margin while keeping the
    # per-tick re-walk (~9k rows with window probes) inside the work budget.
    refresh_hours=12,
    # This is only a high-water probe. Reusing the normalization joins here
    # turned a btree-served max into a parallel scan of the 49 GB message heap
    # every five minutes.
    max_ingest_sql="SELECT max(synced_at) FROM @slack_messages",
    changed_join_sql=_SLACK_MESSAGE_INCREMENTAL_CANDIDATES,
    changed_join_anchor="@slack_messages t",
    # The candidate subquery is a semantically identical plan barrier. Keep
    # the deployed signature so installing it cannot reset Slack's 47M-row
    # backfill.
    signature_changed_join_sql="",
)

_SLACK_FILE = _simple_adapter(
    name="slack_file",
    source_table="slack_files",
    source="slack",
    kind="file_share",
    from_sql="@slack_files t" + _SLACK_JOINS,
    event_id="concat_ws('|', t.account, t.team_id, t.file_id, t.conversation_id, t.message_ts)",
    event_ts=_real_ts("t.created_at", _SLACK_MESSAGE_TS_AS_TIMESTAMPTZ, "t.synced_at"),
    ingest_ts="t.synced_at",
    actor=(
        "COALESCE(NULLIF(u.display_name, ''), NULLIF(u.real_name, ''), NULLIF(u.name, ''), "
        "NULLIF(t.user_id, ''), '')"
    ),
    title="COALESCE(NULLIF(t.title, ''), t.name)",
    context=_SLACK_CONTEXT,
    source_pk=(
        "jsonb_build_object('account', t.account, 'team_id', t.team_id, 'file_id', t.file_id, "
        "'conversation_id', t.conversation_id, 'message_ts', t.message_ts)"
    ),
    metadata=(
        "jsonb_build_object("
        "'mimetype', t.mimetype, "
        "'filetype', t.filetype, "
        "'size', t.size, "
        "'deleted', t.is_deleted <> 0)"
    ),
    search_text=_search_concat(
        "t.name",
        "t.title",
        "t.mimetype",
        "COALESCE(NULLIF(u.display_name, ''), NULLIF(u.real_name, ''), NULLIF(u.name, ''), NULLIF(t.user_id, ''), '')",
        _SLACK_CONTEXT,
    ),
    priority=_SLACK_FILE_PRIORITY,
    max_ingest_sql="SELECT max(synced_at) FROM @slack_files",
    changed_join_sql=_SLACK_FILE_INCREMENTAL_CANDIDATES,
    changed_join_anchor="@slack_files t",
    signature_changed_join_sql="",
    refresh_hours=48,
)

# North American toll-free area codes: a text or call from one is an automated
# service. apple_message, android_message and android_notification all read it.
_TOLL_FREE_AREA_CODES = "(800|833|844|855|866|877|888)"

# Services that text from an ordinary long number, which neither the short-code
# nor the toll-free rule can see, matched on the name the sender is saved
# under. HCB's card bot (receipt reminders, charge alerts, card locks) is the
# one measured: its texts reached `direct` in apple_message,
# android_message and android_notification, and a person may answer it
# with receipt photos, so apple_message's never-replied broadcast rule cannot
# catch it either. "Alex from HCB" is a person and stays one.
_SERVICE_SENDER_NAME = "'^HCB( |$)'"

_APPLE_MESSAGE = _simple_adapter(
    name="apple_message",
    source_table="apple_messages",
    source="apple_messages",
    kind="message",
    # cm/roster are LATERAL probes, not whole-table GROUP BY subqueries: the
    # grouped form materialized every chat's aggregate on every incremental
    # tick regardless of how few messages changed. The probes ride
    # apple_message_chat_messages_message_idx and the chat_handles PK.
    from_sql="""@clean_apple_messages t
    LEFT JOIN @apple_message_handles h ON h.account = t.account AND h.handle_id = t.handle_id
    LEFT JOIN LATERAL (
        SELECT min(chat_id) AS chat_id
        FROM @apple_message_chat_messages
        WHERE account = t.account AND message_id = t.message_id
    ) cm ON TRUE
    LEFT JOIN @apple_message_chats c ON c.account = t.account AND c.chat_id = cm.chat_id
    LEFT JOIN LATERAL (
        -- Distinct people, not handle rows: device re-syncs leave duplicate
        -- handle records for the same address in chat rosters.
        SELECT count(DISTINCT COALESCE(NULLIF(rh.address, ''), ch.handle_id)) AS n
        FROM @apple_message_chat_handles ch
        LEFT JOIN @apple_message_handles rh
            ON rh.account = ch.account AND rh.handle_id = ch.handle_id
        WHERE ch.account = t.account AND ch.chat_id = cm.chat_id
    ) roster ON TRUE
    LEFT JOIN LATERAL (
        SELECT
            string_agg(
                concat_ws(E'\n', COALESCE(NULLIF(a.filename, ''), NULLIF(a.transfer_name, '')), NULLIF(e.text, '')),
                E'\n' ORDER BY a.attachment_id, e.updated_at DESC
            ) AS attachment_search_text,
            max(GREATEST(a.ingested_at, COALESCE(e.updated_at, a.ingested_at))) AS attachment_ingest_ts
        FROM @apple_message_attachments a
        LEFT JOIN @file_attachment_enrichments e ON e.content_sha256 = a.content_sha256
        WHERE a.account = t.account AND a.message_id = t.message_id
    ) att ON TRUE
    LEFT JOIN LATERAL (
        SELECT count(*) AS attachment_count,
               string_agg(label, ', ' ORDER BY label) AS attachment_labels
        FROM (
            SELECT DISTINCT COALESCE(
                NULLIF(a.transfer_name, ''), NULLIF(regexp_replace(a.filename, '^.*/', ''), ''),
                NULLIF(a.mime_type, ''), NULLIF(a.content_type, ''), 'attachment'
            ) AS label
            FROM @apple_message_attachments a
            WHERE a.account = t.account AND a.message_id = t.message_id AND a.is_missing = 0
        ) labels
    ) att_labels ON TRUE
    CROSS JOIN (
        SELECT GREATEST(
            COALESCE(
                (SELECT max(synced_at) FROM @contact_cards),
                TIMESTAMPTZ '1970-01-01'
            ),
            COALESCE(
                (SELECT max(synced_at) FROM @apple_contact_cards),
                TIMESTAMPTZ '1970-01-01'
            )
        ) AS latest_synced_at
    ) contact_sync""",
    changed_join_sql="""JOIN (
        SELECT account, message_id FROM @apple_messages
        WHERE ingested_at >= %(watermark_ts)s
        UNION
        SELECT a.account, a.message_id FROM @apple_message_attachments a
        WHERE a.ingested_at >= %(watermark_ts)s
        UNION
        SELECT a.account, a.message_id FROM @apple_message_attachments a
        JOIN @file_attachment_enrichments e ON e.content_sha256 = a.content_sha256
        WHERE e.updated_at >= %(watermark_ts)s
        UNION
        (
        -- Contact edits can add, remove, or replace an address, so the old
        -- affected point is not necessarily present after the upsert. Re-emit
        -- all incoming messages when either contact source changes because
        -- contact batches are sparse and this is the only deletion-safe
        -- invalidation. Page this branch before the expensive message joins:
        -- without the inner keyset LIMIT, every 2,000-row page normalized all
        -- ~100,000 incoming messages before the outer LIMIT.
        SELECT m.account, m.message_id
        FROM @apple_messages m
        CROSS JOIN (
            SELECT GREATEST(
                COALESCE(
                    (SELECT max(synced_at) FROM @contact_cards),
                    TIMESTAMPTZ '1970-01-01'
                ),
                COALESCE(
                    (SELECT max(synced_at) FROM @apple_contact_cards),
                    TIMESTAMPTZ '1970-01-01'
                )
            ) AS latest_synced_at
        ) identity_sync
        WHERE m.is_from_me = 0
          AND (
              identity_sync.latest_synced_at,
              concat_ws('|', m.account, m.message_id)
          ) > (%(watermark_ts)s, %(watermark_id)s)
        ORDER BY identity_sync.latest_synced_at, concat_ws('|', m.account, m.message_id)
        LIMIT %(limit)s
        )
    ) pdw_changed ON pdw_changed.account = t.account AND pdw_changed.message_id = t.message_id""",
    changed_join_anchor="clean_apple_messages t",
    event_id="concat_ws('|', t.account, t.message_id)",
    event_ts=_real_ts("t.message_at", "t.ingested_at"),
    ingest_ts=(
        "GREATEST("
        "t.ingested_at, "
        "COALESCE(att.attachment_ingest_ts, t.ingested_at), "
        "CASE WHEN t.is_from_me = 0 THEN contact_sync.latest_synced_at ELSE t.ingested_at END"
        ")"
    ),
    actor=(
        "COALESCE(NULLIF(t.sender_name, ''), "
        "CASE WHEN t.is_from_me = 1 THEN 'me' "
        "ELSE COALESCE(NULLIF(h.address, ''), NULLIF(t.handle_id, ''), '') END)"
    ),
    title="t.subject",
    snippet=_snippet(
        "CASE "
        "WHEN NULLIF(regexp_replace(t.body_text, '^' || chr(65532) || '+', ''), '') IS NOT NULL "
        "  THEN regexp_replace(t.body_text, '^' || chr(65532) || '+', '') "
        "WHEN COALESCE(att_labels.attachment_count, 0) = 1 "
        "  THEN '[attachment: ' || COALESCE(att_labels.attachment_labels, 'attachment') || ']' "
        "WHEN COALESCE(att_labels.attachment_count, 0) > 1 "
        "  THEN '[' || att_labels.attachment_count::text || ' attachments: ' || left(att_labels.attachment_labels, 120) || ']' "
        "WHEN t.cache_has_attachments <> 0 THEN '[attachment]' "
        "ELSE '' END"
    ),
    context=(
        "COALESCE(NULLIF(c.display_name, ''), NULLIF(c.chat_identifier, ''), "
        "NULLIF(t.sender_name, ''), NULLIF(h.address, ''), t.service)"
    ),
    source_pk="jsonb_build_object('account', t.account, 'message_id', t.message_id)",
    metadata=(
        "jsonb_build_object("
        "'service', t.service, "
        "'chat_id', COALESCE(cm.chat_id, ''), "
        "'from_me', t.is_from_me <> 0, "
        "'has_attachments', t.cache_has_attachments <> 0, "
        "'tapback', t.associated_message_type <> 0, "
        "'audio', t.is_audio_message <> 0, "
        "'deleted', t.is_deleted <> 0)"
    ),
    search_text=_search_concat(
        "t.subject",
        "t.body_text",
        "COALESCE(NULLIF(c.display_name, ''), NULLIF(c.chat_identifier, ''), NULLIF(t.sender_name, ''), NULLIF(h.address, ''), t.service)",
        "COALESCE(NULLIF(t.sender_name, ''), CASE WHEN t.is_from_me = 1 THEN 'me' ELSE COALESCE(NULLIF(h.address, ''), NULLIF(t.handle_id, ''), '') END)",
        "att.attachment_search_text",
    ),
    # chat.db style: 45 = 1:1 conversation, 43 = group. The roster counts
    # distinct participant addresses excluding Zach's own handle. People
    # accumulate 2-3 numbers/emails over the years, so <= 9 addresses is what
    # actually covers a small group (a few people with several addresses each).
    # A sender that is neither a phone number nor an email address is a
    # business/RCS token (airlines, delivery bots); 3-6 digit senders and
    # shortcode-named group chats are SMS blasts; +1 toll-free numbers are
    # automated services; a 1:1 chat Zach has never once replied to is a
    # one-way broadcast, not a conversation; a big group is direct for the
    # week he takes part in it (see _group_week_engaged), never per hour.
    # A chat whose other party is the account's own address is not
    # correspondence: agents test message delivery there (labeled 2026-12-02),
    # and both of its sides read as Zach.
    priority=(
        "CASE "
        "WHEN h.address <> '' AND lower(h.address) = lower(t.account) THEN 'background' "
        "WHEN t.is_from_me = 1 THEN 'self' "
        "WHEN t.is_system_message = 1 OR t.is_service_message = 1 OR t.is_spam = 1 THEN 'noise' "
        "WHEN h.address ~ '^[0-9]{3,6}$' "
        "  OR (h.address <> '' AND h.address NOT LIKE '+%%' AND h.address NOT LIKE '%%@%%') THEN 'noise' "
        "WHEN c.display_name ~ '^[0-9]{3,6}$' OR c.chat_identifier ~ '^[0-9]{3,6}$' THEN 'noise' "
        f"WHEN h.address ~ '^\\+1{_TOLL_FREE_AREA_CODES}' THEN 'noise' "
        f"WHEN t.sender_name ~ {_SERVICE_SENDER_NAME} THEN 'noise' "
        "WHEN c.style = 45 OR COALESCE(roster.n, 0) <= 1 THEN "
        # A conversation needs his participation: two replies ever, or one
        # reply that is not drowned by a 20+ message broadcast stream.
        "  CASE WHEN (SELECT count(*) FROM ("
        "         SELECT 1 FROM @apple_message_chat_messages zc "
        "         JOIN @apple_messages z ON z.account = zc.account AND z.message_id = zc.message_id "
        "         WHERE zc.account = t.account AND zc.chat_id = cm.chat_id "
        "           AND z.is_from_me = 1 LIMIT 2) ow) >= 2 THEN 'direct' "
        "       WHEN (SELECT count(*) FROM ("
        "         SELECT 1 FROM @apple_message_chat_messages zc "
        "         JOIN @apple_messages z ON z.account = zc.account AND z.message_id = zc.message_id "
        "         WHERE zc.account = t.account AND zc.chat_id = cm.chat_id "
        "           AND z.is_from_me = 1 LIMIT 2) ow) = 1 "
        "        AND (SELECT count(*) FROM ("
        "         SELECT 1 FROM @apple_message_chat_messages zc "
        "         JOIN @apple_messages z ON z.account = zc.account AND z.message_id = zc.message_id "
        "         WHERE zc.account = t.account AND zc.chat_id = cm.chat_id "
        "           AND z.is_from_me = 0 LIMIT 20) iw) < 20 THEN 'direct' "
        "       ELSE 'noise' END "
        "WHEN COALESCE(roster.n, 0) <= 9 THEN 'direct' "
        f"WHEN {_group_week_engaged(_APPLE_GROUP_WEEK_MINE, _APPLE_GROUP_WEEK_ALL)} THEN 'direct' "
        "ELSE 'cc' END"
    ),
    max_incremental_batches_per_run=1,
    refresh_hours=168,
)

_WHATSAPP_MESSAGE_SNIPPET = (
    "CASE WHEN NULLIF(t.body_text, '') IS NOT NULL THEN t.body_text "
    "WHEN COALESCE(NULLIF(t.media_type, ''), NULLIF(t.message_kind, '')) IS NOT NULL "
    "  THEN '[' || COALESCE(NULLIF(t.media_type, ''), NULLIF(t.message_kind, '')) || ' message]' "
    "ELSE '' END"
)

_WHATSAPP_MESSAGE = _simple_adapter(
    name="whatsapp_message",
    source_table="whatsapp_messages",
    source="whatsapp",
    kind="message",
    from_sql="""@whatsapp_messages t
    LEFT JOIN @whatsapp_chats c ON c.account = t.account AND c.chat_id = t.chat_id
    LEFT JOIN LATERAL (
        SELECT p.phone_jid
        FROM @whatsapp_chat_participants p
        WHERE p.account = t.account
          AND p.phone_jid <> ''
          AND (p.participant_jid = t.sender_jid OR p.lid_jid = t.sender_jid)
        ORDER BY p.ingested_at DESC, p.chat_id
        LIMIT 1
    ) sender_alias ON TRUE
    LEFT JOIN @whatsapp_contacts ct
      ON ct.account = t.account
     AND ct.jid = COALESCE(NULLIF(sender_alias.phone_jid, ''), t.sender_jid)
    LEFT JOIN @whatsapp_contacts chat_ct ON chat_ct.account = t.account AND chat_ct.jid = t.chat_id
    LEFT JOIN LATERAL (
        -- NULLIF keeps the no-roster case NULL (the priority CASE reads an
        -- unknown roster as "not a known-small group", not as size zero).
        SELECT NULLIF(count(*), 0) AS n
        FROM @whatsapp_chat_participants p
        WHERE p.account = t.account AND p.chat_id = t.chat_id
    ) roster ON TRUE
    LEFT JOIN LATERAL (
        SELECT
            string_agg(
                concat_ws(E'\n', NULLIF(m.filename, ''), NULLIF(e.text, '')),
                E'\n' ORDER BY m.media_type, e.updated_at DESC
            ) AS media_search_text,
            max(GREATEST(m.ingested_at, COALESCE(e.updated_at, m.ingested_at))) AS media_ingest_ts
        FROM @whatsapp_media_items m
        LEFT JOIN @file_attachment_enrichments e ON e.content_sha256 = m.content_sha256
        WHERE m.account = t.account AND m.chat_id = t.chat_id AND m.message_id = t.message_id
    ) media ON TRUE""",
    changed_join_sql="""JOIN (
        SELECT account, chat_id, message_id FROM @whatsapp_messages
        WHERE ingested_at >= %(watermark_ts)s
        UNION
        SELECT m.account, m.chat_id, m.message_id FROM @whatsapp_media_items m
        WHERE m.ingested_at >= %(watermark_ts)s
        UNION
        SELECT m.account, m.chat_id, m.message_id FROM @whatsapp_media_items m
        JOIN @file_attachment_enrichments e ON e.content_sha256 = m.content_sha256
        WHERE e.updated_at >= %(watermark_ts)s
    ) pdw_changed ON pdw_changed.account = t.account
        AND pdw_changed.chat_id = t.chat_id AND pdw_changed.message_id = t.message_id""",
    event_id="concat_ws('|', t.account, t.chat_id, t.message_id)",
    event_ts=_real_ts("t.message_at", "t.ingested_at"),
    ingest_ts="GREATEST(t.ingested_at, COALESCE(media.media_ingest_ts, t.ingested_at))",
    actor=(
        "CASE WHEN t.is_from_me = 1 THEN 'me' "
        "ELSE COALESCE(NULLIF(ct.full_name, ''), NULLIF(ct.push_name, ''), "
        "NULLIF(t.push_name, ''), NULLIF(t.sender_jid, ''), '') END"
    ),
    snippet=_snippet(_WHATSAPP_MESSAGE_SNIPPET),
    context=(
        "COALESCE(NULLIF(c.name, ''), NULLIF(chat_ct.full_name, ''), "
        "NULLIF(chat_ct.push_name, ''), NULLIF(chat_ct.business_name, ''), t.chat_id)"
    ),
    source_pk=(
        "jsonb_build_object('account', t.account, 'chat_id', t.chat_id, 'message_id', t.message_id)"
    ),
    metadata=(
        "jsonb_build_object("
        "'message_kind', t.message_kind, "
        "'media_type', t.media_type, "
        "'from_me', t.is_from_me <> 0, "
        f"'edited', t.edited_at > {_EPOCH_GUARD}, "
        "'deleted', t.is_deleted <> 0)"
    ),
    search_text=_search_concat(
        "t.body_text",
        "COALESCE(NULLIF(c.name, ''), t.chat_id)",
        "CASE WHEN t.is_from_me = 1 THEN 'me' ELSE COALESCE(NULLIF(ct.full_name, ''), NULLIF(ct.push_name, ''), NULLIF(t.push_name, ''), NULLIF(t.sender_jid, ''), '') END",
        "media.media_search_text",
    ),
    # Group roster counts include me, so <= 5 is a group of at most five.
    # Business accounts (incl. Zach's own WhatsApp-bridged agent) are
    # automated; contentless rows with a group-jid "sender" are E2E/system
    # stubs; big groups are attention for the week Zach takes part in them
    # (see _group_week_engaged), never per hour.
    priority=(
        "CASE "
        "WHEN t.is_from_me = 1 THEN 'self' "
        "WHEN c.chat_type = 'status' THEN 'noise' "
        "WHEN EXISTS (SELECT 1 FROM @whatsapp_contacts b "
        "             WHERE b.account = t.account AND b.jid = t.sender_jid "
        "               AND b.business_name <> '') THEN 'noise' "
        "WHEN t.body_text = '' AND COALESCE(t.media_type, '') IN ('', 'none', 'unknown') "
        "  AND (t.sender_jid = t.chat_id OR t.sender_jid = '' "
        "       OR COALESCE(c.chat_type, '') <> 'group' "
        "       OR COALESCE(NULLIF(ct.full_name, ''), NULLIF(ct.push_name, ''), "
        "                   NULLIF(t.push_name, '')) IS NULL) THEN 'noise' "
        "WHEN c.chat_type = 'group' OR t.chat_id LIKE '%%@g.us' THEN "
        "  CASE WHEN COALESCE(roster.n, 99) <= 5 THEN 'direct' "
        f"       WHEN {_group_week_engaged(_WHATSAPP_GROUP_WEEK_MINE, _WHATSAPP_GROUP_WEEK_ALL)} THEN 'direct' "
        "       ELSE 'cc' END "
        "ELSE 'direct' END"
    ),
    refresh_hours=48,
)

_APPLE_NOTE_REVISION = _simple_adapter(
    name="apple_note_revision",
    source_table="apple_note_revisions",
    source="apple_notes",
    kind="note_edit",
    from_sql="@apple_note_revisions t",
    event_id="concat_ws('|', t.account, t.note_id, t.revision_id)",
    event_ts=_real_ts("t.modified_at", "t.created_at", "t.exported_at", "t.ingested_at"),
    ingest_ts="t.ingested_at",
    actor="'me'",
    title="t.title",
    snippet=_snippet("t.body_text"),
    context="t.folder_path",
    source_pk=(
        "jsonb_build_object('account', t.account, 'note_id', t.note_id, 'revision_id', t.revision_id)"
    ),
    metadata="jsonb_build_object('note_id', t.note_id, 'deleted', t.is_deleted <> 0)",
    search_text=_search_concat("t.title", "t.folder_path", "t.body_text"),
    # A note revision only exists because Zach typed one: a deliberate 'self',
    # not an unexamined default.
    priority=TIMELINE_PRIORITY_SELF,
)

# ONE adapter for every voice source, over the mart that conforms them.
#
# There used to be two: `voice_memo` over base_apple_voice_memos.files and
# `alice_voice_recording` over base_alice_voice_recordings.recordings. Reading
# the raw tables meant every capability had to be built per source, and the
# second source got none of them -- no transcript, no summary, nothing in
# search but a filename. The mart answers the same questions for both, so a
# third voice source reaches the timeline with no adapter work at all.
#
# `event_id` is source-qualified because a recording_id is only unique inside
# its own source. That re-keys the Apple rows this adapter already published,
# which is exactly what `prune_sql` is for: the old ids no longer appear in the
# authoritative set and are removed over the next few runs.
_VOICE_RECORDING = _simple_adapter(
    name="voice_memo",
    source_table="marts_voice_memos_recordings",
    source="voice_memos",
    kind="voice_memo",
    from_sql="@marts_voice_memos_recordings t",
    event_id="concat_ws('|', t.source, t.account, t.recording_id)",
    # The mart translates the epoch sentinel to NULL, so these need real
    # fallbacks: they are the keyset expressions and must never be NULL.
    event_ts=f"COALESCE(t.recorded_at, t.ingested_at, {_EPOCH})",
    ingest_ts=(
        f"GREATEST(COALESCE(t.ingested_at, {_EPOCH}), "
        f"COALESCE(t.transcribed_at, {_EPOCH}), COALESCE(t.enriched_at, {_EPOCH}))"
    ),
    # A voicemail is the caller speaking, not Zach: its actor is the caller's
    # cached contact name, else the number the call log recorded.
    actor=(
        "CASE WHEN t.source = 'android_voicemails' THEN COALESCE("
        "NULLIF(t.call_metadata_json::jsonb #>> '{contact_names,0}', ''), "
        "NULLIF(t.call_metadata_json::jsonb #>> '{phone_numbers,0}', ''), "
        "'unknown caller') ELSE 'me' END"
    ),
    title="t.title",
    snippet=_snippet("COALESCE(t.summary, '')"),
    context="t.account",
    source_pk=(
        "jsonb_build_object('source', t.source, 'account', t.account, "
        "'recording_id', t.recording_id)"
    ),
    metadata=(
        "jsonb_build_object("
        "'voice_source', t.source, "
        "'content_type', t.content_type, "
        "'size_bytes', t.size_bytes, "
        "'duration_seconds', t.duration_seconds, "
        "'deleted', t.is_deleted <> 0)"
    ),
    search_text=_search_concat(
        "t.title",
        "t.filename",
        "t.summary",
        "t.transcript",
        "t.participants_json",
        "t.action_items_json",
    ),
    prune_sql=(
        "SELECT concat_ws('|', t.source, t.account, t.recording_id) "
        "FROM @marts_voice_memos_recordings t"
    ),
    # He pressed record (or BCR recorded his call): a deliberate 'self', not
    # an unexamined default. A voicemail is someone else reaching him
    # directly, so it is 'direct'.
    priority=(
        f"CASE WHEN t.source = 'android_voicemails' THEN {TIMELINE_PRIORITY_DIRECT} "
        f"ELSE {TIMELINE_PRIORITY_SELF} END"
    ),
)

_DATE_ONLY = r"'^\d{4}-\d{2}-\d{2}$'"
_CALENDAR_START_TS = (
    f"COALESCE(NULLIF(t.start_at, {_EPOCH}), "
    f"CASE WHEN t.start_date ~ {_DATE_ONLY} THEN t.start_date::date::timestamptz ELSE NULL END, "
    "t.synced_at)"
)
# attendees_json is a text column holding the provider's array; it defaults to
# '' on rows written before an attendee list existed, and casting that to jsonb
# raises. Only cast what looks like an array, so one malformed row cannot take
# the whole adapter down.
_CALENDAR_ATTENDEES = (
    "CASE WHEN t.attendees_json LIKE '[%%' THEN t.attendees_json::jsonb ELSE '[]'::jsonb END"
)
# Google marks the calendar owner's own entry in the attendee list with
# "self": true, and the organizer's entry with "organizer": true. That pair is
# a far better identity signal than matching organizer_email against the
# account string, because it survives aliases and delegated calendars.
_CALENDAR_ORGANIZED_BY_ME = (
    "t.organizer_email ILIKE '%%' || t.account || '%%' "
    "  OR EXISTS (SELECT 1 FROM @gmail_sync_state self "
    "             WHERE self.account <> '' AND t.organizer_email ILIKE '%%' || self.account || '%%') "
    f"  OR EXISTS (SELECT 1 FROM jsonb_array_elements({_CALENDAR_ATTENDEES}) a "
    "             WHERE a->>'self' = 'true' AND a->>'organizer' = 'true')"
)
_CALENDAR_CREATED_BY_ME = (
    "(t.creator_email = t.account OR EXISTS (SELECT 1 FROM @gmail_sync_state self "
    "  WHERE self.account <> '' AND t.creator_email = self.account))"
)
_CALENDAR_DECLINED_BY_ME = (
    f"EXISTS (SELECT 1 FROM jsonb_array_elements({_CALENDAR_ATTENDEES}) a "
    "        WHERE a->>'self' = 'true' AND a->>'responseStatus' = 'declined')"
)
# Rooms and equipment are attendees too; they must not inflate the headcount.
_CALENDAR_HUMAN_ATTENDEES = (
    f"(SELECT count(*) FROM jsonb_array_elements({_CALENDAR_ATTENDEES}) a "
    "  WHERE COALESCE(a->>'resource', '') <> 'true')"
)
# Prod's base_google_calendar.events holds 145 rows whose (account,
# calendar_id, event_id) bytes duplicate another row's, despite a valid unique
# primary key on exactly those columns (17,141 rows, 16,996 distinct keys under
# a collation-free bytea comparison, measured 2026-08-23). The source table
# needs a REINDEX; until then 30 of those pairs disagree on content, so with no
# tiebreak the timeline row for them flips with batch order and the content
# guard bumps seq — and re-chunks and re-embeds the event — on every sync.
#
# The dedup key is deliberately the bytea form of each column, not the columns
# themselves: whatever admitted the duplicates also makes Postgres' own text
# sort disagree with byte equality, so `DISTINCT ON (account, calendar_id,
# event_id)` returns all 17,141 rows unchanged. bytea has no collation, so the
# comparison is exact; measured, it collapses to exactly 16,996 rows, each the
# copy with the highest sync_version. Note this is also why the event_id is
# fine as it stands: nothing derived from those three columns — concatenation,
# escaping, or a hash — can separate two rows whose three columns are
# byte-identical.
_CALENDAR_KEY_BYTES = (
    "convert_to(account, 'UTF8'), convert_to(calendar_id, 'UTF8'), "
    "convert_to(event_id, 'UTF8')"
)
_CALENDAR_FROM = f"""(
        SELECT DISTINCT ON ({_CALENDAR_KEY_BYTES}) *
        FROM @calendar_events
        ORDER BY {_CALENDAR_KEY_BYTES}, sync_version DESC
    ) t"""

_CALENDAR_EVENT = _simple_adapter(
    name="calendar_event",
    source_table="calendar_events",
    source="calendar",
    kind="event",
    from_sql=_CALENDAR_FROM,
    event_id="concat_ws('|', t.account, t.calendar_id, t.event_id)",
    event_ts=_CALENDAR_START_TS,
    end_ts=(
        f"COALESCE(NULLIF(t.end_at, {_EPOCH}), "
        f"CASE WHEN t.end_date ~ {_DATE_ONLY} THEN t.end_date::date::timestamptz ELSE NULL END, "
        f"{_EPOCH})"
    ),
    ingest_ts="t.synced_at",
    actor="t.organizer_email",
    title="t.summary",
    snippet=_snippet("t.description"),
    context="t.calendar_id",
    source_pk=(
        "jsonb_build_object('account', t.account, 'calendar_id', t.calendar_id, 'event_id', t.event_id)"
    ),
    metadata=(
        "jsonb_build_object("
        "'location', t.location, "
        "'status', t.status, "
        "'event_type', t.event_type, "
        "'all_day', t.is_all_day <> 0, "
        "'deleted', t.is_deleted <> 0, "
        # One invite to a weekly meeting expands to every instance in the
        # sync window, and each instance is its own timeline row; the
        # notification outbox uses this to page once per series, not once
        # per occurrence (53 pushes for one team sync on 2026-09-11).
        "'recurring_event_id', t.recurring_event_id)"
    ),
    search_text=_search_concat("t.summary", "t.description", "t.location", "t.organizer_email", "t.attendees_json"),
    # Who set the meeting up, not when it starts. The rule used to short-circuit
    # on `start_ts > synced_at` — every event that had not happened *at first
    # ingest* was filed 'cc' and, with no refresh window, froze there forever:
    # measured on prod 2026-08-23, `source = 'calendar' AND event_ts > now()`
    # held 0 'self' and 0 'direct' rows out of 2,487, so the documented
    # `priority IN ('self','direct','cc')` review surfaced nothing Zach had
    # organized. An event's tier is a property of who organized it and whether
    # he is going, which is stable, so the ordering below never consults the
    # clock. Subscribed feeds (class schedules, holidays) and marketing-mail
    # invites (their descriptions carry the invisible-padding chars marketing
    # HTML uses) are noise; events any of Zach's identities organized are his
    # own actions, except Flighty's auto-created ✈-titled flight events; a
    # meeting he declined is not attention owed; an invite alongside a crowd is
    # real-people activity he is peripheral to; the rest are humans inviting him.
    priority=(
        "CASE "
        "WHEN t.is_deleted <> 0 OR t.status = 'cancelled' THEN 'noise' "
        # A secondary calendar is the organizer of its own events. On one PDW
        # reads directly, the event is his when one of his accounts made it.
        f"WHEN t.calendar_id <> 'primary' AND t.organizer_email = t.calendar_id AND {_CALENDAR_CREATED_BY_ME} "
        "  THEN 'self' "
        "WHEN t.organizer_email ILIKE '%%group.calendar.google.com%%' "
        "  OR t.organizer_email ILIKE '%%holiday%%' THEN 'noise' "
        # Event platforms (lu.ma, Eventbrite, Meetup) send the invite from a
        # robot; the human who listed the event never addressed him.
        "WHEN t.organizer_email ~* '(calendar-invite@|no-?reply|invit(e|ation)@|eventbrite|"
        "lu\\.ma|meetup\\.com)' THEN 'noise' "
        "WHEN t.description LIKE '%%͏%%' OR t.description LIKE '%%­%%' THEN 'noise' "
        # Gmail's auto-created flight/hotel/reservation events list Zach as
        # the organizer and carry Google's boilerplate description; he never
        # made them, any more than the Flighty ones below.
        "WHEN t.description ~* 'automatically created events' THEN 'noise' "
        f"WHEN {_CALENDAR_ORGANIZED_BY_ME} THEN "
        "  CASE WHEN t.summary LIKE '✈%%' THEN 'noise' ELSE 'self' END "
        f"WHEN {_CALENDAR_DECLINED_BY_ME} THEN 'noise' "
        # 8 is where prod's future window splits cleanly: invitee counts run
        # 0-6 for the 1:1s and small syncs and 9+ for the recurring team-wide
        # meetings, with nothing in between.
        f"WHEN {_CALENDAR_HUMAN_ATTENDEES} > 8 THEN 'cc' "
        "ELSE 'direct' END"
    ),
    # This adapter had no convergence net at all, which is how the frozen
    # classification above went unnoticed. The refresh walk starts at the
    # far-future cursor, so it re-walks the not-yet-happened tail plus the last
    # two days every pass: any classification input that changes without
    # advancing this adapter's synced_at watermark past its cursor converges on
    # its own instead of freezing at first-ingest values.
    refresh_hours=48,
)

_DRIVE_FILE = _simple_adapter(
    name="drive_file",
    source_table="google_drive_files",
    source="google_drive",
    kind="file_change",
    from_sql="""@google_drive_files t
    LEFT JOIN LATERAL (
        SELECT
            string_agg(ft.text, E'\n' ORDER BY ft.extracted_at DESC) AS extracted_search_text,
            max(ft.extracted_at) AS extracted_ingest_ts
        FROM @google_drive_file_texts ft
        WHERE ft.account = t.account AND ft.file_id = t.file_id
          AND ft.text_extraction_status = 'ok' AND ft.text != ''
    ) txt ON TRUE""",
    # ingest_ts is GREATEST over the extraction LATERAL, which no index can
    # serve: before this candidate set every tick scanned every file and
    # probed the LATERAL for each, seconds per tick. Each branch is an index range
    # scan; together they cover every input of ingest_ts, and the outer
    # predicate still applies the exact GREATEST, so the join is a plan
    # barrier only and the signature below keeps the deployed fingerprint.
    changed_join_sql="""JOIN (
        SELECT account, file_id FROM @google_drive_files
        WHERE ingested_at >= %(watermark_ts)s
        UNION
        SELECT account, file_id FROM @google_drive_file_texts
        WHERE extracted_at >= %(watermark_ts)s
    ) pdw_changed ON pdw_changed.account = t.account AND pdw_changed.file_id = t.file_id""",
    changed_join_anchor="@google_drive_files t",
    signature_changed_join_sql="",
    # Same value as max() over the LATERAL join (the signature's probe), read
    # from the two watermark indexes instead of every file.
    max_ingest_sql="""SELECT GREATEST(
        (SELECT max(ingested_at) FROM @google_drive_files),
        (SELECT max(ft.extracted_at) FROM @google_drive_file_texts ft
         WHERE ft.text_extraction_status = 'ok' AND ft.text != ''
           AND EXISTS (SELECT 1 FROM @google_drive_files f
                       WHERE f.account = ft.account AND f.file_id = ft.file_id))
    )""",
    event_id="concat_ws('|', t.account, t.file_id)",
    event_ts=_real_ts("t.modified_time", "t.created_time", "t.ingested_at"),
    ingest_ts="GREATEST(t.ingested_at, COALESCE(txt.extracted_ingest_ts, t.ingested_at))",
    actor="t.last_modifying_user",
    title="t.name",
    context="t.folder_path",
    source_pk="jsonb_build_object('account', t.account, 'file_id', t.file_id)",
    metadata=(
        "jsonb_build_object("
        "'mime_type', t.mime_type, "
        "'size_bytes', t.size_bytes, "
        "'web_view_link', t.web_view_link, "
        "'shared', t.shared <> 0, "
        "'starred', t.starred <> 0, "
        "'trashed', t.trashed <> 0, "
        "'excluded', t.is_excluded <> 0)"
    ),
    # The file id is in the document on purpose: an agent that holds a Drive
    # id (from a URL, an email, a prior session) searches for it verbatim, and
    # before 2026-08-26 the file itself was the one row that could NOT match --
    # the id lived only in event_id/source_pk, so exact and hybrid returned the
    # emails that mention the file and never the file.
    search_text=_search_concat(
        "t.name", "t.file_id", "t.folder_path", "t.last_modifying_user", "txt.extracted_search_text"
    ),
    # My own files edited by me are my actions; my files edited by someone
    # else, and files I starred, keep me in the loop (cc); everything else
    # changing in Drive is other people's work that does not concern me,
    # which the tier definitions file as background -- nobody reaches Zach by
    # editing a document, so this adapter never emits 'direct'. Ownership
    # matches the account email inside owners_json (the raw metadata's
    # lastModifyingUser.me flag is not stored), and "edited by me" means the
    # last modifier is the owning identity's display name.
    priority=(
        "CASE "
        # Excluded files are the warehouse's own storage folders (attachment
        # blobs and export shards it writes to Drive) — machinery, not
        # activity. Sampling showed thousands of them per window at the noise
        # tier drowning real events.
        "WHEN t.is_excluded <> 0 THEN 'background' "
        "WHEN t.trashed <> 0 THEN 'noise' "
        # Google-Forms response uploads and shared-with-organizers intake
        # folders are pipeline traffic, not someone reaching Zach; shortcut
        # churn likewise.
        "WHEN t.folder_path LIKE '%%(File responses)%%' "
        "  OR t.folder_path ~* 'shared with|shared w/' THEN 'background' "
        "WHEN t.mime_type = 'application/vnd.google-apps.shortcut' THEN 'background' "
        "WHEN EXISTS (SELECT 1 FROM jsonb_array_elements(t.owners_json) o "
        "             WHERE o->>'emailAddress' ILIKE t.account "
        "               AND (t.last_modifying_user = '' OR t.last_modifying_user = o->>'displayName')) THEN 'self' "
        "WHEN EXISTS (SELECT 1 FROM jsonb_array_elements(t.owners_json) o "
        "             WHERE o->>'emailAddress' ILIKE t.account) THEN 'cc' "
        "WHEN t.starred <> 0 THEN 'cc' "
        "ELSE 'background' END"
    ),
)

_PHOTO = _simple_adapter(
    name="photo",
    source_table="photo_assets",
    source="photos",
    kind="photo",
    # One event per logical photo (photos.assets), not per rendition — the
    # identity layer has already deduplicated cross-source copies. The AI
    # caption is keyed by the thumbnail's (or best file's) content sha in the
    # shared file_attachment_enrichments table and arrives after the asset
    # row, so ingest_ts folds the enrichment timestamp in and refresh_hours
    # re-walks recent events until the caption lands.
    from_sql="""@photo_assets t
    LEFT JOIN LATERAL (
        SELECT
            string_agg(e.text, E'\n' ORDER BY e.updated_at DESC) AS enrichment_search_text,
            max(GREATEST(e.updated_at, e.ai_processed_at)) AS enrichment_ingest_ts
        FROM @file_attachment_enrichments e
        WHERE e.content_sha256 != ''
          AND e.content_sha256 IN (t.thumbnail_content_sha256, t.best_file_sha256)
          AND e.text != ''
    ) enr ON TRUE""",
    event_id="t.photo_id",
    event_ts=_real_ts("t.capture_ts", "t.created_at"),
    ingest_ts="GREATEST(t.updated_at, COALESCE(enr.enrichment_ingest_ts, t.updated_at))",
    actor="'me'",
    title="COALESCE(NULLIF(t.best_file_filename, ''), t.photo_id)",
    snippet=_snippet("COALESCE(enr.enrichment_search_text, '')"),
    context="t.camera_model",
    source_pk="jsonb_build_object('photo_id', t.photo_id)",
    metadata=(
        "jsonb_build_object("
        "'account', t.account, "
        "'kind', t.kind, "
        "'lat', t.latitude, "
        "'lon', t.longitude, "
        "'camera_make', t.camera_make, "
        "'camera_model', t.camera_model, "
        "'width', t.width, "
        "'height', t.height, "
        "'mime_type', t.best_file_mime_type, "
        "'thumbnail_file_id', t.thumbnail_storage_file_id)"
    ),
    search_text=_search_concat(
        "t.best_file_filename",
        "t.camera_make",
        "t.camera_model",
        "enr.enrichment_search_text",
    ),
    # Photos Zach took are his own actions.
    priority=TIMELINE_PRIORITY_SELF,
    refresh_hours=48,
    mask_credentials=True,
    mask_cards=True,
)

def _contact_update_adapter(*, name: str, source_table: str) -> TimelineAdapter:
    return _simple_adapter(
        name=name,
        source_table=source_table,
        source="contacts",
        kind=name,
        from_sql=f"@{source_table} t",
        event_id="concat_ws('|', t.source, t.account, t.source_kind, t.address_book_id, t.card_id)",
        event_ts=_real_ts("t.source_updated_at", "t.synced_at"),
        ingest_ts="t.synced_at",
        title=(
            "COALESCE(NULLIF(t.display_name, ''), NULLIF(t.organization, ''), "
            "NULLIF(t.primary_email, ''), t.card_id)"
        ),
        context="t.account",
        source_pk=(
            "jsonb_build_object('source', t.source, 'account', t.account, 'source_kind', t.source_kind, "
            "'address_book_id', t.address_book_id, 'card_id', t.card_id)"
        ),
        metadata=(
            "jsonb_build_object("
            "'organization', t.organization, "
            "'job_title', t.job_title, "
            "'primary_email', t.primary_email, "
            "'primary_phone', t.primary_phone, "
            "'deleted', t.is_deleted <> 0)"
        ),
        search_text=_search_concat(
            "t.display_name", "t.organization", "t.job_title", "t.primary_email", "t.primary_phone",
            "t.notes", "t.emails", "t.phones", "t.addresses", "t.urls", "t.nicknames",
            # Digits-only phone variants: contacts store phones in display
            # formatting ('+1 (415) 555-0100'), while searches arrive as
            # whatever format the copy source used. Appending each number with
            # its punctuation stripped makes any formatting of the same number
            # a literal substring hit (search_text_exact strips the needle the
            # same way).
            "regexp_replace(t.primary_phone, '[^0-9]', '', 'g')",
            "regexp_replace(regexp_replace(t.phones::text, '[^0-9\",]', '', 'g'), '[\",]+', ' ', 'g')",
        ),
        # Contact-card churn is sync machinery, not traffic aimed at Zach.
        priority=TIMELINE_PRIORITY_BACKGROUND,
    )


_CONTACT_UPDATE = _contact_update_adapter(name="contact_update", source_table="contact_cards")
_APPLE_CONTACT_UPDATE = _contact_update_adapter(
    name="apple_contact_update",
    source_table="apple_contact_cards",
)

_WHOOP_CYCLE = _simple_adapter(
    name="whoop_cycle",
    source_table="whoop_cycles",
    source="whoop",
    kind="health_cycle",
    from_sql="@whoop_cycles t",
    event_id="concat_ws('|', t.account, t.cycle_id)",
    event_ts=_real_ts("t.start_at", "t.created_at", "t.synced_at"),
    end_ts="t.end_at",
    ingest_ts="t.synced_at",
    actor="'me'",
    title="'WHOOP cycle'",
    snippet="concat('Strain ', t.strain::text, ', average HR ', t.average_heart_rate::text)",
    context="t.account",
    source_pk="jsonb_build_object('account', t.account, 'cycle_id', t.cycle_id)",
    metadata=(
        "jsonb_build_object("
        "'score_state', t.score_state, "
        "'strain', t.strain, "
        "'kilojoule', t.kilojoule, "
        "'average_heart_rate', t.average_heart_rate, "
        "'max_heart_rate', t.max_heart_rate)"
    ),
    search_text=_search_concat("t.score_state", "t.strain", "t.average_heart_rate", "t.max_heart_rate"),
    # A day's strain score is a reading the strap computes about Zach, not
    # something he did: nobody creates a cycle, the device closes one when he
    # next falls asleep. Automated telemetry is 'noise' by the tier
    # definitions, and 'self' here put a machine-generated row per day into the
    # surface agents are told holds his own actions. His workouts stay 'self'
    # below, because he did those.
    priority=TIMELINE_PRIORITY_NOISE,
)

_WHOOP_RECOVERY = _simple_adapter(
    name="whoop_recovery",
    source_table="whoop_recoveries",
    source="whoop",
    kind="recovery",
    from_sql=(
        "@whoop_recoveries t LEFT JOIN @whoop_cycles c "
        "ON c.account = t.account AND c.cycle_id = t.cycle_id"
    ),
    event_id="concat_ws('|', t.account, t.cycle_id)",
    event_ts=_real_ts("c.start_at", "t.updated_at", "t.created_at", "t.synced_at"),
    end_ts="c.end_at",
    ingest_ts="t.synced_at",
    actor="'me'",
    title="'WHOOP recovery'",
    snippet=(
        "concat('Recovery ', t.recovery_score::text, '%%, RHR ', "
        "t.resting_heart_rate::text, ', HRV ', t.hrv_rmssd_milli::text)"
    ),
    context="t.account",
    source_pk="jsonb_build_object('account', t.account, 'cycle_id', t.cycle_id)",
    metadata=(
        "jsonb_build_object("
        "'sleep_id', t.sleep_id, "
        "'score_state', t.score_state, "
        "'recovery_score', t.recovery_score, "
        "'resting_heart_rate', t.resting_heart_rate, "
        "'hrv_rmssd_milli', t.hrv_rmssd_milli, "
        "'spo2_percentage', t.spo2_percentage, "
        "'skin_temp_celsius', t.skin_temp_celsius)"
    ),
    search_text=_search_concat("t.score_state", "t.recovery_score", "t.resting_heart_rate", "t.hrv_rmssd_milli"),
    # Purely a sensor computation (HRV, resting HR, SpO2) — no action of his
    # produced this row. See the cycle adapter above.
    priority=TIMELINE_PRIORITY_NOISE,
)

_WHOOP_SLEEP = _simple_adapter(
    name="whoop_sleep",
    source_table="whoop_sleeps",
    source="whoop",
    kind="sleep",
    from_sql="@whoop_sleeps t",
    event_id="concat_ws('|', t.account, t.sleep_id)",
    event_ts=_real_ts("t.start_at", "t.created_at", "t.synced_at"),
    end_ts="t.end_at",
    ingest_ts="t.synced_at",
    actor="'me'",
    title="CASE WHEN t.nap <> 0 THEN 'WHOOP nap' ELSE 'WHOOP sleep' END",
    snippet=(
        "concat('Performance ', t.sleep_performance_percentage::text, '%%, efficiency ', "
        "t.sleep_efficiency_percentage::text, '%%, respiratory rate ', t.respiratory_rate::text)"
    ),
    context="t.account",
    source_pk="jsonb_build_object('account', t.account, 'sleep_id', t.sleep_id)",
    metadata=(
        "jsonb_build_object("
        "'cycle_id', t.cycle_id, "
        "'nap', t.nap <> 0, "
        "'score_state', t.score_state, "
        "'sleep_performance_percentage', t.sleep_performance_percentage, "
        "'sleep_efficiency_percentage', t.sleep_efficiency_percentage, "
        "'respiratory_rate', t.respiratory_rate)"
    ),
    search_text=_search_concat("t.score_state", "t.sleep_performance_percentage", "t.respiratory_rate"),
    # The scored sleep record, not the act of going to bed: WHOOP detects and
    # scores it on its own. See the cycle adapter above.
    priority=TIMELINE_PRIORITY_NOISE,
)

_WHOOP_WORKOUT = _simple_adapter(
    name="whoop_workout",
    source_table="whoop_workouts",
    source="whoop",
    kind="workout",
    from_sql="@whoop_workouts t",
    event_id="concat_ws('|', t.account, t.workout_id)",
    event_ts=_real_ts("t.start_at", "t.created_at", "t.synced_at"),
    end_ts="t.end_at",
    ingest_ts="t.synced_at",
    actor="'me'",
    title="concat('WHOOP workout: ', COALESCE(NULLIF(t.sport_name, ''), 'activity'))",
    snippet=(
        "concat('Strain ', t.strain::text, ', average HR ', t.average_heart_rate::text, "
        "', distance ', t.distance_meter::text, ' m')"
    ),
    context="t.account",
    source_pk="jsonb_build_object('account', t.account, 'workout_id', t.workout_id)",
    metadata=(
        "jsonb_build_object("
        "'sport_name', t.sport_name, "
        "'sport_id', t.sport_id, "
        "'score_state', t.score_state, "
        "'strain', t.strain, "
        "'average_heart_rate', t.average_heart_rate, "
        "'max_heart_rate', t.max_heart_rate, "
        "'distance_meter', t.distance_meter)"
    ),
    search_text=_search_concat("t.sport_name", "t.score_state", "t.strain", "t.average_heart_rate"),
    # Unlike the cycle/recovery/sleep scores above, a workout IS an action Zach
    # took — the strap only recorded it — so this one stays at the self tier.
    priority=TIMELINE_PRIORITY_SELF,
)

# The private WHOOP API (source `whoop_private`) re-fetches the same cycles,
# sleeps, recoveries and workouts the public API already publishes, at a much
# higher resolution. Only tables with NO public equivalent become timeline
# events: the journal, the weekly Healthspan update and WHOOP Coach messages.
# The cycles, sleeps, recoveries and workouts it syncs are classified `detail`
# of the public base_whoop row they duplicate, because those events are already
# on the timeline via the four adapters above — an adapter over the private
# copies would emit a duplicate of every health event Zach has ever recorded
# onto a 43M-row table.
_WHOOP_PRIVATE_JOURNAL = _simple_adapter(
    name="whoop_private_journal",
    source_table="whoop_private_journal_entries",
    source="whoop_private",
    kind="journal_entry",
    from_sql="@whoop_private_journal_entries t",
    event_id="concat_ws('|', t.account, t.day::text, t.question_id::text)",
    # `day` is the user-local calendar day the entry answers for, stored as a
    # DATE; there is no clock time on a journal answer. Anchor it at UTC
    # midnight the way finance_observation anchors `as_of`.
    event_ts="t.day::timestamp AT TIME ZONE 'UTC'",
    ingest_ts="t.synced_at",
    actor="'me'",
    title=(
        "concat('WHOOP journal: ', "
        "COALESCE(NULLIF(t.question_text, ''), t.question_id::text))"
    ),
    snippet=_snippet("t.answer"),
    context="t.account",
    source_pk=(
        "jsonb_build_object('account', t.account, 'day', t.day, "
        "'question_id', t.question_id)"
    ),
    metadata=(
        "jsonb_build_object("
        "'day', t.day, "
        "'question_id', t.question_id, "
        "'behavior_id', t.behavior_id, "
        "'answer', t.answer)"
    ),
    search_text=_search_concat("t.question_text", "t.answer"),
    # The one WHOOP table that is not sensor telemetry. Cycles, recoveries and
    # sleeps above are `noise` precisely because the strap computes them about
    # Zach with no action of his; a journal entry is the opposite — he opened
    # the app and answered the question himself, which is the definition of the
    # self tier (the same reasoning that keeps whoop_workout at `self`).
    priority=TIMELINE_PRIORITY_SELF,
)

# The weekly Healthspan update: WHOOP Age and Pace of Aging, one event a week.
# Health telemetry the strap computes about Zach, so `noise` like the cycle,
# sleep and recovery scores -- the contributors behind it are `detail` rows an
# agent reaches through marts_health.healthspan_contributors.
_WHOOP_PRIVATE_HEALTHSPAN = _simple_adapter(
    name="whoop_private_healthspan",
    source_table="whoop_private_healthspan_weeks",
    source="whoop_private",
    kind="healthspan_update",
    from_sql="@whoop_private_healthspan_weeks t",
    event_id="concat_ws('|', t.account, t.week_start::text)",
    # A week, not an instant: anchored at the week's first day, UTC midnight,
    # the way the journal anchors its day.
    event_ts="t.week_start::timestamp AT TIME ZONE 'UTC'",
    ingest_ts="t.synced_at",
    actor="'WHOOP'",
    title=(
        "concat('WHOOP Age ', to_char(t.whoop_age, 'FM990.0'), ' (', "
        "CASE WHEN t.years_difference <= 0 THEN concat(to_char(-t.years_difference, 'FM990.0'), ' years younger') "
        "ELSE concat(to_char(t.years_difference, 'FM990.0'), ' years older') END, "
        "'), Pace of Aging ', to_char(t.pace_of_aging, 'FM990.0'), 'x')"
    ),
    snippet=(
        "concat('Healthspan week of ', t.week_start::text, ': WHOOP Age ', "
        "to_char(t.previous_whoop_age, 'FM990.0'), ' -> ', to_char(t.whoop_age, 'FM990.0'), "
        "', Pace of Aging ', to_char(t.previous_pace_of_aging, 'FM990.0'), 'x -> ', "
        "to_char(t.pace_of_aging, 'FM990.0'), 'x')"
    ),
    context="t.account",
    source_pk="jsonb_build_object('account', t.account, 'week_start', t.week_start)",
    metadata=(
        "jsonb_build_object("
        "'week_start', t.week_start, "
        "'whoop_age', t.whoop_age, "
        "'chronological_age', t.chronological_age, "
        "'years_difference', t.years_difference, "
        "'pace_of_aging', t.pace_of_aging, "
        "'is_calibrating', t.is_calibrating)"
    ),
    priority=TIMELINE_PRIORITY_NOISE,
)

# WHOOP Coach, the in-app AI. Shaped like an agent session: what Zach typed is
# `self` (his words, as with the turns he types into Claude or Codex), and the
# coach's replies -- including the unprompted weekly Healthspan analysis -- are
# `background`, as model answers are in agent sessions. Messages carry no time
# of their own, so each is placed at its conversation's start plus its index
# in seconds: the order survives, and nothing pretends to a precision the API
# does not give.
_WHOOP_PRIVATE_COACH = _simple_adapter(
    name="whoop_private_coach",
    source_table="whoop_private_coach_messages",
    source="whoop_private",
    kind="coach_message",
    from_sql="@whoop_private_coach_messages t",
    event_id="concat_ws('|', t.account, t.conversation_id, t.message_id)",
    event_ts="t.conversation_started_at + make_interval(secs => t.message_index)",
    ingest_ts="t.synced_at",
    actor="CASE WHEN t.role = 'user' THEN 'me' ELSE 'WHOOP Coach' END",
    title=(
        "concat('WHOOP Coach: ', COALESCE(NULLIF(t.conversation_title, ''), 'conversation'))"
    ),
    snippet=_snippet("t.content"),
    context="t.conversation_id",
    source_pk=(
        "jsonb_build_object('account', t.account, 'conversation_id', t.conversation_id, "
        "'message_id', t.message_id)"
    ),
    metadata=(
        "jsonb_build_object("
        "'conversation_id', t.conversation_id, "
        "'message_index', t.message_index, "
        "'role', t.role, "
        "'agent', t.agent, "
        "'started_at_precision', t.started_at_precision)"
    ),
    search_text=_search_concat("t.conversation_title", "t.content"),
    # Tool calls and hidden harness turns are machinery, not conversation.
    where="t.visible_to_user = 1 AND t.content <> '' AND t.role IN ('user', 'assistant')",
    priority=f"CASE WHEN t.role = 'user' THEN {TIMELINE_PRIORITY_SELF} ELSE {TIMELINE_PRIORITY_BACKGROUND} END",
)

# --- Browser history -------------------------------------------------------
#
# base_browser_history.visits holds every visit, but the timeline (and with it
# the BM25 index and the embedding queue) carries only the visits a person
# would call "I went to that page": redirect hops, subframe loads and reloads
# stay in base_*, and a page revisited within 30 minutes of a previous visit
# in the same profile is the same stretch of reading, not a new event. A web
# search is its own kind (`search`) so "what did I search for" is one filter.
# Both are `self`: Zach did it -- the rule that keeps a card swipe at self.
#
# A visit is its id AND its time: clearing all history restarts a browser's
# visit ids at 1. Its page ids restart too, so a revisit is the same page id
# with the same URL.
_BROWSER_KEY = "t.account = p.account AND t.device = p.device AND t.browser = p.browser AND t.profile = p.profile"
_BROWSER_NOT_REVISIT = (
    "NOT EXISTS (SELECT 1 FROM @browser_history_visits p "
    f"WHERE {_BROWSER_KEY} AND p.url_id = t.url_id AND p.url = t.url "
    "AND p.visited_at < t.visited_at "
    "AND p.visited_at >= t.visited_at - interval '30 minutes')"
)
_BROWSER_PAGE_VIEW = (
    "t.is_redirect = 0 "
    "AND t.transition NOT IN ('auto_subframe', 'manual_subframe', 'reload') "
    f"AND {_BROWSER_NOT_REVISIT}"
)


def _browser_visit_time(column: str) -> str:
    return f"to_char({column} AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"')"


_BROWSER_COMMON = dict(
    source_table="browser_history_visits",
    source="browser_history",
    from_sql="@browser_history_visits t",
    event_id=(
        "concat_ws('|', t.account, t.device, t.browser, t.profile, t.visit_id, "
        f"{_browser_visit_time('t.visited_at')})"
    ),
    event_ts="t.visited_at",
    ingest_ts="t.synced_at",
    actor="'me'",
    snippet=_snippet("t.url"),
    # A profile's day of browsing is the "conversation": timeline.context()
    # on a hit returns what else was read and searched around it.
    context=(
        "concat_ws('|', t.device, t.browser, t.profile, "
        "to_char(t.visited_at AT TIME ZONE 'UTC', 'YYYY-MM-DD'))"
    ),
    source_pk=(
        "jsonb_build_object('account', t.account, 'device', t.device, "
        "'browser', t.browser, 'profile', t.profile, 'visit_id', t.visit_id, "
        f"'visited_at', {_browser_visit_time('t.visited_at')})"
    ),
    # Ids ended at visit_id once. The event's own time is the visit's, and is
    # still right where a later visit has since taken the source row.
    rekey=TimelineRekey(
        stale_sql="NOT (e.source_pk ? 'visited_at')",
        event_id_sql=f"e.event_id || '|' || {_browser_visit_time('e.occurred_at')}",
        source_pk_sql=(
            "e.source_pk || jsonb_build_object("
            f"'visited_at', {_browser_visit_time('e.occurred_at')})"
        ),
        old_event_id_pattern="^([^|]*[|]){4}[0-9]+$",
    ),
    metadata=(
        "jsonb_build_object("
        "'browser', t.browser, "
        "'profile', t.profile, "
        "'profile_name', t.profile_name, "
        "'device', t.device, "
        "'url', t.url, "
        "'host', t.host, "
        "'transition', t.transition, "
        "'is_synced', t.is_synced <> 0, "
        "'visit_duration_ms', t.visit_duration_ms, "
        "'search_term', t.search_term)"
    ),
    priority="'self'",
)

_BROWSER_VISIT = _simple_adapter(
    name="browser_visit",
    kind="visit",
    title="COALESCE(NULLIF(t.title, ''), NULLIF(t.host, ''), left(t.url, 200))",
    search_text=_search_concat("t.title", "t.host", "left(t.url, 300)"),
    where=f"t.search_term = '' AND {_BROWSER_PAGE_VIEW}",
    **_BROWSER_COMMON,
)

_BROWSER_SEARCH = _simple_adapter(
    name="browser_search",
    kind="search",
    title="concat('Searched: ', t.search_term)",
    search_text=_search_concat("t.search_term", "t.host"),
    where=f"t.search_term <> '' AND {_BROWSER_PAGE_VIEW}",
    **_BROWSER_COMMON,
)

# --- Android messages -------------------------------------------------------
#
# base_android_messages.messages holds every SMS, MMS and RCS message on the
# Android phone since the switch from the iPhone (the history before it is
# apple_message). Conversation events with no text (encryption turned on,
# someone joined) stay in base_*. Tiers follow apple_message's simple cases:
# what Zach sent is `self`; a sender that is not a phone number (a short code,
# an RCS business) or a toll-free number is `noise`; a conversation of ten or
# more people is `cc`; everyone else reached him `direct`.
_ANDROID_MESSAGE_SNIPPET = (
    "CASE WHEN t.body_text <> '' THEN t.body_text "
    "WHEN t.attachment_count = 1 THEN '[attachment: ' || COALESCE("
    "(SELECT p->>'content_type' FROM jsonb_array_elements(t.parts) p "
    "WHERE NOT (p->>'content_type' LIKE 'text/%%') LIMIT 1), 'attachment') || ']' "
    "WHEN t.attachment_count > 1 THEN '[' || t.attachment_count::text || ' attachments]' "
    "ELSE '' END"
)
_ANDROID_MESSAGE_ACTOR = (
    "CASE WHEN t.is_from_me = 1 THEN 'me' "
    "ELSE COALESCE(NULLIF(t.sender_name, ''), t.sender_address) END"
)
# A booking or club system texting from an ordinary long number signs every
# text with a banner ("Example Club : Registration confirmed", "The Venue: You
# are on the waitlist"), which neither the short-code nor the toll-free rule
# sees (sampled in `direct` on 2026-12-02). Three things together make it a
# service: the sender is not saved as a contact, the text opens with a
# "Name: " banner, and Zach has never written in that chat. A reply makes it
# a conversation; a saved contact or an ordinary first text stays a person.
# A one-time code or an opt-out confirmation from an unsaved ordinary number
# is a service too (labeled 2026-12-02: "Your verification code is ...", "You
# have successfully been unsubscribed ... Reply START"). A saved contact asking
# for a code is a person and stays one.
_SERVICE_TEXT_PATTERN = (
    "'\\m(verification|security|login|one-time|confirmation|access) code\\M"
    "|\\mreply (stop|start)\\M|\\msuccessfully (been )?unsubscribed\\M'"
)

_ANDROID_MESSAGE_SERVICE_BANNER = (
    "(t.sender_name = '' AND t.participant_count <= 1 "
    "AND t.body_text ~ '^[[:upper:]][[:alnum:]&''.-]*( [[:alnum:]&''.-]+){0,4} ?: [[:upper:]]' "
    "AND NOT EXISTS (SELECT 1 FROM @android_messages mine "
    "WHERE mine.account = t.account AND mine.chat_key = t.chat_key AND mine.is_from_me = 1))"
)

_ANDROID_MESSAGE = _simple_adapter(
    name="android_message",
    source_table="android_messages",
    source="android_messages",
    kind="message",
    from_sql="@android_messages t",
    event_id="concat_ws('|', t.account, t.device, t.message_key)",
    event_ts="t.message_at",
    ingest_ts="t.synced_at",
    actor=_ANDROID_MESSAGE_ACTOR,
    title="t.subject",
    snippet=_snippet(_ANDROID_MESSAGE_SNIPPET),
    # The conversation's identity (its RCS group id or its people), not its
    # name: two chats can share a name.
    context="COALESCE(NULLIF(t.chat_key, ''), t.sender_address)",
    source_pk=(
        "jsonb_build_object('account', t.account, 'device', t.device, 'message_key', t.message_key)"
    ),
    metadata=(
        "jsonb_build_object("
        "'device', t.device, "
        "'protocol', t.protocol_name, "
        "'chat_key', t.chat_key, "
        "'chat_name', t.chat_name, "
        "'from_me', t.is_from_me <> 0, "
        "'group', t.is_group <> 0, "
        "'message_kind', t.message_kind, "
        "'attachment_count', t.attachment_count)"
    ),
    search_text=_search_concat(
        "t.subject",
        "t.body_text",
        "COALESCE(NULLIF(t.chat_name, ''), NULLIF(t.chat_key, ''))",
        _ANDROID_MESSAGE_ACTOR,
        "t.sender_address",
        "NULLIF(left(jsonb_path_query_array(t.parts, '$[*].file_name')::text, 1000), '[]')",
    ),
    where="t.message_kind <> 'system'",
    priority=(
        f"CASE WHEN t.is_from_me = 1 THEN {TIMELINE_PRIORITY_SELF} "
        "WHEN t.sender_address NOT LIKE '+%%' "
        f"  OR t.sender_address ~ '^\\+1{_TOLL_FREE_AREA_CODES}' "
        f"  OR t.sender_name ~ {_SERVICE_SENDER_NAME} "
        f"THEN {TIMELINE_PRIORITY_NOISE} "
        f"WHEN {_ANDROID_MESSAGE_SERVICE_BANNER} THEN {TIMELINE_PRIORITY_NOISE} "
        f"WHEN t.sender_name = '' AND t.body_text ~* {_SERVICE_TEXT_PATTERN} THEN {TIMELINE_PRIORITY_NOISE} "
        f"WHEN t.participant_count >= 10 THEN {TIMELINE_PRIORITY_CC} "
        f"ELSE {TIMELINE_PRIORITY_DIRECT} END"
    ),
)

_ANDROID_LOCATION = _simple_adapter(
    name="android_location", source="android_location", kind="location", source_table="android_location_samples",
    from_sql="@android_location_samples t", event_id="concat_ws('|', t.account, t.device, t.sample_id)",
    event_ts="t.measured_at", ingest_ts="t.synced_at", actor="t.device",
    title="'Approximate location'", snippet="concat(t.latitude, ', ', t.longitude, ' (accuracy ', t.accuracy_m, ' m)')",
    context="t.device", source_pk="jsonb_build_object('account', t.account, 'device', t.device, 'sample_id', t.sample_id)",
    metadata="jsonb_build_object('latitude', t.latitude, 'longitude', t.longitude, 'accuracy_m', t.accuracy_m, 'received_at', t.received_at, 'provider', t.provider)",
    search_text="concat('Approximate location ', t.device, ' ', t.latitude, ', ', t.longitude)",
    priority=TIMELINE_PRIORITY_NOISE,
)

# --- Android notifications -------------------------------------------------
#
# base_android_notifications.events holds every listener event; the timeline
# carries two kinds of them. `notification` is the first time each distinct
# content of a notification appeared (posted, or already showing when the
# listener connected): an update that changes the text is a new event, a
# re-post of the same text is not, and group summaries ("3 new messages") and
# empty shells stay in base_*. `opened` is a notification Zach tapped
# (Android's removal reason 1, REASON_CLICK), and is `self`.
#
# A notification's tier: an ongoing one (media, VPN, a foreground service) or
# one PDW's or Intelligence's app posted (copies of machinery already on the
# timeline) is `background`; a text from a service (short code, toll-free, a
# named service like HCB's bot) is `noise`; a message or call
# from one person is `direct`, from a group conversation `cc`; everything else
# -- app alerts, promotions, reminders -- is `noise`. A message notification
# often mirrors a row another source already has (Slack, Gmail, WhatsApp,
# texts from android_messages), so a captured notification never pages
# (notifications.py).
_ANDROID_NOTIFICATION_KEY = (
    "p.account = t.account AND p.device = t.device AND p.notification_key = t.notification_key"
)
_ANDROID_NOTIFICATION_FIRST_APPEARANCE = (
    "t.event_type IN ('posted', 'active') AND t.is_group_summary = 0 "
    "AND (t.title <> '' OR t.text <> '' OR t.big_text <> '' OR t.messages <> '[]'::jsonb) "
    "AND NOT EXISTS (SELECT 1 FROM @android_notification_events p "
    f"WHERE {_ANDROID_NOTIFICATION_KEY} AND p.content_sha256 = t.content_sha256 "
    "AND p.event_type IN ('posted', 'active') "
    "AND (p.event_at, p.event_id) < (t.event_at, t.event_id))"
)
_ANDROID_NOTIFICATION_COMMON = dict(
    source_table="android_notification_events",
    source="android_notifications",
    from_sql="@android_notification_events t",
    event_id="concat_ws('|', t.account, t.device, t.event_id)",
    ingest_ts="t.synced_at",
    # An app's day of notifications is the "conversation": timeline.context()
    # on a hit returns what else that app sent around it.
    context=(
        "concat_ws('|', t.device, t.package_name, "
        "to_char(t.posted_at AT TIME ZONE 'UTC', 'YYYY-MM-DD'))"
    ),
    source_pk=(
        "jsonb_build_object('account', t.account, 'device', t.device, 'event_id', t.event_id)"
    ),
    metadata=(
        "jsonb_build_object("
        "'device', t.device, "
        "'event_type', t.event_type, "
        "'package_name', t.package_name, "
        "'app_label', t.app_label, "
        "'channel_id', t.channel_id, "
        "'channel_name', t.channel_name, "
        "'category', t.category, "
        "'notification_key', t.notification_key, "
        "'conversation_title', t.conversation_title, "
        "'is_ongoing', t.is_ongoing <> 0, "
        "'importance', t.importance, "
        "'removal_reason_name', t.removal_reason_name)"
    ),
)
_ANDROID_NOTIFICATION_TEXT = (
    "t.app_label",
    "t.title",
    "t.text",
    "t.big_text",
    "t.sub_text",
    "t.summary_text",
    "t.conversation_title",
    # NULLIF: an empty list is no text, not the two characters "[]".
    "NULLIF(left(jsonb_path_query_array(t.messages, '$[*].text')::text, 4000), '[]')",
    "NULLIF(left(t.text_lines::text, 2000), '[]')",
)

# A text alert from a short code (3-6 digits, no country code), a toll-free
# number or a named service (_SERVICE_SENDER_NAME) is a service, not a person:
# apple_message and android_message file the same senders as noise, and the
# phone's alert for the same text read `direct` (sampled 2026-11-29). A
# messaging alert's title is its sender.
# The dialer titles a missed call "Missed call from +1 833-...": the number
# after that prefix is the sender.
_ANDROID_NOTIFICATION_SENDER = "regexp_replace(t.title, '^missed call from ', '', 'i')"
_ANDROID_NOTIFICATION_SENDER_DIGITS = "regexp_replace(t.title, '[^0-9]', '', 'g')"
_ANDROID_NOTIFICATION_AUTOMATED_SENDER = (
    f"(({_ANDROID_NOTIFICATION_SENDER} ~ '^[[:space:]0-9()+.-]+$' AND ("
    f"(t.title !~ '[+]' AND {_ANDROID_NOTIFICATION_SENDER_DIGITS} ~ '^[0-9]{{3,6}}$') "
    f"OR {_ANDROID_NOTIFICATION_SENDER_DIGITS} ~ '^1?{_TOLL_FREE_AREA_CODES}[0-9]{{7}}$')) "
    f"OR t.title ~ {_SERVICE_SENDER_NAME} "
    "OR t.title ~* '@rbm\\.goog$')"
)

# Apps whose alerts are copies of machinery already on the timeline: PDW's own
# (copies of timeline events, drawn as conversations since 2026-10-28) and
# Intelligence's (its agents' chat replies and workflow asks, which arrive as
# `msg` conversations and read `direct` until 2026-12-01; the agent sessions
# behind them are `background`).
_ANDROID_NOTIFICATION_MACHINERY_APP = (
    "(t.package_name LIKE 'com.zachlatta.pdw%%' "
    "OR t.package_name LIKE 'com.zachlatta.intelligence%%' "
    "OR t.package_name = 'sh.paseo')"
)

# System apps that post `msg`-category alerts with no person behind them,
# sampled in `direct` on 2026-12-01: Google Play services (Quick Share's
# "1 transfer complete"), and Android hiding a one-time code as "Sensitive
# notification content hidden", which shows no sender at all. Gemini's replies
# are a model's output, like an agent's, so they sit with the machinery. A
# Google Chat app in Gmail ("Google Drive (App)") relays a person's share or
# access request, as Gmail's own Drive-share mail does: cc, not direct.
_ANDROID_NOTIFICATION_SYSTEM_ALERT = (
    "(t.package_name IN ('android', 'com.android.systemui', 'com.google.android.gms') "
    "OR (t.package_name = 'org.telegram.messenger' AND t.title = 'Telegram') "
    "OR (t.title = '' AND t.text = 'Sensitive notification content hidden'))"
)
_ANDROID_NOTIFICATION_MODEL_REPLY = (
    "(t.package_name = 'com.google.android.googlequicksearchbox' AND t.channel_id LIKE 'gemini%%')"
)
_ANDROID_NOTIFICATION_CHAT_APP_RELAY = (
    "((t.package_name = 'com.google.android.gm' AND t.category IN ('msg', 'call', 'missed_call') "
    "AND t.title ~ '\\(App\\)$') "
    "OR (t.package_name = 'com.Slack' AND t.category IN ('msg', 'call', 'missed_call') "
    "AND t.title ~* '\\(bot\\)$'))"
)

_ANDROID_NOTIFICATION = _simple_adapter(
    name="android_notification",
    kind="notification",
    event_ts="t.posted_at",
    actor=(
        "CASE WHEN t.category IN ('msg', 'call', 'missed_call', 'email') AND t.title <> '' "
        "THEN t.title ELSE t.app_label END"
    ),
    title=(
        "concat_ws(': ', NULLIF(t.app_label, ''), "
        "COALESCE(NULLIF(t.title, ''), NULLIF(t.conversation_title, ''), left(t.text, 200)))"
    ),
    snippet=_snippet("COALESCE(NULLIF(t.big_text, ''), t.text)"),
    search_text=_search_concat(*_ANDROID_NOTIFICATION_TEXT),
    where=_ANDROID_NOTIFICATION_FIRST_APPEARANCE,
    priority=(
        f"CASE WHEN {_ANDROID_NOTIFICATION_MACHINERY_APP} OR {_ANDROID_NOTIFICATION_MODEL_REPLY} "
        f"THEN {TIMELINE_PRIORITY_BACKGROUND} "
        f"WHEN t.is_ongoing <> 0 THEN {TIMELINE_PRIORITY_NOISE} "
        f"WHEN t.category IN ('msg', 'call', 'missed_call') AND {_ANDROID_NOTIFICATION_AUTOMATED_SENDER} "
        f"THEN {TIMELINE_PRIORITY_NOISE} "
        f"WHEN {_ANDROID_NOTIFICATION_SYSTEM_ALERT} THEN {TIMELINE_PRIORITY_NOISE} "
        f"WHEN {_ANDROID_NOTIFICATION_CHAT_APP_RELAY} THEN {TIMELINE_PRIORITY_CC} "
        "WHEN t.category IN ('msg', 'call', 'missed_call') AND t.is_group_conversation <> 0 "
        f"THEN {TIMELINE_PRIORITY_CC} "
        f"WHEN t.category IN ('msg', 'call', 'missed_call') THEN {TIMELINE_PRIORITY_DIRECT} "
        f"ELSE {TIMELINE_PRIORITY_NOISE} END"
    ),
    **_ANDROID_NOTIFICATION_COMMON,
)

# What Zach did to a notification. Android's events log (event_source
# `system_log`) records a tap (`clicked`), an action button (`action_clicked`)
# and an expansion he made; the listener records the swipe (`removed`, reason
# 2 `cancel`), "Clear all" (3) and a snooze (18). A tap that also removed the
# notification is logged by both (a `clicked`, then a `removed` with reason 1
# a moment later): the `clicked` row is the event, and a reason-1 removal
# stands in only when no `clicked` row precedes it -- before the system-log
# tail ran, or while it was down. A system-log row carries only the
# notification's key, so the text comes from the listener's latest row for
# that notification (`n`), which is the row itself for a listener event.
_ANDROID_NOTIFICATION_LATEST_CONTENT = """@android_notification_events t
    LEFT JOIN LATERAL (
        SELECT p.app_label, p.title, p.text, p.big_text, p.sub_text, p.summary_text,
            p.conversation_title, p.messages, p.text_lines, p.actions, p.category,
            p.channel_id, p.channel_name, p.importance, p.is_ongoing
        FROM @android_notification_events p
        WHERE p.account = t.account AND p.device = t.device
          AND p.notification_key = t.notification_key
          AND p.event_source <> 'system_log'
          AND p.event_at <= t.event_at + interval '5 seconds'
        ORDER BY p.event_at DESC
        LIMIT 1
    ) n ON TRUE"""
_ANDROID_NOTIFICATION_ACT_LABEL = (
    "concat_ws(': ', COALESCE(NULLIF(n.app_label, ''), t.package_name), "
    "COALESCE(NULLIF(n.title, ''), NULLIF(n.conversation_title, ''), left(n.text, 200)))"
)
_ANDROID_NOTIFICATION_ACT_TEXT = tuple(
    expression.replace("t.", "n.") for expression in _ANDROID_NOTIFICATION_TEXT
)
_ANDROID_NOTIFICATION_ACT_COMMON = dict(
    _ANDROID_NOTIFICATION_COMMON,
    from_sql=_ANDROID_NOTIFICATION_LATEST_CONTENT,
    actor="'me'",
    snippet=_snippet("COALESCE(NULLIF(n.big_text, ''), n.text)"),
    search_text=_search_concat(*_ANDROID_NOTIFICATION_ACT_TEXT),
    priority=TIMELINE_PRIORITY_SELF,
    metadata=(
        "jsonb_build_object("
        "'device', t.device, "
        "'event_type', t.event_type, "
        "'event_source', t.event_source, "
        "'package_name', t.package_name, "
        "'app_label', n.app_label, "
        "'channel_id', n.channel_id, "
        "'channel_name', n.channel_name, "
        "'category', n.category, "
        "'notification_key', t.notification_key, "
        "'conversation_title', n.conversation_title, "
        "'importance', n.importance, "
        "'removal_reason_name', t.removal_reason_name, "
        "'lifespan_ms', t.lifespan_ms, "
        "'exposure_ms', t.exposure_ms)"
    ),
    # The listener's row for a notification can land after the system-log
    # row that names it; a refresh picks up the text then.
    refresh_hours=2.0,
)

_ANDROID_NOTIFICATION_OPENED = _simple_adapter(
    name="android_notification_opened",
    kind="opened",
    event_ts="t.event_at",
    title=f"concat('Opened: ', {_ANDROID_NOTIFICATION_ACT_LABEL})",
    where=(
        "(t.event_type = 'clicked' AND t.event_source = 'system_log') "
        "OR (t.event_type = 'removed' AND t.removal_reason = 1 "
        "AND t.event_source <> 'system_log' "
        "AND NOT EXISTS (SELECT 1 FROM @android_notification_events c "
        "WHERE c.account = t.account AND c.device = t.device "
        "AND c.notification_key = t.notification_key AND c.event_type = 'clicked' "
        "AND c.event_at BETWEEN t.event_at - interval '10 seconds' AND t.event_at))"
    ),
    **_ANDROID_NOTIFICATION_ACT_COMMON,
)

_ANDROID_NOTIFICATION_ACTION = _simple_adapter(
    name="android_notification_action",
    kind="notification_action",
    event_ts="t.event_at",
    title=(
        "concat(CASE "
        "WHEN t.event_type = 'action_clicked' THEN concat('Pressed ', "
        "COALESCE('\"' || (n.actions->>(t.action_index::int)) || '\"', 'a button'), ' on: ') "
        "WHEN t.event_type = 'expansion' THEN 'Expanded: ' "
        "WHEN t.removal_reason = 18 THEN 'Snoozed: ' "
        "WHEN t.removal_reason = 3 THEN 'Cleared all: ' "
        "ELSE 'Dismissed: ' END, "
        f"{_ANDROID_NOTIFICATION_ACT_LABEL})"
    ),
    where=(
        "(t.event_source = 'system_log' AND (t.event_type = 'action_clicked' "
        # raw_json numbers arrive as 1.0; jsonb compares them by value.
        "OR (t.event_type = 'expansion' AND t.raw_json->'user_action' = '1'::jsonb "
        "AND t.raw_json->'expanded' = '1'::jsonb))) "
        # A group's summary goes with its last child: not a separate act.
        "OR (t.event_source <> 'system_log' AND t.event_type = 'removed' "
        "AND t.removal_reason IN (2, 3, 18) AND t.is_group_summary = 0)"
    ),
    **_ANDROID_NOTIFICATION_ACT_COMMON,
)

# --- Feed tab (personal_data_warehouse/feed.py) ------------------------------
#
# base_feed.events is the phone's and web page's engagement log for the cards agents push.
# Only the deliberate acts are timeline events -- opening a card, sharing it,
# saving it for later, dismissing it -- and they are `self`: Zach did them. Impressions, dwell and
# sessions are telemetry (thousands a week) and are read through
# marts_feed.item_engagement instead. The context is the feed session, so
# timeline.context() on a like returns what else he opened in that sitting.
_FEED_ENGAGEMENT = _simple_adapter(
    name="feed_engagement",
    source_table="feed_events",
    source="feed",
    kind="engagement",
    from_sql="@feed_events t LEFT JOIN @feed_items i ON i.item_id = t.item_id",
    event_id="t.event_id",
    event_ts="t.occurred_at",
    ingest_ts="t.received_at",
    actor="'me'",
    title=(
        "concat(CASE t.event_type WHEN 'open' THEN 'Opened: ' WHEN 'share' THEN 'Shared: ' WHEN 'save' THEN 'Saved for later: ' WHEN 'like' THEN 'Liked: ' ELSE 'Dismissed: ' END, "
        "COALESCE(NULLIF(i.title, ''), i.url, t.item_id))"
    ),
    snippet=_snippet("concat_ws(' · ', NULLIF(i.source, ''), NULLIF(i.site, ''), NULLIF(i.url, ''))"),
    context="t.session_id",
    source_pk="jsonb_build_object('event_id', t.event_id)",
    metadata=(
        "jsonb_build_object('event_type', t.event_type, 'item_id', t.item_id, "
        "'feed_source', i.source, 'url', COALESCE(NULLIF(t.metadata->>'url', ''), i.url), "
        "'reason', t.metadata->>'reason', "
        "'mode', t.metadata->>'mode')"
    ),
    search_text=_search_concat("i.title", "left(i.body, 2000)", "i.site", "i.author", "i.source"),
    where="t.event_type IN ('open', 'dismiss', 'share', 'save', 'like')",
    priority=TIMELINE_PRIORITY_SELF,
)

_COMMA_DRIVE = _simple_adapter(
    name="comma_drive",
    source_table="comma_routes",
    source="comma",
    kind="drive",
    from_sql="@comma_routes t",
    event_id="concat_ws('|', t.account, t.dongle_id, t.route_name)",
    event_ts="t.start_at",
    end_ts="t.end_at",
    ingest_ts="t.synced_at",
    actor="'me'",
    title=(
        "concat('Drove ', round(t.distance_miles::numeric, 1)::text, ' mi in ', "
        "round(extract(epoch FROM (t.end_at - t.start_at)) / 60)::text, ' min')"
    ),
    snippet=(
        "concat_ws(', ', NULLIF(btrim(concat_ws(' ', t.car_make, t.car_platform)), ''), "
        "NULLIF(btrim(concat_ws(' ', 'openpilot', t.git_branch, t.openpilot_version)), 'openpilot'), "
        "CASE WHEN t.has_gps = 1 THEN concat('from ', round(t.start_lat::numeric, 4)::text, ',', "
        "round(t.start_lng::numeric, 4)::text, ' to ', round(t.end_lat::numeric, 4)::text, ',', "
        "round(t.end_lng::numeric, 4)::text) END)"
    ),
    context="t.dongle_id",
    source_pk="jsonb_build_object('account', t.account, 'dongle_id', t.dongle_id, 'route_name', t.route_name)",
    metadata=(
        "jsonb_build_object("
        "'distance_miles', t.distance_miles, "
        "'car_platform', t.car_platform, "
        "'has_gps', t.has_gps, "
        "'start_lat', t.start_lat, 'start_lng', t.start_lng, "
        "'end_lat', t.end_lat, 'end_lng', t.end_lng, "
        "'segment_count', t.segment_count)"
    ),
    # A drive in his car is an act Zach took, like a workout the strap recorded;
    # comma cannot say who was at the wheel.
    priority=TIMELINE_PRIORITY_SELF,
)

_RESIDEO_THERMOSTAT_READING = _simple_adapter(
    name="resideo_thermostat_reading",
    source_table="resideo_thermostat_readings",
    source="resideo",
    kind="thermostat_reading",
    from_sql="@resideo_thermostat_readings t",
    event_id=(
        "concat_ws('|', t.account, t.device_id, "
        "to_char(t.observed_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"'))"
    ),
    event_ts="t.observed_at",
    ingest_ts="t.synced_at",
    actor="''",
    title="concat(COALESCE(NULLIF(t.name, ''), 'Thermostat'), ' ', t.indoor_temperature::text, '°', t.temperature_units)",
    snippet=(
        "concat('Inside ', t.indoor_temperature::text, ', heat to ', t.heat_setpoint::text, "
        "', cool to ', t.cool_setpoint::text, ', mode ', t.system_mode, ', running ', t.operation_mode, "
        "', hold ', t.setpoint_status, "
        "CASE WHEN t.indoor_humidity > 0 THEN concat(', humidity ', t.indoor_humidity::text, '%%') END)"
    ),
    context="t.device_id",
    source_pk=(
        "jsonb_build_object('account', t.account, 'device_id', t.device_id, "
        "'observed_at', to_char(t.observed_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"'))"
    ),
    metadata=(
        "jsonb_build_object("
        "'indoor_temperature', t.indoor_temperature, "
        "'heat_setpoint', t.heat_setpoint, "
        "'cool_setpoint', t.cool_setpoint, "
        "'system_mode', t.system_mode, "
        "'operation_mode', t.operation_mode, "
        "'setpoint_status', t.setpoint_status, "
        "'is_online', t.is_online)"
    ),
    # A reading from a device: nothing here says who moved a setpoint, and a
    # reviewed change already has its own mutation_requests event.
    priority="'noise'",
)

_HACKER_NEWS_ITEM = _simple_adapter(
    name="hacker_news_item",
    source_table="hacker_news_items",
    source="hacker_news",
    kind="hn_item",
    # The root story rides along so a comment can be titled by the discussion
    # it belongs to; `account` is the HN username, which is what makes the
    # self/direct decision below a plain column comparison.
    from_sql=(
        "@hacker_news_items t "
        "LEFT JOIN @hacker_news_items r "
        "ON r.account = t.account AND r.item_id = t.root_story_id"
    ),
    event_id="concat_ws('|', t.account, t.item_id)",
    event_ts=_real_ts("t.posted_at", "t.first_seen_at", "t.synced_at"),
    ingest_ts="t.synced_at",
    actor="t.author",
    title=(
        "CASE WHEN t.item_type = 'comment' "
        "THEN concat('Re: ', COALESCE(NULLIF(r.title, ''), 'HN discussion')) "
        "ELSE concat('HN: ', COALESCE(NULLIF(t.title, ''), t.item_type)) END"
    ),
    snippet=_snippet("CASE WHEN t.body_text <> '' THEN t.body_text ELSE t.url END"),
    # The whole discussion is one conversation: keying context by the root
    # story makes the generic (source, context) walk return the thread.
    context="t.root_story_id",
    source_pk="jsonb_build_object('account', t.account, 'item_id', t.item_id)",
    metadata=(
        "jsonb_build_object("
        "'item_type', t.item_type, "
        "'score', t.score, "
        "'descendants', t.descendants, "
        "'url', t.url, "
        "'parent_id', t.parent_id, "
        "'root_story_id', t.root_story_id, "
        "'is_dead', t.is_dead <> 0, "
        "'is_deleted', t.is_deleted <> 0, "
        "'relations', COALESCE((SELECT array_agg(u.relation ORDER BY u.relation) "
        "FROM @hacker_news_user_items u WHERE u.account = t.account AND u.item_id = t.item_id "
        f"AND u.removed_at <= {_EPOCH}), ARRAY[]::text[]))"
    ),
    search_text=_search_concat("t.title", "t.body_text", "t.url", "t.author"),
    # self: Zach wrote it, or acted on it (upvote, favorite, hide -- an action
    # he took, the same rule that keeps a card purchase at self). direct: a
    # reply to one of his items, which is a real person answering him. noise:
    # everything else in the thread. It was `cc` until 2026-09-20, and because
    # the push trigger fires on direct + cc, a thread Zach upvoted once paged
    # him for every comment under it: 17,908 HN pushes in one week against 62
    # from every other source. Nobody in the rest of a thread is talking to
    # him; cc is for real people he is actually peripheral to.
    priority=(
        "CASE "
        "WHEN t.author = t.account THEN 'self' "
        "WHEN EXISTS (SELECT 1 FROM @hacker_news_user_items u "
        "WHERE u.account = t.account AND u.item_id = t.item_id "
        f"AND u.removed_at <= {_EPOCH}) THEN 'self' "
        "WHEN EXISTS (SELECT 1 FROM @hacker_news_items p "
        "WHERE p.account = t.account AND p.item_id = t.parent_id "
        "AND p.author = t.account) THEN 'direct' "
        "ELSE 'noise' END"
    ),
)

# --- X (Twitter) ----------------------------------------------------------------
# `account` is Zach's handle, lowercased by the reader; handles are
# case-insensitive on X, so the author comparison lowers it too.
_X_SELF = "lower(t.author_screen_name) = t.account"
_X_RELATION = (
    "EXISTS (SELECT 1 FROM @x_user_posts u WHERE u.account = t.account "
    "AND u.post_id = t.post_id AND u.relation IN ({relations}))"
)
_X_MENTIONED = _X_RELATION.format(relations="'mentioned'")
_X_ACTED_ON = _X_RELATION.format(relations="'liked', 'bookmarked'")
_X_QUOTES_SELF = (
    "(t.quoted_post_id <> '' AND EXISTS ("
    "SELECT 1 FROM @x_posts q WHERE q.account = t.account "
    "AND q.post_id = t.quoted_post_id AND lower(q.author_screen_name) = q.account))"
)

_X_POST = _simple_adapter(
    name="x_post",
    source_table="x_posts",
    source="x",
    kind="post",
    from_sql="@x_posts t",
    event_id="concat_ws('|', t.account, t.post_id)",
    event_ts="t.created_at",
    ingest_ts="t.synced_at",
    actor="concat('@', t.author_screen_name)",
    title=(
        "CASE WHEN t.is_retweet <> 0 THEN concat('X: @', t.author_screen_name, ' reposted') "
        "WHEN t.in_reply_to_post_id <> '' "
        "THEN concat('X: @', t.author_screen_name, ' replied to @', t.in_reply_to_screen_name) "
        "ELSE concat('X: @', t.author_screen_name) END"
    ),
    snippet=_snippet("t.text"),
    # The thread is one conversation: keying context by the root post makes
    # the generic (source, context) walk return the thread around a hit.
    context="t.conversation_id",
    source_pk="jsonb_build_object('account', t.account, 'post_id', t.post_id)",
    # No engagement counts: metadata is part of the content guard, and a view
    # count moves on every read, so carrying it would rewrite the row (and
    # bump seq) every run. The counts stay in base_x.posts.
    metadata=(
        "jsonb_build_object("
        "'post_kind', CASE WHEN t.is_retweet <> 0 THEN 'repost' "
        "WHEN t.in_reply_to_post_id <> '' THEN 'reply' "
        "WHEN t.is_quote <> 0 THEN 'quote' ELSE 'post' END, "
        "'url', t.url, "
        "'author_name', t.author_name, "
        "'in_reply_to_post_id', t.in_reply_to_post_id, "
        "'quoted_post_id', t.quoted_post_id, "
        "'retweeted_post_id', t.retweeted_post_id, "
        "'relations', COALESCE((SELECT array_agg(u.relation ORDER BY u.relation) "
        "FROM @x_user_posts u WHERE u.account = t.account AND u.post_id = t.post_id), "
        "ARRAY[]::text[]))"
    ),
    search_text=_search_concat("t.text", "t.author_screen_name", "t.author_name"),
    # self: Zach wrote it (a post, reply or repost). direct: someone else
    # addressed him -- a reply to him, an @-mention, or a post X filed under
    # his Mentions. self again: he liked or bookmarked someone else's post (an
    # action he took, the rule that keeps an HN upvote at self). cc: a quote of
    # one of his posts with no @-mention, which is people talking about him in
    # public, not to him (labeled 2026-12-02: a widely quoted post filled the
    # sample with them, all `direct`). noise: the context that rode along
    # (the post he replied to, quoted or reposted); nobody in it is talking to
    # him.
    priority=(
        "CASE "
        f"WHEN {_X_SELF} THEN 'self' "
        "WHEN lower(t.in_reply_to_screen_name) = t.account OR t.mentions_account <> 0 "
        f"OR {_X_MENTIONED} THEN 'direct' "
        f"WHEN {_X_ACTED_ON} THEN 'self' "
        f"WHEN {_X_QUOTES_SELF} THEN 'cc' "
        "ELSE 'noise' END"
    ),
)

_X_NOTIFICATION = _simple_adapter(
    name="x_notification",
    source_table="x_notifications",
    source="x",
    kind="notification",
    from_sql="@x_notifications t",
    # TimelineTweet entries on the notifications tab already land in base_x.posts
    # and are emitted by x_post, and reposts are emitted per person by
    # x_post_engagement, so skip both here to avoid duplicate timeline rows.
    where="t.is_tweet_entry = 0 AND t.interaction_type <> 'repost'",
    event_id="concat_ws('|', t.account, t.notification_id)",
    event_ts="t.occurred_at",
    ingest_ts="t.synced_at",
    actor=(
        "CASE WHEN t.primary_actor_screen_name <> '' THEN concat('@', t.primary_actor_screen_name) "
        "ELSE t.primary_actor_name END"
    ),
    title=(
        "CASE WHEN t.message <> '' THEN concat('X: ', left(t.message, 120)) "
        "ELSE concat('X: ', t.interaction_type) END"
    ),
    snippet=_snippet("t.message"),
    context=(
        "CASE WHEN t.target_post_id <> '' THEN t.target_post_id "
        "ELSE concat('x_notifications:', t.account) END"
    ),
    source_pk="jsonb_build_object('account', t.account, 'notification_id', t.notification_id)",
    metadata=(
        "jsonb_build_object("
        "'interaction_type', t.interaction_type, "
        "'notification_icon', t.notification_icon, "
        "'primary_actor_user_id', t.primary_actor_user_id, "
        "'primary_actor_screen_name', t.primary_actor_screen_name, "
        "'actor_count', t.actor_count, "
        "'target_post_id', t.target_post_id)"
    ),
    search_text=_search_concat(
        "t.message", "t.primary_actor_screen_name", "t.primary_actor_name", "t.interaction_type"
    ),
    # direct: replies, mentions, and quotes aimed at Zach. cc: likes, reposts,
    # and follows (real-people interactions with his account, visible in
    # self,direct,cc without paging him). noise: X system notices / recommendations.
    priority=(
        "CASE "
        "WHEN t.interaction_type IN ('reply', 'mention') THEN 'direct' "
        # A quote is people talking about him in public, as x_post files it.
        "WHEN t.interaction_type IN ('like', 'repost', 'follow', 'quote') THEN 'cc' "
        "ELSE 'noise' END"
    ),
)

_X_FOLLOWER_EVENT = _simple_adapter(
    name="x_follower_event",
    source_table="x_follower_events",
    source="x",
    kind="follower_event",
    from_sql="@x_follower_events t",
    # Keep the initial baseline sweep out of timeline.events so day-1 backfill
    # does not emit thousands of rows; all followers remain in base_x.followers.
    where="t.is_initial_snapshot = 0",
    event_id="concat_ws('|', t.account, t.event_id)",
    event_ts="t.occurred_at",
    ingest_ts="t.synced_at",
    actor=(
        "CASE WHEN t.screen_name <> '' THEN concat('@', t.screen_name) "
        "ELSE t.name END"
    ),
    title=(
        "CASE WHEN t.event_type = 'unfollowed' "
        "THEN concat('X: @', COALESCE(NULLIF(t.screen_name, ''), t.follower_user_id), ' unfollowed you') "
        "ELSE concat('X: @', COALESCE(NULLIF(t.screen_name, ''), t.follower_user_id), ' followed you') END"
    ),
    snippet=(
        "CASE WHEN t.name <> '' THEN concat(t.name, ' (@', t.screen_name, ') ', t.event_type) "
        "ELSE concat('@', COALESCE(NULLIF(t.screen_name, ''), t.follower_user_id), ' ', t.event_type) END"
    ),
    context="concat('x_followers:', t.account)",
    source_pk="jsonb_build_object('account', t.account, 'event_id', t.event_id)",
    metadata=(
        "jsonb_build_object("
        "'event_type', t.event_type, "
        "'follower_user_id', t.follower_user_id, "
        "'screen_name', t.screen_name, "
        "'name', t.name, "
        "'sweep_id', t.sweep_id)"
    ),
    search_text=_search_concat("t.screen_name", "t.name", "t.event_type"),
    priority="'cc'",
)

_X_POST_ENGAGEMENT = _simple_adapter(
    name="x_post_engagement",
    source_table="x_post_engagements",
    source="x",
    kind="post_engagement",
    from_sql="@x_post_engagements t LEFT JOIN @x_posts p ON p.account = t.account AND p.post_id = t.post_id",
    # Only non-initial-snapshot reposts reach timeline.events here, one row per
    # person (X groups and truncates repost notifications, which x_notification
    # therefore skips; initial historical Retweeters walks of posts >7 days old
    # carry is_initial_snapshot = 1 so old reposts stay in base_x without
    # flooding today's timeline). Quotes and replies are already on the timeline:
    # the quote/reply tweet via x_post, and a non-tweet quote/reply notification
    # via x_notification. Likes stay in base_x.post_engagements + grouped
    # x_notification so a viral post's hundreds of likes do not flood the timeline.
    where="t.engagement_type = 'repost' AND t.is_initial_snapshot = 0",
    event_id="concat_ws('|', t.account, t.post_id, t.actor_user_id, t.engagement_type)",
    event_ts=_real_ts("t.occurred_at", "t.first_seen_at", "t.synced_at"),
    ingest_ts="t.synced_at",
    actor=(
        "CASE WHEN t.actor_screen_name <> '' THEN concat('@', t.actor_screen_name) "
        "WHEN t.actor_name <> '' THEN t.actor_name "
        "ELSE t.actor_user_id END"
    ),
    title=(
        "concat('X: ', "
        "CASE WHEN t.actor_screen_name <> '' THEN concat('@', t.actor_screen_name) "
        "WHEN t.actor_name <> '' THEN t.actor_name ELSE t.actor_user_id END, "
        "' reposted your post')"
    ),
    snippet=(
        "CASE WHEN COALESCE(p.text, '') <> '' THEN concat("
        "CASE WHEN t.actor_name <> '' AND t.actor_screen_name <> '' "
        "THEN concat(t.actor_name, ' (@', t.actor_screen_name, ')') "
        "WHEN t.actor_screen_name <> '' THEN concat('@', t.actor_screen_name) "
        "WHEN t.actor_name <> '' THEN t.actor_name ELSE t.actor_user_id END, "
        "' ', t.engagement_type, ': ', left(p.text, 160)) "
        "ELSE concat("
        "CASE WHEN t.actor_name <> '' AND t.actor_screen_name <> '' "
        "THEN concat(t.actor_name, ' (@', t.actor_screen_name, ')') "
        "WHEN t.actor_screen_name <> '' THEN concat('@', t.actor_screen_name) "
        "WHEN t.actor_name <> '' THEN t.actor_name ELSE t.actor_user_id END, "
        "' ', t.engagement_type, ' on post ', t.post_id) END"
    ),
    context="t.post_id",
    source_pk=(
        "jsonb_build_object("
        "'account', t.account, "
        "'post_id', t.post_id, "
        "'actor_user_id', t.actor_user_id, "
        "'engagement_type', t.engagement_type)"
    ),
    metadata=(
        "jsonb_build_object("
        "'post_id', t.post_id, "
        "'engagement_type', t.engagement_type, "
        "'actor_user_id', t.actor_user_id, "
        "'actor_screen_name', t.actor_screen_name, "
        "'actor_name', t.actor_name, "
        "'engagement_post_id', t.engagement_post_id, "
        "'source_method', t.source_method)"
    ),
    search_text=_search_concat(
        "t.actor_screen_name", "t.actor_name", "t.engagement_type", "COALESCE(p.text, '')"
    ),
    priority="'cc'",
)

# --- GitHub ---------------------------------------------------------------------
# `account` is Zach's GitHub login. Logins are case-insensitive on GitHub, so
# every comparison lowers both sides.
_GH_SELF = "lower(t.author_login) = lower(t.account)"
_GH_BOT = "(t.author_type = 'Bot' OR t.author_login LIKE '%%[bot]')"
_GH_MENTIONS = "t.body ~* ('(^|[^a-z0-9-])@' || t.account || '($|[^a-z0-9-])')"
_GH_OWNS_REPO = "lower(split_part(t.repo, '/', 1)) = lower(t.account)"

_GITHUB_COMMIT = _simple_adapter(
    name="github_commit",
    source_table="github_commits",
    source="github",
    kind="commit",
    from_sql="@github_commits t",
    event_id="concat_ws('|', t.account, t.repo, t.sha)",
    event_ts=_real_ts("t.authored_at", "t.committed_at", "t.synced_at"),
    ingest_ts="t.synced_at",
    actor="t.author_login",
    title="concat('Commit to ', t.repo, ': ', split_part(t.message, E'\\n', 1))",
    snippet=_snippet("t.message"),
    context="t.repo",
    source_pk="jsonb_build_object('account', t.account, 'repo', t.repo, 'sha', t.sha)",
    metadata="jsonb_build_object('subtype', 'commit', 'url', t.html_url, 'sha', t.sha, 'repo', t.repo)",
    search_text=_search_concat("t.repo", "t.message", "t.sha"),
    # Commit search answers author:<login>, so this is his act; the guard only
    # keeps a mis-attributed row from claiming to be.
    priority=f"CASE WHEN lower(t.author_login) = lower(t.account) THEN {TIMELINE_PRIORITY_SELF} ELSE {TIMELINE_PRIORITY_NOISE} END",
)

_GITHUB_ISSUE = _simple_adapter(
    name="github_issue",
    source_table="github_issues",
    source="github",
    kind="issue",
    from_sql="@github_issues t",
    event_id="concat_ws('|', t.account, t.issue_id)",
    event_ts=_real_ts("t.created_at", "t.updated_at", "t.synced_at"),
    ingest_ts="t.synced_at",
    actor="t.author_login",
    title=(
        "concat(CASE WHEN t.is_pull_request = 1 THEN 'PR ' ELSE 'Issue ' END, "
        "t.repo, '#', t.issue_number, ': ', t.title)"
    ),
    snippet=_snippet("t.body"),
    # repo#number is the conversation: the generic (source, context) walk
    # returns the issue with every comment and review under it.
    context="concat(t.repo, '#', t.issue_number)",
    source_pk="jsonb_build_object('account', t.account, 'issue_id', t.issue_id)",
    metadata=(
        "jsonb_build_object("
        "'subtype', CASE WHEN t.is_pull_request = 1 THEN 'pull_request' ELSE 'issue' END, "
        "'state', t.issue_state, "
        f"'merged', t.merged_at > {_EPOCH}, "
        "'url', t.html_url, 'repo', t.repo, 'number', t.issue_number, "
        "'labels', to_jsonb(t.label_names))"
    ),
    search_text=_search_concat("t.title", "t.body", "concat(t.repo, '#', t.issue_number)", "t.author_login"),
    # self: he opened it. direct: a person opened it AT him -- assigned him,
    # mentioned him, or filed it in one of his own repositories. Everything
    # else he is involved in only through a later comment, which is where his
    # involvement shows up on the timeline, so the opening post is noise.
    priority=(
        "CASE "
        f"WHEN {_GH_SELF} THEN {TIMELINE_PRIORITY_SELF} "
        f"WHEN {_GH_BOT} THEN {TIMELINE_PRIORITY_NOISE} "
        "WHEN lower(t.account) = ANY (SELECT lower(a) FROM unnest(t.assignee_logins) a) "
        f"OR {_GH_MENTIONS} OR {_GH_OWNS_REPO} THEN {TIMELINE_PRIORITY_DIRECT} "
        f"ELSE {TIMELINE_PRIORITY_NOISE} END"
    ),
)

_GITHUB_COMMENT = _simple_adapter(
    name="github_comment",
    source_table="github_comments",
    source="github",
    kind="comment",
    from_sql=(
        "@github_comments t "
        "LEFT JOIN @github_issues i ON i.account = t.account AND i.issue_id = t.issue_id"
    ),
    event_id="concat_ws('|', t.account, t.comment_kind, t.comment_id)",
    event_ts=_real_ts("t.created_at", "t.updated_at", "t.synced_at"),
    ingest_ts="t.synced_at",
    actor="t.author_login",
    title=(
        "concat("
        "CASE WHEN t.comment_kind = 'review' THEN "
        "CASE t.review_state WHEN 'APPROVED' THEN 'Approved ' "
        "WHEN 'CHANGES_REQUESTED' THEN 'Requested changes on ' ELSE 'Reviewed ' END "
        "WHEN t.comment_kind = 'review_comment' THEN 'Review comment on ' "
        "ELSE 'Comment on ' END, "
        "t.repo, '#', t.issue_number, "
        "CASE WHEN COALESCE(i.title, '') <> '' THEN concat(': ', i.title) ELSE '' END)"
    ),
    snippet=_snippet("CASE WHEN t.body <> '' THEN t.body ELSE lower(t.review_state) END"),
    context="concat(t.repo, '#', t.issue_number)",
    source_pk="jsonb_build_object('account', t.account, 'comment_kind', t.comment_kind, 'comment_id', t.comment_id)",
    metadata=(
        "jsonb_build_object("
        "'subtype', t.comment_kind, 'review_state', t.review_state, 'path', t.path, "
        "'url', t.html_url, 'repo', t.repo, 'number', t.issue_number, "
        "'is_pull_request', COALESCE(i.is_pull_request, 0) = 1)"
    ),
    search_text=_search_concat(
        "COALESCE(i.title, '')", "t.body", "concat(t.repo, '#', t.issue_number)", "t.author_login"
    ),
    # A COMMENTED review with no body is only the envelope GitHub wraps
    # inline review comments in; the comments themselves are their own rows.
    where="NOT (t.comment_kind = 'review' AND t.body = '' AND t.review_state IN ('COMMENTED', 'PENDING'))",
    # self: he wrote it. direct: someone answering HIM -- on his issue or PR,
    # @-mentioning him, or replying to his inline review comment. cc: a
    # person in a thread he was active in during the 30 days before, or in a
    # repository he owns. noise: bots and the rest of a thread he touched once
    # long ago (an old hackclub issue he commented on in 2017 is not his
    # conversation today).
    priority=(
        "CASE "
        f"WHEN {_GH_SELF} THEN {TIMELINE_PRIORITY_SELF} "
        f"WHEN {_GH_BOT} THEN {TIMELINE_PRIORITY_NOISE} "
        "WHEN lower(COALESCE(i.author_login, '')) = lower(t.account) "
        f"OR {_GH_MENTIONS} "
        "OR (t.in_reply_to_id <> '' AND EXISTS (SELECT 1 FROM @github_comments p "
        "WHERE p.account = t.account AND p.comment_kind = t.comment_kind "
        "AND p.comment_id = t.in_reply_to_id AND lower(p.author_login) = lower(t.account))) "
        f"THEN {TIMELINE_PRIORITY_DIRECT} "
        "WHEN EXISTS (SELECT 1 FROM @github_comments z "
        "WHERE z.account = t.account AND z.repo = t.repo AND z.issue_number = t.issue_number "
        "AND lower(z.author_login) = lower(t.account) "
        "AND z.created_at BETWEEN t.created_at - interval '30 days' AND t.created_at) "
        f"OR {_GH_OWNS_REPO} THEN {TIMELINE_PRIORITY_CC} "
        f"ELSE {TIMELINE_PRIORITY_NOISE} END"
    ),
)

# Only the acts nothing else records: commits, issues, PRs and comments arrive
# through search with full history, so their feed events would be duplicates.
_GITHUB_EVENT_TYPES_SQL = (
    "(t.event_type IN ('WatchEvent', 'ForkEvent', 'ReleaseEvent', 'PublicEvent') "
    "OR (t.event_type = 'CreateEvent' AND t.payload_json->'payload'->>'ref_type' = 'repository'))"
)

_GITHUB_EVENT = _simple_adapter(
    name="github_event",
    source_table="github_events",
    source="github",
    kind="activity",
    from_sql="@github_events t",
    event_id="concat_ws('|', t.account, t.event_id)",
    event_ts=_real_ts("t.created_at", "t.synced_at"),
    ingest_ts="t.synced_at",
    actor="t.actor_login",
    title=(
        "CASE t.event_type "
        "WHEN 'WatchEvent' THEN concat('Starred ', t.repo) "
        "WHEN 'ForkEvent' THEN concat('Forked ', t.repo) "
        "WHEN 'ReleaseEvent' THEN concat('Released ', t.repo, ' ', "
        "COALESCE(NULLIF(t.payload_json->'payload'->'release'->>'name', ''), "
        "t.payload_json->'payload'->'release'->>'tag_name', '')) "
        "WHEN 'PublicEvent' THEN concat('Made ', t.repo, ' public') "
        "ELSE concat('Created repository ', t.repo) END"
    ),
    snippet=_snippet(
        "COALESCE(NULLIF(t.payload_json->'payload'->'release'->>'body', ''), "
        "t.payload_json->'payload'->>'description', '')"
    ),
    context="t.repo",
    source_pk="jsonb_build_object('account', t.account, 'event_id', t.event_id)",
    metadata="jsonb_build_object('subtype', t.event_type, 'repo', t.repo, 'is_public', t.is_public = 1)",
    search_text=_search_concat("t.repo", "t.event_type"),
    where=_GITHUB_EVENT_TYPES_SQL,
    priority=f"CASE WHEN lower(t.actor_login) = lower(t.account) THEN {TIMELINE_PRIORITY_SELF} ELSE {TIMELINE_PRIORITY_NOISE} END",
)

_INTELLIGENCE_BOT_MESSAGE = _simple_adapter(
    name="intelligence_bot_message",
    source_table="intelligence_bot_messages",
    source="intelligence",
    kind="bot_message",
    from_sql=(
        "@intelligence_bot_messages t "
        "LEFT JOIN @intelligence_bots b "
        "ON b.account = t.account AND b.bot_id = t.bot_id"
    ),
    event_id="concat_ws('|', t.account, t.message_id::text)",
    event_ts=_real_ts("t.created_at", "t.ingested_at"),
    ingest_ts="t.ingested_at",
    actor="COALESCE(NULLIF(t.author, ''), NULLIF(b.slug, ''), t.role)",
    title=(
        "CASE WHEN t.role = 'user' "
        "THEN concat('Message to ', COALESCE(NULLIF(b.slug, ''), t.bot_id)) "
        "ELSE concat(COALESCE(NULLIF(b.slug, ''), t.bot_id), ' reply') END"
    ),
    snippet=_snippet("t.body"),
    context="concat_ws('|', 'intelligence_bot', COALESCE(NULLIF(b.slug, ''), t.bot_id), t.thread_id)",
    source_pk="jsonb_build_object('account', t.account, 'message_id', t.message_id)",
    metadata=(
        "jsonb_build_object("
        "'bot_id', t.bot_id, 'bot_slug', COALESCE(b.slug, ''), "
        "'thread_id', t.thread_id, 'turn_id', t.turn_id, "
        "'role', t.role, 'origin_class', t.origin_class)"
    ),
    search_text=_search_concat("COALESCE(b.slug, '')", "COALESCE(b.name, '')", "t.body"),
    priority=(
        f"CASE WHEN t.role = 'user' AND t.origin_class = 'owner' "
        f"THEN {TIMELINE_PRIORITY_SELF} ELSE {TIMELINE_PRIORITY_BACKGROUND} END"
    ),
)

# Intelligence Channels: one row per message. The topic's title and the channel's
# slug are part of the row, so a renamed or late topic re-emits its messages
# (the content guard keeps the ones that read the same unchanged).
_INTELLIGENCE_COMMS_MESSAGE = _simple_adapter(
    name="intelligence_comms_message",
    source_table="intelligence_comms_messages",
    source="intelligence",
    kind="channel_message",
    from_sql=(
        "@intelligence_comms_messages t "
        "LEFT JOIN @intelligence_comms_topics tp "
        "ON tp.account = t.account AND tp.topic_id = t.topic_id "
        "LEFT JOIN @intelligence_comms_channels ch "
        "ON ch.account = tp.account AND ch.channel_id = tp.channel_id "
        "LEFT JOIN @intelligence_bots b "
        "ON b.account = t.account AND b.bot_id = t.sender_bot_id"
    ),
    changed_join_anchor="@intelligence_comms_messages t",
    changed_join_sql="""JOIN (
        SELECT account, message_id FROM @intelligence_comms_messages
        WHERE ingested_at >= %(watermark_ts)s
        UNION
        SELECT m.account, m.message_id FROM @intelligence_comms_topics x
        JOIN @intelligence_comms_messages m ON m.account = x.account AND m.topic_id = x.topic_id
        WHERE x.ingested_at >= %(watermark_ts)s
        UNION
        SELECT m.account, m.message_id FROM @intelligence_comms_channels c
        JOIN @intelligence_comms_topics x ON x.account = c.account AND x.channel_id = c.channel_id
        JOIN @intelligence_comms_messages m ON m.account = x.account AND m.topic_id = x.topic_id
        WHERE c.ingested_at >= %(watermark_ts)s
    ) pdw_changed ON pdw_changed.account = t.account AND pdw_changed.message_id = t.message_id""",
    event_id="concat_ws('|', t.account, t.message_id::text)",
    event_ts=_real_ts("t.created_at", "t.ingested_at"),
    ingest_ts=(
        "GREATEST(t.ingested_at, COALESCE(tp.ingested_at, t.ingested_at), "
        "COALESCE(ch.ingested_at, t.ingested_at))"
    ),
    actor=(
        "CASE t.sender_type WHEN 'owner' THEN 'me' "
        "WHEN 'bot' THEN COALESCE(NULLIF(b.slug, ''), 'bot') ELSE t.sender_type END"
    ),
    title="COALESCE(NULLIF(tp.title, ''), 'Channels topic')",
    snippet=_snippet("t.body"),
    context=(
        "concat('#', COALESCE(NULLIF(ch.slug, ''), 'channel'), ' / ', "
        "COALESCE(NULLIF(tp.title, ''), t.topic_id))"
    ),
    source_pk="jsonb_build_object('account', t.account, 'message_id', t.message_id)",
    metadata=(
        "jsonb_build_object("
        "'channel_id', COALESCE(tp.channel_id, ''), 'channel_slug', COALESCE(ch.slug, ''), "
        "'topic_id', t.topic_id, 'sender_type', t.sender_type, "
        "'bot_id', t.sender_bot_id, 'bot_slug', COALESCE(b.slug, ''), 'turn_id', t.turn_id)"
    ),
    search_text=_search_concat(
        "ch.slug", "ch.name", "tp.title", "COALESCE(b.slug, '')", "COALESCE(b.name, '')", "t.body"
    ),
    # As intelligence_bot_message: only the owner's own words are self, and
    # neither a bot nor Intelligence itself is a person reaching him.
    priority=(
        f"CASE WHEN t.sender_type = 'owner' "
        f"THEN {TIMELINE_PRIORITY_SELF} ELSE {TIMELINE_PRIORITY_BACKGROUND} END"
    ),
    # A message goes only with its topic, which Intelligence itself never deletes.
    prune_sql="SELECT concat_ws('|', t.account, t.message_id::text) FROM @intelligence_comms_messages t",
)

_MUTATION = _simple_adapter(
    name="mutation",
    source_table="upstream_mutations",
    source="mutations",
    kind="mutation",
    from_sql="@upstream_mutations t",
    event_id="t.id",
    event_ts=f"COALESCE(NULLIF(t.executed_at, {_EPOCH}), t.created_at)",
    ingest_ts="t.updated_at",
    actor="COALESCE(NULLIF(t.requested_by, ''), 'warehouse')",
    title="t.title",
    snippet=_snippet("t.reason"),
    context="concat_ws('.', NULLIF(t.provider, ''), NULLIF(t.operation, ''))",
    source_pk="jsonb_build_object('id', t.id)",
    metadata=(
        "jsonb_build_object("
        "'status', t.status, "
        "'provider', t.provider, "
        "'operation', t.operation, "
        "'account', t.account, "
        "'request_id', t.request_id, "
        "'has_error', t.error <> '')"
    ),
    priority=TIMELINE_PRIORITY_BACKGROUND,
)

_MUTATION_REQUEST = _simple_adapter(
    name="mutation_request",
    source_table="upstream_mutation_requests",
    source="mutations",
    kind="mutation_request",
    from_sql="@upstream_mutation_requests t",
    event_id="t.id",
    event_ts="t.created_at",
    ingest_ts="t.updated_at",
    actor="COALESCE(NULLIF(t.requested_by, ''), 'warehouse')",
    title="t.title",
    snippet=_snippet("t.reason"),
    source_pk="jsonb_build_object('id', t.id)",
    metadata=("jsonb_build_object('status', t.status, 'has_error', t.error <> '')"),
    priority=TIMELINE_PRIORITY_BACKGROUND,
)

_ENRICHMENT_RUN = _simple_adapter(
    name="enrichment_run",
    source_table="agent_runs",
    source="warehouse",
    kind="enrichment_run",
    from_sql="@agent_runs t",
    event_id="t.run_id",
    event_ts=_real_ts("t.started_at", "t.completed_at"),
    end_ts="t.completed_at",
    ingest_ts="GREATEST(t.started_at, t.completed_at)",
    actor="COALESCE(NULLIF(t.provider, ''), 'agent')",
    title="t.task_type",
    snippet=_snippet("t.error"),
    context="t.model",
    source_pk="jsonb_build_object('run_id', t.run_id)",
    metadata=(
        "jsonb_build_object("
        "'status', t.status, "
        "'subject_id', t.subject_id, "
        "'prompt_version', t.prompt_version, "
        "'exit_code', t.exit_code)"
    ),
    priority=TIMELINE_PRIORITY_BACKGROUND,
)

_FINANCE_TRANSACTION = _simple_adapter(
    name="finance_transaction",
    source_table="finance_transactions",
    source="finance",
    kind="transaction",
    from_sql=(
        "@finance_transactions t "
        "LEFT JOIN @finance_accounts a ON a.account_id = t.account_id"
    ),
    event_id="t.transaction_id",
    event_ts="t.posted_at",
    ingest_ts="to_timestamp(t.sync_version / 1000000.0)",
    # derived_finance.transactions is reconciled against its sources every run
    # and re-keys transaction_id when the cross-source dedup changes its mind,
    # so superseded timeline rows accumulate with no upstream row left to
    # correct them. Measured 2026-08-23: 19,316 timeline rows against 14,372
    # live transactions -- 4,944 orphans (25.6%) that search still returned
    # next to their live replacements.
    prune_sql="SELECT t.transaction_id FROM @finance_transactions t",
    actor="COALESCE(NULLIF(t.merchant, ''), t.description)",
    title="COALESCE(NULLIF(t.merchant, ''), NULLIF(t.description, ''), 'Transaction')",
    snippet="concat(t.amount::text, ' ', t.currency)",
    context="concat_ws(' · ', NULLIF(a.institution, ''), NULLIF(a.name, ''))",
    source_pk="jsonb_build_object('transaction_id', t.transaction_id)",
    metadata=(
        "jsonb_build_object("
        "'account_id', t.account_id, "
        "'amount', t.amount, "
        "'currency', t.currency, "
        "'pending', t.pending <> 0, "
        "'source', t.source, "
        "'side', a.side)"
    ),
    search_text=_search_concat(
        "t.description", "t.merchant", "t.amount", "t.currency", "a.name", "a.institution"
    ),
    # The ledger mixes two very different things under one constant 'self':
    # money Zach chose to move and money that
    # moved because a machine was scheduled to move it. The second kind is
    # automated traffic by the tier definitions: the pattern below names the usual
    # labels for scheduled and automatic movements. Matching is on the
    # provider's own label because that is the only description these carry;
    # `fee` is anchored on word boundaries so a coffee shop is not a fee.
    priority=(
        "CASE WHEN COALESCE(NULLIF(t.merchant, ''), t.description) ~* "
        "  '(\\minterest\\M|dividend|\\mfees?\\M|\\mrebate\\M|core account|"
        "fdic insured deposit|money market|collateral movement|bulk equity order|"
        "\\mrecurring\\M|auto.?pay|automatic payment|payroll|direct deposit|"
        "\\mach (debit|credit|deposit|withdrawal)\\M)' "
        "  THEN 'noise' "
        "ELSE 'self' END"
    ),
)

_FINANCE_OBSERVATION = _simple_adapter(
    name="finance_observation",
    source_table="finance_observations",
    source="finance",
    kind="balance_observation",
    from_sql=(
        "@finance_observations t "
        "LEFT JOIN @finance_accounts a ON a.account_id = t.account_id"
    ),
    event_id="concat_ws('|', t.account_id, t.as_of::text, t.kind, t.source)",
    event_ts="t.as_of::timestamp AT TIME ZONE 'UTC'",
    ingest_ts="to_timestamp(t.sync_version / 1000000.0)",
    actor="'me'",
    title="concat(COALESCE(NULLIF(a.name, ''), t.account_id), ' ', t.kind)",
    snippet="concat(t.value::text, ' ', t.currency)",
    context="COALESCE(a.institution, '')",
    source_pk=(
        "jsonb_build_object('account_id', t.account_id, 'as_of', t.as_of, "
        "'kind', t.kind, 'source', t.source)"
    ),
    metadata=(
        "jsonb_build_object("
        "'account_id', t.account_id, "
        "'value', t.value, "
        "'currency', t.currency, "
        "'source', t.source, "
        "'side', a.side)"
    ),
    search_text=_search_concat("a.name", "a.institution", "t.kind", "t.value", "t.currency"),
    # A balance observation is not an event: nobody did anything at this
    # timestamp. The row exists because the finance_ledger asset snapshots
    # every live account once a day (Plaid keeps only current state, so this
    # table IS the balance history) — the warehouse's own machinery writing its
    # own derived history, which is exactly the background tier. Classifying it
    # 'self' put one machine-written row per account per day into the surface
    # agents are told holds Zach's own actions.
    priority=TIMELINE_PRIORITY_BACKGROUND,
)

_MANUAL_FINANCE_DOCUMENT = _simple_adapter(
    name="manual_finance_document",
    source_table="manual_finance_documents",
    source="finance",
    kind="document",
    from_sql="""@manual_finance_documents t
    LEFT JOIN LATERAL (
        SELECT e.document_type, e.institution, e.account_name_hint, e.period_start,
               e.period_end, e.currency, e.closing_balance, e.summary, e.created_at
        FROM @manual_finance_extractions e
        WHERE e.content_sha256 = t.content_sha256
        ORDER BY e.created_at DESC LIMIT 1
    ) ex ON TRUE""",
    event_id="concat_ws('|', t.source, t.account, t.source_native_id)",
    event_ts=(
        "COALESCE(NULLIF(ex.period_end, '1970-01-01'::date)::timestamp AT TIME ZONE 'UTC', "
        "NULLIF(t.file_modified_at, '1970-01-01 00:00:00+00'::timestamptz), t.ingested_at)"
    ),
    ingest_ts="GREATEST(t.ingested_at, COALESCE(ex.created_at, t.ingested_at))",
    actor="'me'",
    title="t.filename",
    snippet=_snippet("COALESCE(ex.summary, '')"),
    context="COALESCE(NULLIF(ex.institution, ''), t.original_path)",
    source_pk=(
        "jsonb_build_object('source', t.source, 'account', t.account, "
        "'source_native_id', t.source_native_id)"
    ),
    metadata=(
        "jsonb_build_object("
        "'evidence_only', t.source = 'manual_evidence', "
        "'document_type', ex.document_type, "
        "'institution', ex.institution, "
        "'account_name_hint', ex.account_name_hint, "
        "'period_start', ex.period_start, "
        "'period_end', ex.period_end, "
        "'currency', ex.currency, "
        "'closing_balance', ex.closing_balance, "
        "'mime_type', t.mime_type, "
        "'size_bytes', t.size_bytes, "
        "'deleted', t.is_deleted <> 0)"
    ),
    search_text=_search_concat(
        "t.filename", "t.original_path", "ex.institution", "ex.account_name_hint", "ex.summary"
    ),
    # Every row here is a document Zach chose to collect and upload, so the
    # upload is his action even though the statement itself is machine-issued.
    priority=TIMELINE_PRIORITY_SELF,
)

# Documents scanned from the network scanner's panel (base_scans.documents):
# one event per scan. The scan itself carries no words, so the row is titled
# by what was scanned ("Duplex color scan, 6 pages") and becomes searchable
# when the shared vision pass reads the PDF: the enrichment is keyed by the
# PDF's content sha in file_attachment_enrichments and arrives after the row,
# so ingest_ts folds it in and refresh_hours re-walks recent scans until it
# lands. `self`: Zach put the paper on the scanner and pressed Start.
_SCAN_COLOR_WORD = (
    "CASE t.color_mode WHEN 'color' THEN 'color' WHEN 'grayscale' THEN 'grayscale' "
    "ELSE 'black & white' END"
)
_SCAN_DOCUMENT = _simple_adapter(
    name="scan_document",
    source_table="scan_documents",
    source="scans",
    kind="scan",
    from_sql="""@scan_documents t
    LEFT JOIN LATERAL (
        SELECT
            string_agg(e.text, E'\n' ORDER BY e.updated_at DESC) AS enrichment_search_text,
            max(GREATEST(e.updated_at, e.ai_processed_at)) AS enrichment_ingest_ts
        FROM @file_attachment_enrichments e
        WHERE e.content_sha256 <> ''
          AND e.content_sha256 = t.content_sha256
          AND e.text <> ''
    ) enr ON TRUE""",
    event_id="concat_ws('|', t.account, t.scan_id)",
    event_ts=_real_ts("t.scanned_at", "t.synced_at"),
    ingest_ts="GREATEST(t.synced_at, COALESCE(enr.enrichment_ingest_ts, t.synced_at))",
    actor="'me'",
    title=(
        "concat("
        f"CASE WHEN t.is_duplex = 1 THEN 'Duplex ' || {_SCAN_COLOR_WORD} "
        "ELSE CASE t.color_mode WHEN 'color' THEN 'Color' WHEN 'grayscale' THEN 'Grayscale' "
        "ELSE 'Black & white' END END, "
        "' scan, ', t.page_count, CASE WHEN t.page_count = 1 THEN ' page' ELSE ' pages' END, "
        "CASE t.duplex_status WHEN 'fronts_only' THEN ' (one side only)' "
        "WHEN 'mismatched' THEN ' (the two sides had different page counts)' ELSE '' END)"
    ),
    snippet=_snippet("COALESCE(enr.enrichment_search_text, '')"),
    context="t.scanner_name",
    source_pk="jsonb_build_object('account', t.account, 'scan_id', t.scan_id)",
    metadata=(
        "jsonb_build_object("
        "'scan_profile', t.scan_profile, "
        "'color_mode', t.color_mode, "
        "'page_count', t.page_count, "
        "'is_duplex', t.is_duplex <> 0, "
        "'duplex_status', t.duplex_status, "
        "'input_source', t.input_source, "
        "'device', t.device, "
        "'mime_type', t.mime_type, "
        "'size_bytes', t.size_bytes, "
        "'storage_file_id', t.storage_file_id)"
    ),
    search_text=_search_concat("t.filename", "'scan'", "enr.enrichment_search_text"),
    priority=TIMELINE_PRIORITY_SELF,
    refresh_hours=48,
)


# The Muse agent's persistent workspace (base_muse.files): its memory files,
# goal pages, feed research, podcasts and deliverables, plus what Zach uploaded
# into a chat. One timeline row per path at its latest content, so a search
# lands on what the agent currently believes rather than every autosave of it;
# the table is current state, so a path that disappeared is pruned.
_MUSE_FILE = _simple_adapter(
    name="muse_file",
    source_table="muse_files",
    source="muse",
    kind="muse_file",
    from_sql="@muse_files t",
    # .pdw/ holds rows the uploader generates about the VM (the session
    # manifest: ids and counts as JSON), not the agent's workspace.
    where="t.is_deleted = 0 AND left(t.path, 5) <> '.pdw/'",
    event_id="concat_ws('|', t.account, t.path)",
    event_ts=_real_ts("t.modified_at", "t.ingested_at"),
    ingest_ts="t.ingested_at",
    actor="'muse'",
    title="t.path",
    snippet=_snippet("t.content_text"),
    context="t.directory",
    source_pk="jsonb_build_object('account', t.account, 'path', t.path)",
    metadata=(
        "jsonb_build_object("
        "'mime_type', t.mime_type, "
        "'size_bytes', t.size_bytes, "
        "'content_sha256', t.content_sha256, "
        "'is_text', t.is_text <> 0, "
        "'storage_file_id', t.storage_file_id, "
        "'device', t.device)"
    ),
    search_text=_search_concat("t.path", "t.content_text"),
    prune_sql=(
        "SELECT concat_ws('|', t.account, t.path) FROM @muse_files t "
        "WHERE t.is_deleted = 0 AND left(t.path, 5) <> '.pdw/'"
    ),
    # workspace/user/ is where Muse puts what Zach attached in a chat, so those
    # files are his. Everything else here the agent wrote -- its memory, its
    # goal pages, its feed, what it made for him -- which is model output,
    # the same tier as an agent session's replies.
    priority=(
        "CASE WHEN t.path LIKE 'workspace/user/%%' THEN 'self' ELSE 'background' END"
    ),
)


# The screen timelapse (base_screen_timelapse.screenshots): a periodic image of
# a device's whole screen. One event per capture MOMENT -- a Mac with two
# displays writes two screenshots of one instant, and display 1 always exists
# -- so "what was on the screen at 3pm" is one row per minute per device.
# Undescribed, locked and off frames stay out of search (search_text = ''),
# while completed active readings from derived_screen_timelapse.descriptions
# (across all displays of the moment) populate title, snippet and search_text
# so `pdw search --source screen_timelapse '<terms>'` finds what was on screen.
# `noise`: passive telemetry about Zach, the tier his own health telemetry is
# in, and what it shows (the message he typed, the page he read) is already on
# the timeline as the event itself.
_SCREEN_CAPTURE = _simple_adapter(
    name="screen_capture",
    source_table="screen_timelapse_screenshots",
    source="screen_timelapse",
    kind="screen_capture",
    from_sql="""@screen_timelapse_screenshots t
    LEFT JOIN LATERAL (
        SELECT
            string_agg(
                NULLIF(concat_ws(' — ', NULLIF(d.app, ''), NULLIF(d.window_title, '')), ''),
                ' | ' ORDER BY d.display_index
            ) FILTER (WHERE d.screen_state = 'active') AS active_title,
            string_agg(
                NULLIF(COALESCE(NULLIF(d.summary, ''), d.screen_text), ''),
                E'\n' ORDER BY d.display_index
            ) FILTER (WHERE d.screen_state = 'active') AS active_snippet,
            string_agg(
                NULLIF(
                    concat_ws(
                        ' ',
                        NULLIF(d.app, ''),
                        NULLIF(d.window_title, ''),
                        NULLIF(d.summary, ''),
                        NULLIF(d.screen_text, '')
                    ),
                    ''
                ),
                E'\n' ORDER BY d.display_index
            ) FILTER (WHERE d.screen_state = 'active') AS active_search_text,
            max(d.created_at) AS description_ingest_ts
        FROM (
            SELECT DISTINCT ON (r.display_index)
                r.display_index, r.screen_state, r.app, r.window_title,
                r.summary, r.screen_text, r.created_at
            FROM @screen_timelapse_descriptions r
            WHERE r.device = t.device
              AND r.captured_at = t.captured_at
              AND r.status = 'completed'
            ORDER BY r.display_index, r.created_at DESC, r.sync_version DESC
        ) d
    ) enr ON TRUE""",
    where="t.display_index = 1",
    changed_join_anchor="@screen_timelapse_screenshots t",
    changed_join_sql="""JOIN (
        SELECT device, captured_at
        FROM @screen_timelapse_screenshots
        WHERE display_index = 1 AND ingested_at >= %(watermark_ts)s
        UNION
        SELECT device, captured_at
        FROM @screen_timelapse_descriptions
        WHERE status = 'completed' AND created_at >= %(watermark_ts)s
    ) _changed ON _changed.device = t.device AND _changed.captured_at = t.captured_at""",
    max_ingest_sql="""SELECT GREATEST(
        (SELECT max(ingested_at) FROM @screen_timelapse_screenshots WHERE display_index = 1),
        (SELECT max(created_at) FROM @screen_timelapse_descriptions WHERE status = 'completed')
    )""",
    event_id=(
        "concat_ws('|', t.device, "
        "to_char(t.captured_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"'))"
    ),
    event_ts="t.captured_at",
    ingest_ts="GREATEST(t.ingested_at, COALESCE(enr.description_ingest_ts, t.ingested_at))",
    actor="'me'",
    title="COALESCE(NULLIF(enr.active_title, ''), concat(t.device, ' screen'))",
    snippet=_snippet("COALESCE(enr.active_snippet, '')"),
    # A device's day is the "conversation": the frames before and after.
    context="concat_ws('|', t.device, to_char(t.captured_at AT TIME ZONE 'UTC', 'YYYY-MM-DD'))",
    source_pk=(
        "jsonb_build_object('device', t.device, 'captured_at', t.captured_at, "
        "'display_index', t.display_index)"
    ),
    metadata=(
        "jsonb_build_object("
        "'device', t.device, "
        "'source_filename', t.source_filename, "
        "'mime_type', t.mime_type, "
        "'size_bytes', t.size_bytes, "
        "'storage_file_id', t.storage_file_id)"
    ),
    search_text=(
        "CASE WHEN COALESCE(enr.active_search_text, '') != '' "
        "THEN concat_ws(' ', t.device, enr.active_search_text) ELSE '' END"
    ),
    priority=TIMELINE_PRIORITY_NOISE,
    refresh_hours=48,
    mask_credentials=True,
    mask_cards=True,
)


# An opening prompt another program wrote. Every orchestrator (paseo
# subagents, runbook fan-outs, the daily run-sheet job, /command invocations)
# writes a role brief -- "You are auditing ...", "Research task, web only",
# "Reply with ONLY minified JSON" -- and Zach does not talk to an agent that
# way. This is judged on the prompt's SHAPE because the entrypoint cannot tell
# them apart: paseo launches the sessions Zach types into through the same
# `sdk-cli` entrypoint as the ones it spawns for itself, and classifying by
# entrypoint filed 383 of 390 claude_code sessions in a fortnight as
# background, plain questions Zach typed included (measured on
# prod 2026-08-26).
_AGENT_AUTOMATED_PROMPT_PREFIX = (
    "<paseo-system|recurring (desk )?task\\M|"
    "you are one run of this paseo schedule\\M|"
    "\\[openclaw heartbeat poll\\]|\\[cron:|\\[inter-session message\\]|"
    "\\[subagent context\\]|this session is being continued from a previous conversation"
    "|factory (stage handoff\\M|note:)"
    "|pick the repository this task belongs in\\."
    # An orchestrator relaying a worker's result into a lead's user channel
    # labels itself; Zach's own words never carry this disclaimer.
    "|\\[[[:alnum:] _-]{1,40}\\] \\(from the system, not the human\\)"
    "|\\[t3 code: the agent in t3 thread \"[^\"]+\" sent this message, not the user\\.\\]"
    # A formal harness header carrying a sender agent identity, not a topic.
    "|this is a [[:alpha:] -]+ review: agent [0-9a-f-]{36}"
)
_AGENT_DISPATCH_PROMPT_PREFIX = (
    "you were started automatically\\M"
    "|you (pick|choose|select) the (repo|repository)\\M[^.\\n]{0,160}agent factory board\\M"
    "|[[:alpha:] ]{1,80} sent another email in the thread you are handling\\M"
    "|a reviewer \\(a different agent\\) requested changes to your (plan|code) "
    "\\(round [0-9]+ of [0-9]+\\)"
    "|plan approved by (the|a) plan reviewer\\."
    "|code review passed \\([[:alpha:] -]+ tier\\)\\."
    # The workflow app hands one reviewer question to a fresh agent.
    "|answer the reviewer.s question [0-9]+ about workflow proposal [0-9a-f-]{36}\\M"
    # Zach does not write about himself in the third person; an agent
    # handing work on does ("Zach requested the agent follow-up in ...",
    # "Zach explicitly asked: ...").
    "|zach (explicitly )?(requested|asked|approved)\\M"
)
_AGENT_HARNESS_ENVELOPE_PATTERN = "'^\\s*(" + _AGENT_AUTOMATED_PROMPT_PREFIX + ")'"
# A schedule's role declaration can follow a job title, and applies to a
# one-shot run too. Mentioning a schedule alone is not this declaration. It
# stays inside one sentence but may cross a hard line wrap (2026-11-12: "the
# single run of a bounded\nPaseo schedule" stayed self).
_AGENT_SCHEDULE_ENVELOPE_PATTERN = (
    "'\\myou( are|''re| represent)\\M[^.]{0,80}\\mrun\\M"
    "[^.]{0,80}\\mpaseo\\s+schedule\\M'"
)


def _agent_codex_subagent(alias: str) -> str:
    # Forked transcripts copy their parent's user turns and session_meta. Only
    # the child's own first header establishes provenance; a human fork alone
    # is not automation. The source table's (session_id, seq) index bounds this.
    return f"""(CASE WHEN {alias}.source='codex' THEN EXISTS (
        SELECT 1 FROM @codex_events header
        WHERE header.session_id={alias}.session_id AND header.seq=0
          AND header.event_type='session_meta'
          AND CASE WHEN header.raw_json IS JSON
              THEN jsonb_typeof(header.raw_json::jsonb #> '{{payload,source,subagent}}')='object'
              ELSE false END
    ) ELSE false END)"""


def _agent_broadcast_prompt(alias: str) -> str:
    """A dispatcher-sized fan-out, excluding copies in known subagents."""
    return f"""(length({alias}.text)>=40 AND (
        SELECT count(*) FROM (
        SELECT DISTINCT delivery.source,delivery.session_id FROM (
        SELECT rep.source,rep.session_id FROM @ai_conversation_events rep
        WHERE rep.role='user' AND length(rep.text)>=40
          AND left(rep.text,64)=left({alias}.text,64)
          AND rep.text={alias}.text
          AND rep.is_sidechain=0 AND rep.entrypoint<>'subagent'
          AND NOT (rep.source='claude_code' AND rep.session_id LIKE 'agent-%%')
          AND NOT {_agent_codex_subagent('rep')}
          AND rep.occurred_at BETWEEN {alias}.occurred_at-interval '5 minutes'
                                  AND {alias}.occurred_at+interval '5 minutes'
        LIMIT 16) delivery LIMIT 4) fanout) >= 4)"""


def _agent_opening(alias: str) -> str:
    # The opening of a prompt: where an envelope, role or probe declares itself.
    return f"left({alias}.text,2048)"


def _agent_delegated_prompt(alias: str) -> str:
    # Provider transcripts do not retain Paseo's parent-agent labels. Restrict
    # text evidence to opening role/ownership declarations and probe envelopes;
    # asking an agent to *start* a subagent or consult a reviewer is human input.
    opening = _agent_opening(alias)
    role = (
        r"\myou are (an? |the |that )?([[:alpha:]-]+[[:space:]]){0,5}"
        r"(sub-?agent|runner|reviewer)\M"
        r"|^\s*role\s*:\s*(builder|checker|lander|landing worker|publisher|orchestrator|reviewer|worker|sub-?agent)\M"
        r"|^\s*#[^\n]{0,120}\massignment\M[^\n]*\n+\s*-\s*\*\*role:\*\*\s*(builder|checker|lander|landing worker|publisher|orchestrator|reviewer|worker|sub-?agent)\M"
        r"|^\s*read\M[^\n]{0,160}\.factory-scratch/"
        r"|(^|[.!?\n][[:space:]]*)(read-only (audit|reviewer)|independent read-only review)\M"
        r"|\m(user|he) explicitly (delegates this to|asked to continue in) a (background )?subagent\M"
        r"|^[[:alpha:] ]{1,60} explicitly requests you \([[:alnum:]. -]+\)"
    )
    ownership = (
        r"(^|[.\x3b\n][[:space:]]*)(parent|root owner)\M[^.\n]{0,100}\m(owns|handles|will run|is fixing|stashed)\M"
        r"|(^|[.\x3b\n][[:space:]]*)another (worker|agent) owns\M"
        r"|(^|[.\x3b\n][[:space:]]*)I own this worktree and will commit/land\M"
    )
    probe = (
        r"^\s*(perform|run) only (a )?read-only [^.\n]{0,60}(compatibility|smoke) (check|test)\M"
        r"|^\s*this is an? (authorized )?[[:alpha:] -]{0,30}(compatibility|smoke) (check|test) only\M"
        r"|^\s*this smoke test\M"
        r"|^\s*(one-time|one bounded) read-only (check|verification)\M"
        r"|^\s*report the (current )?(date|time) and stop\M"
    )
    return f"""(CASE WHEN {alias}.text ~* '^check (one|[0-9]+) contracts? and record the results'
        THEN false ELSE (
        {opening} ~* '{role}'
        OR ({opening} ~* '{ownership}' AND {opening} ~* '(no (staging|commits)|do not (commit|stage)|you own|own only|another (worker|agent)|parent)')
        OR ({opening} ~* '(research/design only|investigation and recommendation task)'
            AND {opening} ~* '(as explicitly requested by|user explicitly requests)')
        OR {opening} ~* '{probe}'
        OR ({opening} ~* '^\\s*(call|list)\\M' AND {opening} ~* '\\mMCP\\M'
            AND ({opening} ~* '([0-9])\\1{{7}}-[0-9a-f]{{4}}-[0-9a-f]{{4}}-[0-9a-f]{{4}}-\\1{{12}}'
                 OR {opening} ~* '\\mreply with (only|exactly)\\M'))
        OR ({alias}.source IN ('muse','muse_code')
            AND {alias}.text ~* '^carry out this assignment end to end[,.]')
        OR ({alias}.text ~* '^\\s*\\[request interrupted'
            AND {alias}.cwd ~ '/\\.paseo/worktrees/[^/]+/(email|voice)-')
        OR {opening} ~* '^from the [[:alpha:] /-]+ agent \\(worktree\\M'
        ) END)"""


# Workflow harness envelopes for email-task runs: the follow-up reply instruction
# wrapper and the continuation handoff naming both run UUIDs. They make the
# SESSION machinery. They say nothing about the turn: the dispatcher opens most
# deliveries of a new email from Zach with one of them, and that email is his act
# (see _AGENT_EMAIL_DELIVERY).
_AGENT_EMAIL_RUN_HARNESS_PATTERN = (
    r"'^\s*for follow-up email replies,\s+compare your answer with earlier sent replies in the thread\M"
    r"|\min new run [0-9a-f-]{36} \(earlier run [0-9a-f-]{36} is over\)'"
)


def _agent_harness_metadata(alias: str) -> str:
    # Claude's user-channel loops/compactions carry provenance even when their
    # wording is an ordinary request. parent_uuid alone is just turn threading.
    raw = f"(CASE WHEN {alias}.raw_json IS JSON THEN {alias}.raw_json::jsonb ELSE '{{}}'::jsonb END)"
    scalar = (
        f"({alias}.is_sidechain = 1 OR {alias}.entrypoint = 'subagent' "
        f"OR {_agent_codex_subagent(alias)} "
        f"OR ({alias}.source = 'claude_code' AND {alias}.session_id LIKE 'agent-%%') "
        # Detached helpers may have no entrypoint or branch metadata. A
        # temporary directory root without a project branch is the provenance.
        f"OR ({alias}.git_branch IN ('','HEAD') "
        f"    AND {alias}.cwd IN ('/tmp','/private/tmp')) "
        f"OR {_agent_delegated_prompt(alias)} "
        # Paseo attaches <paseo-message kind="agent-message" .../> to every
        # prompt delivered by another Paseo agent (e.g. a workflow orchestrator
        # messaging a Builder/Checker/Lander worker).
        f"OR {alias}.text LIKE '%%<paseo-message kind=\"agent-message\"%%' "
        f"OR {alias}.text ~* {_AGENT_SCHEDULE_ENVELOPE_PATTERN} "
        # Workflow dispatcher envelope with a run identity; no task vocabulary.
        f"OR {alias}.text ~* 'this is run [0-9a-f-]{{36}} of the workflow' "
        f"OR {_agent_opening(alias)} ~* {_AGENT_EMAIL_RUN_HARNESS_PATTERN} "
        f"OR {_agent_opening(alias)} ~* '\\(factory task run [0-9a-f-]{{8,36}}' "
        f"OR ({alias}.entrypoint = 'sdk-cli' "
        f"    AND {_agent_opening(alias)} ~* '(^|[.!?\\n]\\s*)you run on [[:alnum:].-]+\\.') "
        f"OR {alias}.text ~* 'this is an unattended (agent )?(session|run)\\M' "
        # A run prompt a schedule from the recurring-agent-tasks skill starts
        # when it is not the standard "Recurring desk task" template: a titled
        # header ("One dated follow-up:", "Recurring desk watch:") AND the desk
        # work item whose state.json is the run's memory. Either alone is
        # something Zach types (asking for a follow-up, resuming a work item).
        f"OR ({_agent_opening(alias)} ~* '^\\s*((one|a) [[:alpha:] -]{{0,20}}follow-up|recurring [[:alpha:] -]{{1,40}})\\s*:' "
        f"    AND {_agent_opening(alias)} ~* '\\mwork/[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}-[^/[:space:]]+/'"
        f"    AND {_agent_opening(alias)} ~* '\\m(state\\.json|readme\\.md)\\M') "
        # A one-shot follow-up another agent scheduled; it may follow a
        # boilerplate first line, so it is not anchored.
        f"OR {_agent_opening(alias)} ~* '\\myou are an? (scheduled|one-shot|recurring)( [[:alpha:]-]+){{0,3}} agent\\M' "
        f"OR {raw} "
        "@> '{\"isMeta\":true}'::jsonb "
        f"OR {raw} "
        "@> '{\"isCompactSummary\":true}'::jsonb)"
    )
    # CASE makes the evaluation order explicit: provider flags and envelopes
    # settle the common automated cases without any cross-session lookup.
    return f"(CASE WHEN {scalar} THEN true ELSE {_agent_broadcast_prompt(alias)} END)"


def _agent_launched_by_session(alias: str) -> str:
    """A Claude Code session another session started as a subprocess.

    The launcher is provenance the prompt cannot fake or hide: Claude Code
    writes a ``derived-from`` meta row naming the parent session and how it
    was started. ``via: subprocess`` is an agent running ``claude -p`` (a
    probe, an eval, a sandbox build task); ``resume`` and ``compact`` carry the
    same row for a session Zach continued, so only ``subprocess`` counts. The
    row is written at the head of the transcript (seq 1 on every one sampled
    2026-11-29), so the probe reads the first few rows by the (session_id, seq)
    index. Prompt shape alone cannot do this: those sessions opened with "hi"
    or an ordinary build request, and sat on ``self`` until then.
    """
    return f"""({alias}.source = 'claude_code' AND EXISTS (
        SELECT 1 FROM @ai_conversation_events launch
        WHERE launch.source = {alias}.source AND launch.session_id = {alias}.session_id
          AND launch.seq <= 4 AND launch.event_type = 'derived-from'
          AND CASE WHEN launch.raw_json IS JSON
              THEN launch.raw_json::jsonb @> '{{"sessions":[{{"via":"subprocess"}}]}}'::jsonb
              ELSE false END))"""


def _agent_workspace(alias: str) -> str:
    """A linked worktree's project and relative path, without its run slug."""
    return f"regexp_replace({alias}.cwd, '(/\\.paseo/worktrees/[^/]+/)[^/]+/?', '\\1')"


def _agent_repeated_opener(alias: str) -> str:
    # The measured baseline treats four early user rows with the same
    # 64-character opening prefix as recurring machinery, across providers/dates.
    return f"""(length({alias}.text)>40 AND (
        SELECT count(*) FROM (
            SELECT 1 FROM @ai_conversation_events rep
            WHERE rep.role='user' AND rep.seq<=5
              AND left(rep.text,64)=left({alias}.text,64)
            LIMIT 4) repetitions)>=4)"""


def _agent_scheduled_prompt(alias: str) -> str:
    # Fixed local clock, including DST, with stable project scope across fresh
    # Paseo worktree slugs. Prefix probes use the existing first-prompt index.
    daily = f"""(length({alias}.text) >= 8 AND {alias}.seq <= 5 AND (
        SELECT count(*) FROM (
            SELECT DISTINCT (rep.occurred_at AT TIME ZONE 'America/New_York')::date
            FROM @ai_conversation_events rep
            WHERE rep.role = 'user' AND rep.seq <= 5
              AND left(rep.text, 64) = left({alias}.text, 64)
              AND rep.text = {alias}.text AND rep.source = {alias}.source
              AND {_agent_workspace('rep')} = {_agent_workspace(alias)}
              AND rep.occurred_at BETWEEN {alias}.occurred_at - interval '7 days'
                                      AND {alias}.occurred_at + interval '7 days'
              AND least(
                  abs(extract(epoch FROM ((rep.occurred_at AT TIME ZONE 'America/New_York')::time -
                                          ({alias}.occurred_at AT TIME ZONE 'America/New_York')::time))),
                  86400 - abs(extract(epoch FROM ((rep.occurred_at AT TIME ZONE 'America/New_York')::time -
                                                 ({alias}.occurred_at AT TIME ZONE 'America/New_York')::time)))
              ) <= 300
            LIMIT 3
        ) scheduled_days) >= 3)"""
    # Weekly schedules can vary their instructions and use a fresh linked
    # worktree each run. Keep their project scope, long opening prefix and
    # weekday/clock-time evidence; local time tolerates daylight-saving changes.
    weekly = f"""(length({alias}.text)>=40 AND {alias}.seq<=5 AND (
        SELECT count(*) FROM (
            SELECT DISTINCT (rep.occurred_at AT TIME ZONE 'America/New_York')::date
            FROM @ai_conversation_events rep
            WHERE rep.role='user' AND rep.seq<=5 AND rep.source={alias}.source
              AND left(rep.text,64)=left({alias}.text,64)
              AND {_agent_workspace('rep')}={_agent_workspace(alias)}
              AND rep.occurred_at BETWEEN {alias}.occurred_at-interval '21 days'
                                      AND {alias}.occurred_at+interval '21 days'
              AND extract(isodow FROM rep.occurred_at AT TIME ZONE 'America/New_York')
                  = extract(isodow FROM {alias}.occurred_at AT TIME ZONE 'America/New_York')
              AND abs(extract(epoch FROM (
                  (rep.occurred_at AT TIME ZONE 'America/New_York')::time -
                  ({alias}.occurred_at AT TIME ZONE 'America/New_York')::time)))<=300
            LIMIT 3
        ) scheduled_weeks)>=3)"""
    return f"(CASE WHEN {daily} THEN true ELSE {weekly} END)"


# The opening of a run a schedule started: the recurring-agent-tasks
# skill's "Recurring desk task" template, a Paseo schedule's own declaration
# (including its titled `(Paseo schedule "...")` header), an Intelligence
# "Scheduled task" workflow run envelope (since 2026-12-15), a scheduled
# follow-up agent, or a titled desk watch with its work item and state.json.
_AGENT_SCHEDULE_RUN_OPENING = (
    "'^\\s*(recurring (desk )?task\\M|you are one run of this paseo schedule\\M"
    "|you run a scheduled task\\M[^.]{0,80}\\mintelligence schedule\\M)"
    "|\\(paseo schedule \"[^\"]{1,80}\"'"
)


def _agent_interval_prompt(alias: str) -> str:
    """An interval schedule: one opening prompt verbatim in 4+ sessions of one
    workspace within a week either side. Unlike the daily/weekly rule it keeps
    no clock time (a watch every 50 minutes drifts across the day), so it needs
    the whole text, not a prefix: an orchestrator's briefs share a prefix and
    differ in the task. Rides the broadcast-prompt index."""
    return f"""(length({alias}.text) >= 40 AND (
        SELECT count(*) FROM (
            SELECT DISTINCT rep.session_id
            FROM @ai_conversation_events rep
            WHERE rep.role = 'user' AND length(rep.text) >= 40
              AND left(rep.text, 64) = left({alias}.text, 64)
              AND rep.text = {alias}.text AND rep.source = {alias}.source
              AND {_agent_workspace('rep')} = {_agent_workspace(alias)}
              AND rep.occurred_at BETWEEN {alias}.occurred_at - interval '7 days'
                                      AND {alias}.occurred_at + interval '7 days'
            LIMIT 4
        ) runs) >= 4)"""


def agent_schedule_run_sql(alias: str) -> str:
    """True when a session's opening prompt (``alias``, a row of
    ai_conversation_events) is a run a schedule started — Paseo schedules,
    recurring desk tasks, or Intelligence "Scheduled task" workflow runs
    (which replaced Paseo schedules on 2026-12-15).

    For ``marts_ops.agent_usage``: a scheduled sweep opens at the mart it
    watches by design, so contract C3's first-move rates leave it out (Zach,
    2026-11-29). It is narrower than the agent_session adapter's `background`:
    an orchestrated worker answering a question is still graded. Not part of
    any adapter's SQL, so changing it re-walks nothing.
    """
    opening = _agent_opening(alias)
    return f"""(CASE WHEN {alias}.text IS NULL THEN false
        WHEN {opening} ~* {_AGENT_SCHEDULE_RUN_OPENING}
          OR {alias}.text ~* {_AGENT_SCHEDULE_ENVELOPE_PATTERN}
          OR {opening} ~* '\\myou are an? (scheduled|one-shot|recurring)( [[:alpha:]-]+){{0,3}} agent\\M'
          OR ({opening} ~* '^\\s*((one|a) [[:alpha:] -]{{0,20}}follow-up|recurring [[:alpha:] -]{{1,40}})\\s*:'
              AND {opening} ~* '\\mwork/[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}-[^/[:space:]]+/'
              AND {opening} ~* '\\m(state\\.json|readme\\.md)\\M')
          THEN true
        WHEN {_agent_scheduled_prompt(alias)} THEN true
        ELSE {_agent_interval_prompt(alias)} END)"""


def agent_opening_prompt_sql(session_alias: str, row_alias: str = "fp") -> str:
    """LATERAL join of a session's opening prompt, as the agent_session
    adapter takes it: the first user row with text that is not a harness's
    environment preamble. ``session_alias`` has ``source`` and ``session_id``."""
    return f"""LEFT JOIN LATERAL (
        SELECT e2.text, e2.source, e2.session_id, e2.cwd, e2.seq, e2.occurred_at
        FROM @ai_conversation_events e2
        WHERE e2.source = {session_alias}.source AND e2.session_id = {session_alias}.session_id
          AND e2.role = 'user' AND e2.text != ''
          AND NOT {_agent_environment_preamble('e2')}
        ORDER BY e2.seq LIMIT 1
    ) {row_alias} ON TRUE"""


_AGENT_ORCHESTRATED_PROMPT_PATTERN = (
    "'^\\s*(" + _AGENT_AUTOMATED_PROMPT_PREFIX + "|" + _AGENT_DISPATCH_PROMPT_PREFIX + "|you are |you''re |your (task|job|goal|mission|role)\\M|"
    "(pure |external |live )*(public )?web research|research task|"
    "(task|goal|context|mission|objective)\\s*[:—-]|\\*\\*(task|goal|context|objective)|"
    "<command-name>|\\x7b\"|small install task|work in /|in the repo (at )?/|"
    "reply with (only|exactly|just)\\M|respond with only|cleanup task)'"
)

# Harness-injected `role = 'user'` turns. Every agent CLI opens a transcript by
# feeding the model an environment/instructions block through the user channel,
# so the literal first user row is usually not something Zach typed. Taking it
# as the session's first prompt cost codex every 'self' classification it
# should have had: its `<recommended_plugins>` preamble is byte-identical
# across sessions, so the "same long opening prompt in >= 4 sessions is a
# scheduled routine" rule fired on all of them - measured on prod 2026-08-23,
# codex emitted 0 'self' rows over the previous 7 days (28 codex_cli_rs, 6
# Codex Desktop and 4 codex-tui sessions, all 'background') while every sibling
# agent source emitted 'self'. It also made those sessions' titles read
# "<recommended_plugins> Here is a list of plugins...". The patterns are prefix
# matches taken from the corpus, not guesses.
def _agent_environment_preamble(alias: str) -> str:
    return (
        f"({alias}.text LIKE '<recommended_plugins>%%' "
        f" OR {alias}.text LIKE '<environment_context>%%' "
        f" OR {alias}.text LIKE '<codex_internal_context%%' "
        f" OR {alias}.text LIKE '<local-command-caveat>%%' "
        # `for <path>` for a project file; codex writes the global block
        # as `# AGENTS.md instructions <INSTRUCTIONS>` (2026-11-26).
        f" OR {alias}.text LIKE '# AGENTS.md instructions%%')"
    )


def agent_environment_preamble_sql(alias: str) -> str:
    """The harness-preamble predicate as plain SQL (``%`` not doubled).

    derived_ai_conversations.sessions stores each session's opening prompt
    with this exact rule, so the agent_session adapter reads it from there.
    """
    return _agent_environment_preamble(alias).replace("%%", "%")


# A Muse loop session has neither title source the roll-up reads: Muse writes
# no session title, and a loop has no prompt Zach typed (the uploader files its
# opener as role = 'system'). Measured 2026-09-29, that left 730 of 745 Muse
# session rows with an empty title and snippet. The loop that opened the session
# is on every line as ``entrypoint``, so the row is named for it. A label only:
# the priority rules never read it, so it cannot promote a loop.
MUSE_LOOP_SESSION_TITLES = {
    "runtime.self_improvement": "Muse self-improvement run",
    "runtime.feed": "Muse hourly feed run",
    "runtime.execute_resolve_worker": "Muse execute/resolve worker",
    "runtime.proactivity": "Muse proactivity run",
    "runtime.skill_invalidation": "Muse skill invalidation run",
    "scheduler.cron": "Muse scheduled task",
}


def _muse_loop_session_title_sql() -> str:
    """NULL for every non-Muse session, so other providers keep their titles."""

    def literal(value: str) -> str:
        # The adapter SQL runs with bound parameters, so a '%' would need doubling.
        assert "%" not in value, value
        return "'" + value.replace("'", "''") + "'"

    known = " ".join(
        f"WHEN {literal(entrypoint)} THEN {literal(title)}"
        for entrypoint, title in sorted(MUSE_LOOP_SESSION_TITLES.items())
    )
    return (
        "CASE WHEN s.source <> 'muse' THEN NULL "
        "WHEN s.non_sidechain_count = 0 THEN 'Muse subagent' "
        f"ELSE CASE s.entrypoint {known} "
        "WHEN '' THEN 'Muse background session' "
        "ELSE 'Muse background session (' || s.entrypoint || ')' END END"
    )


# Only sessions Zach starts himself are `self` (Zach, 2026-12-01: a scheduled
# job he asked for is not his own act). Two briefs another agent wrote still
# read `self` on 2026-12-01, both launched through Paseo's `sdk-cli`, the
# entrypoint his own Paseo sessions share:
# * a fan-out brief that names its role in a sentence of its own ("Subagent
#   for a short video pack."); asking for one ("use a subagent for the
#   research") is his request and stays his;
# * a one-shot job an agent scheduled for his return, which writes about him
#   in the third person ("Check the fictional order Zach's assistant placed
#   ... he is scheduled to land at noon"). Over the 45 days to 2026-12-02 every
#   `self` session it matched was written by an agent. It reads only the
#   opening's first 400 characters, and never a terminal (`cli`) session,
#   where Zach pastes mail that names him.
_AGENT_SUBAGENT_BRIEF = "'(^|[.!?\\n]\\s*)subagent (for|of|on|in|to)\\M'"
_AGENT_THIRD_PERSON_BRIEF = (
    "'\\mzach(''|’)s\\M"
    "|\\mzach (is|was|has|had|will|wants|needs|asked|said|prefers|approved|requested)\\M"
    "|\\mhe is scheduled to\\M'"
)

# How far back the agent adapters re-walk their own `self` rows (see the
# refresh query in _agent_session_adapter).
AGENT_PRIORITY_REFRESH_HOURS = 24 * 15


def _agent_session_adapter() -> TimelineAdapter:
    """Session-level timeline rows, paged from derived_ai_conversations.sessions.

    One timeline row per session/conversation (Claude Code, Codex, OpenClaw,
    Claude Desktop, ChatGPT, pi, Muse — the row's ``source`` is the per-session source
    value), matching the marts_ai_conversations.sessions roll-up. Individual transcript
    lines are surfaced through the session's detail view, not as separate
    timeline entries. ``source_table`` stays ``ai_conversation_events``: a
    row's source_pk drills back to the session's events.

    Pages read the stored roll-up; only the recurrence, launcher and
    delivery rules still probe the event tables, per paged session. The
    session row's search document carries only headline fields — transcript
    content is indexed per turn by the agent_session_turn adapter below.
    A session whose earliest real event time falls on 1970-01-01 itself
    (none ever has) would now take its ingest time as event_ts.
    """
    # One stored row per session (derived_ai_conversations.sessions), which
    # the event tables' triggers recompute whenever a session's lines are
    # written. Until 2026-12-14 this was a GROUP BY over every agent event
    # plus six LATERAL probes per session, ~467 ms a page. The column
    # expressions reproduce the old aggregate: max() of a text column is ''
    # only when every value was, so NULLIF restores max(NULLIF(...)).
    aggregate = f"""
        SELECT
            r.source,
            r.session_id,
            CASE WHEN r.started_at > {_EPOCH_GUARD} THEN r.started_at
                 ELSE r.last_ingested_at END AS event_ts,
            CASE WHEN r.ended_at > {_EPOCH_GUARD} THEN r.ended_at ELSE {_EPOCH} END AS end_ts,
            NULLIF(r.device, '') AS device,
            NULLIF(r.account, '') AS account,
            r.min_entrypoint AS entrypoint,
            r.event_count,
            r.user_event_count,
            r.assistant_event_count,
            r.non_sidechain_event_count AS non_sidechain_count,
            r.output_tokens,
            r.last_ingested_at AS ingest_ts,
            r.title AS session_title,
            r.model,
            r.cwd,
            r.git_branch,
            r.repo_url,
            r.opening_prompt_text,
            r.opening_prompt_seq,
            r.opening_prompt_occurred_at,
            r.opening_prompt_cwd,
            r.opening_prompt_is_sidechain,
            r.opening_prompt_entrypoint,
            r.opening_prompt_git_branch,
            r.opening_prompt_raw_json
        FROM @ai_conversation_session_rollups r
        {{changed_join}}
    """
    # `fp.cwd` under `.factory-scratch` is a probe an agent launched from its
    # worktree's scratch folder. Only the opening prompt's cwd is the launch
    # directory: later lines record wherever the agent has since cd'd to, so
    # this is a session rule, never a per-turn one (measured 2026-11-26: as a
    # turn rule it demoted Zach's own messages in sessions that cd'd there).
    priority_sql = f"""CASE
        WHEN s.source IN ('chatgpt', 'claude_desktop') THEN {TIMELINE_PRIORITY_SELF}
        WHEN s.source = 'claude_code' AND s.session_id LIKE 'agent-%%'
          THEN {TIMELINE_PRIORITY_BACKGROUND}
        WHEN s.entrypoint IN ('subagent', 'codex_exec', 'zrl-claw', 'intelligence_run')
          THEN {TIMELINE_PRIORITY_BACKGROUND}
        WHEN s.user_event_count = 0 OR s.non_sidechain_count = 0 OR fp.text IS NULL
          THEN {TIMELINE_PRIORITY_BACKGROUND}
        WHEN {_agent_launched_by_session('s')} THEN {TIMELINE_PRIORITY_BACKGROUND}
        WHEN {_agent_opening('fp')} ~* {_AGENT_SUBAGENT_BRIEF}
          OR (s.entrypoint = 'sdk-cli' AND left(fp.text, 400) ~* {_AGENT_THIRD_PERSON_BRIEF})
          THEN {TIMELINE_PRIORITY_BACKGROUND}
        WHEN fp.text ~* {_AGENT_ORCHESTRATED_PROMPT_PATTERN}
          OR st.session_title ~* {_AGENT_HARNESS_ENVELOPE_PATTERN}
          THEN {TIMELINE_PRIORITY_BACKGROUND}
        WHEN {_agent_harness_metadata('fp')} THEN {TIMELINE_PRIORITY_BACKGROUND}
        WHEN fp.cwd ~ '/\\.factory-scratch(/|$)' THEN {TIMELINE_PRIORITY_BACKGROUND}
        WHEN {_agent_scheduled_prompt('fp')} THEN {TIMELINE_PRIORITY_BACKGROUND}
        WHEN {_agent_repeated_opener('fp')} THEN {TIMELINE_PRIORITY_BACKGROUND}
        ELSE {TIMELINE_PRIORITY_SELF} END"""
    rollup = f"""
        SELECT
            concat_ws('|', s.source, s.session_id) AS event_id,
            s.source AS source,
            'agent_session' AS kind,
            s.event_ts AS event_ts,
            s.end_ts AS end_ts,
            COALESCE(s.device, '') AS actor,
            COALESCE(NULLIF(st.session_title, ''),
                     left(fp.text, {TIMELINE_TITLE_CHARS}), {_muse_loop_session_title_sql()}, '') AS title,
            COALESCE(left(fp.text, {TIMELINE_SNIPPET_CHARS}), '') AS snippet,
            COALESCE(NULLIF(cw.cwd, ''), s.account, '') AS context,
            (jsonb_build_object('source', s.source, 'session_id', s.session_id))::text AS source_pk,
            (jsonb_build_object(
                'events', s.event_count,
                'user_events', s.user_event_count,
                'assistant_events', s.assistant_event_count,
                'entrypoint', s.entrypoint,
                'model', md.model,
                'device', s.device,
                'account', s.account,
                'git_branch', gb.git_branch,
                'repo_url', ru.repo_url,
                'output_tokens', s.output_tokens
            ))::text AS metadata,
            -- Headline fields only: the transcript itself is indexed at turn
            -- granularity by the agent_session_turn adapter, where BM25
            -- relevance is not diluted across a whole session and the search
            -- preview lands on the matched turn instead of the transcript head.
            concat_ws(E'\n', NULLIF(st.session_title, ''), NULLIF(fp.text, ''),
                      CASE WHEN COALESCE(NULLIF(st.session_title, ''), fp.text) IS NULL
                           THEN {_muse_loop_session_title_sql()} END,
                      NULLIF(cw.cwd, ''), NULLIF(gb.git_branch, ''), NULLIF(ru.repo_url, '')) AS search_text,
            s.ingest_ts AS ingest_ts,
            {priority_sql} AS priority
        FROM agent_session_page s
        -- The stored roll-up carries what the per-session probes used to
        -- read. Each keeps its alias and is NULL when no event had the
        -- field, so the expressions above and the priority rules are
        -- unchanged.
        LEFT JOIN LATERAL (
            SELECT s.session_title WHERE s.session_title != ''
        ) st ON TRUE
        LEFT JOIN LATERAL (
            SELECT s.opening_prompt_text AS text, s.source, s.session_id,
                   s.opening_prompt_cwd AS cwd, s.opening_prompt_seq AS seq,
                   s.opening_prompt_occurred_at AS occurred_at,
                   s.opening_prompt_is_sidechain AS is_sidechain,
                   s.opening_prompt_entrypoint AS entrypoint,
                   s.opening_prompt_git_branch AS git_branch,
                   s.opening_prompt_raw_json AS raw_json
            WHERE s.opening_prompt_text != ''
        ) fp ON TRUE
        LEFT JOIN LATERAL (SELECT s.model WHERE s.model != '') md ON TRUE
        LEFT JOIN LATERAL (SELECT s.cwd WHERE s.cwd != '') cw ON TRUE
        LEFT JOIN LATERAL (SELECT s.git_branch WHERE s.git_branch != '') gb ON TRUE
        LEFT JOIN LATERAL (SELECT s.repo_url WHERE s.repo_url != '') ru ON TRUE
    """
    backfill_sql = f"""
        WITH agent_session_page AS MATERIALIZED (
            SELECT * FROM ({aggregate.replace('{changed_join}', '')}) candidate
            WHERE candidate.event_ts <= %(cursor_ts)s
              AND (candidate.event_ts, concat_ws('|', candidate.source, candidate.session_id))
                  < (%(cursor_ts)s, %(cursor_id)s)
            ORDER BY candidate.event_ts DESC, concat_ws('|', candidate.source, candidate.session_id) DESC
            LIMIT %(limit)s
        )
        {rollup}
        ORDER BY 4 DESC, 1 DESC
    """
    changed_join = """
        WHERE r.last_ingested_at >= %(watermark_ts)s
    """
    incremental_sql = f"""
        WITH agent_session_page AS MATERIALIZED (
            SELECT * FROM ({aggregate.replace('{changed_join}', changed_join)}) candidate
            WHERE (candidate.ingest_ts, concat_ws('|', candidate.source, candidate.session_id))
                  > (%(watermark_ts)s, %(watermark_id)s)
            ORDER BY candidate.ingest_ts ASC, concat_ws('|', candidate.source, candidate.session_id) ASC
            LIMIT %(limit)s
        )
        {rollup}
        ORDER BY 13 ASC, 1 ASC
    """
    # Recurrence is evidence from LATER runs: the first runs of a new hourly
    # job, or the first two weeks of a weekly one, look exactly like a request
    # Zach typed when they land. Measured 2026-11-23, the first 4 of one hourly
    # job's 72 sessions stayed `self` because nothing revisited them. Only a
    # `self` row can be demoted by such evidence, so the refresh pages that set
    # from the timeline itself (its (priority, occurred_at) index) and reads
    # only those sessions' roll-up rows.
    refreshable_join = """
        JOIN (
            SELECT tl.source_pk->>'source' AS source,
                   tl.source_pk->>'session_id' AS session_id
            FROM @timeline_events tl
            WHERE tl.adapter = 'agent_session' AND tl.priority = 'self'
              AND tl.occurred_at >= %(cutoff_ts)s
              AND tl.occurred_at <= %(cursor_ts)s
              AND (tl.occurred_at, tl.event_id) < (%(cursor_ts)s, %(cursor_id)s)
            ORDER BY tl.occurred_at DESC, tl.event_id DESC
            LIMIT %(limit)s
        ) refreshable ON refreshable.source = r.source AND refreshable.session_id = r.session_id
    """
    refresh_sql = f"""
        WITH agent_session_page AS MATERIALIZED (
            SELECT * FROM ({aggregate.replace('{changed_join}', refreshable_join)}) candidate
            WHERE candidate.event_ts >= %(cutoff_ts)s
              AND (candidate.event_ts, concat_ws('|', candidate.source, candidate.session_id))
                  < (%(cursor_ts)s, %(cursor_id)s)
            ORDER BY candidate.event_ts DESC, concat_ws('|', candidate.source, candidate.session_id) DESC
            LIMIT %(limit)s
        )
        {rollup}
        ORDER BY 4 DESC, 1 DESC
    """
    # A Duet channel's opening message belongs only to its own turn. Without an
    # opening prompt the session row is also `background`; its turns carry their
    # own tiers. The signature stays the one every existing provider was walked with.
    def headline(sql: str) -> str:
        return sql.replace("WHERE s.opening_prompt_text != ''",
                           "WHERE s.opening_prompt_text != '' AND s.source <> 'claude_duet'")

    return TimelineAdapter(
        name="agent_session",
        source_table=AI_CONVERSATION_SOURCE_TABLE,
        source="agent_sessions",
        kind="agent_session",
        backfill_sql=headline(backfill_sql),
        incremental_sql=headline(incremental_sql),
        signature_backfill_sql=backfill_sql,
        signature_incremental_sql=incremental_sql,
        max_ingest_sql="SELECT max(last_ingested_at) FROM @ai_conversation_session_rollups",
        priority_expression=priority_sql,
        # The recurrence rules still probe the event tables per session after
        # pagination. Keep historical pages small enough for the fast lane to
        # stay responsive.
        batch_size=1000,
        # The weekly rule needs a job's third week, so a 15-day window lets a
        # new weekly schedule's first run converge as well.
        refresh_hours=AGENT_PRIORITY_REFRESH_HOURS,
        refresh_sql=headline(refresh_sql),
        mask_credentials=True,
    )


_AGENT_SESSION = _agent_session_adapter()

# Every timeline query reads or writes a page of rows, never the long
# analytic scan JIT pays off on, and a wide adapter's plan is costed far past
# jit_optimize_above_cost. Measured 2026-11-08 on prod: the agent_session
# roll-up's incremental query ran in 2 ms and spent 5.4 s compiling 531 JIT
# functions; one fast-lane pass for two rows took 15.4 s, and 1.7 s with JIT
# off. Both of the engine's connections set it.
_TIMELINE_JIT_OFF_SQL = "SET jit = off"



# Turns the harness writes on the user channel: task notifications, stop-hook
# feedback, slash-command echoes, heartbeat polls, interruption markers.
# Prefix matches taken from the two weeks of prod user turns on 2026-08-27
# (675 heartbeat polls, 388 task notifications, 132 plugin preambles ...).
_AGENT_HARNESS_USER_TURN_PATTERN = (
    "'^\\s*(" + _AGENT_AUTOMATED_PROMPT_PREFIX + "|" + _AGENT_DISPATCH_PROMPT_PREFIX + "|<task-notification>|<system-reminder>|<command-name>|<local-command-stdout>|"
    "<realtime_delegation>|<local-command-caveat>|"
    "\\[request interrupted|stop hook feedback:|\\[system notification|"
    "another claude session|\\[image: |a session-scoped stop hook|"
    # Codex's approval reviewer replays the session on the user channel: 241
    # of these read `self` in the fortnight to 2026-10-03.
    "the following is the codex agent history)'"
)

# The words Zach typed are his. A user turn is 'self' when the SESSION is
# his (the roll-up's classification, read from the sibling agent_session row
# rather than recomputed per turn: orchestrated briefs and recurring routine
# prompts stay machinery down to the last turn) and the row is not a
# harness-injected preamble or notification. Everything else -- the model's
# replies, tool output, orchestrated sessions -- is background, so turn rows
# still never crowd the browse view. Until 2026-08-27 every turn was
# background, which hid every sentence Zach ever typed from a
# priorities => ARRAY['self'] search: only the session title was reachable.
_AGENT_DELIVERED_TURN = f"""(
    left(e.text,512) ~* '\\(relayed by (an?|another) agent\\M'
    OR EXISTS (
        SELECT 1 FROM agent_delivery_candidates delivered
        WHERE delivered.occurred_at BETWEEN e.occurred_at-interval '{DELIVERY_WINDOW_MINUTES} minutes' AND e.occurred_at
          AND (delivered.source<>e.source OR delivered.session_id<>e.session_id)
          AND {delivery_text_matches('delivered.sent_text','e.delivery_prompt')}
    ))"""

# The stored turns that may already have delivered the email ``delivery``.
_PRIOR_EMAIL_TURNS = f"""FROM @ai_conversation_events prior
                WHERE {mentions_gmail_message('prior')}
                  AND {footer_message_ids('prior')} @> ARRAY[delivery.message_id]"""

# Zach mails his agents (zrl-bot) from a mailbox PDW does not sync, so the
# only record of that act is the agent turn the email dispatcher delivered it
# in (email_delivery.his_deliveries). That turn is `self` whatever the
# session's tier and whatever machinery the dispatcher wrapped around it: the
# envelope keeps the session, the email in it is his.
#
# One Gmail message is one act, so only its first delivery counts: a retry, a
# continuation carrying the same message and a copy of the session are
# `repeat`, and background. A turn that delivers two emails is one row; it is
# `self` when either is new, and its metadata names each email it is first with.
# The flag and those ids are what agent_email_audit checks against the
# deliveries it finds for itself.
_AGENT_EMAIL_DELIVERY = f"""(
        SELECT CASE WHEN count(*) FILTER (WHERE mail.is_first) > 0 THEN 'first'
                    WHEN count(*) > 0 THEN 'repeat' ELSE '' END AS email_delivery,
               jsonb_agg(mail.message_id ORDER BY mail.message_id) FILTER (WHERE mail.is_first) AS zach_email_ids
        FROM (
            SELECT delivery.message_id, NOT EXISTS (
                SELECT 1 {_PRIOR_EMAIL_TURNS}
                  AND (prior.occurred_at, prior.source, prior.session_id, prior.seq)
                      < (e.occurred_at, e.source, e.session_id, e.seq)
                  AND delivery.message_id IN (
                      SELECT message_id FROM {his_deliveries('prior', where=f"NOT {_agent_codex_subagent('prior')}")} earlier
                  )
            ) AS is_first
            FROM {his_deliveries('e', where=f"NOT {_agent_codex_subagent('e')}")} delivery
        ) mail
    )"""

_AGENT_TURN_CONTEXT_CTE = "agent_turn_context AS MATERIALIZED ("


def _agent_email_lookups_once(sql: str) -> str:
    """The same query, parsing each stored email turn once instead of once per email.

    The planner takes the turns naming a Gmail message for a single row, so it
    answers "was this email delivered before?" by parsing the footers of all of
    them again for every email on the page. Here one CTE parses them the first
    time an email asks, and a page without an email never reads it.

    Only the plan differs, so the adapter's signature stays that of the query
    this is given (``signature_backfill_sql``, ``signature_incremental_sql``).
    """
    for text, times in ((_AGENT_TURN_CONTEXT_CTE, 1), (_PRIOR_EMAIL_TURNS, 1), (VOUCHED_SENDER, 2)):
        if sql.count(text) != times:
            raise ValueError(f"agent email lookup must occur exactly {times} time(s): {text[:60]!r}")
    return (
        sql.replace(
            _AGENT_TURN_CONTEXT_CTE,
            f"""agent_email_turns AS MATERIALIZED (
            SELECT named.*, {footer_message_ids('named')} AS footer_message_ids
            FROM @ai_conversation_events named WHERE {mentions_gmail_message('named')}
        ), {_AGENT_TURN_CONTEXT_CTE}""",
        )
        .replace(
            _PRIOR_EMAIL_TURNS,
            """FROM agent_email_turns prior
                WHERE prior.footer_message_ids @> ARRAY[delivery.message_id]""",
        )
        .replace(VOUCHED_SENDER, VOUCHED_SENDER_BY_INDEX)
    )


_AGENT_TURN_PRIORITY = (
    f"CASE WHEN e.email_delivery = 'first' THEN {TIMELINE_PRIORITY_SELF} "
    f"WHEN e.email_delivery = 'repeat' THEN {TIMELINE_PRIORITY_BACKGROUND} "
    # Someone else's email can open a session with no other envelope around it.
    f"WHEN {opens_with_delivery('e')} THEN {TIMELINE_PRIORITY_BACKGROUND} "
    "WHEN e.role = 'user' AND e.session_priority = 'self' THEN CASE "
    f"WHEN {_agent_environment_preamble('e')} "
    f"  OR e.text ~* {_AGENT_HARNESS_USER_TURN_PATTERN} THEN {TIMELINE_PRIORITY_BACKGROUND} "
    f"WHEN {_agent_harness_metadata('e')} THEN {TIMELINE_PRIORITY_BACKGROUND} "
    f"WHEN {_agent_scheduled_prompt('e')} THEN {TIMELINE_PRIORITY_BACKGROUND} "
    f"WHEN {_AGENT_DELIVERED_TURN} THEN {TIMELINE_PRIORITY_BACKGROUND} "
    f"ELSE {TIMELINE_PRIORITY_SELF} END ELSE {TIMELINE_PRIORITY_BACKGROUND} END"
)

# The completed agent_session_turn signature deployed before wrapped deliveries
# counted and repeats stopped counting. That change moves only turns naming a
# Gmail message; the next change to this adapter's SQL must prove its own step or
# empty this tuple (test_agent_turn_targeted_rewalk_is_pinned_to_its_change).
_AGENT_EMAIL_REWALK_FROM_SIGNATURES = (
    "48b012e7b6d0c9529c2ec5f93923dd0ea9ad8a57807f233f147ef8716118dda3",
)


# Only the new provider supplies these explicit actor labels. The pre-Duet
# adapter signature still describes every previously ingested provider.
_DUET_TURN_PRIORITY = f"""CASE WHEN e.source = 'claude_duet' THEN CASE
        WHEN e.entrypoint = 'duet_peer' THEN {TIMELINE_PRIORITY_DIRECT}
        WHEN e.role = 'user' THEN {TIMELINE_PRIORITY_SELF}
        ELSE {TIMELINE_PRIORITY_BACKGROUND} END ELSE {_AGENT_TURN_PRIORITY} END"""


def _agent_session_turn_adapter() -> TimelineAdapter:
    """One timeline row per user/assistant turn of every agent session.

    The session roll-up above is the browse/priority surface; these rows are
    the SEARCH surface for transcript content. One row per whole session
    diluted BM25 relevance across arbitrarily long transcripts and the hit
    preview routinely missed the matched turn — measured as a primary reason
    agents fell back to raw-table scans. A user turn Zach typed into a
    session that is his is 'self' (see _AGENT_TURN_PRIORITY); every other
    turn is 'background' so the transcript never crowds the browse/priority
    views. Their `context` is '<source>|<session_id>', so
    timeline.context(ref) pages the surrounding turns of the same session.
    """
    page_rows = """
        SELECT e.source, e.session_id, e.seq, e.occurred_at, e.role, e.text,
               e.device, e.session_title, e.event_uuid, e.ingested_at, e.cwd,
               e.git_branch, e.entrypoint, e.is_sidechain,
               CASE WHEN e.role = 'user' THEN e.raw_json ELSE '' END AS raw_json
        FROM @ai_conversation_events e
        WHERE e.role IN ('user', 'assistant') AND e.text != ''
    """
    # Resolve parents and scan delivery tools only after the source page LIMIT.
    # A page with no human-session user turns has a NULL window and reads no
    # delivery candidates. Each source has the shared partial time index.
    context_and_deliveries = f"""
        {_AGENT_TURN_CONTEXT_CTE}
            SELECT e.*,sess.priority AS session_priority,
                mail.email_delivery,mail.zach_email_ids,
                CASE WHEN e.role='user' THEN {delivery_text('e.text')} ELSE '' END AS delivery_prompt
            FROM agent_turn_page e
            LEFT JOIN @timeline_events sess
              ON sess.adapter = 'agent_session'
             AND sess.event_id = concat_ws('|', e.source, e.session_id)
            CROSS JOIN LATERAL {_AGENT_EMAIL_DELIVERY} mail
        ), agent_delivery_window AS MATERIALIZED (
            SELECT min(occurred_at)-interval '{DELIVERY_WINDOW_MINUTES} minutes' AS since,
                   max(occurred_at) AS until
            FROM agent_turn_context WHERE role='user' AND session_priority='self'
        ), agent_delivery_candidates AS MATERIALIZED (
            SELECT delivery.source,delivery.session_id,delivery.occurred_at,
                   {delivery_text('delivery.tool_input_json')} AS sent_text
            FROM @ai_conversation_events delivery
            WHERE {delivery_call_predicate('delivery')}
              AND delivery.occurred_at >= (SELECT since FROM agent_delivery_window)
              AND delivery.occurred_at <= (SELECT until FROM agent_delivery_window)
        )
    """
    select = f"""
        SELECT
            concat_ws('|', e.source, e.session_id, e.seq::text) AS event_id,
            e.source AS source,
            'agent_turn' AS kind,
            e.occurred_at AS event_ts,
            {_EPOCH} AS end_ts,
            COALESCE(e.role, '') AS actor,
            COALESCE(left(e.text, {TIMELINE_TITLE_CHARS}), '') AS title,
            COALESCE(left(e.text, {TIMELINE_SNIPPET_CHARS}), '') AS snippet,
            concat_ws('|', e.source, e.session_id) AS context,
            (jsonb_build_object('source', e.source, 'session_id', e.session_id,
                                'event_uuid', e.event_uuid))::text AS source_pk,
            (jsonb_build_object('seq', e.seq, 'role', e.role, 'device', e.device,
                                'session_title', e.session_title,
                                'zach_email', e.email_delivery = 'first')
             || CASE WHEN e.email_delivery = 'first'
                     THEN jsonb_build_object('zach_email_ids', e.zach_email_ids)
                     ELSE '{{}}'::jsonb END)::text AS metadata,
            concat_ws(E'\n', NULLIF(e.session_title, ''), NULLIF(e.text, '')) AS search_text,
            e.ingested_at AS ingest_ts,
            {_DUET_TURN_PRIORITY} AS priority
        FROM agent_turn_context e
    """
    backfill_sql = f"""
        WITH agent_turn_page AS MATERIALIZED (
        {page_rows}
          AND e.occurred_at <= %(cursor_ts)s
          AND (e.occurred_at, concat_ws('|', e.source, e.session_id, e.seq::text))
              < (%(cursor_ts)s, %(cursor_id)s)
        ORDER BY e.occurred_at DESC, concat_ws('|', e.source, e.session_id, e.seq::text) DESC
        LIMIT %(limit)s
        ), {context_and_deliveries}
        {select}
        ORDER BY 4 DESC, 1 DESC
    """
    incremental_sql = f"""
        WITH agent_turn_page AS MATERIALIZED (
        {page_rows}
          AND e.ingested_at >= %(watermark_ts)s
          AND (e.ingested_at, concat_ws('|', e.source, e.session_id, e.seq::text))
              > (%(watermark_ts)s, %(watermark_id)s)
        ORDER BY e.ingested_at ASC, concat_ws('|', e.source, e.session_id, e.seq::text) ASC
        LIMIT %(limit)s
        ), {context_and_deliveries}
        {select}
        ORDER BY 13 ASC, 1 ASC
    """
    # A user turn's tier follows its session's, which the session refresh can
    # demote after the turn landed. Page the turn rows still `self` from the
    # timeline and re-read exactly those transcript lines.
    refresh_sql = f"""
        WITH agent_turn_refreshable AS MATERIALIZED (
            SELECT tl.source_pk->>'source' AS source,
                   tl.source_pk->>'session_id' AS session_id,
                   (tl.metadata->>'seq')::bigint AS seq
            FROM @timeline_events tl
            WHERE tl.adapter = 'agent_session_turn' AND tl.priority = 'self'
              AND tl.occurred_at >= %(cutoff_ts)s
              AND tl.occurred_at <= %(cursor_ts)s
              AND (tl.occurred_at, tl.event_id) < (%(cursor_ts)s, %(cursor_id)s)
            ORDER BY tl.occurred_at DESC, tl.event_id DESC
            LIMIT %(limit)s
        ), agent_turn_page AS MATERIALIZED (
        {page_rows}
          AND EXISTS (
              SELECT 1 FROM agent_turn_refreshable r
              WHERE r.source = e.source AND r.session_id = e.session_id AND r.seq = e.seq
          )
          AND e.session_id IN (SELECT r.session_id FROM agent_turn_refreshable r)
          AND e.occurred_at >= %(cutoff_ts)s
        ), {context_and_deliveries}
        {select}
        ORDER BY 4 DESC, 1 DESC
    """
    # Upgrading from the rule before this one: every turn it can move names a
    # Gmail message, so the walk pages those from their partial index and
    # leaves the rest of the transcripts alone.
    targeted_page_sql = f"""
        SELECT e.occurred_at, concat_ws('|', e.source, e.session_id, e.seq::text) AS event_id
        FROM @ai_conversation_events e
        WHERE {mentions_gmail_message('e')}
          AND e.occurred_at <= %(cursor_ts)s
          AND (e.occurred_at, concat_ws('|', e.source, e.session_id, e.seq::text))
              < (%(cursor_ts)s, %(cursor_id)s)
        ORDER BY e.occurred_at DESC, concat_ws('|', e.source, e.session_id, e.seq::text) DESC
        LIMIT %(limit)s
    """
    targeted_sql = f"""
        WITH agent_turn_page AS MATERIALIZED (
        {page_rows}
          AND {mentions_gmail_message('e')}
          AND concat_ws('|', e.source, e.session_id, e.seq::text) = ANY(%(event_ids)s::text[])
        ), {context_and_deliveries}
        {select}
        ORDER BY 4 DESC, 1 DESC
    """
    return TimelineAdapter(
        name="agent_session_turn",
        source_table=AI_CONVERSATION_SOURCE_TABLE,
        source="agent_sessions",
        kind="agent_turn",
        backfill_sql=_agent_email_lookups_once(backfill_sql),
        incremental_sql=_agent_email_lookups_once(incremental_sql),
        signature_backfill_sql=backfill_sql.replace(_DUET_TURN_PRIORITY, _AGENT_TURN_PRIORITY),
        signature_incremental_sql=incremental_sql.replace(_DUET_TURN_PRIORITY, _AGENT_TURN_PRIORITY),
        max_ingest_sql=(
            "SELECT max(ingested_at) FROM @ai_conversation_events "
            "WHERE role IN ('user', 'assistant') AND text != ''"
        ),
        priority_expression=_DUET_TURN_PRIORITY,
        batch_size=5000,
        backfill_after="agent_session",
        refresh_hours=AGENT_PRIORITY_REFRESH_HOURS,
        refresh_sql=_agent_email_lookups_once(refresh_sql),
        mask_credentials=True,
        targeted_rewalk_from_signatures=_AGENT_EMAIL_REWALK_FROM_SIGNATURES,
        targeted_rewalk_page_sql=targeted_page_sql,
        targeted_rewalk_batch_size=250,
        targeted_rewalk_sql=_agent_email_lookups_once(targeted_sql),
    )


_AGENT_SESSION_TURN = _agent_session_turn_adapter()

TIMELINE_ADAPTERS: tuple[TimelineAdapter, ...] = (
    _RESIDEO_THERMOSTAT_READING,
    _COMMA_DRIVE,
    _GMAIL_EMAIL,
    _SLACK_MESSAGE,
    _SLACK_FILE,
    _APPLE_MESSAGE,
    _WHATSAPP_MESSAGE,
    _AGENT_SESSION,
    _AGENT_SESSION_TURN,
    _APPLE_NOTE_REVISION,
    _VOICE_RECORDING,
    _CALENDAR_EVENT,
    _DRIVE_FILE,
    _PHOTO,
    _CONTACT_UPDATE,
    _APPLE_CONTACT_UPDATE,
    _WHOOP_CYCLE,
    _WHOOP_RECOVERY,
    _WHOOP_SLEEP,
    _WHOOP_WORKOUT,
    _WHOOP_PRIVATE_JOURNAL,
    _WHOOP_PRIVATE_HEALTHSPAN,
    _WHOOP_PRIVATE_COACH,
    _HACKER_NEWS_ITEM,
    _X_POST,
    _X_NOTIFICATION,
    _X_FOLLOWER_EVENT,
    _X_POST_ENGAGEMENT,
    _GITHUB_COMMIT,
    _GITHUB_ISSUE,
    _GITHUB_COMMENT,
    _GITHUB_EVENT,
    _INTELLIGENCE_BOT_MESSAGE,
    _INTELLIGENCE_COMMS_MESSAGE,
    _BROWSER_VISIT,
    _BROWSER_SEARCH,
    _ANDROID_MESSAGE,
    _ANDROID_LOCATION,
    _ANDROID_NOTIFICATION,
    _ANDROID_NOTIFICATION_OPENED,
    _ANDROID_NOTIFICATION_ACTION,
    _FEED_ENGAGEMENT,
    _FINANCE_TRANSACTION,
    _FINANCE_OBSERVATION,
    _MANUAL_FINANCE_DOCUMENT,
    _SCAN_DOCUMENT,
    _MUSE_FILE,
    _SCREEN_CAPTURE,
    _MUTATION,
    _MUTATION_REQUEST,
    _ENRICHMENT_RUN,
)


# Adapters that no longer exist, and whose rows must therefore go.
#
# timeline.events is keyed (adapter, event_id), so removing an adapter from
# TIMELINE_ADAPTERS does not remove its rows -- it strands them. Nothing else
# in the engine can ever correct them: `prune_sql` only reconciles an adapter
# that still runs. A retired adapter's rows would keep answering searches with
# a duplicate of whatever superseded them, silently and forever.
#
# `alice_voice_recording` was folded into `voice_memo`, which now reads
# marts_voice_memos.recordings and emits both sources.
RETIRED_TIMELINE_ADAPTERS: tuple[str, ...] = ("alice_voice_recording",)


@dataclass(frozen=True)
class TimelineContextStream:
    """How ``timeline.context()`` reads the conversation around one event.

    The naive answer -- neighbours are the timeline rows sharing this row's
    ``(source, context)`` -- is wrong for exactly the sources people ask about,
    because ``context`` is a DISPLAY string, not an identity:

    * ``gmail`` stores the mailbox account, so a hit's "conversation" was the
      whole mailbox in time order. Measured on production 2026-08-27, one
      account carried 1,187 emails across 472 threads in seven days, so a
      15-a-side window returned thirty unrelated emails and never the reply.
    * ``slack`` stores the literal ``'group DM'`` for every mpim, so 65
      distinct group DMs and 635 events interleaved into one transcript over
      thirty days -- and a threaded reply read as bare channel chatter.

    So a stream resolves neighbours in the SOURCE table, whose indexes already
    express the real conversation (``base_gmail.messages (account, thread_id,
    internal_date DESC)``, ``base_slack.messages (account, team_id,
    conversation_id, thread_ts)``, ...), and joins the resolved ids back to
    ``timeline.events`` by its primary key. Nothing about the timeline heap
    changes: no new 45 GB index, and -- because ``context`` itself is
    untouched -- no ``adapter_signature`` change and no re-walk.

    Fields, all SQL fragments:

    ``anchor_sql``
        One row from the source table, keyed by the anchor event's
        ``source_pk`` (available as the jsonb variable ``anchor_pk``). It is
        read into the plpgsql record ``src``, which is how the other
        fragments see it -- deliberately a record and not a joined CTE; see
        ``_context_stream_sql`` for the measurement that settled that.
    ``from_sql``
        The neighbour relation, aliased ``t`` -- the SAME alias the adapters
        use, so ``event_id_sql`` can be the adapter's own expression
        character for character and be checked against it.
    ``where_sql``
        What makes a row a neighbour: same thread, same conversation, same
        chat. May reference both ``t`` and ``src``.
    ``time_column`` / ``tiebreak_column``
        The source's own ordering key, as bare column names (they are read on
        both the neighbour row and the anchor row, so an expression could not
        be aliased to either). Both a plain ``<=``/``>=`` bound -- which the
        index serves -- and an exact row comparison -- which breaks ties on a
        second-precision stamp like ``internal_date`` -- are generated from
        them, so the walk is index-driven AND exact.
    ``applies_sql``
        Boolean over ``src`` deciding whether this stream is the right one. The
        first stream whose test passes wins; the last stream of an adapter
        must be unconditional.
    """

    label: str
    anchor_sql: str
    from_sql: str
    where_sql: str
    time_column: str
    tiebreak_column: str
    event_id_sql: str
    neighbor_adapter: str
    applies_sql: str = "TRUE"


_GMAIL_ANCHOR = (
    "SELECT a.* FROM @gmail_messages a "
    "WHERE a.account = anchor_pk->>'account' AND a.message_id = anchor_pk->>'message_id'"
)
_SLACK_ANCHOR = (
    "SELECT a.* FROM @slack_messages a "
    "WHERE a.account = anchor_pk->>'account' AND a.team_id = anchor_pk->>'team_id' "
    "AND a.conversation_id = anchor_pk->>'conversation_id' "
    "AND a.message_ts = anchor_pk->>'message_ts'"
)
# The apple_message adapter attributes a message to min(chat_id) of its
# chat_messages rows; ORDER BY chat_id LIMIT 1 is that same choice, so the
# anchor and its neighbours agree on which chat they are in.
_APPLE_MESSAGE_ANCHOR = (
    "SELECT a.* FROM @apple_message_chat_messages a "
    "WHERE a.account = anchor_pk->>'account' AND a.message_id = anchor_pk->>'message_id' "
    "ORDER BY a.chat_id LIMIT 1"
)
_WHATSAPP_ANCHOR = (
    "SELECT a.* FROM @whatsapp_messages a "
    "WHERE a.account = anchor_pk->>'account' AND a.chat_id = anchor_pk->>'chat_id' "
    "AND a.message_id = anchor_pk->>'message_id'"
)

# A Slack message is in a thread when Slack says so, and Slack says so two
# ways: the row is a reply, or the row is a parent that has replies. thread_ts
# alone is not the test -- 3,804 of the 4,618 messages carrying
# `thread_ts = message_ts` in one production day had no replies at all, so
# reading thread_ts as "threaded" would scope a plain channel message to a
# thread of one and hide the channel it was said in.
_SLACK_IN_THREAD = "src.thread_ts <> '' AND (src.is_thread_reply = 1 OR src.reply_count > 0)"

TIMELINE_CONTEXT_STREAMS: dict[str, tuple[TimelineContextStream, ...]] = {
    "gmail_email": (
        TimelineContextStream(
            label="thread",
            anchor_sql=_GMAIL_ANCHOR,
            from_sql="@gmail_messages t",
            where_sql="t.account = src.account AND t.thread_id = src.thread_id",
            time_column="internal_date",
            tiebreak_column="message_id",
            event_id_sql="concat_ws('|', t.account, t.message_id)",
            neighbor_adapter="gmail_email",
        ),
    ),
    "slack_message": (
        TimelineContextStream(
            label="thread",
            anchor_sql=_SLACK_ANCHOR,
            from_sql="@slack_messages t",
            where_sql=(
                "t.account = src.account AND t.team_id = src.team_id "
                "AND t.conversation_id = src.conversation_id AND t.thread_ts = src.thread_ts"
            ),
            time_column="message_datetime",
            tiebreak_column="message_ts",
            event_id_sql="concat_ws('|', t.account, t.team_id, t.conversation_id, t.message_ts)",
            neighbor_adapter="slack_message",
            applies_sql=_SLACK_IN_THREAD,
        ),
        TimelineContextStream(
            label="conversation",
            anchor_sql=_SLACK_ANCHOR,
            from_sql="@slack_messages t",
            where_sql=(
                "t.account = src.account AND t.team_id = src.team_id "
                "AND t.conversation_id = src.conversation_id"
            ),
            time_column="message_datetime",
            tiebreak_column="message_ts",
            event_id_sql="concat_ws('|', t.account, t.team_id, t.conversation_id, t.message_ts)",
            neighbor_adapter="slack_message",
        ),
    ),
    "apple_message": (
        TimelineContextStream(
            label="chat",
            anchor_sql=_APPLE_MESSAGE_ANCHOR,
            from_sql="@apple_message_chat_messages t",
            where_sql="t.account = src.account AND t.chat_id = src.chat_id",
            time_column="message_date",
            tiebreak_column="message_id",
            event_id_sql="concat_ws('|', t.account, t.message_id)",
            neighbor_adapter="apple_message",
        ),
    ),
    "whatsapp_message": (
        TimelineContextStream(
            label="chat",
            anchor_sql=_WHATSAPP_ANCHOR,
            from_sql="@whatsapp_messages t",
            where_sql="t.account = src.account AND t.chat_id = src.chat_id",
            time_column="message_at",
            tiebreak_column="message_id",
            event_id_sql="concat_ws('|', t.account, t.chat_id, t.message_id)",
            neighbor_adapter="whatsapp_message",
        ),
    ),
    # Two topics may share a title, so the topic's id is the conversation.
    "intelligence_comms_message": (
        TimelineContextStream(
            label="topic",
            anchor_sql=(
                "SELECT a.* FROM @intelligence_comms_messages a "
                "WHERE a.account = anchor_pk->>'account' "
                "AND a.message_id = (anchor_pk->>'message_id')::bigint"
            ),
            from_sql="@intelligence_comms_messages t",
            where_sql="t.account = src.account AND t.topic_id = src.topic_id",
            time_column="created_at",
            tiebreak_column="message_id",
            event_id_sql="concat_ws('|', t.account, t.message_id::text)",
            neighbor_adapter="intelligence_comms_message",
        ),
    ),
}

# Adapters that deliberately keep the generic `(source, context)` walk.
#
# Listed rather than inferred, because "no stream" and "nobody got to it yet"
# are the same thing to every test that only reads TIMELINE_CONTEXT_STREAMS --
# the same silent hole TIMELINE_TABLE_COVERAGE exists to close for C1. An
# adapter added without a decision here fails
# test_every_adapter_declares_how_its_conversation_is_read.
#
# Two shapes qualify:
#   * `context` already IS the identity -- an agent session's
#     '<source>|<session_id>', a calendar id, a folder path, an account.
#   * the events are not a conversation at all (photos, health, finance,
#     enrichment runs), where neighbours-in-time is the honest answer.
# `slack_file` stays generic on purpose: its neighbours are slack_message
# rows, so a stream would return a transcript the anchor is not in and the
# `is_anchor` row both UIs light would be missing.
TIMELINE_CONTEXT_GENERIC_ADAPTERS: frozenset[str] = frozenset(
    {
        "android_location",
        # A scan stands alone; its neighbours are the scans around it.
        "scan_document",
        "slack_file",
        "agent_session",
        "agent_session_turn",
        "intelligence_bot_message",
        "apple_note_revision",
        "voice_memo",
        "calendar_event",
        "drive_file",
        "photo",
        "contact_update",
        "apple_contact_update",
        "resideo_thermostat_reading",
        "comma_drive",
        "whoop_cycle",
        "whoop_recovery",
        "whoop_sleep",
        "whoop_workout",
        "whoop_private_journal",
        # context is the account: the neighbours of a week are the weeks around it.
        "whoop_private_healthspan",
        # context is the conversation id, so (source, context) IS the conversation.
        "whoop_private_coach",
        "hacker_news_item",
        # context is the conversation id: (source, context) IS the thread.
        "x_post",
        "x_notification",
        "x_follower_event",
        "x_post_engagement",
        # context is repo#number: (source, context) IS the issue's conversation.
        "github_commit",
        "github_issue",
        "github_comment",
        "github_event",
        "browser_visit",
        "browser_search",
        # context is the conversation: (source, context) IS the chat.
        "android_message",
        # context is the app's day on the device: its other notifications.
        "android_notification",
        "android_notification_opened",
        "android_notification_action",
        # context is the feed session.
        "feed_engagement",
        "finance_transaction",
        "finance_observation",
        "manual_finance_document",
        # context is the file's directory, which IS the grouping: the
        # neighbours of a memory note are the other notes beside it.
        "muse_file",
        # context is the device's day: the frames around a frame.
        "screen_capture",
        "mutation",
        "mutation_request",
        "enrichment_run",
    }
)


def _context_stream_sql(stream: TimelineContextStream) -> str:
    """One stream's neighbour query, as the body of a plpgsql RETURN QUERY.

    Two shapes here are load-bearing, and both were settled by measuring
    against the production corpus rather than by argument.

    **The anchor is a plpgsql record, never a joined CTE.** The obvious
    formulation puts the anchor row in a ``WITH a AS (...)`` and cross-joins it
    into both legs -- and because that makes ``a`` referenced twice, Postgres
    materializes it, so every ordering bound becomes a join qual against an
    opaque CTE scan instead of an index qual. Measured 2026-08-27 on the
    busiest Slack channel: each leg on its own ran in 183ms (one reference, so
    the CTE inlined), and the two together **timed out past the 60s budget**.
    Reading the anchor into a record first makes each bound a parameter the
    index can use; the same walk then returns 31 rows in 162-295ms.

    **The walk goes OUTWARD from the anchor in both directions**, rather than
    materializing the conversation and slicing it. A production Gmail thread
    runs past 60 messages, and a Slack channel past a million.
    """
    for column in (stream.time_column, stream.tiebreak_column):
        if not column.isidentifier():
            raise ValueError(
                f"context stream ordering column must be a bare column name, got {column!r}"
            )
    time_t = f"t.{stream.time_column}"
    time_a = f"src.{stream.time_column}"
    tie_t = f"t.{stream.tiebreak_column}"
    tie_a = f"src.{stream.tiebreak_column}"

    def leg(*, bound: str, exact: str, order: str, limit: str) -> str:
        # The `<=` / `>=` bound is what the source index can serve; the row
        # comparison beside it is what makes the split exact when several rows
        # share the anchor's timestamp (gmail's internal_date is only
        # second-precision, so a busy thread really does tie).
        return f"""(
                            SELECT {stream.event_id_sql} AS event_id
                            FROM {stream.from_sql}
                            WHERE ({stream.where_sql})
                              AND {time_t} {bound} {time_a}
                              AND ({time_t}, {tie_t}) {exact} ({time_a}, {tie_a})
                            ORDER BY {time_t} {order}, {tie_t} {order}
                            LIMIT {limit}
                        )"""

    # The anchor is the first row of the forward leg, which is why that leg
    # takes n_after + 1 -- the caller asked for n_after neighbours after it.
    return f"""
                    WITH cand AS (
                        {leg(bound="<=", exact="<", order="DESC", limit="n_before")}
                        UNION ALL
                        {leg(bound=">=", exact=">=", order="ASC", limit="n_after + 1")}
                    )
                    SELECT ev.* FROM cand c
                    JOIN @timeline_events ev
                      ON ev.adapter = '{stream.neighbor_adapter}' AND ev.event_id = c.event_id
                    ORDER BY ev.occurred_at ASC, ev.seq ASC"""


def timeline_context_branch_sql() -> str:
    """The per-adapter plpgsql branches of timeline.context().

    Emitted into the function body by search_functions.py. Each branch loads the
    anchor's own source row into ``src``, tries its adapter's streams in
    order, and RETURNs on the first that produced rows. Anything that resolves
    nothing -- an iMessage with no chat row, a source row deleted out from
    under its timeline event, a stream whose condition does not hold -- falls
    through to the generic (source, context) walk rather than answering an
    empty transcript, because an empty result must never be a broken lookup in
    disguise.
    """
    branches: list[str] = []
    for adapter_name in sorted(TIMELINE_CONTEXT_STREAMS):
        streams = TIMELINE_CONTEXT_STREAMS[adapter_name]
        if not streams:
            raise ValueError(f"context streams for {adapter_name!r} must not be empty")
        if streams[-1].applies_sql.strip() != "TRUE":
            raise ValueError(
                f"the last context stream for {adapter_name!r} must be unconditional; "
                f"got applies_sql={streams[-1].applies_sql!r}"
            )
        anchors = {stream.anchor_sql for stream in streams}
        if len(anchors) != 1:
            raise ValueError(
                f"every context stream for {adapter_name!r} must read the same anchor row"
            )
        body: list[str] = []
        for stream in streams:
            attempt = f"""RETURN QUERY{_context_stream_sql(stream)};
                        GET DIAGNOSTICS matched = ROW_COUNT;
                        IF matched > 0 THEN
                            RETURN;
                        END IF;"""
            if stream.applies_sql.strip() == "TRUE":
                body.append(f"""
                        -- {stream.label}
                        {attempt}""")
            else:
                body.append(f"""
                        -- {stream.label}
                        IF {stream.applies_sql} THEN
                            {attempt}
                        END IF;""")
        branches.append(
            f"""
                IF anchor.adapter = '{adapter_name}' THEN
                    SELECT * INTO src FROM ({streams[0].anchor_sql}) anchor_src;
                    IF FOUND THEN{"".join(body)}
                    END IF;
                END IF;"""
        )
    return "".join(branches)


def timeline_old_ref_sql() -> str:
    """The statement timeline.context() runs for a ref it has no event for.

    A ref saved before its adapter's event_id changed shape (TimelineRekey)
    still opens its event. Where several events now start with the old id, it
    is the one first on the timeline: the one that had the id then.
    """
    old_shape = " OR ".join(
        f"(ref_adapter = '{adapter.name}' AND ref_event_id ~ '{adapter.rekey.old_event_id_pattern}')"
        for adapter in TIMELINE_ADAPTERS
        if adapter.rekey is not None
    )
    return f"""
                    IF {old_shape or "false"} THEN
                        SELECT * INTO anchor FROM @timeline_events t
                        WHERE t.adapter = ref_adapter
                          AND starts_with(t.event_id, ref_event_id || '|')
                        ORDER BY t.first_seen_at, t.occurred_at, t.event_id
                        LIMIT 1;
                    END IF;"""


def adapter_by_name(name: str) -> TimelineAdapter:
    for adapter in TIMELINE_ADAPTERS:
        if adapter.name == name:
            return adapter
    raise KeyError(name)


def adapter_definition_signature(adapter: TimelineAdapter) -> str:
    """Fingerprint of everything that shapes an adapter's normalized rows.

    Stored per adapter in timeline_sync_state; when the definition changes
    (new search-document fields, reclassified priority, renamed context) the
    engine resets that adapter's backfill cursor so already-synced history
    re-walks and converges to the new shape. The content-guarded upsert makes
    an unchanged row a no-op, so a reset costs reads, not rewrites.
    """
    # The fail-loud priority rollout removes only the generated
    # COALESCE(..., 'cc') safety bug. That wrapper was engine behavior, not an
    # adapter author's classification rule, so `_simple_adapter` retains its
    # former generated SQL solely here. Existing production signatures remain
    # byte-for-byte stable; a real change to `priority_expression` still
    # changes these compatibility strings and resets only that adapter.
    backfill_sql = adapter.signature_backfill_sql or adapter.backfill_sql
    incremental_sql = adapter.signature_incremental_sql or adapter.incremental_sql
    payload = "\n".join(
        [
            adapter.name,
            adapter.source_table,
            adapter.source,
            adapter.kind,
            backfill_sql,
            incremental_sql,
            adapter.signature_max_ingest_sql or adapter.max_ingest_sql,
        ]
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class TableCoverage:
    """How one warehouse table is represented in the unified timeline.

    role:
      - ``events``: the table feeds one or more timeline adapters directly.
      - ``detail``: rows are surfaced through the detail view of their parent
        table's timeline events (attachments, reactions, transcript lines, ...).
      - ``entity``: a dimension joined into events for display (users, chats).
      - ``state``: internal machinery (sync cursors, credentials, the timeline
        tables themselves) that is not user activity.
    """

    role: str
    parent: str = ""
    note: str = ""


def _events(note: str = "") -> TableCoverage:
    return TableCoverage(role="events", note=note)


def _detail(parent: str, note: str = "") -> TableCoverage:
    return TableCoverage(role="detail", parent=parent, note=note)


def _entity(note: str = "") -> TableCoverage:
    return TableCoverage(role="entity", note=note)


def _state(note: str = "") -> TableCoverage:
    return TableCoverage(role="state", note=note)


# Every warehouse table (POSTGRES_TABLES plus the raw-DDL control-plane
# tables) must appear here; tests/test_timeline.py fails the suite otherwise.
TIMELINE_TABLE_COVERAGE: dict[str, TableCoverage] = {
    # Gmail
    "gmail_messages": _events(),
    "gmail_attachments": _detail("gmail_messages", "listed in the email's detail view"),
    "gmail_sync_state": _state("gmail sync cursor"),
    # Labels and filters are mailbox configuration, not events: what changes
    # them is a reviewed gmail.*_label / gmail.*_filter mutation, and THAT is
    # on the timeline (mutation_requests). Readers reach them by joining
    # base_gmail.messages.label_ids to labels.label_id, or from the mutation.
    "gmail_labels": _entity("label id -> name for base_gmail.messages.label_ids; changed via reviewed mutations, which are on the timeline"),
    "gmail_filters": _entity("mailbox rules; changed via reviewed mutations, which are on the timeline"),
    "gmail_settings_sync_state": _state("per-account label/filter snapshot status"),
    "gmail_attachment_backfill_state": _state("attachment backfill progress"),
    "file_attachment_enrichments": _detail(
        "gmail_attachments",
        "AI-extracted text keyed by content sha; surfaced with gmail/whatsapp/imessage attachments",
    ),
    # Calendar
    "calendar_events": _events(),
    "calendar_sync_state": _state("calendar sync cursor"),
    # Contacts
    "contact_cards": _events(),
    "apple_contact_cards": _events(),
    "contact_sync_state": _state("contacts sync cursor"),
    # Voice. One adapter reads marts_voice_memos.recordings, which conforms
    # every voice source, so each source-owned raw table is what actually feeds
    # the timeline -- the same shape as AI conversations. The three derived
    # tables now serve every source (they are keyed by source), so they are
    # detail of the domain rather than of one source's raw table.
    "apple_voice_memos_files": _events(),
    "apple_voice_memos_transcription_runs": _detail(
        "apple_voice_memos_files", "transcription attempts for every voice source"
    ),
    "apple_voice_memos_transcript_segments": _detail(
        "apple_voice_memos_files", "speaker-labelled utterances for every voice source"
    ),
    "apple_voice_memos_enrichments": _detail(
        "apple_voice_memos_files", "agent enrichment for every voice source"
    ),
    # Read through marts_voice_memos.sessions; each member recording keeps its
    # own timeline row through the voice adapter.
    "voice_memo_continuity_judgments": _detail(
        "apple_voice_memos_files", "whether a recording carries on the one before it"
    ),
    "voice_memo_session_enrichments": _detail(
        "apple_voice_memos_files", "one enrichment over a run of back-to-back recordings"
    ),
    # Alice Voice Recordings
    "alice_voice_recordings": _events(),
    "alice_voice_recording_artifacts": _detail(
        "alice_voice_recordings", "provider audio/download artifacts behind the recording"
    ),
    "alice_voice_recordings_sync_state": _state("alice poll heartbeat, status and error"),
    # Google Recorder on the Pixel: on the timeline through the voice adapter.
    "google_recorder_recordings": _events(),
    "android_call_recordings_recordings": _events(),
    # The phone dialer's voicemails, on the timeline through the same adapter.
    "android_voicemails_voicemails": _events(),
    # Apple Notes: every note has revision rows (the note row is the current
    # state; the revisions are the edit activity).
    "apple_notes": _entity("current note state; edits surface via apple_note_revisions"),
    "apple_note_revisions": _events(),
    # Its audio rows are voice recordings, on the timeline through the one
    # voice adapter over marts_voice_memos.recordings; the rest are detail of
    # the note revision that carries them.
    "apple_note_attachments": _events(),
    # Apple Messages
    "apple_messages": _events(),
    "apple_message_handles": _entity("sender dimension joined into message events"),
    "apple_message_chats": _entity("chat dimension joined into message events"),
    "apple_message_chat_handles": _entity("chat membership"),
    "apple_message_chat_messages": _detail("apple_messages", "chat<->message join rows"),
    "apple_message_attachments": _detail(
        "apple_messages", "media and extracted content shown with the parent message"
    ),
    # Photos (per-source raw tables unified by the photos.* identity layer;
    # one timeline event per logical photo)
    "photo_assets": _events("one event per deduplicated logical photo"),
    "apple_photos_files": _detail("photo_assets", "raw Apple Photos renditions in the photo's detail view"),
    "android_photos_files": _detail("photo_assets", "raw Pixel gallery files in the photo's detail view"),
    "mac_screenshots_files": _detail("photo_assets", "raw Mac screenshots in the photo's detail view"),
    "photo_asset_files": _detail("photo_assets", "identity links + dedup audit (match_method/match_score)"),
    "media_fingerprints": _state("perceptual-hash cache keyed by content sha"),
    "audio_transcripts": _state("transcription provider results keyed by audio sha; read through each pass's own rows"),
    # WhatsApp
    "whatsapp_messages": _events(),
    "whatsapp_chats": _entity("chat dimension joined into message events"),
    "whatsapp_chat_participants": _entity("group rosters"),
    "whatsapp_contacts": _entity("sender dimension joined into message events"),
    "whatsapp_media_items": _detail(
        "whatsapp_messages", "media metadata and storage pointer on the parent message"
    ),
    "whatsapp_client_sessions": _state("linked-device session snapshot"),
    # AI conversations. The adapter reads the marts_ai_conversations.events
    # union view and emits one row per session, so each source-owned raw table
    # is what actually feeds the timeline.
    "chatgpt_events": _events("one session roll-up row plus one row per user/assistant turn"),
    "claude_duet_events": _events("channel posts and standalone turns via the shared agent adapters"),
    "claude_duet_channels": _entity("join channel_id to the channel event session_id"),
    "claude_duet_tasks": _detail("claude_duet_events", "join thread_root_id to the root event_uuid"),
    "claude_duet_artifacts": _detail("claude_duet_events", "join channel_id to the channel event session_id"),
    "claude_duet_sessions": _entity("join session_id to the corresponding work events"),
    "claude_duet_routines": _entity("join routine_id to its runs in claude_duet_sessions, then to their events"),
    "claude_duet_versions": _detail("claude_duet_events", "join channel_id to the channel event session_id"),
    "claude_duet_files": _detail("claude_duet_events", "join parent_id to the message event_uuid, or to an artifact slug"),
    "claude_duet_checks": _state("the provider's last answer about a deleted session, artifact or settings page"),
    "claude_duet_credentials": _state("Duet login and poll status"),
    "claude_duet_sync_state": _state("committed event page cursors"),
    "claude_desktop_events": _events("one session roll-up row plus one row per user/assistant turn"),
    "claude_code_events": _events("one session roll-up row plus one row per user/assistant turn"),
    "codex_events": _events("one session roll-up row plus one row per user/assistant turn"),
    "openclaw_events": _events("one session roll-up row plus one row per user/assistant turn"),
    "pi_events": _events("one session roll-up row plus one row per user/assistant turn"),
    "muse_code_events": _events("one session roll-up row plus one row per user/assistant turn"),
    "argon_events": _events("one session roll-up row plus one row per user/assistant turn"),
    "muse_events": _events("one session roll-up row plus one row per user/assistant turn"),
    "intelligence_events": _events("one session roll-up row plus one row per user/assistant turn for container and fallback bot transcripts"),
    "intelligence_bots": _entity("bot metadata dimension joined into intelligence_bot_messages and marts_ai_conversations"),
    "intelligence_bot_turns": _detail(
        "intelligence_bot_messages",
        "bot execution turns; reach from intelligence_bot_messages via turn_id or through marts_ai_conversations.bot_turns",
    ),
    "intelligence_hosts": _entity(
        "host lifecycle and tool use for marts_ops.source_upstream_health, join sessions by account and device = host_name"
    ),
    "intelligence_run_agent_transcripts": _entity(
        "container file inventory for marts_ops.source_upstream_health, join to agent sessions by provider,"
        " account, host = device and provider-specific session ID"
    ),
    "intelligence_devboxes": _entity(
        "burst dev box lifecycle, read by marts_ops.source_upstream_health; its sessions reach the timeline"
        " under device = host_name"
    ),
    "intelligence_bot_messages": _events("one row per Intelligence bot thread message (owner prompt or bot reply)"),
    "intelligence_comms_messages": _events("one row per message of an Intelligence Channels topic"),
    "intelligence_comms_topics": _entity(
        "topic dimension joined into intelligence_comms_messages by topic_id; its state and decision are in "
        "marts_ai_conversations.bot_channel_topics"
    ),
    "intelligence_comms_channels": _entity(
        "channel dimension joined into intelligence_comms_messages through its topic's channel_id"
    ),
    "intelligence_comms_reactions": _detail(
        "intelligence_comms_messages",
        "reach from intelligence_comms_messages via message_id, or as reactions in "
        "marts_ai_conversations.bot_channel_messages",
    ),
    "intelligence_comms_reads": _state("how far the owner and each bot has read a Channels topic"),
    "intelligence_bot_comms_settings": _state("the account's Channels switch"),
    "intelligence_sync_state": _state("incremental watermarks and heartbeat for Intelligence bot sync"),
    "muse_files": _events("one row per Muse workspace file at its latest content"),
    "ai_conversation_session_rollups": _detail(
        "claude_code_events",
        "the stored per-session roll-up of every agent source, which the agent_session adapter "
        "pages; reach it from a session row's source_pk (source, session_id) or through "
        "marts_ai_conversations.sessions",
    ),
    "ai_conversation_session_rollup_state": _state(
        "the computation version of the last full build of derived_ai_conversations.sessions"
    ),
    # Screen timelapse: one event per capture moment; a tree is the detail of
    # the moment it was read at.
    "screen_timelapse_screenshots": _events("one event per capture moment (display 1)"),
    "screen_timelapse_accessibility_trees": _detail(
        "screen_timelapse_screenshots",
        "the accessibility tree of a captured moment; join to screenshots on (device, captured_at)",
    ),
    # Read through marts_screen_timelapse.active_screens.
    "screen_timelapse_descriptions": _detail(
        "screen_timelapse_screenshots",
        "an agent's reading of a frame: was the device in use, and what was on the screen",
    ),
    "chatgpt_sessions": _state("chatgpt.com web-session credential"),
    "chatgpt_conversation_sync": _state("per-conversation poll watermark"),
    "claude_desktop_credentials": _state("claude.ai session credential"),
    "claude_desktop_conversation_state": _state("per-conversation poll cursor"),
    # Warehouse-internal enrichment agent
    "agent_runs": _events("the warehouse's own enrichment agent activity"),
    "agent_run_events": _detail("agent_runs", "raw agent stdout/stderr stream"),
    "agent_run_tool_calls": _detail(
        "agent_runs", "tool-call trace read as part of the enrichment run"
    ),
    "agent_claims": _state("per-(checksum, task, prompt_version) enrichment claim lease"),
    # Slack
    "slack_messages": _events(),
    "slack_files": _events("file shares; may exist without a synced message"),
    "slack_file_fingerprints": _detail(
        "slack_files",
        "perceptual-hash link (file -> content sha) behind 'who sent this image?'",
    ),
    "slack_message_reactions": _detail(
        "slack_messages",
        "mutable reaction roster/count on the parent message; the message re-emits when it changes",
    ),
    "slack_teams": _entity("workspace identity and display-name dimension"),
    "slack_account_identities": _entity("which user_id is Zach per team"),
    "slack_users": _entity("author dimension joined into message events"),
    "slack_conversations": _entity("channel dimension joined into message events"),
    "slack_conversation_members": _entity("membership rosters"),
    "slack_conversation_stats": _state("derived per-conversation counters"),
    "slack_sync_state": _state("per-object sync cursors"),
    "slack_account_state_item_rows": _state("remote inbox snapshot (derived, churn-heavy)"),
    # Google Drive
    "google_drive_files": _events(),
    "google_drive_file_texts": _detail(
        "google_drive_files", "extracted full text behind the file-change event"
    ),
    "google_drive_sync_state": _state("drive sync cursor"),
    # WHOOP
    "whoop_profiles": _entity("current WHOOP user profile"),
    "whoop_body_measurements": _entity("current WHOOP body measurements"),
    "comma_routes": _events(),
    "comma_devices": _entity(
        "each comma device now, with comma's lifetime totals; reach it by dongle_id, the context of a drive event"
    ),
    "comma_sync_state": _state("comma poll heartbeat and token expiry"),
    "comma_route_points": _detail(
        "comma_routes", "the drive's 1 Hz GPS track; join on account, dongle_id, route_name from a drive's source_pk"
    ),
    "comma_route_segments": _detail(
        "comma_routes", "which minutes of a drive have their GPS track stored, joined on route_name"
    ),
    "resideo_thermostat_readings": _events(),
    "resideo_thermostats": _entity(
        "current state of each thermostat; reach it by device_id, the context of a thermostat_reading event"
    ),
    "resideo_sync_state": _state("thermostat poll heartbeat"),
    "resideo_oauth_tokens": _state("rotating Resideo OAuth credential"),
    "whoop_cycles": _events(),
    "whoop_recoveries": _events(),
    "whoop_sleeps": _events(),
    "whoop_workouts": _events(),
    "whoop_sync_state": _state("per-collection WHOOP scan watermark"),
    "whoop_oauth_tokens": _state("rotating WHOOP OAuth credential"),
    # WHOOP private API (app.whoop.com's own endpoints). It syncs the SAME
    # cycles/sleeps/recoveries/workouts the public API does, at a far higher
    # resolution, so every one of those tables is `detail` of the public row it
    # duplicates: those events already reach the timeline through the four
    # base_whoop adapters, and emitting them a second time would double every
    # health event Zach has. Only the journal — which the public API does not
    # expose at all — is an events table here.
    # Hacker News: one events table; the why-rows and profile hang off it.
    # Browser history: one events table, two adapters (page views, searches).
    "browser_history_visits": _events(),
    # Android notifications: one events table, two adapters (a notification's
    # first appearance with each content, and a tap that opened one).
    "android_location_samples": _events(),
    "android_notification_events": _events(),
    # Android messages: one events table, one adapter (system rows stay in base).
    "android_messages": _events(),
    "android_message_attachments": _detail(
        "android_messages", "files shown with the parent message"
    ),
    # Android screen time: device telemetry (~15k usage events a day per
    # device) and Android's own daily totals. Too fine-grained to be timeline
    # events; read daily totals from marts_android_screen_time.daily_usage,
    # because the base table holds repeat uploads of one bucket.
    "scan_documents": _events("documents scanned from the scanner's panel"),
    "android_screen_time_events": _entity(
        "per-device usage telemetry (app foreground, screen, lock); not timeline events"
    ),
    "android_screen_time_daily_usage": _entity(
        "Android's daily screen time totals per app and device; reached through "
        "marts_android_screen_time.daily_usage, not timeline events"
    ),
    # OpenWhoop: the phone app's WHOOP strap telemetry (~86k samples a day) and
    # its own estimates. WHOOP's cloud (base_whoop) already puts every cycle,
    # sleep and workout on the timeline; these are not WHOOP's scores and are
    # unvalidated against them, so they stay off it.
    "openwhoop_hr_samples": _entity(
        "1 Hz heart rate and RR intervals from the OpenWhoop app; reached through "
        "marts_health.heart_rate_samples and marts_health.rr_intervals, not timeline events"
    ),
    "openwhoop_daily_cycles": _entity(
        "the OpenWhoop app's own day estimates; read base_openwhoop.daily_cycles directly "
        "(WHOOP's scored cycles reach the timeline from base_whoop)"
    ),
    "openwhoop_activities": _entity(
        "the OpenWhoop app's activities; read base_openwhoop.activities directly "
        "(WHOOP's workouts reach the timeline from base_whoop)"
    ),
    "openwhoop_raw_ble_frames": _entity(
        "raw WHOOP strap frames (~110k a day); marts_health.strap_sensor_samples decodes the "
        "sensor records, read base_openwhoop.raw_ble_frames for the rest, not timeline events"
    ),
    "openwhoop_strap_events": _entity(
        "the strap's wrist, battery and link telemetry; read base_openwhoop.strap_events "
        "directly, not timeline events"
    ),
    # Feed tab: agents' cards are entities; the clients' engagement log is the
    # events table (open/share/save/dismiss reach the timeline, telemetry does not).
    "feed_items": _entity(
        "cards agents push to the Feed tab; reached through marts_feed.item_engagement, "
        "and each open/share/save/dismiss on one is a feed_engagement timeline event"
    ),
    "feed_events": _events(),
    "feed_item_versions": _entity(
        "every past version of a feed card (create, edit, rank, removal, restore); "
        "agents' card management, not a real-world event; read with pdw feed history"
    ),
    "hacker_news_items": _events(),
    "hacker_news_user_items": _detail(
        "hacker_news_items", "why an item is archived (submitted / favorited / upvoted / hidden)"
    ),
    "x_posts": _events(),
    "x_user_posts": _detail(
        "x_posts", "why a post is archived (authored / liked / bookmarked / mentioned)"
    ),
    "x_followers": _entity(
        "current and past X followers; follow/unfollow transitions are on x_follower_events"
    ),
    "x_follower_events": _events(
        "post-baseline follow and unfollow transitions reach the timeline; initial baseline snapshot rows stay in base_x"
    ),
    "x_notifications": _events(
        "TimelineNotification interactions (likes, follows, etc.) reach the timeline; TimelineTweet entries are emitted by x_post and per-person reposts by x_post_engagement"
    ),
    "x_post_metric_snapshots": _detail(
        "x_posts",
        "the post's engagement counts over time (one row per change); "
        "join on (account, post_id), or read marts_ops.x_post_engagement_coverage",
    ),
    "x_post_engagements": _events(
        "non-initial-snapshot per-person reposts reach the timeline individually; initial historical snapshots stay in base_x, quotes/replies are emitted by x_post or x_notification, and likes stay here"
    ),
    "hacker_news_profile": _entity("the HN account's current karma and about text"),
    "hacker_news_sync_state": _state("per-list Hacker News walk state"),
    "hacker_news_sessions": _state("published news.ycombinator.com session cookie"),
    "github_commits": _events(),
    "github_issues": _events(),
    "github_comments": _events(),
    "github_events": _events("only stars, forks, releases, publicizing and repository creation reach the timeline; the rest duplicate search-sourced rows"),
    "github_sync_state": _state("per-stream GitHub search cursors and thread walk"),
    "whoop_private_cycles": _detail(
        "whoop_cycles", "high-resolution copy of the public cycle (strain components, sleep need)"
    ),
    "whoop_private_sleeps": _detail(
        "whoop_sleeps", "high-resolution copy of the public sleep (stage durations, debt, projections)"
    ),
    "whoop_private_recoveries": _detail(
        "whoop_recoveries", "high-resolution copy of the public recovery (HRV/RHR components)"
    ),
    "whoop_private_workouts": _detail(
        "whoop_workouts", "high-resolution copy of the public workout (zone durations, GPS)"
    ),
    "whoop_private_sleep_events": _detail(
        "whoop_private_sleeps",
        "the hypnogram: one row per LIGHT/REM/SWS/DISTURBANCE stage; a nap's activity_id is a whoop_sleeps.sleep_id",
    ),
    "whoop_private_heart_rate_samples": _detail(
        "whoop_cycles",
        "the one per-6-second heart rate series, every hour of every day, under the day's cycle",
    ),
    "whoop_private_heart_rate_seconds": _detail(
        "whoop_cycles",
        "WHOOP's one-second heart rate where the strap's own series has none; read marts_health.heart_rate_seconds",
    ),
    "whoop_private_heart_rate_second_hours": _detail(
        "whoop_cycles",
        "which hours of the one-second series were asked for, and how many seconds WHOOP had",
    ),
    "whoop_private_documents": _detail(
        "whoop_cycles",
        "Tier-2 raw UI payloads (trends, stress, cardio details, sleep deep-dive) kept as raw_json",
    ),
    "whoop_private_stress_samples": _detail(
        "whoop_cycles",
        "per-minute WHOOP Stress Monitor series extracted from stress documents; read marts_health.stress_samples",
    ),
    "whoop_private_journal_entries": _events(
        "one event per journal question Zach answered; no public-API equivalent"
    ),
    "whoop_private_sports": _entity("sport catalog resolving a workout's sport_id"),
    "whoop_private_healthspan_weeks": _events(
        "one event per weekly Healthspan update: WHOOP Age and Pace of Aging"
    ),
    "whoop_private_healthspan_contributors": _detail(
        "whoop_private_healthspan_weeks",
        "the week's contributors behind WHOOP Age; read marts_health.healthspan_contributors",
    ),
    "whoop_private_lab_results": _entity(
        "lab biomarker results (one row per test and biomarker); read marts_health.lab_results"
    ),
    "whoop_private_coach_messages": _events(
        "one event per WHOOP Coach chat message; Zach's own words are self, the coach's background"
    ),
    "whoop_private_sync_state": _state("per-collection private-API scan watermark"),
    "whoop_private_unserved_days": _state("days an outage catch-up asked WHOOP for and got nothing for"),
    "mcp_connections": _state("encrypted MCP proxy connection configuration and OAuth credentials; not synced source events"),
    "onepassword_connections": _state("encrypted 1Password Service Account connection configuration; not synced source events"),
    "app_access_tokens": _state("hashed bearer tokens issued beside PDW_SECRET_TOKEN and single-use cli_authorize codes; not synced source events"),
    "external_feed_items": _state("bounded outgoing feed projections; authoritative recordings remain reachable through the voice timeline adapter and marts_voice_memos.recordings"),
    "slack_sessions": _state("pasted Slack web session credential (xoxc token + `d` cookie)"),
    "whoop_private_sessions": _state("rotating private-API browser session credential"),
    # Plaid finance data is queryable through base_plaid.* and marts_finance.* but
    # deliberately excluded from the general communications/activity timeline.
    "plaid_items": _entity("institution dimension for Plaid finance queries"),
    "plaid_accounts": _entity("account and current balance state"),
    "plaid_transactions": _entity("finance query surface; excluded from the general timeline"),
    "plaid_investment_securities": _entity("security dimension"),
    "plaid_investment_holdings": _entity("current investment holding state"),
    "plaid_investment_transactions": _entity("finance query surface; excluded from the general timeline"),
    "plaid_liabilities": _entity("current liability state"),
    "plaid_sync_state": _state("per-item/product sync cursor"),
    "plaid_item_tokens": _state("private Plaid access tokens"),
    # SimpleFIN is the second provider feed for the same accounts; like Plaid
    # its rows are finance query state, and the ledger emits the events.
    "simplefin_accounts": _entity("account and current balance state from the SimpleFIN Bridge"),
    "simplefin_transactions": _entity("finance query surface; deduped into derived_finance.transactions"),
    "simplefin_holdings": _entity("current brokerage position snapshot"),
    "simplefin_sync_state": _state("per-account window cursor, status and error; the '' row is the connection"),
    # Finance ledger. Raw Plaid rows remain source state; their deduplicated
    # ledger transactions and point-in-time observations are timeline events.
    "finance_accounts": _entity("logical account/asset/liability dimension"),
    "finance_account_links": _state("source-account → ledger-account resolution audit"),
    "finance_observations": _events("append-only balance and valuation history"),
    "finance_transactions": _events("one event per deduplicated real-world transaction"),
    "finance_transaction_links": _detail("finance_transactions", "source-row resolution audit"),
    "finance_alert_reviews": _detail(
        "finance_transactions",
        "agent decision settling a Capital One purchase alert against a posted row",
    ),
    "finance_security_transactions": _detail(
        "finance_transactions", "per-security trade detail behind a brokerage flow"
    ),
    "finance_security_transaction_links": _detail(
        "finance_security_transactions", "source-row resolution audit"
    ),
    "finance_tax_lots": _detail("finance_security_transactions", "FIFO holding lots"),
    "manual_finance_documents": _events("uploaded statements and financial records"),
    "manual_finance_extractions": _detail("manual_finance_documents", "structured extraction history"),
    # Receipts. One transaction-first research result explains an existing
    # finance event; it is not a second timeline event.
    "receipt_transaction_receipts": _detail(
        "finance_transactions",
        "single-operation receipt search, extraction, and match result",
    ),
    # Upstream mutations (the warehouse acting on the world)
    "upstream_mutations": _events(),
    "upstream_mutation_requests": _events(),
    "upstream_mutation_events": _detail(
        "upstream_mutations", "execution/audit log under the mutation event"
    ),
    "upstream_mutation_request_events": _detail(
        "upstream_mutation_requests", "review/audit log under the mutation request"
    ),
    "upstream_mutation_browser_changes": _detail(
        "claude_code_events",
        "what an agent session changed in a browser and the permission it relied on; the session is "
        "the event, reached by session_id in marts_ai_conversations.sessions (any agent source)",
    ),
    "notification_state": _state("notification experiment switch and worker heartbeat"),
    "notification_events": _state("notification outbox keyed to the original timeline event; not a second real-world event"),
    "notification_deliveries": _state("per-device notification transport and open telemetry; keyed to the original event"),
    "web_push_devices": _state("private browser push subscriptions"),
    "notification_mutes": _state("per-source notification mutes and when each ends"),
    "intelligence_watch_state": _state("whether Intelligence answers, and which alert of its outage was sent"),
    "push_devices": _state("iOS app devices registered for push notifications"),
    # Mutation policies: Zach's auto-approval rules and their audit, not events.
    "mutation_policies": _state("versioned mutation auto-approval policies (Zach's rules)"),
    "mutation_policy_grants": _state("which workflow token may use which mutation policy"),
    "mutation_policy_evaluations": _state("each policy decision on a mutation request; detail under the request's event"),
    "mutation_policy_settings": _state("the auto-approval kill switch"),
    "mutation_approval_tokens": _state("temporary mutation approval tokens: an agent's request, Zach's grant, usage counters; not synced source events"),
    "mutation_approval_token_uses": _state("every attempt an approval token made, allowed or refused; the decisions themselves land on the mutation request events"),
    "mutation_approval_token_inline_attempts": _state("refused approval token authentications, inline decisions, and request withdrawals/supersessions"),
    "mutation_approval_token_secrets": _state("SHA-256 hashes of approval token claim secrets and tokens; never queryable"),
    "automatic_text_blocks": _state("per-recipient opt-out stop blocks and reviewer clearances for automatic texts"),
    # Search surfaces
    "search_schema_state": _state("search_text DDL signature cache"),
    "search_chunks": _state("derived retrieval chunks behind timeline.search_hybrid()"),
    "search_chunk_embeddings": _state("per-content-sha chunk embeddings (semantic search)"),
    "search_chunk_vectors": _state(
        "per-chunk search vectors with their filter columns, partitioned by adapter (semantic search)"
    ),
    "search_chunk_vectors_gmail": _state("gmail_email partition of search_chunk_vectors"),
    "search_chunk_vectors_slack": _state("slack_message partition of search_chunk_vectors"),
    "search_chunk_vectors_slack_file": _state("slack_file partition of search_chunk_vectors"),
    "search_chunk_vectors_other": _state("default partition of search_chunk_vectors"),
    "search_chunk_sync_state": _state("chunk builder's timeline seq watermark"),
    # Pipeline freshness (personal_data_warehouse/pipeline_health.py): a
    # measurement of the warehouse's own pipelines, not activity in it.
    "pipeline_health": _state("per-pipeline freshness and health snapshot"),
    "pipeline_table_freshness": _state("per-table freshness snapshot"),
    "mart_view_health": _state("per-marts-view input freshness, non-empty probe, and definition hash"),
    "collation_health": _state("collation drift baselines and unique-index divergence findings"),
    "pgbackrest_health": _state("backup posture: does a restorable backup exist, is WAL shipping"),
    "uploader_heartbeats": _state("run heartbeats posted by the remote-device uploaders"),
    "uploader_heartbeat_history": _state("30-day check-in history of remote-device uploader heartbeats"),
    "source_upstream_observations": _state(
        "what each source itself reports as its newest item (C11), judged in"
        " marts_ops.source_upstream_health"
    ),
    "google_reconciliation": _state(
        "weekly counts and oldest dates of mail, calendars and Drive at Google against PDW (no ids)"
    ),
    "search_request_timings": _state(
        "per-search latency, leg timings and host pressure (C6 evidence; no query text)"
    ),
    "script_runs": _state("script execution telemetry, not real-world activity; daily summary in marts_ops.script_runs"),
    "search_request_timing_state": _state("the search-timing writer's ten-minute heartbeat"),
    "timeline_priority_mix": _state("per-source priority-tier counts over the last seven days (collector snapshot)"),
    "screen_self_audit": _state("daily screenshot-vs-self audit runs per channel (collector measurement)"),
    "priority_benchmark_labels": _state("private priority benchmark labels and required sample sizes"),
    "priority_benchmark_results": _state("aggregate priority benchmark measurements for marts_ops"),
    "agent_usage": _state("how agents use PDW over a trailing window (daily collector snapshot)"),
    "agent_usage_daily": _state("how agents use PDW by the day each session started (daily collector snapshot)"),
    "agent_failure_shapes": _state("failed agent calls to PDW by shape per ISO week (daily collector snapshot)"),
    "search_benchmark_runs": _state("weekly search benchmark: latency and labeled quality per mode"),
    "search_benchmark_history": _state(
        "append-only weekly search benchmark history; trends, not real-world events"
    ),
    "search_benchmark_labels": _state("the benchmark's private labels (queries and truth refs)"),
    "answer_benchmark_runs": _state("answer benchmark: one row of counts per run"),
    "answer_benchmark_results": _state("answer benchmark: private per-question answers and grades"),
    "answer_benchmark_questions": _state("answer benchmark: private questions and gold answers"),
    "search_health": _state("search chunk and embedding convergence heartbeats"),
    # The timeline itself
    "timeline_events": _state("the unified timeline"),
    "timeline_sync_state": _state("per-adapter sync cursors"),
    "timeline_gmail_correspondents": _state(
        "addresses Zach has written to; feeds the gmail known-correspondent rule"
    ),
}

# Raw-DDL tables created outside POSTGRES_TABLES; kept in sync by the live
# schema test, which enumerates information_schema after running every
# ensure_* method.
RAW_DDL_TABLES: tuple[str, ...] = (
    "notification_state", "notification_events", "notification_deliveries", "web_push_devices",
    "notification_mutes", "intelligence_watch_state",
    "timeline_gmail_correspondents",
    "claude_desktop_credentials",
    "claude_duet_credentials",
    "claude_duet_sync_state",
    "claude_duet_checks",
    "claude_desktop_conversation_state",
    "whatsapp_client_sessions",
    "chatgpt_sessions",
    "chatgpt_conversation_sync",
    "hacker_news_sessions",
    "upstream_mutation_requests",
    "upstream_mutations",
    "upstream_mutation_events",
    "upstream_mutation_request_events",
    "upstream_mutation_browser_changes",
    "push_devices",
    "app_access_tokens",
    "mutation_policies",
    "mutation_policy_grants",
    "mutation_policy_evaluations",
    "mutation_policy_settings",
    "mutation_approval_tokens",
    "mutation_approval_token_uses",
    "mutation_approval_token_inline_attempts",
    "mutation_approval_token_secrets",
    "automatic_text_blocks",
    # The Feed tab (feed.py): written by the Go app, declared in raw DDL.
    "feed_items", "feed_events", "feed_item_versions",
    "search_schema_state",
    # Partitioned (CREATE TABLE ... PARTITION BY), which TableSpec cannot
    # express; created by ensure_search_index_tables where pgvector exists.
    "search_chunk_vectors",
    "search_chunk_vectors_gmail",
    "search_chunk_vectors_slack",
    "search_chunk_vectors_slack_file",
    "search_chunk_vectors_other",
)


_TIMELINE_UPSERT_COLUMNS = (
    "adapter",
    "event_id",
    "source",
    "kind",
    "priority",
    "occurred_at",
    "end_ts",
    "actor",
    "title",
    "snippet",
    "context",
    "source_table",
    "source_pk",
    "metadata",
    "search_text",
    "ingest_ts",
)

# Content columns participating in the change guard: a re-sync that only
# bumps the source's ingestion timestamp must NOT bump seq, or arrival-order
# consumers would see every re-synced row as new. priority IS content: a
# reclassification should surface to arrival-order consumers.
_TIMELINE_CONTENT_COLUMNS = (
    "source",
    "kind",
    "priority",
    "occurred_at",
    "end_ts",
    "actor",
    "title",
    "snippet",
    "context",
    "source_table",
    "source_pk",
    "metadata",
    "search_text",
)


def timeline_upsert_sql(*, table_ref: str, sequence_ref: str) -> str:
    """Build the timeline upsert. Both refs must already be schema-qualified."""
    assignments = ", ".join(f"{col} = EXCLUDED.{col}" for col in _TIMELINE_UPSERT_COLUMNS[2:])
    current = ", ".join(f"target.{col}" for col in _TIMELINE_CONTENT_COLUMNS)
    incoming = ", ".join(f"EXCLUDED.{col}" for col in _TIMELINE_CONTENT_COLUMNS)
    return f"""
        INSERT INTO {table_ref} AS target ({", ".join(_TIMELINE_UPSERT_COLUMNS)})
        VALUES %s
        ON CONFLICT (adapter, event_id) DO UPDATE SET
            {assignments},
            seq = nextval('{sequence_ref}'),
            updated_at = now()
        WHERE ({current}) IS DISTINCT FROM ({incoming})
    """


_TIMELINE_INSERT_TEMPLATE = (
    "(%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb, %s::jsonb, %s, %s)"
)


@dataclass
class AdapterSyncStats:
    adapter: str
    backfill_rows: int = 0
    incremental_rows: int = 0
    refreshed_rows: int = 0
    reconciled_rows: int = 0
    reconcile_ran: bool = False
    pruned_rows: int = 0
    backfill_done: bool = False
    error: str = ""


@dataclass
class _AdapterState:
    backfill_cursor_ts: datetime
    backfill_cursor_id: str
    backfill_done: bool
    watermark_ts: datetime
    watermark_id: str
    last_reconcile_at: datetime = BACKFILL_EPOCH
    targeted_rewalk: bool = False


_TARGETED_REWALK_SIG_PREFIX = "targeted:"

# The longest one page of a targeted walk may take, reads and writes together.
# The run's budget is checked between pages, so without this one slow query
# holds the whole sync, and every source's new rows with it.
TARGETED_PAGE_MAX_SECONDS = 60.0


class TimelineSyncEngine:
    """Pumps normalized rows from the source warehouse into timeline_events.

    ``source_url`` is only ever read (the session is forced read-only);
    ``dest_url`` receives the timeline tables. In production both point at the
    same database. Work is budgeted: incremental sync runs first for every
    adapter (keeping the timeline fresh), then backfill batches round-robin
    across adapters that still have history to load, so one giant source
    cannot starve the others.
    """

    def __init__(
        self,
        *,
        source_url: str,
        dest_url: str | None = None,
        source_schema: str = "public",
        dest_schema: str = "public",
        adapters: Sequence[TimelineAdapter] = TIMELINE_ADAPTERS,
        batch_size: int | None = None,
    ) -> None:
        self._source_url = normalize_postgres_url(source_url) or ""
        if not self._source_url:
            raise ValueError("source_url must be set")
        self._dest_url = normalize_postgres_url(dest_url) or self._source_url
        self._source_schema = source_schema
        self._dest_schema = dest_schema
        self._adapters = tuple(adapters)
        for adapter in self._adapters:
            if not adapter.priority_expression.strip():
                raise ValueError(
                    f"timeline adapter {adapter.name!r} must declare a priority expression"
                )
        self._batch_size = batch_size
        self._source_conn: Any = None
        self._dest_conn: Any = None

    # -- connections ---------------------------------------------------------

    def _search_path_sql(self, namespace: str) -> str:
        parts = ['"' + schema.replace('"', '""') + '"' for schema in physical_schema_names(namespace=namespace, include_hidden=True)]
        parts.append("public")
        return "SET search_path TO " + ", ".join(parts)

    def _source_sql(self, sql: str) -> str:
        return expand_relations(sql, namespace=self._source_schema)

    def _dest_sql(self, sql: str) -> str:
        return expand_relations(sql, namespace=self._dest_schema)

    def _qualified_regclass(self, logical_name: str, *, namespace: str) -> str:
        return expand_relations('@' + logical_name, namespace=namespace)

    def _connect(self) -> None:
        from personal_data_warehouse.postgres import PostgresWarehouse, default_postgres_application_name

        if self._source_conn is None:
            self._source_conn = connect_postgres(
                self._source_url,
                application_name=default_postgres_application_name("timeline-src"),
            )
            self._source_conn.autocommit = True
            with self._source_conn.cursor() as cursor:
                cursor.execute("SET default_transaction_read_only = on")
                cursor.execute(_TIMELINE_JIT_OFF_SQL)
                cursor.execute(self._search_path_sql(self._source_schema))
        if self._dest_conn is None:
            warehouse = PostgresWarehouse(self._dest_url, schema=self._dest_schema)
            warehouse.ensure_timeline_tables()
            warehouse.close()
            self._connect_provisioned_destination()

    def _connect_provisioned_destination(self) -> None:
        from personal_data_warehouse.postgres import default_postgres_application_name

        self._dest_conn = connect_postgres(
            self._dest_url,
            application_name=default_postgres_application_name("timeline-dst"),
        )
        self._dest_conn.autocommit = True
        with self._dest_conn.cursor() as cursor:
            cursor.execute(_TIMELINE_JIT_OFF_SQL)
            cursor.execute(self._search_path_sql(self._dest_schema))

    def close(self) -> None:
        for conn in (self._source_conn, self._dest_conn):
            if conn is not None:
                conn.close()
        self._source_conn = None
        self._dest_conn = None

    # -- state ---------------------------------------------------------------

    def _can_targeted_rewalk(self, adapter: TimelineAdapter) -> bool:
        return bool(
            adapter.targeted_rewalk_page_sql
            and adapter.targeted_rewalk_sql
            and adapter.targeted_rewalk_from_signatures
            and self._source_url == self._dest_url
            and self._source_schema == self._dest_schema
        )

    def _stored_signature(self, adapter: TimelineAdapter, state: _AdapterState) -> str:
        sig = adapter_definition_signature(adapter)
        if state.targeted_rewalk and not state.backfill_done:
            return f"{_TARGETED_REWALK_SIG_PREFIX}{sig}"
        return sig

    def _load_state(self, adapter: TimelineAdapter) -> _AdapterState:
        with self._dest_conn.cursor() as cursor:
            cursor.execute(
                self._dest_sql(
                    """
                    SELECT backfill_cursor_event_ts, backfill_cursor_event_id, backfill_done,
                           watermark_ingest_ts, watermark_event_id, adapter_signature,
                           last_reconcile_at
                    FROM @timeline_sync_state
                    WHERE adapter = %s
                    """
                ),
                (adapter.name,),
            )
            row = cursor.fetchone()
        if row is not None:
            state = _AdapterState(
                backfill_cursor_ts=row[0],
                backfill_cursor_id=row[1],
                backfill_done=bool(row[2]),
                watermark_ts=row[3],
                watermark_id=row[4],
                last_reconcile_at=row[6],
            )
            stored_signature = row[5]
            current_signature = adapter_definition_signature(adapter)
            targeted_signature = f"{_TARGETED_REWALK_SIG_PREFIX}{current_signature}"
            if (
                stored_signature == targeted_signature
                and not state.backfill_done
                and self._can_targeted_rewalk(adapter)
            ):
                state.targeted_rewalk = True
                return state
            if stored_signature != current_signature:
                if (
                    state.backfill_done
                    and stored_signature in adapter.targeted_rewalk_from_signatures
                    and self._can_targeted_rewalk(adapter)
                ):
                    # Narrow rule change from a known completed signature: only
                    # rows that can actually change need to be re-walked.
                    logger.info(
                        "timeline adapter %s definition narrowed from %s; "
                        "starting targeted backfill re-walk",
                        adapter.name,
                        stored_signature[:12],
                    )
                    state.backfill_cursor_ts = BACKFILL_CURSOR_START
                    state.backfill_cursor_id = ""
                    state.backfill_done = False
                    state.targeted_rewalk = True
                    self._save_state(adapter, state)
                    return state
                self._rekey_events(adapter)
                # The adapter's normalization SQL changed since this cursor was
                # written: already-synced history is stale (old search document,
                # old priority rules, ...). Restart the newest-first backfill so
                # every row re-walks; the incremental watermark stays put (new
                # source rows keep flowing while the re-walk converges), and the
                # content-guarded upsert keeps unchanged rows free.
                logger.info(
                    "timeline adapter %s definition changed (or signature unknown); "
                    "resetting backfill cursor",
                    adapter.name,
                )
                state.backfill_cursor_ts = BACKFILL_CURSOR_START
                state.backfill_cursor_id = ""
                state.backfill_done = False
                state.targeted_rewalk = False
                self._save_state(adapter, state)
            return state
        # First contact: start the incremental watermark at the source's
        # current ingestion high-water so incremental only tails NEW rows,
        # and let the backfill (newest-first) load everything already there.
        max_ingest = self._source_highwater(adapter)
        state = _AdapterState(
            backfill_cursor_ts=BACKFILL_CURSOR_START,
            backfill_cursor_id="",
            backfill_done=False,
            watermark_ts=max_ingest or datetime(1970, 1, 1, tzinfo=UTC),
            watermark_id="",
        )
        self._save_state(adapter, state)
        return state

    REKEY_BATCH_SIZE = 1_000

    def _rekey_events(self, adapter: TimelineAdapter) -> int:
        """Rename stored rows to the adapter's present event_id (TimelineRekey).

        In place, so each keeps its first_seen_at and no notification trigger
        sees an insert. ``seq`` moves, and the chunk builder rebuilds the
        renamed row's search chunks from it; the old id's chunks go here,
        because the builder only looks for chunks under a row's present id.
        Vectors are kept by text, so nothing is embedded again. Batches commit
        one at a time: one long transaction would hold back ``seq`` values the
        chunk builder has already walked past. An interrupted rename goes on
        at the next pass, which still finds the old signature.
        """
        if adapter.rekey is None:
            return 0
        rekey = adapter.rekey
        renamed = 0
        cursor_id = ""
        with self._dest_conn.cursor() as cursor:
            cursor.execute(
                "SELECT to_regclass(%s) IS NOT NULL",
                (self._qualified_regclass("search_chunks", namespace=self._dest_schema),),
            )
            has_chunks = bool(cursor.fetchone()[0])
            sequence_ref = self._qualified_regclass("timeline_events_seq", namespace=self._dest_schema)
            while True:
                cursor.execute(
                    self._dest_sql(
                        f"""
                        SELECT e.event_id FROM @timeline_events e
                        WHERE e.adapter = %s AND e.event_id > %s AND {rekey.stale_sql}
                        ORDER BY e.event_id LIMIT %s
                        """
                    ),
                    (adapter.name, cursor_id, self.REKEY_BATCH_SIZE),
                )
                ids = [row[0] for row in cursor.fetchall()]
                if not ids:
                    break
                cursor_id = ids[-1]
                cursor.execute("BEGIN")
                try:
                    if has_chunks:
                        cursor.execute(
                            self._dest_sql("DELETE FROM @search_chunks WHERE anchor = ANY(%s)"),
                            ([f"{adapter.name}|{event_id}" for event_id in ids],),
                        )
                    # Code from before the change, run again after it (a
                    # rollback), puts the old id back beside the new one.
                    cursor.execute(
                        self._dest_sql(
                            f"""
                            DELETE FROM @timeline_events e USING @timeline_events present
                            WHERE e.adapter = %s AND e.event_id = ANY(%s)
                              AND present.adapter = e.adapter
                              AND present.event_id = {rekey.event_id_sql}
                            """
                        ),
                        (adapter.name, ids),
                    )
                    cursor.execute(
                        self._dest_sql(
                            f"""
                            UPDATE @timeline_events e
                            SET event_id = {rekey.event_id_sql},
                                source_pk = {rekey.source_pk_sql},
                                seq = nextval('{sequence_ref}'),
                                updated_at = now()
                            WHERE e.adapter = %s AND e.event_id = ANY(%s)
                            """
                        ),
                        (adapter.name, ids),
                    )
                    renamed += cursor.rowcount
                    cursor.execute("COMMIT")
                except BaseException:
                    cursor.execute("ROLLBACK")
                    raise
        logger.info("timeline adapter %s: renamed %d stored events", adapter.name, renamed)
        return renamed

    def _restart_after_parent(
        self,
        adapter: TimelineAdapter,
        state: _AdapterState,
        states: dict[str, _AdapterState],
    ) -> None:
        """Re-walk a dependent adapter's history whenever its parent re-walks.

        A parent re-walks when its definition changed. Rows of the dependent
        that were classified against the old parent rows are stale even when
        the dependent's own SQL did not change, so its finished backfill
        restarts; the backfill loop then holds it until the parent is done.
        """
        parent = states.get(adapter.backfill_after) if adapter.backfill_after else None
        if parent is None or parent.backfill_done or not state.backfill_done:
            return
        logger.info(
            "timeline adapter %s re-walks after %s, whose history is re-walking",
            adapter.name,
            adapter.backfill_after,
        )
        state.backfill_cursor_ts = BACKFILL_CURSOR_START
        state.backfill_cursor_id = ""
        state.backfill_done = False
        self._save_state(adapter, state)

    def _source_highwater(self, adapter: TimelineAdapter) -> datetime | None:
        cache = getattr(self, "_source_highwaters", None)
        if cache is None:
            cache = self._source_highwaters = {}
        if adapter.name not in cache:
            measured_at = datetime.now(tz=UTC)
            with self._source_conn.cursor() as cursor:
                cursor.execute(self._source_sql(adapter.max_ingest_sql))
                row = cursor.fetchone()
            cache[adapter.name] = (row[0] if row else None, measured_at)
        return cache[adapter.name][0]

    def _measure_source(self, adapter: TimelineAdapter) -> None:
        # Persisted cadence survives new engine instances. These probes can
        # scan large sources, so ordinary five-minute passes reuse the sample.
        with self._dest_conn.cursor() as cursor:
            cursor.execute(self._dest_sql(
                "SELECT source_measured_at FROM @timeline_sync_state WHERE adapter = %s"
            ), (adapter.name,))
            row = cursor.fetchone()
        if row and datetime.now(tz=UTC) - row[0] < SOURCE_MEASUREMENT_INTERVAL:
            return
        newest = self._source_highwater(adapter)
        measured_at = self._source_highwaters[adapter.name][1]
        with self._dest_conn.cursor() as cursor:
            cursor.execute(self._dest_sql(
                "UPDATE @timeline_sync_state SET source_newest_ingest_at = %s, "
                "source_measured_at = %s WHERE adapter = %s AND source_measured_at < %s"
            ), (newest or BACKFILL_EPOCH, measured_at, adapter.name, measured_at))

    def _save_state(self, adapter: TimelineAdapter, state: _AdapterState, error: str = "") -> None:
        with self._dest_conn.cursor() as cursor:
            cursor.execute(
                self._dest_sql(
                    """
                    INSERT INTO @timeline_sync_state AS tss (
                        adapter, backfill_cursor_event_ts, backfill_cursor_event_id, backfill_done,
                        watermark_ingest_ts, watermark_event_id, last_run_at, last_error, updated_at,
                        adapter_signature, last_reconcile_at
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, now(), %s, now(), %s, %s)
                    ON CONFLICT (adapter) DO UPDATE SET
                        backfill_cursor_event_ts = EXCLUDED.backfill_cursor_event_ts,
                        backfill_cursor_event_id = EXCLUDED.backfill_cursor_event_id,
                        backfill_done = EXCLUDED.backfill_done,
                        -- The stored watermark only ever moves forward. The
                        -- fast lane (run_incremental, called from a source's
                        -- own ingest run) can advance it while a scheduled
                        -- full pass still holds an older copy in memory; the
                        -- full pass's later saves must not rewind it, or the
                        -- next incremental re-reads rows the fast lane
                        -- already landed.
                        watermark_ingest_ts = CASE
                            WHEN (EXCLUDED.watermark_ingest_ts, EXCLUDED.watermark_event_id)
                                 > (tss.watermark_ingest_ts, tss.watermark_event_id)
                            THEN EXCLUDED.watermark_ingest_ts
                            ELSE tss.watermark_ingest_ts END,
                        watermark_event_id = CASE
                            WHEN (EXCLUDED.watermark_ingest_ts, EXCLUDED.watermark_event_id)
                                 > (tss.watermark_ingest_ts, tss.watermark_event_id)
                            THEN EXCLUDED.watermark_event_id
                            ELSE tss.watermark_event_id END,
                        last_run_at = now(),
                        last_error = EXCLUDED.last_error,
                        updated_at = now(),
                        adapter_signature = EXCLUDED.adapter_signature,
                        last_reconcile_at = EXCLUDED.last_reconcile_at
                    """
                ),
                (
                    adapter.name,
                    state.backfill_cursor_ts,
                    state.backfill_cursor_id,
                    1 if state.backfill_done else 0,
                    state.watermark_ts,
                    state.watermark_id,
                    error,
                    self._stored_signature(adapter, state),
                    state.last_reconcile_at,
                ),
            )

    def _bump_counter(self, adapter: TimelineAdapter, column: str, amount: int) -> None:
        if amount <= 0:
            return
        assert column in ("backfill_rows", "incremental_rows")
        with self._dest_conn.cursor() as cursor:
            cursor.execute(
                self._dest_sql(
                    f"UPDATE @timeline_sync_state SET {column} = {column} + %s, updated_at = now() "
                    "WHERE adapter = %s"
                ),
                (amount, adapter.name),
            )

    # -- sync ----------------------------------------------------------------

    def _fetch(self, sql: str, params: dict[str, Any]) -> list[tuple[Any, ...]]:
        with self._source_conn.cursor() as cursor:
            cursor.execute(self._source_sql(sql), params)
            return cursor.fetchall()

    @contextmanager
    def _statements_end_by(self, deadline: float) -> Iterator[None]:
        """Postgres cancels whatever either connection still runs at ``deadline``."""
        connections = (self._source_conn, self._dest_conn)
        try:
            for conn in connections:
                with conn.cursor() as cursor:
                    remaining_ms = int((deadline - time.monotonic()) * 1000)
                    # 0 would mean no limit.
                    cursor.execute("SET statement_timeout = %s", (max(1, remaining_ms),))
            yield
        finally:
            for conn in connections:
                with conn.cursor() as cursor:
                    cursor.execute("SET statement_timeout = DEFAULT")

    def _upsert(self, adapter: TimelineAdapter, rows: list[tuple[Any, ...]], *, masked: bool = False) -> None:
        """``masked=True``: the caller already applied ``masked_rows`` (the scrub checks them first)."""
        if not rows:
            return
        if (adapter.mask_credentials or adapter.mask_cards) and not masked:
            rows = masked_rows(rows, include_cards=adapter.mask_cards, conversation=adapter.is_ai_conversation)
        invalid = [
            (str(row[0]) if row else "<missing event_id>", row[13] if len(row) > 13 else None)
            for row in rows
            if len(row) != len(TIMELINE_NORMALIZED_COLUMNS)
            or row[13] not in TIMELINE_PRIORITY_LABELS
        ]
        if invalid:
            event_id, priority = invalid[0]
            raise TimelinePriorityError(
                f"timeline adapter {adapter.name!r} emitted invalid priority {priority!r} "
                f"for event {event_id!r}; expected one of {', '.join(TIMELINE_PRIORITY_LABELS)}"
            )
        # Adapter queries are keyed by event_id, but guard against in-batch
        # duplicates anyway: ON CONFLICT DO UPDATE rejects them outright.
        deduped: dict[str, tuple[Any, ...]] = {}
        for row in rows:
            deduped[row[0]] = row
        values = [
            (adapter.name, row[0], row[1], row[2], row[13], row[3], row[4], row[5], row[6],
             row[7], row[8], adapter.source_table, row[9], row[10], row[11], row[12])
            for row in deduped.values()
        ]
        with self._dest_conn.cursor() as cursor:
            execute_values(
                cursor,
                timeline_upsert_sql(
                    table_ref=self._qualified_regclass("timeline_events", namespace=self._dest_schema),
                    sequence_ref=self._qualified_regclass(
                        "timeline_events_seq", namespace=self._dest_schema
                    ),
                ),
                values,
                template=_TIMELINE_INSERT_TEMPLATE,
                page_size=1000,
            )

    def _batch_limit(self, adapter: TimelineAdapter) -> int:
        return self._batch_size or adapter.batch_size

    def _run_incremental(self, adapter: TimelineAdapter, state: _AdapterState, deadline: float | None) -> int:
        total = 0
        batches = 0
        # Re-reading is bounded by the lag WINDOW, not by the budget above, but
        # a pathological source (every row restamped inside the window) must
        # still terminate.
        stale_batches = 0
        max_stale_batches = 8
        limit = self._batch_limit(adapter)
        # Restart a little behind the stored watermark so a row that committed
        # after the previous pass read -- but carries an earlier ingest stamp --
        # is still reachable. See TimelineAdapter.incremental_lag_hours.
        lag = timedelta(hours=adapter.incremental_lag_hours)
        # Always drain new rows first: a dense replay window can exceed the
        # stale-batch safety limit on every run and otherwise starve new work.
        # Rows at or below the saved watermark are re-reads, not new work.
        # Counting them would make every converged run report progress it did
        # not make, and `incremental_rows` is what tells an operator whether an
        # adapter is actually moving.
        forward_phase = bool(lag)
        cursor_ts, cursor_id = state.watermark_ts, state.watermark_id
        while True:
            rows = self._fetch(
                adapter.incremental_sql,
                {
                    "watermark_ts": cursor_ts,
                    "watermark_id": cursor_id,
                    "limit": limit,
                },
            )
            if not rows:
                # Forward-first sources replay only after the forward cursor is
                # drained. Start behind the NEW high-water mark: this protects
                # commits racing the catch-up pass without walking the entire
                # just-drained backlog a second time.
                if (
                    forward_phase
                    and not _past(deadline)
                    and not (
                        adapter.max_incremental_batches_per_run > 0
                        and batches >= adapter.max_incremental_batches_per_run
                    )
                ):
                    forward_phase = False
                    cursor_ts = max(
                        state.watermark_ts - lag,
                        datetime(1970, 1, 1, tzinfo=UTC),
                    )
                    cursor_id = ""
                    stale_batches = 0
                    continue
                break
            watermark_before = (state.watermark_ts, state.watermark_id)
            self._upsert(adapter, rows)
            fresh = sum(1 for row in rows if (row[12], row[0]) > watermark_before)
            last = rows[-1]
            cursor_ts, cursor_id = last[12], last[0]
            # The STORED watermark only ever moves forward. Re-reading the lag
            # window must not rewind it: an interrupted pass would then resume
            # even further back each time, and `watermark_age_seconds` would
            # report a regression that never happened.
            if (cursor_ts, cursor_id) > (state.watermark_ts, state.watermark_id):
                state.watermark_ts = cursor_ts
                state.watermark_id = cursor_id
                self._save_state(adapter, state)
            if fresh:
                self._bump_counter(adapter, "incremental_rows", fresh)
            total += fresh
            # A batch that only re-read the lag window must not spend the
            # bounded budget. `max_incremental_batches_per_run` exists to stop
            # ONE adapter's new work from starving the others; charging a
            # re-read to it silently converts a bounded adapter into one that
            # makes no progress at all. apple_message allows a single batch, so
            # before this its every run re-read the lag window and synced
            # nothing -- caught by the contact-identity re-emit test.
            if fresh:
                batches += 1
            else:
                stale_batches += 1
            batch_cap_reached = (
                adapter.max_incremental_batches_per_run > 0
                and batches >= adapter.max_incremental_batches_per_run
            )
            stop_for_budget = _past(deadline) or batch_cap_reached
            if forward_phase and len(rows) < limit and not stop_for_budget:
                forward_phase = False
                cursor_ts = max(
                    state.watermark_ts - lag,
                    datetime(1970, 1, 1, tzinfo=UTC),
                )
                cursor_id = ""
                stale_batches = 0
                continue
            if (
                len(rows) < limit
                or stop_for_budget
                or (not forward_phase and stale_batches >= max_stale_batches)
            ):
                break
        return total

    def _run_refresh(self, adapter: TimelineAdapter, deadline: float | None) -> int:
        """Re-walk (and re-upsert) the adapter's recent event window.

        Reuses the newest-first backfill query with a local cursor; upserts
        only bump seq when the normalized content (including priority)
        actually changed, so a converged window is close to free.
        """
        cutoff = datetime.now(tz=UTC) - timedelta(hours=adapter.refresh_hours)
        cursor_ts: datetime = BACKFILL_CURSOR_START
        cursor_id = ""
        total = 0
        limit = self._batch_limit(adapter)
        while not _past(deadline):
            rows = self._fetch(
                adapter.refresh_sql or adapter.backfill_sql,
                {
                    "cutoff_ts": cutoff,
                    "cursor_ts": cursor_ts,
                    "cursor_id": cursor_id,
                    "limit": limit,
                },
            )
            if not rows:
                break
            fresh = [row for row in rows if row[3] >= cutoff]
            self._upsert(adapter, fresh)
            total += len(fresh)
            if len(fresh) < len(rows) or len(rows) < limit:
                break
            last = rows[-1]
            cursor_ts, cursor_id = last[3], last[0]
        return total

    def _refresh_gmail_correspondents(self) -> None:
        """Maintain the addresses-Zach-has-written-to relationship table.

        Timeline-owned state (created by ensure_timeline_tables) consumed by
        the gmail adapter's known-correspondent rule. Refreshed from the
        source at most once per day; skipped when the source has no gmail.
        """
        timeline_correspondents = self._qualified_regclass("timeline_gmail_correspondents", namespace=self._dest_schema)
        with self._dest_conn.cursor() as cursor:
            cursor.execute("SELECT to_regclass(%s) IS NOT NULL", (timeline_correspondents,))
            if not cursor.fetchone()[0]:
                return
            cursor.execute(self._dest_sql("SELECT max(refreshed_at) FROM @timeline_gmail_correspondents"))
            last = cursor.fetchone()[0]
        if last is not None and datetime.now(tz=UTC) - last < timedelta(hours=24):
            return
        gmail_messages = self._qualified_regclass("gmail_messages", namespace=self._source_schema)
        with self._source_conn.cursor() as cursor:
            cursor.execute("SELECT to_regclass(%s) IS NOT NULL", (gmail_messages,))
            if not cursor.fetchone()[0]:
                return
            cursor.execute(self._source_sql(gmail_correspondents_sql()))
            rows = cursor.fetchall()
        with self._dest_conn.cursor() as cursor:
            cursor.execute(self._dest_sql("DELETE FROM @timeline_gmail_correspondents"))
            execute_values(
                cursor,
                self._dest_sql(
                    "INSERT INTO @timeline_gmail_correspondents (addr, n_sent_to, last_sent_at) "
                    "VALUES %s ON CONFLICT (addr) DO NOTHING"
                ),
                rows,
            )

    def _run_coverage_reconcile(
        self, adapter: TimelineAdapter, state: _AdapterState, deadline: float | None
    ) -> int:
        """Insert the rows a recent event window has that the timeline does not.

        C1 says everything synced eventually lands on `timeline.events`. Until
        this pass existed nothing enforced it: the incremental walk could skip a
        row permanently (see `incremental_lag_hours`), and the only other pass,
        `_run_refresh`, re-walks by event time to reconverge CONTENT -- it never
        asks whether a row is present at all. Measured 2026-08-26, Slack was
        missing 798 of 26,217 rows (3.0%) in one settled day and every health
        surface read `ok`, because "adapter is not erroring" was the only thing
        being checked.

        This asks the source the one question that matters -- which of your rows
        am I missing -- as an anti-join on the timeline's primary key. It repairs
        the gap whatever caused it, which is why it is a property and not a
        patch for one race.
        """

        if adapter.reconcile_hours <= 0 or not adapter.reconcile_sql:
            return 0
        # The sweep's cost is the WINDOW's size, not the number of gaps it
        # finds: measured on production 2026-08-26, slack_message took 24s to
        # sweep 48h whether it repaired 62,891 rows or none. Running that on
        # every pass (~288/day) would spend 2 hours of database time a day to
        # answer a question that changes slowly, so it runs on its own cadence.
        interval = timedelta(hours=adapter.reconcile_interval_hours)
        if interval and datetime.now(tz=UTC) - state.last_reconcile_at < interval:
            return 0
        # Anchor the window to the SOURCE's newest ingest, not to wall clock.
        # A source that is paused, slow, or on a skewed clock would otherwise
        # have an empty window and reconcile nothing -- reporting healthy for
        # exactly the reason it is not.
        newest_ingest = self._source_highwater(adapter)
        if newest_ingest is None:
            return 0
        window_start = newest_ingest - timedelta(hours=adapter.reconcile_hours)
        cursor_ts: datetime = BACKFILL_CURSOR_START
        cursor_id = ""
        total = 0
        limit = self._batch_limit(adapter)
        while not _past(deadline):
            rows = self._fetch(
                adapter.reconcile_sql,
                {
                    "window_start": window_start,
                    "cursor_ts": cursor_ts,
                    "cursor_id": cursor_id,
                    "adapter": adapter.name,
                    "limit": limit,
                },
            )
            if not rows:
                break
            self._upsert(adapter, rows)
            total += len(rows)
            self._bump_counter(adapter, "incremental_rows", len(rows))
            last = rows[-1]
            # Reconcile pages by ingest time, unlike the event-time backfill.
            cursor_ts, cursor_id = last[12], last[0]
            if len(rows) < limit:
                break
        state.last_reconcile_at = datetime.now(tz=UTC)
        self._save_state(adapter, state)
        if total:
            # Loud on purpose. A steady-state reconcile finds nothing; a nonzero
            # count means another pass is losing rows, and the number is the
            # evidence for which one.
            logger.warning(
                "timeline reconcile repaired %d missing %s rows in the last %.0fh",
                total,
                adapter.name,
                adapter.reconcile_hours,
            )
        return total

    def _run_targeted_page(
        self, adapter: TimelineAdapter, state: _AdapterState, deadline: float | None
    ) -> int:
        """Walk one page, or raise TargetedPageTimeout and leave the cursor where it was.

        The cursor and ``backfill_done`` move only once every row of the page is
        written, so a page that is cut short is read again, never skipped.
        """
        limit = self._batch_size or adapter.targeted_rewalk_batch_size or adapter.batch_size
        page_deadline = time.monotonic() + TARGETED_PAGE_MAX_SECONDS
        run_ends_first = deadline is not None and deadline < page_deadline
        if run_ends_first:
            page_deadline = deadline
        rows: list[tuple[Any, ...]] = []
        try:
            with self._statements_end_by(page_deadline):
                page = self._fetch(
                    adapter.targeted_rewalk_page_sql,
                    {
                        "cursor_ts": state.backfill_cursor_ts,
                        "cursor_id": state.backfill_cursor_id,
                        "limit": limit,
                    },
                )
            if page:
                with self._statements_end_by(page_deadline):
                    rows = self._fetch(
                        adapter.targeted_rewalk_sql,
                        {"event_ids": [row[1] for row in page]},
                    )
                with self._statements_end_by(page_deadline):
                    self._upsert(adapter, rows)
        except QueryCanceled as exc:
            raise TargetedPageTimeout(adapter.name, run_ended=run_ends_first) from exc
        if page:
            state.backfill_cursor_ts = page[-1][0]
            state.backfill_cursor_id = page[-1][1]
        # Decide completion from the inner page count, never the joined row
        # count, so an orphaned timeline row cannot terminate the walk early.
        if len(page) < limit:
            state.backfill_done = True
            state.targeted_rewalk = False
        self._save_state(adapter, state)
        self._bump_counter(adapter, "backfill_rows", len(rows))
        return len(rows)

    def _run_backfill_batch(
        self, adapter: TimelineAdapter, state: _AdapterState, deadline: float | None = None
    ) -> int:
        if state.targeted_rewalk:
            return self._run_targeted_page(adapter, state, deadline)
        limit = self._batch_limit(adapter)
        rows = self._fetch(
            adapter.backfill_sql,
            {
                "cursor_ts": state.backfill_cursor_ts,
                "cursor_id": state.backfill_cursor_id,
                "limit": limit,
            },
        )
        if rows:
            self._upsert(adapter, rows)
            last = rows[-1]
            state.backfill_cursor_ts = last[3]
            state.backfill_cursor_id = last[0]
        if len(rows) < limit:
            state.backfill_done = True
        self._save_state(adapter, state)
        self._bump_counter(adapter, "backfill_rows", len(rows))
        return len(rows)

    # A prune that runs away is far worse than the orphans it removes: the
    # sync engine has no undo and timeline.events is the read surface for every
    # agent. Refuse rather than delete when the proposed deletion is a large
    # share of the adapter's rows -- that shape means the authoritative query
    # returned a partial answer (a mid-rebuild derived table, a failed join),
    # not that history genuinely disappeared.
    PRUNE_MAX_FRACTION = 0.10
    PRUNE_MIN_KEEP = 50

    def _run_prune(self, adapter: TimelineAdapter) -> int:
        """Delete timeline rows whose source row no longer exists.

        The authoritative key set comes from the SOURCE database and the rows
        live in the DEST, which may be a different connection, so the live set
        is materialized rather than joined. That is affordable only because
        this is opt-in for reconciled derived sources, which are small.
        """
        live_ids = [row[0] for row in self._fetch(adapter.prune_sql, {})]
        events = self._qualified_regclass("timeline_events", namespace=self._dest_schema)
        with self._dest_conn.cursor() as cursor:
            cursor.execute(f"SELECT count(*) FROM {events} WHERE adapter = %s", (adapter.name,))
            total = int(cursor.fetchone()[0])
            if total == 0:
                return 0
            if not live_ids:
                # An empty authoritative set is indistinguishable from a broken
                # query, and deleting every row of an adapter is exactly the
                # runaway this guard exists for.
                logger.error(
                    "timeline prune refused for %s: the authoritative query returned no rows",
                    adapter.name,
                )
                return 0
            cursor.execute(
                f"SELECT count(*) FROM {events} WHERE adapter = %s AND NOT (event_id = ANY(%s))",
                (adapter.name, live_ids),
            )
            doomed = int(cursor.fetchone()[0])
            if doomed == 0:
                return 0
            # Clamp rather than refuse. A real backlog is legitimately large
            # -- production carried 4,944 orphans against 19,316 rows (25.6%)
            # when this shipped -- so a hard refusal would decline the exact
            # cleanup it exists for, forever. Deleting at most a tenth per run
            # converges that in a few passes while keeping any single mistake
            # small, visible, and recoverable from the run before it.
            budget = max(1, int(total * self.PRUNE_MAX_FRACTION))
            if total - doomed < self.PRUNE_MIN_KEEP:
                logger.error(
                    "timeline prune refused for %s: only %s of %s rows would survive; "
                    "the authoritative query is probably incomplete",
                    adapter.name,
                    total - doomed,
                    total,
                )
                return 0
            if doomed > budget:
                logger.warning(
                    "timeline prune clamped for %s: %s of %s rows are orphaned, "
                    "deleting %s this run and the rest on later runs",
                    adapter.name,
                    doomed,
                    total,
                    budget,
                )
            cursor.execute(
                f"""
                DELETE FROM {events}
                WHERE ctid IN (
                    SELECT ctid FROM {events}
                    WHERE adapter = %s AND NOT (event_id = ANY(%s))
                    LIMIT %s
                )
                """,
                (adapter.name, live_ids, budget),
            )
            deleted = cursor.rowcount
        logger.info("timeline prune removed %s orphaned rows for %s", deleted, adapter.name)
        return deleted

    # Deleting a retired adapter's rows is bounded per run for the same
    # reason the prune is: the engine has no undo, and timeline.events is the
    # read surface for every agent. A retirement is a handful of rows in
    # practice, so a small budget converges immediately and caps the blast
    # radius if a live adapter is ever named here by mistake.
    RETIRE_MAX_ROWS_PER_RUN = 5_000

    def _retire_removed_adapters(self) -> int:
        live = {adapter.name for adapter in TIMELINE_ADAPTERS}
        retired = [name for name in RETIRED_TIMELINE_ADAPTERS if name not in live]
        if not retired:
            return 0
        events = self._qualified_regclass("timeline_events", namespace=self._dest_schema)
        state = self._qualified_regclass("timeline_sync_state", namespace=self._dest_schema)
        deleted = 0
        with self._dest_conn.cursor() as cursor:
            for name in retired:
                cursor.execute(
                    f"""
                    DELETE FROM {events}
                    WHERE ctid IN (
                        SELECT ctid FROM {events} WHERE adapter = %s LIMIT %s
                    )
                    """,
                    (name, self.RETIRE_MAX_ROWS_PER_RUN),
                )
                removed = cursor.rowcount or 0
                deleted += removed
                if removed:
                    logger.info("timeline retired adapter %s: removed %s rows", name, removed)
                cursor.execute(f"SELECT count(*) FROM {events} WHERE adapter = %s", (name,))
                if int(cursor.fetchone()[0]) == 0:
                    cursor.execute(f"DELETE FROM {state} WHERE adapter = %s", (name,))
        return deleted

    # -- fast lane -----------------------------------------------------------

    def _adapter_incremental_lock_key(self, adapter: TimelineAdapter) -> str:
        # Namespaced by destination schema so parallel test warehouses (one
        # schema per xdist worker) never contend with each other or production.
        return f"{self._dest_schema}|timeline_incremental|{adapter.name}"

    def _try_adapter_incremental_lock(self, adapter: TimelineAdapter) -> bool:
        with self._dest_conn.cursor() as cursor:
            cursor.execute(
                "SELECT pg_try_advisory_lock(hashtext(%s))",
                (self._adapter_incremental_lock_key(adapter),),
            )
            return bool(cursor.fetchone()[0])

    def _release_adapter_incremental_lock(self, adapter: TimelineAdapter) -> None:
        with self._dest_conn.cursor() as cursor:
            cursor.execute(
                "SELECT pg_advisory_unlock(hashtext(%s))",
                (self._adapter_incremental_lock_key(adapter),),
            )

    def _fast_lane_ready(self, adapter: TimelineAdapter) -> bool:
        """Only an adapter the scheduled pass has fully initialized may take the fast lane.

        First contact (choosing the initial watermark) and a definition change
        (resetting the backfill) are the scheduled pass's decisions; the fast
        lane never makes them, so it cannot race the reset or land rows under
        a signature the next full pass would immediately re-walk.
        """
        with self._dest_conn.cursor() as cursor:
            cursor.execute(
                self._dest_sql(
                    "SELECT backfill_done, adapter_signature FROM @timeline_sync_state WHERE adapter = %s"
                ),
                (adapter.name,),
            )
            row = cursor.fetchone()
        return (
            row is not None
            and bool(row[0])
            and row[1] == adapter_definition_signature(adapter)
        )

    def run_incremental(
        self,
        *,
        adapter_names: Sequence[str],
        max_seconds: float | None = None,
    ) -> list[AdapterSyncStats]:
        """The fast lane: incremental sync only, for the named adapters only.

        Called from a source's own ingest run the moment its rows land, so a
        message does not wait for the five-minute scheduled pass on top of
        the source's own poll. It does nothing the scheduled pass would not
        do next tick anyway -- no backfill, refresh, prune, reconcile, retire
        or correspondent refresh, and no source high-water probes -- and it skips
        rather than waits when the scheduled pass holds an adapter's incremental
        lock. Every adapter's outcome is reported; an adapter that was skipped
        carries no error.
        """
        self._connect()
        self._source_highwaters = {}
        deadline = time.monotonic() + max_seconds if max_seconds else None
        stats: list[AdapterSyncStats] = []
        for name in adapter_names:
            adapter = next((a for a in self._adapters if a.name == name), None)
            if adapter is None:
                raise ValueError(f"unknown timeline adapter {name!r}")
            stat = AdapterSyncStats(adapter=adapter.name)
            stats.append(stat)
            if _past(deadline):
                break
            if not self._fast_lane_ready(adapter):
                logger.info("timeline fast lane skipped %s: not yet initialized by the scheduled pass", adapter.name)
                continue
            if not self._try_adapter_incremental_lock(adapter):
                logger.info("timeline fast lane skipped %s: the scheduled pass holds its incremental lock", adapter.name)
                continue
            state = None
            try:
                state = self._load_state(adapter)
                stat.backfill_done = state.backfill_done
                stat.incremental_rows = self._run_incremental(adapter, state, deadline)
                self._save_state(adapter, state)
            except Exception as exc:  # noqa: BLE001 - the fast lane never fails ingestion
                logger.exception("timeline fast lane failed for %s", adapter.name)
                stat.error = str(exc)
                # Preserve an incremental failure as a health finding too.
                if state is not None:
                    self._save_state(adapter, state, error=str(exc))
            finally:
                self._release_adapter_incremental_lock(adapter)
        return stats

    def run(
        self,
        *,
        max_seconds: float | None = None,
        backfill_max_seconds: float | None = None,
    ) -> list[AdapterSyncStats]:
        """One sync pass: incremental for every adapter, then backfill, then reconcile.

        ``max_seconds`` bounds the whole pass. ``backfill_max_seconds`` bounds
        only the history re-walk inside it (``None`` = the pass budget, ``0`` =
        no backfill this pass): a changed adapter re-walks every row it owns,
        and at the full budget that wrote WAL faster than the archiver could
        ship it. Incremental sync is never throttled by it.
        """
        self._connect()
        self._source_highwaters = {}
        deadline = time.monotonic() + max_seconds if max_seconds else None
        stats: dict[str, AdapterSyncStats] = {
            adapter.name: AdapterSyncStats(adapter=adapter.name) for adapter in self._adapters
        }
        states: dict[str, _AdapterState] = {}
        failed: list[str] = []

        try:
            self._retire_removed_adapters()
        except Exception:  # noqa: BLE001 - cleanup must never stop ingestion
            logger.exception("timeline retired-adapter cleanup failed")

        try:
            self._refresh_gmail_correspondents()
        except Exception:  # noqa: BLE001 - the gmail adapter degrades, others run
            logger.exception("timeline gmail correspondent refresh failed")

        # Incremental is a distinct first phase. Refresh can be expensive even
        # when it changes nothing (Gmail's 72-hour rewalk was consuming most
        # of a production tick), so running each adapter's refresh immediately
        # after its incremental pass let the first adapter starve every source
        # behind it. C1 requires every source's new rows to get a turn before
        # any already-present history is reconsidered.
        for adapter in self._adapters:
            # The fast lane (run_incremental) holds this while it lands a
            # source's rows from that source's own ingest run; waiting here
            # would stall every adapter behind it, and it lasts seconds, so
            # the scheduled pass skips the adapter's incremental this tick.
            # The state row is still loaded so refresh/backfill/reconcile
            # below keep their turn.
            locked = self._try_adapter_incremental_lock(adapter)
            try:
                state = self._load_state(adapter)
                states[adapter.name] = state
                self._restart_after_parent(adapter, state, states)
                self._measure_source(adapter)
                if locked:
                    stats[adapter.name].incremental_rows = self._run_incremental(adapter, state, deadline)
                else:
                    logger.info("timeline incremental for %s skipped: fast lane holds its lock", adapter.name)
                stats[adapter.name].backfill_done = state.backfill_done
                # Heartbeat. `_save_state` stamps last_run_at, but every other
                # caller only reaches it when rows were WRITTEN, so a healthy
                # adapter with nothing to do looked identical to one that had
                # stopped running -- `run_age_seconds` meant "last wrote".
                self._save_state(adapter, state)
            except Exception as exc:  # noqa: BLE001 - keep other adapters running
                logger.exception("timeline incremental sync failed for %s", adapter.name)
                stats[adapter.name].error = str(exc)
                state = states.get(adapter.name)
                if state is not None:
                    self._save_state(adapter, state, error=str(exc))
                failed.append(adapter.name)
            finally:
                if locked:
                    self._release_adapter_incremental_lock(adapter)
            if _past(deadline):
                break

        # Content refresh and source-authoritative pruning are lower priority
        # than every adapter's incremental watermark. They retain registry
        # order, but only begin after the incremental phase above and stop at
        # the same whole-run deadline.
        for adapter in self._adapters:
            if _past(deadline):
                break
            state = states.get(adapter.name)
            if state is None or stats[adapter.name].error or not state.backfill_done:
                continue
            try:
                if adapter.refresh_hours > 0:
                    stats[adapter.name].refreshed_rows = self._run_refresh(
                        adapter, deadline
                    )
                if adapter.prune_sql and not _past(deadline):
                    stats[adapter.name].pruned_rows = self._run_prune(adapter)
            except Exception as exc:  # noqa: BLE001 - keep other adapters running
                logger.exception("timeline refresh/prune failed for %s", adapter.name)
                stats[adapter.name].error = str(exc)
                self._save_state(adapter, state, error=str(exc))
                failed.append(adapter.name)

        active = [
            adapter
            for adapter in self._adapters
            if adapter.name in states
            and not states[adapter.name].backfill_done
            and not stats[adapter.name].error
        ]
        backfill_deadline = deadline
        if backfill_max_seconds is not None:
            capped = time.monotonic() + backfill_max_seconds
            backfill_deadline = capped if deadline is None else min(deadline, capped)
        while active and not _past(backfill_deadline):
            for adapter in list(active):
                if adapter.backfill_after and any(
                    parent.name == adapter.backfill_after for parent in active
                ):
                    continue
                state = states[adapter.name]
                try:
                    stats[adapter.name].backfill_rows += self._run_backfill_batch(
                        adapter, state, deadline
                    )
                except TargetedPageTimeout as exc:
                    # Its cursor has not moved, so the next pass reads the page
                    # again. Cut short by the end of this run, that is all there
                    # is to it. A page that had its full time would only fail
                    # again, so say so where the adapter's health is read; the
                    # other adapters and the run itself carry on.
                    logger.warning("%s", exc)
                    if not exc.run_ended:
                        stats[adapter.name].error = str(exc)
                        self._save_state(adapter, state, error=str(exc))
                        failed.append(adapter.name)
                    active.remove(adapter)
                    continue
                except Exception as exc:  # noqa: BLE001
                    logger.exception("timeline backfill failed for %s", adapter.name)
                    stats[adapter.name].error = str(exc)
                    self._save_state(adapter, state, error=str(exc))
                    failed.append(adapter.name)
                    active.remove(adapter)
                    continue
                stats[adapter.name].backfill_done = state.backfill_done
                if state.backfill_done:
                    active.remove(adapter)
                if _past(backfill_deadline):
                    break

        # Coverage reconcile, LAST and STALEST-FIRST.
        #
        # Not inside the per-adapter loop above: that walks a fixed order, and
        # the sweep is the one pass whose cost does not shrink when there is
        # nothing to do (24s for slack_message either way). In fixed order the
        # first few adapters would spend the run's deadline every time and the
        # tail would never reconcile at all -- the same shape as the Slack
        # coverage rotation that silently forfeited a stage's turn on every run
        # that lost the lock, and went unnoticed for three months. Choosing the
        # adapter that has gone longest without a sweep makes starvation
        # impossible instead of unlikely.
        due = sorted(
            (
                adapter
                for adapter in self._adapters
                if adapter.name in states
                and states[adapter.name].backfill_done
                and not stats[adapter.name].error
            ),
            key=lambda adapter: states[adapter.name].last_reconcile_at,
        )
        for adapter in due:
            if _past(deadline):
                break
            state = states[adapter.name]
            try:
                previous_reconcile_at = state.last_reconcile_at
                stats[adapter.name].reconciled_rows = self._run_coverage_reconcile(
                    adapter, state, deadline
                )
                stats[adapter.name].reconcile_ran = (
                    state.last_reconcile_at > previous_reconcile_at
                )
            except Exception as exc:  # noqa: BLE001 - a sweep must never fail the run
                # Reconcile is a repair pass over data every other pass already
                # delivered. Failing the run on it would turn a self-healing
                # mechanism into an outage, so it reports and yields.
                logger.exception("timeline coverage reconcile failed for %s", adapter.name)

        if failed:
            raise TimelineSyncError(
                f"timeline sync failed for adapters: {', '.join(sorted(set(failed)))}",
                stats=list(stats.values()),
            )
        return list(stats.values())


class TimelineSyncError(RuntimeError):
    def __init__(self, message: str, *, stats: list[AdapterSyncStats] | None = None) -> None:
        super().__init__(message)
        self.stats = stats or []


class TargetedPageTimeout(RuntimeError):
    """One page of a targeted walk did not finish in time. ``run_ended``: the run's
    own deadline cut it short, not TARGETED_PAGE_MAX_SECONDS."""

    def __init__(self, adapter: str, *, run_ended: bool) -> None:
        self.run_ended = run_ended
        limit = "before the run ended" if run_ended else f"in {TARGETED_PAGE_MAX_SECONDS:.0f} s"
        super().__init__(
            f"timeline adapter {adapter!r}: a page of its targeted re-walk did not finish {limit}; "
            "its cursor has not moved"
        )


class TimelinePriorityError(ValueError):
    """An adapter did not classify a row into one of the five real tiers."""


def _past(deadline: float | None) -> bool:
    return deadline is not None and time.monotonic() >= deadline


def main(argv: Sequence[str] | None = None) -> int:
    """Manual/pump entrypoint.

    In production the Dagster asset drives the engine with source == dest.
    This CLI exists for development: point --source-url at the real warehouse
    (the session is forced read-only) and --dest-url at a local Postgres to
    build a local timeline without writing anything to the source.
    """
    from dotenv import load_dotenv
    import os

    load_dotenv()
    parser = argparse.ArgumentParser(description="Sync the unified timeline")
    parser.add_argument("--source-url", default=os.getenv("POSTGRES_DATABASE_URL", ""))
    parser.add_argument("--dest-url", default=os.getenv("TIMELINE_DATABASE_URL", ""))
    parser.add_argument("--source-schema", default="public")
    parser.add_argument("--dest-schema", default="public")
    parser.add_argument("--adapters", default="", help="comma-separated adapter names (default: all)")
    parser.add_argument("--batch-size", type=int, default=0)
    parser.add_argument("--max-seconds", type=float, default=0)
    parser.add_argument("--loop", type=float, default=0, help="re-run every N seconds")
    args = parser.parse_args(argv)

    adapters: Sequence[TimelineAdapter] = TIMELINE_ADAPTERS
    if args.adapters:
        adapters = [adapter_by_name(name.strip()) for name in args.adapters.split(",") if name.strip()]

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    engine = TimelineSyncEngine(
        source_url=args.source_url,
        dest_url=args.dest_url or None,
        source_schema=args.source_schema,
        dest_schema=args.dest_schema,
        adapters=adapters,
        batch_size=args.batch_size or None,
    )
    try:
        while True:
            started = time.monotonic()
            try:
                stats = engine.run(max_seconds=args.max_seconds or None)
            except TimelineSyncError as exc:
                stats = exc.stats
                logger.error("%s", exc)
            summary = {
                s.adapter: {
                    "backfill": s.backfill_rows,
                    "incremental": s.incremental_rows,
                    "done": s.backfill_done,
                    **({"error": s.error} if s.error else {}),
                }
                for s in stats
            }
            logger.info("timeline sync pass in %.1fs: %s", time.monotonic() - started, json.dumps(summary))
            if not args.loop:
                break
            time.sleep(args.loop)
    finally:
        engine.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
