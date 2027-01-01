"""Score the warehouse's contracts green / yellow / red from live evidence.

The 2026-08-26 audit was a day of agents reading health views, timing searches
and grepping the repo. This is that audit as a command, so "are we still
green" is a question with a cheap, repeatable answer instead of a re-audit.
Every verdict cites the numbers it was made from; a contract whose evidence is
unavailable reads yellow with the reason, never green by default. A contract
with a part nothing readable measures reads "not graded" and names what is
missing: the part that is measured can still turn it yellow or red, but never
green.

Run from a machine with `pdw` logged in:

    uv run python scripts/contract_audit.py            # table
    uv run python scripts/contract_audit.py --json     # machine-readable

Repo-side checks (registry exemptions, test names) read this checkout; live
checks go through `pdw sql --output json` against the read-only query role (C31, C33
and C36 also read GitHub's public API), so nothing here can write. At most two
database calls run at a time.
"""

from __future__ import annotations

import argparse
import json
import re
import statistics
import subprocess
import sys
import threading
import urllib.request
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass
from datetime import datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Callable, Sequence

from personal_data_warehouse.credential_redaction import credential_kinds
from personal_data_warehouse.pipeline_health_views import EXACT_CUT_SHARE_ATTENTION
from personal_data_warehouse.search_benchmark import (
    ATTENTION_PRIORITIES,
    CONTRACT_AUDIT_CLIENT,
    run_search,
)
from personal_data_warehouse.search_benchmark_runner import (
    LATENCY_P50_TARGET_MS,
    LATENCY_P90_TARGET_MS,
    MRR_FLOOR,
    SHORT_PROBE_QUERIES,
)

REPO_ROOT = Path(__file__).resolve().parents[1]

GREEN, YELLOW, RED = "green", "yellow", "red"
#: No readable surface measures (all of) it. Better than yellow, never green.
NOT_GRADED = "not graded"

#: The search latency the goal set for the tool, end to end through the CLI.
SEARCH_P50_TARGET_SECONDS = LATENCY_P50_TARGET_MS / 1000
SEARCH_P50_YELLOW_SECONDS = 5.0
SEARCH_ATTENTION_PRIORITIES = tuple(ATTENTION_PRIORITIES)
#: Three term bags plus the short shapes the guide teaches; the short ones are
#: the only queries the hybrid literal leg runs for.
SEARCH_PROBE_QUERIES = (
    "runway burn rate months cash remaining",
    "trip planning flights hotel booking",
    "invoice payment received thanks",
) + SHORT_PROBE_QUERIES


@dataclass
class Verdict:
    contract: str
    title: str
    status: str
    evidence: str


#: At most this many `pdw sql` calls at once, one connection each. C6's live
#: search probes are outside it: one hybrid search opens several connections, so
#: a run that must stay within two uses --skip-latency.
_DATABASE_SLOTS = threading.BoundedSemaphore(2)


def pdw_sql(intent: str, sql: str, *, timeout: float = 75.0) -> list[dict] | None:
    try:
        with _DATABASE_SLOTS:
            completed = subprocess.run(
                ["pdw", "sql", "--output", "json", "-q", intent, sql],
                capture_output=True, text=True, timeout=timeout,
            )
    except (OSError, subprocess.TimeoutExpired):
        return None
    if completed.returncode != 0:
        return None
    try:
        payload = json.loads(completed.stdout)
    except ValueError:
        return None
    if isinstance(payload, dict) and "rows" in payload:
        payload = payload["rows"]
    return payload if isinstance(payload, list) else None


def worst(statuses: list[str]) -> str:
    order = {RED: 3, YELLOW: 2, NOT_GRADED: 1, GREEN: 0}
    return max(statuses, key=lambda s: order[s]) if statuses else YELLOW


def _unavailable(contract: str, title: str, what: str) -> Verdict:
    return Verdict(contract, title, YELLOW, f"could not read {what}; verdict withheld")


def _latency_status(elapsed_seconds: float | None) -> str:
    if elapsed_seconds is None:
        return YELLOW
    if elapsed_seconds < SEARCH_P50_TARGET_SECONDS:
        return GREEN
    if elapsed_seconds < SEARCH_P50_YELLOW_SECONDS:
        return YELLOW
    return RED


def _validated_search_probe(
    query: str, *, priorities: Sequence[str]
) -> tuple[float | None, str]:
    """Run one canonical search and return only valid hybrid latency.

    ``run_search`` owns subprocess, JSON, payload-error, and priority-scope
    validation. The audit adds the two properties specific to a hybrid latency
    claim: the effective mode must still be hybrid and no keyword fallback may
    have occurred. Error details are deliberately collapsed to categories so
    audit evidence cannot expose returned rows, credentials, or private query
    text.
    """

    result = run_search(
        query,
        "hybrid",
        20,
        priorities=tuple(priorities),
        timeout=90.0,
        client_name=CONTRACT_AUDIT_CLIENT,
    )
    if result.error:
        issue = "scope_error" if "scope mismatch" in result.error else "search_error"
        return None, issue
    if result.mode != "hybrid":
        return None, "mode_mismatch"
    if result.fallback_reason:
        return None, "fallback"
    return result.elapsed_seconds, ""


def _graded(contract: str, title: str, statuses: Sequence[str], evidence: str, missing: str = "") -> Verdict:
    """The worst measured status, held below green while a part is unmeasured."""
    if missing:
        return Verdict(contract, title, worst([*statuses, NOT_GRADED]), f"{evidence}; not graded, missing: {missing}")
    return Verdict(contract, title, worst([*statuses]), evidence)


# --- contracts ----------------------------------------------------------------

def c1_timeline_coverage() -> Verdict:
    title = "everything synced lands on timeline.events"
    rows = pdw_sql("adapter health", "SELECT adapter, status FROM marts_ops.timeline_adapter_health")
    if rows is None:
        return _unavailable("C1", title, "marts_ops.timeline_adapter_health")
    failing = sorted(r["adapter"] for r in rows if r["status"] == "failing")
    backfilling = sorted(r["adapter"] for r in rows if r["status"] == "backfilling")
    late = sorted(r["adapter"] for r in rows if r["status"] == "late")
    status = RED if failing else (YELLOW if backfilling or late else GREEN)
    return Verdict("C1", title, status,
                   f"{len(rows)} adapters; failing={failing or 'none'}; "
                   f"late={late or 'none'}; backfilling={backfilling or 'none'}")


def c2_priority_tiers() -> Verdict:
    title = "five tiers, everything classified"
    rows = pdw_sql("priority mix", "SELECT source, priority, status, events_7d FROM marts_ops.timeline_priority_mix")
    if rows is None:
        return _unavailable("C2", title, "marts_ops.timeline_priority_mix")
    unclassified = [r for r in rows if r["priority"] == "unclassified" and int(r["events_7d"] or 0) > 0]
    unknown = any(r["status"] == "unknown" for r in rows)
    tiers = sorted({r["priority"] for r in rows})
    if unclassified:
        return Verdict("C2", title, RED, f"unclassified rows in the last 7 days: {[(r['source'], r['events_7d']) for r in unclassified]}")
    if unknown or not rows:
        return Verdict("C2", title, YELLOW, "priority-mix snapshot is stale or empty")
    if set(tiers) != {"self", "direct", "cc", "noise", "background"}:
        return Verdict("C2", title, YELLOW, f"five populated tiers required; saw {tiers}")
    quality = pdw_sql("priority correctness", "SELECT adapter, status, accuracy, missing FROM marts_ops.timeline_priority_correctness")
    if not quality:
        return Verdict("C2", title, RED, "labeled priority correctness is unmeasured")
    if any(r["status"] != "ok" for r in quality):
        return Verdict("C2", title, RED, "labeled priority correctness below 90% (missing counts as error)")
    # The screen timelapse as an independent witness of `self`: a channel whose
    # on-screen acts stop reaching `self` (or whose `self` sends had no screen in
    # use) is a classification or sync gap the labeled sample cannot see.
    screen = pdw_sql(
        "screen self audit",
        "SELECT channel, status, to_jsonb(s)->>'delivered_emails_missing' AS missing, "
        "to_jsonb(s)->>'delivered_emails_duplicated' AS duplicated "
        "FROM marts_ops.screen_self_audit s WHERE is_latest",
    )
    # Zach's own emails to his agents, counted from the deliveries themselves: a
    # missing or doubled one is a fact, not a weak signal from a screenshot.
    emails = next((r for r in screen or [] if r["channel"] == "agent_email"), None)
    if emails and emails["status"] == "failing":
        return Verdict("C2", title, RED, "emails from Zach to his agents are not each in `self` once: "
                       f"{emails['missing']} missing, {emails['duplicated']} counted twice")
    flagged = sorted(r["channel"] for r in screen or [] if r["status"] in ("failing", "attention"))
    if flagged:
        return Verdict("C2", title, YELLOW, f"screenshot-vs-self audit flags {flagged}")
    witness = "screen audit ok" if screen else "screen audit not yet recorded"
    return Verdict("C2", title, GREEN, f"{len(rows)} (source, tier) cells over 7 days; tiers seen {tiers}; {witness}")


def c3_agents_start_at_timeline() -> Verdict:
    title = "agents start at the timeline and filter by priority"
    rows = pdw_sql("agent usage", "SELECT source, status, right_start_rate, search_first_rate, aggregate_first, priority_filter_rate, sql_base_only_rate, sql_error_session_rate, sql_timeouts, pdw_sessions, scheduled_sessions FROM marts_ops.agent_usage WHERE source = 'all'")
    if not rows:
        return _unavailable("C3", title, "marts_ops.agent_usage (has the daily asset run?)")
    r = rows[0]
    ev = (f"right start {r['right_start_rate']} (search-first {r['search_first_rate']}, "
          f"{r.get('aggregate_first', 0)} aggregate-first sessions left out), "
          f"priority filter {r['priority_filter_rate']}, base-only SQL {r['sql_base_only_rate']}, "
          f"SQL-error sessions {r['sql_error_session_rate']}, timeouts {r['sql_timeouts']} "
          f"over {r['pdw_sessions']} PDW sessions ({r['scheduled_sessions']} schedule runs left out of the "
          f"first-move rates)")
    status = {"ok": GREEN, "attention": YELLOW}.get(str(r["status"]), YELLOW)
    return Verdict("C3", title, status, ev)


def _checksum_verdict() -> dict | None:
    """The database's page and structural integrity rows (marts_ops.collation_health)."""
    rows = pdw_sql(
        "database page integrity",
        "SELECT object_id, scope, status, detail FROM marts_ops.collation_health "
        "WHERE object_id = 'data_checksums' "
        "OR (scope IN ('index', 'heap') AND status IN ('failing', 'attention', 'unknown')) "
        "ORDER BY CASE WHEN object_id = 'data_checksums' THEN 0 ELSE 1 END, object_id",
    )
    if not rows:
        return None
    checksum_row = next(
        (r for r in rows if r.get("object_id") in (None, "data_checksums") and r.get("scope") not in ("index", "heap")),
        None,
    )
    structural_rows = [r for r in rows if r.get("scope") in ("index", "heap") and r.get("status") != "ok"]
    if checksum_row is None and not structural_rows:
        return None
    statuses = [str(r.get("status") or "unknown") for r in ([checksum_row] if checksum_row else []) + structural_rows]
    if "failing" in statuses:
        status = "failing"
    elif any(s != "ok" for s in statuses):
        status = next(s for s in statuses if s != "ok")
    else:
        status = "ok"
    details: list[str] = []
    if checksum_row and checksum_row.get("status") != "ok" and checksum_row.get("detail"):
        details.append(str(checksum_row["detail"]))
    for r in structural_rows[:3]:
        label = str(r.get("object_id") or r.get("scope"))
        detail = str(r.get("detail") or "")
        details.append(f"{label}={r.get('status')}" + (f" ({detail})" if detail else ""))
    if len(structural_rows) > 3:
        details.append(f"+{len(structural_rows) - 3} more index/heap row(s)")
    return {"status": status, "detail": "; ".join(details)}


def c4_raw_data_queryable() -> Verdict:
    title = "raw source data queryable via SQL"
    rows = pdw_sql("base schemas", "SELECT count(DISTINCT table_schema) AS n FROM information_schema.tables WHERE table_schema LIKE 'base\\_%'")
    if not rows:
        return _unavailable("C4", title, "information_schema through the query role")
    n = int(rows[0]["n"])
    evidence = f"{n} base_* schemas readable by the query role"
    # Readable schemas are not readable rows: on 2026-10-03 a corrupt TOAST
    # page made a full read of base_muse.events fail while 25 schemas counted.
    checksum = _checksum_verdict()
    if n == 0:
        return Verdict("C4", title, RED, evidence)
    if checksum is None:
        return Verdict("C4", title, YELLOW, evidence + "; page integrity unreadable")
    if checksum["status"] != "ok":
        return Verdict("C4", title, YELLOW, evidence + f"; page integrity {checksum['status']}: {checksum.get('detail') or ''}"[:400])
    return Verdict("C4", title, GREEN, evidence + "; no recent page checksum failure")


def c5_layering() -> Verdict:
    title = "base -> derived/marts -> timeline; enrichment reads the intermediate layer"
    text = (REPO_ROOT / "tests" / "test_repo_contracts.py").read_text(encoding="utf-8")
    attachment_exempt = re.search(r"ALLOWED_RAW_ATTACHMENT_SOURCES: dict\[str, str\] = \{(.*?)\}", text, re.S)
    exempt_entries = [line for line in (attachment_exempt.group(1) if attachment_exempt else "").splitlines()
                      if line.strip().startswith('"')]
    pending = len(re.findall(r'"pending marts_', text))
    status = GREEN if not exempt_entries and pending == 0 else YELLOW
    return Verdict("C5", title, status,
                   f"attachment raw-read exemptions={len(exempt_entries)}, 'pending marts_*' debts={pending}")


def _decimal_or_none(value: object) -> Decimal | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        parsed = Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError):
        return None
    return parsed if parsed.is_finite() else None


def _real_traffic_latency() -> tuple[str, str]:
    """Grade the two rolling windows using pressure sampled during each search."""
    rows = pdw_sql(
        "real search latency and host pressure",
        'SELECT "window", status, requests, errors, p50_ms, p90_ms, share_over_2s, '
        "slow_requests, idle_slow_requests, idle_slow_share, saturation_mix, slowest_leg_mix, "
        # Through to_jsonb: NULL, not an error, before the view gains the columns.
        "to_jsonb(l) ->> 'hybrid_requests' AS hybrid_requests, "
        "to_jsonb(l) ->> 'exact_cut_requests' AS exact_cut_requests, "
        "to_jsonb(l) ->> 'exact_cut_share' AS exact_cut_share "
        "FROM marts_ops.search_request_latency l "
        "WHERE \"window\" IN ('rolling_24h', 'rolling_7d') ORDER BY \"window\" LIMIT 2",
    )
    by_window = {row.get("window"): row for row in rows or []}
    statuses: list[str] = []
    evidence: list[str] = []
    for window in ("rolling_24h", "rolling_7d"):
        row = by_window.get(window)
        if row is None:
            statuses.append(YELLOW)
            evidence.append(f"{window}: unavailable")
            continue
        measured = (row.get("status") not in ("no_data", "unknown")
                    and row.get("requests", 0) >= 20
                    and row.get("p50_ms") is not None and row.get("p90_ms") is not None)
        idle_slow_share = _decimal_or_none(row.get("idle_slow_share"))
        if not measured:
            status = YELLOW
        elif row["p50_ms"] >= LATENCY_P50_TARGET_MS:
            status = RED
        # pdw SQL preserves PostgreSQL numeric shares as decimal strings.
        # Compare exactly, including values immediately below the 10% boundary;
        # missing or unparseable shares when idle_slow_requests >= 5 grade yellow.
        elif (row["p90_ms"] > LATENCY_P90_TARGET_MS
              or (row.get("idle_slow_requests", 0) >= 5
                  and (idle_slow_share is None or idle_slow_share >= Decimal("0.1")))
              or row.get("status") != "ok"):
            status = YELLOW
        else:
            status = GREEN
        statuses.append(status)
        evidence.append(
            f"{window}: {row.get('status')}, requests={row.get('requests')}, "
            f"errors={row.get('errors')}, p50={row.get('p50_ms')}ms, "
            f"p90={row.get('p90_ms')}ms (target {LATENCY_P90_TARGET_MS}ms), "
            f"share over 2s={row.get('share_over_2s')}, "
            f"idle slow={row.get('idle_slow_requests')}/{row.get('slow_requests')} "
            f"(share {row.get('idle_slow_share')}); per-search host pressure among slow searches: "
            f"{row.get('saturation_mix')}; slowest legs: {row.get('slowest_leg_mix')}; "
            f"literal leg cut={row.get('exact_cut_requests')}/{row.get('hybrid_requests')} "
            f"hybrid (share {row.get('exact_cut_share')}, attention at {EXACT_CUT_SHARE_ATTENTION})"
        )
    return worst(statuses), "; ".join(evidence)


def c6_performance(*, skip_probes: bool = False) -> Verdict:
    title = "responds fast (search p50 and p90 within 2s)"
    real_status, real_evidence = _real_traffic_latency()
    if skip_probes:
        return Verdict("C6", title, worst([YELLOW, real_status]),
                       f"latency probe skipped; real traffic: {real_evidence}")
    scopes: dict[str, tuple[str, ...]] = {
        "all tiers": (),
        "attention (self,direct,cc)": SEARCH_ATTENTION_PRIORITIES,
    }
    timings: dict[str, list[float]] = {name: [] for name in scopes}
    errors = {name: 0 for name in scopes}

    # Paired and serial: concurrent probes are a load test, not single-user
    # latency. Alternate the first scope so cache warmth cannot consistently
    # favour either path.
    for index, query in enumerate(SEARCH_PROBE_QUERIES):
        order = list(scopes.items())
        if index % 2:
            order.reverse()
        for scope_name, priorities in order:
            elapsed, issue = _validated_search_probe(query, priorities=priorities)
            if issue:
                errors[scope_name] += 1
            else:
                assert elapsed is not None
                timings[scope_name].append(elapsed)

    p50s = {
        name: statistics.median(values) if values else None
        for name, values in timings.items()
    }
    scope_statuses = []
    for name in scopes:
        # An invalid response is a search failure, not a very fast latency
        # sample. Keep it in the grade even when other probes succeeded.
        scope_statuses.append(RED if errors[name] else _latency_status(p50s[name]))
    status = worst([*scope_statuses, real_status])

    # This row sampled host pressure while ITS older persisted probes ran. It
    # is useful context, but cannot establish what the host was doing during
    # the just-completed audit probes.
    bench = pdw_sql(
        "search benchmark saturation",
        "SELECT saturation, io_pressure_full_avg10, cpu_pressure_some_avg10, load_1m, cpu_count, latency_p50_ms, collected_at"
        " FROM marts_ops.search_benchmark WHERE mode = 'hybrid' ORDER BY collected_at DESC NULLS LAST LIMIT 1",
    )
    b = (bench or [None])[0]
    if b:
        host = (
            f"historical benchmark context at {str(b['collected_at'])[:16]}: "
            f"host {b['saturation']} (io full {b['io_pressure_full_avg10']}%, "
            f"cpu some {b['cpu_pressure_some_avg10']}%, load "
            f"{b['load_1m']}/{b['cpu_count']}, p50 {b['latency_p50_ms']}ms)"
        )
    else:
        host = "no historical benchmark host-pressure context available"

    current_slow_or_invalid = any(
        errors[name]
        or p50s[name] is None
        or p50s[name] >= SEARCH_P50_TARGET_SECONDS
        for name in scopes
    )
    if current_slow_or_invalid:
        pressure = (
            "no contemporaneous host-pressure measurement for the current "
            "slow/invalid probes; bottleneck saturation is not established"
        )
    else:
        pressure = (
            "current probes have no contemporaneous host-pressure measurement; "
            "fast responses do not require a saturation claim"
        )

    scope_evidence = []
    for name in scopes:
        p50 = p50s[name]
        p50_text = f"{p50:.2f}s" if p50 is not None else "unmeasured"
        scope_evidence.append(
            f"{name}: {len(timings[name])}/{len(SEARCH_PROBE_QUERIES)} valid, "
            f"p50 {p50_text}, errors={errors[name]}"
        )
    return Verdict(
        "C6",
        title,
        status,
        f"paired serial hybrid probes; {'; '.join(scope_evidence)}; {pressure}; {host}; "
        f"real traffic: {real_evidence}",
    )


def c7_pipeline_health() -> Verdict:
    """Health is INSPECTABLE: every level readable, current, and able to say why.

    A source that is down and says so on /pipelines is this contract working;
    whether that source is healthy is graded by its own contract (C11, S1-S6).
    Until 2026-09-30 this check graded the data state, so a ChatGPT token about
    to expire read C7 red while every health surface was doing its job.
    """
    title = "pipeline health inspectable via SQL and web"
    levels = {
        "pipeline_health": (
            "pipeline health",
            "SELECT pipeline, status, snapshot_age_seconds FROM marts_ops.pipeline_health",
        ),
        "table_freshness": (
            "table freshness", "SELECT count(*) AS n FROM marts_ops.table_freshness",
        ),
        "mart_view_health": (
            "mart health",
            "SELECT view_name, status, input_status, cause_pipelines, probe_status, "
            "snapshot_age_seconds FROM marts_ops.mart_view_health WHERE status NOT IN ('ok')",
        ),
        "timeline_adapter_health": (
            "adapter health",
            "SELECT count(*) AS n, count(*) FILTER (WHERE status = 'unknown') AS unknown "
            "FROM marts_ops.timeline_adapter_health",
        ),
        "collation_health": (
            "collation health", "SELECT count(*) AS n FROM marts_ops.collation_health",
        ),
    }
    results = {name: pdw_sql(intent, sql) for name, (intent, sql) in levels.items()}
    unreadable = sorted(name for name, rows in results.items() if rows is None)
    if unreadable:
        return Verdict("C7", title, RED, f"unreadable health levels: {', '.join(unreadable)}")

    grades = [GREEN]
    problems: list[str] = []
    pipelines = results["pipeline_health"] or []
    unknown = sorted(r["pipeline"] for r in pipelines if r.get("status") == "unknown")
    if unknown:
        grades.append(YELLOW)
        problems.append(f"pipelines with no current snapshot: {unknown}")
    adapters = (results["timeline_adapter_health"] or [{}])[0]
    if int(adapters.get("unknown") or 0):
        grades.append(YELLOW)
        problems.append(f"{adapters['unknown']} timeline adapters unknown")

    def causes(row: dict) -> list[str]:
        value = row.get("cause_pipelines") or []
        if isinstance(value, str):
            value = [part for part in value.strip("{}").split(",") if part]
        return list(value)

    unexplained = sorted(
        r["view_name"] for r in results["mart_view_health"] or []
        if r.get("status") not in ("ok", "manual", "no_data", "unknown")
        and r.get("probe_status") in ("ok", "empty", "skipped_expensive")
        and not causes(r)
    )
    if unexplained:
        grades.append(YELLOW)
        problems.append(f"marts not ok with no named cause: {unexplained}")

    down = {r["pipeline"]: r["status"] for r in pipelines if r.get("status") not in ("ok", "manual", "unknown")}
    evidence = (
        f"{len(pipelines)} pipelines, {results['table_freshness'][0]['n']} tables, "
        f"{adapters.get('n', 0)} adapters, {results['collation_health'][0]['n']} collation rows readable"
        f"; {'; '.join(problems) if problems else 'every non-ok mart names its cause'}"
        f"; current state (graded by C11/S1-S6, not here): {down or 'all ok'}"
    )
    return Verdict("C7", title, worst(grades), evidence)


def c8_search_quality() -> Verdict:
    title = "one hybrid search, embeddings current, quality measured"
    rows = pdw_sql("search health", "SELECT component, status, seq_lag FROM marts_ops.search_health")
    if rows is None:
        return _unavailable("C8", title, "marts_ops.search_health")
    statuses = {r["component"]: r["status"] for r in rows}
    bench = pdw_sql(
        "search benchmark",
        "SELECT mode, status, probe_queries, latency_p50_ms, labeled_cases, mrr, errors, "
        "attention_priorities_json, attention_probe_queries, "
        "attention_latency_p50_ms, attention_labeled_cases, "
        "attention_comparable_cases, attention_found, attention_mrr, "
        "attention_errors, attention_recall_lost, attention_recall_gained, "
        "attention_recall_retained, all_relevant_lower_tier, collected_at "
        "FROM marts_ops.search_benchmark WHERE mode = 'hybrid'",
    )
    b = (bench or [None])[0]
    grades: list[str] = [GREEN]
    if not statuses:
        grades.append(YELLOW)
    elif any(s in ("failing", "unknown") for s in statuses.values()):
        grades.append(RED)
    elif any(
        s in ("attention", "late", "backfilling") for s in statuses.values()
    ):
        grades.append(YELLOW)

    if not b:
        grades.append(YELLOW)
        return Verdict(
            "C8",
            title,
            worst(grades),
            f"search_health {statuses}; no hybrid benchmark row yet",
        )

    def integer(name: str) -> int | None:
        value = b.get(name)
        try:
            return int(value) if value is not None else None
        except (TypeError, ValueError):
            return None

    def number(name: str) -> float | None:
        value = b.get(name)
        try:
            return float(value) if value is not None else None
        except (TypeError, ValueError):
            return None

    benchmark_status = str(b.get("status") or "unknown")
    if benchmark_status == "failing":
        grades.append(RED)
    elif benchmark_status in ("attention", "unknown", "no_data"):
        grades.append(YELLOW)

    all_probes = integer("probe_queries")
    all_p50_ms = number("latency_p50_ms")
    all_labels = integer("labeled_cases")
    all_mrr = number("mrr")
    all_errors = integer("errors")
    attention_probes = integer("attention_probe_queries")
    attention_p50_ms = number("attention_latency_p50_ms")
    attention_labels = integer("attention_labeled_cases")
    attention_comparable = integer("attention_comparable_cases")
    attention_mrr = number("attention_mrr")
    attention_errors = integer("attention_errors")

    for probes, p50_ms, errors in (
        (all_probes, all_p50_ms, all_errors),
        (attention_probes, attention_p50_ms, attention_errors),
    ):
        if probes is None or probes <= 0 or p50_ms is None or errors is None:
            grades.append(YELLOW)
        else:
            grades.append(_latency_status(p50_ms / 1000))
        if errors is not None and errors > 0:
            grades.append(RED)

    if all_labels is None or all_labels <= 0 or all_mrr is None:
        grades.append(YELLOW)
    elif all_mrr < MRR_FLOOR:
        grades.append(YELLOW)

    # The paired attention score describes what happened, but the all-tier
    # label set deliberately includes relevant noise/background rows that an
    # attention filter must exclude. Do not apply the all-tier MRR floor to it.
    if (
        attention_labels is None
        or attention_labels <= 0
        or attention_comparable is None
        or attention_comparable <= 0
        or attention_mrr is None
    ):
        grades.append(YELLOW)

    try:
        measured_priorities = tuple(json.loads(str(b.get("attention_priorities_json"))))
    except (TypeError, ValueError):
        measured_priorities = ()
    if measured_priorities != SEARCH_ATTENTION_PRIORITIES:
        grades.append(YELLOW)

    all_p50_text = f"{all_p50_ms:g}ms" if all_p50_ms is not None else "unmeasured"
    all_mrr_text = f"{all_mrr:g}" if all_mrr is not None else "unmeasured"
    attention_p50_text = (
        f"{attention_p50_ms:g}ms" if attention_p50_ms is not None else "unmeasured"
    )
    attention_mrr_text = (
        f"{attention_mrr:g}" if attention_mrr is not None else "unmeasured"
    )
    lower_tier = integer("all_relevant_lower_tier")
    if lower_tier is None:
        eligibility = "attention scoped relevance eligibility is not established by this schema"
    elif lower_tier > 0:
        eligibility = (
            f"{lower_tier} all-tier relevant answers were lower-tier; exclusions are expected"
        )
    else:
        eligibility = (
            "no lower-tier answer was identified, but eligible-only relevance is not "
            "independently labeled"
        )
    all_labels_text = str(all_labels) if all_labels is not None else "unmeasured"
    all_errors_text = str(all_errors) if all_errors is not None else "unmeasured"
    attention_probes_text = (
        str(attention_probes) if attention_probes is not None else "unmeasured"
    )
    attention_errors_text = (
        str(attention_errors) if attention_errors is not None else "unmeasured"
    )
    attention_labels_text = (
        str(attention_labels) if attention_labels is not None else "unmeasured"
    )
    attention_comparable_text = (
        str(attention_comparable)
        if attention_comparable is not None
        else "unmeasured"
    )
    evidence = (
        f"search_health {statuses}; benchmark {benchmark_status} at "
        f"{str(b.get('collected_at'))[:16]}: all-tier MRR {all_mrr_text} over "
        f"{all_labels_text} labels, p50 {all_p50_text}, errors={all_errors_text}; "
        f"attention p50 {attention_p50_text} over {attention_probes_text} probes, "
        f"errors={attention_errors_text}; attention MRR {attention_mrr_text} is "
        f"diagnostic, not graded against the all-tier floor; attention labels "
        f"{attention_labels_text}, comparable {attention_comparable_text}; {eligibility}"
    )
    return Verdict("C8", title, worst(grades), evidence)


def c9_one_way() -> Verdict:
    title = "one obvious way per surface"
    try:
        out = subprocess.run(["pdw", "list"], capture_output=True, text=True, timeout=30).stdout
    except (OSError, subprocess.TimeoutExpired):
        return _unavailable("C9", title, "pdw list")
    tools = set(re.findall(r"^\s*([a-z_]+)\b", out, re.M))
    # context joined on 2026-10-01: the one way to read a hit's conversation.
    expected = {"search", "context", "sql", "schema_overview", "describe_table", "run"}
    forbidden = {"query", "search_hybrid", "grep_rows"}
    ok = expected <= tools and not (forbidden & tools)
    return Verdict("C9", title, GREEN if ok else RED, f"CLI tools {sorted(tools & (expected | forbidden))}")


def c10_backups() -> Verdict:
    title = "database healthy, backed up, restore performed"
    # SELECT * so the audit reads both before and after a deploy adds columns.
    rows = pdw_sql("backup posture", "SELECT * FROM marts_ops.pgbackrest_health")
    if not rows:
        return Verdict("C10", title, RED, "marts_ops.pgbackrest_health has no row: backup existence is unobservable")
    r = rows[0]
    count = int(r["backup_count"] or 0)
    age_days = (float(r["full_age_seconds"]) / 86400) if r["full_age_seconds"] is not None else None
    restore_days = (float(r["restore_age_seconds"]) / 86400) if r.get("restore_age_seconds") is not None else None
    grades = [RED if count == 0 or r["status"] in ("failing",) else (YELLOW if r["status"] in ("late", "stale", "unknown", "attention") else GREEN)]
    # The database itself: a backup of corrupt pages is not "healthy" and
    # neither is the database it copied (2026-10-03).
    checksum = _checksum_verdict()
    if checksum is None:
        grades.append(YELLOW)
        integrity = "page integrity unreadable"
    else:
        grades.append(RED if checksum["status"] == "failing" else (GREEN if checksum["status"] == "ok" else YELLOW))
        integrity = f"page checksums {checksum['status']}" + (f" ({checksum.get('detail')})" if checksum["status"] != "ok" else "")
    backup_integrity = r.get("integrity_status")
    if backup_integrity in ("errors_detected", "no_clean_backup"):
        grades.append(RED if backup_integrity == "no_clean_backup" else YELLOW)
    elif backup_integrity != "ok":
        grades.append(YELLOW)
    return Verdict(
        "C10",
        title,
        worst(grades),
        f"{integrity}; {count} backups, status {r['status']}, backup integrity {backup_integrity or 'unreported'}"
        f" ({r.get('error_backup_count') or 0} flagged, newest clean {r.get('last_clean_backup_label') or 'none'}),"
        f" last full {age_days and f'{age_days:.1f}d'} ago; retention {r.get('expire_status')}"
        f"{' (' + r['last_expire_error'] + ')' if r.get('last_expire_error') else ''}; restore {r.get('restore_status')}"
        f" ({r.get('last_restore_label') or 'none'}, {restore_days and f'{restore_days:.1f}d'} ago)",
    )


def c11_source_slas() -> Verdict:
    title = "a source's own SLA is stated and detected"
    # Every source states its SLA (data_basis) and names the marts_ops view
    # that compares PDW with the source itself (sla_detector), or why no such
    # comparison can exist (sla_exemption). The collector
    # folds each detector's rows into sla_detector_status, so Slack, Plaid,
    # SimpleFIN, voice landing and the upstream comparison
    # (marts_ops.source_upstream_health) are all read here.
    slas = pdw_sql("source slas", """
        SELECT pipeline, data_basis, sla_detector, sla_detector_status, sla_exemption
        FROM marts_ops.pipeline_health WHERE kind = 'source' ORDER BY pipeline""")
    # A pipeline being down is still part of C11: browser_history failed for
    # nine days in October 2026 with C7 (which defers current state here) and
    # C11 both green. Manual pipelines never go stale, unknown is C7's grade,
    # and internal pipelines (pgbackrest, collation_health) are C10's.
    pipelines = pdw_sql("source pipeline health", """
        SELECT pipeline, status FROM marts_ops.pipeline_health
        WHERE kind IN ('source', 'derived', 'enrichment') AND status NOT IN ('ok', 'manual', 'unknown')
        ORDER BY pipeline""")
    if slas is None or pipelines is None:
        return _unavailable("C11", title, "marts_ops.pipeline_health (sla_detector, sla_exemption)")
    unstated = [r["pipeline"] for r in slas if not (r.get("data_basis") or "").strip()]
    undetected = [r["pipeline"] for r in slas if not r.get("sla_detector") and not (r.get("sla_exemption") or "").strip()]
    detected = [r for r in slas if r.get("sla_detector")]
    # An exemption says why no comparison with the source can exist; which
    # sources may claim one is pinned by tests/test_source_sla.py.
    exempt = [r["pipeline"] for r in slas if not r.get("sla_detector") and (r.get("sla_exemption") or "").strip()]
    # `away` (every host of the pipeline is a laptop asleep) stays named here: it
    # is no fault, but nothing is being observed, so it is not green either. A
    # pipeline with another host is already judged without the laptop. The same
    # goes for `ended` (every host is a wiped dev box).
    bad = [f"{r['pipeline']}:{r['sla_detector']}={r.get('sla_detector_status') or 'unknown'}"
           for r in detected if (r.get("sla_detector_status") or "unknown") not in ("ok", "quiet")]
    bad += [f"pipeline:{r['pipeline']}={r['status']}" for r in pipelines]
    if not slas or unstated or undetected:
        status = RED
    elif bad:
        status = YELLOW
    else:
        status = GREEN
    return Verdict(
        "C11",
        title,
        status,
        f"{len(slas)} sources: {len(detected)} detected against the source, {len(exempt)} exempt because no"
        f" comparison can exist ({', '.join(exempt) or 'none'});"
        f" no stated SLA: {unstated or 'none'}; neither detector nor exemption:"
        f" {undetected or 'none'}; pipelines down {len(pipelines)}; not ok: {bad or 'none'}",
    )


def s1_slack() -> Verdict:
    title = "Slack: everything synced, DMs current"
    rows = pdw_sql("slack recency", "SELECT conversation_type, status, refreshed_fraction, message_age_seconds FROM marts_ops.slack_conversation_health")
    if not rows:
        return _unavailable("S1", title, "marts_ops.slack_conversation_health")
    # Graded like S2/S3: `stale` is the view's fault level; `late` (a DM p95
    # over 900s but under an hour) and `unknown` are worth a look, not red.
    stale = [r["conversation_type"] for r in rows if r["status"] == "stale"]
    warn = [f"{r['conversation_type']}={r['status']}" for r in rows if r["status"] not in ("ok", "stale")]
    dm = next((r for r in rows if r["conversation_type"] == "im"), None)
    dm_age_h = (float(dm["message_age_seconds"]) / 3600) if dm and dm["message_age_seconds"] is not None else None
    if stale:
        status = RED
    elif warn or (dm_age_h is not None and dm_age_h > 24):
        status = YELLOW
    else:
        status = GREEN
    return Verdict("S1", title, status, f"stale types: {stale or 'none'}; other not ok: {warn or 'none'}; newest DM {dm_age_h and f'{dm_age_h:.1f}h'} ago")


def s2_voice() -> Verdict:
    title = "voice memos: every source transcribed fast, enriched, calendar-matched"
    # A recording the provider will never accept (rejected: no spoken audio,
    # too short) and an empty upload (size_bytes = 0, which the candidate
    # query excludes) are not a backlog; counting them read S2 red forever
    # on eighteen recordings nothing could ever transcribe.
    # Overdue is two days after the recording AND two days after PDW got it:
    # on 2026-10-25 a phone migration ingested 77 Google Recorder memos from
    # 2017-2022, and recorded_at alone counted all of them overdue four hours
    # in, while the hourly enrichment job was draining them.
    rows = pdw_sql("voice coverage", """
        WITH r AS (
            -- Untranscribable: an empty upload, a provider rejection (no spoken
            -- audio, too short), or a COMPLETED run whose transcript is empty
            -- because the audio is silent -- the mart shows NULL for all three.
            -- Joined on (source, recording_id): the id is unique within a source.
            SELECT r.*, (r.size_bytes = 0 OR EXISTS (
                        SELECT 1 FROM derived_voice_memos.transcription_runs run
                        WHERE run.source = r.source AND run.recording_id = r.recording_id
                          AND run.status IN ('rejected', 'completed'))) AS untranscribable
            FROM marts_voice_memos.recordings r WHERE r.is_deleted = 0)
        SELECT source, count(*) AS recordings,
               count(*) FILTER (WHERE transcript IS NULL AND NOT untranscribable
                                  AND recorded_at < now() - interval '2 days'
                                  AND ingested_at < now() - interval '2 days') AS untranscribed,
               count(*) FILTER (WHERE transcript IS NULL AND untranscribable) AS untranscribable,
               count(*) FILTER (WHERE summary IS NULL AND transcript IS NOT NULL
                                  AND recorded_at < now() - interval '2 days'
                                  AND ingested_at < now() - interval '2 days') AS unenriched,
               count(*) FILTER (WHERE calendar_event_id IS NOT NULL) AS matched
        FROM r GROUP BY source ORDER BY source""")
    if rows is None:
        return _unavailable("S2", title, "marts_voice_memos.recordings")
    backlog = sum(int(r["untranscribed"] or 0) + int(r["unenriched"] or 0) for r in rows)
    sources = {r["source"] for r in rows}
    expected = {"apple_voice_memos", "alice_voice_recordings", "apple_notes", "google_recorder"}
    coverage = GREEN if backlog == 0 and expected <= sources else (YELLOW if backlog < 10 else RED)
    evidence = "; ".join(f"{r['source']}: {r['recordings']} rec, {r['untranscribed']} untranscribed ({r['untranscribable']} untranscribable), {r['unenriched']} unenriched, {r['matched']} matched" for r in rows)
    if not expected <= sources:
        evidence += f"; no recordings yet from {', '.join(sorted(expected - sources))}"
    # Coverage cannot see speed: S2 read green on 2026-10-16 while a short memo
    # took p50 9 min to become a transcript. The landing view judges PDW's own
    # part against a 30 s p50: from the Mac for Apple (iCloud's leg is
    # reported only), and from the end of the recording for the Pixel, whose
    # uploader is PDW's own and runs on the phone.
    landing = pdw_sql("voice landing speed", """
        SELECT source, status, pdw_landing_p50_seconds, device_delivery_p50_seconds,
               end_to_transcript_p50_seconds, stuck_untranscribed
        FROM marts_ops.voice_memo_landing_health
        WHERE source IN ('apple_voice_memos', 'google_recorder') ORDER BY source""")
    if not landing:
        return Verdict("S2", title, worst([coverage, YELLOW]),
                       f"{evidence}; could not read marts_ops.voice_memo_landing_health, speed verdict withheld")
    speeds = []
    for row in landing:
        speeds.append({"ok": GREEN, "quiet": GREEN, "attention": YELLOW}.get(row["status"], RED))
        delivery = (f", iCloud p50 {row['device_delivery_p50_seconds']}s"
                    if row["device_delivery_p50_seconds"] is not None else "")
        evidence += (f"; {row['source']} landing {row['status']}: PDW p50 {row['pdw_landing_p50_seconds']}s (target 30s)"
                     f"{delivery}, end-to-transcript p50 {row['end_to_transcript_p50_seconds']}s, "
                     f"{row['stuck_untranscribed']} stuck")
    return Verdict("S2", title, worst([coverage, *speeds]), evidence)


def s3_finance() -> Verdict:
    title = "finances: every source, mortgage, liabilities, PE; receipts linked"
    stale = pdw_sql("valuation staleness", "SELECT kind, staleness, age_days FROM marts_finance.net_worth WHERE staleness <> 'ok'")
    if stale is None:
        # Pre-2026-08-27 deployments have no staleness column: judge by the
        # same per-kind refresh the view uses, computed here.
        stale = pdw_sql("valuation age", """
            SELECT kind, CASE WHEN CURRENT_DATE - as_of > 3 * expected THEN 'stale'
                              WHEN CURRENT_DATE - as_of > expected THEN 'late' ELSE 'ok' END AS staleness,
                   CURRENT_DATE - as_of AS age_days
            FROM (SELECT kind, as_of, CASE kind WHEN 'mortgage' THEN 35 WHEN 'property' THEN 120 WHEN 'vehicle' THEN 120
                       WHEN 'private_fund' THEN 120 WHEN 'receivable' THEN 120 WHEN 'other' THEN 120 ELSE 3 END AS expected
                  FROM marts_finance.net_worth) x
            WHERE CURRENT_DATE - as_of > expected""")
    kinds = pdw_sql("account kinds", "SELECT DISTINCT kind FROM marts_finance.net_worth")
    receipts = pdw_sql("receipt coverage", "SELECT decision, count(*) AS n FROM marts_finance.transaction_receipts GROUP BY 1") \
        or pdw_sql("receipt coverage", "SELECT decision, count(*) AS n FROM derived_receipts.transaction_receipts GROUP BY 1")
    if stale is None or kinds is None:
        return _unavailable("S3", title, "marts_finance.net_worth")
    have = {r["kind"] for r in kinds}
    missing = {"mortgage", "private_fund", "brokerage", "credit"} - have
    status = RED if any(r["staleness"] == "stale" for r in stale) or missing else (YELLOW if stale else GREEN)
    return Verdict("S3", title, status, f"kinds {sorted(have)}; missing {sorted(missing) or 'none'}; stale/late: {[(r['kind'], r['staleness'], r['age_days']) for r in stale] or 'none'}; receipts {receipts and {r['decision']: r['n'] for r in receipts}}")


#: C12's cap, shared with test_agents_md_fits_one_sitting: AGENTS.md is loaded
#: into every session in this repository.
AGENTS_MD_MAX_BYTES = 48 * 1024
#: CLAUDE.md is a symlink to it.
AGENTS_MD = REPO_ROOT / "AGENTS.md"

# A cited test file. With a directory it must exist at exactly that path: any
# .py under tests/ (helpers like tests/local_test_runtime.py included) or a Go
# *_test.go under app/. Bare (`test_timeline.py`, `guide_test.go`) it must
# exist somewhere under tests/ or app/ by that name.
_CITED_TEST_PATH = re.compile(
    r"(?<![\w./-])(tests/[\w./-]*?\.py|app/[\w./-]*?_test\.go|test_\w+\.py|\w+_test\.go)(?![\w.-])"
)
# A cited test function: Python `test_snake_case` or Go `TestCamelCase`. The
# lookahead keeps a file name's stem (test_timeline in test_timeline.py) out.
_CITED_TEST_NAME = re.compile(r"\b(test_\w+|Test[A-Z]\w*)\b(?!\.py)")


def cited_test_names(text: str) -> set[str]:
    """Every Python or Go test function a document names."""
    return set(_CITED_TEST_NAME.findall(text))


def cited_test_paths(text: str) -> set[str]:
    """Every test file a document names, as written (path or bare file name)."""
    return set(_CITED_TEST_PATH.findall(text))


def defined_test_names(root: Path = REPO_ROOT) -> set[str]:
    """Python test functions under tests/ (methods of test classes included)
    and Go test functions under app/."""
    defined: set[str] = set()
    for path in (root / "tests").rglob("*.py"):
        defined.update(
            re.findall(r"^[ \t]*(?:async[ \t]+)?def[ \t]+(test_\w+)\(", path.read_text(encoding="utf-8"), re.M)
        )
    for path in (root / "app").rglob("*_test.go"):
        defined.update(re.findall(r"^func (Test\w+)\(", path.read_text(encoding="utf-8"), re.M))
    return defined


def dangling_test_citations(text: str, root: Path = REPO_ROOT) -> list[str]:
    """The test names and test-file paths a document cites that do not exist."""
    defined = defined_test_names(root)
    missing = sorted(name for name in cited_test_names(text) if name not in defined)
    for cited in sorted(cited_test_paths(text)):
        if "/" in cited:
            found = (root / cited).is_file()
        else:
            where = root / ("app" if cited.endswith("_test.go") else "tests")
            found = next(where.rglob(cited), None) is not None
        if not found:
            missing.append(cited)
    return missing


def c12_future_developers() -> Verdict:
    """Future developers can read the contracts in one sitting, and every test
    AGENTS.md names, in any section, still exists (a rename must rename its
    mention, and a 'copy this test' pointer must point at a real test)."""
    title = "future developers understand and honor the contracts"
    text = AGENTS_MD.read_text(encoding="utf-8")
    size = len(text.encode("utf-8"))
    section = text.split("## The contracts", 1)[1].split("\n## ", 1)[0] if "## The contracts" in text else ""
    named = cited_test_names(text) | cited_test_paths(text)
    missing = dangling_test_citations(text)
    unindexed = sorted(
        p.name for p in (REPO_ROOT / "docs/agents").glob("*.md") if f"docs/agents/{p.name}" not in text
    )
    grades = [GREEN]
    if not section:
        grades.append(RED)
    if size > AGENTS_MD_MAX_BYTES:
        grades.append(RED)
    if missing or unindexed:
        grades.append(YELLOW)
    evidence = (
        f"AGENTS.md {size} bytes (cap {AGENTS_MD_MAX_BYTES}); cites {len(named)} tests and test files"
        f"{', missing: ' + ', '.join(missing) if missing else ', all exist'}"
        f"{'; docs/agents not indexed: ' + ', '.join(unindexed) if unindexed else ''}"
    )
    return Verdict("C12", title, worst(grades), evidence)


def _n(row: dict, key: str) -> int:
    return int(row.get(key) or 0)


def c23_permission() -> Verdict:
    """Every change PDW executed this week traces to a person's approval, or to
    a policy or approval token that person granted."""
    title = "nothing changes in Zach's accounts without his permission"
    # `pdw` approves only a policy change it proved narrows an existing limit.
    rows = pdw_sql("executed changes and their grants", """
        SELECT count(*) AS requests,
               count(*) FILTER (WHERE 'human' = ANY (g.grants)) AS human,
               count(*) FILTER (WHERE g.grants <> '{}' AND NOT 'human' = ANY (g.grants)) AS granted,
               count(*) FILTER (WHERE g.grants = '{}') AS untraced
        FROM (SELECT DISTINCT request_id FROM ops.upstream_mutation_operations
              WHERE executed_at > now() - interval '7 days') r
        CROSS JOIN LATERAL (
            SELECT coalesce(array_agg(DISTINCT e.actor_type), '{}') AS grants
            FROM ops.upstream_mutation_request_events e
            WHERE e.request_id = r.request_id AND e.event_type = 'approved'
              AND e.actor_type IN ('human', 'approval_token', 'policy', 'pdw')) g""")
    if not rows:
        return _unavailable("C23", title, "ops.upstream_mutation_operations and its request events")
    r = rows[0]
    return _graded(
        "C23", title, [RED if _n(r, "untraced") else GREEN],
        f"{_n(r, 'requests')} requests executed in 7 days: {_n(r, 'human')} approved by a person, "
        f"{_n(r, 'granted')} by a policy or token he granted, {_n(r, 'untraced')} with no grant",
        "a record of changes made outside PDW's approval queue (a connected tool's own write, a browser)",
    )


def c24_reviewable_requests() -> Verdict:
    title = "Zach sees exactly what he approves, on phone and web, fast"
    return _graded(
        "C24", title, [], "no readable surface measures this",
        "a recorded check that opens a real email, Slack and calendar request on the phone and the web and "
        "confirms the content, recipients, thread and attachments show, with load times on a poor connection",
    )


#: An approved change runs within seconds; past this it is stuck, not queued.
APPROVED_WAITING_MINUTES = 15


def c25_approved_happens_once() -> Verdict:
    title = "what Zach approves happens, once, in the right thread"
    # `due_at` is the approval or, for a scheduled change, its start time.
    # `sent_thread` is where the message landed: Gmail's own answer, or the
    # synced Slack message (the ledger's thread_ts is only what PDW sent, and
    # judges a reply no synced message shows). A Slack request may name a reply;
    # PDW posts under its parent and keeps the named one in thread_ts_requested.
    # A cancellation's reason is the canceller's own claim that Zach asked for it:
    # it is counted, never proof, and its text is never read out.
    rows = pdw_sql("approved request outcomes", f"""
        WITH o AS (
            SELECT o.id, o.status, o.operation, o.account, o.result_json,
                   o.payload_json, o.payload_json -> 'message' AS message,
                   greatest(o.approved_at, o.not_before) AS due_at
            FROM ops.upstream_mutation_operations o
            WHERE o.approved_at > now() - interval '7 days'
        ), events AS (
            SELECT e.mutation_id,
                   count(*) FILTER (WHERE e.event_type = 'executed') AS runs,
                   max(e.actor_type) FILTER (WHERE e.event_type = 'cancelled') AS cancelled_by,
                   bool_or(btrim(e.event_json ->> 'reason') <> '')
                       FILTER (WHERE e.event_type = 'cancelled') AS reasoned
            FROM o JOIN ops.upstream_mutation_operation_events e ON e.mutation_id = o.id
            WHERE e.event_type IN ('executed', 'cancelled') GROUP BY 1
        ), judged AS (
            SELECT o.*, coalesce(events.runs, 0) AS runs,
                   coalesce(events.cancelled_by, 'nobody named') AS cancelled_by,
                   coalesce(events.reasoned, false) AS reasoned,
                   o.status IN ('succeeded', 'observed') AS done,
                   o.status IN ('failed_terminal', 'failed_retryable', 'blocked_missing_credentials') AS failed,
                   o.status IN ('approved', 'executing') AS open,
                   o.operation = 'slack.send_message' AND slack.message_ts IS NULL AS unseen,
                   CASE o.operation
                       WHEN 'gmail.send_email' THEN coalesce(message ->> 'reply_to_thread_id', '')
                       WHEN 'slack.send_message' THEN CASE
                           WHEN payload_json ->> 'thread_ts' = result_json ->> 'thread_ts_requested'
                               THEN coalesce(result_json ->> 'thread_ts', '')
                           ELSE coalesce(payload_json ->> 'thread_ts', '') END
                       ELSE '' END AS asked_thread,
                   CASE o.operation
                       WHEN 'gmail.send_email' THEN result_json ->> 'thread_id'
                       WHEN 'slack.send_message' THEN coalesce(slack.thread_ts, result_json ->> 'thread_ts')
                   END AS sent_thread,
                   -- A reply header with no thread: Gmail files it as a new conversation.
                   o.operation = 'gmail.send_email' AND coalesce(message ->> 'in_reply_to', '') <> ''
                       AND coalesce(message ->> 'reply_to_thread_id', '') = ''
                       AND coalesce(message ->> 'forward_message_id', '') = '' AS threadless_reply
            FROM o
            LEFT JOIN events ON events.mutation_id = o.id
            LEFT JOIN base_slack.messages slack
                ON o.operation = 'slack.send_message' AND slack.account = o.account
               AND slack.team_id = o.result_json ->> 'team_id'
               AND slack.conversation_id = o.result_json ->> 'conversation_id'
               AND slack.message_ts = o.result_json ->> 'message_ts'
        )
        SELECT count(*) AS approved,
               count(*) FILTER (WHERE done) AS done,
               count(*) FILTER (WHERE failed) AS failed,
               count(*) FILTER (WHERE runs > 1) AS twice,
               count(*) FILTER (WHERE open AND due_at <= now() - interval '{APPROVED_WAITING_MINUTES} minutes') AS waiting,
               count(*) FILTER (WHERE open AND due_at > now() - interval '{APPROVED_WAITING_MINUTES} minutes') AS scheduled,
               count(*) FILTER (WHERE status = 'cancelled' AND cancelled_by = 'human') AS cancelled_by_person,
               count(*) FILTER (WHERE status = 'cancelled' AND cancelled_by <> 'human' AND reasoned) AS cancelled_with_reason,
               count(*) FILTER (WHERE status = 'cancelled' AND cancelled_by <> 'human' AND NOT reasoned) AS cancelled_no_reason,
               string_agg(DISTINCT operation || ' by ' || cancelled_by, ', ')
                   FILTER (WHERE status = 'cancelled' AND cancelled_by <> 'human') AS cancelled_what,
               count(*) FILTER (WHERE NOT done AND NOT failed AND NOT open AND status <> 'cancelled') AS other,
               count(*) FILTER (WHERE done AND (asked_thread <> '' OR threadless_reply)) AS replies,
               count(*) FILTER (WHERE done AND asked_thread <> '' AND unseen) AS unconfirmed,
               count(*) FILTER (WHERE done AND (threadless_reply
                   OR (asked_thread <> '' AND sent_thread IS DISTINCT FROM asked_thread))) AS detached
        FROM judged""")
    if not rows:
        return _unavailable("C25", title, "ops.upstream_mutation_operations, its events or base_slack.messages")
    r = rows[0]
    by_other = _n(r, "cancelled_with_reason") + _n(r, "cancelled_no_reason")
    evidence = (f"{_n(r, 'approved')} changes approved in 7 days: {_n(r, 'done')} done, {_n(r, 'failed')} failed, "
                f"{_n(r, 'twice')} ran twice, {_n(r, 'waiting')} waiting over {APPROVED_WAITING_MINUTES} minutes, "
                f"{_n(r, 'scheduled')} scheduled or just approved, {_n(r, 'cancelled_by_person')} cancelled by a person, "
                f"{by_other} never happened because something else cancelled them"
                f"{' (' + str(r['cancelled_what']) + ')' if r.get('cancelled_what') else ''}: "
                f"{_n(r, 'cancelled_with_reason')} with a recorded reason, {_n(r, 'cancelled_no_reason')} with none; "
                f"{_n(r, 'other')} ended another way; {_n(r, 'detached')} of {_n(r, 'replies')} replies left their thread "
                f"(by Gmail's answer and the synced Slack message; {_n(r, 'unconfirmed')} Slack replies are not in "
                f"base_slack, so only by what PDW sent)")
    if not _n(r, "approved"):
        return _graded("C25", title, [], evidence, "an approved change in the last 7 days to judge")
    if any(_n(r, key) for key in ("failed", "twice", "waiting", "detached")):
        status = RED
    elif _n(r, "cancelled_no_reason") or _n(r, "other"):
        status = YELLOW
    else:
        status = GREEN
    missing = []
    if _n(r, "cancelled_with_reason"):
        missing.append("a record that Zach asked for the cancellations a person did not make "
                       "(their reason is the canceller's own claim)")
    if _n(r, "unconfirmed"):
        missing.append("the landed copy of the Slack replies not in base_slack")
    return _graded("C25", title, [status], evidence, ", and ".join(missing))


def c26_phone_alerts() -> Verdict:
    title = "a new direct item alerts the phone once, and only when it should"
    health = pdw_sql("phone alert health", """
        SELECT status, android_accepted_24h, android_missing_24h FROM marts_ops.notification_health""")
    # The phone's notification log names the delivery it drew, except in the
    # plain style, which only the health view (it reads the payload) can match.
    week = pdw_sql("alerts sent and recorded", """
        WITH sent AS (
            SELECT d.id, d.device_id, n.adapter, n.event_id
            FROM marts_ops.notification_deliveries d
            LEFT JOIN marts_ops.notifications n ON n.id = d.notification_id
            WHERE d.status = 'provider_accepted'
              AND d.accepted_at BETWEEN now() - interval '7 days' AND now() - interval '30 minutes'
        ), phone AS (
            SELECT raw_json -> 'extras' ->> 'pdw.delivery_id' AS id, count(DISTINCT notification_key) AS alerts
            FROM base_android_notifications.events
            WHERE package_name = 'com.zachlatta.pdw' AND event_type = 'posted' AND event_source = 'listener'
              AND event_at > now() - interval '7 days 1 hour'
              AND raw_json -> 'extras' ? 'pdw.delivery_id'
            GROUP BY 1)
        SELECT count(*) AS sent, count(phone.id) AS seen,
               count(*) FILTER (WHERE phone.alerts > 1) AS twice,
               (SELECT count(*) FROM (SELECT 1 FROM sent WHERE event_id IS NOT NULL
                                      GROUP BY adapter, event_id, device_id HAVING count(*) > 1) x) AS repeated
        FROM sent LEFT JOIN phone ON phone.id = sent.id""")
    if not health or not week:
        return _unavailable("C26", title, "marts_ops.notification_health or the week's deliveries and phone log")
    h, w = health[0], week[0]
    unproven = _n(w, "sent") - _n(w, "seen")
    if str(h["status"]) in ("failing", "stale") or any(
            (_n(h, "android_missing_24h"), _n(w, "twice"), _n(w, "repeated"))):
        status = RED
    elif str(h["status"]) != "ok" or unproven or not _n(w, "sent"):
        status = YELLOW
    else:
        status = GREEN
    return _graded(
        "C26", title, [status],
        f"alerts {h['status']}; last 24 h: {_n(h, 'android_missing_24h')} of {_n(h, 'android_accepted_24h')} accepted "
        f"alerts never appeared on the phone; last 7 days: {_n(w, 'sent')} accepted, {_n(w, 'seen')} named in the "
        f"phone's log, {unproven} not named there (missing, or drawn without an id), "
        f"{_n(w, 'twice') + _n(w, 'repeated')} duplicated",
        "a record that each alert looks like its app and opens the right place, and that nothing already read, "
        "answered or muted alerted",
    )


#: Credential shapes distinctive enough to grade on. The label rules (`secret`,
#: `password`, `bearer_token`) also match ordinary code and docs.
_LABEL_KINDS = frozenset({"secret", "password", "bearer_token"})
_CREDENTIAL_ANCHOR = re.compile(
    r"(?i)pdw_|pdwa[tc]_|xox[a-z]|gh[pousr]_|github_pat_|sk_cdn_|apx_|sk-|akia|asia|private key|(?:irt|igt|isql|iaptc?)_|://[^\s/]*@")
_TEST_FILE = re.compile(r"(^|/)(tests?|fixtures|testdata)/|_test\.go$|\.test\.[a-z]+$")


def _distinct_credentials(text: str) -> set[str]:
    if not _CREDENTIAL_ANCHOR.search(text):
        return set()
    return set(credential_kinds(text)) - _LABEL_KINDS


@dataclass(frozen=True)
class RepoScan:
    files: int
    commits: int
    #: "name (kinds)" of what is not a test's own made-up value.
    leaks: tuple[str, ...]
    fakes: tuple[str, ...]


_REPO_SCANS: dict[tuple[Path, bool], RepoScan | None] = {}
_REPO_SCAN_LOCK = threading.Lock()


def repo_credentials(root: Path = REPO_ROOT, *, outgoing_only: bool = False) -> RepoScan | None:
    """Credentials in the current files and recent/outgoing commits, scanned once
    per run. Names files and kinds of credential, never a value."""
    key = (root, outgoing_only)
    with _REPO_SCAN_LOCK:
        if key not in _REPO_SCANS:
            _REPO_SCANS[key] = _scan_repo(root, outgoing_only=outgoing_only)
        return _REPO_SCANS[key]


def _has_origin_main(root: Path) -> bool:
    r = subprocess.run(
        ["git", "-C", str(root), "rev-parse", "--verify", "--quiet", "origin/main"],
        capture_output=True,
        text=True,
        timeout=15,
    )
    return r.returncode == 0


def _git_log_patches(root: Path, *, outgoing_only: bool) -> str:
    base_args = [
        "git", "-C", str(root), "log",
        "-p", "--unified=0", "--no-color", "--no-ext-diff", "--format=%x00%B%x00",
    ]
    if outgoing_only and _has_origin_main(root):
        return subprocess.run(
            [*base_args, "origin/main..HEAD"],
            capture_output=True, text=True, errors="replace", check=True, timeout=60,
        ).stdout
    try:
        return subprocess.run(
            [*base_args, "--since=7.days"],
            capture_output=True, text=True, errors="replace", check=True, timeout=60,
        ).stdout
    except subprocess.CalledProcessError as exc:
        # V2 gate/train containers run offline in --filter=blob:none partial clones where
        # historical blobs before origin/main are absent from the local object store.
        if "promisor" in (exc.stderr or "").lower() and _has_origin_main(root):
            return subprocess.run(
                [*base_args, "origin/main..HEAD"],
                capture_output=True, text=True, errors="replace", check=True, timeout=60,
            ).stdout
        raise


def _scan_repo(root: Path, *, outgoing_only: bool = False) -> RepoScan | None:
    try:
        tracked = subprocess.run(["git", "-C", str(root), "ls-files", "-z"],
                                 capture_output=True, text=True, check=True, timeout=30).stdout.split("\0")
        log = _git_log_patches(root, outgoing_only=outgoing_only)
    except (OSError, subprocess.SubprocessError):
        return None
    found: dict[str, set[str]] = defaultdict(set)
    files = 0
    for name in filter(None, tracked):
        try:
            text = (root / name).read_text(encoding="utf-8")
        except (OSError, UnicodeDecodeError):
            continue
        files += 1
        found[name] |= _distinct_credentials(text)
    # Added lines per file, and the messages, so a later removal still shows.
    added: dict[str, list[str]] = defaultdict(list)
    parts = log.split("\0")
    messages, patches = parts[1::2], parts[2::2]
    added["(commit message)"] = messages
    for patch in patches:
        name = ""
        for line in patch.splitlines():
            if line.startswith("+++ "):
                name = line[4:].removeprefix("b/")
            elif line.startswith("+"):
                added[name].append(line[1:])
    for name, lines in added.items():
        found[f"{name} in this week's commits"] |= _distinct_credentials("\n".join(lines))
    hits = {name: kinds for name, kinds in found.items() if kinds}
    fakes = sorted(name for name in hits if _TEST_FILE.search(name.removesuffix(" in this week's commits")))
    leaks = [f"{name} ({', '.join(sorted(kinds))})" for name, kinds in sorted(hits.items()) if name not in fakes]
    return RepoScan(files, len(messages), tuple(leaks), tuple(fakes))


def c27_public_repo(root: Path = REPO_ROOT) -> Verdict:
    title = "nothing private is in the public repo"
    scan = repo_credentials(root)
    if scan is None:
        return _unavailable("C27", title, "the repository's files and commits through git")
    return _graded(
        "C27", title, [RED if scan.leaks else GREEN],
        f"scanned {scan.files} files and {scan.commits} commits from the last 7 days for credentials: "
        f"{list(scan.leaks) or 'none'}; credential-shaped test values (read these by hand): "
        f"{list(scan.fakes) or 'none'}",
        "a recorded reading of the files and commits for other people's names and personal data, which no "
        "pattern can tell from invented ones",
    )


def c28_screen_captures() -> Verdict:
    title = "screen captures keep no incognito tabs or secrets"
    rows = pdw_sql("screen capture readings", """
        SELECT count(*) AS frames,
               count(*) FILTER (WHERE d.captured_at IS NULL) AS unread,
               count(*) FILTER (WHERE d.incognito) AS incognito
        FROM base_screen_timelapse.screenshots s
        LEFT JOIN (
            SELECT device, captured_at, display_index,
                   bool_or(window_title ~* '(incognito|inprivate|private browsing)') AS incognito
            FROM derived_screen_timelapse.descriptions
            WHERE captured_at > now() - interval '7 days' AND status = 'completed'
            GROUP BY 1, 2, 3) d USING (device, captured_at, display_index)
        WHERE s.captured_at > now() - interval '7 days'""")
    # The reading holds the frame's text as it was; the timeline copy is where
    # credentials and cards are masked, so a marker there means the frame that
    # was kept shows one. (No reading holds a literal marker.)
    masked = pdw_sql("masked screen text", r"""
        SELECT count(*) AS events,
               count(*) FILTER (WHERE search_text ~ '\[REDACTED:[a-z_]+:[0-9a-f]{6}\]'
                                   OR search_text ~ '\[card \*{4}[0-9]{4}\]') AS secrets
        FROM timeline.events
        WHERE adapter = 'screen_capture' AND occurred_at > now() - interval '7 days'""")
    if not rows or not masked:
        return _unavailable("C28", title, "base_screen_timelapse.screenshots, its readings or timeline.events")
    r, secrets = rows[0], _n(masked[0], "secrets")
    if _n(r, "incognito") or secrets:
        status = RED
    # The newest frames wait for the next reading pass; a tenth unread is a blind check.
    elif not _n(r, "frames") or not _n(masked[0], "events") or _n(r, "unread") * 10 > _n(r, "frames"):
        status = YELLOW
    else:
        status = GREEN
    return _graded(
        "C28", title, [status],
        f"{_n(r, 'frames')} frames kept in 7 days ({_n(r, 'unread')} without a reading): {_n(r, 'incognito')} titled "
        f"as a private window, {secrets} whose text shows a credential or card number",
        "a recorded look at a sample of the images themselves (a private window or secret the reading does not name)",
    )


def c29_archive() -> Verdict:
    title = "each source keeps its full history and its original files"
    # `no_file` rows are attachments that never had a file of their own:
    #  - Gmail: a multipart/* container, and a part Gmail reports as 0 bytes. (An
    #    attached message, message/*, also reports 0 and does have content.)
    #  - Apple Notes: a table, link, gallery or inline text, which the uploader
    #    names in `error`. A row per note revision, so judged per attachment;
    #    older revisions predate that wording, so one revision saying it is enough.
    files = pdw_sql("stored attachment files", """
        SELECT source, count(*) FILTER (WHERE stored OR NOT no_file) AS files,
               count(*) FILTER (WHERE stored) AS stored,
               count(*) FILTER (WHERE NOT stored AND no_file) AS no_file
        FROM (
            SELECT source, storage_backend <> '' AND storage_file_id <> '' AS stored,
                   source = 'gmail' AND (mime_type LIKE 'multipart/%'
                       OR (size_bytes = 0 AND mime_type NOT LIKE 'message/%')) AS no_file
            FROM marts_files.attachments
            WHERE is_deleted = 0 AND source NOT IN ('slack', 'apple_notes')
            UNION ALL
            SELECT 'apple_notes', bool_or(storage_backend <> '' AND storage_file_id <> ''),
                   bool_or(error LIKE '%attachment has no file;%')
            FROM base_apple_notes.attachments GROUP BY account, note_id, attachment_id
        ) f GROUP BY source ORDER BY source""")
    # Counting every Slack file through the mart times out; one row whose only
    # copy is Slack's own answers the question.
    slack = pdw_sql("slack file bytes", """
        SELECT source FROM marts_files.attachments
        WHERE source = 'slack' AND is_deleted = 0 AND is_external = 0 AND storage_backend = 'slack' LIMIT 1""")
    if not files or slack is None:
        return _unavailable("C29", title, "marts_files.attachments or base_apple_notes.attachments")
    none_kept = [r["source"] for r in files if _n(r, "files") and not _n(r, "stored")]
    none_kept += [r["source"] for r in slack]
    short = [f"{r['source']} lacks {_n(r, 'files') - _n(r, 'stored')} of {_n(r, 'files')}"
             for r in files if 0 < _n(r, "stored") < _n(r, "files")]
    whole = [f"{r['source']} {_n(r, 'files')}" for r in files if _n(r, "files") and _n(r, "stored") == _n(r, "files")]
    no_file = sum(_n(r, "no_file") for r in files)
    return _graded(
        "C29", title, [RED if none_kept else YELLOW if short else GREEN],
        f"sources that keep no copy of their files (only the original app has them): {none_kept or 'none'}; "
        f"shortfall, attachments with no stored file: {short or 'none'}; complete: {whole or 'none'}; left out: "
        f"{no_file} attachments that never had a file (Gmail containers and empty parts, Apple Notes tables, links, "
        f"galleries and inline text); an Apple Notes attachment is kept when any revision of its note has the file",
        "each source's own oldest item and item count to compare with base_* "
        "(marts_ops.source_upstream_health holds only the newest; marts_ops.google_reconciliation compares both, "
        "for Gmail, Calendar and Drive only), and a recorded opening of sample stored files",
    )


def c30_everything_through_pdw() -> Verdict:
    title = "agents reach every connected tool through PDW alone"
    rows = pdw_sql("connected tools", "SELECT connection, status FROM marts_ops.mcp_connection_health ORDER BY connection")
    if not rows:
        return _unavailable("C30", title, "marts_ops.mcp_connection_health")
    # `paused` is a connection switched off on purpose.
    grade = {"ok": GREEN, "paused": GREEN, "failing": RED}
    bad = [f"{r['connection']}={r['status']}" for r in rows if r["status"] not in ("ok", "paused")]
    return _graded(
        "C30", title, [grade.get(str(r["status"]), YELLOW) for r in rows],
        f"{len(rows)} connected tools; not working: {bad or 'none'}",
        "an inventory of the logins agents and bots hold on each host, to show none has its own login to a tool",
    )


#: Zach's ceiling for the entire suite, on GitHub and locally (ideally 15 s).
SUITE_SECONDS_TARGET = 30
SUITE_WORKFLOW = "python-tests.yml"
SUITE_STEP = "Test suite"
SUITE_LOOKBACK = 10
_GITHUB_REPO_API = "https://api.github.com/repos/zachlatta/personal-data-warehouse/actions"


def _github_json(path: str) -> dict | None:
    """GitHub's public API, without a credential: the repository is public."""
    request = urllib.request.Request(f"{_GITHUB_REPO_API}/{path}", headers={"User-Agent": "contract-audit"})
    try:
        with urllib.request.urlopen(request, timeout=20) as response:
            payload = json.load(response)
    except (OSError, ValueError):
        return None
    return payload if isinstance(payload, dict) else None


def latest_github_suite_run() -> tuple[float, str, str] | None:
    """(seconds, commit, finished) of the newest green suite measured on main.

    The suite runs in parts on separate machines, so its time is from the first
    part's start to the last part's end; one part's own time says nothing.
    """
    runs = _github_json(f"workflows/{SUITE_WORKFLOW}/runs?branch=main&status=success&per_page={SUITE_LOOKBACK}")
    for run in (runs or {}).get("workflow_runs", []):
        jobs = _github_json(f"runs/{run['id']}/jobs?per_page=100")
        if not jobs or not jobs.get("jobs"):
            return None
        # A green push can reuse an earlier suite and have no test timings of its own.
        if not any(job["name"].startswith("Tests") and job.get("conclusion") == "skipped" for job in jobs["jobs"]):
            break
    else:
        return None
    parts = [
        step for job in jobs["jobs"] for step in job.get("steps") or [] if step["name"] == SUITE_STEP
    ]
    if not parts or not all(step.get("started_at") and step.get("completed_at") for step in parts):
        return None
    started = min(datetime.fromisoformat(step["started_at"]) for step in parts)
    finished = max((step["completed_at"] for step in parts), key=datetime.fromisoformat)
    took = datetime.fromisoformat(finished) - started
    return took.total_seconds(), str(run["head_sha"])[:8], str(finished)


def c31_fast_test_suite() -> Verdict:
    title = f"the entire test suite runs in {SUITE_SECONDS_TARGET} seconds or less"
    latest = latest_github_suite_run()
    if latest is None:
        return _unavailable(
            "C31", title, f"suite timings from the latest {SUITE_LOOKBACK} successful runs on main ({SUITE_WORKFLOW})"
        )
    seconds, commit, finished = latest
    return _graded(
        "C31", title, [GREEN if seconds <= SUITE_SECONDS_TARGET else RED],
        f"GitHub's latest measured green suite on main took {seconds:.0f}s (target {SUITE_SECONDS_TARGET}s) at {commit}, {finished}",
        "a record of full local runs (the runner keeps per-test durations, not a run's wall clock) and of coverage",
    )


def c32_enrichment() -> Verdict:
    title = "agents enrich with PDW context, and no content is paid for twice"
    transcripts = pdw_sql("transcriptions paid for twice", """
        SELECT count(*) AS contents, count(*) FILTER (WHERE paid > 1) AS twice
        FROM (SELECT count(DISTINCT provider_transcript_id) AS paid
              FROM derived_voice_memos.transcription_runs
              WHERE status = 'completed' AND content_sha256 <> '' AND provider_transcript_id <> ''
              GROUP BY content_sha256, provider
              HAVING max(requested_at) > now() - interval '7 days') x""")
    # Every query asks for contents paid for this week, then counts all their
    # payments: content paid for long ago and again this week is a repeat. These
    # runs' subject is the content's own hash or, for a screen reading, its frame.
    runs = pdw_sql("enrichment runs paid for twice", """
        SELECT task_type, count(*) AS contents, count(*) FILTER (WHERE paid > 1) AS twice
        FROM (SELECT task_type, count(*) AS paid
              FROM ops.ai_processing_agent_runs
              WHERE status = 'completed'
                AND (subject_id ~ '^[0-9a-f]{64}$' OR task_type = 'screen_timelapse_description')
              GROUP BY task_type, subject_id, prompt_version, model
              HAVING max(started_at) > now() - interval '7 days') x
        GROUP BY task_type ORDER BY task_type""")
    # A photo run's subject is a thumbnail and an attachment run's is the
    # original, so grouping by subject cannot see one file bought by both. A
    # thumbnail whose photos do not all have one known original is not shared,
    # so it is not judged here either.
    originals = pdw_sql("originals paid for by two tasks", """
        SELECT count(*) AS contents, count(*) FILTER (WHERE tasks > 1) AS twice
        FROM (SELECT count(DISTINCT r.task_type) AS tasks
              FROM ops.ai_processing_agent_runs r
              LEFT JOIN (SELECT content_sha256, min(original_content_sha256) AS original
                         FROM marts_photos.canonical_renditions GROUP BY content_sha256
                         HAVING min(original_content_sha256) = max(original_content_sha256)
                            AND min(original_content_sha256) <> '') p
                ON r.task_type = 'photo_enrichment' AND p.content_sha256 = r.subject_id
              WHERE r.status = 'completed'
                AND r.task_type IN ('photo_enrichment', 'gmail_attachment_enrichment', 'whatsapp_media_enrichment',
                                    'apple_messages_attachment_enrichment', 'apple_notes_attachment_enrichment',
                                    'scan_enrichment', 'claude_duet_file_enrichment')
              GROUP BY COALESCE(p.original, r.subject_id)
              HAVING max(r.started_at) > now() - interval '7 days') x""")
    # Two frames can hold identical bytes; a reading copied from the other
    # (is_reused) cost nothing.
    frames = pdw_sql("identical screen frames paid for twice", """
        SELECT count(*) AS contents, count(*) FILTER (WHERE paid > 1) AS twice
        FROM (SELECT count(*) AS paid
              FROM derived_screen_timelapse.descriptions
              WHERE status = 'completed' AND is_reused = 0 AND content_sha256 <> ''
              GROUP BY content_sha256, prompt_version, model
              HAVING max(created_at) > now() - interval '7 days') x""")
    # Their subject is a record, not content: a recording, a transaction, a
    # pair of memos. A second run may be right (its context changed) or waste.
    skipped = pdw_sql("enrichment tasks not keyed by content", """
        SELECT task_type, count(*) AS runs FROM ops.ai_processing_agent_runs
        WHERE status = 'completed' AND started_at > now() - interval '7 days'
          AND subject_id !~ '^[0-9a-f]{64}$' AND task_type <> 'screen_timelapse_description'
        GROUP BY task_type ORDER BY task_type""")
    if not transcripts or not runs or not originals or not frames or skipped is None:
        return _unavailable("C32", title, "derived_voice_memos.transcription_runs, ops.ai_processing_agent_runs, "
                            "marts_photos.canonical_renditions or derived_screen_timelapse.descriptions")
    twice = {r["task_type"]: _n(r, "twice") for r in runs if _n(r, "twice")}
    for name, row in (("transcription", transcripts[0]), ("originals read by two tasks", originals[0]),
                      ("identical screen frames", frames[0])):
        if _n(row, "twice"):
            twice[name] = _n(row, "twice")
    left_out = [f"{r['task_type']} ({_n(r, 'runs')} runs)" for r in skipped]
    contents = _n(transcripts[0], "contents") + sum(_n(r, "contents") for r in runs)
    return _graded(
        "C32", title, [RED if twice else GREEN],
        f"{contents} contents transcribed or enriched in 7 days; paid for twice: {twice or 'none'}; not judged, "
        f"because the task is not keyed by content: {left_out or 'none'}",
        "whether those tasks repeated a payment, a graded sample of the week's results showing the names are right, "
        "and a check that enrichment is done by agents reading PDW rather than by fixed rules",
    )


def latest_main_suite_result() -> tuple[str, str] | None:
    """Return the latest non-cancelled workflow result and commit on main.

    A successful workflow can reuse a full suite from the same commit.
    """
    runs = _github_json(f"workflows/{SUITE_WORKFLOW}/runs?branch=main&status=completed&per_page=20")
    for run in (runs or {}).get("workflow_runs", []):
        if run.get("conclusion") in ("success", "failure", "timed_out", "startup_failure"):
            return str(run["conclusion"]), str(run["head_sha"])[:8]
    return None


#: The tests that hold a token to its own host, in both languages that send one.
TOKEN_HOST_GUARDS = (
    "test_fetcher_blocks_disallowed_metadata_or_url_with_zero_requests",
    "test_redirect_response_is_blocked_and_never_followed",
    "TestSlackFileStoreBlocksExternalAndDisallowedURLsWithZeroDownloadRequests",
    "TestSlackFileStoreBlocksRedirectResponsesWithoutFollowing",
    "TestSlackFileStoreHTTPClientNeverFollowsRedirects",
)


#: Whole tokens, by the kinds credential_redaction names: (the literals the
#: trigram index finds, the shape). Only what a prefix makes distinctive.
TOKEN_SHAPES: dict[str, tuple[tuple[str, ...], str]] = {
    "slack": (("xox",), r"xox[abcdeprs](\.xox[a-z])?-[A-Za-z0-9%-]{36,}"),
    "github": (("ghp_", "gho_", "ghu_", "ghs_", "ghr_", "github_pat_"),
               r"(^|[^A-Za-z0-9_-])(gh[pousr]_[A-Za-z0-9]{36,}|github_pat_[A-Za-z0-9_]{22,})"),
    "hack_club_cdn": (("sk_cdn_",), r"sk_cdn_[0-9a-f]{16,}"),
    "apx": (("apx_",), r"(^|[^A-Za-z0-9_-])apx_(?=[A-Za-z0-9_-]*[a-z])(?=[A-Za-z0-9_-]*[A-Z])(?=[A-Za-z0-9_-]*[0-9])[A-Za-z0-9_-]{20,}"),
    "anthropic_or_openai": (("sk-ant-", "sk-proj-"), r"(^|[^A-Za-z0-9_/.-])sk-(ant|proj)-[A-Za-z0-9_-]{20,}"),
    "pdw": (("pdw_",), r"pdw_[a-z0-9]{12,24}_[A-Za-z0-9_-]{30,}"),
    "pdw_approval": (("pdwat_", "pdwac_"), r"pdwa[tc]_[a-z2-7]{16}_[0-9a-f]{64}"),
    "intelligence": (("irt_", "igt_", "isql_", "iapt_", "iaptc_"),
                     r"(^|[^A-Za-z0-9_-])(irt|igt|isql|iaptc?)_[A-Za-z0-9_-]{42}[AEIMQUYcgkosw048]([^A-Za-z0-9_-]|$)"),
    # An access key id alone is public (it is in every signed link): a secret beside it is not.
    "aws": (("AKIA", "ASIA"), r"""(AKIA|ASIA)[A-Z0-9]{16}(.*[\s"'=:,;()<>|])[A-Za-z0-9/+]{40}($|[\s"'=:,;()<>|\\])"""),
}


def _token_scan_sql() -> str:
    # Plain ORs, not LIKE ANY: only these let the planner cut the trigram
    # matches to the week with the time index before it reads a row.
    literals = [*(text for likes, _ in TOKEN_SHAPES.values() for text in likes), "[REDACTED:"]
    found = " OR ".join("search_text LIKE '%" + text.replace("_", r"\_") + "%'" for text in literals)
    shapes = ",\n".join("count(*) FILTER (WHERE search_text ~ '" + shape.replace("'", "''") + f"') AS whole_{kind}"
                        for kind, (_, shape) in TOKEN_SHAPES.items())
    return rf"""
        SELECT source, {shapes},
               count(*) FILTER (WHERE search_text ~ '\[REDACTED:[a-z_]+_(token|key|claim):[0-9a-f]{{6}}\]'
                   AND regexp_replace(search_text, '\[REDACTED:(bearer_token|private_key):[0-9a-f]{{6}}\]', '', 'g')
                       ~ '\[REDACTED:[a-z_]+_(token|key|claim):[0-9a-f]{{6}}\]') AS masked,
               count(*) FILTER (WHERE search_text ~ '\[REDACTED:bearer_token:[0-9a-f]{{6}}\]') AS bearer
        FROM timeline.events
        WHERE occurred_at > now() - interval '7 days' AND ({found})
        GROUP BY source ORDER BY source"""


def c33_tokens_never_leak() -> Verdict:
    """Reads counts, sources, file names and kinds of token, never a value."""
    title = "session tokens never leak"
    lost = sorted(set(TOKEN_HOST_GUARDS) - defined_test_names())
    suite = latest_main_suite_result()
    scan = repo_credentials()
    # A whole token is a leak wherever it landed. A marker is a token that was
    # masked as it was stored: it had already been printed somewhere.
    rows = pdw_sql("tokens in the week's events", _token_scan_sql())
    if rows is None or scan is None:
        return _unavailable("C33", title, "timeline.events, or the repository through git")
    whole = [f"{kind} in {r['source']}: {_n(r, f'whole_{kind}')}"
             for r in rows for kind in TOKEN_SHAPES if _n(r, f"whole_{kind}")]
    masked = {r["source"]: _n(r, "masked") for r in rows if _n(r, "masked")}
    statuses = [
        RED if lost or whole or scan.leaks else GREEN,
        YELLOW if masked or suite is None or suite[0] != "success" else GREEN,
    ]
    ran = f"{suite[0]} at {suite[1]}" if suite else "unreadable"
    return _graded(
        "C33", title, statuses,
        f"{len(TOKEN_HOST_GUARDS) - len(lost)} of {len(TOKEN_HOST_GUARDS)} tests that a Slack token goes only to "
        f"Slack's file host exist (gone: {lost or 'none'}), newest finished suite run on main: {ran}; last 7 days of "
        f"events: whole tokens ({', '.join(TOKEN_SHAPES)}) {whole or 'none'}, known tokens printed and masked {masked or 'none'}, "
        f"other bearer values masked {sum(_n(r, 'bearer') for r in rows)}; credentials in the repository: "
        f"{list(scan.leaks) or 'none'}",
        "a test for every other token that it goes only to its own host; whole tokens with no distinctive prefix in "
        "the events (a session cookie, a bearer or labelled value, a plain sk- key: a search for these reads too much "
        "or cannot tell them from text), and private keys and passwords, which this check leaves out; whether a masked "
        "bearer value was a live token; and a reading of the server logs and of what each provider received",
    )


#: The coding agents whose sessions must arrive, by pipeline (`argon` is
#: Antigravity). Muse's stored sessions are kept, and new sessions of the hosted
#: agent (`muse`) must arrive too. Muse Code needs only what its uploaders report.
AGENT_PROVIDERS = ("claude_code", "codex", "pi", "argon")
KEPT_AGENT_PROVIDERS = ("muse", "muse_code")
#: A temporary dev box is named for the day it was made: <name>-YYYYMMDD-<hex>.
_TEMPORARY_BOX = re.compile(r"-20\d{6}-[0-9a-f]{6,}$")


#: The runbook that names every permanent development host with its uploader.
AGENT_HOSTS_DOC = REPO_ROOT / "docs/agents/agent-sessions/local-uploaders-and-hosts.md"


def permanent_hosts() -> tuple[str, ...]:
    """The hosts that do development work, as the uploader runbook names them:
    the Macs in its opening note, and a section for each Linux host."""
    text = AGENT_HOSTS_DOC.read_text(encoding="utf-8")
    macs = re.search(r"LaunchAgent below runs on \S+ Macs \(([^)]+)\)", text)
    linux = re.findall(r"^### ([a-z][a-z0-9-]*) \((?:Linux dev VM|the hypervisor)\)", text, re.M)
    return tuple(sorted({*(re.split(r",\s*", macs[1]) if macs else ()), *linux}))


def c34_agent_sessions() -> Verdict:
    title = "agent sessions are synced from every coding agent on every host"
    listed = ", ".join(f"'{provider}'" for provider in (*AGENT_PROVIDERS, "muse_code"))
    uploads = pdw_sql("agent transcripts per host", f"""
        SELECT pipeline, substr(scope, length(split_part(scope, '/', 1)) + 2) AS device, status, landed,
               observed_at IS NOT NULL AS observed, uncopied_since IS NOT NULL AS uncopied, missing_run_transcripts
        FROM marts_ops.source_upstream_health WHERE pipeline IN ({listed}) ORDER BY pipeline, scope""")
    # A second witness of what exists: where Intelligence says its bots ran.
    turns = pdw_sql("agents that ran per host", """
        SELECT coalesce(host, 'no host') AS host, coalesce(provider, 'no provider') AS provider, count(*) AS turns,
               count(*) FILTER (WHERE has_pdw_session = 1) AS arrived
        FROM marts_ai_conversations.bot_turns
        WHERE agent_id IS NOT NULL AND finished_at BETWEEN now() - interval '7 days' AND now() - interval '2 hours'
        GROUP BY 1, 2 ORDER BY 1, 2""")
    kept = pdw_sql("kept agent sessions", """
        SELECT source, count(*) AS sessions FROM derived_ai_conversations.sessions
        WHERE source IN ('muse', 'muse_code') GROUP BY source""")
    # Hosted Muse has a VM of its own, no development host. Its pipeline can be
    # ok while the detector says sessions are missing, so both count.
    muse = pdw_sql("new Muse sessions", """
        SELECT status, sla_detector_status FROM marts_ops.pipeline_health WHERE pipeline = 'muse'""")
    if not uploads or turns is None or kept is None or muse is None:
        return _unavailable("C34", title, "marts_ops.source_upstream_health, marts_ai_conversations.bot_turns, "
                            "derived_ai_conversations.sessions or marts_ops.pipeline_health")
    scopes = [r for r in uploads if r["pipeline"] in AGENT_PROVIDERS and r["device"]]
    statuses, bad = [GREEN], []
    for provider in AGENT_PROVIDERS:
        if not any(r["pipeline"] == provider for r in scopes):
            statuses.append(RED)
            bad.append(f"{provider} from no host")
    permanent = permanent_hosts()
    if not permanent:
        return _unavailable("C34", title, f"the permanent hosts named in {AGENT_HOSTS_DOC.name}")
    reported = {(r["pipeline"], r["device"]) for r in scopes if r["observed"]}
    lost = [host for host in permanent if host not in {device for _, device in reported}]
    if lost:
        statuses.append(RED)
        bad.append(f"no coding agent reports from {lost}")
    # A pair nobody reports is an agent that is not used there or one that is
    # not synced. Nothing says which, unless a bot ran there (below).
    silent = [f"{provider} on {host}" for host in permanent if host not in lost
              for provider in AGENT_PROVIDERS if (provider, host) not in reported]
    boxes = {r["device"] for r in uploads if _TEMPORARY_BOX.search(str(r["device"]))}
    for r in uploads:
        status = str(r["status"])
        if not r["device"]:
            statuses.append(YELLOW)
            bad.append(f"{r['pipeline']}: Intelligence host list unavailable")
            continue
        # Nothing looks at a wiped box again, so `unknown` is right for it. What
        # counts is whether the newest event it reported had landed, and that no
        # container session finished there without ever being copied out.
        if r["device"] in boxes and status == "unknown" and r["observed"] and not r["uncopied"]:
            grade, status = (GREEN, "ok") if _n(r, "landed") else (RED, "gone before its newest session landed")
        else:
            # `away` is a sleeping laptop, `unknown` a host that stopped reporting.
            grade = {"ok": GREEN, "away": GREEN, "ended": GREEN, "failing": RED}.get(status, YELLOW)
        statuses.append(grade)
        if grade != GREEN:
            missing = _n(r, "missing_run_transcripts")
            detail = f" ({missing} missing run transcript{'s' if missing != 1 else ''})" if missing else ""
            bad.append(f"{r['pipeline']} on {r['device']}={status}{detail}")
    for r in turns:
        if not _n(r, "arrived"):
            statuses.append(RED)
            bad.append(f"{r['provider']} on {r['host']}: {_n(r, 'turns')} bot turns ran, no session arrived")
    held = {r["source"]: _n(r, "sessions") for r in kept}
    gone = [source for source in KEPT_AGENT_PROVIDERS if not held.get(source)]
    if gone:
        statuses.append(RED)
        bad.append(f"kept sessions gone: {gone}")
    if not muse:
        statuses.append(YELLOW)
        bad.append("new Muse sessions: no muse row in marts_ops.pipeline_health")
    for r in muse:
        run, seen = str(r["status"]), str(r["sla_detector_status"] or "unknown")
        statuses += [{"ok": GREEN, "failing": RED}.get(status, YELLOW) for status in (run, seen)]
        if (run, seen) != ("ok", "ok"):
            bad.append(f"new Muse sessions: pipeline {run}, against its source {seen}")
    hosts = sorted({str(r["device"]) for r in scopes} - boxes)
    unknown = f"whether these are used, since no transcript of theirs was ever reported: {', '.join(silent)}; " if silent else ""
    return _graded(
        "C34", title, statuses,
        f"{len(AGENT_PROVIDERS)} coding agents ({', '.join(AGENT_PROVIDERS)}) on {len(hosts)} hosts ({', '.join(hosts)}; "
        f"{len(permanent) - len(lost)} of {len(permanent)} permanent ones) "
        f"and {len(boxes)} temporary boxes ({', '.join(sorted(boxes)) or 'none'}); bots ran on "
        f"{sorted({str(r['host']) for r in turns}) or 'no host'} in 7 days; missing or late: {bad or 'none'}; "
        f"kept from Muse: {held or 'none'}",
        f"{unknown}hosts outside Intelligence that never uploaded, and each wiped box's own sessions to compare with PDW",
    )


def c35_bot_logs() -> Verdict:
    title = "every bot turn's transcript and metadata lands within 2 hours"
    # A failed or canceled turn with no agent never started one, so it has no
    # transcript. Its metadata still has to be here.
    # A reused agent's turns share one session, so a matched session proves only
    # that one of them landed. Each turn needs an event of its own: inside its
    # time, which its agent's neighbouring turns bound, and a reply if it
    # succeeded. Some agents stamp events to the second, hence date_trunc.
    bots = pdw_sql("finished bot turns without a transcript or metadata", """
        WITH spans AS (
            SELECT t.*, date_trunc('second', greatest(started_at, lag(finished_at) OVER agent)) AS opens,
                   least(finished_at + interval '1 minute', lead(started_at) OVER agent) AS closes
            FROM marts_ai_conversations.bot_turns t
            WINDOW agent AS (PARTITION BY account, host, coalesce(agent_id, bot_turn_id) ORDER BY started_at, bot_turn_id)
        ), turns AS MATERIALIZED (
            SELECT * FROM spans WHERE finished_at BETWEEN now() - interval '7 days' AND now() - interval '2 hours')
        SELECT coalesce(t.bot_slug, 'no slug: ' || t.bot_id) AS bot, count(*) AS finished,
               count(*) FILTER (WHERE t.agent_id IS NULL AND t.status IN ('failed', 'canceled')) AS never_started,
               count(*) FILTER (WHERE NOT (t.agent_id IS NULL AND t.status IN ('failed', 'canceled'))
                   AND NOT EXISTS (
                       SELECT 1 FROM marts_ai_conversations.events e
                       WHERE e.source = t.session_source AND e.session_id = t.session_id
                         AND e.occurred_at BETWEEN t.opens AND t.closes
                         AND (e.role = 'assistant' OR t.status <> 'succeeded'))) AS no_transcript,
               count(*) FILTER (WHERE t.bot_slug IS NULL
                   OR (raw.trigger_message_id <> 0 AND NOT EXISTS (
                       SELECT 1 FROM base_intelligence.bot_messages m
                       WHERE m.account = raw.account AND m.message_id = raw.trigger_message_id))
                   OR (t.replied = 1
                       AND NOT EXISTS (SELECT 1 FROM base_intelligence.bot_messages m WHERE m.turn_id = raw.turn_id)
                       AND NOT EXISTS (SELECT 1 FROM base_intelligence.comms_messages m WHERE m.turn_id = raw.turn_id))
               ) AS no_metadata
        FROM turns t JOIN base_intelligence.bot_turns raw ON raw.account = t.account AND raw.turn_id = t.bot_turn_id
        GROUP BY 1 ORDER BY 1""")
    # Two witnesses of a turn PDW never received: a message that names it, and
    # the newest turn Intelligence itself reports.
    orphans = pdw_sql("messages of turns PDW does not hold", """
        SELECT count(DISTINCT m.turn_id) AS turns
        FROM (SELECT turn_id, created_at FROM base_intelligence.bot_messages
              UNION ALL SELECT turn_id, created_at FROM base_intelligence.comms_messages) m
        WHERE m.turn_id <> '' AND m.created_at BETWEEN now() - interval '7 days' AND now() - interval '2 hours'
          AND NOT EXISTS (SELECT 1 FROM base_intelligence.bot_turns t WHERE t.turn_id = m.turn_id)""")
    newest = pdw_sql("newest bot turn against Intelligence", """
        SELECT status FROM marts_ops.source_upstream_health WHERE pipeline = 'intelligence'""")
    if not bots or not orphans or newest is None:
        return _unavailable("C35", title, "a finished bot turn in marts_ai_conversations.bot_turns, "
                            "base_intelligence or marts_ops.source_upstream_health")
    bad = [f"{r['bot']}: {_n(r, 'no_transcript')} without a transcript, {_n(r, 'no_metadata')} without metadata"
           for r in bots if _n(r, "no_transcript") or _n(r, "no_metadata")]
    seen = sorted({str(r["status"]) for r in newest}) or ["unknown"]
    statuses = [RED if bad or _n(orphans[0], "turns") else GREEN]
    statuses += [GREEN if status == "ok" else RED if status == "failing" else YELLOW for status in seen]
    return _graded(
        "C35", title, statuses,
        f"{sum(_n(r, 'finished') for r in bots)} turns of {len(bots)} bots finished in the last 7 days and over 2 hours "
        f"ago; missing: {bad or 'none'}; {sum(_n(r, 'never_started') for r in bots)} never started an agent, so have no "
        f"transcript; {_n(orphans[0], 'turns')} turns known only from their messages; newest turn against "
        f"Intelligence: {', '.join(seen)}",
        "turns PDW never received (it compares only the newest one with Intelligence, whose own list of turns no "
        "readable surface holds)",
    )


def c36_starts_on_any_machine() -> Verdict:
    title = "the repo starts on any machine with everything an agent needs"
    suite = latest_main_suite_result()
    if suite is None:
        return _unavailable("C36", title, f"the newest finished {SUITE_WORKFLOW} run from GitHub")
    return _graded(
        "C36", title, [GREEN if suite[0] == "success" else YELLOW],
        f"GitHub's latest {SUITE_WORKFLOW} result on main was {suite[0]} at {suite[1]}. "
        "The workflow can reuse a full suite that passed on the same commit",
        "a recorded start on a fresh machine with no manual steps, then the full suite (GitHub's machine is prepared "
        "by the workflow's own setup steps, which a new checkout does not have)",
    )


#: What a reviewer can edit, by kind of request (edit_specs.go), and the page inside the chat that saves it.
EDIT_SPECS = REPO_ROOT / "app/internal/mutations/edit_specs.go"
IN_CHAT_REVIEW = REPO_ROOT / "app/internal/mutations/review_inline.go"
_EDIT_SPEC = re.compile(r"^\t(\w+Operation):\s+(\{|\w+EditSpec,$)", re.MULTILINE)


def in_chat_editors() -> tuple[set[str], set[str]]:
    """The kinds the in-chat card edits, and those it says have nothing to edit."""
    names = dict(match for path in EDIT_SPECS.parent.glob("*.go")
                 for match in re.findall(r'^\t(\w+Operation)\s*=\s*"([^"]+)"', path.read_text(encoding="utf-8"), re.MULTILINE))
    if 'parts[4] == "edit"' not in IN_CHAT_REVIEW.read_text(encoding="utf-8"):
        return set(), set()
    registry = EDIT_SPECS.read_text(encoding="utf-8").partition("var editSpecs = ")[2].partition("\n}\n")[0]
    editable: set[str] = set()
    nothing: set[str] = set()
    for name, spec in _EDIT_SPEC.findall(registry):
        (nothing if spec == "{" else editable).add(names[name])
    return editable, nothing


def c37_every_kind_in_an_app() -> Verdict:
    title = "every kind of request can be reviewed, edited and decided in an MCP app"
    rows = pdw_sql("kinds of request", """
        SELECT o.operation, count(DISTINCT o.request_id) AS requests,
               count(DISTINCT e.request_id) AS decided_in_chat
        FROM ops.upstream_mutation_operations o
        LEFT JOIN ops.upstream_mutation_request_events e
            ON e.request_id = o.request_id AND e.event_type IN ('approved', 'rejected') AND starts_with(e.actor_id, 'app:inline')
        WHERE o.created_at > now() - interval '30 days'
        GROUP BY o.operation ORDER BY o.operation""")
    if not rows:
        return _unavailable("C37", title, "the month's requests in ops.upstream_mutation_operations")
    editable, nothing = in_chat_editors()
    fixed = [r["operation"] for r in rows if r["operation"] not in editable | nothing]
    used = [r["operation"] for r in rows if _n(r, "decided_in_chat")]
    return _graded(
        "C37", title, [YELLOW if fixed else GREEN],
        f"{len(rows)} kinds requested in 30 days; no editor in the app: {fixed or 'none'}; nothing to "
        f"edit: {[r['operation'] for r in rows if r['operation'] in nothing] or 'none'}; approved or rejected there "
        f"at least once: {used or 'none'}",
        "a recorded check that opens one request of each kind in an agent session",
    )


def c38_requests_show_in_chat() -> Verdict:
    title = "every request that needs approval shows as an MCP app in the chat"
    rows = pdw_sql("where requests were decided", """
        SELECT count(*) AS decided, count(*) FILTER (WHERE starts_with(actor_id, 'app:inline')) AS in_chat
        FROM ops.upstream_mutation_request_events
        WHERE event_type IN ('approved', 'rejected') AND actor_type = 'human'
          AND created_at > now() - interval '7 days'""")
    if not rows:
        return _unavailable("C38", title, "ops.upstream_mutation_request_events")
    decided, in_chat = _n(rows[0], "decided"), _n(rows[0], "in_chat")
    return _graded(
        "C38", title, [YELLOW if decided and not in_chat else GREEN],
        f"{in_chat} of {decided} decisions a person made in 7 days were made in a chat, the rest on the phone or web page",
        "a recorded check that opens a real waiting request in Bots chat on the web and the phone, including one that "
        "another bot or agent filed, and uses its buttons",
    )


#: What S4, S5 and S6 are made of, by pipeline id.
MAIL_PIPELINES = ("gmail", "google_calendar", "google_contacts", "apple_contacts")
PHONE_PIPELINES = ("android_messages", "android_call_recordings", "android_voicemails", "apple_messages", "whatsapp")
PHOTO_PIPELINES = ("android_photos", "apple_photos", "mac_screenshots", "screen_timelapse")


def _source_currency(pipelines: Sequence[str]) -> tuple[list[str], str, str] | None:
    """(statuses, evidence, missing) for sources, each judged by its own
    detector (what the provider or device reports as newest, C11) and its run."""
    listed = ", ".join(f"'{pipeline}'" for pipeline in pipelines)
    rows = pdw_sql("source currency", f"""
        SELECT pipeline, status, sla_detector, sla_detector_status, sla_exemption
        FROM marts_ops.pipeline_health WHERE pipeline IN ({listed}) ORDER BY pipeline""")
    if not rows:
        return None
    by_id = {r["pipeline"]: r for r in rows}
    statuses, bad, undetected = [], [], []
    for pipeline in pipelines:
        row = by_id.get(pipeline)
        if row is None:
            statuses.append(RED)
            bad.append(f"{pipeline}=absent")
            continue
        run = str(row["status"])
        statuses.append(GREEN if run == "ok" else RED if run in ("failing", "action_required") else YELLOW)
        if run != "ok":
            bad.append(f"{pipeline}={run}")
        if not row.get("sla_detector"):
            undetected.append(pipeline)
            continue
        seen = str(row.get("sla_detector_status") or "unknown")
        statuses.append(GREEN if seen in ("ok", "quiet") else RED if seen in ("failing", "action_required") else YELLOW)
        if seen not in ("ok", "quiet"):
            bad.append(f"{pipeline} against its source={seen}")
    missing = f"a comparison with the device itself for {', '.join(undetected)}" if undetected else ""
    return statuses, f"{len(pipelines)} sources ({', '.join(pipelines)}); not current: {bad or 'none'}", missing


def s4_mail_calendar_contacts() -> Verdict:
    title = "email, calendar and contacts: every account synced and current"
    current = _source_currency(MAIL_PIPELINES)
    scopes = pdw_sql("google accounts observed", """
        SELECT pipeline, scope FROM marts_ops.source_upstream_health
        WHERE pipeline IN ('gmail', 'google_calendar', 'google_contacts')""")
    if current is None or not scopes:
        return _unavailable("S4", title, "marts_ops.pipeline_health or marts_ops.source_upstream_health")
    statuses, evidence, missing = current
    accounts: dict[str, set[str]] = defaultdict(set)
    for row in scopes:
        accounts[row["pipeline"]].add(str(row["scope"]).split("/", 1)[0])
    everyone = set().union(*accounts.values())
    gaps = [f"{pipeline} lacks {len(everyone - accounts[pipeline])} of {len(everyone)} accounts"
            for pipeline in ("gmail", "google_calendar", "google_contacts") if everyone - accounts[pipeline]]
    return _graded("S4", title, [*statuses, RED if gaps else GREEN],
                   f"{evidence}; {len(everyone)} Google accounts, each in all three: {gaps or 'yes'}", missing)


def s5_texts_calls_voicemails() -> Verdict:
    title = "texts, calls and voicemails: Pixel, iMessage and WhatsApp synced and current"
    current = _source_currency(PHONE_PIPELINES)
    if current is None:
        return _unavailable("S5", title, "marts_ops.pipeline_health")
    statuses, evidence, missing = current
    # The uploaders read call recordings and voicemails, not the whole call log.
    calls = "a synced call log (a missed or unrecorded call is in no source)"
    return _graded("S5", title, statuses, evidence, "; ".join(filter(None, (missing, calls))))


def s6_photos() -> Verdict:
    title = "photos and screenshots: original files synced and current"
    current = _source_currency(PHOTO_PIPELINES)
    originals = pdw_sql("photo originals", """
        SELECT count(*) AS files, count(*) FILTER (WHERE storage_file_id = '' OR size_bytes = 0) AS without_bytes
        FROM marts_photos.files WHERE is_deleted = 0 AND role = 'original'""")
    screens = pdw_sql("screenshot originals", """
        SELECT count(*) AS files, count(*) FILTER (WHERE storage_file_id = '' OR size_bytes = 0) AS without_bytes
        FROM base_screen_timelapse.screenshots""")
    if current is None or not originals or not screens:
        return _unavailable("S6", title, "marts_ops.pipeline_health, marts_photos.files or "
                            "base_screen_timelapse.screenshots")
    statuses, evidence, missing = current
    for kind, row in (("photos", originals[0]), ("screenshots", screens[0])):
        statuses.append(RED if _n(row, "without_bytes") else GREEN if _n(row, "files") else YELLOW)
        evidence += f"; {_n(row, 'files')} original {kind}, {_n(row, 'without_bytes')} without a stored file"
    return _graded("S6", title, statuses, evidence, missing)


CHECKS = [c1_timeline_coverage, c2_priority_tiers, c3_agents_start_at_timeline, c4_raw_data_queryable,
          c5_layering, c6_performance, c7_pipeline_health, c8_search_quality, c9_one_way, c10_backups,
          c11_source_slas, c12_future_developers, c23_permission, c24_reviewable_requests,
          c25_approved_happens_once, c26_phone_alerts, c27_public_repo, c28_screen_captures, c29_archive,
          c30_everything_through_pdw, c31_fast_test_suite, c32_enrichment, c33_tokens_never_leak,
          c34_agent_sessions, c35_bot_logs, c36_starts_on_any_machine, c37_every_kind_in_an_app,
          c38_requests_show_in_chat, s1_slack, s2_voice, s3_finance, s4_mail_calendar_contacts,
          s5_texts_calls_voicemails, s6_photos]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--json", action="store_true")
    parser.add_argument("--skip-latency", action="store_true", help="skip the live search timing probe")
    args = parser.parse_args(argv)

    def run(check: Callable[[], Verdict]) -> Verdict:
        try:
            return (c6_performance(skip_probes=True)
                    if args.skip_latency and check is c6_performance else check())
        except Exception as error:  # noqa: BLE001 - one broken check must not hide the rest
            return Verdict(check.__name__[:3].upper().rstrip("_"), check.__name__, YELLOW, f"check crashed: {error}")

    # C6 times searches, so it runs alone; the rest only read and run together.
    timed = {check: run(check) for check in CHECKS if check is c6_performance}
    with ThreadPoolExecutor(max_workers=4) as pool:
        others = [check for check in CHECKS if check not in timed]
        done = timed | dict(zip(others, pool.map(run, others), strict=True))
    verdicts = [done[check] for check in CHECKS]
    if args.json:
        print(json.dumps([asdict(v) for v in verdicts], indent=2))
    else:
        for v in verdicts:
            print(f"{v.status.upper():10} {v.contract:4} {v.title}\n           {v.evidence}")
        print(f"\noverall: {worst([v.status for v in verdicts]).upper()}")
    return 0 if worst([v.status for v in verdicts]) == GREEN else 1


if __name__ == "__main__":
    sys.exit(main())
