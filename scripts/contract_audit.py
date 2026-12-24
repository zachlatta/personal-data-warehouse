"""Score the warehouse's contracts green / yellow / red from live evidence.

The 2026-08-26 audit was a day of agents reading health views, timing searches
and grepping the repo. This is that audit as a command, so "are we still
green" is a question with a cheap, repeatable answer instead of a re-audit.
Every verdict cites the numbers it was made from; a contract whose evidence is
unavailable reads yellow with the reason, never green by default.

Run from a machine with `pdw` logged in:

    uv run python scripts/contract_audit.py            # table
    uv run python scripts/contract_audit.py --json     # machine-readable

Repo-side checks (registry exemptions, test names) read this checkout; live
checks go through `pdw sql --output json` against the read-only query role, so
nothing here can write.
"""

from __future__ import annotations

import argparse
import json
import re
import statistics
import subprocess
import sys
from dataclasses import asdict, dataclass
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Sequence

from personal_data_warehouse.agent_usage import AGENT_TOP_FAILURES, SQL_ERROR_SESSION_CEILING
from personal_data_warehouse.postgres import EXACT_CUT_SHARE_ATTENTION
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


def pdw_sql(intent: str, sql: str, *, timeout: float = 75.0) -> list[dict] | None:
    try:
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
    order = {RED: 2, YELLOW: 1, GREEN: 0}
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
        "SELECT channel, status FROM marts_ops.screen_self_audit WHERE is_latest",
    )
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


#: C17's floor for "calls to invented commands near 0", per complete week, and
#: the SQL-error session share that reads red rather than yellow (twice C3's
#: ceiling; it was 24.6% over the fortnight to 2026-10-27).
C17_INVENTED_CALLS_PER_WEEK = 5
C17_SQL_ERROR_RED = 2 * SQL_ERROR_SESSION_CEILING


def c17_agents_do_not_stumble() -> Verdict:
    title = "agents do not stumble"
    usage = pdw_sql("agent usage", "SELECT status, sql_error_session_rate, invented_calls, window_days, pdw_sessions FROM marts_ops.agent_usage WHERE source = 'all'")
    if not usage:
        return _unavailable("C17", title, "marts_ops.agent_usage (has the daily asset run?)")
    # Graded on the last COMPLETE ISO week: the current one is partial.
    week = pdw_sql("top failures", """
        SELECT week_start, rank, shape, kind, sessions, failed_calls, status
        FROM marts_ops.agent_top_failures
        WHERE week_start = (date_trunc('week', now()) - interval '7 days')::date
        ORDER BY rank LIMIT 500""")
    if week is None:
        return _unavailable("C17", title, "marts_ops.agent_top_failures")
    u = usage[0]
    rate = float(u["sql_error_session_rate"] or 0)
    invented = sum(int(r["failed_calls"] or 0) for r in week if r["kind"] == "invented")
    top = [r for r in week if int(r["rank"]) <= AGENT_TOP_FAILURES]
    repeated = [r["shape"] for r in top if r["status"] == "failing"]
    week_label = week[0]["week_start"] if week else "last week"
    ev = (f"SQL-error sessions {rate:.3f} over {u['pdw_sessions']} PDW sessions ({u['window_days']} days); "
          f"week of {week_label}: {invented} invented calls; top {AGENT_TOP_FAILURES}: "
          + ("; ".join(f"{r['shape']} ({r['sessions']} sessions)" for r in top) or "none"))
    if repeated:
        ev += f"; still top {AGENT_TOP_FAILURES} from the week before: {repeated}"
    if str(u["status"]) == "unknown":
        return Verdict("C17", title, YELLOW, "agent usage snapshot is stale; " + ev)
    if rate >= C17_SQL_ERROR_RED:
        return Verdict("C17", title, RED, ev)
    if rate >= SQL_ERROR_SESSION_CEILING or invented > C17_INVENTED_CALLS_PER_WEEK or repeated:
        return Verdict("C17", title, YELLOW, ev)
    return Verdict("C17", title, GREEN, ev)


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
    whether that source is healthy is graded by its own contract (C11, S1-S3).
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
        f"; current state (graded by C11/S1-S3, not here): {down or 'all ok'}"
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
    # pipeline with another host is already judged without the laptop.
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


def c16_answer_benchmark() -> Verdict:
    """C16: a fresh agent with only PDW answers Zach's real past questions right.

    Graded from the latest run in marts_ops.answer_benchmark: green only when
    every target holds on a fresh run, red when it is failing, and yellow for
    below target, a contaminated answer, an errored question, or no fresh run.
    """
    title = "answers are right (answer benchmark)"
    rows = pdw_sql(
        "answer benchmark",
        "SELECT status, provider, model, questions, correct, correct_rate, source_correct_rate, "
        "contaminated, errors, elapsed_p50_ms, pdw_calls_p50, proxy_drops, collected_at "
        "FROM marts_ops.answer_benchmark",
    )
    if not rows:
        return _unavailable("C16", title, "marts_ops.answer_benchmark")
    r = rows[0]
    status = str(r.get("status") or "")
    if status == "no_data":
        return Verdict("C16", title, YELLOW, "no answer benchmark run in the last ten days")
    evidence = (
        f"{r['correct']}/{r['questions']} correct ({r['correct_rate']}), right source {r['source_correct_rate']}, "
        f"median {int(r['elapsed_p50_ms'] or 0) / 1000:.0f}s and {r['pdw_calls_p50']} PDW calls, "
        f"{r['contaminated']} contaminated, {r['errors']} errored, {r['proxy_drops']} rows hidden by the proxy; "
        f"{r['provider']}/{r['model']} at {r['collected_at']}"
    )
    return Verdict("C16", title, {"ok": GREEN, "failing": RED}.get(status, YELLOW), evidence)


CHECKS = [c1_timeline_coverage, c2_priority_tiers, c3_agents_start_at_timeline, c4_raw_data_queryable,
          c5_layering, c6_performance, c7_pipeline_health, c8_search_quality, c9_one_way, c10_backups,
          c11_source_slas, c12_future_developers, c16_answer_benchmark, c17_agents_do_not_stumble, s1_slack, s2_voice, s3_finance]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--json", action="store_true")
    parser.add_argument("--skip-latency", action="store_true", help="skip the live search timing probe")
    args = parser.parse_args(argv)
    verdicts: list[Verdict] = []
    for check in CHECKS:
        try:
            verdicts.append(c6_performance(skip_probes=True)
                            if args.skip_latency and check is c6_performance else check())
        except Exception as error:  # noqa: BLE001 - one broken check must not hide the rest
            verdicts.append(Verdict(check.__name__[:3].upper().rstrip("_"), check.__name__, YELLOW, f"check crashed: {error}"))
    if args.json:
        print(json.dumps([asdict(v) for v in verdicts], indent=2))
    else:
        for v in verdicts:
            print(f"{v.status.upper():6} {v.contract:4} {v.title}\n       {v.evidence}")
        print(f"\noverall: {worst([v.status for v in verdicts]).upper()}")
    return 0 if worst([v.status for v in verdicts]) == GREEN else 1


if __name__ == "__main__":
    sys.exit(main())
