from __future__ import annotations

import json
import re
import subprocess
import threading
import time
from collections.abc import Callable, Sequence
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest
import yaml

from personal_data_warehouse import search_benchmark
from personal_data_warehouse.search_benchmark import SearchResult
from scripts import contract_audit


@pytest.mark.parametrize("missing_tier,quality,screen,expected", [
    (False, "ok", "ok", "green"),
    (False, "ok", None, "green"),
    (False, "ok", "unknown", "green"),
    (False, "ok", "attention", "yellow"),
    (False, "ok", "failing", "yellow"),
    (True, "ok", "ok", "yellow"),
    (False, "failing", "ok", "red"),
    (False, None, "ok", "red"),
])
def test_c2_requires_five_tiers_and_passing_labeled_correctness(monkeypatch, missing_tier, quality, screen, expected):
    tiers = ["self", "direct", "cc", "noise", "background"]
    if missing_tier:
        tiers.pop()
    def query(question, sql):
        if question == "priority mix":
            return [dict(source="example", priority=t, status="ok", events_7d=1) for t in tiers]
        if question == "screen self audit":
            return None if screen is None else [
                dict(channel="email", status="ok"), dict(channel="slack", status=screen)
            ]
        if quality is None:
            return None
        return [dict(adapter=a, status=quality, accuracy=1, missing=0)
                for a in ("slack_message", "agent_session_turn", "agent_session", "gmail_email")]
    monkeypatch.setattr(contract_audit, "pdw_sql", query)
    assert contract_audit.c2_priority_tiers().status == expected


@pytest.mark.parametrize("status,expected", [
    ("ok", "green"), ("unknown", "green"), ("attention", "yellow"), ("failing", "red"),
])
def test_c2_is_red_when_an_email_to_his_agents_is_not_in_self_once(monkeypatch, status, expected):
    def query(question, sql):
        if question == "priority mix":
            return [dict(source="example", priority=tier, status="ok", events_7d=1)
                    for tier in ("self", "direct", "cc", "noise", "background")]
        if question == "screen self audit":
            return [dict(channel="email", status="attention" if status == "failing" else "ok"),
                    dict(channel="agent_email", status=status, missing="2", duplicated="1")]
        return [dict(adapter="gmail_email", status="ok", accuracy=1, missing=0)]
    monkeypatch.setattr(contract_audit, "pdw_sql", query)
    verdict = contract_audit.c2_priority_tiers()
    assert verdict.status == expected
    if status == "failing":
        assert "2 missing, 1 counted twice" in verdict.evidence


def _search_payload(**overrides: object) -> str:
    payload: dict[str, object] = {
        "mode": "hybrid",
        "rows": [],
        "fallback_reason": "",
        "error": "",
        "priority_scope": "all",
        "selected_priorities": [],
        "returned_priority_counts": {},
    }
    payload.update(overrides)
    return json.dumps(payload)


@pytest.mark.parametrize(
    ("completed", "priorities"),
    [
        (
            subprocess.CompletedProcess(
                ["pdw"], 1, stdout="", stderr="authentication failed"
            ),
            (),
        ),
        (subprocess.CompletedProcess(["pdw"], 0, stdout="not json", stderr=""), ()),
        (
            subprocess.CompletedProcess(
                ["pdw"],
                0,
                stdout=_search_payload(error="embedded search failure"),
                stderr="",
            ),
            (),
        ),
        (
            subprocess.CompletedProcess(
                ["pdw"],
                0,
                stdout=_search_payload(mode="keyword"),
                stderr="",
            ),
            (),
        ),
        (
            subprocess.CompletedProcess(
                ["pdw"],
                0,
                stdout=_search_payload(fallback_reason="embeddings unavailable"),
                stderr="",
            ),
            (),
        ),
        (
            subprocess.CompletedProcess(
                ["pdw"],
                0,
                stdout=_search_payload(priority_scope=""),
                stderr="",
            ),
            (),
        ),
        (
            subprocess.CompletedProcess(
                ["pdw"],
                0,
                stdout=_search_payload(
                    priority_scope="selected", selected_priorities=["self"]
                ),
                stderr="",
            ),
            tuple(search_benchmark.ATTENTION_PRIORITIES),
        ),
    ],
    ids=[
        "nonzero-exit",
        "malformed-json",
        "payload-error",
        "wrong-effective-mode",
        "fallback",
        "missing-scope-echo",
        "incorrect-scope-echo",
    ],
)
def test_validated_search_probe_rejects_fast_invalid_responses(
    monkeypatch: pytest.MonkeyPatch,
    completed: subprocess.CompletedProcess[str],
    priorities: tuple[str, ...],
) -> None:
    monkeypatch.setattr(search_benchmark.subprocess, "run", lambda *args, **kwargs: completed)

    elapsed, issue = contract_audit._validated_search_probe(
        "bounded test query", priorities=priorities
    )

    assert elapsed is None
    assert issue


def test_validated_search_probe_rejects_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def time_out(*args: object, **kwargs: object) -> subprocess.CompletedProcess[str]:
        raise subprocess.TimeoutExpired(cmd=["pdw", "search"], timeout=90)

    monkeypatch.setattr(search_benchmark.subprocess, "run", time_out)

    elapsed, issue = contract_audit._validated_search_probe(
        "bounded test query", priorities=()
    )

    assert elapsed is None
    assert issue


def test_validated_search_probe_accepts_correctly_scoped_empty_results(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    completed = subprocess.CompletedProcess(
        ["pdw"], 0, stdout=_search_payload(), stderr=""
    )
    monkeypatch.setattr(search_benchmark.subprocess, "run", lambda *args, **kwargs: completed)

    elapsed, issue = contract_audit._validated_search_probe(
        "bounded test query", priorities=()
    )

    assert elapsed is not None
    assert elapsed >= 0
    assert issue == ""


def test_validated_search_probe_accepts_correctly_attention_scoped_empty_results(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    attention = tuple(search_benchmark.ATTENTION_PRIORITIES)
    completed = subprocess.CompletedProcess(
        ["pdw"],
        0,
        stdout=_search_payload(
            priority_scope="selected", selected_priorities=list(attention)
        ),
        stderr="",
    )
    monkeypatch.setattr(search_benchmark.subprocess, "run", lambda *args, **kwargs: completed)

    elapsed, issue = contract_audit._validated_search_probe(
        "bounded test query", priorities=attention
    )

    assert elapsed is not None
    assert issue == ""


def _benchmark_host_row(**overrides: object) -> dict[str, object]:
    row: dict[str, object] = {
        "saturation": "io_bound",
        "io_pressure_full_avg10": 11.4,
        "cpu_pressure_some_avg10": 0.04,
        "load_1m": 3.12,
        "cpu_count": 28,
        "latency_p50_ms": 487,
        "collected_at": "2026-09-01T12:34:00+00:00",
    }
    row.update(overrides)
    return row


def _real_traffic_rows(**overrides: object) -> list[dict[str, object]]:
    row: dict[str, object] = {
        "status": "ok", "requests": 1000, "errors": 2,
        "p50_ms": 900, "p90_ms": 1800, "share_over_2s": "0.05000000000000000000",
        "slow_requests": 50, "idle_slow_requests": 0, "idle_slow_share": "0.00000000000000000000",
        "saturation_mix": {"io_bound": 5}, "slowest_leg_mix": {"lexical": 5},
    }
    row.update(overrides)
    return [dict(row, window=window) for window in ("rolling_24h", "rolling_7d")]


def _c6_sql(intent: str, sql: str) -> list[dict[str, object]]:
    if "search_request_latency" in sql:
        return _real_traffic_rows()
    return [_benchmark_host_row()]


@pytest.mark.parametrize(("overrides", "expected"), [
    ({}, "green"),
    ({"p50_ms": 2000}, "red"),
    ({"p50_ms": 2001}, "red"),
    ({"p90_ms": 2000}, "green"),
    ({"p90_ms": 2001}, "yellow"),
    ({"idle_slow_requests": 5, "idle_slow_share": 0.1}, "yellow"),
    ({"idle_slow_requests": 4, "idle_slow_share": 0.8}, "green"),
    ({"idle_slow_requests": 5, "idle_slow_share": 0.099}, "green"),
    ({"status": "no_data", "requests": 19}, "yellow"),
    ({"status": "unknown"}, "yellow"),
    ({"p50_ms": None}, "yellow"),
])
def test_c6_real_traffic_thresholds(monkeypatch, overrides, expected):
    monkeypatch.setattr(contract_audit, "pdw_sql", lambda *args: _real_traffic_rows(**overrides))
    status, evidence = contract_audit._real_traffic_latency()
    assert status == expected
    assert "rolling_24h" in evidence and "rolling_7d" in evidence
    assert "per-search host pressure" in evidence
    assert "lexical" in evidence


def test_c6_real_traffic_names_the_literal_leg_cut_share(monkeypatch):
    # The mart's status reads attention on the cut share alone; the evidence
    # has to say so, or a yellow C6 has no visible cause.
    rows = _real_traffic_rows(status="attention", hybrid_requests=900,
                              exact_cut_requests=300, exact_cut_share="0.33333333333333333333")
    monkeypatch.setattr(contract_audit, "pdw_sql", lambda *args: rows)
    status, evidence = contract_audit._real_traffic_latency()
    assert status == contract_audit.YELLOW
    assert "literal leg cut=300/900" in evidence


@pytest.mark.parametrize("rows", [None, [], _real_traffic_rows()[:1]])
def test_c6_missing_real_traffic_is_yellow(monkeypatch, rows):
    monkeypatch.setattr(contract_audit, "pdw_sql", lambda *args: rows)
    status, evidence = contract_audit._real_traffic_latency()
    assert status == contract_audit.YELLOW
    assert "unavailable" in evidence


@pytest.mark.parametrize(("idle", "share", "expected"), [
    (5, "0.10000000000000000000", "yellow"),
    (6, "0.40000000000000000000", "yellow"),
    (5, "0.09999999999999999999", "green"),
    (4, "0.40000000000000000000", "green"),
    (5, 0.1, "yellow"),
    (5, None, "yellow"),
    (5, "invalid", "yellow"),
    (0, None, "green"),
])
def test_c6_idle_rule_reads_decimal_shares_through_sql_json(monkeypatch, idle, share, expected):
    rows = _real_traffic_rows(idle_slow_requests=idle, idle_slow_share=share)
    # Exercise pdw_sql's real JSON decoding rather than handing it Python floats.
    monkeypatch.setattr(contract_audit.subprocess, "run", lambda *args, **kwargs:
                        subprocess.CompletedProcess(args[0], 0, stdout=json.dumps({"rows": rows})))
    status, evidence = contract_audit._real_traffic_latency()
    assert status == expected
    assert "check crashed" not in evidence
    assert str(share) in evidence


def test_c6_decimal_idle_share_cannot_mask_a_red_probe(monkeypatch, capsys):
    monkeypatch.setattr(contract_audit, "CHECKS", [contract_audit.c6_performance])
    monkeypatch.setattr(contract_audit, "_validated_search_probe", lambda *args, **kwargs: (8.0, ""))
    rows = _real_traffic_rows(idle_slow_requests=6, idle_slow_share="0.40000000000000000000")
    monkeypatch.setattr(contract_audit.subprocess, "run", lambda args, **kwargs:
                        subprocess.CompletedProcess(args, 0, stdout=json.dumps(
                            {"rows": rows if "search_request_latency" in args[-1] else []})))
    assert contract_audit.main(["--json"]) == 1
    verdict = json.loads(capsys.readouterr().out)[0]
    assert verdict["status"] == "red"
    assert "check crashed" not in verdict["evidence"]
    assert "paired serial hybrid probes" in verdict["evidence"]


def test_c6_real_traffic_uses_worse_window(monkeypatch):
    rows = _real_traffic_rows(idle_slow_requests=5, idle_slow_share="0.10000000000000000000")
    rows[1]["p50_ms"] = 2500
    monkeypatch.setattr(contract_audit, "pdw_sql", lambda *args: rows)
    assert contract_audit._real_traffic_latency()[0] == contract_audit.RED


def test_c6_slow_real_traffic_overrides_fast_probes(monkeypatch):
    monkeypatch.setattr(contract_audit, "_validated_search_probe", lambda *args, **kwargs: (0.1, ""))
    monkeypatch.setattr(contract_audit, "pdw_sql", lambda intent, sql:
                        _real_traffic_rows(p50_ms=2200) if "search_request_latency" in sql else [])
    assert contract_audit.c6_performance().status == contract_audit.RED


def test_skip_latency_still_grades_real_traffic(monkeypatch, capsys):
    monkeypatch.setattr(contract_audit, "CHECKS", [contract_audit.c6_performance])
    monkeypatch.setattr(contract_audit, "pdw_sql", lambda *args: _real_traffic_rows(p50_ms=2200))
    monkeypatch.setattr(contract_audit, "_validated_search_probe", lambda *args, **kwargs:
                        pytest.fail("skip-latency must not run probes"))
    assert contract_audit.main(["--skip-latency", "--json"]) == 1
    payload = json.loads(capsys.readouterr().out)
    assert payload[0]["status"] == contract_audit.RED
    assert "rolling_24h" in payload[0]["evidence"]


def test_c6_measures_paired_scopes_serially_and_grades_the_slower_scope(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[tuple[str, tuple[str, ...], float]] = []
    all_times = iter((0.3, 0.5, 0.7))
    attention_times = iter((8.0, 9.0, 10.0))
    attention = tuple(search_benchmark.ATTENTION_PRIORITIES)

    def fake_run_search(
        query: str,
        mode: str,
        depth: int,
        *,
        priorities: tuple[str, ...],
        timeout: float,
        client_name: str,
    ) -> SearchResult:
        assert mode == "hybrid"
        assert depth == 20
        # Labelled so the real-search grade leaves the audit's probes out.
        assert client_name == "contract-audit"
        calls.append((query, priorities, timeout))
        elapsed = next(attention_times if priorities else all_times)
        return SearchResult(
            mode="hybrid",
            elapsed_seconds=elapsed,
            priority_scope="selected" if priorities else "all",
            selected_priorities=priorities,
        )

    monkeypatch.setattr(contract_audit, "run_search", fake_run_search)
    monkeypatch.setattr(contract_audit, "SEARCH_PROBE_QUERIES", ("one", "two", "three"))
    monkeypatch.setattr(
        contract_audit, "pdw_sql", _c6_sql
    )

    verdict = contract_audit.c6_performance()

    assert verdict.status == contract_audit.RED
    assert [priorities for _, priorities, _ in calls] == [
        (),
        attention,
        attention,
        (),
        (),
        attention,
    ]
    assert all(timeout == 90.0 for _, _, timeout in calls)
    assert "all tiers: 3/3 valid, p50 0.50s, errors=0" in verdict.evidence
    assert (
        "attention (self,direct,cc): 3/3 valid, p50 9.00s, errors=0"
        in verdict.evidence
    )
    assert "historical benchmark context" in verdict.evidence
    assert "no contemporaneous host-pressure measurement" in verdict.evidence


def test_c6_invalid_probes_remain_in_the_grade_and_are_not_latency_samples(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    attention = tuple(search_benchmark.ATTENTION_PRIORITIES)

    def fake_run_search(
        query: str,
        mode: str,
        depth: int,
        *,
        priorities: tuple[str, ...],
        timeout: float,
        client_name: str,
    ) -> SearchResult:
        if priorities == attention:
            return SearchResult(
                mode="hybrid",
                error="fast authentication failure",
                elapsed_seconds=0.001,
            )
        return SearchResult(
            mode="hybrid",
            elapsed_seconds=0.2,
            priority_scope="all",
        )

    monkeypatch.setattr(contract_audit, "SEARCH_PROBE_QUERIES", ("one", "two", "three"))
    monkeypatch.setattr(contract_audit, "run_search", fake_run_search)
    monkeypatch.setattr(contract_audit, "pdw_sql", lambda intent, sql: [])

    verdict = contract_audit.c6_performance()

    assert verdict.status == contract_audit.RED
    assert "all tiers: 3/3 valid, p50 0.20s, errors=0" in verdict.evidence
    assert "attention (self,direct,cc): 0/3 valid, p50 unmeasured, errors=3" in verdict.evidence
    assert "0.00s" not in verdict.evidence


def test_c6_fast_probes_need_no_current_saturation_claim(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def fake_run_search(
        query: str,
        mode: str,
        depth: int,
        *,
        priorities: tuple[str, ...],
        timeout: float,
        client_name: str,
    ) -> SearchResult:
        return SearchResult(
            mode="hybrid",
            elapsed_seconds=0.4,
            priority_scope="selected" if priorities else "all",
            selected_priorities=priorities,
        )

    monkeypatch.setattr(contract_audit, "run_search", fake_run_search)
    monkeypatch.setattr(
        contract_audit,
        "pdw_sql",
        _c6_sql,
    )

    verdict = contract_audit.c6_performance()

    assert verdict.status == contract_audit.GREEN
    assert "fast responses do not require a saturation claim" in verdict.evidence
    assert "historical benchmark context" in verdict.evidence


def _search_benchmark_row(**overrides: object) -> dict[str, object]:
    row: dict[str, object] = {
        "mode": "hybrid",
        "status": "ok",
        "probe_queries": 3,
        "latency_p50_ms": 487,
        "labeled_cases": 68,
        "mrr": 0.45,
        "errors": 0,
        "attention_priorities_json": '["self", "direct", "cc"]',
        "attention_probe_queries": 3,
        "attention_latency_p50_ms": 8439,
        "attention_labeled_cases": 68,
        "attention_comparable_cases": 68,
        "attention_found": 36,
        "attention_mrr": 0.19,
        "attention_errors": 0,
        "attention_recall_lost": 8,
        "attention_recall_gained": 1,
        "attention_recall_retained": 35,
        "all_relevant_lower_tier": 8,
        "collected_at": "2026-09-01T12:34:00+00:00",
    }
    row.update(overrides)
    return row


def _c8_sql_fixture(
    benchmark: dict[str, object] | None,
    captured_sql: list[str] | None = None,
) -> Callable[[str, str], list[dict[str, object]]]:
    def fake_pdw_sql(intent: str, sql: str) -> list[dict[str, object]]:
        if intent == "search health":
            return [{"component": "chunks", "status": "ok", "seq_lag": 0}]
        assert intent == "search benchmark"
        if captured_sql is not None:
            captured_sql.append(sql)
        return [benchmark] if benchmark is not None else []

    return fake_pdw_sql


def test_c8_preserves_all_tier_quality_but_grades_slow_attention_latency(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sql: list[str] = []
    monkeypatch.setattr(
        contract_audit,
        "pdw_sql",
        _c8_sql_fixture(_search_benchmark_row(), captured_sql=sql),
    )

    verdict = contract_audit.c8_search_quality()

    assert verdict.status == contract_audit.RED
    assert "all-tier MRR 0.45 over 68 labels, p50 487ms, errors=0" in verdict.evidence
    assert "attention p50 8439ms over 3 probes, errors=0" in verdict.evidence
    assert "attention MRR 0.19 is diagnostic, not graded against the all-tier floor" in verdict.evidence
    assert "8 all-tier relevant answers were lower-tier; exclusions are expected" in verdict.evidence
    assert "attention_latency_p50_ms" in sql[0]
    assert "attention_errors" in sql[0]
    assert "WHERE mode = 'hybrid'" in sql[0]


@pytest.mark.parametrize(
    "benchmark",
    [
        _search_benchmark_row(attention_probe_queries=0, attention_latency_p50_ms=0),
        _search_benchmark_row(
            attention_latency_p50_ms=500, labeled_cases=0, mrr=0.0
        ),
        _search_benchmark_row(
            attention_latency_p50_ms=500,
            attention_labeled_cases=0, attention_comparable_cases=0
        ),
        _search_benchmark_row(attention_latency_p50_ms=500, status="unknown"),
        _search_benchmark_row(
            attention_latency_p50_ms=500, attention_priorities_json="[]"
        ),
    ],
    ids=[
        "missing-attention-probes",
        "missing-all-tier-labels",
        "missing-attention-labels",
        "stale",
        "wrong-attention-scope",
    ],
)
def test_c8_missing_or_stale_measurements_cannot_be_green(
    monkeypatch: pytest.MonkeyPatch, benchmark: dict[str, object]
) -> None:
    monkeypatch.setattr(contract_audit, "pdw_sql", _c8_sql_fixture(benchmark))

    verdict = contract_audit.c8_search_quality()

    assert verdict.status == contract_audit.YELLOW


def test_c8_does_not_grade_expected_attention_exclusions_as_a_quality_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    benchmark = _search_benchmark_row(
        attention_latency_p50_ms=500,
        attention_mrr=0.01,
        attention_recall_lost=20,
        attention_recall_gained=0,
        attention_recall_retained=15,
        all_relevant_lower_tier=20,
    )
    monkeypatch.setattr(contract_audit, "pdw_sql", _c8_sql_fixture(benchmark))

    verdict = contract_audit.c8_search_quality()

    assert verdict.status == contract_audit.GREEN
    assert "attention MRR 0.01 is diagnostic, not graded" in verdict.evidence
    assert "20 all-tier relevant answers were lower-tier" in verdict.evidence


def test_c8_empty_search_health_cannot_be_green(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def fake_pdw_sql(intent: str, sql: str) -> list[dict[str, object]]:
        return [] if intent == "search health" else [
            _search_benchmark_row(attention_latency_p50_ms=500)
        ]

    monkeypatch.setattr(contract_audit, "pdw_sql", fake_pdw_sql)

    verdict = contract_audit.c8_search_quality()

    assert verdict.status != contract_audit.GREEN


def test_c8_attention_errors_are_graded_without_treating_exclusions_as_failures(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    benchmark = _search_benchmark_row(
        attention_latency_p50_ms=500,
        attention_errors=2,
        attention_recall_lost=20,
        all_relevant_lower_tier=20,
    )
    monkeypatch.setattr(contract_audit, "pdw_sql", _c8_sql_fixture(benchmark))

    verdict = contract_audit.c8_search_quality()

    assert verdict.status == contract_audit.RED
    assert "attention p50 500ms over 3 probes, errors=2" in verdict.evidence
    assert "20 all-tier relevant answers were lower-tier; exclusions are expected" in verdict.evidence


def test_latency_probes_time_the_short_queries_the_guide_teaches() -> None:
    """The guide says to search a name or an identifier alone, and the hybrid
    literal leg only runs for a query of at most three words. Timing only
    4-6 word term bags let C6 read green at 1.3s on 2026-09-30 while a
    one-word search took 4-11s. Both the weekly benchmark and this audit must
    time both shapes."""
    from personal_data_warehouse import search_benchmark_runner as runner
    from personal_data_warehouse.search_functions import SEARCH_HYBRID_EXACT_MAX_WORDS

    for probes in (runner.DEFAULT_PROBE_QUERIES, contract_audit.SEARCH_PROBE_QUERIES):
        word_counts = [len(query.split()) for query in probes]
        assert sum(count <= 2 for count in word_counts) >= 2, probes
        assert any(count > SEARCH_HYBRID_EXACT_MAX_WORDS for count in word_counts), probes


def _c7_sql(responses: dict[str, list[dict] | None]) -> Callable[[str, str], list[dict] | None]:
    def fake(intent: str, sql: str) -> list[dict] | None:
        for needle, rows in responses.items():
            if needle in sql:
                return rows
        raise AssertionError(f"unexpected C7 query: {sql}")

    return fake


def _c7_healthy() -> dict[str, list[dict] | None]:
    return {
        "marts_ops.pipeline_health": [
            {"pipeline": "gmail", "status": "ok", "snapshot_age_seconds": 120},
            {"pipeline": "slack", "status": "attention", "snapshot_age_seconds": 120},
        ],
        "marts_ops.mart_view_health": [
            {"view_name": "huddles", "status": "attention", "input_status": "attention",
             "cause_pipelines": ["slack"], "probe_status": "ok", "snapshot_age_seconds": 120},
        ],
        "marts_ops.timeline_adapter_health": [{"n": 27, "unknown": 0}],
        "marts_ops.table_freshness": [{"n": 160}],
        "marts_ops.collation_health": [{"n": 300}],
    }


def test_c7_grades_whether_health_is_inspectable_not_whether_it_is_good(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """C7 is "health is inspectable": a source that is down and SAYS so is the
    contract working. Down sources are graded by their own contracts (C11,
    S1-S6); C7 reports them as evidence only."""
    monkeypatch.setattr(contract_audit, "pdw_sql", _c7_sql(_c7_healthy()))
    verdict = contract_audit.c7_pipeline_health()
    assert verdict.status == contract_audit.GREEN, verdict.evidence
    assert "slack" in verdict.evidence and "attention" in verdict.evidence


def test_c7_is_red_when_a_health_level_cannot_be_read(monkeypatch: pytest.MonkeyPatch) -> None:
    responses = _c7_healthy()
    responses["marts_ops.timeline_adapter_health"] = None
    monkeypatch.setattr(contract_audit, "pdw_sql", _c7_sql(responses))
    verdict = contract_audit.c7_pipeline_health()
    assert verdict.status == contract_audit.RED
    assert "timeline_adapter_health" in verdict.evidence


def test_c7_is_yellow_when_a_mart_cannot_name_why_it_is_not_ok(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    responses = _c7_healthy()
    responses["marts_ops.mart_view_health"] = [
        {"view_name": "notifications", "status": "late", "input_status": "late",
         "cause_pipelines": [], "probe_status": "ok", "snapshot_age_seconds": 120},
    ]
    monkeypatch.setattr(contract_audit, "pdw_sql", _c7_sql(responses))
    verdict = contract_audit.c7_pipeline_health()
    assert verdict.status == contract_audit.YELLOW
    assert "notifications" in verdict.evidence


def test_c7_is_yellow_when_the_collector_snapshot_is_unknown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    responses = _c7_healthy()
    responses["marts_ops.pipeline_health"] = [
        {"pipeline": "gmail", "status": "unknown", "snapshot_age_seconds": 99999},
    ]
    monkeypatch.setattr(contract_audit, "pdw_sql", _c7_sql(responses))
    verdict = contract_audit.c7_pipeline_health()
    assert verdict.status == contract_audit.YELLOW


def test_c12_is_green_while_agents_md_fits_and_names_live_tests() -> None:
    verdict = contract_audit.c12_future_developers()
    assert verdict.status == contract_audit.GREEN, verdict.evidence
    assert "AGENTS.md" in verdict.evidence


def test_c12_is_red_when_agents_md_outgrows_one_sitting(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(contract_audit, "AGENTS_MD_MAX_BYTES", 100)
    assert contract_audit.c12_future_developers().status == contract_audit.RED


@pytest.mark.parametrize(
    "citation",
    [
        "`test_a_shape_nobody_ever_wrote`",
        "`TestAGoShapeNobodyEverWrote`",
        "`tests/no_such_helper.py`",
        "`app/internal/guide/no_such_test.go`",
        # The basename exists (tests/test_timeline.py); this path does not.
        "`tests/unit/test_timeline.py`",
    ],
)
def test_c12_flags_a_dangling_test_citation_outside_the_contracts_section(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, citation: str
) -> None:
    """A 'copy this test' pointer anywhere in the file is graded, not only a contract's."""
    real = contract_audit.AGENTS_MD.read_text(encoding="utf-8")
    agents = tmp_path / "AGENTS.md"
    agents.write_text(real + f"\n## Some later rule\n\n{citation} is the shape to copy.\n", encoding="utf-8")
    monkeypatch.setattr(contract_audit, "AGENTS_MD", agents)

    verdict = contract_audit.c12_future_developers()

    assert verdict.status == contract_audit.YELLOW, verdict.evidence
    assert citation.strip("`") in verdict.evidence


# --- C4/C10 must see the database's own integrity -----------------------------
#
# On 2026-10-03 the audit graded C4 and C10 green while production held 9,125
# page checksum failures (base_muse.events unreadable, every backup since 10-01
# flagged `error(s) detected`): neither check read anything but row presence.


def _integrity_sql(
    *,
    checksum: str,
    integrity: str = "ok",
    backup_status: str = "ok",
    structural_rows: list[dict] | None = None,
):
    def fake(intent: str, sql: str, **_: object):
        if "collation_health" in sql:
            rows = [{"object_id": "data_checksums", "scope": "database", "status": checksum, "detail": "9125 page checksum failure(s)"}]
            if structural_rows:
                rows.extend(structural_rows)
            return rows
        if "pgbackrest_health" in sql:
            return [
                {
                    "stanza": "pdw", "status": backup_status, "backup_count": 15,
                    "last_full_at": "2026-09-27T22:48:09Z", "full_age_seconds": 400000,
                    "last_archived_at": "2026-10-03T08:55:32Z", "restore_status": "ok",
                    "last_restore_label": "x", "restore_age_seconds": 86400,
                    "expire_status": "ok", "last_expire_error": None,
                    "integrity_status": integrity, "error_backup_count": 9,
                    "last_clean_backup_label": "20260927-223107F_20260928-071503I",
                }
            ]
        if "information_schema" in sql:
            return [{"n": 25}]
        return []

    return fake


def test_c10_is_red_while_the_database_fails_page_checksums(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(contract_audit, "pdw_sql", _integrity_sql(checksum="failing"))
    verdict = contract_audit.c10_backups()
    assert verdict.status == contract_audit.RED
    assert "checksum" in verdict.evidence


def test_c10_and_c4_detect_index_or_heap_corruption_with_clean_page_checksums(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A page damaged in RAM before write carries a valid checksum (2026-10-05 / 2026-10-25)."""
    corrupt_index = [
        {
            "object_id": "index:timeline_events_priority_time_idx",
            "scope": "index",
            "status": "failing",
            "detail": "bt_index_check failed: index tuple size does not equal lp_len",
        }
    ]
    monkeypatch.setattr(
        contract_audit, "pdw_sql", _integrity_sql(checksum="ok", structural_rows=corrupt_index)
    )
    c10 = contract_audit.c10_backups()
    assert c10.status == contract_audit.RED
    assert "index:timeline_events_priority_time_idx=failing" in c10.evidence

    c4 = contract_audit.c4_raw_data_queryable()
    assert c4.status == contract_audit.YELLOW
    assert "index:timeline_events_priority_time_idx=failing" in c4.evidence

    attention_heap = [
        {
            "object_id": "heap:timeline.events",
            "scope": "heap",
            "status": "attention",
            "detail": "verify_heapam timed out",
        }
    ]
    monkeypatch.setattr(
        contract_audit, "pdw_sql", _integrity_sql(checksum="ok", structural_rows=attention_heap)
    )
    assert contract_audit.c10_backups().status == contract_audit.YELLOW
    assert contract_audit.c4_raw_data_queryable().status == contract_audit.YELLOW


def test_c11_grades_failing_derived_or_enrichment_pipelines(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: dict[str, str] = {}
    rows = {
        "source slas": [
            {"pipeline": "gmail", "data_basis": "measured", "sla_detector": "marts_ops.source_upstream_health",
             "sla_detector_status": "ok", "sla_exemption": None},
        ],
        "source pipeline health": [
            {"pipeline": "finance_ledger", "status": "failing"},
            {"pipeline": "receipt_enrichment", "status": "stale"},
        ],
    }

    def fake_pdw_sql(intent: str, sql: str, **_kwargs):
        seen[intent] = sql
        return rows[intent]

    monkeypatch.setattr(contract_audit, "pdw_sql", fake_pdw_sql)
    verdict = contract_audit.c11_source_slas()
    assert verdict.status == contract_audit.YELLOW
    assert "kind IN ('source', 'derived', 'enrichment')" in " ".join(seen["source pipeline health"].split())
    assert "pipelines down 2" in verdict.evidence
    assert "pipeline:finance_ledger=failing" in verdict.evidence
    assert "pipeline:receipt_enrichment=stale" in verdict.evidence


@pytest.mark.parametrize("status", ["ok", "attention", "failing"])
def test_c11_grades_android_call_inventory(monkeypatch, status):
    def fake_sql(intent, sql, **_kwargs):
        if intent == "source slas":
            return [{
                "pipeline": "android_call_recordings",
                "data_basis": "calls are recorded only when resumed",
                "sla_detector": "marts_ops.android_call_recordings_health",
                "sla_detector_status": status,
                "sla_exemption": None,
            }]
        return []

    monkeypatch.setattr(contract_audit, "pdw_sql", fake_sql)
    verdict = contract_audit.c11_source_slas()
    assert verdict.status == (contract_audit.GREEN if status == "ok" else contract_audit.YELLOW)
    if status != "ok":
        assert f"android_call_recordings:marts_ops.android_call_recordings_health={status}" in verdict.evidence


def test_c10_is_not_green_when_the_newest_backup_copied_corrupt_pages(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        contract_audit, "pdw_sql", _integrity_sql(checksum="ok", integrity="errors_detected")
    )
    verdict = contract_audit.c10_backups()
    assert verdict.status != contract_audit.GREEN
    assert "20260927-223107F_20260928-071503I" in verdict.evidence


def test_c10_reads_green_only_with_clean_pages_and_clean_backups(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(contract_audit, "pdw_sql", _integrity_sql(checksum="ok"))
    assert contract_audit.c10_backups().status == contract_audit.GREEN


def test_c4_cannot_vouch_for_raw_data_while_pages_fail_checksums(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(contract_audit, "pdw_sql", _integrity_sql(checksum="failing"))
    assert contract_audit.c4_raw_data_queryable().status != contract_audit.GREEN


def _s2_sql(*, landing: list[dict] | None) -> Callable[..., list[dict] | None]:
    coverage = [
        {"source": source, "recordings": 10, "untranscribed": 0, "untranscribable": 0, "unenriched": 0, "matched": 5}
        for source in ("alice_voice_recordings", "apple_notes", "apple_voice_memos", "google_recorder")
    ]

    def fake(intent: str, sql: str, **_kwargs) -> list[dict] | None:
        return landing if "voice_memo_landing_health" in sql else coverage

    return fake


def _landing(status: str, p50: float | None, *, pixel_status: str = "ok") -> list[dict]:
    return [
        {"source": "apple_voice_memos", "status": status, "pdw_landing_p50_seconds": p50,
         "device_delivery_p50_seconds": 17.0, "end_to_transcript_p50_seconds": 40.0, "stuck_untranscribed": 0},
        {"source": "google_recorder", "status": pixel_status, "pdw_landing_p50_seconds": 21.0,
         "device_delivery_p50_seconds": None, "end_to_transcript_p50_seconds": 21.0, "stuck_untranscribed": 0},
    ]


def test_s2_grades_how_fast_a_memo_lands_not_only_whether_it_does(monkeypatch: pytest.MonkeyPatch) -> None:
    """S2 read green on 2026-10-16 while a short memo took p50 9 min to transcribe.

    Coverage alone cannot see speed, so the landing view's verdict is part of the grade.
    """
    monkeypatch.setattr(contract_audit, "pdw_sql", _s2_sql(landing=_landing("ok", 22.0)))
    verdict = contract_audit.s2_voice()
    assert verdict.status == contract_audit.GREEN, verdict.evidence
    assert "22" in verdict.evidence

    monkeypatch.setattr(contract_audit, "pdw_sql", _s2_sql(landing=_landing("attention", 95.0)))
    assert contract_audit.s2_voice().status == contract_audit.YELLOW

    monkeypatch.setattr(contract_audit, "pdw_sql", _s2_sql(landing=_landing("failing", 900.0)))
    assert contract_audit.s2_voice().status == contract_audit.RED


def test_s2_grades_the_pixels_landing_speed_too(monkeypatch: pytest.MonkeyPatch) -> None:
    """The Pixel's Recorder is the phone Zach carries from 2026-10-23, so a slow
    or stuck Pixel memo must be able to colour S2 even while Apple is fine."""
    monkeypatch.setattr(contract_audit, "pdw_sql", _s2_sql(landing=_landing("ok", 22.0, pixel_status="failing")))
    verdict = contract_audit.s2_voice()
    assert verdict.status == contract_audit.RED
    assert "google_recorder" in verdict.evidence


def test_s2_wants_every_voice_source_including_the_pixel(monkeypatch: pytest.MonkeyPatch) -> None:
    coverage = [
        {"source": source, "recordings": 10, "untranscribed": 0, "untranscribable": 0, "unenriched": 0, "matched": 5}
        for source in ("alice_voice_recordings", "apple_notes", "apple_voice_memos")
    ]
    monkeypatch.setattr(
        contract_audit,
        "pdw_sql",
        lambda intent, sql, **_k: _landing("ok", 22.0) if "voice_memo_landing_health" in sql else coverage,
    )
    assert contract_audit.s2_voice().status != contract_audit.GREEN


def test_s2_withholds_green_when_landing_speed_cannot_be_read(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(contract_audit, "pdw_sql", _s2_sql(landing=None))
    verdict = contract_audit.s2_voice()
    assert verdict.status == contract_audit.YELLOW
    assert "voice_memo_landing_health" in verdict.evidence


# --- the contracts Zach added on 2026-12-24 ------------------------------------


def _answers(replies: dict[str, object]) -> Callable[..., object]:
    """A pdw_sql that answers by intent; an intent not listed could not be read."""
    return lambda intent, sql, **_: replies.get(intent)


def test_c16_and_c17_are_no_longer_contracts() -> None:
    """C16 and C17 are withdrawn as contracts; their measurements stay."""
    graded = {check.__name__.split("_")[0].upper() for check in contract_audit.CHECKS}
    stated = set(re.findall(r"\*\*([CS]\d+) —", contract_audit.AGENTS_MD.read_text(encoding="utf-8")))
    assert not {"C16", "C17"} & (graded | stated)
    # The numbers are retired: nothing takes them, and every check is stated.
    assert graded == stated


def test_not_graded_ranks_between_green_and_yellow() -> None:
    a = contract_audit
    assert a.worst([a.GREEN, a.NOT_GRADED]) == a.NOT_GRADED
    assert a.worst([a.NOT_GRADED, a.YELLOW]) == a.YELLOW
    assert a.worst([a.NOT_GRADED, a.RED]) == a.RED


def test_an_audit_with_an_ungraded_contract_does_not_exit_green(monkeypatch, capsys) -> None:
    monkeypatch.setattr(contract_audit, "CHECKS", [contract_audit.c24_reviewable_requests])
    assert contract_audit.main([]) == 1
    assert "overall: NOT GRADED" in capsys.readouterr().out


def test_c24_is_not_graded_and_names_what_is_missing() -> None:
    verdict = contract_audit.c24_reviewable_requests()
    assert (verdict.contract, verdict.status) == ("C24", contract_audit.NOT_GRADED)
    assert "missing" in verdict.evidence


NEW_SQL_CHECKS = (
    "c23_permission", "c25_approved_happens_once", "c26_phone_alerts", "c28_screen_captures",
    "c29_archive", "c30_everything_through_pdw", "c32_enrichment",
    "c34_agent_sessions", "c35_bot_logs", "c37_every_kind_in_an_app", "c38_requests_show_in_chat",
    "s4_mail_calendar_contacts", "s5_texts_calls_voicemails", "s6_photos",
)


@pytest.mark.parametrize("name", NEW_SQL_CHECKS)
@pytest.mark.parametrize("rows", [None, []])
def test_a_new_check_is_never_green_without_evidence(monkeypatch, name: str, rows: list | None) -> None:
    monkeypatch.setattr(contract_audit, "pdw_sql", lambda intent, sql, **_: rows)
    verdict = getattr(contract_audit, name)()
    assert verdict.contract == name.split("_")[0].upper()
    assert verdict.status == contract_audit.YELLOW, verdict.evidence
    assert "could not read" in verdict.evidence


@pytest.mark.parametrize(("untraced", "expected"), [(0, "not graded"), (1, "red")])
def test_c23_traces_every_executed_change_to_a_grant(monkeypatch, untraced: int, expected: str) -> None:
    monkeypatch.setattr(contract_audit, "pdw_sql", _answers({"executed changes and their grants": [
        {"requests": 9, "human": 6, "granted": 3 - untraced, "untraced": untraced}]}))
    verdict = contract_audit.c23_permission()
    assert verdict.status == expected
    # A clean ledger is not proof: connected tools write without passing it.
    assert "outside" in verdict.evidence


def _outcomes(**overrides: int) -> list[dict]:
    return [{"approved": 12, "done": 12, "failed": 0, "twice": 0, "waiting": 0, "cancelled_by_person": 0,
             "cancelled_with_reason": 0, "cancelled_no_reason": 0, "scheduled": 0, "other": 0, "replies": 3, "unconfirmed": 0, "detached": 0,
             **overrides}]


@pytest.mark.parametrize(("overrides", "expected"), [
    ({}, "green"),
    ({"done": 11, "scheduled": 1}, "green"),
    ({"done": 11, "failed": 1}, "red"),
    ({"twice": 1}, "red"),
    ({"detached": 1}, "red"),
    ({"done": 11, "waiting": 1}, "red"),
    ({"done": 11, "other": 1}, "yellow"),
    ({"done": 11, "cancelled_by_person": 1}, "green"),
    ({"done": 11, "cancelled_no_reason": 1}, "yellow"),
    ({"done": 11, "cancelled_with_reason": 1}, "not graded"),
    ({"done": 10, "cancelled_with_reason": 1, "cancelled_no_reason": 1}, "yellow"),
    ({"done": 10, "cancelled_with_reason": 1, "failed": 1}, "red"),
    ({"unconfirmed": 1}, "not graded"),
    # Nothing approved this week proves nothing.
    ({"approved": 0, "done": 0, "replies": 0}, "not graded"),
])
def test_c25_grades_what_became_of_each_approval(monkeypatch, overrides: dict, expected: str) -> None:
    monkeypatch.setattr(contract_audit, "pdw_sql", _answers({"approved request outcomes": _outcomes(**overrides)}))
    assert contract_audit.c25_approved_happens_once().status == expected


@pytest.mark.parametrize(("health", "week", "expected"), [
    ({}, {}, "not graded"),
    ({"android_missing_24h": 2, "status": "attention"}, {}, "red"),
    ({}, {"twice": 1}, "red"),
    ({"status": "failing"}, {}, "red"),
    ({"status": "paused"}, {}, "yellow"),
    # Accepted, but no phone row carries its id: unproven, so not clean.
    ({}, {"seen": 7}, "yellow"),
    ({}, {"sent": 0, "seen": 0}, "yellow"),
])
def test_c26_compares_alerts_sent_with_what_the_phone_recorded(monkeypatch, health, week, expected) -> None:
    monkeypatch.setattr(contract_audit, "pdw_sql", _answers({
        "phone alert health": [{"status": "ok", "android_accepted_24h": 4, "android_missing_24h": 0, **health}],
        "alerts sent and recorded": [{"sent": 9, "seen": 9, "twice": 0, "repeated": 0, **week}],
    }))
    assert contract_audit.c26_phone_alerts().status == expected


def _repo(tmp_path: Path, files: dict[str, str]) -> Path:
    def git(*args: str) -> None:
        subprocess.run(["git", "-c", "user.name=Example", "-c", "user.email=example@example.com", *args],
                       cwd=tmp_path, check=True, capture_output=True)
    git("init", "-q")
    for name, text in files.items():
        (tmp_path / name).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / name).write_text(text, encoding="utf-8")
    git("add", "-A")
    git("commit", "-q", "-m", "example")
    return tmp_path


def test_c27_finds_a_credential_without_printing_it(tmp_path: Path) -> None:
    # Built here so this file never holds a credential-shaped literal.
    secret = "ghp_" + "a1B2" * 9
    repo = _repo(tmp_path, {"src/app.py": f"KEY = '{secret}'\n"})
    verdict = contract_audit.c27_public_repo(repo)
    assert verdict.status == contract_audit.RED
    assert "src/app.py" in verdict.evidence and "github" in verdict.evidence
    assert secret not in verdict.evidence


def test_c27_finds_a_credential_a_later_commit_removed(tmp_path: Path) -> None:
    repo = _repo(tmp_path, {"src/app.py": "KEY = '" + "ghp_" + "a1B2" * 9 + "'\n"})
    (repo / "src/app.py").write_text("KEY = ''\n", encoding="utf-8")
    subprocess.run(["git", "-c", "user.name=Example", "-c", "user.email=example@example.com",
                    "commit", "-qam", "remove"], cwd=repo, check=True, capture_output=True)
    verdict = contract_audit.c27_public_repo(repo)
    assert verdict.status == contract_audit.RED
    assert "commits" in verdict.evidence


def test_c27_clean_scan_is_not_graded_because_names_need_a_reader(tmp_path: Path) -> None:
    # A fake key in a test file is named, not counted as a leak.
    repo = _repo(tmp_path, {"src/app.py": "KEY = ''\n", "tests/test_app.py": "K = '" + "ghp_" + "a1B2" * 9 + "'\n"})
    verdict = contract_audit.c27_public_repo(repo)
    assert verdict.status == contract_audit.NOT_GRADED
    assert "tests/test_app.py" in verdict.evidence and "names" in verdict.evidence


def test_c27_withholds_a_verdict_outside_a_repository(tmp_path: Path) -> None:
    assert contract_audit.c27_public_repo(tmp_path).status == contract_audit.YELLOW


@pytest.mark.parametrize(("row", "masked", "expected"), [
    ({}, {}, "not graded"),
    ({"incognito": 1}, {}, "red"),
    ({}, {"secrets": 1}, "red"),
    ({"unread": 200}, {}, "yellow"),
    ({"frames": 0}, {}, "yellow"),
    ({}, {"events": 0}, "yellow"),
])
def test_c28_grades_what_the_weeks_frames_show(monkeypatch, row: dict, masked: dict, expected: str) -> None:
    monkeypatch.setattr(contract_audit, "pdw_sql", _answers({
        "screen capture readings": [{"frames": 1000, "unread": 0, "incognito": 0, **row}],
        "masked screen text": [{"events": 1000, "secrets": 0, **masked}]}))
    assert contract_audit.c28_screen_captures().status == expected


def test_c28_looks_for_masks_where_the_masking_happens(monkeypatch) -> None:
    """The stored reading is never masked, so a search for markers there is
    always zero; the first version of this check read it and could not fail."""
    from personal_data_warehouse.card_redaction import redact

    asked: dict[str, str] = {}
    monkeypatch.setattr(contract_audit, "pdw_sql", lambda intent, sql, **_: asked.update({intent: sql}))
    contract_audit.c28_screen_captures()
    query = asked["masked screen text"]
    assert "timeline.events" in query and "descriptions" not in query
    patterns = re.findall(r"~ '([^']+)'", query)
    # Built here so this file holds no credential- or card-shaped literal.
    for shown in ("key ghp_" + "a1B2" * 9, "card 4111 " + "1111 " * 3 + "exp 12/30"):
        assert any(re.search(pattern, redact(shown)) for pattern in patterns), redact(shown)[:20]


@pytest.mark.parametrize(("remote", "stored", "expected"), [
    ([], 100, "not graded"),
    ([], 99, "yellow"),
    ([{"source": "slack"}], 100, "red"),
    ([], 0, "red"),
])
def test_c29_grades_every_original_file_not_kept(monkeypatch, remote, stored, expected) -> None:
    monkeypatch.setattr(contract_audit, "pdw_sql", _answers({
        "stored attachment files": [{"source": "example", "files": 100, "stored": stored, "no_file": 7}],
        "slack file bytes": remote,
    }))
    verdict = contract_audit.c29_archive()
    assert verdict.status == expected
    assert "example" in verdict.evidence and "oldest" in verdict.evidence and "7 attachments" in verdict.evidence
    if stored == 99:
        assert "shortfall, attachments with no stored file: ['example lacks 1 of 100']" in verdict.evidence


@pytest.mark.parametrize(("status", "expected"), [
    ("ok", "not graded"), ("paused", "not graded"), ("attention", "yellow"), ("unknown", "yellow"), ("failing", "red"),
])
def test_c30_grades_connected_tools_but_not_separate_logins(monkeypatch, status: str, expected: str) -> None:
    monkeypatch.setattr(contract_audit, "pdw_sql", _answers({"connected tools": [
        {"connection": "example_a", "status": "ok"}, {"connection": "example_b", "status": status}]}))
    verdict = contract_audit.c30_everything_through_pdw()
    assert verdict.status == expected
    assert "login" in verdict.evidence


@pytest.mark.parametrize(("seconds", "expected"), [(28.0, "not graded"), (31.0, "red"), (1500.0, "red"), (None, "yellow")])
def test_c31_grades_the_latest_full_run_on_github(monkeypatch, seconds: float | None, expected: str) -> None:
    monkeypatch.setattr(contract_audit, "latest_github_suite_run",
                        lambda: None if seconds is None else (seconds, "abc12345", "2026-12-01T00:00:00Z"))
    verdict = contract_audit.c31_fast_test_suite()
    assert verdict.status == expected
    if seconds is not None:
        assert "local" in verdict.evidence
    else:
        assert "10 successful runs on main" in verdict.evidence


def test_c31_times_the_test_step_of_the_newest_run(monkeypatch) -> None:
    pages = {
        "runs?": {"workflow_runs": [{"id": 7, "head_sha": "abc12345def", "conclusion": "success"}]},
        "runs/7/jobs": {"jobs": [
            {"name": "Lint", "steps": [{"name": "Ruff"}]},
            {"name": "Contract suites", "steps": [{"name": "Test suite", "conclusion": "success",
             "started_at": "2026-12-01T00:00:00Z", "completed_at": "2026-12-01T00:00:25Z"}]}]},
    }
    monkeypatch.setattr(contract_audit, "_github_json",
                        lambda path: next(page for part, page in pages.items() if part in path))
    assert contract_audit.latest_github_suite_run() == (25.0, "abc12345", "2026-12-01T00:00:25Z")
    monkeypatch.setattr(contract_audit, "_github_json", lambda path: None)
    assert contract_audit.latest_github_suite_run() is None


def test_c31_ignores_a_green_run_that_reused_the_suite(monkeypatch) -> None:
    pages = {
        "runs?": {"workflow_runs": [{"id": 42, "head_sha": "c" * 40}, {"id": 41, "head_sha": "d" * 40}]},
        "runs/42/jobs": {"jobs": [{"name": "Tests", "conclusion": "skipped"}]},
        "runs/41/jobs": {"jobs": [{"name": "Tests (image)", "steps": [
            {"name": "Test suite", "started_at": "2001-01-01T00:00:00Z", "completed_at": "2001-01-01T00:00:09Z"},
        ]}]},
    }
    monkeypatch.setattr(contract_audit, "_github_json",
                        lambda path: next(page for part, page in pages.items() if part in path))
    assert contract_audit.latest_github_suite_run() == (9.0, "d" * 8, "2001-01-01T00:00:09Z")


def test_c31_times_a_split_suite_from_its_first_part_to_its_last(monkeypatch) -> None:
    def part(name: str, started: str, completed: str | None) -> dict:
        return {"name": name, "steps": [{"name": "Test suite", "started_at": started, "completed_at": completed}]}

    jobs = [
        part("Tests (python-1)", "2026-12-01T00:00:10Z", "2026-12-01T00:00:30Z"),
        part("Tests (image)", "2026-12-01T00:00:40Z", "2026-12-01T00:00:50Z"),
        part("Tests (go-1)", "2026-12-01T00:00:05Z", "2026-12-01T00:00:35Z"),
    ]
    pages = {"runs?": {"workflow_runs": [{"id": 7, "head_sha": "abc12345def"}]}, "runs/7/jobs": {"jobs": jobs}}
    monkeypatch.setattr(contract_audit, "_github_json",
                        lambda path: next(page for part, page in pages.items() if part in path))
    assert contract_audit.latest_github_suite_run() == (45.0, "abc12345", "2026-12-01T00:00:50Z")

    jobs.append(part("Tests (go-2)", "2026-12-01T00:00:05Z", None))
    assert contract_audit.latest_github_suite_run() is None, "a part without a time leaves the suite's time unknown"


def test_c31_step_name_is_the_workflows() -> None:
    path = contract_audit.REPO_ROOT / ".github/workflows" / contract_audit.SUITE_WORKFLOW
    jobs = yaml.safe_load(path.read_text(encoding="utf-8"))["jobs"].values()
    runs = [step["run"].strip() for job in jobs for step in job["steps"] if step.get("name") == contract_audit.SUITE_STEP]
    assert runs, f"no step named {contract_audit.SUITE_STEP}"
    assert all(run.startswith("uv run pytest") for run in runs)


@pytest.mark.parametrize(("transcripts", "agent_runs", "originals", "frames", "expected"), [
    (0, 0, 0, 0, "not graded"), (1, 0, 0, 0, "red"), (0, 1, 0, 0, "red"), (0, 0, 1, 0, "red"), (0, 0, 0, 1, "red"),
])
def test_c32_is_red_when_the_same_content_was_paid_for_twice(
    monkeypatch, transcripts, agent_runs, originals, frames, expected
) -> None:
    monkeypatch.setattr(contract_audit, "pdw_sql", _answers({
        "transcriptions paid for twice": [{"contents": 20, "twice": transcripts}],
        "enrichment runs paid for twice": [
            {"task_type": "example_enrichment", "contents": 30, "twice": agent_runs}],
        "originals paid for by two tasks": [{"contents": 30, "twice": originals}],
        "identical screen frames paid for twice": [{"contents": 40, "twice": frames}],
        "enrichment tasks not keyed by content": [{"task_type": "example_review", "runs": 5}],
    }))
    verdict = contract_audit.c32_enrichment()
    assert verdict.status == expected
    # What is not judged is said, not left out.
    for unmeasured in ("example_review", "names", "fixed rules"):
        assert unmeasured in verdict.evidence


def _sources(names: Sequence[str], **overrides: dict) -> list[dict]:
    return [{"pipeline": name, "status": "ok", "sla_detector": "marts_ops.source_upstream_health",
             "sla_detector_status": "ok", "sla_exemption": "", **overrides.get(name, {})} for name in names]


GOOGLE_SCOPES = [
    {"pipeline": pipeline, "scope": f"{account}{suffix}"}
    for account in ("a@example.com", "b@example.com")
    for pipeline, suffix in (("gmail", ""), ("google_calendar", "/primary"), ("google_contacts", ""))
]


@pytest.mark.parametrize(("name", "pipelines"), [
    ("s4_mail_calendar_contacts", contract_audit.MAIL_PIPELINES),
    ("s5_texts_calls_voicemails", contract_audit.PHONE_PIPELINES),
])
@pytest.mark.parametrize(("change", "expected"), [
    ({}, "green"),
    ({"sla_detector_status": "quiet"}, "green"),
    ({"sla_detector_status": "late"}, "yellow"),
    ({"sla_detector_status": "away"}, "yellow"),
    ({"sla_detector_status": None}, "yellow"),
    ({"status": "late"}, "yellow"),
    ({"sla_detector_status": "failing"}, "red"),
    ({"status": "failing"}, "red"),
])
def test_source_contracts_follow_each_sources_own_detector(monkeypatch, name, pipelines, change, expected) -> None:
    rows = _sources(pipelines, **{pipelines[-1]: change})
    monkeypatch.setattr(contract_audit, "pdw_sql", _answers(
        {"source currency": rows, "google accounts observed": GOOGLE_SCOPES}))
    verdict = getattr(contract_audit, name)()
    if name.startswith("s5") and expected == "green":
        # Nothing syncs the phone's call log, so S5 cannot be proved green.
        expected = contract_audit.NOT_GRADED
        assert "call log" in verdict.evidence
    assert verdict.status == expected, verdict.evidence
    if expected in ("yellow", "red"):
        assert pipelines[-1] in verdict.evidence


@pytest.mark.parametrize("name", ["s4_mail_calendar_contacts", "s5_texts_calls_voicemails", "s6_photos"])
def test_a_source_that_vanished_from_the_health_mart_is_red(monkeypatch, name: str) -> None:
    pipelines = {"s4": contract_audit.MAIL_PIPELINES, "s5": contract_audit.PHONE_PIPELINES,
                 "s6": contract_audit.PHOTO_PIPELINES}[name[:2]]
    monkeypatch.setattr(contract_audit, "pdw_sql", _answers({
        "source currency": _sources(pipelines[1:]), "google accounts observed": GOOGLE_SCOPES,
        "photo originals": [{"files": 10, "without_bytes": 0}],
        "screenshot originals": [{"files": 10, "without_bytes": 0}]}))
    verdict = getattr(contract_audit, name)()
    assert verdict.status == contract_audit.RED
    assert pipelines[0] in verdict.evidence


def test_s4_wants_every_google_account_in_all_three_sources(monkeypatch) -> None:
    monkeypatch.setattr(contract_audit, "pdw_sql", _answers({
        "source currency": _sources(contract_audit.MAIL_PIPELINES), "google accounts observed": GOOGLE_SCOPES[:-1]}))
    verdict = contract_audit.s4_mail_calendar_contacts()
    assert verdict.status == contract_audit.RED
    assert "google_contacts" in verdict.evidence


@pytest.mark.parametrize(("exempt", "photos", "screens", "expected"), [
    (False, (10, 0), (10, 0), "green"),
    (True, (10, 0), (10, 0), "not graded"),
    (False, (10, 1), (10, 0), "red"),
    (False, (10, 0), (10, 1), "red"),
    (False, (10, 0), (0, 0), "yellow"),
])
def test_s6_wants_every_photo_and_screenshot_and_a_comparison_with_each_device(
    monkeypatch, exempt, photos, screens, expected
) -> None:
    change = {"sla_detector": None, "sla_detector_status": None, "sla_exemption": "no upstream"} if exempt else {}
    monkeypatch.setattr(contract_audit, "pdw_sql", _answers({
        "source currency": _sources(contract_audit.PHOTO_PIPELINES, **{contract_audit.PHOTO_PIPELINES[-1]: change}),
        "photo originals": [dict(zip(("files", "without_bytes"), photos, strict=True))],
        "screenshot originals": [dict(zip(("files", "without_bytes"), screens, strict=True))]}))
    verdict = contract_audit.s6_photos()
    assert verdict.status == expected
    assert "original screenshots" in verdict.evidence


@pytest.fixture()
def no_leak(monkeypatch):
    """No token anywhere, and the tests that guard its host passed."""
    monkeypatch.setattr(contract_audit, "latest_main_suite_result", lambda: ("success", "abc12345"))
    monkeypatch.setattr(contract_audit, "repo_credentials", lambda: contract_audit.RepoScan(1, 1, (), ()))
    monkeypatch.setattr(contract_audit, "pdw_sql", lambda intent, sql, **_: [])


def test_c33_names_what_nothing_measures(no_leak) -> None:
    verdict = contract_audit.c33_tokens_never_leak()
    assert verdict.status == contract_audit.NOT_GRADED, verdict.evidence
    assert "every other token" in verdict.evidence and "server logs" in verdict.evidence


@pytest.mark.parametrize(("name", "value", "expected"), [
    ("TOKEN_HOST_GUARDS", ("test_a_guard_someone" + "_deleted",), "red"),
    ("latest_main_suite_result", lambda: ("failure", "abc12345"), "yellow"),
    ("latest_main_suite_result", lambda: None, "yellow"),
    ("repo_credentials", lambda: contract_audit.RepoScan(1, 1, ("src/app.py (slack_token)",), ()), "red"),
    ("repo_credentials", lambda: None, "yellow"),
    ("pdw_sql", lambda intent, sql, **_: None, "yellow"),
])
def test_c33_is_not_clean_when_a_guard_or_a_scan_is_not(no_leak, monkeypatch, name: str, value, expected: str) -> None:
    monkeypatch.setattr(contract_audit, name, value)
    verdict = contract_audit.c33_tokens_never_leak()
    assert verdict.status == expected, verdict.evidence


@pytest.mark.parametrize(("conclusions", "expected"), [
    (["success"], "not graded"), (["failure", "success"], "yellow"), ([], "yellow"),
    # A run a newer push cancelled says nothing about the suite.
    (["cancelled", "success"], "not graded"), (["cancelled", "failure"], "yellow"),
])
def test_c36_reports_the_workflow_result_when_reuse_is_possible(monkeypatch, conclusions, expected: str) -> None:
    monkeypatch.setattr(contract_audit, "_github_json", lambda path: {
        "workflow_runs": [{"conclusion": c, "head_sha": "abc12345def"} for c in conclusions]})
    verdict = contract_audit.c36_starts_on_any_machine()
    assert verdict.status == expected, verdict.evidence
    if expected == "not graded":
        assert "reuse" in verdict.evidence


def test_c37_reads_the_cards_editors_from_the_card(monkeypatch, tmp_path: Path) -> None:
    """The kinds come from the registry the card draws its forms from; one it loses is a finding."""
    editable, nothing = contract_audit.in_chat_editors()
    assert editable == {
        "gmail.send_email", "slack.send_message", "android_messages.send_message",
        "calendar.create_event", "calendar.update_event", "calendar.delete_event",
        "printer.print_document", "resideo.set_thermostat",
        "gmail.modify_thread_labels", "gmail.create_filter", "gmail.replace_filter", "gmail.create_label", "gmail.update_label",
        "google_people.contacts", "contacts.batch_mutation",
        "apple_contacts.create_contact", "apple_contacts.update_contact", "apple_contacts.merge_contacts",
        "apple_notes.create_note", "apple_notes.update_note",
        "google_drive.upload_file", "google_drive.create_folder", "google_drive.add_permission", "google_drive.update_permission",
        "screen_timelapse.purge_moment", "pdw.mutation_policy",
    }
    assert len(nothing) == 9 and "gmail.archive_threads" in nothing and not editable & nothing
    monkeypatch.setattr(contract_audit, "pdw_sql", lambda intent, sql, **_: [
        {"operation": "slack.send_message", "requests": 1, "decided_in_chat": 1}])
    assert contract_audit.c37_every_kind_in_an_app().status == contract_audit.NOT_GRADED
    monkeypatch.setattr(contract_audit, "IN_CHAT_REVIEW", tmp_path / "card.go")
    (tmp_path / "card.go").write_text("package example\n", encoding="utf-8")
    assert contract_audit.c37_every_kind_in_an_app().status == contract_audit.YELLOW


def test_c34_reads_its_permanent_hosts_from_the_runbook(monkeypatch, tmp_path: Path) -> None:
    """Four hosts do development work; rewording the runbook must not drop one."""
    hosts = contract_audit.permanent_hosts()
    assert len(hosts) == 4, hosts
    public = contract_audit.AGENTS_MD.read_text(encoding="utf-8")
    assert all(f"`{host}`" in public for host in hosts)
    monkeypatch.setattr(contract_audit, "AGENT_HOSTS_DOC", tmp_path / "hosts.md")
    (tmp_path / "hosts.md").write_text("no host is named here\n", encoding="utf-8")
    monkeypatch.setattr(contract_audit, "pdw_sql", lambda intent, sql, **_: [
        {"pipeline": "codex", "device": "host-a", "status": "ok", "landed": 1}])
    assert contract_audit.c34_agent_sessions().status == contract_audit.YELLOW


def test_the_audit_holds_at_most_two_database_connections(monkeypatch) -> None:
    held, most, lock = 0, 0, threading.Lock()
    two, three = threading.Event(), threading.Event()

    def run(*args, **kwargs) -> subprocess.CompletedProcess:
        nonlocal held, most
        with lock:
            held += 1
            most = max(most, held)
            if held > 1:
                two.set()
            if held > 2:
                three.set()
        # The first call waits for a second beside it, however late its thread
        # starts; a third would come in while these are held.
        if not two.wait(30):
            two.set()  # they run one at a time: fail once, not twelve times
        three.wait(0.02)
        with lock:
            held -= 1
        return subprocess.CompletedProcess(args, 0, stdout="[]", stderr="")

    monkeypatch.setattr(contract_audit.subprocess, "run", run)
    with ThreadPoolExecutor(max_workers=6) as pool:
        list(pool.map(lambda _: contract_audit.pdw_sql("example", "SELECT 1"), range(12)))
    assert most == 2


def test_source_contracts_name_real_pipelines() -> None:
    from personal_data_warehouse.pipeline_health import PIPELINES

    known = {pipeline.id for pipeline in PIPELINES}
    named = {*contract_audit.MAIL_PIPELINES, *contract_audit.PHONE_PIPELINES, *contract_audit.PHOTO_PIPELINES,
             *contract_audit.AGENT_PROVIDERS, *contract_audit.KEPT_AGENT_PROVIDERS}
    assert named <= known, named - known
