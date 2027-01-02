"""Repo-level contracts: CI, the search source registry, and the documentation.

The rest of the suite tests the warehouse. This file tests the things that keep
the warehouse's own guardrails honest, and it exists because each of these was
load-bearing and unenforced:

* **CI actually runs.** Until this file landed, ``.github/workflows`` was
  path-filtered to ``app/**`` and ``docker/postgres-pgbackrest/**``, so a pull
  request touching only ``src/``, ``tests/``, ``scripts/`` or the docs triggered
  no CI at all — every Python contract test was an honor system. Worse, the
  strongest tests ``pytest.skip`` when ``POSTGRES_DATABASE_URL`` is unset, so on
  a machine without ``.env`` they evaporate green. A guardrail that silently
  disappears is not a guardrail: that is exactly how a stale ``public.search_text``
  shadow shipped and returned zero rows for 16 days.
* **The search source registry.** ``SEARCH_SOURCE_DEFS`` and ``TIMELINE_ADAPTERS``
  agreed 25-for-25 by luck. A missed entry is not a loud error — it silently puts
  the new adapter in the wrong BM25 index partition (documented as costing 15-16s
  on an unlucky query) and makes the source unscopeable in ``search``.
* **The documentation.** ``priority`` is the single most agent-facing feature of
  ``timeline.events`` and appeared zero times in ``AGENTS.md`` and ``README.md``
  for the four weeks after it shipped.
"""

from __future__ import annotations

import ast
import inspect
import os
import re
import subprocess
from datetime import timedelta
from pathlib import Path

import pytest
import yaml
from dotenv import load_dotenv

from personal_data_warehouse.pipeline_health import PIPELINES, TABLE_PIPELINES
from personal_data_warehouse.search_functions import (
    SEARCH_SOURCE_DEFS,
    SEARCH_TEXT_HIGH_VOLUME_SOURCES,
    SEARCH_TEXT_LOW_VOLUME_ADAPTERS,
)
from personal_data_warehouse.timeline import (
    TIMELINE_ADAPTERS,
    TIMELINE_PRIORITY_BACKGROUND,
    TIMELINE_PRIORITY_CC,
    TIMELINE_PRIORITY_DIRECT,
    TIMELINE_PRIORITY_NOISE,
    TIMELINE_PRIORITY_SELF,
    TIMELINE_TABLE_COVERAGE,
)

from scripts import test_affected
from tests import ci_parts
from tests.warehouse_source import warehouse_method_source

REPO_ROOT = Path(__file__).resolve().parent.parent
AGENTS_MD = REPO_ROOT / "AGENTS.md"
# Per-source and incident detail moved out of AGENTS.md on 2026-10-01 (C12):
# the file every session loads holds the contracts; topic files hold the rest.
AGENT_DOCS = REPO_ROOT / "docs/agents"
FINANCE_DOC = AGENT_DOCS / "finance.md"
SEARCH_PERF_DOC = AGENT_DOCS / "search/performance-contract.md"
HEALTH_SOURCES_DOC = AGENT_DOCS / "health-sources.md"
README_MD = REPO_ROOT / "README.md"
APP_README_MD = REPO_ROOT / "app/README.md"
PYTHON_TESTS_WORKFLOW = REPO_ROOT / ".github/workflows/python-tests.yml"

# The tier labels are stored as quoted SQL literals so they can be interpolated
# straight into an adapter's SELECT; strip the quotes to get the enum label.
PRIORITY_TIERS = tuple(
    label.strip("'")
    for label in (
        TIMELINE_PRIORITY_SELF,
        TIMELINE_PRIORITY_DIRECT,
        TIMELINE_PRIORITY_CC,
        TIMELINE_PRIORITY_NOISE,
        TIMELINE_PRIORITY_BACKGROUND,
    )
)


# ---------------------------------------------------------------------------
# CI: the guardrails must not be able to vanish quietly
# ---------------------------------------------------------------------------


def test_a_ci_run_has_a_database_or_fails_loudly() -> None:
    """Under CI, a missing ``POSTGRES_DATABASE_URL`` is a failure, not a skip.

    The database-backed suites are the only tests that touch a real schema, a
    real BM25 index, and the real read-only role. Without a URL they skip, and a
    CI run with no database is a green run that proved nothing. Named with a
    leading ``a_`` so it reports before the suites it is protecting.
    """
    load_dotenv()
    url = os.environ.get("POSTGRES_DATABASE_URL")
    if url:
        return
    if os.environ.get("CI"):
        pytest.fail(
            "POSTGRES_DATABASE_URL is not set inside CI. The database-backed contract "
            "suites (timeline, pipeline health, schema reorg) would silently skip and "
            "report green. Start the warehouse Postgres image and export the URL."
        )
    pytest.skip("POSTGRES_DATABASE_URL is not set (set CI=1 to make this a failure)")


def _workflow(path: Path) -> dict:
    # PyYAML parses the unquoted `on:` key as the boolean True (the Norway
    # problem); accept either spelling rather than depending on it.
    loaded = yaml.safe_load(path.read_text())
    triggers = loaded.get("on", loaded.get(True))
    assert isinstance(triggers, dict), f"{path.name}: no trigger block"
    loaded["on"] = triggers
    return loaded


def test_python_ci_workflow_exists_and_has_no_path_filter() -> None:
    """The Python suite must run on every pull request, whatever it touched.

    Both pre-existing workflows are path-filtered to their own subtree, which is
    right for an image build and wrong for a correctness gate: the schema
    catalog, the timeline adapters, the pipeline registries and the docs all
    live outside those paths, so the tests that guard them never ran in CI.
    """
    assert PYTHON_TESTS_WORKFLOW.exists(), "the Python test workflow is missing"
    workflow = _workflow(PYTHON_TESTS_WORKFLOW)
    triggers = workflow["on"]

    assert "pull_request" in triggers, "the Python suite must run on pull requests"
    pull_request = triggers["pull_request"] or {}
    assert "paths" not in pull_request and "paths-ignore" not in pull_request, (
        "the Python suite must not be path-filtered: a PR that touches only src/, "
        "tests/, scripts/ or the docs is exactly the PR it exists to catch"
    )

    push = triggers.get("push") or {}
    assert "main" in (push.get("branches") or []), "the Python suite must run on pushes to main"
    assert "paths" not in push and "paths-ignore" not in push


def test_mobile_changes_are_checked_before_landing_and_only_main_can_publish() -> None:
    workflow = _workflow(REPO_ROOT / ".github/workflows/mobile-update.yml")
    triggers = workflow["on"]
    assert "pull_request" in triggers, "mobile verification must run before landing"
    for event in ("pull_request", "push"):
        assert "mobile/**" in triggers[event]["paths"]
        assert ".github/workflows/mobile-update.yml" in triggers[event]["paths"]

    steps = workflow["jobs"]["update"]["steps"]
    commands = [step.get("run") for step in steps]
    checks = ("npm ci", "npx tsc --noEmit", "npx expo lint", "npm test")
    publication = [i for i, step in enumerate(steps) if "EXPO_TOKEN" in step.get("env", {})]
    assert publication, "the preview release path must remain present"
    for check in checks:
        assert check in commands
        assert commands.index(check) < min(publication), "verify before publishing"
    for index in publication:
        assert steps[index].get("if") == "github.event_name == 'push' && github.ref == 'refs/heads/main'", (
            "a pull request must never publish an OTA or queue a native build"
        )


@pytest.mark.parametrize("changed", ["app/example.go", "app/go.mod", "scripts/go_lint.sh"])
def test_ci_runs_the_go_strictness_wall(monkeypatch, tmp_path, changed) -> None:
    """`go build` and `go vet` accept a missed enum case, a dropped error and a nil
    dereference. The landing gate must run both linters for Go changes."""
    config = yaml.safe_load((REPO_ROOT / "app/.golangci.yml").read_text())
    assert config["version"] == "2"
    enabled = set(config["linters"]["enable"])
    assert {"errcheck", "exhaustive", "govet", "ineffassign", "staticcheck", "unused"} <= enabled
    assert config["linters"]["settings"]["exhaustive"]["default-signifies-exhaustive"] is False

    script = (REPO_ROOT / "scripts/go_lint.sh").read_text()
    assert re.search(r'^golangci_lint_version="v\d+\.\d+\.\d+"$', script, re.M)
    assert re.search(r'^nilaway_version="v\d+\.\d+\.\d+(-\d{14}-[0-9a-f]{12})?"$', script, re.M)
    assert 'golangci-lint@$golangci_lint_version"' in script
    assert 'nilaway@$nilaway_version"' in script
    assert "golangci-lint\" run" in script
    assert 'go vet -vettool="$tools/nilaway"' in script

    jobs = _workflow(PYTHON_TESTS_WORKFLOW)["jobs"]
    assert "go-lint" not in jobs and all(job.get("name") != "Go lint" for job in jobs.values())
    checks = yaml.safe_load((REPO_ROOT / ".intelligence/gates.yaml").read_text())["checks"]
    [lint] = [check for check in checks if check["name"] == "go-lint"]
    assert lint["run"] == "uv run --frozen python scripts/test_affected.py --go-lint-if-needed"

    def lint_failure(command, *, cwd, check):
        assert command == ["bash", "scripts/go_lint.sh", "./..."]
        return subprocess.CompletedProcess(command, 1)

    monkeypatch.setattr(test_affected, "REPO_ROOT", tmp_path)
    monkeypatch.setattr(test_affected, "detect_changed_files", lambda *args: [changed])
    monkeypatch.setattr(test_affected.subprocess, "run", lint_failure)
    assert test_affected.main(["--go-lint-if-needed"]) == 1


def _condition(job: dict) -> str:
    return " ".join(job["if"].split())


VERIFIED_SKIP = "needs.check.result == 'success' && needs.check.outputs.skip == 'true'"
ACCEPT_SKIP = f"needs.test.result == 'skipped' && {VERIFIED_SKIP}"


def _assert_lookup(workflow: dict, test_job: str) -> None:
    check = workflow["jobs"]["check"]
    assert check["permissions"] == {"contents": "read", "actions": "read"}
    assert check["timeout-minutes"] <= 2
    checkout, lookup = check["steps"]
    assert checkout["uses"].startswith("actions/checkout@") and checkout["continue-on-error"] is True
    assert lookup["id"] == "lookup" and lookup["continue-on-error"] is True
    assert lookup["if"] == "steps.checkout.outcome == 'success'"
    assert lookup["run"] == 'python3 -m scripts.ci_commit_tests_passed --exclude-run-id "${{ github.run_id }}"'
    assert lookup["env"]["GITHUB_TOKEN"] == "${{ github.token }}"
    assert check["outputs"]["skip"] == "${{ steps.lookup.outcome == 'success' && steps.lookup.outputs.skip == 'true' }}"
    tests = workflow["jobs"][test_job]
    assert tests["needs"] == "check"
    assert _condition(tests) == f"always() && !cancelled() && !({VERIFIED_SKIP})"


def test_release_requires_go_tests_or_a_verified_skip() -> None:
    workflow = _workflow(REPO_ROOT / ".github/workflows/pdw-cli-release.yml")
    _assert_lookup(workflow, "test")
    jobs = workflow["jobs"]
    go = jobs["test"]
    [suite] = [step for step in go["steps"] if step.get("name") == "Run tests"]
    assert suite["run"].rstrip().endswith("go test ./...") and "if" not in suite
    assert "continue-on-error" not in go and "continue-on-error" not in suite
    assert jobs["version"]["needs"] == ["check", "test"]
    assert _condition(jobs["version"]) == (
        f"always() && !cancelled() && (needs.test.result == 'success' || ({ACCEPT_SKIP}))"
    )
    assert jobs["build"]["needs"] == "version"
    assert _condition(jobs["build"]) == "always() && !cancelled() && needs.version.result == 'success'"
    assert jobs["release"]["needs"] == ["version", "build"]
    assert _condition(jobs["release"]) == (
        "always() && !cancelled() && needs.version.result == 'success' && needs.build.result == 'success' && "
        "github.event_name == 'push' && "
        "(github.ref == 'refs/heads/main' || startsWith(github.ref, 'refs/tags/pdw-cli/v'))"
    )


def test_only_main_pushes_can_reuse_the_suite_and_still_save_caches() -> None:
    workflow = _workflow(PYTHON_TESTS_WORKFLOW)
    _assert_lookup(workflow, "tests")
    jobs = workflow["jobs"]
    assert "workflow_dispatch" in workflow["on"]
    assert _condition(jobs["check"]) == "github.event_name == 'push' && github.ref == 'refs/heads/main'"
    assert jobs["caches"]["needs"] == "contracts"
    assert _condition(jobs["caches"]) == (
        "always() && !cancelled() && needs.contracts.result == 'success' && "
        "(github.ref == 'refs/heads/main' || inputs.save_caches)"
    )
    assert set(jobs["caches"]["strategy"]["matrix"]["cache"]) == {"python", "go", "image"}
    saves = [step for step in jobs["caches"]["steps"] if step["name"].startswith("Save ")]
    assert len(saves) == 3
    assert all("needs." not in step["if"] for step in saves)


def test_ci_runs_the_database_backed_contract_suites() -> None:
    """CI runs the whole suite, in parts, and one job fails unless all of it ran.

    There is no list of suites to forget one from: `tests/ci_parts.py` puts every
    test file in the checkout in a part, and the gate compares what the parts
    collected with what they finished. What is left to check here is that the
    workflow starts every part, that a part cannot fail quietly, and that the
    gate runs whatever happened to the parts.
    """
    jobs = _workflow(PYTHON_TESTS_WORKFLOW)["jobs"]
    tests, gate = jobs["tests"], jobs["contracts"]

    assert tests["strategy"]["matrix"] == {"part": ci_parts.part_names()}
    assert tests["strategy"]["fail-fast"] is False, "one failed part would cancel the others' tests"
    for job in (tests, gate):
        for scope in (job, *job["steps"]):
            assert "continue-on-error" not in scope, "a failure must stay a failure"

    [suite] = [step for step in tests["steps"] if step.get("name") == "Test suite"]
    assert "if" not in suite
    assert suite["run"] == (
        "uv run pytest -q -rs --durations=20 --part=${{ matrix.part }} --part-report=part-reports"
    ), "the parts run the plain suite command: no selection, and --durations=20 so slowdowns show early"

    assert gate["needs"] == ["check", "tests"] and gate["if"] == "always()"
    assert gate["permissions"] == {"contents": "read", "actions": "read"}
    validate, checkout, verify, download, coverage = gate["steps"]
    assert _condition(validate) == "needs.tests.result != 'success'"
    assert validate["run"] == (
        'test "${{ ' + "needs.tests.result == 'skipped' && " + VERIFIED_SKIP + ' }}" = true'
    )
    for step in (checkout, verify, download, coverage):
        assert _condition(step) == "needs.tests.result == 'success'"
    assert verify["run"] == "python3 tests/ci_parts.py wait"
    assert coverage["run"] == "python3 tests/ci_parts.py gate part-reports"
    names = [step["name"] for step in gate["steps"]]
    assert names.index("Every part succeeded") < names.index("Download the parts' reports")
    assert gate["timeout-minutes"] * 60 > ci_parts.PARTS_LIMIT_SECONDS > tests["timeout-minutes"] * 60
    assert tests["name"] == ci_parts.PART_JOB_NAME.format("${{ matrix.part }}")


def test_ci_starts_no_more_machines_at_once_than_the_account_runs() -> None:
    """A job past the twentieth waits for a machine, and it may be the slowest part."""
    jobs = _workflow(PYTHON_TESTS_WORKFLOW)["jobs"]
    first_wave = [job for job in jobs.values() if job.get("needs") in (None, "check")]

    machines = sum(len(job.get("strategy", {}).get("matrix", {}).get("part", [None])) for job in first_wave)
    assert machines <= 20
    assert jobs["tests"] in first_wave and jobs["contracts"]["needs"] == ["check", "tests"]
    assert jobs["caches"]["needs"] == "contracts"


def test_ci_starts_the_slow_downloads_before_anything_that_can_run_beside_them() -> None:
    steps = _workflow(PYTHON_TESTS_WORKFLOW)["jobs"]["tests"]["steps"]
    names = [step["name"] for step in steps]

    assert names[0] == "Start pulling the Postgres image"
    assert steps[0]["if"] == "!startsWith(matrix.part, 'gosuite')"
    build = steps[names.index("Start building the agent image")]
    assert build["if"] == "matrix.part == 'image'"
    assert build["run"].split("\n")[:2] == [
        "scripts/ci_test_setup.sh start agent-image-prefetch scripts/ci_agent_image.sh prefetch",
        "scripts/ci_test_setup.sh start agent-image scripts/ci_agent_image.sh load",
    ]
    assert names.index("Start building the agent image") < names.index("Restore the Python environment")


def test_ci_lints_and_checks_the_formal_models() -> None:
    jobs = _workflow(PYTHON_TESTS_WORKFLOW)["jobs"].values()
    commands = [step.get("run", "") for job in jobs for step in job["steps"]]

    assert "uvx ruff@0.14.1 check ." in commands
    assert "uv run python -m tests.formal.mutation_worker_model" in commands


# ---------------------------------------------------------------------------
# the search source registry
# ---------------------------------------------------------------------------


def _search_registry_adapters() -> set[str]:
    return {adapter for _, adapters, _ in SEARCH_SOURCE_DEFS for adapter in adapters}


def test_every_timeline_adapter_has_a_search_source_token() -> None:
    """Every adapter must be reachable through ``sources`` and correctly partitioned.

    ``SEARCH_SOURCE_DEFS`` is the single vocabulary both ``timeline.search_text``
    and ``timeline.search_text_exact`` are generated from, and it is also what
    derives ``SEARCH_TEXT_LOW_VOLUME_ADAPTERS`` — the partial BM25 index the
    broad search pool scans for the low-volume tail. An adapter missing from it
    is therefore wrong twice over: it cannot be scoped by a caller, and its rows
    are only reachable through the global index, which means walking past
    millions of gmail/slack documents (15-16s on an unlucky query).
    """
    missing = sorted({adapter.name for adapter in TIMELINE_ADAPTERS} - _search_registry_adapters())
    assert not missing, (
        "timeline adapters with no SEARCH_SOURCE_DEFS entry: "
        + ", ".join(missing)
        + " — add each to a source token in src/personal_data_warehouse/search_functions.py"
    )


def test_search_source_registry_names_only_real_adapters() -> None:
    """And nothing may claim an adapter that does not exist.

    A typo here is silent in the other direction: the generated SQL filters on a
    ``source``/``kind`` value nothing ever emits, so the token exists, is
    accepted, and always returns zero rows.
    """
    unknown = sorted(_search_registry_adapters() - {adapter.name for adapter in TIMELINE_ADAPTERS})
    assert not unknown, "SEARCH_SOURCE_DEFS names unknown timeline adapters: " + ", ".join(unknown)


def test_search_source_tokens_are_unique_and_high_volume_tokens_are_real() -> None:
    tokens = [token for token, _, _ in SEARCH_SOURCE_DEFS]
    assert len(tokens) == len(set(tokens)), "duplicate SEARCH_SOURCE_DEFS token"
    unknown = sorted(set(SEARCH_TEXT_HIGH_VOLUME_SOURCES) - set(tokens))
    assert not unknown, (
        "SEARCH_TEXT_HIGH_VOLUME_SOURCES names tokens that are not sources: " + ", ".join(unknown)
    )


def test_the_two_bm25_pool_partitions_cover_every_adapter_exactly_once() -> None:
    """High-volume and low-volume must partition the adapters, not overlap or gap.

    The broad pool is two index-ordered scans: the global BM25 index for the
    high-volume adapters and a partial index for everything else. An adapter in
    neither partition is invisible to a broad search; one in both is scored
    twice.
    """
    high = {
        adapter
        for token, adapters, _ in SEARCH_SOURCE_DEFS
        if token in SEARCH_TEXT_HIGH_VOLUME_SOURCES
        for adapter in adapters
    }
    low = set(SEARCH_TEXT_LOW_VOLUME_ADAPTERS)
    assert not (high & low), "adapter in both BM25 pool partitions: " + ", ".join(sorted(high & low))
    assert high | low == _search_registry_adapters()


# ---------------------------------------------------------------------------
# the documented contracts
# ---------------------------------------------------------------------------


def test_agents_md_states_every_contract() -> None:
    """Every contract must be stated where future work will read them.

    Zach's requirement is that "future developers / developer agents understand
    these contracts and honor them on future work in this repo". A contract that
    lives only in a Python comment is not a contract anyone can honor.

    Grew from seven to eleven on 2026-08-26. The four added were each already a
    real requirement that nothing in the repo named, and an unnamed contract is
    one nobody is accountable for: search quality and embedding freshness (C8),
    one obvious way to do a thing (C9), backups that have actually been restored
    (C10), and per-source SLAs (C11). C10 is the cautionary one -- production
    had no valid backup for a day while every health surface read green.
    """
    text = AGENTS_MD.read_text()
    assert "## The contracts" in text
    section = text.split("## The contracts", 1)[1]
    for marker in ("C1", "C2", "C3", "C4", "C5", "C6", "C7", "C8", "C9", "C10", "C11", "C12"):
        assert re.search(rf"\*\*{marker}\b", section[:12000]), f"contract {marker} is not stated"


def test_every_stated_contract_has_a_living_audit_check() -> None:
    """A contract stated in prose and graded by nobody drifts to untrue.

    scripts/contract_audit.py is the living grade: one verdict per contract,
    read from the production health surfaces. Every C<n> and S<n> stated in
    AGENTS.md must have a check registered there, so a new contract cannot be
    written down without also being measured.
    """
    text = AGENTS_MD.read_text()
    section = text.split("## The contracts", 1)[1].split("\n## ", 1)[0]
    stated = set(re.findall(r"\*\*([CS]\d+) —", section))
    assert {"C1", "C11", "C12", "S1", "S2", "S3"} <= stated, stated
    audit = (REPO_ROOT / "scripts/contract_audit.py").read_text()
    checks = audit.split("CHECKS = [", 1)[1].split("]", 1)[0]
    registered = {name.upper() for name in re.findall(r"\b([cs]\d+)_", checks)}
    missing = sorted(stated - registered)
    assert not missing, f"contracts stated in AGENTS.md with no check in scripts/contract_audit.py: {missing}"


def test_contract_audit_uses_the_benchmark_collectors_latency_target() -> None:
    """The living grade must not drift from the health row it cites.

    C6 used to duplicate the benchmark's two-second target as an unrelated
    literal. A future tune could then make SQL green and the audit red (or the
    reverse) while both appeared internally consistent.
    """

    from personal_data_warehouse.search_benchmark_runner import LATENCY_P50_TARGET_MS
    from scripts import contract_audit

    assert contract_audit.SEARCH_P50_TARGET_SECONDS == LATENCY_P50_TARGET_MS / 1000


def test_s2_backlog_is_overdue_only_two_days_after_pdw_ingested_the_recording(monkeypatch) -> None:
    """An old recording that arrived today is not two days overdue.

    On 2026-10-25 a phone migration ingested 77 Google Recorder memos from
    2017-2022, and a backlog bounded by recorded_at alone graded S2 red four
    hours later while the hourly enrichment job was draining them.
    """
    from scripts import contract_audit

    seen: dict[str, str] = {}

    def fake_pdw_sql(intent: str, sql: str, **_kwargs):
        seen[intent] = sql
        return None

    monkeypatch.setattr(contract_audit, "pdw_sql", fake_pdw_sql)
    contract_audit.s2_voice()

    sql = " ".join(seen["voice coverage"].split())
    for column in ("untranscribed", "unenriched"):
        expression = sql.split(f") AS {column},", 1)[0].rsplit("count(*) FILTER", 1)[1]
        assert "recorded_at < now() - interval '2 days'" in expression, column
        assert "ingested_at < now() - interval '2 days'" in expression, column


def _c11_sla_row(pipeline: str, *, detector: str | None = None, status: str | None = None,
                 exemption: str | None = None, basis: str = "measured") -> dict:
    return {"pipeline": pipeline, "data_basis": basis, "sla_detector": detector,
            "sla_detector_status": status, "sla_exemption": exemption}


def _fake_c11_sql(monkeypatch, pipelines: list[dict] | None, slas: list[dict] | None = None) -> dict[str, str]:
    from scripts import contract_audit

    seen: dict[str, str] = {}
    rows = {
        "source slas": slas if slas is not None else [
            _c11_sla_row("gmail", detector="marts_ops.source_upstream_health", status="ok"),
            _c11_sla_row("hacker_news", exemption="every run re-lists the newest page of each list"),
        ],
        "source pipeline health": pipelines,
        "android call recordings health": [{"device": "example-phone", "status": "ok"}],
    }

    def fake_pdw_sql(intent: str, sql: str, **_kwargs):
        seen[intent] = sql
        return rows[intent]

    monkeypatch.setattr(contract_audit, "pdw_sql", fake_pdw_sql)
    return seen


def test_c11_grades_a_failing_source_pipeline_yellow(monkeypatch) -> None:
    """A source outside Slack and finance that is down still grades C11.

    On 2026-10-25 browser_history had been failing since 2026-10-16 while C7
    (which defers current state to C11) and C11 (which read only the Slack and
    finance detectors) both stayed green.
    """
    from scripts import contract_audit

    _fake_c11_sql(monkeypatch, [{"pipeline": "browser_history", "status": "failing"}])
    verdict = contract_audit.c11_source_slas()

    assert verdict.status == contract_audit.YELLOW
    assert "pipeline:browser_history=failing" in verdict.evidence


def test_c11_reads_only_source_pipelines_that_are_down(monkeypatch) -> None:
    """Manual pipelines never go stale, unknown is C7's grade, internal is C10's."""
    from scripts import contract_audit

    seen = _fake_c11_sql(monkeypatch, [])
    verdict = contract_audit.c11_source_slas()

    assert verdict.status == contract_audit.GREEN
    sql = " ".join(seen["source pipeline health"].split())
    assert "FROM marts_ops.pipeline_health" in sql
    assert "kind IN ('source', 'derived', 'enrichment')" in sql
    assert "status NOT IN ('ok', 'manual', 'unknown')" in sql
    assert "kind = 'source'" in " ".join(seen["source slas"].split())


def test_c11_is_red_while_a_source_has_no_stated_sla_or_no_detector_and_no_exemption(monkeypatch) -> None:
    """The 2026-11-11 run: 16 of 41 sources stated no basis and most had no detector."""
    from scripts import contract_audit

    _fake_c11_sql(monkeypatch, [], slas=[_c11_sla_row("gmail", basis="")])
    verdict = contract_audit.c11_source_slas()
    assert verdict.status == contract_audit.RED
    assert "no stated SLA: ['gmail']" in verdict.evidence
    assert "neither detector nor exemption: ['gmail']" in verdict.evidence


def test_c11_grades_a_detector_that_is_not_ok_yellow(monkeypatch) -> None:
    from scripts import contract_audit

    _fake_c11_sql(monkeypatch, [], slas=[
        _c11_sla_row("gmail", detector="marts_ops.source_upstream_health", status="late"),
        _c11_sla_row("slack", detector="marts_ops.slack_conversation_health", status=None),
        _c11_sla_row("apple_voice_memos", detector="marts_ops.voice_memo_landing_health", status="quiet"),
    ])
    verdict = contract_audit.c11_source_slas()
    assert verdict.status == contract_audit.YELLOW
    assert "gmail:marts_ops.source_upstream_health=late" in verdict.evidence
    # A detector that has said nothing is not health.
    assert "slack:marts_ops.slack_conversation_health=unknown" in verdict.evidence
    assert "apple_voice_memos" not in verdict.evidence.split("not ok:")[1]


def test_c11_is_red_on_a_source_with_neither_detector_nor_exemption(monkeypatch) -> None:
    from scripts import contract_audit

    _fake_c11_sql(monkeypatch, [], slas=[
        _c11_sla_row("gmail", detector="marts_ops.source_upstream_health", status="ok"),
        _c11_sla_row("whoop"),
    ])
    verdict = contract_audit.c11_source_slas()
    assert verdict.status == contract_audit.RED
    assert "neither detector nor exemption: ['whoop']" in verdict.evidence


def test_c11_grades_an_unknown_detector_yellow(monkeypatch) -> None:
    from scripts import contract_audit

    _fake_c11_sql(monkeypatch, [], slas=[
        _c11_sla_row("gmail", detector="marts_ops.source_upstream_health", status="unknown"),
    ])
    verdict = contract_audit.c11_source_slas()
    assert verdict.status == contract_audit.YELLOW
    assert "gmail:marts_ops.source_upstream_health=unknown" in verdict.evidence


def test_c11_names_a_pipeline_whose_only_host_is_an_away_laptop(monkeypatch) -> None:
    from scripts import contract_audit

    _fake_c11_sql(monkeypatch, [], slas=[
        _c11_sla_row("gmail", detector="marts_ops.source_upstream_health", status="ok"),
        _c11_sla_row("x", detector="marts_ops.source_upstream_health", status="away"),
    ])
    verdict = contract_audit.c11_source_slas()
    # Nothing is being observed: not a fault, and not health.
    assert verdict.status == contract_audit.YELLOW
    assert "x:marts_ops.source_upstream_health=away" in verdict.evidence


def test_c11_is_green_with_every_source_detected_or_structurally_exempt(monkeypatch) -> None:
    from scripts import contract_audit

    _fake_c11_sql(monkeypatch, [], slas=[
        _c11_sla_row("gmail", detector="marts_ops.source_upstream_health", status="ok"),
        _c11_sla_row("hacker_news", exemption="every run re-lists the newest page of each list"),
    ])
    verdict = contract_audit.c11_source_slas()
    assert verdict.status == contract_audit.GREEN
    assert "1 exempt because no comparison can exist (hacker_news)" in verdict.evidence


def test_c11_withholds_its_verdict_when_pipeline_health_is_unreadable(monkeypatch) -> None:
    """Before the sla_* columns are deployed the query fails: withheld, not green."""
    from scripts import contract_audit

    monkeypatch.setattr(
        contract_audit, "pdw_sql",
        lambda intent, sql, **_k: None if intent == "source slas" else [],
    )
    verdict = contract_audit.c11_source_slas()

    assert verdict.status == contract_audit.YELLOW
    assert "verdict withheld" in verdict.evidence
    assert "pipeline_health" in verdict.evidence


def test_slack_dm_wakeup_exclusion_reads_the_schedulers_own_windows() -> None:
    """The health view tells a scheduled wake-up from a late DM by the scheduler's numbers.

    A quiet DM is excused from the 15-minute landing SLA only because the
    freshness pass polls it every 15m/2h/12h once it is quiet past the
    four-hour hot window. If the view kept its own copy of
    those windows, retuning the scheduler would leave it excusing the wrong
    messages. The behaviour itself is proven in tests/test_pipeline_health.py.
    """
    from personal_data_warehouse import slack_sync
    from personal_data_warehouse.defs import slack_sync as slack_sync_defs

    assert slack_sync.SLACK_IM_FRESHNESS_WINDOW == timedelta(hours=4)
    assert slack_sync.SLACK_FRESHNESS_WARM_WINDOW == timedelta(days=30)
    assert slack_sync.SLACK_FRESHNESS_COOL_WINDOW == timedelta(days=365)
    defs_source = Path(slack_sync_defs.__file__).read_text()
    assert "SLACK_FRESHNESS_WARM_WINDOW.days" in defs_source, "the Dagster pass must default to the shared warm window"
    for env in ("SLACK_ASSET_DM_WINDOW_MINUTES", "SLACK_ASSET_MPIM_WINDOW_MINUTES"):
        assert f'_int_env("{env}", SLACK_IM_HOT_WINDOW_MINUTES)' in defs_source, (
            f"{env} must default to the shared hot window"
        )
    assert "SLACK_IM_HOT_WINDOW_MINUTES = int(SLACK_IM_FRESHNESS_WINDOW.total_seconds() // 60)" in defs_source
    runner_default = inspect.signature(slack_sync.SlackSyncRunner).parameters["freshness_cool_window"].default
    assert runner_default == slack_sync.SLACK_FRESHNESS_COOL_WINDOW

    view = warehouse_method_source("_ensure_slack_conversation_health_view")
    for name in (
        "SLACK_IM_FRESHNESS_WINDOW",
        "SLACK_FRESHNESS_WARM_WINDOW",
        "SLACK_FRESHNESS_COOL_WINDOW",
        "SLACK_FRESHNESS_DUE_INTERVALS[0]",
        "SLACK_FRESHNESS_DUE_INTERVALS[1]",
        "SLACK_FRESHNESS_DUE_INTERVALS[2]",
        "SLACK_DM_WAKEUP_MARGIN_SECONDS",
    ):
        assert "{" + name in view, f"the wake-up rule must interpolate {name}, not a literal"


def _s1_rows(*statuses: str, dm_age_seconds: float = 600) -> list[dict]:
    types = ("im", "mpim", "private_channel", "public_channel")
    return [
        {"conversation_type": kind, "status": status, "refreshed_fraction": 1,
         "message_age_seconds": dm_age_seconds if kind == "im" else 60}
        for kind, status in zip(types, statuses)
    ]


@pytest.mark.parametrize(
    ("statuses", "expected"),
    [
        (("ok", "ok", "ok", "ok"), "green"),
        (("late", "ok", "ok", "ok"), "yellow"),
        (("ok", "unknown", "ok", "ok"), "yellow"),
        (("ok", "ok", "attention", "ok"), "yellow"),
        (("late", "ok", "ok", "stale"), "red"),
    ],
)
def test_s1_grades_stale_red_and_late_or_unknown_yellow(
    monkeypatch: pytest.MonkeyPatch, statuses: tuple[str, ...], expected: str
) -> None:
    """S1 grades severity the way S2 and S3 do.

    Live on 2026-10-26 the im row read `late` (p95 1,669s against 900s) and S1
    graded RED, the same colour as a DM type an hour behind. `stale` is the
    view's fault level; `late`, `attention` and `unknown` are worth a look.
    """
    from scripts import contract_audit

    monkeypatch.setattr(contract_audit, "pdw_sql", lambda intent, sql: _s1_rows(*statuses))
    verdict = contract_audit.s1_slack()
    assert verdict.status == expected, verdict.evidence


def test_s1_is_yellow_when_the_newest_dm_is_over_a_day_old(monkeypatch: pytest.MonkeyPatch) -> None:
    from scripts import contract_audit

    rows = _s1_rows("ok", "ok", "ok", "ok", dm_age_seconds=25 * 3600)
    monkeypatch.setattr(contract_audit, "pdw_sql", lambda intent, sql: rows)
    assert contract_audit.s1_slack().status == contract_audit.YELLOW


def test_c5_requires_enrichment_to_read_the_intermediate_layer() -> None:
    """C5 must say what a transformation READS, not only where its output lives.

    The original wording said identity and enrichment "live in derived_*" and
    stopped there. Every enforced registry therefore passed while
    base_alice_voice_recordings sat at 53 recordings with 0 transcripts: the
    transcription pass named base_apple_voice_memos.files directly, so a second
    voice source was invisible to it. The contract has to constrain the input.
    """
    text = AGENTS_MD.read_text()
    section = text.split("## The contracts", 1)[1].split("\n## ", 1)[0]
    c5 = section.split("**C5", 1)[1].split("**C6", 1)[0]
    assert "READ" in c5, "C5 does not say what a transformation must read from"
    assert "alice" in c5.lower(), (
        "C5 does not carry the evidence that made the input rule necessary"
    )


def test_agents_md_documents_every_priority_tier() -> None:
    """All five tiers, plus the ``unclassified`` sentinel, must be documented.

    ``priority`` is what an agent filters a timeline read by, and it appeared
    zero times in AGENTS.md and README.md. Deriving the tier list from the
    registry means adding a sixth tier fails here until it is written down.
    """
    text = AGENTS_MD.read_text()
    assert "## Timeline priority tiers" in text
    section = text.split("## Timeline priority tiers", 1)[1]
    for tier in PRIORITY_TIERS:
        assert f"`{tier}`" in section, f"priority tier '{tier}' is not documented"
    assert "unclassified" in section, "the unclassified fail-loud sentinel is not documented"
    assert "adapter_signature" in section, (
        "the re-walk cost of changing an adapter's classification is not documented"
    )


def test_the_priority_filter_is_documented_where_search_is_documented() -> None:
    """``priorities`` is implemented in SQL, the CLI and MCP, and documented nowhere.

    Thirty days of real agent sessions used ``--priority`` six times while
    writing 321 ``ILIKE``-on-``base_*`` queries. The tiers were written down;
    the *filter that applies them* was not, in either reader-facing document.
    """
    for path in (AGENTS_MD, README_MD):
        text = path.read_text()
        assert "priorities" in text, f"{path.name} never mentions the priorities filter"
        assert "priorities => ARRAY" in text, (
            f"{path.name} does not show the SQL form of the priority filter"
        )
        assert "--priority" in text, (
            f"{path.name} does not show the CLI form of the priority filter"
        )


def test_the_unclassified_sentinel_is_not_presented_as_a_sixth_tier() -> None:
    """``unclassified`` is accepted by the filter but is not a tier.

    Scoping a search to it is how a classification outage is found, so it stays
    valid input — which is exactly why every place that lists it has to say what
    it is. The CLI's own error used to print it in the same breath as the five
    real tiers with nothing to distinguish it.
    """
    for path in (AGENTS_MD, README_MD):
        text = path.read_text()
        assert "unclassified" in text, f"{path.name} never mentions the sentinel"
        window = text[text.index("unclassified") : text.index("unclassified") + 400]
        assert "sentinel" in window, (
            f"{path.name} mentions unclassified without saying it is a fail-loud sentinel"
        )


@pytest.mark.parametrize("path", (FINANCE_DOC, README_MD))
def test_plaid_docs_use_update_mode_for_existing_item_repairs(path: Path) -> None:
    """Repairing consent must preserve the existing Plaid Item identity.

    Running a new Link flow for ``action_required`` can mint a second Item for
    the same institution. Both Items then sync, double-counting balances and
    transactions. The docs may retain that incident as history, but their
    executable repair guidance must use update mode and reserve Link for a
    genuinely new institution.
    """

    text = path.read_text()
    section = text.split("## Plaid Finance", 1)[1].split("\n## ", 1)[0]
    update_command = "`pdw ingest plaid update <item-id>`"
    assert update_command in section, f"{path.name} does not name the existing-Item repair command"

    update_at = section.index(update_command)
    update_window = section[max(0, update_at - 300) : update_at + 500].lower()
    assert "existing item" in update_window, f"{path.name} does not bind update mode to an existing Item"
    assert "identity" in update_window, f"{path.name} does not require the repaired Item identity check"
    assert "accounts available" in update_window, (
        f"{path.name} does not require the post-update account-availability check"
    )

    link_command = "`pdw ingest plaid link`"
    for match in re.finditer(re.escape(link_command), section):
        link_window = section[max(0, match.start() - 250) : match.end() + 250].lower()
        assert "new institution" in link_window, (
            f"{path.name} mentions the Link command without reserving it for a new institution"
        )

    for stale_instruction in (
        "repair by re-running `pdw ingest plaid link`",
        "re-link that institution with `pdw ingest plaid link` to clear it",
    ):
        assert stale_instruction.lower() not in section.lower(), (
            f"{path.name} still teaches repair-by-Link: {stale_instruction}"
        )


def test_plaid_item_health_catalog_repairs_the_existing_item_without_new_link() -> None:
    """SQL discovery must not turn an Item repair into a duplicate Link."""

    from personal_data_warehouse.warehouse_catalog import CATALOG

    comment = CATALOG.object("marts_ops_plaid_item_health").comment
    update_command = "`pdw ingest plaid update <item-id>`"
    assert update_command in comment

    update_at = comment.index(update_command)
    update_window = comment[max(0, update_at - 100) : update_at + 100].lower()
    assert "existing item" in update_window

    lowered = comment.lower()
    assert "new link" in lowered
    new_link_at = lowered.index("new link")
    new_link_window = lowered[max(0, new_link_at - 50) : new_link_at + 50]
    assert "never" in new_link_window or "do not" in new_link_window
    assert "`pdw ingest plaid link`" not in lowered
    assert "institution" in lowered and "account health" in lowered
    assert len(comment.encode("utf-8")) <= 187


def test_plaid_desktop_oauth_does_not_require_a_redirect_uri() -> None:
    """Plaid's desktop popup works without the mobile redirect prerequisite."""

    text = APP_README_MD.read_text()
    section = text.split("## Plaid CLI: repair an existing Item", 1)[1].split("\n## ", 1)[0]
    assert "desktop web" in section.lower() and "without a redirect URI" in section
    assert "mobile" in section.lower() and "webview" in section.lower() and "required" in section
    assert "Production" in section and "HTTPS" in section
    assert "HTTP localhost" in section and "Sandbox" in section


def test_agents_md_has_a_general_add_a_source_checklist() -> None:
    """A checklist for *any* source, not only the photo-source one that existed.

    Each enforced registry is named so a reader can find the test that will fail
    them; each silent one is named because nothing else will.
    """
    text = AGENTS_MD.read_text()
    assert "## Adding a warehouse source" in text
    section = text.split("## Adding a warehouse source", 1)[1].split("\n## ", 1)[0]
    for registry in (
        "warehouse_catalog.json",
        "generate_go_warehouse_catalog.py",
        "TableSpec",
        "TIMELINE_TABLE_COVERAGE",
        "TABLE_PIPELINES",
        "TIMELINE_ADAPTERS",
        "SEARCH_SOURCE_DEFS",
    ):
        assert registry in section, f"the add-a-source checklist does not mention {registry}"
    assert "ENFORCED" in section and "SILENT" in section, (
        "the checklist must say which steps a test catches and which fail silently"
    )


def test_agents_md_states_the_performance_contract() -> None:
    """C6 is documented nowhere and has already cost three incidents."""
    assert "docs/agents/search/performance-contract.md#performance-contract" in AGENTS_MD.read_text()
    text = SEARCH_PERF_DOC.read_text()
    assert "## Performance contract" in text
    section = text.split("## Performance contract", 1)[1].split("\n## ", 1)[0]
    assert "statement timeout" in section
    assert "parallel_workers_launched" in section, (
        "the 'confirm we are using the host before optimizing' evidence is missing"
    )


def test_agents_md_covers_whoop() -> None:
    """WHOOP appeared zero times in AGENTS.md despite being a first-class source."""
    text = HEALTH_SOURCES_DOC.read_text()
    assert "## WHOOP" in text, "the agent docs do not mention WHOOP at all"
    section = text.split("## WHOOP", 1)[1].split("\n## ", 1)[0]
    assert "base_whoop.cycles" in section
    assert "private.whoop_oauth_tokens" in section
    assert "docs/whoop-oauth-operations.md" in section


def test_agents_md_covers_whoop_private() -> None:
    """The private API is a second WHOOP source with its own credential.

    It is the only source whose auth is a captured browser session, and the
    only one whose units disagree with a sibling source (seconds vs
    milliseconds of the same measurement), so both have to be written down
    where an agent reading AGENTS.md will hit them.
    """
    text = HEALTH_SOURCES_DOC.read_text()
    assert "## WHOOP private API" in text, "the agent docs do not mention the WHOOP private API"
    section = text.split("## WHOOP private API", 1)[1].split("\n## ", 1)[0]
    assert "base_whoop_private.journal_entries" in section
    assert "private.whoop_private_sessions" in section
    assert "docs/whoop-private-api.md" in section
    assert "pdw whoop publish-session" in section, (
        "the section must name the command that repairs a dead session"
    )
    assert "hrv_rmssd" in section and "second" in section, (
        "the seconds-vs-milliseconds trap against the public API is a 1000x error"
    )


def _registered_names(prefix: str, *, excluding: tuple[str, ...] = ()) -> tuple[set[str], set[str]]:
    """The coverage tables and timeline adapters belonging to one source.

    ``whoop_private_*`` shares the ``whoop_`` prefix with the public WHOOP
    source, so a bare ``startswith`` glob folds two sources into one set: the
    public assertion then passes on the private source's rows and the private
    assertion can never fail on its own. Longer prefixes living under a shorter
    one are subtracted explicitly rather than tolerated.
    """

    def matches(name: str) -> bool:
        return name.startswith(prefix) and not any(name.startswith(x) for x in excluding)

    return (
        {name for name in TIMELINE_TABLE_COVERAGE if matches(name)},
        {adapter.name for adapter in TIMELINE_ADAPTERS if matches(adapter.name)},
    )


def _assert_source_is_registered(
    prefix: str,
    *,
    excluding: tuple[str, ...] = (),
    pipeline_id: str,
    expected_adapters: set[str],
) -> None:
    tables, adapters = _registered_names(prefix, excluding=excluding)
    assert tables, f"no {prefix}* tables registered — update this test"
    assert tables <= set(TABLE_PIPELINES), (
        f"{prefix}* tables missing from TABLE_PIPELINES: {sorted(tables - set(TABLE_PIPELINES))}"
    )
    assert pipeline_id in {entry.id for entry in PIPELINES}
    assert {name for name in TABLE_PIPELINES if TABLE_PIPELINES[name].pipeline == pipeline_id} <= tables
    # Pinning the exact adapter set is the point: a source that grows an event
    # table and forgets TIMELINE_ADAPTERS fails silently everywhere else.
    assert adapters == expected_adapters
    for name in adapters:
        source_table = next(a.source_table for a in TIMELINE_ADAPTERS if a.name == name)
        assert source_table in tables, f"{name} reads {source_table}, which this source does not own"
        assert TIMELINE_TABLE_COVERAGE[source_table].role == "events", source_table


def test_whoop_is_registered_in_both_registries() -> None:
    """The claim the WHOOP section makes about coverage is checked, not asserted."""
    _assert_source_is_registered(
        "whoop_",
        excluding=("whoop_private_",),
        pipeline_id="whoop",
        expected_adapters={"whoop_cycle", "whoop_recovery", "whoop_sleep", "whoop_workout"},
    )


def test_whoop_private_is_registered_in_both_registries() -> None:
    """The private API is a separate source and needs its own registrations.

    It syncs the same cycles/sleeps/recoveries/workouts the public API does, so
    only tables with no public equivalent may be events tables: the journal,
    the weekly Healthspan update and WHOOP Coach messages. An adapter over the
    private copies would emit a duplicate of every health event onto a
    43M-row timeline.
    """
    _assert_source_is_registered(
        "whoop_private_",
        pipeline_id="whoop_private",
        expected_adapters={"whoop_private_journal", "whoop_private_healthspan", "whoop_private_coach"},
    )
    tables, _ = _registered_names("whoop_private_")
    duplicated = {
        "whoop_private_cycles",
        "whoop_private_sleeps",
        "whoop_private_recoveries",
        "whoop_private_workouts",
        "whoop_private_heart_rate_samples",
        "whoop_private_heart_rate_seconds",
        "whoop_private_heart_rate_second_hours",
        "whoop_private_sleep_events",
        "whoop_private_documents",
        "whoop_private_stress_samples",
    }
    assert duplicated <= tables
    for table in duplicated:
        assert TIMELINE_TABLE_COVERAGE[table].role == "detail", (
            f"{table} is classified {TIMELINE_TABLE_COVERAGE[table].role!r}; the public "
            "base_whoop adapters already put these events on the timeline"
        )


# Base schemas whose tables are all classified ``entity`` or ``state`` because
# their real-world events are normalized into an intermediate ``derived_*`` or
# ``marts_*`` relation before reaching ``timeline.events``.
BASE_SCHEMA_TIMELINE_INTERMEDIATES: dict[str, tuple[str, ...]] = {
    "base_plaid": ("finance_transactions", "finance_observations"),
    "base_simplefin": ("finance_transactions", "finance_observations"),
}

# Base schemas that genuinely do not emit rows onto ``timeline.events``. Adding
# an entry here is a deliberate claim that the source has no event stream for
# search or timeline context.
TIMELINE_EXEMPT_BASE_SCHEMAS: dict[str, str] = {
    "base_android_screen_time": (
        "high-frequency per-app foreground/lock usage telemetry; queried via "
        "marts_android_screen_time.daily_usage and base_android_screen_time.events "
        "rather than timeline.events"
    ),
    "base_openwhoop": (
        "1 Hz heart rate telemetry and the OpenWhoop app's own, unvalidated estimates; "
        "WHOOP's cloud cycles, sleeps and workouts already reach timeline.events from "
        "base_whoop, so the app's copies would duplicate them"
    ),
}


def test_every_base_source_schema_reaches_the_timeline_or_is_exempt() -> None:
    """C1 at the source-schema level: a new ``base_*`` source cannot classify
    every table as ``entity``/``state`` and silently omit a timeline adapter."""
    from personal_data_warehouse.relations import (
        AI_EVENT_SOURCE_RELATIONS,
        VOICE_EVENT_SOURCE_RELATIONS,
    )
    from personal_data_warehouse.warehouse_catalog import CATALOG

    adapter_tables: set[str] = set()
    for adapter in TIMELINE_ADAPTERS:
        if adapter.source_table == "ai_conversation_events":
            adapter_tables.update(AI_EVENT_SOURCE_RELATIONS.values())
        elif adapter.source_table == "marts_voice_memos_recordings":
            adapter_tables.update(VOICE_EVENT_SOURCE_RELATIONS.values())
        else:
            adapter_tables.add(adapter.source_table)

    base_schemas: dict[str, list[str]] = {}
    for obj in CATALOG.objects:
        if obj.kind == "table" and obj.layer == "base":
            base_schemas.setdefault(obj.schema, []).append(obj.id)

    direct_schemas: set[str] = set()
    for schema, table_ids in base_schemas.items():
        for table_id in table_ids:
            cov = TIMELINE_TABLE_COVERAGE[table_id]
            if cov.role == "events":
                assert table_id in adapter_tables, (schema, table_id)
                direct_schemas.add(schema)
            elif cov.role == "detail":
                cursor = cov
                while cursor.role == "detail":
                    assert cursor.parent in TIMELINE_TABLE_COVERAGE, (schema, table_id, cursor.parent)
                    cursor = TIMELINE_TABLE_COVERAGE[cursor.parent]
                assert cursor.role == "events", (schema, table_id)
                direct_schemas.add(schema)

    for schema, targets in BASE_SCHEMA_TIMELINE_INTERMEDIATES.items():
        assert schema in base_schemas, f"unknown schema in BASE_SCHEMA_TIMELINE_INTERMEDIATES: {schema}"
        assert schema not in direct_schemas, (
            f"{schema} now has a direct events/detail table; drop it from BASE_SCHEMA_TIMELINE_INTERMEDIATES"
        )
        assert targets, schema
        for target in targets:
            assert TIMELINE_TABLE_COVERAGE[target].role == "events", (schema, target)
            assert target in adapter_tables, (schema, target)

    for schema in TIMELINE_EXEMPT_BASE_SCHEMAS:
        assert schema in base_schemas, f"unknown schema in TIMELINE_EXEMPT_BASE_SCHEMAS: {schema}"
        assert schema not in direct_schemas, (
            f"{schema} now has a direct events/detail table; drop it from TIMELINE_EXEMPT_BASE_SCHEMAS"
        )
        assert schema not in BASE_SCHEMA_TIMELINE_INTERMEDIATES, schema

    covered = direct_schemas | set(BASE_SCHEMA_TIMELINE_INTERMEDIATES) | set(TIMELINE_EXEMPT_BASE_SCHEMAS)
    missing = sorted(set(base_schemas) - covered)
    assert not missing, (
        "base_* schemas with no events/detail table on timeline.events and no recorded intermediate or exemption: "
        + ", ".join(missing)
    )


# ---------------------------------------------------------------------------
# C5, the INPUT half: an intelligent transformation reads the intermediate
# layer, never a raw source table.
# ---------------------------------------------------------------------------

SRC_ROOT = REPO_ROOT / "src" / "personal_data_warehouse"

# Every module that runs an "intelligent" pass -- transcription, agent
# enrichment, document extraction -- over warehouse rows. These are the passes
# C5's input rule is about: they must scan a conformed relation so that every
# source in the domain gets the capability, not just the one whose raw table
# somebody happened to name.
#
# Derived builders, identity passes and Dagster wrappers are deliberately in
# scope too. They may legitimately read raw rows, but that exception must be
# named below; excluding their filenames from discovery is how a raw Slack-file
# scan lived outside the contract while every registry stayed green.
ENRICHMENT_RUNNER_MODULES: tuple[str, ...] = (
    "alice_voice_recordings_transcript_import.py",
    "apple_voice_memos_enrichment.py",
    "apple_voice_memos_transcription.py",
    "attachment_text_extraction.py",
    "audio_attachment_enrichment.py",
    "capital_one_alert_review.py",
    "file_attachment_enrichment.py",
    "finance_ledger.py",
    "manual_finance_extraction.py",
    "photo_identity.py",
    "photo_context.py",
    "receipt_enrichment.py",
    "screen_timelapse_enrichment.py",
    "securities_ledger.py",
    "slack_file_fingerprints.py",
    "voice_memo_continuity.py",
    "defs/apple_notes_attachment_enrichment.py",
    "defs/apple_voice_memos_enrichment.py",
    "defs/apple_voice_memos_transcription.py",
    "defs/attachment_enrichments.py",
    "defs/capital_one_alert_review.py",
    "defs/claude_duet_file_enrichment.py",
    "defs/finance_ledger.py",
    "defs/manual_finance_extraction.py",
    "defs/photo_enrichment.py",
    "defs/photo_identity.py",
    "defs/scan_enrichment.py",
    "defs/receipt_enrichment.py",
    "defs/screen_timelapse_enrichment.py",
    "defs/slack_file_fingerprints.py",
    "defs/voice_memo_continuity.py",
)

# Raw relations an enrichment runner may still name, each with the reason.
# An entry here is a claim someone made on purpose, not a default: the whole
# point is that adding one requires writing down why.
ALLOWED_RAW_ENRICHMENT_READS: dict[str, dict[str, str]] = {
    "alice_voice_recordings_transcript_import.py": {
        # Only Alice mails a transcript document for a recording, so there is
        # no second source to conform; the pass writes the voice domain's
        # transcription run and everything downstream reads the voice mart.
        "alice_voice_recordings": "single-source step: Alice recordings whose audio is gone",
        "alice_voice_recording_artifacts": "single-source step: the transcript document Alice mailed",
    },
    "apple_voice_memos_enrichment.py": {
        # Context lookups, not the candidate scan: the agent is given identity
        # hints so it can put a name to a voice. They are single-source
        # questions ("has Zach emailed this person") rather than a pass over a
        # domain, so no conforming relation is being bypassed.
        "calendar_events": "identity hints: which meeting was this recorded in",
        "gmail_messages": "identity hints: has this attendee corresponded with Zach",
        "google_drive_files": "identity hints: documents naming an attendee",
        "slack_users": "identity hints: an attendee's Slack display names",
    },
    "manual_finance_extraction.py": {
        # base_manual_finance.documents is the ONLY source of finance
        # documents; there is no second source for a mart to conform. If one
        # is ever added, this entry is what has to be revisited.
        "manual_finance_documents": "single-source domain: no second document source exists",
    },
    "finance_ledger.py": {
        # This pass CREATES derived_finance from the provider ledgers. Reading
        # the raw sources is the identity/normalization step itself, not an
        # enrichment candidate scan bypassing an existing mart.
        "manual_finance_documents": "derived-ledger builder: authoritative manual source rows",
        "gmail_messages": "derived-ledger builder: normalize bank alert evidence into provisional flows",
        "plaid_accounts": "derived-ledger builder: normalize provider accounts",
        "plaid_investment_securities": "derived-ledger builder: normalize security identities",
        "plaid_investment_transactions": "derived-ledger builder: normalize investment activity",
        "plaid_items": "derived-ledger builder: retain institution provenance",
        "plaid_transactions": "derived-ledger builder: normalize transaction facts",
        "simplefin_accounts": "derived-ledger builder: normalize the second provider's accounts onto Plaid's",
        "simplefin_transactions": "derived-ledger builder: dedup the second provider's flows against Plaid's",
        "simplefin_holdings": "derived-ledger builder: a position snapshot marks an account a brokerage",
    },
    "photo_context.py": {
        # Context for the photo caption agent ("what was on the calendar when
        # this was taken"), not a scan over photos. The photo pass itself
        # already reads marts_photos.canonical_renditions.
        "calendar_events": "context hints: what was scheduled when the photo was taken",
    },
    "screen_timelapse_enrichment.py": {
        # Every device's frames and trees land in these two tables (the
        # device is a column), so there is no second screen source for an
        # intermediate layer to conform. If one is ever added, revisit this.
        "screen_timelapse_screenshots": "single-source domain: every device's frames share one table",
        "screen_timelapse_accessibility_trees": "single-source domain: the tree of each frame's moment",
    },
    "receipt_enrichment.py": {
        # Not a candidate scan: the agent cites a Gmail message id as evidence
        # and the runner checks the row exists. A message id is inherently
        # single-source; attachment evidence goes through marts_files.attachments.
        "gmail_messages": "evidence check: the Gmail message id the agent cited exists",
    },
}

# The same claim for the attachment-source descriptors, which name their input
# relation as data rather than in SQL. Empty on purpose since
# marts_files.attachments: every descriptor reads the mart and names its
# source in the predicate. Adding an entry here is re-opening the C5 hole.
ALLOWED_RAW_ATTACHMENT_SOURCES: dict[str, str] = {}


def _base_relations_named_in(text: str) -> set[str]:
    from personal_data_warehouse.warehouse_catalog import CATALOG

    named = set()
    for marker in re.findall(r"@([A-Za-z_][A-Za-z0-9_]*)", text):
        try:
            obj = CATALOG.object(marker)
        except KeyError:
            continue
        if obj.layer == "base":
            named.add(marker)
    return named


def test_every_enrichment_runner_is_in_the_layering_registry() -> None:
    """A new enrichment pass cannot skip the input rule by being new.

    Discovery is by filename, so adding ``foo_enrichment.py`` and forgetting
    the registry fails here rather than shipping a pass that quietly serves one
    source. The eval harness is excluded: it grades an enrichment, it does not
    run one.
    """
    discovered = {
        str(path.relative_to(SRC_ROOT))
        for path in (*SRC_ROOT.glob("*.py"), *(SRC_ROOT / "defs").glob("*.py"))
        if (
            path.name.endswith(
                (
                    "_enrichment.py",
                    "_transcription.py",
                    "_extraction.py",
                    "_ledger.py",
                    "_fingerprints.py",
                )
            )
            or path.name == "photo_identity.py"
        )
        and not path.name.endswith("_eval.py")
    }
    missing = discovered - set(ENRICHMENT_RUNNER_MODULES)
    assert missing == set(), f"enrichment runners not covered by the C5 input contract: {sorted(missing)}"


def test_no_enrichment_runner_reads_a_raw_source_table_unaccounted_for() -> None:
    """C5's input rule, enforced.

    This is the test that would have caught the failure that produced the rule.
    ``apple_voice_memos_enrichment`` and the transcription runner both named
    ``base_apple_voice_memos.files`` directly, so ``base_alice_voice_recordings``
    -- a second voice source that passed every ENFORCED step of the add-a-source
    checklist -- carried 53 recordings, 0 transcripts and 0 summaries. Nothing
    failed, because no registry asks what a transformation READS.
    """
    offenders: dict[str, set[str]] = {}
    for module in ENRICHMENT_RUNNER_MODULES:
        path = SRC_ROOT / module
        assert path.exists(), f"{module} is registered but does not exist"
        unexplained = _base_relations_named_in(path.read_text()) - set(
            ALLOWED_RAW_ENRICHMENT_READS.get(module, {})
        )
        if unexplained:
            offenders[module] = unexplained
    assert offenders == {}, (
        "an enrichment pass reads a raw source table with no recorded reason; "
        "read the domain's marts_* relation instead, or record why it cannot: "
        f"{ {k: sorted(v) for k, v in offenders.items()} }"
    )


def test_the_allowlist_names_only_relations_still_being_read() -> None:
    """A stale exemption is how debt becomes permanent.

    When a runner is repointed at a mart its entry must go, so the allowlist
    keeps describing the present rather than accumulating apologies.
    """
    for module, allowed in ALLOWED_RAW_ENRICHMENT_READS.items():
        named = _base_relations_named_in((SRC_ROOT / module).read_text())
        stale = set(allowed) - named
        assert stale == set(), f"{module} no longer reads {sorted(stale)}; drop the exemption"


def test_attachment_enrichment_sources_declare_their_input_layer() -> None:
    """The descriptor form of the same rule.

    ``FileEnrichmentSource`` and friends name their input relation as data, not
    in SQL, so the marker scan above cannot see them. Photos already read the
    mart (``marts_photos.canonical_renditions``), which is the shape the
    attachment sources are headed for.
    """
    from personal_data_warehouse.warehouse_catalog import CATALOG
    from personal_data_warehouse import (
        attachment_text_extraction,
        audio_attachment_enrichment,
        file_attachment_enrichment,
    )

    seen: dict[str, str] = {}
    for module in (file_attachment_enrichment, audio_attachment_enrichment, attachment_text_extraction):
        for name in dir(module):
            candidate = getattr(module, name)
            if isinstance(candidate, type) or not hasattr(candidate, "table"):
                continue
            table = getattr(candidate, "table", "")
            if not isinstance(table, str) or not table:
                continue
            seen[f"{module.__name__}.{name}"] = table

    assert seen, "no attachment enrichment sources found; the introspection broke"
    offenders = {
        where: table
        for where, table in seen.items()
        if CATALOG.object(table).layer == "base" and table not in ALLOWED_RAW_ATTACHMENT_SOURCES
    }
    assert offenders == {}, (
        "an attachment enrichment source scans a raw table with no recorded reason: "
        f"{offenders}"
    )


CONTENT_ADDRESSED_AUDIO_TRANSCRIPTION_MODULES: tuple[str, ...] = (
    "apple_voice_memos_transcription.py",
    "audio_attachment_enrichment.py",
)

CONTENT_ADDRESSED_ATTACHMENT_MODULES: tuple[str, ...] = (
    "attachment_text_extraction.py",
    "audio_attachment_enrichment.py",
    "file_attachment_enrichment.py",
)

ENRICHMENT_DEDUP_EXEMPT_OR_UPSTREAM_MODULES: dict[str, str] = {
    "alice_voice_recordings_transcript_import.py": (
        "free and deterministic: copies a stored transcript document's text, keyed by the "
        "document's content_sha256, and calls no paid provider"
    ),
    "apple_voice_memos_enrichment.py": (
        "runs over marts_voice_memos.recordings after ContentAddressedTranscriber has already "
        "deduplicated identical audio bytes by content_sha256"
    ),
    "voice_memo_continuity.py": (
        "joins adjacent already-transcribed recordings on marts_voice_memos.recordings into a session"
    ),
    "photo_identity.py": (
        "canonicalizes photo assets across sources by content_sha256 and perceptual dhash64"
    ),
    "photo_context.py": (
        "supplies calendar context hints to the content-addressed photo enrichment pass"
    ),
    "slack_file_fingerprints.py": (
        "computes content_sha256 and dhash64 fingerprints so Slack files join content-addressed enrichment"
    ),
    "finance_ledger.py": (
        "deterministic SQL/Python builder normalizing provider rows into derived_finance"
    ),
    "securities_ledger.py": (
        "deterministic SQL/Python position and lot builder over derived_finance"
    ),
    "receipt_enrichment.py": (
        "runs over reconciled derived_finance.transactions ledger rows"
    ),
    "capital_one_alert_review.py": (
        "runs over unresolved alert links in derived_finance.transaction_links, one review per alert email"
    ),
    "manual_finance_extraction.py": (
        "runs over base_manual_finance.documents, which deduplicates uploaded files by sha256 on ingest"
    ),
    "screen_timelapse_enrichment.py": (
        "runs over 5-minute (window_start, window_end) activity slices rather than file copies"
    ),
}


def test_enrichment_passes_enforce_content_addressed_deduplication() -> None:
    """Paid or quota-bound enrichment is keyed by the bytes (content_sha256), not the source."""
    from personal_data_warehouse import (
        attachment_text_extraction,
        audio_attachment_enrichment,
        file_attachment_enrichment,
    )

    runner_modules = {m for m in ENRICHMENT_RUNNER_MODULES if not m.startswith("defs/")}
    covered = (
        set(CONTENT_ADDRESSED_AUDIO_TRANSCRIPTION_MODULES)
        | set(CONTENT_ADDRESSED_ATTACHMENT_MODULES)
        | set(ENRICHMENT_DEDUP_EXEMPT_OR_UPSTREAM_MODULES)
    )
    assert runner_modules == covered, (
        f"unclassified enrichment modules: {sorted(runner_modules ^ covered)}"
    )

    for module_name in CONTENT_ADDRESSED_AUDIO_TRANSCRIPTION_MODULES:
        text = (SRC_ROOT / module_name).read_text(encoding="utf-8")
        assert "ContentAddressedTranscriber" in text, (
            f"{module_name} must route paid audio transcription through ContentAddressedTranscriber"
        )

    allowed_transcribe_callers = {
        "audio_transcripts.py",
        *CONTENT_ADDRESSED_AUDIO_TRANSCRIPTION_MODULES,
    }
    for path in sorted(SRC_ROOT.glob("*.py")):
        if path.name in allowed_transcribe_callers:
            continue
        text = path.read_text(encoding="utf-8")
        assert "AssemblyAIClient(" not in text and "assemblyai_client_from_settings(" not in text, (
            f"{path.name} instantiates AssemblyAI directly; route through ContentAddressedTranscriber"
        )

    for module in (file_attachment_enrichment, audio_attachment_enrichment, attachment_text_extraction):
        seen_descriptors = 0
        for name in dir(module):
            candidate = getattr(module, name)
            if isinstance(candidate, type) or not hasattr(candidate, "table"):
                continue
            if not isinstance(getattr(candidate, "table", None), str):
                continue
            seen_descriptors += 1
            assert getattr(candidate, "sha_column", None) == "content_sha256", (
                f"{module.__name__}.{name} must key deduplication by content_sha256"
            )
        assert seen_descriptors > 0, module.__name__


def test_sql_sentence_detector_uses_the_same_function_words_as_the_app() -> None:
    """search_hybrid_fuse decides the BM25 head bonus with the app's sentence
    test; the two word lists must not drift or the SQL wrapper and the tool
    would fuse the same query differently."""

    import re

    from personal_data_warehouse import search_functions

    go = (REPO_ROOT / "app" / "internal" / "query" / "search.go").read_text(encoding="utf-8")
    block = go.split("var searchSentenceWords = map[string]bool{", 1)[1].split("}", 1)[0]
    go_words = set(re.findall(r'"([a-z]+)": true', block))
    assert go_words == set(search_functions.SEARCH_SENTENCE_WORDS)


def test_only_the_dagster_image_owns_index_definitions() -> None:
    """The deployment rebuilds drifted indexes; a Mac uploader never does.

    A Mac checkout one deploy behind production rebuilt the low-volume BM25
    indexes to its older adapter list on every five-minute uploader run, and
    Dagster rebuilt them back: ~16 exclusive-lock rebuilds an hour, each, for
    two days. Ownership is an explicit environment flag baked into the Dagster
    image, so no client-side process can ever claim it by accident.
    """
    dockerfile = (REPO_ROOT / "Dockerfile").read_text(encoding="utf-8")
    assert "PDW_INDEX_DEFINITION_OWNER=1" in dockerfile
    for launchd in (REPO_ROOT / "ops" / "launchd").glob("*.plist"):
        assert "PDW_INDEX_DEFINITION_OWNER" not in launchd.read_text(encoding="utf-8"), launchd


#: C12. AGENTS.md (CLAUDE.md) is loaded into every agent session in this
#: repository. At 328 KB on 2026-09-30 it was ~80k tokens of incident history
#: before the first question, with the contracts in its first 15 KB.
from scripts.contract_audit import AGENTS_MD_MAX_BYTES  # noqa: E402 - the audit's cap is the test's cap


def test_agents_md_fits_one_sitting() -> None:
    size = len(AGENTS_MD.read_bytes())
    assert size <= AGENTS_MD_MAX_BYTES, (
        f"AGENTS.md is {size} bytes (cap {AGENTS_MD_MAX_BYTES}); move per-source or incident "
        "detail into docs/agents/ and link it from 'Where the detail lives'"
    )


def test_every_agent_doc_is_indexed_from_agents_md() -> None:
    text = AGENTS_MD.read_text()
    index = text.split("## Where the detail lives", 1)[1].split("\n## ", 1)[0]
    for path in sorted(AGENT_DOCS.glob("*.md")):
        assert f"docs/agents/{path.name}" in index, f"{path.name} is not linked from AGENTS.md"


#: Split areas under docs/agents/ keep a short index file at docs/agents/<area>.md
#: so parallel changes touch focused topic files instead of clashing on one huge doc.
SPLIT_AGENT_DOC_INDEX_MAX_BYTES = 8 * 1024
EXPECTED_SPLIT_AGENT_DOC_AREAS = (
    "agent-sessions",
    "mutations-and-app",
    "pipeline-health",
    "search",
)


def test_split_agent_doc_indexes_stay_concise_and_link_all_topic_files() -> None:
    """Every split docs/agents/<area>/ keeps a short index linking every topic file."""
    subdirs = sorted(p for p in AGENT_DOCS.iterdir() if p.is_dir())
    names = {p.name for p in subdirs}
    missing_areas = sorted(set(EXPECTED_SPLIT_AGENT_DOC_AREAS) - names)
    assert not missing_areas, f"expected split agent doc directories: {missing_areas}"
    for subdir in subdirs:
        index_path = AGENT_DOCS / f"{subdir.name}.md"
        assert index_path.is_file(), f"missing index file {index_path.relative_to(REPO_ROOT)}"
        size = len(index_path.read_bytes())
        assert size <= SPLIT_AGENT_DOC_INDEX_MAX_BYTES, (
            f"{index_path.relative_to(REPO_ROOT)} is {size} bytes (cap {SPLIT_AGENT_DOC_INDEX_MAX_BYTES}); "
            f"keep detail in focused topic files under docs/agents/{subdir.name}/ instead of refilling the index"
        )
        index_text = index_path.read_text(encoding="utf-8")
        topic_files = sorted(subdir.glob("*.md"))
        assert topic_files, f"docs/agents/{subdir.name}/ has no topic files"
        for topic in topic_files:
            rel = f"{subdir.name}/{topic.name}"
            assert rel in index_text, f"{rel} is not linked from {index_path.relative_to(REPO_ROOT)}"


def test_agents_md_and_landing_rules_state_the_anti_magnet_rule() -> None:
    """Runs must not append per-PR prose to AGENTS.md or shared index docs."""
    agents_section = AGENTS_MD.read_text(encoding="utf-8").split("## Where the detail lives", 1)[1].split("\n## ", 1)[0]
    assert "per-PR" in agents_section and "focused topic file" in agents_section
    landing_rules = (AGENT_DOCS / "landing-rules.md").read_text(encoding="utf-8")
    assert "per-PR" in landing_rules and "focused topic file" in landing_rules


# ---------------------------------------------------------------------------
# postgres.py stays split
# ---------------------------------------------------------------------------

#: Lines in postgres.py when the finance views left it, with no margin. Lower it
#: when code moves out. Never raise it to make room for a new view or source.
POSTGRES_PY_MAX_LINES = 23_848


def test_postgres_py_does_not_grow_back() -> None:
    """Areas are being split out of postgres.py; new code must not refill it."""
    lines = len((SRC_ROOT / "postgres.py").read_text(encoding="utf-8").splitlines())
    assert lines <= POSTGRES_PY_MAX_LINES, (
        f"postgres.py is {lines:,} lines, over its limit of {POSTGRES_PY_MAX_LINES:,}. Put new code in the module "
        "of its area: a finance view in finance_views.py, a pipeline health view in pipeline_health_views.py, "
        "search SQL in search_functions.py. For another area, start a module with a class that PostgresWarehouse "
        "inherits, as finance_views.py does, and list it in tests/warehouse_source.py. If the code must be in "
        "postgres.py (a table spec, an ensure method), move at least as many lines out in the same change."
    )


def test_every_drive_inbox_is_a_row_of_one_table() -> None:
    """Eighteen modules once repeated the same asset, job and sensor.

    Agent sessions keep their own: their landing worker ingests the same inbox
    between sensor ticks, and the sensor has to leave it the fresh batches. Alice
    recordings come from an archive that PDW does not own and never promotes.
    """
    from personal_data_warehouse.definitions import defs
    from personal_data_warehouse.defs.drive_inboxes import DRIVE_INBOXES

    repository = defs().get_repository_def()
    sources = {*DRIVE_INBOXES, "agent_sessions"}
    suffix = "_drive_inbox_sensor"
    assert {s.name.removesuffix(suffix) for s in repository.sensor_defs if s.name.endswith(suffix)} == sources
    readers = {
        path.name
        for path in (SRC_ROOT / "defs").glob("*.py")
        if re.search(r"DriveIngestRunner|ExportBatchRunner|MergedExportRunner|has_(?:metadata|batches|inbox)", path.read_text())
    }
    assert readers == {"drive_inboxes.py", "agent_sessions_drive_ingest.py", "alice_voice_recordings.py"}, (
        "add a row to DRIVE_INBOXES in defs/drive_inboxes.py instead of a module for one source's inbox"
    )


#: Dagster modules that build the shared attachment runner. Each of the last four
#: does something the table cannot state as a value: a second pass, a photo's
#: context, or a provider's own file store.
ATTACHMENT_RUNNER_MODULES = {
    "attachment_enrichments.py",
    "apple_notes_attachment_enrichment.py",
    "claude_duet_file_enrichment.py",
    "photo_enrichment.py",
    "scan_enrichment.py",
}


def test_attachment_enrichment_jobs_are_rows_of_one_table() -> None:
    """Gmail, WhatsApp and Messages each had a module, for files and for audio."""
    building = {
        str(path.relative_to(SRC_ROOT / "defs"))
        for path in (SRC_ROOT / "defs").glob("*.py")
        if re.search(r"(?:File|Audio)AttachmentEnrichmentRunner|AudioAttachmentTranscriptionRunner", path.read_text())
    }
    assert building == ATTACHMENT_RUNNER_MODULES, (
        "add a row to ATTACHMENT_JOBS in defs/attachment_enrichments.py instead of a module for one source"
    )
    subclasses = {
        path.name
        for path in SRC_ROOT.rglob("*.py")
        if re.search(r"^class \w+\((?:\w+, )*AttachmentEnrichmentRunner\)", path.read_text(), re.M)
    }
    assert subclasses == {"file_attachment_enrichment.py", "audio_attachment_enrichment.py"}


def test_every_published_session_is_a_row_of_one_table() -> None:
    """Four Go packages once held the same signed endpoint and the same store.

    Claude's two credentials are not here: the app's own pollers spend them, so
    they have endpoints that check more than a signature.
    """
    sites = "app/internal/sessionpublish/sites.go"
    serving, creating = set(), set()
    for path in (REPO_ROOT / "app").rglob("*.go"):
        name = str(path.relative_to(REPO_ROOT))
        if path.name.endswith("_test.go") or name.startswith("app/internal/ingestclient/"):
            continue
        source = path.read_text(encoding="utf-8")
        if re.search(r'"/ingest/[\w/-]+/session"', source):
            serving.add(name)
        if re.search(r"(?i)CREATE TABLE IF NOT EXISTS\s+\S*_sessions\b", source) or re.search(r"session_token\s+text", source):
            creating.add(name)
    message = f"add a Site to {sites} instead of an endpoint and a table for one site"
    assert serving == {sites}, message
    assert creating == {sites}, message


def _called_names(node: ast.AST) -> set[str]:
    return {
        getattr(call.func, "id", getattr(call.func, "attr", ""))
        for call in ast.walk(node)
        if isinstance(call, ast.Call)
    }


def test_a_schedule_is_guarded_and_a_plain_guard_is_one_line() -> None:
    """Thirty-six schedules once repeated the decorator and the same guard.

    A schedule written out by hand must do something more than that guard, and
    must still have one: test_every_schedule_skips_while_its_own_job_runs runs them.
    """
    problems = []
    for path in sorted((SRC_ROOT / "defs").glob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        if "ScheduleDefinition" in _called_names(tree):
            problems.append(f"{path.name}: ScheduleDefinition has no guard")
        for function in (node for node in ast.walk(tree) if isinstance(node, ast.FunctionDef)):
            if not any("schedule" in _called_names(decorator) for decorator in function.decorator_list):
                continue
            if not _called_names(function) & {"skip_if_job_active", "skip_if_job_in_progress"}:
                problems.append(f"{path.name}: {function.name} has no guard")
            only = function.body[0] if len(function.body) == 1 else None
            if isinstance(only, ast.Return) and getattr(getattr(only.value, "func", None), "id", "") == "skip_if_job_active":
                problems.append(f"{path.name}: {function.name} repeats schedule_unless_active")
    assert problems == [], f"declare it with schedule_guards.schedule_unless_active: {problems}"


#: Tests that build the warehouse's tables themselves, in seconds rather than
#: milliseconds. Everywhere else the harness refuses it at run time
#: (tests/local_test_runtime.py); this is the list of those it lets through.
#: test_marts_layering.py also builds the production layout, which no template has.
TESTS_THAT_BUILD_THE_SCHEMA = {
    "test_screen_timelapse_purge.py": 1,
    "test_warehouse_templates.py": 1,
}


def test_no_other_test_builds_the_schema_instead_of_cloning_it() -> None:
    marked, unwrapped = {}, set()
    for path in sorted((REPO_ROOT / "tests").glob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        attributes = [node.attr for node in ast.walk(tree) if isinstance(node, ast.Attribute)]
        if path.name in {"conftest.py", "local_test_runtime.py", "test_local_test_runtime.py"}:
            continue
        if count := attributes.count("builds_schema"):
            marked[path.name] = count
        if "__wrapped__" in attributes and "provision" in path.read_text(encoding="utf-8"):
            unwrapped.add(path.name)
    assert marked == TESTS_THAT_BUILD_THE_SCHEMA, "take the `warehouse` fixture, which clones the template"
    assert unwrapped == {"test_warehouse_templates.py", "test_marts_layering.py"}, "call the template helper, not the function under it"


def test_repo_credentials_works_offline_in_partial_clone_and_catches_outgoing_leaks(tmp_path: Path) -> None:
    """V2 gate/train containers run offline in --filter=blob:none partial clones.

    git log --since=7.days -p fails with a promisor-remote error on historical
    blobs not checked out locally. Scanning outgoing commits (origin/main..HEAD)
    plus tracked files must work offline and still catch leaks in outgoing history.
    """
    import subprocess
    from scripts import contract_audit

    origin = tmp_path / "origin.git"
    seed = tmp_path / "seed"
    clone = tmp_path / "clone"
    git_env = {
        "GIT_AUTHOR_NAME": "Test",
        "GIT_AUTHOR_EMAIL": "test@example.com",
        "GIT_COMMITTER_NAME": "Test",
        "GIT_COMMITTER_EMAIL": "test@example.com",
        "PATH": "/usr/local/bin:/usr/bin:/bin",
    }

    def run_git(cwd: Path, *args: str) -> None:
        subprocess.run(["git", "-C", str(cwd), *args], check=True, env=git_env, capture_output=True)

    subprocess.run(["git", "init", "--bare", "-b", "main", str(origin)], check=True, env=git_env, capture_output=True)
    subprocess.run(["git", "-C", str(origin), "config", "uploadpack.allowFilter", "true"], check=True, env=git_env)
    subprocess.run(["git", "clone", str(origin), str(seed)], check=True, env=git_env, capture_output=True)
    (seed / "old.txt").write_text("v1\n", encoding="utf-8")
    run_git(seed, "add", "old.txt")
    run_git(seed, "commit", "-m", "initial commit")
    # Overwrite old.txt so the v1 blob is historical and absent from a blob:none clone.
    (seed / "old.txt").write_text("v2\n", encoding="utf-8")
    run_git(seed, "add", "old.txt")
    run_git(seed, "commit", "-m", "second commit")
    run_git(seed, "push", "-u", "origin", "main")

    subprocess.run(
        ["git", "clone", "--filter=blob:none", f"file://{origin}", str(clone)],
        check=True,
        env=git_env,
        capture_output=True,
    )
    # Break the promisor remote to simulate an offline V2 container.
    run_git(clone, "remote", "set-url", "origin", f"file://{tmp_path / 'missing-remote.git'}")

    # Clean outgoing commit succeeds offline for both outgoing_only=True and default fallback.
    (clone / "clean.txt").write_text("hello\n", encoding="utf-8")
    run_git(clone, "add", "clean.txt")
    run_git(clone, "commit", "-m", "clean change")

    scan_out = contract_audit.repo_credentials(clone, outgoing_only=True)
    assert scan_out is not None
    assert scan_out.leaks == ()
    assert scan_out.commits == 1

    scan_fallback = contract_audit.repo_credentials(clone)
    assert scan_fallback is not None
    assert scan_fallback.leaks == ()

    # A secret added in an outgoing commit and removed in a later outgoing commit is still caught.
    (clone / "app.py").write_text("token = 'ghp_" + "Ab12Cd34Ef56" * 3 + "'\n", encoding="utf-8")
    run_git(clone, "add", "app.py")
    run_git(clone, "commit", "-m", "accidentally add token")
    (clone / "app.py").write_text("token = ''\n", encoding="utf-8")
    run_git(clone, "add", "app.py")
    run_git(clone, "commit", "-m", "remove token")

    contract_audit._REPO_SCANS.clear()
    scan_leak = contract_audit.repo_credentials(clone, outgoing_only=True)
    assert scan_leak is not None
    assert any("app.py" in leak for leak in scan_leak.leaks), scan_leak

