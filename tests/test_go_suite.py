"""`uv run pytest` runs the Go suite too.

src/personal_data_warehouse/warehouse_catalog.json generates into app/, so a
catalog edit looks purely Python and is checked by Go tests it never ran:
TestOverviewGuidanceStaysWithinBudget reached main red behind a green
`uv run pytest` on 869103b and again on 5fef623's parent.
"""

from __future__ import annotations

import os
from pathlib import Path
import shutil
import subprocess
import sys

import pytest

from tests.conftest import PRINTED_LINE
from tests.local_test_runtime import container_cpu_limit

APP = Path(__file__).resolve().parents[1] / "app"

GO_MODULE = "github.com/zachlatta/personal-data-warehouse/app"

# `go test ./...` in shares, so CI can give each its own machine. The seconds
# only balance them: a package not named here still lands in exactly one.
# Each is the median of three warm GitHub runs (2026-12-25), which print them.
GO_SUITE_SHARES = 2
GO_PACKAGE_SECONDS = {
    "./internal/server": 47.6,
    "./cmd/pdw-cli": 22.7,
    "./internal/uploaders/agentsessions": 16.1,
    "./internal/redaction": 15.7,
    "./internal/screenguard": 12.5,
    "./internal/browsertest": 10.3,
    "./internal/uploaders/screentimelapse": 9.5,
    "./internal/uploaders/manualfinance": 6.1,
    "./internal/mcpproxy": 5.6,
    "./internal/mutations": 4.5,
    "./internal/scripts": 4.2,
    "./internal/uploaders/x": 3.8,
    "./internal/query": 2.3,
    "./internal/webapp": 2.2,
    "./internal/uploaders/openwhoop": 2.1,
    "./internal/selfupdate": 2.1,
    "./internal/uploaders/browserhistory": 1.8,
    "./internal/uploaders/photos": 1.7,
}

# A failure has to say why in the CI log without burying it: each reason, the
# list of failed tests and the whole report are all capped, in characters.
MAX_REASON_CHARS = 4_000
MAX_NAMES_CHARS = 4_000
MAX_REPORT_CHARS = 24_000

_FAILURE_NAMES = ("--- FAIL", "FAIL", "panic:", "fatal error:")
_CRASHES = ("panic:", "fatal error:")


def _clip(text: str, limit: int) -> str:
    """At most ``limit`` characters of ``text``: its start and its end."""
    if len(text) <= limit:
        return text
    marker = f"\n... {len(text)} characters in all, middle omitted ...\n"
    keep = limit - len(marker)
    head = keep // 2
    return text[:head] + marker + text[len(text) - (keep - head) :]


def _package_reasons(lines: list[str]) -> list[str]:
    """Why one failed package failed, from its part of `go test` output.

    A test's own output is the indented lines under its "--- FAIL"; a crash runs
    to the end of the package. With neither (log.Fatal in TestMain, a build
    error), it is whatever the package printed.
    """
    reasons: list[list[str]] = []
    in_test = False
    for index, line in enumerate(lines):
        if line.startswith(_CRASHES):
            reasons.append(lines[index:])
            break
        if line.startswith("--- FAIL"):
            reasons.append([line])
            in_test = True
        elif in_test and (not line or line[0].isspace()):
            reasons[-1].append(line)
        else:
            in_test = False
    return ["\n".join(reason).rstrip() for reason in reasons or [lines]]


def go_failure_report(stdout: str, stderr: str) -> str:
    """What failed in a `go test` run, then each failure's own output."""
    names = [line for line in stdout.splitlines() if line.startswith(_FAILURE_NAMES)]
    reasons: list[str] = []
    package: list[str] = []
    for line in stdout.splitlines():
        if line.startswith(("ok  \t", "?   \t")):
            package = []
        elif line.startswith("FAIL\t"):
            reasons += _package_reasons([*package, line])
            package = []
        elif line != "FAIL":
            package.append(line)
    if not reasons:
        reasons.append(stdout)
    # Build and vet errors go to stderr.
    reasons.append(stderr)
    parts = [_clip("\n".join(names), MAX_NAMES_CHARS)]
    parts += [_clip(reason, MAX_REASON_CHARS) for reason in reasons]
    return _clip("\n\n".join(part for part in parts if part.strip()), MAX_REPORT_CHARS)


def _go() -> str:
    go = shutil.which("go")
    assert go, "Go is not on PATH; install the version app/go.mod names, since uv run pytest also runs go test ./..."
    return go


def _go_test_parallelism() -> int:
    """Per-share `go test -p` parallelism: 4 on CI, scaled with CPUs locally.

    os.cpu_count() is the host's, so a container's own limit caps it: packages
    that share one CPU slow each other past their tests' time limits.
    """
    if os.environ.get("CI"):
        return 4
    cpus = os.cpu_count() or 4
    parallelism = max(2, min(8, cpus // 4))
    limit = container_cpu_limit()
    return parallelism if limit is None else min(parallelism, max(1, int(limit)))


def packages_of_share(packages: list[str], share: int) -> list[str]:
    """The packages one share of the Go suite tests: heaviest first onto the
    lightest share, so each package is in exactly one."""
    loads = [0.0] * GO_SUITE_SHARES
    mine: list[str] = []
    for package in sorted(packages, key=lambda name: (-GO_PACKAGE_SECONDS.get(name, 0.3), name)):
        lightest = loads.index(min(loads))
        loads[lightest] += GO_PACKAGE_SECONDS.get(package, 0.3)
        if lightest == share:
            mine.append(package)
    return mine


@pytest.mark.parametrize("share", range(GO_SUITE_SHARES), ids=lambda share: f"share-{share + 1}")
def test_the_go_suite_passes(share: int, record_property) -> None:
    env = {
        key: value
        for key, value in os.environ.items()
        if not (
            (key.startswith("PDW_") and "TEST" in key)
            or key == "POSTGRES_DATABASE_URL"
            or key.startswith("PYTEST_")
        )
    }
    # A missing browser fails the browser tests here instead of skipping them.
    env["PDW_REQUIRE_BROWSER"] = "1"
    listed = subprocess.run(
        [_go(), "list", "./..."], cwd=APP, env=env, capture_output=True, text=True, timeout=300, check=False
    )
    assert listed.returncode == 0 and listed.stdout, listed.stderr
    # CI restores a build cache; it must not also restore the last run's results.
    flags = ["-p", str(_go_test_parallelism())]
    if os.environ.get("CI"):
        flags.append("-count=1")
    packages = [f"./{name.removeprefix(GO_MODULE).lstrip('/')}" for name in listed.stdout.split()]
    result = subprocess.run(
        [_go(), "test", *flags, *packages_of_share(packages, share)],
        cwd=APP, env=env, capture_output=True, text=True, timeout=900, check=False,
    )
    # Each package's seconds, which GO_PACKAGE_SECONDS is set from.
    for line in result.stdout.splitlines():
        if line.startswith("ok  \t"):
            record_property(PRINTED_LINE, line)
    assert result.returncode == 0, go_failure_report(result.stdout, result.stderr)


def test_a_passing_share_prints_each_packages_time(tmp_path: Path) -> None:
    """The seconds GO_PACKAGE_SECONDS is set from. Pytest hides a passing test's
    output, so they go through the report, from an xdist worker too."""
    go = tmp_path / "go"
    go.write_text(
        "#!/bin/sh\n"
        f"case $1 in list) echo {GO_MODULE}/internal/one;;\n"
        "*) for last; do :; done; printf 'chatter\\nok  \\t%s\\t1.500s\\n?   \\tother\\t[no test files]\\n' $last;; esac\n"
    )
    go.chmod(0o755)
    env = {key: value for key, value in os.environ.items() if not key.startswith("PYTEST_")}
    env["PATH"] = f"{tmp_path}:{env['PATH']}"

    result = subprocess.run(
        [
            sys.executable, "-m", "pytest", "-q", "-n", "2", "--unit-only", "-p", "no:cacheprovider",
            __file__, "-k", "test_the_go_suite_passes",
        ],
        cwd=APP.parent, env=env, capture_output=True, text=True, timeout=120, check=False,
    )

    assert result.returncode == 0, result.stdout + result.stderr
    assert "ok  \t./internal/one\t1.500s" in result.stdout.splitlines()
    assert "chatter" not in result.stdout


def test_the_shares_of_the_go_suite_cover_every_package_once() -> None:
    packages = [*GO_PACKAGE_SECONDS, *(f"./internal/new{n}" for n in range(25))]
    shares = [packages_of_share(packages, share) for share in range(GO_SUITE_SHARES)]

    assert all(shares)
    assert sorted(package for share in shares for package in share) == sorted(packages)


def test_a_real_go_failure_reports_the_failing_tests_own_output(tmp_path: Path) -> None:
    (tmp_path / "go.mod").write_text("module example.test/sample\n\ngo 1.26\n")
    for package, body in {
        "assertion": 't.Run("sub", func(t *testing.T) { t.Fatalf("got %d\\nwant %d", 1, 2) })',
        "crash": 'panic("boom")',
        "passing": 't.Log("quiet")',
    }.items():
        (tmp_path / package).mkdir()
        (tmp_path / package / "sample_test.go").write_text(
            f'package {package}\n\nimport "testing"\n\nfunc TestSample(t *testing.T) {{\n\t{body}\n}}\n'
        )
    (tmp_path / "unbuildable").mkdir()
    (tmp_path / "unbuildable" / "sample_test.go").write_text(
        "package unbuildable\n\nfunc broken() { undefinedName() }\n"
    )

    result = subprocess.run(
        [_go(), "test", "./..."], cwd=tmp_path, capture_output=True, text=True, timeout=300, check=False
    )
    report = go_failure_report(result.stdout, result.stderr)

    assert result.returncode != 0
    assert "    --- FAIL: TestSample/sub" in report
    assert "sample_test.go:6: got 1\n            want 2" in report
    assert "panic: boom" in report
    assert "undefined: undefinedName" in report
    assert "example.test/sample/passing" not in report


def test_the_report_keeps_each_failing_tests_output_and_drops_the_rest() -> None:
    stdout = "\n".join(
        [
            "ok  \texample.test/one\t0.1s",
            "noise printed by a passing test",
            "--- FAIL: TestFirst (0.10s)",
            "    first_test.go:7: first reason",
            "        its second line",
            "more noise",
            "--- FAIL: TestSecond (0.20s)",
            "    second_test.go:9: second reason",
            "FAIL",
            "FAIL\texample.test/two\t0.3s",
            "?   \texample.test/three\t[no test files]",
            "main could not start: no fixture",
            "FAIL\texample.test/four\t0.1s",
            "FAIL",
        ]
    )

    names, *reasons = go_failure_report(stdout, "").split("\n\n")

    assert names.splitlines() == [
        "--- FAIL: TestFirst (0.10s)",
        "--- FAIL: TestSecond (0.20s)",
        "FAIL",
        "FAIL\texample.test/two\t0.3s",
        "FAIL\texample.test/four\t0.1s",
        "FAIL",
    ]
    assert reasons == [
        "--- FAIL: TestFirst (0.10s)\n    first_test.go:7: first reason\n        its second line",
        "--- FAIL: TestSecond (0.20s)\n    second_test.go:9: second reason",
        "main could not start: no fixture\nFAIL\texample.test/four\t0.1s",
    ]


def test_one_long_failure_is_clipped_without_hiding_the_next() -> None:
    long_output = "\n".join(f"        line {n}" for n in range(10_000))
    stdout = (
        f"--- FAIL: TestLong (0.10s)\n    long_test.go:1: starts here\n{long_output}\n        ends here\n"
        "--- FAIL: TestShort (0.10s)\n    short_test.go:1: short reason\nFAIL\nFAIL\texample.test/one\t0.2s\n"
    )

    report = go_failure_report(stdout, "")

    assert len(report) < 2 * MAX_REASON_CHARS
    for kept in ("starts here", "ends here", "middle omitted", "short_test.go:1: short reason"):
        assert kept in report


@pytest.mark.parametrize("stderr", ["", "e" * 1_000_000], ids=["no-stderr", "huge-stderr"])
def test_the_whole_report_is_bounded_however_much_fails(stderr: str) -> None:
    stdout = "".join(
        f"--- FAIL: Test{n} (0.10s)\n    a_test.go:{n}: {'x' * 5_000}\n" for n in range(1_000)
    )

    report = go_failure_report(stdout + "FAIL\nFAIL\texample.test/one\t0.2s\n", stderr)

    assert len(report) <= MAX_REPORT_CHARS
    assert report.startswith("--- FAIL: Test0 ")
    assert "a_test.go:0: x" in report
    assert len(go_failure_report("", stderr)) <= MAX_REPORT_CHARS

def _set_cpus(monkeypatch, *, host: int | None, limit: float | None) -> None:
    monkeypatch.setattr(os, "cpu_count", lambda: host)
    monkeypatch.setattr(sys.modules[__name__], "container_cpu_limit", lambda: limit)


def test_go_test_parallelism_scales_locally_and_pins_ci(monkeypatch) -> None:
    monkeypatch.setenv("CI", "true")
    for limit in (None, 1.0, 8.0):
        _set_cpus(monkeypatch, host=48, limit=limit)
        assert _go_test_parallelism() == 4

    monkeypatch.delenv("CI", raising=False)
    for cpus, want in [(2, 2), (4, 2), (8, 2), (16, 4), (32, 8), (48, 8), (None, 2)]:
        _set_cpus(monkeypatch, host=cpus, limit=None)
        assert _go_test_parallelism() == want


@pytest.mark.parametrize(
    ("host", "limit", "want"),
    [
        (48, 0.5, 1),
        (48, 1.0, 1),
        (48, 1.5, 1),
        (48, 2.0, 2),
        (48, 8.0, 8),
        (48, 24.0, 8),
        # A limit never raises what the host alone would get.
        (16, 8.0, 4),
        (4, 8.0, 2),
    ],
)
def test_go_test_parallelism_stays_within_the_containers_cpus(monkeypatch, host, limit, want) -> None:
    monkeypatch.delenv("CI", raising=False)
    _set_cpus(monkeypatch, host=host, limit=limit)
    assert _go_test_parallelism() == want

