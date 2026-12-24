"""Split the suite into parts that run on separate CI machines, and prove none was lost.

`uv run pytest --part=python-3 --part-report=DIR` runs one part. Every part
computes the same plan from the checkout alone: which files it owns and, for a
file too heavy for one machine, which of its tests. A file nobody has weighed
yet still lands in exactly one part, so a new test file needs no registration;
`tests/ci_part_weights.json` only balances the parts.

`python3 tests/ci_parts.py gate DIR` is the overall result. Each part reports
every test it collected, chose and finished; the gate fails unless every part
reported, every test file in the checkout was collected, and every collected
test finished in exactly one part. It is standard library only, so the gate job
needs no install.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
import json
import math
from pathlib import Path
import re
import sys

ROOT = Path(__file__).resolve().parents[1]
WEIGHTS_PATH = Path(__file__).with_name("ci_part_weights.json")

# How many machines each kind of test gets. A kind is what its machine must
# install, so the many tests that need neither Go nor the agent image do not
# wait for either. The workflow's matrix lists exactly these parts
# (tests/test_ci_parts.py).
PART_COUNTS = {"python": 12, "go": 2, "gosuite": 2, "image": 1}
# Machines that take ordinary tests too, once their own are placed. Not the Go
# suite's, which keeps every CPU busy by itself, nor the image's, which needs
# 25 s longer to set up and would finish last.
BORROWED_BY = {"python": ("go",)}

# The agent image, or a system package that is slow to install.
IMAGE_FILES = frozenset(
    {
        "tests/test_agent_runner_live.py",
        "tests/test_file_attachment_enrichment.py",
        "tests/test_manual_finance_extraction.py",
    }
)
GO_SUITE_FILE = "tests/test_go_suite.py"
_USES_GO = re.compile(r"go_test_runner|run_go_test|which\(['\"]go['\"]\)|\[['\"]go['\"],")

# Seconds an unweighed file or test is taken to need.
DEFAULT_FILE_SECONDS = 2.0
DEFAULT_TEST_SECONDS = 0.1
# A file heavier than this is shared between parts, test by test.
SPLIT_FILE_SECONDS = 20.0
# Tests at least this slow are weighed by name, in files heavy enough to split.
WEIGHED_TEST_SECONDS = 0.3
# Longer names are parametrized prose; leaving them out costs a little balance.
WEIGHED_NAME_CHARS = 160


def part_names() -> list[str]:
    return [
        kind if count == 1 else f"{kind}-{number}"
        for kind, count in PART_COUNTS.items()
        for number in range(1, count + 1)
    ]


def test_files(root: Path = ROOT) -> list[str]:
    """Every file pytest would collect, as repository paths."""
    tests = root / "tests"
    found = {*tests.rglob("test_*.py"), *tests.rglob("*_test.py")}
    return sorted(path.relative_to(root).as_posix() for path in found)


def file_kind(relpath: str, root: Path = ROOT) -> str:
    if relpath in IMAGE_FILES:
        return "image"
    if relpath == GO_SUITE_FILE:
        return "gosuite"
    return "go" if _USES_GO.search((root / relpath).read_text(encoding="utf-8")) else "python"


def load_weights(path: Path = WEIGHTS_PATH) -> dict[str, dict[str, float]]:
    return json.loads(path.read_text(encoding="utf-8"))


def _lightest(loads: Mapping[str, float], order: Sequence[str]) -> str:
    return min(order, key=lambda name: (loads[name], order.index(name)))


def split_tests(nodeids: Iterable[str], owners: Sequence[str], test_seconds: Mapping[str, float]) -> dict[str, str]:
    """Which owner runs each test of one file: every test gets exactly one.

    Longest first onto the least loaded owner, the earlier one in a tie.
    """
    loads = dict.fromkeys(owners, 0.0)
    chosen: dict[str, str] = {}
    weighed = [(test_seconds.get(nodeid, DEFAULT_TEST_SECONDS), nodeid) for nodeid in nodeids]
    for seconds, nodeid in sorted(weighed, key=lambda pair: (-pair[0], pair[1])):
        chosen[nodeid] = _lightest(loads, owners)
        loads[chosen[nodeid]] += seconds
    return chosen


def _shares(seconds: float, tests: Mapping[str, float], parts: int) -> list[float]:
    """The seconds of each share of one file, in the order split_tests fills them."""
    count = min(parts, max(1, math.ceil(seconds / SPLIT_FILE_SECONDS)))
    names = [str(number) for number in range(count)]
    loads = dict.fromkeys(names, 0.0)
    for nodeid, name in split_tests(tests, names, tests).items():
        loads[name] += tests[nodeid]
    # The tests too quick to be weighed by name even the shares out.
    rest = max(0.0, seconds - sum(loads.values()))
    while rest > 0:
        name = _lightest(loads, names)
        loads[name] += min(rest, DEFAULT_TEST_SECONDS)
        rest -= DEFAULT_TEST_SECONDS
    return list(loads.values())


def plan_files(
    kinds: Mapping[str, str], file_seconds: Mapping[str, float], test_seconds: Mapping[str, float] | None = None
) -> dict[str, list[str]]:
    """Which parts run each file: one, or several distinct ones for a heavy file.

    Longest first onto the least loaded part that can run it. Ties break by
    name, so every machine computes the same plan. Ordinary files come last and
    fill whatever time the machines with Go have left.
    """
    tests_of: dict[str, dict[str, float]] = {}
    for nodeid, seconds in (test_seconds or {}).items():
        tests_of.setdefault(nodeid.split("::", 1)[0], {})[nodeid] = seconds
    loads = dict.fromkeys(part_names(), 0.0)
    owners: dict[str, list[str]] = {}
    for kind in ("gosuite", "image", "go", "python"):
        able = [name for name in loads if name.split("-")[0] in {kind, *BORROWED_BY.get(kind, ())}]
        chunks: list[tuple[float, str, int]] = []
        for relpath in sorted(path for path, its_kind in kinds.items() if its_kind == kind):
            shares = _shares(file_seconds.get(relpath, DEFAULT_FILE_SECONDS), tests_of.get(relpath, {}), len(able))
            chunks += [(seconds, relpath, number) for number, seconds in enumerate(shares)]
            owners[relpath] = [""] * len(shares)
        for seconds, relpath, number in sorted(chunks, key=lambda chunk: (-chunk[0], chunk[1], chunk[2])):
            part = _lightest(loads, [name for name in able if name not in owners[relpath]])
            owners[relpath][number] = part
            loads[part] += seconds
    return owners


class PartPlan:
    """One part's view of the plan, for the pytest hooks in conftest.py."""

    def __init__(self, part: str, root: Path = ROOT, weights: Mapping[str, Mapping[str, float]] | None = None) -> None:
        if part not in part_names():
            raise ValueError(f"unknown part {part!r}; parts are {', '.join(part_names())}")
        self.part = part
        self._weights = load_weights() if weights is None else weights
        kinds = {relpath: file_kind(relpath, root) for relpath in test_files(root)}
        self._owners = plan_files(kinds, self._weights["files"], self._weights["tests"])

    def owns_file(self, relpath: str) -> bool:
        # A file the plan has never heard of is collected, so the gate sees it.
        return self.part in self._owners.get(relpath, [self.part])

    def chosen(self, nodeids: Iterable[str]) -> set[str]:
        by_file: dict[str, list[str]] = {}
        for nodeid in nodeids:
            by_file.setdefault(nodeid.split("::", 1)[0], []).append(nodeid)
        kept: set[str] = set()
        for relpath, tests in by_file.items():
            # A file named on the command line is collected whoever owns it.
            owners = self._owners.get(relpath, [self.part])
            split = split_tests(tests, owners, self._weights["tests"])
            kept.update(nodeid for nodeid, part in split.items() if part == self.part)
        return kept


def report_payload(
    part: str, collected: Iterable[str], chosen: Iterable[str], outcomes: Mapping[str, str], seconds: Mapping[str, float]
) -> dict[str, object]:
    return {
        "part": part,
        "collected": sorted(collected),
        "chosen": sorted(chosen),
        "outcomes": dict(sorted(outcomes.items())),
        "seconds": {nodeid: round(took, 3) for nodeid, took in sorted(seconds.items())},
    }


def read_reports(directory: Path) -> list[dict]:
    return [json.loads(path.read_text(encoding="utf-8")) for path in sorted(directory.rglob("part-*.json"))]


def gate_problems(reports: Sequence[Mapping], files: Iterable[str], parts: Iterable[str]) -> list[str]:
    """Why these reports do not prove that the whole suite ran and passed."""
    problems: list[str] = []
    reported = Counter(str(report["part"]) for report in reports)
    expected = set(parts)
    problems += [f"part {name} did not report" for name in sorted(expected - set(reported))]
    problems += [f"unknown part {name} reported" for name in sorted(set(reported) - expected)]
    problems += [f"part {name} reported {count} times" for name, count in sorted(reported.items()) if count > 1]

    collected_by_file: dict[str, dict[str, set[str]]] = {}
    ran: Counter[str] = Counter()
    for report in reports:
        part = str(report["part"])
        for nodeid in report["collected"]:
            collected_by_file.setdefault(nodeid.split("::", 1)[0], {}).setdefault(part, set()).add(nodeid)
        outcomes = report["outcomes"]
        for nodeid in report["chosen"]:
            outcome = outcomes.get(nodeid)
            if outcome in ("passed", "skipped"):
                ran[nodeid] += 1
            else:
                problems.append(f"{nodeid} was {outcome or 'never finished'} in part {part}")
        problems += [
            f"{nodeid} ran in part {part}, which had not chosen it"
            for nodeid in sorted(set(outcomes) - set(report["chosen"]))
        ]

    problems += [f"no part collected {relpath}" for relpath in sorted(set(files) - set(collected_by_file))]
    everything: set[str] = set()
    for relpath, by_part in sorted(collected_by_file.items()):
        union = set().union(*by_part.values())
        everything |= union
        problems += [
            f"part {part} collected {len(tests)} of the {len(union)} tests in {relpath}"
            for part, tests in sorted(by_part.items())
            if tests != union
        ]
    finished = set(ran)
    failed = {problem.split(" was ", 1)[0] for problem in problems if " was " in problem}
    problems += [f"no part ran {nodeid}" for nodeid in sorted(everything - finished - failed)]
    problems += [f"{nodeid} ran in {count} parts" for nodeid, count in sorted(ran.items()) if count > 1]
    return problems


def weights_from_reports(reports: Sequence[Mapping]) -> dict[str, dict[str, float]]:
    """New weights for `ci_part_weights.json`, from the reports of one run or several.

    Free machines differ by half in speed, so several runs give a truer weight:
    a test's fastest time is the one a slow machine did not stretch.
    """
    tests: dict[str, float] = {}
    for report in reports:
        for nodeid, seconds in report["seconds"].items():
            tests[nodeid] = min(seconds, tests.get(nodeid, seconds))
    files: Counter[str] = Counter()
    for nodeid, seconds in tests.items():
        files[nodeid.split("::", 1)[0]] += seconds
    return {
        "files": {relpath: round(seconds, 1) for relpath, seconds in sorted(files.items())},
        "tests": {
            nodeid: round(seconds, 1)
            for nodeid, seconds in sorted(tests.items())
            if seconds >= WEIGHED_TEST_SECONDS
            and len(nodeid) <= WEIGHED_NAME_CHARS
            and files[nodeid.split("::", 1)[0]] > SPLIT_FILE_SECONDS / 2
        },
    }


def write_weights(weights: Mapping[str, Mapping[str, float]], path: Path = WEIGHTS_PATH) -> None:
    path.write_text(json.dumps(weights, indent=0, ensure_ascii=True) + "\n", encoding="utf-8")


def main(argv: Sequence[str]) -> int:
    if len(argv) != 2 or argv[0] not in {"gate", "weights"}:
        print("usage: ci_parts.py gate|weights REPORT_DIR", file=sys.stderr)
        return 2
    reports = read_reports(Path(argv[1]))
    if argv[0] == "weights":
        write_weights(weights_from_reports(reports))
        return 0
    problems = gate_problems(reports, test_files(), part_names())
    outcomes = Counter(outcome for report in reports for outcome in report["outcomes"].values())
    print(f"{len(reports)} parts, " + ", ".join(f"{count} {name}" for name, count in sorted(outcomes.items())))
    for problem in problems[:200]:
        print(f"::error::{problem}")
    if len(problems) > 200:
        print(f"::error::and {len(problems) - 200} more")
    return 1 if problems else 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
