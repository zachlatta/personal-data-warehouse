"""The CI split loses no test, and its gate notices when one is lost."""

from __future__ import annotations

from collections import Counter
import copy
import json
import os
from pathlib import Path
import subprocess
import sys

import pytest

from tests import ci_parts

FILES = ["tests/test_heavy.py", "tests/test_light.py"]
PARTS = ["python-1", "python-2"]


def _weights() -> dict[str, dict[str, float]]:
    weights = ci_parts.load_weights()
    return {"file_seconds": weights["files"], "test_seconds": weights["tests"]}


def _report(part: str, collected: list[str], chosen: list[str], outcome: str = "passed") -> dict:
    return ci_parts.report_payload(
        part, collected, chosen, dict.fromkeys(chosen, outcome), dict.fromkeys(chosen, 0.5)
    )


@pytest.fixture
def reports() -> list[dict]:
    heavy = [f"tests/test_heavy.py::test_{n}" for n in range(4)]
    light = ["tests/test_light.py::test_only"]
    return [
        _report("python-1", heavy, heavy[:2]),
        _report("python-2", heavy + light, heavy[2:] + light),
    ]


def test_every_test_file_has_owners_and_only_heavy_files_have_several() -> None:
    kinds = {relpath: ci_parts.file_kind(relpath) for relpath in ci_parts.test_files()}
    owners = ci_parts.plan_files(kinds, **_weights())

    assert set(owners) == set(ci_parts.test_files())
    names = set(ci_parts.part_names())
    for relpath, parts in owners.items():
        assert parts and set(parts) <= names and len(set(parts)) == len(parts), relpath
    assert {part for parts in owners.values() for part in parts} == names, "a part has nothing to run"


def test_the_plan_does_not_depend_on_the_order_files_are_listed() -> None:
    kinds = {f"tests/test_{n}.py": "python" for n in range(60)}
    seconds = {f"tests/test_{n}.py": float(n % 7) * 9 for n in range(50)}
    reversed_kinds = dict(reversed(kinds.items()))

    assert ci_parts.plan_files(kinds, seconds) == ci_parts.plan_files(reversed_kinds, seconds)


def test_ordinary_files_fill_the_machines_that_have_time_left_but_not_the_other_way_round() -> None:
    kinds = {f"tests/test_{n}.py": "python" for n in range(200)}
    kinds |= {"tests/test_go.py": "go", "tests/test_image.py": "image", ci_parts.GO_SUITE_FILE: "gosuite"}
    owners = ci_parts.plan_files(kinds, {})

    used = {part.split("-")[0] for relpath, parts in owners.items() if kinds[relpath] == "python" for part in parts}
    assert used == {"python", "go"}, "the Go suite's and the image's machines have no time left"
    assert [part.split("-")[0] for part in owners["tests/test_go.py"]] == ["go"]
    assert owners["tests/test_image.py"] == ["image"]


def test_a_part_that_gets_a_files_one_slow_test_gets_less_of_everything_else() -> None:
    slow = "tests/test_heavy.py::test_slow"
    kinds = {"tests/test_heavy.py": "python"} | {f"tests/test_{n}.py": "python" for n in range(300)}
    files = {"tests/test_heavy.py": 24.0}
    owners = ci_parts.plan_files(kinds, files, {slow: 20.0})
    split = ci_parts.split_tests([slow, "tests/test_heavy.py::test_a"], owners["tests/test_heavy.py"], {slow: 20.0})

    light = Counter(part for relpath, parts in owners.items() if relpath not in files for part in parts)
    other = next(part for part in owners["tests/test_heavy.py"] if part != split[slow])
    assert light[split[slow]] < light[other]


def test_a_split_gives_each_test_exactly_one_part_whatever_order_it_was_collected_in() -> None:
    tests = [f"tests/test_heavy.py::test_{n}" for n in range(101)]
    seconds = {nodeid: 5.0 for nodeid in tests[:3]}
    owners = ["python-4", "python-2", "python-9"]

    split = ci_parts.split_tests(tests, owners, seconds)

    assert set(split) == set(tests) and set(split.values()) == set(owners)
    assert len({split[nodeid] for nodeid in tests[:3]}) == 3, "the three slow tests should not share a part"
    assert split == ci_parts.split_tests(tests[::-1], owners, seconds)


def test_a_file_that_uses_go_goes_where_go_is_installed(tmp_path: Path) -> None:
    tests = tmp_path / "tests"
    tests.mkdir()
    (tests / "test_uses_go.py").write_text("from tests." + "go_test_runner import run_go_test\n")
    (tests / "test_plain.py").write_text("def test_nothing(): pass\n")

    assert ci_parts.file_kind("tests/test_uses_go.py", tmp_path) == "go"
    assert ci_parts.file_kind("tests/test_plain.py", tmp_path) == "python"
    assert {ci_parts.file_kind(relpath) for relpath in ci_parts.IMAGE_FILES} == {"image"}
    assert ci_parts.IMAGE_FILES | {ci_parts.GO_SUITE_FILE} <= set(ci_parts.test_files())


def test_a_complete_run_passes_the_gate(reports: list[dict]) -> None:
    assert ci_parts.gate_problems(reports, FILES, PARTS) == []


def test_the_gate_fails_when_a_part_did_not_run(reports: list[dict]) -> None:
    problems = ci_parts.gate_problems(reports[:1], FILES, PARTS)

    assert "part python-2 did not report" in problems
    assert "no part collected tests/test_light.py" in problems
    assert "no part ran tests/test_heavy.py::test_3" in problems


def test_the_gate_fails_when_no_part_reported() -> None:
    assert ci_parts.gate_problems([], FILES, PARTS)


@pytest.mark.parametrize("outcome", ["failed", "error"])
def test_the_gate_fails_when_a_test_failed(reports: list[dict], outcome: str) -> None:
    reports[0]["outcomes"]["tests/test_heavy.py::test_0"] = outcome

    assert ci_parts.gate_problems(reports, FILES, PARTS) == [
        f"tests/test_heavy.py::test_0 was {outcome} in part python-1"
    ]


def test_the_gate_fails_when_a_chosen_test_never_finished(reports: list[dict]) -> None:
    del reports[0]["outcomes"]["tests/test_heavy.py::test_0"]

    assert ci_parts.gate_problems(reports, FILES, PARTS) == [
        "tests/test_heavy.py::test_0 was never finished in part python-1"
    ]


def test_the_gate_fails_when_a_collected_test_was_chosen_by_nobody(reports: list[dict]) -> None:
    lost = "tests/test_heavy.py::test_2"
    reports[1]["chosen"].remove(lost)
    del reports[1]["outcomes"][lost]

    assert ci_parts.gate_problems(reports, FILES, PARTS) == [f"no part ran {lost}"]


def test_the_gate_fails_when_two_parts_disagree_about_a_file_or_share_a_test(reports: list[dict]) -> None:
    disagree = copy.deepcopy(reports)
    disagree[0]["collected"].remove("tests/test_heavy.py::test_3")
    assert ci_parts.gate_problems(disagree, FILES, PARTS) == [
        "part python-1 collected 3 of the 4 tests in tests/test_heavy.py"
    ]

    twice = copy.deepcopy(reports)
    twice[0]["chosen"].append("tests/test_heavy.py::test_2")
    twice[0]["outcomes"]["tests/test_heavy.py::test_2"] = "passed"
    assert ci_parts.gate_problems(twice, FILES, PARTS) == ["tests/test_heavy.py::test_2 ran in 2 parts"]


def test_the_gate_command_runs_without_the_projects_dependencies(tmp_path: Path) -> None:
    result = subprocess.run(
        [sys.executable, "-I", str(Path(ci_parts.__file__)), "gate", str(tmp_path)],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )

    assert result.returncode == 1
    assert "did not report" in result.stdout


def test_one_part_runs_its_share_and_reports_it(tmp_path: Path) -> None:
    """The real command, for a part that owns this file and for one that does not."""
    relpath = "tests/test_ci_parts.py"
    part = next(name for name in ci_parts.part_names() if ci_parts.PartPlan(name).owns_file(relpath))
    other = next(name for name in ci_parts.part_names() if not ci_parts.PartPlan(name).owns_file(relpath))

    env = {key: value for key, value in os.environ.items() if not key.startswith("PYTEST_")}

    def run(name: str) -> tuple[int, dict]:
        out = tmp_path / name
        result = subprocess.run(
            [
                sys.executable, "-m", "pytest", "-q", "-n", "0", "--unit-only", "-p", "no:cacheprovider",
                "--part", name, "--part-report", str(out), "-k", "whatever_order", relpath,
            ],
            cwd=ci_parts.ROOT, env=env, capture_output=True, text=True, timeout=120, check=False,
        )
        [report] = ci_parts.read_reports(out)
        return result.returncode, report

    code, report = run(part)
    assert code == 0
    assert report["part"] == part
    assert list(report["outcomes"].values()) == ["passed"]
    assert report["chosen"] == report["collected"]

    code, report = run(other)
    assert code == pytest.ExitCode.NO_TESTS_COLLECTED
    assert report["chosen"] == [] and report["outcomes"] == {}


def test_weights_come_from_a_runs_reports(reports: list[dict]) -> None:
    reports[0]["seconds"]["tests/test_heavy.py::test_0"] = 30.0
    weights = ci_parts.weights_from_reports(reports)

    assert weights["files"] == {"tests/test_heavy.py": 31.5, "tests/test_light.py": 0.5}
    assert weights["tests"]["tests/test_heavy.py::test_0"] == 30.0
    assert "tests/test_light.py::test_only" not in weights["tests"]
    assert json.loads(ci_parts.WEIGHTS_PATH.read_text()).keys() == weights.keys()


def test_weights_take_each_tests_fastest_run(reports: list[dict]) -> None:
    slow_machine = json.loads(json.dumps(reports))
    reports[0]["seconds"]["tests/test_heavy.py::test_0"] = 20.0
    slow_machine[0]["seconds"]["tests/test_heavy.py::test_0"] = 30.0

    for order in ([*reports, *slow_machine], [*slow_machine, *reports]):
        assert ci_parts.weights_from_reports(order)["tests"]["tests/test_heavy.py::test_0"] == 20.0
