"""The CI split loses no test, and its gate notices when one is lost."""

from __future__ import annotations

from collections import Counter
import copy
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import time

import pytest
import yaml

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


def test_the_gate_fails_when_a_part_reported_twice(reports: list[dict]) -> None:
    problems = ci_parts.gate_problems([*reports, copy.deepcopy(reports[0])], FILES, PARTS)

    assert "part python-1 reported 2 times" in problems


def _jobs(**conclusions: str | None) -> list[dict]:
    """The API's rows for these parts; a conclusion of None is still running."""
    return [
        {
            "id": number,
            "name": f"Tests ({part.replace('_', '-')})",
            "status": "in_progress" if conclusion is None else "completed",
            "conclusion": conclusion,
        }
        for number, (part, conclusion) in enumerate(conclusions.items())
    ] + [{"id": 99, "name": "Contract suites", "status": "in_progress", "conclusion": None}]


class FakeActions:
    """GitHub's answers in order, the last one repeated, on a clock only sleep moves."""

    def __init__(self, *answers: list[dict] | Exception) -> None:
        self.answers = list(answers)
        self.now = 0.0
        self.asked = 0

    def jobs(self) -> list[dict]:
        self.asked += 1
        answer = self.answers.pop(0) if len(self.answers) > 1 else self.answers[0]
        if isinstance(answer, Exception):
            raise answer
        return answer

    def sleep(self, seconds: float) -> None:
        self.now += seconds

    def wait(self) -> list[str]:
        return ci_parts.wait_for_parts(self.jobs, PARTS, sleep=self.sleep, clock=lambda: self.now)


def test_the_gate_waits_until_every_part_has_passed() -> None:
    actions = FakeActions(
        [],
        _jobs(python_1=None),
        _jobs(python_1="success", python_2=None),
        _jobs(python_1="success", python_2="success"),
    )

    assert actions.wait() == []
    assert actions.asked == 4


@pytest.mark.parametrize("conclusion", ["failure", "cancelled", "skipped", "timed_out", "neutral"])
def test_the_gate_fails_when_a_parts_job_did_not_succeed(conclusion: str) -> None:
    """Its report may exist and be whole: a step after the tests can fail too."""
    actions = FakeActions(
        _jobs(python_1=conclusion, python_2=None),
        _jobs(python_1=conclusion, python_2="success"),
    )

    assert actions.wait() == [f"part python-1 ended as {conclusion}"]
    assert actions.asked == 2, "the other parts' results are still wanted"


@pytest.mark.parametrize(
    "stuck", [_jobs(python_1="success"), _jobs(python_1="success", python_2=None)], ids=["no-job", "never-finished"]
)
def test_the_gate_fails_when_a_part_never_starts_or_never_ends(stuck: list[dict]) -> None:
    actions = FakeActions(stuck)

    assert actions.wait() == ["part python-2 did not finish"]
    assert actions.now >= ci_parts.PARTS_LIMIT_SECONDS
    assert actions.asked < 600, "GitHub allows a repository 1,000 requests an hour"


def test_the_gate_fails_when_a_part_was_started_twice() -> None:
    twice = _jobs(python_1="success", python_2="success")
    twice.append({**twice[0], "id": 50})

    assert FakeActions(twice).wait() == ["part python-1 has 2 jobs"]


def test_the_gate_outlasts_a_failed_answer_but_not_silence() -> None:
    down = OSError("502")
    assert FakeActions(down, ValueError("not JSON"), _jobs(python_1="success", python_2="success")).wait() == []

    silent = FakeActions(down)
    assert silent.wait() == ["GitHub did not say how the parts ended: 502"]
    assert silent.now < ci_parts.PARTS_LIMIT_SECONDS


def test_the_gate_reads_this_attempts_jobs_and_keeps_its_token_to_that_host(monkeypatch) -> None:
    """A re-run lists the parts that passed earlier under the new attempt too, as
    completed, and lists a part it starts again as running: only this attempt's
    list can tell an old result from a new one."""
    from http.server import BaseHTTPRequestHandler, HTTPServer
    import threading

    seen: list[tuple[str, str | None]] = []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            seen.append((self.path, self.headers["Authorization"]))
            if self.path.startswith("/repos/o/r/actions/runs/7/attempts/3/"):
                body = json.dumps({"jobs": _jobs(python_1="success")}).encode()
                self.send_response(200)
                self.end_headers()
                self.wfile.write(body)
            else:
                self.send_response(302)
                self.send_header("Location", "/elsewhere")
                self.end_headers()

        def log_message(self, *args: object) -> None:
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    env = {
        "GITHUB_API_URL": f"http://127.0.0.1:{server.server_port}",
        "GITHUB_REPOSITORY": "o/r",
        "GITHUB_RUN_ID": "7",
        "GITHUB_RUN_ATTEMPT": "3",
        "GITHUB_TOKEN": "example-token",
    }
    try:
        assert ci_parts.attempt_jobs(env) == _jobs(python_1="success")
        with pytest.raises(OSError):
            ci_parts.attempt_jobs({**env, "GITHUB_RUN_ATTEMPT": "4"})
    finally:
        server.shutdown()
        server.server_close()

    assert [path.split("?")[0] for path, _ in seen] == [
        "/repos/o/r/actions/runs/7/attempts/3/jobs",
        "/repos/o/r/actions/runs/7/attempts/4/jobs",
    ], "a redirect must not be followed with the token"
    assert seen[0][1] == "Bearer example-token"


def test_running_only_the_failed_part_again_turns_the_gate_green(reports: list[dict], monkeypatch) -> None:
    """The other parts keep the result and the report of the attempt they passed in."""
    monkeypatch.setattr(ci_parts, "part_names", lambda: PARTS)
    failed = copy.deepcopy(reports)
    failed[1]["outcomes"]["tests/test_light.py::test_only"] = "failed"
    monkeypatch.setattr(ci_parts, "attempt_jobs", lambda: _jobs(python_1="success", python_2="failure"))
    assert ci_parts.main(["wait"]) == 1
    assert ci_parts.gate_problems(failed, FILES, PARTS)

    # The second attempt lists the part that passed as completed from the start.
    again = FakeActions(_jobs(python_1="success", python_2=None), _jobs(python_1="success", python_2="success"))
    assert again.wait() == []
    assert again.asked == 2, "the part that runs again has to be waited for"
    monkeypatch.setattr(ci_parts, "attempt_jobs", lambda: _jobs(python_1="success", python_2="success"))
    assert ci_parts.main(["wait"]) == 0
    assert ci_parts.gate_problems([failed[0], reports[1]], FILES, PARTS) == []

    # One report per part, whichever attempt it is from.
    upload = _workflow_step("Upload the part's report")
    assert upload["if"] == "always()"
    assert upload["with"]["name"] == "part-${{ matrix.part }}"
    assert upload["with"]["overwrite"] is True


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


SETUP = ci_parts.ROOT / "scripts/ci_test_setup.sh"


def _workflow_step(name: str) -> dict:
    workflow = yaml.safe_load((ci_parts.ROOT / ".github/workflows/python-tests.yml").read_text())
    [step] = [step for step in workflow["jobs"]["tests"]["steps"] if step.get("name") == name]
    return step


def _program(path: Path, body: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(f"#!/bin/bash\n{body}\n")
    path.chmod(0o755)


def _shell(env: dict[str, str], *command: str, cwd: Path = ci_parts.ROOT) -> subprocess.CompletedProcess:
    return subprocess.run(command, cwd=cwd, env=env, capture_output=True, text=True, timeout=60, check=False)


@pytest.fixture
def machine(tmp_path: Path) -> dict[str, str]:
    """A CI machine's environment, whose docker and sudo only record what they are asked."""
    calls = tmp_path / "calls"
    calls.touch()
    for name in ("docker", "sudo"):
        _program(tmp_path / "bin" / name, f'echo "{name} $*" >> "{calls}"; exit "${{DOCKER_EXIT:-0}}"')
    (tmp_path / "temp").mkdir()
    return {
        **os.environ,
        "PATH": f"{tmp_path / 'bin'}:{os.environ['PATH']}",
        "RUNNER_TEMP": str(tmp_path / "temp"),
        "PDW_POSTGRES_IMAGE": "example.test/postgres",
        "CALLS": str(calls),
    }


@pytest.mark.parametrize(
    ("command", "code", "said"),
    [
        ("sleep 0.3; echo built", 0, "job: "),
        ("echo no space left; exit 3", 1, "no space left"),
        ("echo half way; kill -9 $PPID", 1, "half way"),
    ],
    ids=["passes", "fails", "is-killed"],
)
def test_a_later_step_learns_how_work_started_by_an_earlier_one_ended(
    machine: dict[str, str], command: str, code: int, said: str
) -> None:
    """Another step's shell cannot `wait` for it: it is not that shell's child."""
    started = time.monotonic()
    assert _shell(machine, "bash", str(SETUP), "start", "job", "bash", "-c", command).returncode == 0
    result = _shell(machine, "bash", str(SETUP), "await", "job")

    assert (result.returncode, said in result.stdout) == (code, True), result.stdout
    assert ("::error::job" in result.stdout) == bool(code)
    assert time.monotonic() - started < 30


def test_starting_work_does_not_wait_for_it_and_awaiting_what_never_started_fails(machine: dict[str, str]) -> None:
    started = time.monotonic()
    _shell(machine, "bash", str(SETUP), "start", "slow", "sleep", "20")
    assert time.monotonic() - started < 10
    os.kill(int((Path(machine["RUNNER_TEMP"]) / "ci-setup-slow.pid").read_text()), signal.SIGKILL)

    result = _shell(machine, "bash", str(SETUP), "await", "other")
    assert result.returncode == 1
    assert "::error::other was never started" in result.stdout


@pytest.mark.parametrize("docker_exit", [0, 1])
def test_the_postgres_pull_starts_before_the_checkout_and_hands_over_its_result(
    machine: dict[str, str], docker_exit: int, tmp_path: Path
) -> None:
    pull = _workflow_step("Start pulling the Postgres image")["run"]
    env = {**machine, "DOCKER_EXIT": str(docker_exit)}

    assert _shell(env, "bash", "-e", "-c", pull, cwd=tmp_path).returncode == 0
    result = _shell(env, "bash", str(SETUP), "await", "postgres-image")

    assert result.returncode == docker_exit, result.stdout
    assert Path(machine["CALLS"]).read_text() == "docker pull -q example.test/postgres\n"


@pytest.mark.parametrize("part", ci_parts.part_names())
def test_only_the_parts_that_need_postgres_set_it_up(machine: dict[str, str], part: str, tmp_path: Path) -> None:
    """The set-up script, with every program it starts replaced by one that records."""
    tree = tmp_path / "tree"
    _program(tree / ".venv/bin/python", 'echo "python $*" >> "$CALLS"')
    (tree / "scripts").mkdir()
    shutil.copy(SETUP, tree / "scripts")
    for name in ("postgres-image", "agent-image", "agent-image-prefetch"):
        _shell(machine, "bash", str(SETUP), "start", name, "true")

    result = _shell(machine, "bash", "scripts/ci_test_setup.sh", part, cwd=tree)
    calls = Path(machine["CALLS"]).read_text()

    assert result.returncode == 0, result.stdout + result.stderr
    assert ("PostgresTestRuntime().start()" in calls) == ci_parts.needs_postgres(part)
    assert ("postgres-image: " in result.stdout) == ci_parts.needs_postgres(part)
    assert ("agent-image: " in result.stdout) == (part == "image")
    assert ("tesseract" in calls) == part.startswith("gosuite")


@pytest.mark.parametrize("broken", ["postgres-image", "agent-image", "agent-image-prefetch"])
def test_the_set_up_fails_when_work_from_an_earlier_step_failed(
    machine: dict[str, str], broken: str, tmp_path: Path
) -> None:
    tree = tmp_path / "tree"
    _program(tree / ".venv/bin/python", "exit 0")
    for name in ("postgres-image", "agent-image", "agent-image-prefetch"):
        _shell(machine, "bash", str(SETUP), "start", name, "false" if name == broken else "true")

    result = _shell(machine, "bash", str(SETUP), "image", cwd=tree)

    assert result.returncode == 1
    assert f"::error::{broken} failed" in result.stdout


def test_the_set_up_does_not_wait_for_a_prefetch_the_image_no_longer_needs(
    machine: dict[str, str], tmp_path: Path
) -> None:
    """The prefetch can end after the build it helps."""
    tree = tmp_path / "tree"
    _program(tree / ".venv/bin/python", "exit 0")
    for name, command in (("postgres-image", "0"), ("agent-image", "0"), ("agent-image-prefetch", "20")):
        _shell(machine, "bash", str(SETUP), "start", name, "sleep", command)

    started = time.monotonic()
    result = _shell(machine, "bash", str(SETUP), "image", cwd=tree)
    took = time.monotonic() - started
    os.kill(int((Path(machine["RUNNER_TEMP"]) / "ci-setup-agent-image-prefetch.pid").read_text()), signal.SIGKILL)

    assert result.returncode == 0, result.stdout + result.stderr
    assert took < 15
    assert "agent-image-prefetch: still running" in result.stdout


def test_a_part_without_postgres_starts_none_and_refuses_a_test_that_needs_it(machine: dict[str, str]) -> None:
    assert {part for part in ci_parts.part_names() if not ci_parts.needs_postgres(part)} == {"gosuite-1", "gosuite-2"}
    # Whatever the caller has set, the suite's own Postgres is what would start.
    env = {key: value for key, value in machine.items() if not key.startswith("PYTEST_")}
    env |= {"POSTGRES_DATABASE_URL": "", "DOCKER_EXIT": "1", "PDW_TEST_PG_PERSISTENT": "1"}

    codes = set()
    for part in ("gosuite-1", "gosuite-2"):
        result = _shell(
            env, sys.executable, "-m", "pytest", "-q", "-n", "0", "-p", "no:cacheprovider",
            "--part", part, "-k", "not passes and not passing and not real_go", ci_parts.GO_SUITE_FILE,
        )  # fmt: skip
        assert "postgres=none" in result.stdout, result.stdout + result.stderr
        codes.add(result.returncode)
    # Its quick tests may all be one part's.
    assert pytest.ExitCode.OK in codes and codes <= {pytest.ExitCode.OK, pytest.ExitCode.NO_TESTS_COLLECTED}
    assert Path(machine["CALLS"]).read_text() == ""

    # Without its database such a test would skip, or fail far from the reason.
    ci_parts.check_postgres_tests("python-1", ["tests/test_a.py::test_reads_a_table"])
    ci_parts.check_postgres_tests("gosuite-1", [])
    with pytest.raises(ValueError, match="gosuite-1 has no Postgres.*test_reads_a_table"):
        ci_parts.check_postgres_tests("gosuite-1", ["tests/test_a.py::test_reads_a_table"])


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
