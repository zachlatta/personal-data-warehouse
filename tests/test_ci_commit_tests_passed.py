"""Exercise the Actions lookup through its entry point without contacting GitHub."""

import io
import json
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, urlsplit
from urllib.request import OpenerDirector

import pytest

from tests import ci_parts

SHA = "a" * 40
SUCCESS = {"status": "completed", "conclusion": "success"}


def run(run_id=7, **changes):
    return {
        "id": run_id, "run_attempt": 2, "name": "Python tests", "head_sha": SHA,
        "event": "push", **SUCCESS, **changes,
    }


def jobs(run_id=7):
    base = {"run_id": run_id, "head_sha": SHA, **SUCCESS}
    return [
        {**base, "name": "Contract suites"},
        *[
            {**base, "name": ci_parts.PART_JOB_NAME.format(part), "steps": [{"name": "Test suite", **SUCCESS}]}
            for part in ci_parts.part_names()
        ],
        {**base, "name": "Save go cache", "conclusion": "skipped"},
    ]


def page(key, rows, *, total=None, more=False):
    response = io.BytesIO(json.dumps({key: rows, "total_count": len(rows) if total is None else total}).encode())
    response.status = 200
    response.headers = {"Link": '<https://example.com/?page=2>; rel="next"'} if more else {}
    return response


@pytest.fixture
def lookup(monkeypatch, tmp_path):
    from scripts import ci_commit_tests_passed

    output = tmp_path / "output"
    monkeypatch.setenv("GITHUB_REPOSITORY", "owner/repo")
    monkeypatch.setenv("GITHUB_SHA", SHA)
    monkeypatch.setenv("GITHUB_TOKEN", "example")
    monkeypatch.setenv("GITHUB_OUTPUT", str(output))

    def check(*answers, exclude=9):
        pending = list(answers)
        calls = []

        def request(self, req, *, timeout):
            assert 0 < timeout <= 10
            url = urlsplit(req.full_url)
            assert url.netloc == "api.github.com"
            assert url.path.startswith("/repos/owner/repo/actions/")
            query = parse_qs(url.query)
            assert query["per_page"] == ["100"]
            if url.path.endswith("/workflows/python-tests.yml/runs"):
                assert query["head_sha"] == [SHA]
            else:
                assert url.path.endswith("/attempts/2/jobs")
            calls.append((url.path, query.get("page", ["1"])[0]))
            answer = pending.pop(0)
            if isinstance(answer, Exception):
                raise answer
            return answer

        monkeypatch.setattr(OpenerDirector, "open", request)
        ci_commit_tests_passed.main(["--exclude-run-id", str(exclude)])
        assert not pending
        check.calls = calls
        return output.read_text().strip()

    return check


@pytest.mark.parametrize("event", ["push", "workflow_dispatch"])
def test_only_a_full_success_can_replace_tests(lookup, event):
    assert lookup(page("workflow_runs", [run(event=event)]), page("jobs", jobs())) == "skip=true"
    assert lookup.calls[1][0].endswith("/runs/7/attempts/2/jobs")


@pytest.mark.parametrize("changes", [
    {"conclusion": "failure"}, {"conclusion": "cancelled"}, {"conclusion": "skipped"},
    {"status": "in_progress"}, {"status": "queued"}, {"status": "running"},
    {"event": "pull_request"}, {"event": "schedule"}, {"head_sha": "b" * 40},
    {"name": "Other workflow"}, {"id": 9}, {"id": None}, {"run_attempt": None},
])
def test_ineligible_runs_never_supply_jobs(lookup, changes):
    assert lookup(page("workflow_runs", [run(**changes)])) == "skip=false"


@pytest.mark.parametrize("index", [0, 1, -2])
@pytest.mark.parametrize("change", [
    {"conclusion": "failure"}, {"conclusion": "cancelled"}, {"conclusion": "skipped"},
    {"status": "queued"}, {"run_id": 8}, {"run_id": 7.0}, {"head_sha": "b" * 40},
])
def test_contract_and_every_shard_must_have_succeeded_in_that_run(lookup, index, change):
    rows = jobs()
    rows[index].update(change)
    assert lookup(page("workflow_runs", [run()]), page("jobs", rows)) == "skip=false"


@pytest.mark.parametrize("steps", [[], [{"name": "Other", **SUCCESS}],
                                    [{"name": "Test suite", **SUCCESS, "conclusion": "skipped"}]])
def test_successful_job_must_have_run_the_tests(lookup, steps):
    rows = jobs()
    rows[1]["steps"] = steps
    assert lookup(page("workflow_runs", [run()]), page("jobs", rows)) == "skip=false"


@pytest.mark.parametrize("rows", [
    [], jobs()[:2], jobs()[1:], jobs()[2:] + jobs()[:1], jobs() + jobs()[:1],
    jobs() + jobs()[1:2], jobs() + [{"name": "Tests (extra)", "conclusion": "skipped"}],
])
def test_missing_duplicate_or_unexpected_parts(lookup, rows):
    assert lookup(page("workflow_runs", [run()]), page("jobs", rows)) == "skip=false"


@pytest.mark.parametrize("earlier_full_run", [False, True])
def test_reuse_cannot_chain_and_does_not_hide_older_full_runs(lookup, earlier_full_run):
    runs = [run(9), run(8, event="pull_request"), run(6, conclusion="failure"), run()]
    skipped = jobs()
    for job in skipped[1:-1]:
        job.update(conclusion="skipped", steps=[])
    answers = [page("jobs", skipped)]
    if earlier_full_run:
        runs.append(run(5))
        answers.append(page("jobs", jobs(5)))
    result = lookup(page("workflow_runs", runs), *answers)
    assert result == ("skip=true" if earlier_full_run else "skip=false")


def test_reads_all_pages_on_the_original_host(lookup):
    rows = jobs()
    assert lookup(
        page("workflow_runs", [run(9)], total=2, more=True),
        page("workflow_runs", [run()], total=2),
        page("jobs", rows[:-1], total=len(rows), more=True),
        page("jobs", rows[-1:], total=len(rows)),
    ) == "skip=true"
    assert [number for _, number in lookup.calls] == ["1", "2", "1", "2"]


@pytest.mark.parametrize("failure", [
    URLError("unavailable"), TimeoutError(),
    *[HTTPError("https://example.com", code, "error", {}, None) for code in (401, 403, 500)],
])
def test_api_failure_runs_tests(lookup, failure):
    assert lookup(page("workflow_runs", [run()]), failure) == "skip=false"


@pytest.mark.parametrize("body", [b"{", b"null", b"{}", b"[]"])
def test_unreadable_run_listing_runs_tests(lookup, body):
    response = io.BytesIO(body)
    response.status = 200
    response.headers = {}
    assert lookup(response) == "skip=false"


def test_missing_token_makes_no_request(lookup, monkeypatch):
    monkeypatch.delenv("GITHUB_TOKEN")
    assert lookup() == "skip=false"


def test_truncated_runs_cannot_prove_success(lookup):
    assert lookup(page("workflow_runs", [run()], total=2)) == "skip=false"


def test_truncated_jobs_even_with_all_parts_cannot_prove_success(lookup):
    assert lookup(page("workflow_runs", [run()]), page("jobs", jobs(), total=100)) == "skip=false"


def test_partial_http_response_is_not_proof_even_with_valid_json(lookup):
    response = page("jobs", jobs())
    response.status = 206
    assert lookup(page("workflow_runs", [run()]), response) == "skip=false"


def test_unexpanded_skipped_matrix_cannot_be_combined_with_old_results(lookup):
    rows = jobs() + [{"name": "Tests", "conclusion": "skipped"}]
    assert lookup(page("workflow_runs", [run()]), page("jobs", rows)) == "skip=false"
