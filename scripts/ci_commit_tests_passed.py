"""Decide once whether a completed Python tests run covers GITHUB_SHA.

Run from the checkout with python3 -m scripts.ci_commit_tests_passed. A miss
or an unavailable API costs another test run, never an untested release.
"""

import argparse
from http.client import HTTPException
import json
import os
import re
from urllib.parse import urlencode
from urllib.request import Request, build_opener

from tests import ci_parts


def _pages(path: str, key: str, **filters: str) -> list[dict]:
    """Read a complete collection. Never forward credentials to a Link URL."""
    api = f"https://api.github.com/repos/{os.environ['GITHUB_REPOSITORY']}/actions"
    headers = {"Authorization": f"Bearer {os.environ['GITHUB_TOKEN']}", "Accept": "application/vnd.github+json"}
    opener = build_opener(ci_parts.NoRedirect)
    rows = []
    total = None
    for page in range(1, 11):  # GitHub caps filtered workflow searches at 1,000 results.
        query = urlencode(dict(filters, per_page=100, page=page))
        with opener.open(Request(f"{api}/{path}?{query}", headers=headers), timeout=5) as response:
            if response.status != 200:
                raise ValueError("unexpected HTTP status")
            data = json.load(response)
            more = 'rel="next"' in response.headers.get("Link", "")
        count = data["total_count"]
        batch = data[key]
        if type(count) is not int or (total is not None and count != total) or not isinstance(batch, list):
            raise ValueError("invalid page")
        total = count
        rows.extend(batch)
        if not more and len(rows) == total and all(isinstance(row, dict) for row in rows):
            return rows
        if not more or not batch or len(rows) >= total:
            break
    raise ValueError("incomplete listing")


def _passed(row: dict) -> bool:
    return row.get("status") == "completed" and row.get("conclusion") == "success"


def _full_suite(jobs: list[dict], run_id: int, sha: str) -> bool:
    remaining = {ci_parts.PART_JOB_NAME.format(part) for part in ci_parts.part_names()}
    remaining.add("Contract suites")
    for job in jobs:
        name = job["name"]
        if name != "Contract suites" and not name.startswith("Tests"):
            continue
        # Reject duplicates, unknown parts and an unexpanded skipped matrix.
        if name not in remaining or type(job.get("run_id")) is not int or job["run_id"] != run_id:
            return False
        if job.get("head_sha") != sha or not _passed(job):
            return False
        if name != "Contract suites":
            suite = [step for step in job["steps"] if step["name"] == "Test suite"]
            if len(suite) != 1 or not _passed(suite[0]):
                return False
        remaining.remove(name)
    return not remaining


def _matching_run(sha: str, exclude_run_id: int) -> int | None:
    runs = _pages("workflows/python-tests.yml/runs", "workflow_runs", head_sha=sha)
    for run in runs:
        run_id = run.get("id")
        attempt = run.get("run_attempt")
        if (
            type(run_id) is int and run_id > 0 and run_id != exclude_run_id
            and type(attempt) is int and attempt > 0
            and run.get("name") == "Python tests"
            and run.get("head_sha") == sha
            and run.get("event") in ("push", "workflow_dispatch")
            and _passed(run)
        ):
            # Pin the attempt so a concurrent rerun cannot supply different jobs.
            jobs = _pages(f"runs/{run_id}/attempts/{attempt}/jobs", "jobs")
            if _full_suite(jobs, run_id, sha):
                return run_id
    return None


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--exclude-run-id", type=int, required=True)
    args = parser.parse_args(argv)
    sha = os.environ.get("GITHUB_SHA", "")
    match = None
    if not os.environ.get("GITHUB_TOKEN", "").strip():
        print("Running tests because the Actions token is missing.")
    elif not re.fullmatch("[0-9a-f]{40}", sha):
        print("Running tests because the commit SHA is missing or invalid.")
    else:
        try:
            match = _matching_run(sha, args.exclude_run_id)
        except (OSError, HTTPException, ValueError, KeyError, TypeError, AttributeError) as error:
            print(f"Running tests because the Actions lookup failed ({type(error).__name__}).")
        else:
            if match:
                print(f"Skipping duplicate tests for {sha}. Python tests run {match} passed every part and Contract suites.")
            else:
                print(f"Running tests because no completed full Python tests run passed for {sha}.")
    with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as output:
        print("skip=true" if match else "skip=false", file=output)


if __name__ == "__main__":
    main()
