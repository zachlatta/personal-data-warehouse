"""The GitHub sync end to end: a fake GitHub behind the real client, a real warehouse."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
import os
import random
import re
from urllib.parse import urlsplit

import pytest

from tests.conftest import cleanup_test_warehouse, open_test_warehouse
from tests.local_test_runtime import provisions_template

from personal_data_warehouse import github_sync
from personal_data_warehouse.github_api import GitHubClient, GitHubCredential, RequestBudget, commit_row
from personal_data_warehouse.github_sync import GitHubSyncRunner
from personal_data_warehouse.pipeline_health import PipelineHealthCollector
from personal_data_warehouse.postgres import PostgresWarehouse
from personal_data_warehouse.schema import GITHUB_SYNC_STATE_COLUMNS

pytestmark = pytest.mark.local_integration

ACCOUNT = "zachlatta"
NOW = datetime(2026, 10, 14, 12, 0, tzinfo=UTC)
ME = {"login": ACCOUNT, "type": "User"}
FRIEND = {"login": "a-friend", "type": "User"}


def ts(value: datetime) -> str:
    return value.strftime("%Y-%m-%dT%H:%M:%SZ")


class Response:
    def __init__(self, status, body):
        self.status_code = status
        self._body = body
        self.headers = {}
        self.text = ""

    def json(self):
        return self._body


class FakeGitHub:
    """Answers the handful of endpoints the sync reads, honoring date qualifiers."""

    def __init__(self) -> None:
        self.issues: list[dict] = []  # each carries a "_streams" set
        self.commits: list[dict] = []
        self.events: list[dict] = []
        self.threads: dict[str, list[dict]] = {}
        self.hidden_repos: set[str] = set()
        self.status = 200
        self.searches: list[tuple[str, int]] = []
        # GitHub's order inside one date is undefined, and each page is its own
        # request: with this on, equal dates come back shuffled page by page.
        self.shuffle_ties = False
        # A date in here makes every search covering it time out half way
        # (incomplete_results), as many times as the number says.
        self.times_out: dict[str, int] = {}
        # Edits a search answer (query, page, body) on its way out.
        self.distort = None

    def session(self):
        fake = self

        class Session:
            def get(self, url, params=None, headers=None, timeout=None):
                return fake.route(urlsplit(url).path, dict(params or {}))

        return Session()

    def route(self, path, params):
        if self.status != 200:
            return Response(self.status, {"message": "Bad credentials"})
        path = path.split("/gh", 1)[-1]
        page = int(params.get("page", 1))
        if path == f"/users/{ACCOUNT}/events":
            return Response(200, self.events[(page - 1) * 100 : page * 100])
        if path in ("/search/issues", "/search/commits"):
            return self.search(path, params, page)
        match = re.match(r"/repos/([^/]+/[^/]+)/(issues|pulls)/(\d+)/(comments|reviews)", path)
        if match:
            repo = match.group(1)
            if repo in self.hidden_repos:
                return Response(404, {"message": "Not Found"})
            key = f"{repo}#{match.group(3)}:{match.group(2)}/{match.group(4)}"
            items = self.threads.get(key, [])
            return Response(200, items[(page - 1) * 100 : page * 100])
        return Response(404, {"message": "Not Found"})

    def search(self, path, params, page):
        query = params["q"]
        commits = path.endswith("commits")
        pool = self.commits if commits else self.issues
        if not commits:
            stream = "reviewed" if "reviewed-by:" in query else ("pr" if "is:pr" in query else "issue")
            pool = [i for i in pool if stream in i["_streams"]]

        def when(item, qualifier):
            if commits:
                field = "author" if qualifier == "author-date" else "committer"
                return item["commit"][field]["date"]
            return item["created_at" if qualifier == "created" else "updated_at"]

        for qualifier, lo, hi in re.findall(r"([a-z-]+):(\S+?)\.\.(\S+)", query):
            pool = [i for i in pool if lo <= when(i, qualifier) <= hi]
        for qualifier, lo in re.findall(r"([a-z-]+):>=(\S+)", query):
            pool = [i for i in pool if when(i, qualifier) >= lo]
        self.searches.append((query, len(pool)))
        sort, descending = params.get("sort"), params.get("order") == "desc"
        if self.shuffle_ties:
            pool = list(pool)
            random.Random(f"{query} {descending} {page}").shuffle(pool)
        if sort:
            pool = sorted(pool, key=lambda i: when(i, sort), reverse=descending)
        incomplete = False
        for date, left in self.times_out.items():
            if left and any(when(i, "author-date") == date for i in pool):
                self.times_out[date] = left - 1
                pool = [i for i in pool if when(i, "author-date") != date]
                incomplete = True
        items = [{k: v for k, v in i.items() if k != "_streams"} for i in pool]
        # One search never serves more than its first 1,000 results.
        body = {
            "total_count": len(items), "incomplete_results": incomplete,
            "items": items[:1000][(page - 1) * 100 : page * 100],
        }
        if self.distort:
            self.distort(query, page, body)
        return Response(200, body)


def issue(issue_id, number, *, user, created, updated, streams, repo="org/app", pr=False, body=""):
    item = {
        "id": issue_id, "number": number, "repository_url": f"https://api.github.com/repos/{repo}",
        "title": f"Issue {number}", "body": body, "state": "open", "user": user,
        "created_at": ts(created), "updated_at": ts(updated), "_streams": set(streams),
    }
    if pr:
        item["pull_request"] = {"merged_at": None}
    return item


def commit(sha, when, repo="zachlatta/demo", authored=None):
    return {
        "sha": sha, "repository": {"full_name": repo, "private": False}, "author": ME, "committer": ME,
        "commit": {"message": f"commit {sha}", "author": {"date": ts(authored or when)}, "committer": {"date": ts(when)}},
    }


@provisions_template
def _provision_github(wh: PostgresWarehouse) -> None:
    wh.ensure_github_tables()


@pytest.fixture
def warehouse():
    wh = open_test_warehouse(os.environ["POSTGRES_DATABASE_URL"])
    try:
        _provision_github(wh)
        yield wh
    finally:
        cleanup_test_warehouse(wh)


def run(wh, fake, *, now=NOW, max_requests=2000, credentials=None):
    budget = RequestBudget(max_requests=max_requests, max_seconds=600)
    credentials = credentials or [GitHubCredential.proxy("k", base_url="https://proxy.example.test/gh")]
    clients = [GitHubClient(c, budget=budget, session=fake.session(), sleep=lambda _s: None) for c in credentials]
    return GitHubSyncRunner(warehouse=wh, clients=clients, account=ACCOUNT, budget=budget, now=lambda: now).sync()


def seeded() -> FakeGitHub:
    fake = FakeGitHub()
    fake.issues = [
        issue(1, 7, user=ME, created=NOW - timedelta(days=3000), updated=NOW - timedelta(days=2000),
              streams={"pr"}, pr=True),
        issue(2, 8, user=FRIEND, created=NOW - timedelta(days=10), updated=NOW - timedelta(days=1),
              streams={"issue"}, body="@zachlatta ping"),
        issue(3, 9, user=FRIEND, created=NOW - timedelta(days=400), updated=NOW - timedelta(days=300),
              streams={"pr", "reviewed"}, pr=True, repo="other/lib"),
    ]
    fake.commits = [commit("a1", NOW - timedelta(days=5)), commit("a2", NOW - timedelta(days=4000))]
    fake.events = [
        {"id": "e1", "type": "WatchEvent", "actor": ME, "repo": {"name": "o/cool"}, "created_at": ts(NOW), "public": True},
    ]
    fake.threads = {
        "org/app#7:issues/comments": [
            {"id": 100, "user": FRIEND, "body": "looks good", "created_at": ts(NOW - timedelta(days=2999))},
        ],
        "org/app#7:pulls/reviews": [
            {"id": 200, "user": FRIEND, "body": "", "state": "APPROVED", "submitted_at": ts(NOW - timedelta(days=2999))},
        ],
        "org/app#7:pulls/comments": [],
        "org/app#8:issues/comments": [
            {"id": 101, "user": ME, "body": "on it", "created_at": ts(NOW - timedelta(days=9))},
        ],
        "other/lib#9:issues/comments": [],
        "other/lib#9:pulls/reviews": [
            {"id": 201, "user": ME, "body": "nit", "state": "CHANGES_REQUESTED", "submitted_at": ts(NOW - timedelta(days=399))},
        ],
        "other/lib#9:pulls/comments": [
            {"id": 300, "user": ME, "body": "rename", "path": "a.py", "created_at": ts(NOW - timedelta(days=399))},
        ],
    }
    return fake


def test_a_first_run_backfills_all_history_and_every_thread(warehouse) -> None:
    fake = seeded()
    summary = run(warehouse, fake)
    assert not summary.failures and not summary.budget_exhausted

    issues = warehouse._query("SELECT issue_id, is_pull_request, thread_status FROM @github_issues ORDER BY issue_id")
    assert issues == [("1", 1, "ok"), ("2", 0, "ok"), ("3", 1, "ok")]
    commits = warehouse._query("SELECT sha FROM @github_commits ORDER BY sha")
    assert commits == [("a1",), ("a2",)]  # the 11-year-old commit came through the backfill
    comments = warehouse._query("SELECT comment_kind, comment_id, author_login FROM @github_comments ORDER BY comment_id")
    assert comments == [
        ("issue_comment", "100", "a-friend"),
        ("issue_comment", "101", ACCOUNT),
        ("review", "200", "a-friend"),
        ("review", "201", ACCOUNT),
        ("review_comment", "300", ACCOUNT),
    ]
    assert warehouse._query("SELECT event_id FROM @github_events") == [("e1",)]

    state = warehouse.load_github_sync_state(account=ACCOUNT)
    for stream in ("issues_involved", "prs_involved", "prs_reviewed", "commits_authored"):
        row = state[f"{stream}@proxy"]
        assert row["status"] == "ok"
        assert row["backfill_completed_at"] > datetime(1971, 1, 1, tzinfo=UTC), stream
        assert row["incremental_watermark_at"] == NOW
    assert state["threads@all"]["status"] == "ok"


def test_the_events_feed_records_githubs_own_newest_event(warehouse) -> None:
    """C11: page one of the newest-first feed is what the detector compares with."""
    run(warehouse, seeded())
    rows = warehouse._query(
        "SELECT pipeline, scope, upstream_newest_id, upstream_newest_at FROM @source_upstream_observations"
    )
    assert rows == [("github", f"{ACCOUNT}/proxy", "e1", NOW)]


def test_a_later_run_reads_only_what_moved(warehouse) -> None:
    fake = seeded()
    run(warehouse, fake)
    later = NOW + timedelta(minutes=15)
    fake.searches.clear()
    # A friend replies on his old PR: the issue's updated_at moves and the
    # reply is the only new comment.
    fake.issues[0]["updated_at"] = ts(later - timedelta(minutes=5))
    fake.threads["org/app#7:issues/comments"].append(
        {"id": 102, "user": FRIEND, "body": "any update?", "created_at": ts(later - timedelta(minutes=5))}
    )
    summary = run(warehouse, fake, now=later)
    assert summary.threads_read == 1
    # No backfill search ran again: every stream is complete.
    assert all(":>=" in q for q, _ in fake.searches)
    assert warehouse._query("SELECT count(*) FROM @github_comments WHERE comment_id = '102'") == [(1,)]


def test_a_window_over_the_result_cap_is_split_until_every_item_is_reachable(warehouse, monkeypatch) -> None:
    monkeypatch.setattr(github_sync, "SEARCH_RESULT_CAP", 2)
    fake = FakeGitHub()
    fake.commits = [commit(f"c{i}", NOW - timedelta(days=1, hours=i * 3)) for i in range(7)]
    run(warehouse, fake)
    assert warehouse._query("SELECT count(*) FROM @github_commits") == [(7,)]
    backfill = [(q, n) for q, n in fake.searches if "author-date:" in q]
    assert any(n > 2 for _q, n in backfill)  # it did hit the cap...
    assert max(n for _q, n in backfill[-5:]) <= 2  # ...and split until it held


def test_a_rejected_token_is_action_required_and_another_credential_carries_on(warehouse) -> None:
    fake = seeded()
    good = GitHubCredential.proxy("k", base_url="https://proxy.example.test/gh")
    bad = GitHubCredential.token("dead", base_url="https://api.example.test")

    budget = RequestBudget(max_requests=2000, max_seconds=600)
    rejecting = FakeGitHub()
    rejecting.status = 401
    clients = [
        GitHubClient(bad, budget=budget, session=rejecting.session(), sleep=lambda _s: None),
        GitHubClient(good, budget=budget, session=fake.session(), sleep=lambda _s: None),
    ]
    summary = GitHubSyncRunner(warehouse=warehouse, clients=clients, account=ACCOUNT, budget=budget, now=lambda: NOW).sync()
    state = warehouse.load_github_sync_state(account=ACCOUNT)
    assert state[f"events@{bad.scope}"]["status"] == "action_required"
    assert "rejected" in state[f"events@{bad.scope}"]["error"]
    assert state["events@proxy"]["status"] == "ok"
    assert summary.comments == 5
    assert warehouse._query("SELECT count(*) FROM @github_issues") == [(3,)]


def test_a_spent_budget_stops_cleanly_and_the_next_run_resumes(warehouse) -> None:
    fake = seeded()
    run(warehouse, fake, max_requests=8)
    # Eight requests cannot hold the backfill: part of history waits.
    assert warehouse._query("SELECT count(*) FROM @github_comments")[0][0] < 5
    for _ in range(20):
        summary = run(warehouse, fake, max_requests=40)
        done = summary.backfill_complete and all(summary.backfill_complete.values())
        if done and not summary.budget_exhausted and summary.threads_remaining == 0:
            break
    assert warehouse._query("SELECT count(*) FROM @github_comments") == [(5,)]
    assert warehouse._query("SELECT count(*) FROM @github_commits") == [(2,)]


def test_a_thread_no_credential_can_see_is_marked_not_retried(warehouse) -> None:
    fake = seeded()
    fake.hidden_repos = {"other/lib"}
    run(warehouse, fake)
    assert warehouse._query("SELECT thread_status FROM @github_issues WHERE issue_id = '3'") == [("not_found",)]
    assert warehouse.github_threads_due(account=ACCOUNT, limit=10) == []


def test_a_slow_backfill_leaves_the_threads_their_share_of_the_time(warehouse) -> None:
    """Each request costs 10 s of a 100 s run: backfill must stop at 60% of the
    time, not run into the deadline with the thread walk never started."""
    fake = seeded()
    clock = [0.0]
    budget = RequestBudget(max_requests=10_000, max_seconds=100, clock=lambda: clock[0])
    session = fake.session()

    class SlowSession:
        def get(self, *args, **kwargs):
            clock[0] += 10.0
            return session.get(*args, **kwargs)

    client = GitHubClient(
        GitHubCredential.proxy("k", base_url="https://proxy.example.test/gh"),
        budget=budget, session=SlowSession(), sleep=lambda _s: None, clock=lambda: clock[0],
    )
    summary = GitHubSyncRunner(warehouse=warehouse, clients=[client], account=ACCOUNT, budget=budget, now=lambda: NOW).sync()
    read = warehouse._query("SELECT count(*) FROM @github_issues WHERE thread_synced_at > '1971-01-01'")[0][0]
    assert read >= 1
    assert summary.threads_read == read


# --- a window is done only when it holds every row GitHub counted ---------------


def _commit_state(wh) -> dict:
    return wh.load_github_sync_state(account=ACCOUNT)["commits_authored@proxy"]


def _commit_count(wh) -> int:
    return wh._query("SELECT count(*) FROM @github_commits")[0][0]


def _github_health(wh, fake, *, now=None, max_requests=2000) -> tuple:
    """The github row of marts_ops.pipeline_health after one more, clean, run:
    an ordinary run must not paint a recorded shortfall green."""
    run(wh, fake, now=now or datetime.now(tz=UTC), max_requests=max_requests)
    wh.ensure_pipeline_health_tables()
    PipelineHealthCollector(warehouse=wh).run()
    return wh._query(
        "SELECT status, state_error_rows, state_attention_rows, last_error"
        " FROM @marts_pipeline_health WHERE pipeline = 'github'"
    )[0]


def _copies(sha: str, when: datetime, count: int) -> list[dict]:
    """One commit found in many repositories: the same date every time."""
    return [commit(sha, when, repo=f"example/copy-{n}") for n in range(count)]


def test_equal_dates_shuffled_between_pages_lose_no_commit(warehouse) -> None:
    fake = FakeGitHub()
    fake.shuffle_ties = True
    for n in range(5):
        fake.commits += _copies(f"sha{n}", NOW - timedelta(days=9, hours=n), 60)
    summary = run(warehouse, fake)
    assert _commit_count(warehouse) == 300
    assert summary.backfill_complete["commits_authored@proxy"] is True
    assert _commit_state(warehouse)["status"] == "ok"


def test_equal_dates_shuffled_in_one_second_are_read_again_until_all_are_found(warehouse) -> None:
    """No date window can split one second, so the other sort order fills the gap."""
    fake = FakeGitHub()
    fake.shuffle_ties = True
    fake.commits = _copies("sha", NOW - timedelta(days=9), 110)
    run(warehouse, fake)
    assert _commit_count(warehouse) == 110


def test_a_search_that_timed_out_is_read_again(warehouse) -> None:
    fake = FakeGitHub()
    when = NOW - timedelta(days=9)
    fake.commits = [commit("kept", when - timedelta(hours=1)), commit("late", when)]
    fake.times_out = {ts(when): 1}
    summary = run(warehouse, fake)
    assert _commit_count(warehouse) == 2
    assert summary.backfill_complete["commits_authored@proxy"] is True


def test_a_window_that_always_times_out_is_recorded_as_short_not_complete(warehouse) -> None:
    fake = FakeGitHub()
    when = NOW - timedelta(days=9)
    fake.commits = [commit("kept", when - timedelta(hours=1)), commit("never", when), commit("old", NOW - timedelta(days=4000))]
    fake.times_out = {ts(when): 10_000}
    summary = run(warehouse, fake)
    backfill = [q for q, _n in fake.searches if "author-date:" in q]
    assert len(backfill) < 60  # a limited number of tries...
    assert warehouse._query("SELECT sha FROM @github_commits ORDER BY sha") == [("kept",), ("old",)]  # ...then the walk goes on
    assert summary.backfill_complete["commits_authored@proxy"] is False
    state = _commit_state(warehouse)
    assert (state["status"], state["backfill_short_windows"]) == ("partial", 1)
    status, errors, attention, last_error = _github_health(warehouse, fake)
    assert (status, errors, attention) == ("attention", 0, 1)
    assert "1 window" in last_error


def test_more_than_a_thousand_commits_in_one_hour_are_all_read(warehouse) -> None:
    fake = FakeGitHub()
    hour = (NOW - timedelta(days=9)).replace(minute=0)
    fake.commits = [commit(f"sha{n}", hour + timedelta(seconds=3 * n)) for n in range(1050)]
    run(warehouse, fake)
    assert _commit_count(warehouse) == 1050
    assert _commit_state(warehouse)["status"] == "ok"


def test_more_than_a_thousand_commits_in_one_second_are_reported_short(warehouse) -> None:
    fake = FakeGitHub()
    fake.commits = _copies("sha", NOW - timedelta(days=9), 1200)
    summary = run(warehouse, fake)
    assert _commit_count(warehouse) == 1000
    assert summary.backfill_complete["commits_authored@proxy"] is False
    state = _commit_state(warehouse)
    assert (state["status"], state["backfill_short_windows"], state["backfill_missing_items"]) == ("partial", 1, 200)
    status, errors, attention, last_error = _github_health(warehouse, fake)
    assert (status, errors, attention) == ("attention", 0, 1)
    assert "200" in last_error


def _held(wh, commits: list[dict]) -> None:
    """Commits earlier searches brought, beyond what one search can list."""
    wh.upsert_github_commits([commit_row(ACCOUNT, c, now=NOW - timedelta(days=1)) for c in commits])


HELD_TEXT = "1 one-second window over GitHub's search cap compared by the rows PDW holds"


def test_a_second_over_the_cap_is_complete_when_pdw_holds_every_row(warehouse) -> None:
    fake = FakeGitHub()
    when = NOW - timedelta(days=9)
    fake.commits = _copies("sha", when, 1200)
    # The rest of that second, and one more that GitHub no longer shows.
    _held(warehouse, [*fake.commits[1000:], commit("gone", when)])
    summary = run(warehouse, fake)
    assert summary.backfill_complete["commits_authored@proxy"] is True
    state = _commit_state(warehouse)
    assert (state["status"], state["backfill_short_windows"], state["backfill_missing_items"]) == ("ok", 0, 0)
    assert HELD_TEXT in state["error"] and "no longer shows" in state["error"]
    # A remark, not an alarm, and it stays through the ordinary runs after it.
    _status, errors, attention, last_error = _github_health(warehouse, fake)
    assert (errors, attention, last_error or "") == (0, 0, "")
    assert HELD_TEXT in _commit_state(warehouse)["error"]


def test_a_second_over_the_cap_is_short_by_what_pdw_does_not_hold(warehouse) -> None:
    fake = FakeGitHub()
    when = NOW - timedelta(days=9)
    fake.commits = _copies("sha", when, 1200)
    _held(
        warehouse,
        [
            *fake.commits[1000:1070],
            # Not this search's: other seconds, a private copy, another author.
            commit("before", when - timedelta(seconds=1)),
            commit("after", when + timedelta(seconds=1)),
            {**commit("private", when), "repository": {"full_name": "example/secret", "private": True}},
            {**commit("theirs", when), "author": FRIEND},
        ],
    )
    summary = run(warehouse, fake)
    assert summary.backfill_complete["commits_authored@proxy"] is False
    state = _commit_state(warehouse)
    assert (state["status"], state["backfill_short_windows"], state["backfill_missing_items"]) == ("partial", 1, 130)
    status, _errors, attention, last_error = _github_health(warehouse, fake)
    assert (status, attention) == ("attention", 1)
    assert "130 rows missing" in last_error and HELD_TEXT in last_error


@pytest.mark.parametrize(("tokens", "missing"), [(1, 199), (2, 200)])
def test_private_rows_count_only_for_the_one_token_that_can_have_found_them(warehouse, tokens, missing) -> None:
    fake = FakeGitHub()
    when = NOW - timedelta(days=9)
    fake.commits = _copies("sha", when, 1200)
    _held(warehouse, [{**commit("private", when), "repository": {"full_name": "example/secret", "private": True}}])
    credentials = [GitHubCredential.token(f"t{n}", base_url="https://api.example.test/gh") for n in range(tokens)]
    run(warehouse, fake, credentials=credentials)
    state = warehouse.load_github_sync_state(account=ACCOUNT)[f"commits_authored@{credentials[0].scope}"]
    assert state["backfill_missing_items"] == missing


@pytest.mark.parametrize("spread", [timedelta(0), timedelta(seconds=30)], ids=["one-second", "wider"])
def test_an_ordinary_short_window_is_never_excused_by_held_rows(warehouse, spread) -> None:
    """Under the cap GitHub can list every row, so a search that does not is short."""
    fake = FakeGitHub()
    when = NOW - timedelta(days=9)
    fake.commits = [commit("one", when), commit("two", when + spread)]
    _held(warehouse, [commit(f"held{n}", when) for n in range(5)])
    fake.distort = lambda q, _p, body: body.update(total_count=body["total_count"] + 1) if (
        " author-date:" in q and body["total_count"]
    ) else None
    run(warehouse, fake)
    state = _commit_state(warehouse)
    assert state["status"] == "partial"
    assert state["backfill_short_windows"] >= 1 and state["backfill_held_windows"] == 0
    assert "compared by the rows PDW holds" not in state["error"]


def test_a_repeat_walk_clears_a_second_that_was_recorded_short_before(warehouse) -> None:
    fake = FakeGitHub()
    fake.commits = _copies("sha", NOW - timedelta(days=9), 1200)
    run(warehouse, fake)
    assert _commit_state(warehouse)["status"] == "partial"
    _held(warehouse, fake.commits[1000:])
    # Holding the rows is not enough: only a walk reads the second again.
    run(warehouse, fake, now=NOW + timedelta(days=29))
    assert _commit_state(warehouse)["status"] == "partial"
    run(warehouse, fake, now=NOW + timedelta(days=30))
    state = _commit_state(warehouse)
    assert (state["status"], state["backfill_short_windows"]) == ("ok", 0)


def test_a_window_whose_retries_outlast_a_run_does_not_stop_the_walk(warehouse) -> None:
    fake = FakeGitHub()
    fake.commits = [*_copies("sha", NOW - timedelta(days=9), 1200), commit("old", NOW - timedelta(days=4000))]
    # A run's backfill share is 30 requests; splitting to that one second and
    # reading it four times takes more than twice as many.
    for n in range(12):
        summary = run(warehouse, fake, now=NOW + timedelta(minutes=15 * n), max_requests=50)
        if _commit_state(warehouse)["backfill_completed_at"] > datetime(1971, 1, 1, tzinfo=UTC):
            break
    assert ("old",) in warehouse._query("SELECT sha FROM @github_commits")
    assert summary.backfill_complete["commits_authored@proxy"] is False
    state = _commit_state(warehouse)
    assert (state["backfill_short_windows"], state["backfill_missing_items"]) == (1, 200)


def test_commit_history_is_walked_again_once_without_starving_new_items_or_threads(warehouse) -> None:
    fake = seeded()
    run(warehouse, fake)
    # As the first walk left it: finished, with a commit it never stored.
    state = _commit_state(warehouse)
    warehouse.save_github_sync_state({k: v for k, v in state.items() if k != "backfill_version"})
    fake.commits.append(commit("missed", NOW - timedelta(days=3990)))

    later = NOW + timedelta(minutes=15)
    fake.commits.append(commit("new", later - timedelta(minutes=5)))
    fake.issues[0]["updated_at"] = ts(later - timedelta(minutes=5))
    fake.threads["org/app#7:issues/comments"].append(
        {"id": 102, "user": FRIEND, "body": "any update?", "created_at": ts(later - timedelta(minutes=5))}
    )
    fake.searches.clear()
    # Too few requests for the whole walk: the first run still reads what is new.
    first = run(warehouse, fake, now=later, max_requests=15)
    stored = {row[0] for row in warehouse._query("SELECT sha FROM @github_commits")}
    assert "new" in stored and "missed" not in stored
    assert first.threads_read == 1
    assert first.backfill_complete["commits_authored@proxy"] is False

    for n in range(2, 12):
        summary = run(warehouse, fake, now=NOW + timedelta(minutes=15 * n), max_requests=15)
        if summary.backfill_complete["commits_authored@proxy"]:
            break
    assert ("missed",) in warehouse._query("SELECT sha FROM @github_commits")
    # Only the commits were walked again.
    assert not [q for q, _n in fake.searches if " created:" in q]
    # Once: the next run searches no history.
    fake.searches.clear()
    run(warehouse, fake, now=NOW + timedelta(hours=4))
    assert all(":>=" in q for q, _n in fake.searches)


# --- the search for new items: the watermark never passes a short read ----------


def _timed_out(query, page, body) -> None:
    body.update(total_count=0, incomplete_results=True, items=[])


def _counted_but_empty(query, page, body) -> None:
    body.update(items=[])


def _repeats_a_row(query, page, body) -> None:
    """Page two opens with page one's last row in place of its own first."""
    if page == 1:
        _repeats_a_row.last = body["items"][-1:]
    elif body["items"]:
        body["items"] = _repeats_a_row.last + body["items"][1:]


def _only(marker, distort):
    return lambda query, page, body: distort(query, page, body) if marker in query and ":>=" in query else None


@pytest.mark.parametrize("distort", [_timed_out, _counted_but_empty, _repeats_a_row])
def test_a_short_search_for_new_commits_is_noticed_and_read_again(warehouse, distort) -> None:
    fake = FakeGitHub()
    run(warehouse, fake)
    fake.commits = [commit(f"new{n}", NOW + timedelta(seconds=n)) for n in range(150)]
    fake.distort = _only("committer-date", distort)
    run(warehouse, fake, now=NOW + timedelta(minutes=15))
    assert _commit_count(warehouse) < 150
    state = _commit_state(warehouse)
    assert (state["status"], state["incremental_watermark_at"]) == ("partial", NOW)
    status, errors, attention, last_error = _github_health(warehouse, fake)
    assert (status, errors, attention) == ("attention", 0, 1)
    assert "new items" in last_error

    # GitHub answers in full again, long after the hour of overlap has passed.
    fake.distort = None
    later = datetime.now(tz=UTC) + timedelta(hours=3)
    run(warehouse, fake, now=later)
    assert _commit_count(warehouse) == 150
    state = _commit_state(warehouse)
    assert (state["status"], state["error"], state["incremental_watermark_at"]) == ("ok", "", later)


def test_a_short_search_for_new_issues_is_read_again_and_leaves_other_streams_alone(warehouse) -> None:
    fake = FakeGitHub()
    run(warehouse, fake)
    when = NOW + timedelta(minutes=5)
    fake.issues = [issue(1, 7, user=FRIEND, created=when, updated=when, streams={"issue"})]
    fake.threads = {"org/app#7:issues/comments": []}
    fake.distort = _only("is:issue", _timed_out)
    run(warehouse, fake, now=NOW + timedelta(minutes=15))
    state = warehouse.load_github_sync_state(account=ACCOUNT)
    assert state["issues_involved@proxy"]["status"] == "partial"
    assert state["prs_involved@proxy"]["status"] == "ok"
    fake.distort = None
    run(warehouse, fake, now=NOW + timedelta(hours=3))
    assert warehouse._query("SELECT issue_id FROM @github_issues") == [("1",)]
    assert warehouse.load_github_sync_state(account=ACCOUNT)["issues_involved@proxy"]["status"] == "ok"


def test_a_search_that_stays_short_is_passed_after_a_limit_and_stays_recorded(warehouse, monkeypatch) -> None:
    monkeypatch.setattr(github_sync, "MAX_INCREMENTAL_SHORT_READS", 3, raising=False)
    fake = FakeGitHub()
    run(warehouse, fake)
    fake.commits = [commit("lost", NOW + timedelta(minutes=5))]
    fake.distort = _only("committer-date", _counted_but_empty)
    for n in range(1, 4):
        now = NOW + timedelta(hours=3 * n)
        run(warehouse, fake, now=now)
        held = _commit_state(warehouse)["incremental_watermark_at"] == NOW
        assert held is (n < 3)
    # Passed, so the stream goes on; the row it never got stays on record.
    fake.distort = None
    fake.commits.append(commit("next", now + timedelta(minutes=5)))
    run(warehouse, fake, now=now + timedelta(minutes=15))
    assert warehouse._query("SELECT sha FROM @github_commits") == [("next",)]
    state = _commit_state(warehouse)
    assert (state["status"], state["backfill_short_windows"], state["backfill_missing_items"]) == ("partial", 1, 1)
    assert "1 rows missing" in state["error"]
    # The next walk of the history finds it, and clears the record.
    run(warehouse, fake, now=NOW + timedelta(days=30))
    assert ("lost",) in warehouse._query("SELECT sha FROM @github_commits")
    assert _commit_state(warehouse)["status"] == "ok"


def test_a_short_search_and_a_short_history_are_both_reported(warehouse) -> None:
    fake = FakeGitHub()
    fake.commits = _copies("sha", NOW - timedelta(days=9), 1200)
    run(warehouse, fake)
    fake.distort = _only("committer-date", _timed_out)
    run(warehouse, fake, now=NOW + timedelta(minutes=15))
    error = _commit_state(warehouse)["error"]
    assert "history" in error and "200" in error and "new items" in error
    fake.distort = None
    run(warehouse, fake, now=NOW + timedelta(minutes=30))
    state = _commit_state(warehouse)
    assert state["status"] == "partial"
    assert "200" in state["error"] and "new items" not in state["error"]


def test_a_second_over_the_cap_does_not_hold_new_items_silently(warehouse, monkeypatch) -> None:
    """More rows in one second than a search serves: its last row is no progress."""
    monkeypatch.setattr(github_sync, "MAX_INCREMENTAL_SHORT_READS", 2, raising=False)
    fake = FakeGitHub()
    run(warehouse, fake)
    fake.commits = _copies("sha", NOW, 1200)
    run(warehouse, fake, now=NOW + timedelta(minutes=15))
    assert _commit_state(warehouse)["status"] == "partial"
    run(warehouse, fake, now=NOW + timedelta(minutes=30))
    state = _commit_state(warehouse)
    assert state["incremental_watermark_at"] == NOW + timedelta(minutes=30)
    assert state["backfill_missing_items"] == 200


# --- commits that become visible late: the recent sweep and the monthly walk ----


def _shas(wh) -> set[str]:
    return {row[0] for row in wh._query("SELECT sha FROM @github_commits")}


def _walk_searches(fake) -> list[str]:
    return [q for q, _n in fake.searches if " author-date:" in q]


@pytest.mark.parametrize(
    ("late", "authored_before"),
    [
        (timedelta(hours=16), timedelta(0)),
        (timedelta(days=2, hours=12), timedelta(0)),
        (timedelta(days=3), timedelta(0)),
        # Rebased: only its committer date is recent.
        (timedelta(days=3), timedelta(days=40)),
    ],
)
def test_a_commit_visible_up_to_three_days_late_lands_within_a_day(warehouse, late, authored_before) -> None:
    fake = FakeGitHub()
    # Whatever sweep runs at hour 69 has just missed it: the longest wait.
    for hour in (0, 23, 46, 69):
        run(warehouse, fake, now=NOW + timedelta(hours=hour))
    visible = NOW + timedelta(hours=69, minutes=1)
    made = visible - late
    fake.commits.append(commit("late", made, authored=made - authored_before))
    for hour in range(70, 94):
        now = NOW + timedelta(hours=hour)
        run(warehouse, fake, now=now)
        if "late" in _shas(warehouse):
            break
    assert "late" in _shas(warehouse)
    assert now - visible <= timedelta(days=1)


def test_the_recent_sweep_is_daily_and_covers_commits_only(warehouse) -> None:
    fake = seeded()
    run(warehouse, fake)
    fake.searches.clear()
    for quarter in range(1, 4 * 24):
        run(warehouse, fake, now=NOW + timedelta(minutes=15 * quarter))
    sweeps = [q for q, _n in fake.searches if ":>=" not in q]
    assert len(sweeps) == 1
    assert "committer-date:" in sweeps[0]


def test_over_a_thousand_recent_commits_delay_neither_a_new_one_nor_a_late_one(warehouse) -> None:
    fake = FakeGitHub()
    run(warehouse, fake)
    # A copy of a repository appears: 1,100 commits of the last three days.
    first = NOW - timedelta(days=2)
    fake.commits = [commit(f"copy{n}", first + timedelta(minutes=2 * n)) for n in range(1100)]
    fake.commits.append(commit("new", NOW + timedelta(minutes=10)))
    run(warehouse, fake, now=NOW + timedelta(minutes=15))
    assert "new" in _shas(warehouse)
    state = _commit_state(warehouse)
    assert (state["status"], state["incremental_watermark_at"]) == ("ok", NOW + timedelta(minutes=15))

    day = NOW + timedelta(days=1)
    fake.commits.append(commit("newer", day - timedelta(minutes=5)))
    run(warehouse, fake, now=day)
    assert _commit_count(warehouse) == 1102
    state = _commit_state(warehouse)
    assert (state["status"], state["incremental_watermark_at"]) == ("ok", day)


def test_a_recent_sweep_cut_short_goes_on_in_the_next_run(warehouse) -> None:
    fake = FakeGitHub()
    run(warehouse, fake)
    fake.commits = [commit(f"copy{n}", NOW - timedelta(days=2) + timedelta(minutes=2 * n)) for n in range(1100)]
    # A day later with room for a handful of requests a run.
    for n in range(12):
        run(warehouse, fake, now=NOW + timedelta(days=1, minutes=15 * n), max_requests=15)
        if n == 0:
            assert _commit_count(warehouse) < 1100
    assert _commit_count(warehouse) == 1100


def test_a_sweep_that_comes_back_short_shows_until_a_clean_one(warehouse) -> None:
    fake = FakeGitHub()
    now = datetime.now(tz=UTC)
    fake.distort = lambda q, _p, body: body.update(incomplete_results=True) if " committer-date:2" in q else None
    run(warehouse, fake, now=now - timedelta(days=1))
    status, _errors, attention, last_error = _github_health(warehouse, fake, now=now - timedelta(hours=2))
    assert (status, attention) == ("attention", 1)
    assert "commits_recent" in last_error
    fake.distort = None
    assert _github_health(warehouse, fake, now=now)[0] == "ok"


def test_the_full_walk_repeats_thirty_days_after_the_last_one_completed(warehouse) -> None:
    fake = FakeGitHub()
    # The first walk needs several runs; the thirty days count from its end.
    for n in range(10):
        completed = NOW + timedelta(minutes=15 * n)
        if run(warehouse, fake, now=completed, max_requests=15).backfill_complete["commits_authored@proxy"]:
            break
    assert completed > NOW
    fake.commits = [commit("copied", NOW - timedelta(days=2000), repo="example/copy")]
    fake.searches.clear()
    for early in (timedelta(days=29), timedelta(days=30) - timedelta(minutes=1)):
        run(warehouse, fake, now=completed + early)
    assert not _walk_searches(fake)
    run(warehouse, fake, now=completed + timedelta(days=30))
    assert _shas(warehouse) == {"copied"}
    assert not [q for q, _n in fake.searches if " created:" in q]  # commits only
    # And thirty days from that one, not sooner.
    fake.searches.clear()
    run(warehouse, fake, now=completed + timedelta(days=59))
    assert not _walk_searches(fake)
    run(warehouse, fake, now=completed + timedelta(days=60))
    assert _walk_searches(fake)


def test_a_repeat_walk_resumes_and_leaves_the_last_result_standing(warehouse) -> None:
    fake = FakeGitHub()
    now = datetime.now(tz=UTC)
    began = now - timedelta(days=30, hours=1)
    fake.commits = _copies("sha", NOW - timedelta(days=400), 1200)
    run(warehouse, fake, now=began)
    before = _commit_state(warehouse)
    assert (before["status"], before["backfill_missing_items"]) == ("partial", 200)

    # GitHub now serves them all, in dates a search can split, and one older copy.
    fake.commits = _copies("sha", NOW - timedelta(days=400), 50)
    fake.commits.append(commit("copied", NOW - timedelta(days=5000), repo="example/copy"))
    fake.searches.clear()
    runs = 0
    while "copied" not in _shas(warehouse):
        # Each run is a new process: only the saved row carries over.
        summary = run(warehouse, fake, now=now - timedelta(minutes=30 - runs), max_requests=15)
        runs += 1
        assert runs < 12
        state = _commit_state(warehouse)
        if state["backfill_completed_at"] == before["backfill_completed_at"]:
            # Under way: the last walk's verdict stands, shortfall and all.
            assert "200 rows missing" in state["error"]
            status, _errors, attention, last_error = _github_health(warehouse, fake, now=now, max_requests=5)
            assert (status, attention) == ("attention", 1)
            assert "200 rows missing" in last_error
    assert runs > 1
    walked = _walk_searches(fake)
    assert len(walked) == len(set(walked))  # no window read twice: it never started over
    for _ in range(12):
        summary = run(warehouse, fake, now=now, max_requests=15)
    assert summary.backfill_complete["commits_authored@proxy"] is True
    state = _commit_state(warehouse)
    assert (state["status"], state["error"], state["backfill_missing_items"]) == ("ok", "", 0)
    assert _github_health(warehouse, fake, now=now)[1:] == (0, 0, None)


def test_a_repeat_walk_does_not_make_a_complete_history_look_incomplete(warehouse) -> None:
    fake = FakeGitHub()
    now = datetime.now(tz=UTC)
    run(warehouse, fake, now=now - timedelta(days=31))
    fake.commits = _copies("sha", NOW - timedelta(days=400), 1200)
    fake.searches.clear()
    seen_running = 0
    for n in range(40):
        summary = run(warehouse, fake, now=now - timedelta(minutes=60 - n), max_requests=30)
        state = _commit_state(warehouse)
        if state["status"] == "partial":
            break
        seen_running += 1
        assert summary.backfill_complete["commits_authored@proxy"] is True
        assert (state["status"], state["error"]) == ("ok", "")
        assert state["backfill_completed_at"] == now - timedelta(days=31)
    assert seen_running and _walk_searches(fake)
    # Finished short: the new walk's own shortfall replaces the old, clean, result.
    assert (state["backfill_short_windows"], state["backfill_missing_items"]) == (1, 200)
    assert state["backfill_completed_at"] > now - timedelta(days=1)


def test_new_items_given_up_during_a_repeat_walk_outlive_it(warehouse, monkeypatch) -> None:
    """The walk began before them, so its clean end says nothing about them."""
    monkeypatch.setattr(github_sync, "MAX_INCREMENTAL_SHORT_READS", 1)
    fake = FakeGitHub()
    run(warehouse, fake)
    month = NOW + timedelta(days=30)
    run(warehouse, fake, now=month, max_requests=15)
    fake.commits = [commit("lost", month + timedelta(minutes=5))]
    fake.distort = _only("committer-date", _counted_but_empty)
    run(warehouse, fake, now=month + timedelta(minutes=15), max_requests=15)
    fake.distort = None
    for n in range(2, 14):
        run(warehouse, fake, now=month + timedelta(minutes=15 * n), max_requests=15)
    state = _commit_state(warehouse)
    assert state["backfill_completed_at"] > month
    assert (state["status"], state["backfill_short_windows"], state["backfill_missing_items"]) == ("partial", 1, 1)


def test_a_state_row_from_the_first_release_walks_once_then_waits_thirty_days(warehouse) -> None:
    fake = FakeGitHub()
    # The table as first released, holding a finished walk.
    first_release = (
        "account", "stream", "credential_scope", "status", "error", "last_success_at", "backfill_cursor_at",
        "backfill_span_seconds", "backfill_completed_at", "incremental_watermark_at", "items_seen", "updated_at",
        "sync_version",
    )
    for column in GITHUB_SYNC_STATE_COLUMNS:
        if column not in first_release:
            warehouse._command(f"ALTER TABLE @github_sync_state DROP COLUMN {column}")
    warehouse._command(
        "INSERT INTO @github_sync_state (account, stream, credential_scope, status, error, last_success_at,"
        " backfill_cursor_at, backfill_span_seconds, backfill_completed_at, incremental_watermark_at, items_seen,"
        " updated_at, sync_version) VALUES (%s, 'commits_authored@proxy', 'proxy', 'ok', '', %s,"
        " '2008-01-01 00:00:00+00', 126144000, %s, %s, 7, %s, 1)",
        (ACCOUNT, NOW, NOW - timedelta(days=2), NOW, NOW),
    )
    fake.commits = [commit("missed", NOW - timedelta(days=3990))]
    upgraded = PostgresWarehouse(os.environ["POSTGRES_DATABASE_URL"], schema=warehouse._schema)
    try:
        done = NOW + timedelta(minutes=15)
        run(upgraded, fake, now=done)
        assert _shas(upgraded) == {"missed"}
        assert _commit_state(upgraded)["backfill_completed_at"] == done
        assert _commit_state(upgraded)["items_seen"] > 7
        fake.searches.clear()
        run(upgraded, fake, now=done + timedelta(days=29))
        assert not _walk_searches(fake)
        run(upgraded, fake, now=done + timedelta(days=30))
        assert _walk_searches(fake)
    finally:
        upgraded.close()
