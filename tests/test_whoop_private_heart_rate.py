from __future__ import annotations

import random
from datetime import UTC, datetime, timedelta

import pytest

from personal_data_warehouse.config import load_settings
from personal_data_warehouse.whoop_private_api import (
    WhoopPrivateAuthError,
    WhoopPrivateClient,
    WhoopPrivateRateLimitedError,
    WhoopPrivateSession,
    WhoopPrivateTokenExpiringError,
)
from personal_data_warehouse.whoop_private_heart_rate import assemble_second_series, whole_seconds
from personal_data_warehouse.whoop_private_sync import WhoopPrivateSyncRunner
from tests.conftest import cleanup_test_warehouse, open_test_warehouse
from tests.test_whoop_private_sync import (
    ACCOUNT,
    FakeWhoopPrivateClient,
    FakeWhoopPrivateWarehouse,
    NullLogger,
    _session_row,
    _settings,
)
from tests.test_whoop_private_warehouse import _postgres_url
from tests.warehouse_setup import provision_every_table

HOUR = 3_600_000


class FakeMetricsService:
    """``step=6`` as WHOOP serves it: each time the first sample at least 6.000 s on."""

    def __init__(self, stored: dict[int, int]) -> None:
        self.stored = stored
        self.calls: list[tuple[int, int]] = []

    def __call__(self, start: int, end: int) -> dict[int, int]:
        self.calls.append((start, end))
        grid, due = {}, start
        for at in sorted(self.stored):
            if due <= at < end:
                grid[at] = self.stored[at]
                due = at + 6_000
        return grid


def made_up_series(*, ticks: int = 0, seconds: int = 3_600) -> dict[int, int]:
    """Made-up beats a second apart, on a clock that moves 10 ms at ``ticks`` moments."""
    rng = random.Random(7)
    moved = set(rng.sample(range(1, seconds), ticks))
    stored, phase = {}, 500
    for second in range(seconds):
        if second in moved:
            phase += rng.choice((-10, 10))
        stored[second * 1_000 + phase] = 60 + rng.randrange(90)
    return stored


def assemble(stored: dict[int, int], *, max_requests: int = 60):
    service = FakeMetricsService(stored)
    return service, assemble_second_series(service, start_ms=0, end_ms=HOUR, max_requests=max_requests)


def test_six_requests_carry_an_exactly_regular_hour():
    stored = made_up_series()
    service, series = assemble(stored)
    assert series.samples == stored
    assert series.complete
    assert series.requests == len(service.calls) == 6


@pytest.mark.parametrize("ticks", [2, 8, 20])
def test_a_drifting_clock_loses_seconds_to_six_requests_and_none_to_the_repair(ticks):
    stored = made_up_series(ticks=ticks)
    six: dict[int, int] = {}
    service = FakeMetricsService(stored)
    for shift in range(6):
        six.update(service(shift * 1_000, HOUR))
    assert len(six) < len(stored)
    _, series = assemble(stored)
    assert series.samples == stored
    assert series.complete


def test_seconds_whoop_never_stored_stay_missing_and_end_the_walk():
    stored = made_up_series(ticks=8)
    ordered = sorted(stored)
    for index in [400, 401, 402, 1_500, *range(2_000, 2_600), len(ordered) - 1]:
        del stored[ordered[index]]
    _, series = assemble(stored)
    assert series.samples == stored
    assert series.complete


def test_a_zero_is_kept_as_whoops_own_no_reading_marker():
    stored = made_up_series()
    marker = sorted(stored)[100]
    stored[marker] = 0
    _, series = assemble(stored)
    assert series.samples[marker] == 0


@pytest.mark.parametrize("stored", [{}, {at: 0 for at in range(90, HOUR, 1_000)}])
def test_an_hour_without_readings_costs_one_request(stored):
    service, series = assemble(stored)
    assert (series.samples, series.complete, len(service.calls)) == ({}, True, 1)


def test_running_out_of_requests_says_the_hour_is_not_proven():
    stored = made_up_series(ticks=20)
    service, series = assemble(stored, max_requests=7)
    assert len(service.calls) == 7
    assert not series.complete
    assert series.samples.items() <= stored.items()


def test_whole_seconds_moves_a_drifting_neighbour_instead_of_losing_it():
    # 1.990 then 3.000: the clock ticked over the edge, so second 2 looks empty.
    assert whole_seconds({990: 61, 1_990: 62, 3_000: 63, 3_990: 64}) == {0: 61, 1: 62, 2: 63, 3: 64}
    assert whole_seconds({0: 61, 1_000: 62, 1_990: 63, 2_990: 64}) == {0: 61, 1: 62, 2: 63, 3: 64}


# ------------------------------------------------------------- the client ----


class OneAnswer:
    """An HTTP client that records its requests and always answers the same."""

    def __init__(self, status: int, body=None) -> None:
        self.status_code, self.body, self.headers, self.sent = status, body, {}, []

    def request(self, method, url, **kwargs):
        self.sent.append((method, url, kwargs))
        return self

    def json(self):
        return self.body


def client_answering(http: OneAnswer, *, expires_in: timedelta = timedelta(hours=5)) -> WhoopPrivateClient:
    now = datetime(2020, 1, 1, tzinfo=UTC)
    session = WhoopPrivateSession(ACCOUNT, "access-1", "refresh-1", now + expires_in, now + timedelta(days=9))
    return WhoopPrivateClient(session=session, http=http, now=lambda: now)


def test_a_grid_keeps_milliseconds_and_zeros():
    http = OneAnswer(200, {"values": [{"time": 1_500, "data": 61}, {"time": 7_500, "data": 0}]})
    client = client_answering(http)
    assert client.heart_rate_grid(user_id="1", start_ms=1_500, end_ms=9_000) == {1_500: 61, 7_500: 0}
    [(method, _, kwargs)] = http.sent
    assert method == "GET"
    assert (kwargs["params"]["start"], kwargs["params"]["step"]) == ("1970-01-01T00:00:01.500Z", 6)
    assert client.requests_sent_within(300) == 1


@pytest.mark.parametrize(
    ("status", "error"), [(401, WhoopPrivateAuthError), (429, WhoopPrivateRateLimitedError)]
)
def test_a_refused_grid_raises_without_refreshing_the_login(status, error):
    http = OneAnswer(status)
    with pytest.raises(error):
        client_answering(http).heart_rate_grid(user_id="1", start_ms=0, end_ms=1)
    assert [method for method, _, _ in http.sent] == ["GET"]


def test_a_grid_with_a_token_due_for_refresh_sends_nothing():
    http = OneAnswer(200)
    with pytest.raises(WhoopPrivateTokenExpiringError):
        client_answering(http, expires_in=timedelta(minutes=2)).heart_rate_grid(user_id="1", start_ms=0, end_ms=1)
    assert http.sent == []


# ---------------------------------------------------------------- the run ----

#: Just after a quarter-hour tick, like a scheduled run.
START = datetime(2020, 3, 10, 12, 0, 5, tzinfo=UTC)
NEWEST_DUE = datetime(2020, 3, 9, 11, tzinfo=UTC)


class Clock:
    def __init__(self) -> None:
        self.now = START

    def __call__(self) -> datetime:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.now += timedelta(seconds=seconds)


class HourWarehouse(FakeWhoopPrivateWarehouse):
    def __init__(self, hours, **kwargs) -> None:
        super().__init__(
            session=_session_row(access_expires_at=START + timedelta(hours=9), refresh_expires_at=START + timedelta(days=9)),
            earliest_cycle_day=(START - timedelta(days=30)).date(),
            **kwargs,
        )
        self.hours = hours
        self.stored: list[tuple[dict, dict]] = []

    def whoop_private_heart_rate_hours_due(self, *, account, floor, before, limit):
        self.asked = (floor, before)
        done = {hour["hour_at"] for hour, _ in self.stored}
        return [hour for hour in self.hours if hour["hour_at"] not in done][:limit]

    def store_whoop_private_heart_rate_hour(self, *, hour, readings):
        self.stored.append((hour, readings))


class GridClient(FakeWhoopPrivateClient):
    """Serves the same made-up series for every hour; each request takes 0.2 s."""

    def __init__(self, clock: Clock, *, fail_after: int = 10**9, error: Exception | None = None, busy=lambda: 0) -> None:
        super().__init__()
        self.clock, self.fail_after, self.error, self.busy = clock, fail_after, error, busy
        self.sent: list[datetime] = []

    def requests_sent_within(self, seconds):
        return self.busy()

    def heart_rate_grid(self, *, user_id, start_ms, end_ms):
        self.sent.append(self.clock.now)
        self.clock.sleep(0.2)
        if len(self.sent) > self.fail_after:
            raise self.error
        base = start_ms - start_ms % HOUR
        served = FakeMetricsService(made_up_series())(start_ms - base, end_ms - base)
        return {at + base: bpm for at, bpm in served.items()}


def hours_due(count: int, *, strap_seconds: int = 0, six_second_rows: int = 600) -> list[dict]:
    return [
        {
            "hour_at": NEWEST_DUE - timedelta(hours=index),
            "strap_seconds": strap_seconds,
            "six_second_rows": six_second_rows,
        }
        for index in range(count)
    ]


def run(monkeypatch, warehouse, client, clock, *, requests: int = 600):
    settings = _settings(monkeypatch, WHOOP_PRIVATE_HEART_RATE_SECONDS_REQUESTS_PER_RUN=str(requests))
    return WhoopPrivateSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=NullLogger(),
        client_factory=lambda _config, _session: client,
        now=clock,
        sleep=clock.sleep,
    ).sync_all()


def seconds_state(warehouse) -> dict:
    return [row for row in warehouse.state_rows if row["collection"] == "heart_rate_seconds"][-1]


def test_hours_are_stored_newest_first_and_a_later_run_continues(monkeypatch):
    clock = Clock()
    warehouse, client = HourWarehouse(hours_due(5)), GridClient(clock)
    [summary] = run(monkeypatch, warehouse, client, clock, requests=20)
    # Six requests an hour: three whole hours fit in twenty, the fourth is dropped.
    assert [hour["hour_at"] for hour, _ in warehouse.stored] == [NEWEST_DUE - timedelta(hours=n) for n in range(3)]
    hour, readings = warehouse.stored[0]
    assert (hour["seconds"], hour["requests"], hour["complete"], len(readings)) == (3_600, 6, 1, 3_600)
    assert min(readings) == NEWEST_DUE
    assert summary.collections["heart_rate_seconds"] == 3 * 3_600
    assert seconds_state(warehouse)["status"] == "ok"
    assert warehouse.asked[1] <= START + timedelta(minutes=1) - timedelta(hours=24)
    run(monkeypatch, warehouse, client, clock)
    assert len(warehouse.stored) == 5


def test_requests_are_a_second_apart_and_end_before_the_next_tick(monkeypatch):
    clock = Clock()
    client = GridClient(clock)
    run(monkeypatch, HourWarehouse(hours_due(200)), client, clock, requests=10_000)
    gaps = [(after - before).total_seconds() for before, after in zip(client.sent, client.sent[1:])]
    assert min(gaps) >= 0.999
    assert client.sent[-1] < datetime(2020, 3, 10, 12, 13, tzinfo=UTC)


def test_a_busy_regular_sync_makes_the_backfill_wait(monkeypatch):
    clock = Clock()
    free_at = START + timedelta(minutes=3)
    client = GridClient(clock, busy=lambda: 450 if clock.now < free_at else 0)
    run(monkeypatch, HourWarehouse(hours_due(1)), client, clock)
    assert client.sent[0] >= free_at


@pytest.mark.parametrize(
    "refusal", [WhoopPrivateAuthError("HTTP 401"), WhoopPrivateRateLimitedError(retry_after=60)]
)
def test_a_refusal_stops_it_for_hours_and_leaves_the_regular_sync_ok(monkeypatch, refusal):
    clock = Clock()
    warehouse = HourWarehouse(hours_due(5))
    client = GridClient(clock, fail_after=8, error=refusal)
    [summary] = run(monkeypatch, warehouse, client, clock)
    assert (len(client.sent), len(warehouse.stored)) == (9, 1)
    assert not summary.rate_limited and not summary.action_required
    assert seconds_state(warehouse)["status"] == "paused" and seconds_state(warehouse)["error"]
    others = [row for row in warehouse.state_rows if row["collection"] != "heart_rate_seconds"]
    assert {row["status"] for row in others} == {"ok"}
    assert warehouse.rotations == []

    warehouse.state = {(ACCOUNT, "heart_rate_seconds"): seconds_state(warehouse)}
    healthy = GridClient(clock)
    clock.now = START + timedelta(hours=5)
    run(monkeypatch, warehouse, healthy, clock)
    assert healthy.sent == []
    clock.now = START + timedelta(hours=7)
    run(monkeypatch, warehouse, healthy, clock)
    assert len(warehouse.stored) == 5


def test_a_failed_answer_does_not_block_the_hours_behind_it(monkeypatch):
    clock = Clock()
    warehouse = HourWarehouse(hours_due(2))
    run(monkeypatch, warehouse, GridClient(clock, fail_after=2, error=TimeoutError("slow")), clock)
    [(hour, readings)] = warehouse.stored
    assert (hour["complete"], hour["requests"], readings) == (0, 3, {})
    assert (seconds_state(warehouse)["status"], seconds_state(warehouse)["error"]) == ("retrying", "slow")
    warehouse.state = {(ACCOUNT, "heart_rate_seconds"): seconds_state(warehouse)}
    clock.now += timedelta(minutes=15)
    run(monkeypatch, warehouse, GridClient(clock), clock)
    assert [hour["complete"] for hour, _ in warehouse.stored] == [0, 1]
    assert seconds_state(warehouse)["status"] == "ok"


@pytest.mark.parametrize("strap_seconds", [3_541, 3_599])
def test_a_short_gap_in_the_strap_is_asked_for(monkeypatch, strap_seconds):
    clock = Clock()
    warehouse, client = HourWarehouse(hours_due(1, strap_seconds=strap_seconds)), GridClient(clock)
    run(monkeypatch, warehouse, client, clock)
    [(hour, readings)] = warehouse.stored
    assert (len(client.sent), hour["requests"], hour["complete"], len(readings)) == (6, 6, 1, 3_600)


def broken(*_args, **_kwargs):
    raise RuntimeError("lost connection, token access-1")


@pytest.mark.parametrize(
    "method", ["whoop_private_heart_rate_hours_due", "store_whoop_private_heart_rate_hour"]
)
def test_a_database_error_ends_the_backfill_and_not_the_run(monkeypatch, method):
    clock = Clock()
    warehouse, client = HourWarehouse(hours_due(3)), GridClient(clock)
    with monkeypatch.context() as patch:
        patch.setattr(warehouse, method, broken)
        [summary] = run(monkeypatch, warehouse, client, clock)
    # One hour at most was asked for: nothing goes on behind a store that fails.
    assert len(client.sent) == (6 if method.startswith("store") else 0)
    assert (summary.collections["heart_rate_seconds"], warehouse.stored) == (0, [])
    assert not summary.rate_limited and not summary.action_required
    state = seconds_state(warehouse)
    assert (state["status"], state["error"]) == ("retrying", "lost connection, token [redacted]")
    others = [row for row in warehouse.state_rows if row["collection"] != "heart_rate_seconds"]
    assert others and {row["status"] for row in others} == {"ok"}

    # The hour is still due, so the next run starts with it.
    warehouse.state = {(ACCOUNT, "heart_rate_seconds"): state}
    clock.now += timedelta(minutes=15)
    run(monkeypatch, warehouse, client, clock)
    assert [hour["hour_at"] for hour, _ in warehouse.stored] == [NEWEST_DUE - timedelta(hours=n) for n in range(3)]
    assert (seconds_state(warehouse)["status"], seconds_state(warehouse)["error"]) == ("ok", "")


def test_a_database_that_cannot_even_record_the_failure_does_not_fail_the_run(monkeypatch):
    clock = Clock()
    warehouse = HourWarehouse(hours_due(1))
    record = warehouse.insert_whoop_private_sync_state

    def refuse_its_row(**row):
        if row["collection"] == "heart_rate_seconds":
            broken()
        record(**row)

    warehouse.store_whoop_private_heart_rate_hour = broken
    warehouse.insert_whoop_private_sync_state = refuse_its_row
    [summary] = run(monkeypatch, warehouse, GridClient(clock), clock)
    assert summary.collections["heart_rate_seconds"] == 0


def test_an_hour_the_strap_holds_is_judged_without_asking_whoop(monkeypatch):
    clock = Clock()
    warehouse, client = HourWarehouse(hours_due(1, strap_seconds=3_600)), GridClient(clock)
    run(monkeypatch, warehouse, client, clock)
    [(hour, readings)] = warehouse.stored
    assert (hour["requests"], hour["complete"], readings, client.sent) == (0, 1, {}, [])


@pytest.mark.parametrize(("six_second_rows", "complete"), [(0, 1), (600, 0)])
def test_an_empty_answer_is_final_only_when_whoop_never_gave_readings(monkeypatch, six_second_rows, complete):
    clock = Clock()
    warehouse, client = HourWarehouse(hours_due(1, six_second_rows=six_second_rows)), GridClient(clock)
    client.heart_rate_grid = lambda **_: {}
    run(monkeypatch, warehouse, client, clock)
    assert warehouse.stored[0][0]["complete"] == complete


def test_zero_requests_pauses_it(monkeypatch):
    clock = Clock()
    warehouse, client = HourWarehouse(hours_due(1)), GridClient(clock)
    run(monkeypatch, warehouse, client, clock, requests=0)
    assert (warehouse.stored, client.sent) == ([], [])


def test_the_backfill_is_on_by_default(monkeypatch):
    monkeypatch.setenv("WHOOP_PRIVATE_ACCOUNT", ACCOUNT)
    monkeypatch.delenv("WHOOP_PRIVATE_HEART_RATE_SECONDS_REQUESTS_PER_RUN", raising=False)
    settings = load_settings(require_postgres=False, require_gmail=False, require_whoop_private=True)
    assert settings.whoop_private.heart_rate_seconds_requests_per_run == 600


# ----------------------------------------------------------- the warehouse ----


@pytest.fixture
def warehouse():
    wh = open_test_warehouse(_postgres_url())
    try:
        provision_every_table(wh)
        yield wh
    finally:
        cleanup_test_warehouse(wh)


def strap(at: datetime, bpm: int, *, source: str = "ble", device: str = "phone-a") -> dict:
    return {"account": "phone", "device": device, "sample_at": at, "bpm": bpm, "source": source, "sync_version": 1}


def ledger(hour_at: datetime, **values) -> dict:
    row = {"account": ACCOUNT, "hour_at": hour_at, "seconds": 0, "strap_seconds": 0, "requests": 6}
    return {**row, "complete": 1, "fetched_at": START, "sync_version": 1, **values}


def test_due_hours_are_whole_unjudged_and_newest_first(warehouse):
    top = START.replace(minute=0, second=0)
    warehouse.insert_openwhoop_hr_samples(
        [strap(top - timedelta(hours=1) + timedelta(seconds=n), 70) for n in range(3)]
        + [strap(top - timedelta(hours=1) + timedelta(seconds=9), 107, source="ble_v0")]
    )
    for hours_back, values in {
        2: {},
        3: {"complete": 0},
        4: {"complete": 0, "fetched_at": START - timedelta(days=8)},
    }.items():
        warehouse.store_whoop_private_heart_rate_hour(
            hour=ledger(top - timedelta(hours=hours_back), **values), readings={}
        )
    due = warehouse.whoop_private_heart_rate_hours_due(
        account=ACCOUNT, floor=top - timedelta(hours=6), before=START, limit=10
    )
    assert [(top - hour["hour_at"], hour["strap_seconds"]) for hour in due] == [
        (timedelta(hours=1), 3),
        (timedelta(hours=4), 0),
        (timedelta(hours=5), 0),
        (timedelta(hours=6), 0),
    ]


def test_an_hour_stored_twice_keeps_every_second(warehouse):
    at = START.replace(minute=0, second=0)
    warehouse.store_whoop_private_heart_rate_hour(
        hour=ledger(at, seconds=2), readings={at: 60, at + timedelta(seconds=1): 61}
    )
    warehouse.store_whoop_private_heart_rate_hour(hour=ledger(at, seconds=1, sync_version=2), readings={at: 62})
    assert warehouse._query("SELECT sample_at, heart_rate FROM @whoop_private_heart_rate_seconds ORDER BY 1") == [
        (at, 62),
        (at + timedelta(seconds=1), 61),
    ]
    assert warehouse._query("SELECT seconds FROM @whoop_private_heart_rate_second_hours") == [(1,)]


def test_an_hour_that_fails_to_store_leaves_nothing_behind(warehouse):
    at = START.replace(minute=0, second=0)
    with pytest.raises(Exception, match="not-a-number"):
        # The seconds are written first; the ledger row is the one Postgres refuses.
        warehouse.store_whoop_private_heart_rate_hour(
            hour=ledger(at, seconds="not-a-number"), readings={at: 60}
        )
    # Outside the failed transaction again: an aborted one would refuse this read.
    assert warehouse._query("SELECT count(*) FROM @whoop_private_heart_rate_seconds") == [(0,)]
    warehouse.store_whoop_private_heart_rate_hour(hour=ledger(at, seconds=1), readings={at: 60})
    assert warehouse._query("SELECT count(*) FROM @whoop_private_heart_rate_seconds") == [(1,)]


def test_the_mart_is_one_row_a_second_with_the_strap_first(warehouse):
    at = START.replace(minute=0, second=0)
    second = [at + timedelta(seconds=n) for n in range(6)]
    warehouse.store_whoop_private_heart_rate_hour(
        hour=ledger(at), readings=dict(zip(second, (60, 61, 62, 0, 64)))
    )
    warehouse.insert_openwhoop_hr_samples(
        [
            strap(second[1], 71),
            strap(second[1], 91, device="phone-b"),
            strap(second[2], 107, source="ble_v0"),
            strap(second[4], 0),
            strap(second[5], 75),
        ]
    )
    assert warehouse._query(
        "SELECT sample_at, heart_rate, source FROM @marts_health_heart_rate_seconds ORDER BY 1"
    ) == [
        (second[0], 60, "whoop_cloud"),
        (second[1], 71, "openwhoop"),
        (second[2], 62, "whoop_cloud"),
        (second[4], 64, "whoop_cloud"),
        (second[5], 75, "openwhoop"),
    ]


def test_a_time_range_reads_both_series_through_an_index(warehouse):
    """A plain filter on sample_at must reach both tables, or a year of history is scanned for an hour."""
    warehouse._command("SET enable_seqscan = off")
    plan = "\n".join(
        row[0]
        for row in warehouse._query(
            "EXPLAIN SELECT avg(heart_rate) FROM @marts_health_heart_rate_seconds "
            "WHERE sample_at >= %s AND sample_at < %s",
            (START, START + timedelta(hours=1)),
        )
    )
    assert plan.count("Index Cond: ((sample_at >= ") + plan.count("Index Cond: ((c.sample_at >= ") + plan.count(
        "Index Cond: ((o.sample_at >= "
    ) >= 2, plan
