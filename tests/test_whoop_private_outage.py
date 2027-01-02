"""The WHOOP private sync after an outage longer than its lookbacks.

Each run normally re-reads only the last hours or days. These tests run the
real runner against a small simulated WHOOP account and a warehouse that keeps
state between runs, let the source go dark, and then ask whether every reading
from the dark days is stored.
"""

from __future__ import annotations

from collections import Counter
from datetime import UTC, date, datetime, timedelta

import pytest

from personal_data_warehouse.postgres import PostgresWarehouse
from personal_data_warehouse.whoop_private_api import WhoopPrivateAuthError, WhoopPrivateRateLimitedError
from personal_data_warehouse.whoop_private_sync import document_substance, plan_windows
from tests.conftest import cleanup_test_warehouse, make_test_schema
from tests.test_whoop_private_sync import (
    ACCOUNT,
    EPOCH_UTC,
    NOW,
    FakeWhoopPrivateClient,
    FakeWhoopPrivateWarehouse,
    _run,
    _session_row,
)
from tests.test_whoop_private_warehouse import _postgres_url

TICK = timedelta(minutes=15)
DAY = timedelta(days=1)
#: The last good run before the source goes dark.
DARK = NOW - timedelta(days=12)
#: The account's first day; the fresh walk reaches it in the first run.
FIRST_DAY = DARK - timedelta(days=3)

#: The production defaults, which the shared `_settings` helper shrinks.
PRODUCTION_WINDOWS = {
    "WHOOP_PRIVATE_FULL_SYNC_START": FIRST_DAY.isoformat(),
    "WHOOP_PRIVATE_INCREMENTAL_LOOKBACK_DAYS": "2",
    "WHOOP_PRIVATE_BACKFILL_WINDOW_DAYS": "14",
    "WHOOP_PRIVATE_HEART_RATE_CHUNKS_PER_RUN": "48",
    "WHOOP_PRIVATE_JOURNAL_DAYS_PER_RUN": "7",
    "WHOOP_PRIVATE_DOCUMENTS_LOOKBACK_DAYS": "3",
}


def _range(start: datetime, end: datetime) -> str:
    return f"['{start.isoformat()}','{end.isoformat()}')"


class SimulatedWhoop(FakeWhoopPrivateClient):
    """One cycle, sleep, workout and journal answer a day; heart rate every ten minutes."""

    def __init__(self, *, strap_off: tuple[datetime, datetime] | None = None) -> None:
        super().__init__()
        self.now = NOW
        self.strap_off = strap_off
        #: endpoint -> (calls to let through first, the error every later call raises)
        self.failures: dict[str, tuple[int, BaseException]] = {}

    def _record(self, endpoint, **params):
        super()._record(endpoint, **params)
        if endpoint in self.failures:
            allowed, error = self.failures[endpoint]
            if allowed <= 0:
                raise error
            self.failures[endpoint] = (allowed - 1, error)

    def worn(self, moment: datetime) -> bool:
        off = self.strap_off
        return moment < self.now and not (off and off[0] <= moment < off[1])

    def cycle_days(self, start: datetime, end: datetime) -> list[datetime]:
        """Cycles run 04:00 to 04:00 UTC; those that overlap the window."""
        onset = start.replace(hour=4, minute=0, second=0, microsecond=0) - DAY
        days = []
        while onset < end:
            if onset + DAY > start and self.worn(onset):
                days.append(onset)
            onset += DAY
        return days

    def cycles_details(self, *, user_id, start, end, limit):
        self._record("cycles_details", user_id=user_id, start=start, end=end, limit=limit)
        records = []
        for onset in self.cycle_days(start, end):
            key = onset.date().isoformat()
            workout = onset + timedelta(hours=14)
            records.append(
                {
                    "cycle": {"id": key, "during": _range(onset, onset + DAY)},
                    "recovery": {"activity_id": f"sleep-{key}"},
                    "sleeps": [
                        {"activity_id": f"sleep-{key}", "during": _range(onset, onset + timedelta(hours=7))}
                    ],
                    "workouts": [
                        {
                            "activity_id": f"workout-{key}",
                            "sport_id": 1,
                            "during": _range(workout, workout + timedelta(hours=1)),
                        }
                    ]
                    if self.worn(workout)
                    else [],
                }
            )
        return {"records": records[:limit]}

    def heart_rate(self, *, user_id, start, end, step):
        self._record("heart_rate", user_id=user_id, start=start, end=end, step=step)
        return {
            "values": [
                {"time": int(moment.timestamp() * 1000), "data": 60}
                for moment in self.reading_times(start, end)
            ]
        }

    def reading_times(self, start: datetime, end: datetime) -> list[datetime]:
        grid = int(timedelta(minutes=10).total_seconds())
        second = -(-int(start.timestamp()) // grid) * grid
        moments = [datetime.fromtimestamp(at, tz=UTC) for at in range(second, int(end.timestamp()), grid)]
        return [moment for moment in moments if self.worn(moment)]


class StatefulWarehouse(FakeWhoopPrivateWarehouse):
    """The fake warehouse, with what one run wrote visible to the next."""

    def __init__(self, **kwargs) -> None:
        super().__init__(**kwargs)
        #: kind -> the days WHOOP was asked for again and had nothing for.
        self.unserved_days: dict[str, set[date]] = {}

    def record_whoop_private_unserved_days(self, *, account, kind, days, asked_at):
        self.unserved_days.setdefault(kind, set()).update(days)

    def insert_whoop_private_sync_state(self, **row):
        super().insert_whoop_private_sync_state(**row)
        self.state[(row["account"], row["collection"])] = row

    def insert_whoop_private_documents(self, rows):
        super().insert_whoop_private_documents(rows)
        stored = {(row["kind"], row["doc_key"]): row for row in self.stored_documents}
        for row in rows:
            key = (row["kind"], row["doc_key"])
            if key in stored and document_substance(stored[key]) > document_substance(row):
                row = {**row, "raw_json": stored[key]["raw_json"]}
            stored[key] = row
        self.stored_documents = list(stored.values())

    def whoop_private_document_collected_at(self, *, account, kind):
        return {row["doc_key"]: row["synced_at"] for row in self.stored_documents if row["kind"] == kind}

    def whoop_private_earliest_cycle_day(self, *, account):
        return min((row["start_at"].date() for row in self.cycles), default=None)

    def whoop_private_workouts_without_document(self, *, account, kind, limit):
        stored = self.whoop_private_document_collected_at(account=account, kind=kind)
        missing = {
            row["activity_id"]: row["start_at"] for row in self.workouts if row["activity_id"] not in stored
        }
        return sorted(missing.items(), key=lambda item: item[1], reverse=True)[:limit]

    def whoop_private_sleep_ids(self, *, account, start, end):
        return sorted({row["activity_id"] for row in self.sleeps if start <= row["start_at"] < end})


class Account:
    """A simulated account, its warehouse, and the schedule that syncs them."""

    def __init__(self, monkeypatch, *, strap_off=None, **env) -> None:
        self.monkeypatch = monkeypatch
        self.env = {**PRODUCTION_WINDOWS, **env}
        self.whoop = SimulatedWhoop(strap_off=strap_off)
        self.warehouse = StatefulWarehouse(session=_session_row())

    def tick(self, now: datetime) -> list[tuple[str, dict]]:
        """One scheduled run; returns the requests it made."""
        self.whoop.now = now
        before = len(self.whoop.calls)
        try:
            _run(self.monkeypatch, warehouse=self.warehouse, client=self.whoop, now=now, **self.env)
        finally:
            requests = self.whoop.calls[before:]
        return requests

    def ticks(self, start: datetime, count: int) -> list[list[tuple[str, dict]]]:
        return [self.tick(start + index * TICK) for index in range(count)]

    def mark(self, collection: str) -> datetime | None:
        return self.warehouse.state[(ACCOUNT, collection)].get("covered_until")

    def missing(self) -> dict[str, set]:
        """Everything WHOOP holds since the first day that is not stored."""
        whoop, warehouse = self.whoop, self.warehouse
        onsets = whoop.cycle_days(FIRST_DAY, whoop.now)
        sleeps = {f"sleep-{onset.date()}" for onset in onsets}
        workouts = {
            f"workout-{onset.date()}" for onset in onsets if whoop.worn(onset + timedelta(hours=14))
        }
        # The account's local days are UTC-4.
        today = (whoop.now - timedelta(hours=4)).date()
        days = {today - timedelta(days=index) for index in range((today - FIRST_DAY.date()).days)}

        def stored(rows, column):
            return {row[column] for row in rows}

        gaps = {
            "heart_rate": set(whoop.reading_times(FIRST_DAY, whoop.now))
            - stored(warehouse.heart_rate_samples, "sample_at"),
            "cycles": {onset.date().isoformat() for onset in onsets} - stored(warehouse.cycles, "cycle_id"),
            "sleeps": sleeps - stored(warehouse.sleeps, "activity_id"),
            "recoveries": sleeps - stored(warehouse.recoveries, "activity_id"),
            "workouts": workouts - stored(warehouse.workouts, "activity_id"),
            "sleep_events": sleeps - stored(warehouse.sleep_events, "activity_id"),
            "journal": days - stored(warehouse.journal_entries, "day"),
        }
        for kind in ("strength_workout", "cardio_details"):
            gaps[kind] = workouts - set(
                warehouse.whoop_private_document_collected_at(account=ACCOUNT, kind=kind)
            )
        for kind in ("stress", "sleep_deep_dive", "strain_deep_dive", "behavior_impact", "health_monitor"):
            gaps[kind] = {day.isoformat() for day in days} - set(
                warehouse.whoop_private_document_collected_at(account=ACCOUNT, kind=kind)
            )
        return {name: gap for name, gap in gaps.items() if gap}


def _heart_rate_windows(requests) -> list[tuple[datetime, datetime]]:
    return [(params["start"], params["end"]) for endpoint, params in requests if endpoint == "heart_rate"]


def test_an_outage_of_twelve_days_heals_itself(monkeypatch) -> None:
    account = Account(monkeypatch)
    account.tick(DARK)
    assert account.missing() == {}, "the healthy account starts complete"

    runs = account.ticks(NOW, 3)

    assert account.missing() == {}
    # WHOOP allows 2,000 requests per five minutes.
    assert max(len(requests) for requests in runs) < 400


def test_a_long_outage_is_read_once_in_bounded_steps(monkeypatch) -> None:
    account = Account(monkeypatch)
    account.tick(DARK)
    back = DARK + timedelta(days=60)
    account.warehouse.session_row = _session_row(refresh_expires_at=back + timedelta(days=30))

    runs = account.ticks(back, 9)

    assert account.missing() == {}
    assert max(len(requests) for requests in runs) < 400
    # The newest readings never wait for the old ones.
    assert all(_heart_rate_windows(requests)[0][1] == back + n * TICK for n, requests in enumerate(runs))
    caught_up = sorted(
        window for requests in runs for window in _heart_rate_windows(requests) if window[1] <= back - DAY
    )
    assert caught_up[0][0] == DARK - timedelta(hours=6), "one lookback before the last good run"
    assert all(first[1] == second[0] for first, second in zip(caught_up, caught_up[1:], strict=False)), (
        "the steps meet: no slice is skipped and none is read twice"
    )


@pytest.mark.parametrize("death", [RuntimeError("connection reset"), KeyboardInterrupt()])
def test_a_run_that_dies_halfway_resumes_at_the_last_finished_step(monkeypatch, death) -> None:
    account = Account(monkeypatch, WHOOP_PRIVATE_HEART_RATE_CHUNKS_PER_RUN="8")
    for index in range(4):  # the smaller budget needs a few runs to reach the first day
        account.tick(DARK - (3 - index) * TICK)
    assert account.missing() == {}

    finished = _heart_rate_windows(account.tick(NOW))
    account.whoop.failures["heart_rate"] = (4, death)
    with pytest.raises((RuntimeError, KeyboardInterrupt)):
        account.tick(NOW + TICK)
    account.whoop.failures.clear()

    resumed = _heart_rate_windows(account.tick(NOW + 2 * TICK))
    step_end = max(end for _start, end in finished if end < NOW - DAY)
    assert min(start for start, _end in resumed) == step_end

    account.ticks(NOW + 3 * TICK, 5)
    assert account.missing() == {}


@pytest.mark.parametrize("endpoint", ["bootstrap", "heart_rate"])
@pytest.mark.parametrize(
    "error",
    [WhoopPrivateAuthError("session rejected"), WhoopPrivateRateLimitedError(retry_after=42), RuntimeError("HTTP 503")],
    ids=["rejected", "rate_limited", "failed"],
)
def test_a_run_that_did_not_read_does_not_move_the_mark(monkeypatch, endpoint, error) -> None:
    account = Account(monkeypatch)
    account.tick(DARK)
    before = account.mark("heart_rate")

    account.whoop.failures[endpoint] = (2 if endpoint == "heart_rate" else 0, error)
    for index in range(3):
        try:
            account.tick(NOW - DAY + index * TICK)
        except Exception:  # noqa: BLE001 - whether the run is red is not this test's subject
            pass
    assert account.mark("heart_rate") == before

    account.whoop.failures.clear()
    account.warehouse.session_row = _session_row(refresh_token="refresh-2")
    account.ticks(NOW, 3)
    assert account.missing() == {}
    assert account.mark("heart_rate") == NOW + 2 * TICK


def test_a_normal_run_asks_for_nothing_extra(monkeypatch) -> None:
    account = Account(monkeypatch)
    account.ticks(NOW - 4 * TICK, 4)

    requests = account.tick(NOW)

    counts = Counter(endpoint for endpoint, _params in requests)
    assert _heart_rate_windows(requests) == [(NOW - timedelta(hours=6), NOW)]
    assert [
        (params["start"], params["end"]) for endpoint, params in requests if endpoint == "cycles_details"
    ] == [
        (NOW - timedelta(days=3), NOW),  # the newest-cycle probe
        (NOW - timedelta(days=2), NOW),
    ]
    assert counts["sleep_events"] == 3
    assert counts["journal_entries"] == 2
    assert counts["stress"] == 3
    assert counts["strength_workout"] == counts["cardio_details"] == 2
    for collection in ("cycles", "sleep_events", "heart_rate", "journal"):
        assert account.mark(collection) == NOW


def test_days_without_strap_data_are_asked_for_once(monkeypatch) -> None:
    strap_off = (DARK + timedelta(days=4), DARK + timedelta(days=9))
    account = Account(monkeypatch, strap_off=strap_off)
    account.tick(DARK)

    runs = account.ticks(NOW, 6)

    assert account.missing() == {}
    inside = Counter(
        window
        for requests in runs
        for window in _heart_rate_windows(requests)
        if window[0] >= strap_off[0] and window[1] <= strap_off[1]
    )
    assert inside and set(inside.values()) == {1}
    assert all(len(_heart_rate_windows(requests)) == 1 for requests in runs[1:])


def test_hypnograms_wait_for_the_sleeps_they_belong_to(monkeypatch) -> None:
    """Sleep events follow the stored sleeps, so either half can fail first."""
    for endpoint in ("cycles_details", "sleep_events"):
        account = Account(monkeypatch)
        account.tick(DARK)
        account.whoop.failures[endpoint] = (0, RuntimeError("HTTP 503"))
        with pytest.raises(RuntimeError, match="HTTP 503"):
            account.tick(NOW)
        account.whoop.failures.clear()

        account.ticks(NOW + TICK, 3)

        assert account.missing() == {}, endpoint


def test_a_day_stored_half_finished_is_read_again_once(monkeypatch) -> None:
    """The day the source went dark was stored at midday, and is not final."""
    account = Account(monkeypatch)
    account.tick(DARK)
    dark_day = (DARK - timedelta(hours=4)).date()

    runs = account.ticks(NOW, 3)

    asked = Counter(
        params["day"] for requests in runs for endpoint, params in requests if endpoint == "stress"
    )
    # The dark day and the day before it were still inside the three-day lookback.
    for day in (dark_day, dark_day - DAY):
        assert asked[day.isoformat()] == 1
    # The day before those had already had its last regular read.
    assert (dark_day - 2 * DAY).isoformat() not in asked


class PostgresDocuments(StatefulWarehouse):
    """The stateful fake, with its documents in the real table."""

    def __init__(self, postgres: PostgresWarehouse) -> None:
        super().__init__(session=_session_row())
        self.postgres = postgres

    def insert_whoop_private_documents(self, rows):
        self.postgres.insert_whoop_private_documents(rows)

    def whoop_private_document_collected_at(self, *, account, kind):
        return self.postgres.whoop_private_document_collected_at(account=account, kind=kind)


@pytest.fixture()
def postgres():
    warehouse = PostgresWarehouse(_postgres_url(), schema=make_test_schema())
    try:
        warehouse.ensure_whoop_private_tables()
        yield warehouse
    finally:
        cleanup_test_warehouse(warehouse)


@pytest.mark.parametrize(
    "in_postgres",
    [pytest.param(False, id="fake"), pytest.param(True, id="postgres", marks=pytest.mark.local_integration)],
)
def test_an_empty_answer_on_the_second_read_keeps_the_half_finished_day(
    monkeypatch, request, in_postgres
) -> None:
    account = Account(monkeypatch)
    if in_postgres:
        account.warehouse = PostgresDocuments(request.getfixturevalue("postgres"))
    account.tick(DARK)
    half_finished = (DARK - timedelta(hours=4)).date().isoformat()
    never_stored = (DARK + DAY).date().isoformat()

    def stored(day):
        if in_postgres:
            row = account.warehouse.postgres.get_whoop_private_document(
                account=ACCOUNT, kind="stress", doc_key=day
            )
            return row and row["raw_json"]
        rows = account.warehouse.stored_documents
        return next((row["raw_json"] for row in rows if (row["kind"], row["doc_key"]) == ("stress", day)), None)

    before = stored(half_finished)
    assert before and stored(never_stored) is None

    answer = account.whoop.stress

    def stress(*, day):
        payload = answer(day=day)
        return {} if day in (half_finished, never_stored) else payload

    account.whoop.stress = stress
    runs = account.ticks(NOW, 3)

    assert stored(half_finished) == before
    assert stored(never_stored) == {}
    asked = Counter(
        params["day"] for requests in runs for endpoint, params in requests if endpoint == "stress"
    )
    assert asked[half_finished] == asked[never_stored] == 1


def test_catch_up_steps_meet_and_end_at_the_recent_window() -> None:
    def plan(covered_until):
        return plan_windows(
            cursor=NOW - timedelta(days=100),
            now=NOW,
            floor=NOW - timedelta(days=100),
            backfill_span=timedelta(days=5),
            lookback=DAY,
            covered_until=covered_until,
        )

    recent = (NOW - DAY, NOW)
    steps = []
    covered = NOW - timedelta(days=12)
    while covered < NOW:
        this = plan(covered)
        [first, step] = [(window.start, window.end) for window in this.windows]
        assert first == recent
        steps.append(step)
        covered = this.covered_until
    assert [start for start, _end in steps] == [NOW - timedelta(days=days) for days in (13, 8, 3)]
    assert [end for _start, end in steps] == [NOW - timedelta(days=days) for days in (8, 3, 1)]

    # Never read before, or read on the last tick: only the recent window.
    for covered in (EPOCH_UTC, NOW - TICK, NOW):
        this = plan(covered)
        assert [(window.start, window.end) for window in this.windows] == [recent]
        assert this.covered_until == NOW


def test_a_step_never_leaves_a_remainder_too_short_to_look_like_an_outage() -> None:
    for minutes in range(0, 121, 5):
        plan = plan_windows(
            cursor=NOW - timedelta(days=100),
            now=NOW,
            floor=NOW - timedelta(days=100),
            backfill_span=timedelta(days=5),
            lookback=DAY,
            covered_until=NOW - timedelta(days=5, minutes=minutes),
        )
        remainder = NOW - plan.covered_until
        assert remainder == timedelta(0) or remainder > timedelta(hours=1)


def test_a_catch_up_records_the_days_whoop_served_nothing_for(monkeypatch) -> None:
    """What the health check reads to tell a lost day from one nobody asked for."""
    strap_off = (DARK + timedelta(days=4), DARK + timedelta(days=9))
    account = Account(monkeypatch, strap_off=strap_off)
    account.tick(DARK)
    assert account.warehouse.unserved_days == {}, "a run with nothing to catch up records nothing"

    account.ticks(NOW, 2)

    # Worn until noon on the first day and from noon on the last.
    first = strap_off[0].date()
    between = {first + timedelta(days=days) for days in range(1, 5)}
    recorded = account.warehouse.unserved_days
    assert recorded["heart_rate"] == between
    # That last day's cycle would have opened at 04:00, with the strap still off.
    assert recorded["cycles"] == recorded["sleeps"] == between | {strap_off[1].date()}


def test_a_catch_up_that_failed_records_no_lost_day(monkeypatch) -> None:
    account = Account(monkeypatch, strap_off=(DARK + DAY, NOW - DAY))
    account.tick(DARK)
    account.whoop.failures["heart_rate"] = (20, WhoopPrivateRateLimitedError(retry_after=42))

    account.tick(NOW)

    assert "heart_rate" not in account.warehouse.unserved_days
