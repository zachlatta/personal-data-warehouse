"""Tests for the WHOOP private-API sync runner.

The private API is undocumented and its worst traps are silent: a heart-rate
step the server rejects returns an empty series, a ``during`` range cast instead
of parsed raises nothing until Postgres sees it, and a dead browser session can
turn a */15 schedule into ~96 red runs a day. Each test below pins one of
those.
"""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
import hashlib
import json

import pytest

from tests import whoop_healthspan_fixtures as fixtures

from personal_data_warehouse.config import load_settings
from personal_data_warehouse.pipeline_health import pipeline
from personal_data_warehouse.whoop_private_api import (
    WhoopPrivateApiError,
    WhoopPrivateAuthError,
    WhoopPrivateClient,
    WhoopPrivateRateLimitedError,
    WhoopPrivateSession,
)
from personal_data_warehouse.whoop_private_sync import (
    WHOOP_PRIVATE_COLLECTIONS,
    WHOOP_PRIVATE_HEART_RATE_STEP_SECONDS,
    WHOOP_PRIVATE_STATUS_ACTION_REQUIRED,
    WHOOP_PRIVATE_STATUS_RATE_LIMITED,
    WhoopPrivateActionRequiredError,
    WhoopPrivateSyncRunner,
    cycle_to_row,
    document_substance,
    document_to_row,
    heart_rate_samples_to_rows,
    journal_entries_to_rows,
    parse_pg_range,
    parse_timezone_offset,
    plan_windows,
    public_whoop_private_sync_summary,
    recovery_to_row,
    session_from_row,
    sleep_event_rows,
    sleep_to_row,
    sports_to_rows,
    whoop_private_collection_signature,
    whoop_private_reauthorization_skip_reason,
    whoop_private_rejection_fingerprint,
    workout_to_row,
)

NOW = datetime(2026, 8, 23, 12, 0, 0, tzinfo=UTC)
ACCOUNT = "zach@example.com"
EPOCH_UTC = datetime.fromtimestamp(0, tz=UTC)


class NullLogger:
    def info(self, *args, **kwargs):
        pass

    def warning(self, *args, **kwargs):
        pass


class RecordingLogger(NullLogger):
    def __init__(self) -> None:
        self.warnings: list[str] = []

    def warning(self, message, *args, **kwargs):
        self.warnings.append(str(message) % args if args else str(message))


class FakeWhoopPrivateWarehouse:
    """The warehouse surface `whoop_private` sync writes through."""

    def __init__(
        self,
        *,
        state=None,
        session=None,
        stored_documents=None,
        earliest_cycle_day=None,
    ) -> None:
        self.state = dict(state or {})
        self.session_row = session
        self.ensure_called = False
        self.cycles: list[dict] = []
        self.observations: list[dict] = []
        self.sleeps: list[dict] = []
        self.recoveries: list[dict] = []
        self.workouts: list[dict] = []
        self.sleep_events: list[dict] = []
        self.heart_rate_samples: list[dict] = []
        self.heart_rate_batches: list[list[dict]] = []
        self.heart_rate_replaces: list[dict] = []
        self.journal_entries: list[dict] = []
        self.sports: list[dict] = []
        self.documents: list[dict] = []
        self.document_batches: list[list[dict]] = []
        # Documents already in the warehouse from earlier runs: the backfill
        # cursor IS the table, so this is what makes a resumed run resume.
        self.stored_documents: list[dict] = list(stored_documents or [])
        self.earliest_cycle_day = earliest_cycle_day
        # Stored workouts with no per-workout document yet, newest first, by kind.
        self.workouts_without_document: dict[str, list[tuple[str, datetime]]] = {}
        self.workout_document_lookups: list[dict] = []
        # Public naps no private cycle carries and nobody asked about, newest first.
        self.naps_without_sleep_events: list[tuple[str, datetime]] = []
        self.state_rows: list[dict] = []
        self.pruned: list[dict] = []
        self.rotations: list[dict] = []
        self.healthspan_weeks: list[dict] = []
        self.healthspan_contributors: list[dict] = []
        self.lab_results: list[dict] = []
        self.coach_messages: list[dict] = []
        # Healthspan weeks stored by earlier runs: week_start -> previous week.
        self.healthspan_chain: dict = {}
        self.coach_conversation_ids: set[str] = set()
        self.coach_redated: list = []
        # kind -> {doc_key: synced_at}, for the labs once-a-day cursor.
        self.document_synced_at: dict[str, dict] = {}

    def ensure_whoop_private_tables(self) -> None:
        self.ensure_called = True

    def load_whoop_private_sync_state(self):
        return self.state

    def load_whoop_private_session(self, *, account):
        return self.session_row

    def rotate_whoop_private_session(
        self,
        *,
        account,
        expected_refresh_token,
        access_token,
        refresh_token,
        access_expires_at,
        refresh_expires_at,
        updated_at,
    ) -> None:
        self.rotations.append(
            {
                "account": account,
                "expected_refresh_token": expected_refresh_token,
                "access_token": access_token,
                "refresh_token": refresh_token,
                "access_expires_at": access_expires_at,
                "refresh_expires_at": refresh_expires_at,
                "updated_at": updated_at,
            }
        )

    def record_source_upstream_observation(self, **observation):
        self.observations.append(observation)

    def insert_whoop_private_cycles(self, rows):
        self.cycles.extend(rows)

    def insert_whoop_private_sleeps(self, rows):
        self.sleeps.extend(rows)

    def insert_whoop_private_recoveries(self, rows):
        self.recoveries.extend(rows)

    def insert_whoop_private_workouts(self, rows):
        self.workouts.extend(rows)

    def insert_whoop_private_sleep_events(self, rows):
        self.sleep_events.extend(rows)

    def replace_whoop_private_heart_rate_samples(self, *, account, start, end, rows):
        if not rows or end <= start:
            return
        self.heart_rate_samples = [
            row
            for row in self.heart_rate_samples
            if not (row["account"] == account and start <= row["sample_at"] < end)
        ]
        self.heart_rate_samples.extend(rows)
        self.heart_rate_batches.append(list(rows))
        self.heart_rate_replaces.append(
            {"account": account, "start": start, "end": end, "count": len(rows)}
        )

    def insert_whoop_private_journal_entries(self, rows):
        self.journal_entries.extend(rows)

    def insert_whoop_private_sports(self, rows):
        self.sports.extend(rows)

    def insert_whoop_private_documents(self, rows):
        self.documents.extend(rows)
        self.document_batches.append(list(rows))

    def whoop_private_earliest_cycle_day(self, *, account):
        return self.earliest_cycle_day

    def whoop_private_workouts_without_document(self, *, account, kind, limit):
        self.workout_document_lookups.append({"account": account, "kind": kind, "limit": limit})
        return list(self.workouts_without_document.get(kind, [])[:limit])

    def whoop_naps_without_sleep_events(self, *, account, limit):
        return list(self.naps_without_sleep_events[:limit])

    def insert_whoop_private_healthspan_weeks(self, rows):
        self.healthspan_weeks.extend(rows)

    def insert_whoop_private_healthspan_contributors(self, rows):
        self.healthspan_contributors.extend(rows)

    def insert_whoop_private_lab_results(self, rows):
        self.lab_results.extend(rows)

    def insert_whoop_private_coach_messages(self, rows):
        self.coach_messages.extend(rows)

    def whoop_private_healthspan_chain(self, *, account):
        return dict(self.healthspan_chain)

    def redate_whoop_private_coach_conversations(self, *, account, refs, synced_at):
        self.coach_redated.extend(refs)

    def whoop_private_coach_conversation_ids(self, *, account):
        return set(self.coach_conversation_ids)

    def whoop_private_document_collected_at(self, *, account, kind):
        stored = {
            row["doc_key"]: row.get("synced_at", NOW)
            for row in self.stored_documents
            if row["account"] == account and row["kind"] == kind
        }
        return stored | self.document_synced_at.get(kind, {})

    def insert_whoop_private_sync_state(self, **row):
        self.state_rows.append(row)

    def prune_whoop_private_sync_state(self, *, account, keep_collections):
        self.pruned.append({"account": account, "keep_collections": tuple(keep_collections)})
        for key in [key for key in self.state if key[0] == account and key[1] not in keep_collections]:
            del self.state[key]


CYCLE_RECORD = {
    "cycle": {
        "id": 1234,
        "user_id": 7654321,
        "during": "['2026-08-22T11:30:00.000Z','2026-08-23T11:00:00.000Z')",
        "days": "['2026-08-22','2026-08-23')",
        "day_strain": 12.5,
        "scaled_strain": 11.0,
        "day_kilojoules": 9000.5,
        "day_avg_heart_rate": 70,
        "day_max_heart_rate": 150,
        "intensity_score": 1.25,
        "sleep_need": 28800.0,
        "predicted_end": "2026-08-23T11:30:00.000Z",
        "data_state": "complete",
        "timezone_offset": "-04:00",
        "created_at": "2026-08-22T11:31:00.000Z",
        "updated_at": "2026-08-23T10:00:00.000Z",
    },
    "recovery": {
        "activity_id": "sleep-abc",
        "recovery_score": 66,
        "resting_heart_rate": 52,
        # SECONDS in the private API; the public API's hrv_rmssd_milli is 1000x.
        "hrv_rmssd": 0.0643,
        "skin_temp_celsius": 33.4,
        "spo2": 96.5,
        "calibrating": False,
        "prob_covid": 0.02,
        "hr_baseline": 51,
        "hrv_component": 0.5,
        "rhr_component": 0.4,
        "recovery_rate": 1.0,
        "state": "COMPLETE",
        "algo_version": "8.0",
        "history_size": 60,
        "survey_response_id": "survey-1",
        "created_at": "2026-08-23T11:05:00.000Z",
        "updated_at": "2026-08-23T11:06:00.000Z",
    },
    "sleeps": [
        {
            "activity_id": "sleep-abc",
            "during": "['2026-08-23T03:12:00.000Z','2026-08-23T11:00:00.000Z')",
            "optimal_sleep_times": "['2026-08-23T03:00:00.000Z','2026-08-23T11:30:00.000Z')",
            "is_nap": False,
            "score": 92,
            "state": "COMPLETE",
            "latency": 600,
            "arousal_time": 1200,
            "total_wake_events": 4,
            "in_sleep_efficiency": 0.94,
            "debt_pre": 1800,
            "debt_post": 900,
            "habitual_sleep_need": 28000,
            "credit_from_naps": 0,
            "need_from_strain": 1200,
            "quality_duration": 26000,
            "light_sleep_duration": 13000,
            "slow_wave_sleep_duration": 6000,
            "rem_sleep_duration": 7000,
            "wake_duration": 1200,
            "no_data_duration": 0,
            "time_in_bed": 28200,
            "disturbances": 9,
            "cycles_count": 5,
            "respiratory_rate": 15.9,
            "sleep_consistency": 0.8,
            "projected_score": 90,
            "projected_sleep": 27000,
            "algo_version": "8.0",
            "survey_response_id": "survey-2",
            "timezone_offset": "-04:00",
            "created_at": "2026-08-23T11:01:00.000Z",
            "updated_at": "2026-08-23T11:02:00.000Z",
        }
    ],
    "workouts": [
        {
            "activity_id": "workout-xyz",
            "sport_id": 1,
            "during": "['2026-08-22T18:00:00.000Z','2026-08-22T19:00:00.000Z')",
            "score": 8.4,
            "intensity_score": 8.4,
            "raw_intensity_score": 8.9,
            "cumulative_workout_intensity": 9.1,
            "kilojoules": 2500.5,
            "average_heart_rate": 132,
            "max_heart_rate": 171,
            "percent_recorded": 100.0,
            "total_steps": 5400,
            "msk_score": 7.0,
            "zone_durations": {"zone_one_milli": 600000},
            "zone_durations_v2": {"zone_one_milli": 500000},
            "gps_data": {"points": []},
            "source": "STRAP",
            "survey_response_id": "",
            "timezone_offset": "-04:00",
        }
    ],
    "v2_activities": [],
}


class FakeWhoopPrivateClient:
    """Replays payloads and records exactly which endpoint got which window."""

    def __init__(self, *, fail_error=None, fail_on=()) -> None:
        self.calls: list[tuple[str, dict]] = []
        self.fail_error = fail_error
        self.fail_on = set(fail_on)
        self.session = WhoopPrivateSession(
            account=ACCOUNT,
            access_token="access-1",
            refresh_token="refresh-1",
            access_expires_at=NOW + timedelta(hours=12),
            refresh_expires_at=NOW + timedelta(days=25),
        )

    def _record(self, endpoint: str, **params):
        self.calls.append((endpoint, params))
        if self.fail_error is not None and (not self.fail_on or endpoint in self.fail_on):
            raise self.fail_error

    def bootstrap(self):
        self._record("bootstrap")
        from personal_data_warehouse.whoop_private_api import WhoopPrivateIdentity

        return WhoopPrivateIdentity(
            user_id="7654321",
            timezone_offset="-04:00",
            raw={"profile": {"user_id": 7654321, "timezone_offset": "-04:00"}},
        )

    def cycles_details(self, *, user_id, start, end, limit):
        self._record("cycles_details", user_id=user_id, start=start, end=end, limit=limit)
        return {"records": [CYCLE_RECORD]}

    def sleep_events(self, *, activity_id):
        self._record("sleep_events", activity_id=activity_id)
        return [
            {"during": "['2026-08-23T03:12:00.000Z','2026-08-23T04:00:00.000Z')", "type": "LIGHT"},
            {"during": "['2026-08-23T04:00:00.000Z','2026-08-23T04:45:00.000Z')", "type": "SWS"},
        ]

    def heart_rate(self, *, user_id, start, end, step):
        self._record("heart_rate", user_id=user_id, start=start, end=end, step=step)
        return {
            "name": "heart_rate",
            "start": int(start.timestamp() * 1000),
            "values": [
                {"time": int(start.timestamp() * 1000), "data": 61},
                {"time": int(start.timestamp() * 1000) + step * 1000, "data": 63},
            ],
        }

    def sports_catalog(self, *, country_code="US"):
        self._record("sports_catalog", country_code=country_code)
        return [
            {
                "id": 1,
                "name": "Running",
                "category": "CARDIO",
                "has_gps": True,
                "has_survey": False,
                "activity_type_internal_name": "running",
                "is_current": True,
            }
        ]

    def journal_entries(self, *, day):
        self._record("journal_entries", day=day)
        return {
            "entries": [
                {
                    "question_id": 17,
                    "question_text": "Did you drink any alcohol?",
                    "answer": "false",
                    "behavior_id": 9,
                }
            ]
        }

    def trend(self, *, metric, end_date):
        self._record("trend", metric=metric, end_date=end_date)
        return {"header_name_display": metric, "education_carousel": [], "series": [1, 2, 3]}

    def stress(self, *, day):
        self._record("stress", day=day)
        return {"design_items": [], "stress_score": 1.4}

    def cardio_details(self, *, activity_id):
        self._record("cardio_details", activity_id=activity_id)
        return {"map": {"polyline": "abc"}}

    def sleep_deep_dive(self, *, day):
        self._record("sleep_deep_dive", day=day)
        return {"onboarding_overlays": [], "sleep": {}}

    def strain_deep_dive(self, *, day):
        self._record("strain_deep_dive", day=day)
        return {
            "header": {"deep_dive_score_type": "STRAIN"},
            "sections": [
                {
                    "items": [
                        {
                            "type": "SCORE_GAUGE",
                            "content": {
                                "id": "STRAIN_SCORE_GAUGE",
                                "score_display": "15.3",
                                "gauge_fill_percentage": 0.7280952188951144,
                                "score_target": 0.7285798037142287,
                                "lower_optimal_percentage": 0.6333417084761335,
                                "higher_optimal_percentage": 0.8860181885714286,
                            },
                        }
                    ]
                }
            ],
        }

    def behavior_impact(self, *, day):
        self._record("behavior_impact", day=day)
        return {"impact_summary_card": {"content": {"title": "BEHAVIOR INSIGHTS", "items": []}}}

    def health_monitor(self, *, day):
        self._record("health_monitor", day=day)
        return {"title": "HEALTH MONITOR", "items": []}

    #: The oldest Healthspan week WHOOP will name; its payload has no previous.
    healthspan_first_week = date(2026, 7, 26)

    def healthspan(self, *, day):
        self._record("healthspan", day=day)
        requested = date.fromisoformat(day)
        week_start = requested - timedelta(days=(requested.weekday() + 1) % 7)
        week_end = week_start + timedelta(days=6)
        previous = week_start - timedelta(days=7)
        return fixtures.healthspan_payload(
            week_range=f"{week_start:%b} {week_start.day} - {week_end:%b} {week_end.day}",
            previous=previous.isoformat() if week_start > self.healthspan_first_week else None,
        )

    def healthspan_bloodwork_insights(self, *, pillar):
        self._record("healthspan_bloodwork_insights", pillar=pillar)
        return {"content": {"items": []}}

    def achievements_hub(self, *, tab):
        self._record("achievements_hub", tab=tab)
        return {"content": {}}

    def weekly_plan(self):
        self._record("weekly_plan")
        return {"plan": {}}

    def advanced_labs_home(self):
        self._record("advanced_labs_home")
        return {"sections": []}

    def advanced_labs_biomarkers_summary(self):
        self._record("advanced_labs_biomarkers_summary")
        return {"items": []}

    def advanced_labs_test_history(self):
        self._record("advanced_labs_test_history")
        return fixtures.LAB_TEST_HISTORY

    def biomarker_test(self, *, test_id):
        self._record("biomarker_test", test_id=test_id)
        return fixtures.LAB_TEST_RECORD

    def advanced_labs_test(self, *, test_id):
        self._record("advanced_labs_test", test_id=test_id)
        return fixtures.LAB_TEST_PAGE

    def advanced_labs_biomarker(self, *, biomarker_id):
        self._record("advanced_labs_biomarker", biomarker_id=biomarker_id)
        return fixtures.EGFR_DETAIL if "glomerular" in biomarker_id else fixtures.POTASSIUM_DETAIL

    def advanced_labs_biomarker_recordings(self, *, biomarker_id):
        self._record("advanced_labs_biomarker_recordings", biomarker_id=biomarker_id)
        return {"record_history": {"paginated_recordings": {"records": []}}}

    def coach_conversations(self, *, next_token=None):
        self._record("coach_conversations", next_token=next_token)
        return fixtures.COACH_PAGE_TWO if next_token else fixtures.COACH_PAGE_ONE

    def coach_conversation(self, *, conversation_id):
        self._record("coach_conversation", conversation_id=conversation_id)
        return fixtures.coach_conversation(conversation_id)

    #: activity_id -> Strength Trainer log; any other workout answers 404 (None).
    strength_logs: dict = {}

    def strength_workout(self, *, activity_id):
        self._record("strength_workout", activity_id=activity_id)
        return self.strength_logs.get(activity_id)

    def strength_prs(self):
        self._record("strength_prs")
        return {"tiles": []}

    def behavior_impact_summary(self):
        self._record("behavior_impact_summary")
        return {"header": {}, "tiles": []}

    def heart_rate_zones(self):
        self._record("heart_rate_zones")
        return {"zones": [{"id": "ZONE_1", "min": 90, "max": 110}]}

    def coach_context(self):
        self._record("coach_context")
        return {"items": []}

    def health_tab(self):
        self._record("health_tab")
        return {"sections": [{"items": [{"type": "WHOOP_AGE_AMOEBA", "content": {"style_values": {"age": 28.2}}}]}]}


def _session_row(**overrides):
    row = {
        "account": ACCOUNT,
        "session_key": "default",
        "access_token": "access-1",
        "refresh_token": "refresh-1",
        "access_expires_at": NOW + timedelta(hours=12),
        "refresh_expires_at": NOW + timedelta(days=25),
    }
    row.update(overrides)
    return row


def _settings(monkeypatch, **env):
    defaults = {
        "WHOOP_PRIVATE_ACCOUNT": ACCOUNT,
        "WHOOP_PRIVATE_INCREMENTAL_LOOKBACK_DAYS": "1",
        "WHOOP_PRIVATE_BACKFILL_WINDOW_DAYS": "7",
        "WHOOP_PRIVATE_FULL_SYNC_START": "2026-08-01T00:00:00Z",
        "WHOOP_PRIVATE_HEART_RATE_CHUNK_HOURS": "6",
        "WHOOP_PRIVATE_HEART_RATE_CHUNKS_PER_RUN": "2",
        "WHOOP_PRIVATE_HEART_RATE_RECENT_HOURS": "6",
        "WHOOP_PRIVATE_JOURNAL_DAYS_PER_RUN": "2",
        "WHOOP_PRIVATE_DOCUMENTS_LOOKBACK_DAYS": "1",
        # tests/test_whoop_private_heart_rate.py turns the one-second backfill on.
        "WHOOP_PRIVATE_HEART_RATE_SECONDS_REQUESTS_PER_RUN": "0",
    }
    defaults.update(env)
    for name, value in defaults.items():
        monkeypatch.setenv(name, value)
    return load_settings(require_postgres=False, require_gmail=False, require_whoop_private=True)


def _run(monkeypatch, *, warehouse, client=None, logger=None, now=NOW, **env):
    settings = _settings(monkeypatch, **env)
    return WhoopPrivateSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=logger or NullLogger(),
        client_factory=lambda _config, _session: client or FakeWhoopPrivateClient(),
        now=lambda: now,
    ).sync_all()


# ---------------------------------------------------------------- config ----


def test_load_settings_accepts_whoop_private_config(monkeypatch) -> None:
    settings = _settings(monkeypatch)

    assert settings.whoop_private is not None
    assert settings.whoop_private.account == ACCOUNT
    assert settings.whoop_private.enabled is True
    assert settings.whoop_private.backfill_window_days == 7
    assert settings.whoop_private.base_url == "https://api.prod.whoop.com"


def test_whoop_private_falls_back_to_the_public_whoop_account(monkeypatch) -> None:
    for name in ("WHOOP_PRIVATE_ACCOUNT",):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("WHOOP_ACCOUNT", "shared@example.com")

    settings = load_settings(require_postgres=False, require_gmail=False, require_whoop_private=True)

    assert settings.whoop_private is not None
    assert settings.whoop_private.account == "shared@example.com"


def test_load_settings_rejects_an_unusable_backfill_window(monkeypatch) -> None:
    monkeypatch.setenv("WHOOP_PRIVATE_ACCOUNT", ACCOUNT)
    monkeypatch.setenv("WHOOP_PRIVATE_BACKFILL_WINDOW_DAYS", "0")

    with pytest.raises(ValueError, match="WHOOP_PRIVATE_BACKFILL_WINDOW_DAYS"):
        load_settings(require_postgres=False, require_gmail=False, require_whoop_private=True)


# --------------------------------------------------------------- mappers ----


def test_pg_ranges_are_parsed_not_cast() -> None:
    """`during` is PostgreSQL range notation, not a timestamp."""
    start, end = parse_pg_range("['2026-08-22T18:00:00.000Z','2026-08-22T19:00:00.000Z')")

    assert start == datetime(2026, 8, 22, 18, tzinfo=UTC)
    assert end == datetime(2026, 8, 22, 19, tzinfo=UTC)
    # An absent range is the warehouse epoch sentinel, never NULL.
    assert parse_pg_range("") == (EPOCH_UTC, EPOCH_UTC)
    assert parse_pg_range("[,)") == (EPOCH_UTC, EPOCH_UTC)


def test_cycle_row_parses_the_range_and_keeps_the_raw_payload() -> None:
    row = cycle_to_row(account=ACCOUNT, payload=CYCLE_RECORD["cycle"], synced_at=NOW)

    assert row["account"] == ACCOUNT
    assert row["cycle_id"] == "1234"
    assert row["start_at"] == datetime(2026, 8, 22, 11, 30, tzinfo=UTC)
    assert row["end_at"] == datetime(2026, 8, 23, 11, 0, tzinfo=UTC)
    assert row["day_strain"] == 12.5
    # `days` is a DATE range and lands in DATE columns, not timestamps.
    assert row["day_start"] == date(2026, 8, 22)
    assert row["day_end"] == date(2026, 8, 23)
    assert row["data_state"] == "complete"
    assert row["raw_json"]["scaled_strain"] == 11.0
    assert row["synced_at"] == NOW


def test_recovery_row_stores_hrv_in_both_units() -> None:
    """Private hrv_rmssd is SECONDS; the public API's is milliseconds.

    Mixing them is a 1000x error, so the row carries the source unit and the
    derived one explicitly rather than leaving a bare `hrv_rmssd`.
    """
    row = recovery_to_row(account=ACCOUNT, payload=CYCLE_RECORD["recovery"], synced_at=NOW)

    assert row["hrv_rmssd_seconds"] == 0.0643
    assert row["hrv_rmssd_milli"] == pytest.approx(64.3)
    # Booleans are bigint 0/1 in this warehouse, never bool.
    assert row["calibrating"] == 0
    assert row["activity_id"] == "sleep-abc"


def test_sleep_and_workout_rows_parse_every_range_column() -> None:
    sleep = sleep_to_row(account=ACCOUNT, payload=CYCLE_RECORD["sleeps"][0], synced_at=NOW)
    workout = workout_to_row(account=ACCOUNT, payload=CYCLE_RECORD["workouts"][0], synced_at=NOW)

    assert sleep["activity_id"] == "sleep-abc"
    assert sleep["start_at"] == datetime(2026, 8, 23, 3, 12, tzinfo=UTC)
    assert sleep["optimal_sleep_start"] == datetime(2026, 8, 23, 3, 0, tzinfo=UTC)
    assert sleep["is_nap"] == 0
    assert workout["activity_id"] == "workout-xyz"
    assert workout["start_at"] == datetime(2026, 8, 22, 18, tzinfo=UTC)
    assert workout["end_at"] == datetime(2026, 8, 22, 19, tzinfo=UTC)
    assert workout["zone_durations_json"] == {"zone_one_milli": 600000}
    assert workout["gps_data_json"] == {"points": []}


def test_sleep_event_rows_index_the_hypnogram_in_order() -> None:
    rows = sleep_event_rows(
        account=ACCOUNT,
        activity_id="sleep-abc",
        payload=[
            {"during": "['2026-08-23T03:12:00.000Z','2026-08-23T04:00:00.000Z')", "type": "LIGHT"},
            {"during": "['2026-08-23T04:00:00.000Z','2026-08-23T04:45:00.000Z')", "type": "SWS"},
        ],
        synced_at=NOW,
    )

    assert [row["event_index"] for row in rows] == [0, 1]
    assert [row["stage"] for row in rows] == ["LIGHT", "SWS"]
    assert rows[0]["started_at"] == datetime(2026, 8, 23, 3, 12, tzinfo=UTC)
    assert rows[1]["ended_at"] == datetime(2026, 8, 23, 4, 45, tzinfo=UTC)


def test_heart_rate_rows_convert_millisecond_epochs_and_record_the_grain() -> None:
    payload = {
        "name": "heart_rate",
        "values": [{"time": 1_787_000_000_000, "data": 61}, {"time": 1_787_000_006_000, "data": 0}],
    }

    rows = heart_rate_samples_to_rows(account=ACCOUNT, payload=payload, step_seconds=6, synced_at=NOW)

    assert rows[0]["sample_at"] == datetime.fromtimestamp(1_787_000_000, tz=UTC)
    assert rows[0]["heart_rate"] == 61
    assert rows[0]["step_seconds"] == 6
    # A zero reading is a real gap marker, not a row to invent.
    assert len(rows) == 1


def test_journal_and_sport_rows_carry_their_keys() -> None:
    journal = journal_entries_to_rows(
        account=ACCOUNT,
        day="2026-08-23",
        payload={
            "entries": [
                {"question_id": 17, "question_text": "Alcohol?", "answer": "false", "behavior_id": 9}
            ]
        },
        synced_at=NOW,
    )
    sports = sports_to_rows(
        account=ACCOUNT,
        payload=[{"id": 1, "name": "Running", "category": "CARDIO", "has_gps": True}],
        synced_at=NOW,
    )

    assert journal[0]["day"] == date(2026, 8, 23)
    assert journal[0]["question_id"] == "17"
    assert journal[0]["answer"] == "false"
    assert journal[0]["behavior_id"] == "9"
    assert sports[0]["sport_id"] == "1"
    assert sports[0]["has_gps"] == 1


def test_documents_keep_tier_two_payloads_raw() -> None:
    row = document_to_row(
        account=ACCOUNT,
        kind="trend",
        doc_key="VO2_MAX",
        payload={"education_carousel": [], "series": [1]},
        collected_at=NOW,
        synced_at=NOW,
    )

    assert row["kind"] == "trend"
    assert row["doc_key"] == "VO2_MAX"
    assert row["raw_json"] == {"education_carousel": [], "series": [1]}
    # A UI payload gets no typed columns; that is the whole point of documents.
    assert set(row) == {"account", "kind", "doc_key", "collected_at", "raw_json", "synced_at", "sync_version"}


# --------------------------------------------------------------- windows ----


def test_backfill_is_bounded_newest_first_and_resumable() -> None:
    floor = datetime(2026, 8, 1, tzinfo=UTC)

    first = plan_windows(
        cursor=EPOCH_UTC,
        now=NOW,
        floor=floor,
        backfill_span=timedelta(days=7),
        lookback=timedelta(days=1),
    )
    assert first.sync_type == "full"
    assert first.windows[0].end == NOW
    assert first.windows[0].start == NOW - timedelta(days=7)
    assert first.next_cursor == NOW - timedelta(days=7)

    second = plan_windows(
        cursor=first.next_cursor,
        now=NOW,
        floor=floor,
        backfill_span=timedelta(days=7),
        lookback=timedelta(days=1),
    )
    # Newest first: the recency window leads, the older backfill slice follows.
    assert [window.sync_type for window in second.windows] == ["incremental", "backfill"]
    assert second.windows[0] == second.windows[0].__class__(NOW - timedelta(days=1), NOW, "incremental")
    assert second.windows[1].end == NOW - timedelta(days=7)
    assert second.windows[1].start == NOW - timedelta(days=14)
    assert second.next_cursor == NOW - timedelta(days=14)
    assert second.backfill_complete is False

    # The floor is never crossed: the last slice stops exactly on it.
    last = plan_windows(
        cursor=floor + timedelta(days=1),
        now=NOW,
        floor=floor,
        backfill_span=timedelta(days=7),
        lookback=timedelta(days=1),
    )
    assert last.windows[-1].start == floor
    assert last.next_cursor == floor

    done = plan_windows(
        cursor=floor,
        now=NOW,
        floor=floor,
        backfill_span=timedelta(days=7),
        lookback=timedelta(days=1),
    )
    assert done.backfill_complete is True
    assert [window.sync_type for window in done.windows] == ["incremental"]
    assert done.next_cursor == floor


# ---------------------------------------------------------------- runner ----


def test_sync_writes_every_collection_and_records_a_watermark_per_collection(monkeypatch) -> None:
    warehouse = FakeWhoopPrivateWarehouse(session=_session_row())
    client = FakeWhoopPrivateClient()

    summaries = _run(monkeypatch, warehouse=warehouse, client=client)

    assert warehouse.ensure_called
    assert warehouse.cycles and warehouse.sleeps and warehouse.recoveries and warehouse.workouts
    assert warehouse.sleep_events and warehouse.heart_rate_samples
    assert warehouse.journal_entries
    assert warehouse.sports and warehouse.documents
    assert {row["collection"] for row in warehouse.state_rows} == set(WHOOP_PRIVATE_COLLECTIONS)
    assert all(row["status"] == "ok" for row in warehouse.state_rows)
    assert summaries[0].records_written > 0
    assert public_whoop_private_sync_summary(summaries[0])["has_token"] is False


def test_six_second_grain_runs_continuously_not_only_inside_workouts(monkeypatch) -> None:
    """Every hour of every day at the finest grain metrics-service serves.

    This used to be the other way round: minute grain all day, six-second grain
    only inside a workout's `during` bounds. The private API in fact serves true
    six-second heart rate for ANY window -- verified against the live API on
    2026-08-26 at one day, sixty days and two hundred and forty days back -- so
    the workout scoping was buying nothing but a second copy of the same
    readings in a second table. There is now one grid, and it is 6.
    """
    warehouse = FakeWhoopPrivateWarehouse(session=_session_row())
    client = FakeWhoopPrivateClient()

    _run(monkeypatch, warehouse=warehouse, client=client)

    heart_rate_calls = [params for endpoint, params in client.calls if endpoint == "heart_rate"]

    assert WHOOP_PRIVATE_HEART_RATE_STEP_SECONDS == 6
    assert heart_rate_calls, "continuous heart rate must be collected"
    assert {call["step"] for call in heart_rate_calls} == {6}
    assert {row["step_seconds"] for row in warehouse.heart_rate_samples} == {6}
    # The workout-scoped collection is gone, not merely unused: a second table
    # of the same readings is a second thing to ask, and one of them would rot.
    assert "workout_heart_rate" not in WHOOP_PRIVATE_COLLECTIONS
    assert not hasattr(warehouse, "insert_whoop_private_workout_heart_rate_samples")


def test_each_chunk_is_written_before_the_next_is_fetched(monkeypatch) -> None:
    """Six-second grain is 3,600 points per six-hour chunk.

    Accumulating a whole run's chunks before one insert was affordable at minute
    grain and is not at 6s: a run's budget of chunks would hold hundreds of
    thousands of rows, each carrying its own raw_json, in memory before the
    first write. Each chunk is flushed as it lands.
    """
    warehouse = FakeWhoopPrivateWarehouse(session=_session_row())

    _run(monkeypatch, warehouse=warehouse, client=FakeWhoopPrivateClient())

    assert len(warehouse.heart_rate_batches) > 1
    assert all(batch for batch in warehouse.heart_rate_batches)


def test_a_rewalk_atomically_replaces_each_fetched_slice(monkeypatch) -> None:
    """Two grids in one table double-count every aggregate.

    Both a retired 60s grain and a phase-shifted 6s grid from an earlier
    sliding window miss the new primary-key timestamps and would survive beside
    the new rows. Each non-empty slice replaces ``[slice.start, slice.end)`` in
    one transaction so only one grid ever survives.
    """
    warehouse = FakeWhoopPrivateWarehouse(session=_session_row())

    _run(monkeypatch, warehouse=warehouse, client=FakeWhoopPrivateClient())

    assert warehouse.heart_rate_replaces
    assert len(warehouse.heart_rate_replaces) == len(warehouse.heart_rate_batches)
    for replace, batch in zip(warehouse.heart_rate_replaces, warehouse.heart_rate_batches, strict=True):
        assert all(replace["start"] <= row["sample_at"] < replace["end"] for row in batch)


def test_overlapping_phase_shifted_heart_rate_fetches_leave_one_grid(monkeypatch) -> None:
    """Two overlapping fetches with shifted 6s phases must leave exactly one grid in the overlap."""
    run1_now = NOW
    run2_now = NOW + timedelta(minutes=15, seconds=2)
    state = {
        (ACCOUNT, "heart_rate"): {
            "watermark_updated_at": NOW - timedelta(days=30),
            "last_sync_type": "incremental",
            "status": "ok",
            "collection_signature": whoop_private_collection_signature("heart_rate"),
            "updated_at": NOW - timedelta(minutes=15),
        }
    }
    warehouse = FakeWhoopPrivateWarehouse(
        state=state,
        session=_session_row(),
        earliest_cycle_day=(NOW - timedelta(days=30)).date(),
    )

    class PhaseShiftedHeartRateClient(FakeWhoopPrivateClient):
        def heart_rate(self, *, user_id, start, end, step):
            self._record("heart_rate", user_id=user_id, start=start, end=end, step=step)
            # Emit a clean 6s grid anchored to `start` (mimicking metrics-service).
            values = []
            cursor = start
            bpm = 70 if int(start.timestamp()) % 6 == 0 else 75
            while cursor < end:
                values.append({"time": int(cursor.timestamp() * 1000), "data": bpm})
                cursor += timedelta(minutes=5)
            return {"name": "heart_rate", "start": int(start.timestamp() * 1000), "values": values}

    client = PhaseShiftedHeartRateClient()
    _run(monkeypatch, warehouse=warehouse, client=client, now=run1_now)
    # Persist state from run 1 so run 2 is an incremental overlap.
    for row in warehouse.state_rows:
        warehouse.state[(row["account"], row["collection"])] = row
    warehouse.state_rows.clear()

    _run(monkeypatch, warehouse=warehouse, client=client, now=run2_now)

    run1_start = run1_now - timedelta(hours=6)
    run2_start = run2_now - timedelta(hours=6)
    in_overlap = [
        row for row in warehouse.heart_rate_samples if run2_start <= row["sample_at"] < run1_now
    ]
    before_overlap = [
        row for row in warehouse.heart_rate_samples if run1_start <= row["sample_at"] < run2_start
    ]
    after_overlap = [
        row for row in warehouse.heart_rate_samples if run1_now <= row["sample_at"] < run2_now
    ]

    assert before_overlap, "non-overlapping earlier rows from run 1 must be preserved"
    assert all(row["heart_rate"] == 70 for row in before_overlap)
    assert in_overlap, "overlap must contain run 2's grid"
    assert {row["heart_rate"] for row in in_overlap} == {75}, (
        "overlap must hold only run 2's phase-shifted grid, with zero leftover run-1 rows"
    )
    assert {int(row["sample_at"].timestamp()) % 6 for row in in_overlap} == {2}
    assert after_overlap, "new tail rows from run 2 must be stored"


def test_empty_heart_rate_response_does_not_wipe_stored_samples(monkeypatch) -> None:
    """An empty or all-zero API response must never delete existing stored samples."""
    existing_sample = {
        "account": ACCOUNT,
        "sample_at": NOW - timedelta(hours=2),
        "heart_rate": 64,
        "step_seconds": 6,
        "raw_json": {"data": 64},
        "synced_at": NOW - timedelta(minutes=15),
        "sync_version": 1,
    }
    state = {
        (ACCOUNT, "heart_rate"): {
            "watermark_updated_at": NOW - timedelta(days=30),
            "last_sync_type": "incremental",
            "status": "ok",
            "collection_signature": whoop_private_collection_signature("heart_rate"),
            "updated_at": NOW - timedelta(minutes=15),
        }
    }
    warehouse = FakeWhoopPrivateWarehouse(
        state=state,
        session=_session_row(),
        earliest_cycle_day=(NOW - timedelta(days=30)).date(),
    )
    warehouse.heart_rate_samples.append(existing_sample)

    class EmptyHeartRateClient(FakeWhoopPrivateClient):
        def heart_rate(self, *, user_id, start, end, step):
            self._record("heart_rate", user_id=user_id, start=start, end=end, step=step)
            return {
                "name": "heart_rate",
                "start": int(start.timestamp() * 1000),
                "values": [{"time": int(start.timestamp() * 1000), "data": 0}],
            }

    _run(monkeypatch, warehouse=warehouse, client=EmptyHeartRateClient())

    assert not warehouse.heart_rate_replaces
    assert warehouse.heart_rate_samples == [existing_sample]


def test_boundary_samples_outside_slice_bounds_are_not_written(monkeypatch) -> None:
    """Samples returned slightly before slice.start or on slice.end must not leak into neighbors."""
    state = {
        (ACCOUNT, "heart_rate"): {
            "watermark_updated_at": NOW - timedelta(days=30),
            "last_sync_type": "incremental",
            "status": "ok",
            "collection_signature": whoop_private_collection_signature("heart_rate"),
            "updated_at": NOW - timedelta(minutes=15),
        }
    }
    warehouse = FakeWhoopPrivateWarehouse(
        state=state,
        session=_session_row(),
        earliest_cycle_day=(NOW - timedelta(days=30)).date(),
    )

    class LeakyBoundaryClient(FakeWhoopPrivateClient):
        def heart_rate(self, *, user_id, start, end, step):
            self._record("heart_rate", user_id=user_id, start=start, end=end, step=step)
            return {
                "name": "heart_rate",
                "start": int(start.timestamp() * 1000),
                "values": [
                    {"time": int((start - timedelta(milliseconds=200)).timestamp() * 1000), "data": 60},
                    {"time": int((start + timedelta(seconds=6)).timestamp() * 1000), "data": 65},
                    {"time": int(end.timestamp() * 1000), "data": 70},
                ],
            }

    _run(monkeypatch, warehouse=warehouse, client=LeakyBoundaryClient())

    assert [row["heart_rate"] for row in warehouse.heart_rate_samples] == [65]


def test_heart_rate_api_error_preserves_stored_samples_and_old_signature(monkeypatch) -> None:
    """A failing API call must never wipe existing samples or advance collection_signature."""
    existing_sample = {
        "account": ACCOUNT,
        "sample_at": NOW - timedelta(hours=2),
        "heart_rate": 64,
        "step_seconds": 6,
        "raw_json": {"data": 64},
        "synced_at": NOW - timedelta(minutes=15),
        "sync_version": 1,
    }
    state = {
        (ACCOUNT, "heart_rate"): {
            "watermark_updated_at": NOW - timedelta(days=30),
            "last_sync_type": "backfill",
            "status": "ok",
            "collection_signature": "step=6",
            "updated_at": NOW - timedelta(minutes=15),
        }
    }
    warehouse = FakeWhoopPrivateWarehouse(
        state=state,
        session=_session_row(),
        earliest_cycle_day=(NOW - timedelta(days=30)).date(),
    )
    warehouse.heart_rate_samples.append(existing_sample)

    class FailingHeartRateClient(FakeWhoopPrivateClient):
        def heart_rate(self, *, user_id, start, end, step):
            self._record("heart_rate", user_id=user_id, start=start, end=end, step=step)
            raise RuntimeError("transient metrics-service 503")

    with pytest.raises(RuntimeError, match="heart_rate: transient metrics-service 503"):
        _run(monkeypatch, warehouse=warehouse, client=FailingHeartRateClient())

    assert not warehouse.heart_rate_replaces
    assert warehouse.heart_rate_samples == [existing_sample]
    recorded = next(row for row in warehouse.state_rows if row["collection"] == "heart_rate")
    assert recorded["status"] == "failed"
    assert recorded["collection_signature"] == "step=6"


def test_changing_the_heart_rate_grain_rewalks_every_day_it_owns(monkeypatch) -> None:
    """The stored signature is what makes the re-walk automatic.

    Switching the step or slice-replace semantics is not a going-forward change:
    every historic row was produced under the old rule, and a cursor that has
    already reached the floor would never revisit them. The collection records
    what its rows depend on, and a run that reads a different signature starts
    the backfill again from now -- the same contract `adapter_signature` gives
    the timeline.
    """
    finished = {
        (ACCOUNT, "heart_rate"): {
            # A cursor that has already walked back past the floor under the
            # pre-single-grid signature: without a signature bump this
            # collection is DONE and re-walks nothing, forever.
            "watermark_updated_at": datetime(2025, 1, 1, tzinfo=UTC),
            "last_sync_type": "backfill",
            "status": "ok",
            "collection_signature": "step=6",
            "updated_at": NOW,
        }
    }
    warehouse = FakeWhoopPrivateWarehouse(state=finished, session=_session_row())
    client = FakeWhoopPrivateClient()

    _run(monkeypatch, warehouse=warehouse, client=client)

    heart_rate_calls = [params for endpoint, params in client.calls if endpoint == "heart_rate"]
    assert heart_rate_calls, "a changed signature must re-fetch"
    assert max(call["end"] for call in heart_rate_calls) == NOW, "the re-walk restarts at now"
    recorded = next(row for row in warehouse.state_rows if row["collection"] == "heart_rate")
    assert recorded["collection_signature"] == whoop_private_collection_signature("heart_rate")
    assert recorded["collection_signature"] == "step=6;single_grid=1"
    # Not resumed from 2025-01-01: the cursor is back to one backfill span
    # below now, which is where a walk that starts over stores itself.
    assert recorded["watermark_updated_at"] == NOW - timedelta(hours=12)


def test_an_unchanged_signature_resumes_instead_of_restarting(monkeypatch) -> None:
    cursor = NOW - timedelta(days=2)
    state = {
        (ACCOUNT, "heart_rate"): {
            "watermark_updated_at": cursor,
            "last_sync_type": "backfill",
            "status": "ok",
            "collection_signature": whoop_private_collection_signature("heart_rate"),
            "updated_at": NOW,
        }
    }
    warehouse = FakeWhoopPrivateWarehouse(state=state, session=_session_row())
    client = FakeWhoopPrivateClient()

    _run(monkeypatch, warehouse=warehouse, client=client)

    backfill_ends = [
        params["end"]
        for endpoint, params in client.calls
        if endpoint == "heart_rate" and params["end"] <= cursor
    ]
    assert backfill_ends, "the backfill must resume at the stored watermark"
    assert max(backfill_ends) == cursor


def test_the_heart_rate_backfill_stops_at_the_accounts_first_cycle(monkeypatch) -> None:
    """A member has no heart rate before they had a WHOOP.

    Left at `full_sync_start`, the walk spends ten years of runs asking for
    windows that cannot contain a reading -- which is exactly what production
    did, walking months past the account's first cycle.
    """
    first_cycle = date(2026, 8, 20)
    state = {
        (ACCOUNT, "heart_rate"): {
            "watermark_updated_at": datetime(2026, 8, 20, 6, tzinfo=UTC),
            "last_sync_type": "backfill",
            "status": "ok",
            "collection_signature": whoop_private_collection_signature("heart_rate"),
            "updated_at": NOW,
        }
    }
    warehouse = FakeWhoopPrivateWarehouse(
        state=state, session=_session_row(), earliest_cycle_day=first_cycle
    )
    client = FakeWhoopPrivateClient()

    _run(monkeypatch, warehouse=warehouse, client=client)

    floor = datetime(2026, 8, 20, tzinfo=UTC)
    heart_rate_calls = [params for endpoint, params in client.calls if endpoint == "heart_rate"]
    assert all(call["start"] >= floor for call in heart_rate_calls)
    recorded = next(row for row in warehouse.state_rows if row["collection"] == "heart_rate")
    assert recorded["watermark_updated_at"] == floor


def test_a_retired_collections_state_row_is_removed_not_stranded(monkeypatch) -> None:
    """A row nothing writes again can never be cleared, and it is still read.

    `marts_ops.pipeline_health` judges this pipeline from the STATUS COLUMN of
    every row in its sync-state table. A collection that no longer exists keeps
    whatever status it last recorded forever -- and if that status was `failed`
    or `action_required`, the pipeline reads broken permanently with nothing
    able to fix it, because no run will ever touch that row again. `ok` is the
    lucky case, not the safe one.
    """
    state = {
        (ACCOUNT, "workout_heart_rate"): {
            "watermark_updated_at": NOW - timedelta(days=1),
            "last_sync_type": "follows_cycles",
            "status": WHOOP_PRIVATE_STATUS_ACTION_REQUIRED,
            "error": "a failure only a run of this collection could clear",
            "updated_at": NOW - timedelta(days=1),
        },
        (ACCOUNT, "heart_rate"): {
            "watermark_updated_at": NOW - timedelta(days=1),
            "last_sync_type": "backfill",
            "status": "ok",
            "collection_signature": whoop_private_collection_signature("heart_rate"),
            "updated_at": NOW,
        },
    }
    warehouse = FakeWhoopPrivateWarehouse(state=state, session=_session_row())

    _run(monkeypatch, warehouse=warehouse, client=FakeWhoopPrivateClient())

    assert warehouse.pruned == [
        {"account": ACCOUNT, "keep_collections": (*WHOOP_PRIVATE_COLLECTIONS, "heart_rate_seconds")}
    ]
    assert (ACCOUNT, "workout_heart_rate") not in warehouse.state
    # The live collections are untouched by the prune.
    assert (ACCOUNT, "heart_rate") in warehouse.state


def test_tier_two_endpoints_land_in_documents_with_kind_and_key(monkeypatch) -> None:
    warehouse = FakeWhoopPrivateWarehouse(session=_session_row())
    client = FakeWhoopPrivateClient()

    _run(monkeypatch, warehouse=warehouse, client=client)

    kinds = {(row["kind"], row["doc_key"]) for row in warehouse.documents}
    today = NOW.date().isoformat()
    # Snapshots are kept once per local day, so their history survives.
    assert ("trend", f"VO2_MAX:{today[:7]}") in kinds
    assert ("trend", f"STRESS_DURING_SLEEP:{today[:7]}") in kinds
    assert ("health_tab", today) in kinds
    assert ("strength_prs", today) in kinds
    assert ("weekly_plan", today) in kinds
    assert ("achievements", f"HEALTHSPAN:{today}") in kinds
    assert ("cardio_details", "workout-xyz") in kinds
    assert any(kind == "stress" for kind, _key in kinds)
    assert any(kind == "sleep_deep_dive" for kind, _key in kinds)
    # Trends carry a UI template; none of it becomes a column.
    trend = next(row for row in warehouse.documents if row["kind"] == "trend")
    assert "header_name_display" in trend["raw_json"]


def test_a_stored_workout_with_no_cardio_details_document_is_asked_for_its_route(monkeypatch) -> None:
    # A workout that landed after it had fallen out of the run's newest-N
    # window used to be skipped forever: production held three of them.
    late_start = NOW - timedelta(days=60)
    warehouse = FakeWhoopPrivateWarehouse(session=_session_row())
    warehouse.workouts_without_document["cardio_details"] = [
        ("workout-xyz", NOW - timedelta(hours=3)),  # also in this run: fetched once
        ("workout-late", late_start),
    ]
    client = FakeWhoopPrivateClient()

    _run(monkeypatch, warehouse=warehouse, client=client)

    fetched = [params["activity_id"] for endpoint, params in client.calls if endpoint == "cardio_details"]
    assert fetched == ["workout-xyz", "workout-late"]
    late = next(row for row in warehouse.documents if row["doc_key"] == "workout-late")
    assert late["kind"] == "cardio_details"
    assert late["collected_at"] == late_start


def test_the_missing_route_sweep_shares_the_workout_request_budget(monkeypatch) -> None:
    warehouse = FakeWhoopPrivateWarehouse(session=_session_row())
    warehouse.workouts_without_document["cardio_details"] = [
        (f"workout-old-{index}", NOW - timedelta(days=index)) for index in range(1, 10)
    ]
    client = FakeWhoopPrivateClient()

    _run(monkeypatch, warehouse=warehouse, client=client, WHOOP_PRIVATE_MAX_WORKOUT_REQUESTS="3")

    fetched = [params["activity_id"] for endpoint, params in client.calls if endpoint == "cardio_details"]
    assert fetched == ["workout-xyz", "workout-old-1", "workout-old-2"]


def test_a_second_run_resumes_the_backfill_from_the_stored_watermark(monkeypatch) -> None:
    cursor = NOW - timedelta(days=7)
    state = {
        (ACCOUNT, "cycles"): {
            "watermark_updated_at": cursor,
            "last_sync_type": "backfill",
            "status": "ok",
            "updated_at": cursor,
        }
    }
    warehouse = FakeWhoopPrivateWarehouse(state=state, session=_session_row())
    client = FakeWhoopPrivateClient()

    _run(monkeypatch, warehouse=warehouse, client=client)

    cycle_calls = [params for endpoint, params in client.calls if endpoint == "cycles_details"]
    assert any(call["end"] == cursor for call in cycle_calls), "the older slice resumes at the watermark"
    cycles_state = next(row for row in warehouse.state_rows if row["collection"] == "cycles")
    assert cycles_state["watermark_updated_at"] == NOW - timedelta(days=14)


def test_the_cycles_pass_records_whoops_own_newest_cycle(monkeypatch) -> None:
    """C11: asked over the last three days, independent of the plan's windows."""
    warehouse = FakeWhoopPrivateWarehouse(session=_session_row())
    client = FakeWhoopPrivateClient()

    _run(monkeypatch, warehouse=warehouse, client=client)

    [observation] = warehouse.observations
    assert observation["pipeline"] == "whoop_private"
    assert observation["scope"] == ACCOUNT
    assert observation["upstream_newest_at"] == datetime(2026, 8, 22, 11, 30, tzinfo=UTC)
    assert observation["upstream_newest_id"] == "1234"
    probe = next(params for endpoint, params in client.calls if endpoint == "cycles_details")
    assert (probe["start"], probe["end"]) == (NOW - timedelta(days=3), NOW)


def test_a_rejected_session_records_action_required_once_and_is_then_skippable(monkeypatch) -> None:
    warehouse = FakeWhoopPrivateWarehouse(session=_session_row())
    logger = RecordingLogger()
    client = FakeWhoopPrivateClient(fail_error=WhoopPrivateAuthError("session rejected"))

    with pytest.raises(WhoopPrivateActionRequiredError, match="publish-session"):
        _run(monkeypatch, warehouse=warehouse, client=client, logger=logger)

    assert {row["collection"] for row in warehouse.state_rows} == set(WHOOP_PRIVATE_COLLECTIONS)
    assert {row["status"] for row in warehouse.state_rows} == {WHOOP_PRIVATE_STATUS_ACTION_REQUIRED}
    fingerprint = whoop_private_rejection_fingerprint("refresh-1")
    assert {row["credential_sha256"] for row in warehouse.state_rows} == {fingerprint}
    assert any("publish-session" in warning for warning in logger.warnings)

    # The recorded state is what stops ~96 red runs a day, and it clears itself
    # the moment a different session is published.
    recorded = {
        (row["account"], row["collection"]): row for row in warehouse.state_rows
    }
    assert whoop_private_reauthorization_skip_reason(
        recorded, account=ACCOUNT, refresh_token="refresh-1"
    ) is not None
    assert whoop_private_reauthorization_skip_reason(
        recorded, account=ACCOUNT, refresh_token="a-freshly-published-token"
    ) is None


def test_a_session_the_old_refresh_endpoint_rejected_is_tried_once_on_the_new_one(monkeypatch) -> None:
    """A rejection counts only for the refresh endpoint that gave it.

    Rows written while the sync refreshed through v2 hold the bare token hash.
    That session was never offered to v3, so it gets one request there; when v3
    refuses it too, the next runs send nothing.
    """

    class RejectingHttp:
        def __init__(self):
            self.urls = []

        def request(self, method, url, **_kwargs):
            self.urls.append(url)

            class Response:
                status_code = 400
                headers: dict = {}

                @staticmethod
                def json():
                    return {"__type": "NotAuthorizedException", "message": "Invalid Refresh Token"}

            return Response()

    state = {
        (ACCOUNT, collection): {
            "status": WHOOP_PRIVATE_STATUS_ACTION_REQUIRED,
            "credential_sha256": hashlib.sha256(b"refresh-1").hexdigest(),
        }
        for collection in WHOOP_PRIVATE_COLLECTIONS
    }
    warehouse = FakeWhoopPrivateWarehouse(
        state=state, session=_session_row(access_expires_at=NOW - timedelta(hours=1))
    )
    http = RejectingHttp()

    def run():
        WhoopPrivateSyncRunner(
            settings=_settings(monkeypatch),
            warehouse=warehouse,
            logger=NullLogger(),
            now=lambda: NOW,
            http_factory=lambda: http,
        ).sync_all()

    with pytest.raises(WhoopPrivateActionRequiredError, match="NotAuthorizedException: Invalid Refresh Token"):
        run()
    assert http.urls == ["https://api.prod.whoop.com/auth-service/v3/whoop/"]
    assert all("Invalid Refresh Token" in row["error"] for row in warehouse.state_rows)

    warehouse.state = {(row["account"], row["collection"]): row for row in warehouse.state_rows}
    for _ in range(2):
        with pytest.raises(WhoopPrivateActionRequiredError, match="skipping repeated API calls"):
            run()
    assert len(http.urls) == 1


def test_rate_limiting_ends_the_run_cleanly_instead_of_hammering(monkeypatch) -> None:
    warehouse = FakeWhoopPrivateWarehouse(session=_session_row())
    client = FakeWhoopPrivateClient(fail_error=WhoopPrivateRateLimitedError(retry_after=42))

    summaries = _run(monkeypatch, warehouse=warehouse, client=client)

    assert summaries[0].rate_limited is True
    statuses = {row["status"] for row in warehouse.state_rows}
    assert WHOOP_PRIVATE_STATUS_RATE_LIMITED in statuses
    assert WHOOP_PRIVATE_STATUS_ACTION_REQUIRED not in statuses


def test_an_unexpected_failure_is_recorded_and_fails_the_run(monkeypatch) -> None:
    warehouse = FakeWhoopPrivateWarehouse(session=_session_row())
    client = FakeWhoopPrivateClient(fail_error=RuntimeError("boom refresh-1"), fail_on={"sports_catalog"})

    with pytest.raises(RuntimeError, match="WHOOP private sync failed"):
        _run(monkeypatch, warehouse=warehouse, client=client)

    failed = next(row for row in warehouse.state_rows if row["collection"] == "sports")
    assert failed["status"] == "failed"
    # The session's tokens must never reach a stored error string.
    assert "refresh-1" not in failed["error"]


def test_a_never_published_session_asks_for_setup_without_a_red_run(monkeypatch) -> None:
    warehouse = FakeWhoopPrivateWarehouse(session=None)
    logger = RecordingLogger()

    summaries = _run(monkeypatch, warehouse=warehouse, logger=logger)

    assert summaries[0].skipped_reason
    assert "publish-session" in summaries[0].skipped_reason
    assert {row["status"] for row in warehouse.state_rows} == {WHOOP_PRIVATE_STATUS_ACTION_REQUIRED}


def test_an_expired_refresh_window_is_action_required_not_a_doomed_refresh(monkeypatch) -> None:
    warehouse = FakeWhoopPrivateWarehouse(
        session=_session_row(refresh_expires_at=NOW - timedelta(days=1))
    )
    client = FakeWhoopPrivateClient()

    with pytest.raises(WhoopPrivateActionRequiredError, match="publish-session"):
        _run(monkeypatch, warehouse=warehouse, client=client)

    assert client.calls == []
    assert {row["status"] for row in warehouse.state_rows} == {WHOOP_PRIVATE_STATUS_ACTION_REQUIRED}


def test_session_rotation_is_persisted_so_the_thirty_day_window_slides(monkeypatch) -> None:
    """Every refresh mints a new refresh token; persisting it is what keeps the
    source hands-off forever."""

    class FakeHttp:
        def __init__(self):
            self.calls = []

        def request(self, method, url, **kwargs):
            self.calls.append((method, url, kwargs))

            class Response:
                status_code = 200

                @staticmethod
                def json():
                    return {
                        "AuthenticationResult": {
                            "AccessToken": "access-2",
                            "ExpiresIn": 86_400,
                            "RefreshToken": "refresh-2",
                        }
                    }

            return Response()

    warehouse = FakeWhoopPrivateWarehouse(session=_session_row())
    settings = _settings(monkeypatch)
    runner = WhoopPrivateSyncRunner(
        settings=settings,
        warehouse=warehouse,
        logger=NullLogger(),
        now=lambda: NOW,
        http_factory=lambda: FakeHttp(),
    )
    session = session_from_row(_session_row(), account=ACCOUNT)

    client = runner._build_client(settings.whoop_private, session)
    assert isinstance(client, WhoopPrivateClient)
    client.refresh()

    assert warehouse.rotations[0]["expected_refresh_token"] == "refresh-1"
    assert warehouse.rotations[0]["refresh_token"] == "refresh-2"
    assert warehouse.rotations[0]["access_token"] == "access-2"
    assert warehouse.rotations[0]["refresh_expires_at"] == NOW + timedelta(seconds=2_592_000)

    # A second rotation compares against the token it actually refreshed from.
    client.refresh()
    assert warehouse.rotations[1]["expected_refresh_token"] == "refresh-2"


# ------------------------------------------- one early refresh per login ----

REFRESH_URL = "https://api.prod.whoop.com/auth-service/v3/whoop/"
PUBLISHED = NOW - timedelta(minutes=5)


class LoginWarehouse(FakeWhoopPrivateWarehouse):
    """Keeps sessions by account label, and state and rotations between runs."""

    def __init__(self) -> None:
        super().__init__()
        self.sessions: dict[str, dict] = {}
        self.lose_rotations = False

    def publish(self, *, account=ACCOUNT, refresh_token="refresh-1", at=PUBLISHED, **overrides) -> None:
        row = _session_row(account=account, refresh_token=refresh_token, published_at=at, updated_at=at)
        self.sessions[account] = {**row, **overrides}

    def load_whoop_private_session(self, *, account):
        return self.sessions.get(account)

    def rotate_whoop_private_session(self, *, account, expected_refresh_token, **rotation):
        if self.lose_rotations:
            raise ProcessDied
        assert self.sessions[account]["refresh_token"] == expected_refresh_token
        self.sessions[account].update(rotation)

    def insert_whoop_private_sync_state(self, **row):
        super().insert_whoop_private_sync_state(**row)
        self.state[(row["account"], row["collection"])] = row

    @property
    def early_refreshes(self) -> list[dict]:
        return [row for (_, collection), row in self.state.items() if collection.startswith("early_refresh:")]

    @property
    def collection_statuses(self) -> set[str]:
        return {self.state[(ACCOUNT, collection)]["status"] for collection in WHOOP_PRIVATE_COLLECTIONS}


class ProcessDied(BaseException):
    """The run ends here: not an Exception, so nothing in the sync can handle it."""


class LoginHttp:
    """WHOOP's server: answers a refresh as told, and GETs by whether the bearer is live."""

    def __init__(self, warehouse) -> None:
        self.warehouse = warehouse
        self.refreshed: list[str] = []
        self.bearers: list[str] = []
        self.marked_before_refresh: list[bool] = []
        self.answer: object = "rotate"
        self.live = True

    def request(self, method, url, *, headers, **kwargs):
        if method == "POST":
            assert url == REFRESH_URL
            offered = json.loads(kwargs["data"])["AuthParameters"]["REFRESH_TOKEN"]
            self.refreshed.append(offered)
            self.marked_before_refresh.append(bool(self.warehouse.early_refreshes))
            if isinstance(self.answer, BaseException):
                raise self.answer
            if self.answer == "refuse":
                return FakeAnswer(
                    400,
                    {
                        "__type": "NotAuthorizedException",
                        "message": f"Incorrect username or password. {offered} access-1 {ACCOUNT}",
                    },
                    {"x-amzn-errortype": "NotAuthorizedException:", "x-amzn-requestid": "req-1", "server": "edge"},
                )
            result = {"AccessToken": "access-2", "ExpiresIn": 86_400}
            if self.answer == "rotate":
                result["RefreshToken"] = "refresh-2"
            return FakeAnswer(200, {"AuthenticationResult": result})
        self.bearers.append(headers["authorization"])
        if not self.live:
            return FakeAnswer(401, {})
        return FakeAnswer(200, {"profile": {"user_id": 42, "timezone_offset": "-04:00"}})


class FakeAnswer:
    def __init__(self, status_code, payload, headers=None) -> None:
        self.status_code = status_code
        self.headers = headers or {}
        self.text = json.dumps(payload)
        self._payload = payload

    def json(self):
        return self._payload


class LogLines(RecordingLogger):
    def info(self, message, *args, **kwargs):
        self.warning(message, *args, **kwargs)


class Login:
    """One simulated WHOOP login and the production job that syncs it."""

    def __init__(self, monkeypatch) -> None:
        self.monkeypatch = monkeypatch
        self.warehouse = LoginWarehouse()
        self.http = LoginHttp(self.warehouse)
        self.log = LogLines()

    def sync(self, *, now=NOW, account=ACCOUNT) -> None:
        runner = WhoopPrivateSyncRunner(
            settings=_settings(self.monkeypatch, WHOOP_PRIVATE_ACCOUNT=account),
            warehouse=self.warehouse,
            logger=self.log,
            now=lambda: now,
            http_factory=lambda: self.http,
        )

        # The collections have their own tests; here each just makes one request.
        def one_request(*, client, state, synced_at, **_kwargs):
            client.get_json("/any")
            return 1, "incremental", synced_at

        self.monkeypatch.setattr(runner, "_sync_collection", one_request)
        runner.sync_all()


@pytest.fixture
def login(monkeypatch) -> Login:
    return Login(monkeypatch)


@pytest.mark.parametrize(
    ("answer", "outcome", "refresh_token", "said"),
    [("rotate", "new_refresh_token", "refresh-2", "yes"), ("keep", "same_refresh_token", "refresh-1", "no")],
)
def test_a_newly_published_login_is_refreshed_once_on_its_first_sync(login, answer, outcome, refresh_token, said) -> None:
    login.warehouse.publish()
    login.http.answer = answer

    for tick in range(4):
        login.sync(now=NOW + tick * timedelta(minutes=15))

    assert login.http.refreshed == ["refresh-1"]
    assert login.http.marked_before_refresh == [True]
    stored = login.warehouse.sessions[ACCOUNT]
    assert (stored["access_token"], stored["refresh_token"]) == ("access-2", refresh_token)
    assert set(login.http.bearers) == {"bearer access-2"}
    [early] = login.warehouse.early_refreshes
    assert (early["status"], early["last_sync_type"], early["error"]) == ("ok", outcome, "")
    assert login.warehouse.collection_statuses == {"ok"}
    [line] = [line for line in login.log.warnings if "early refresh" in line]
    assert line.endswith(f"new refresh token (fingerprint changed): {said}")
    assert "refresh-" not in line and "access-" not in line


def test_a_login_refused_while_fresh_syncs_on_and_asks_for_a_sign_in_only_at_expiry(login) -> None:
    login.warehouse.publish()
    login.http.answer = "refuse"

    for tick in range(3):
        login.sync(now=NOW + tick * timedelta(minutes=15))

    assert login.http.refreshed == ["refresh-1"]
    assert set(login.http.bearers) == {"bearer access-1"}
    assert login.warehouse.collection_statuses == {"ok"}
    [early] = login.warehouse.early_refreshes
    assert early["status"] == "refused_while_fresh"
    assert early["status"] not in pipeline("whoop_private").state.error_statuses
    assert early["status"] not in pipeline("whoop_private").state.attention_statuses
    [line] = [line for line in login.log.warnings if "early refresh" in line]
    for text in (early["error"], line):
        assert "refused while fresh: HTTP 400, NotAuthorizedException: Incorrect username or password." in text
        assert "x-amzn-errortype=NotAuthorizedException, x-amzn-requestid=req-1, server=edge, via=none, body=" in text
        assert not any(private in text for private in ("refresh-1", "access-1", ACCOUNT))

    # The normal refresh time: twelve hours after NOW, less the skew.
    expiry = NOW + timedelta(hours=12)
    login.sync(now=expiry - timedelta(minutes=6))
    assert login.http.refreshed == ["refresh-1"]
    with pytest.raises(WhoopPrivateActionRequiredError, match="NotAuthorizedException"):
        login.sync(now=expiry)
    assert login.http.refreshed == ["refresh-1"] * 2
    assert login.warehouse.collection_statuses == {WHOOP_PRIVATE_STATUS_ACTION_REQUIRED}
    error = login.warehouse.state[(ACCOUNT, "cycles")]["error"]
    assert "x-amzn-requestid=req-1" in error
    assert not any(private in error for private in ("refresh-1", "access-1", ACCOUNT))


def test_a_401_after_an_early_refusal_does_not_offer_the_refused_token_again(login) -> None:
    login.warehouse.publish()
    login.http.answer = "refuse"
    login.sync()
    login.http.live = False

    with pytest.raises(WhoopPrivateActionRequiredError, match="already refused"):
        login.sync(now=NOW + timedelta(minutes=15))

    assert login.http.refreshed == ["refresh-1"]


def test_a_run_that_dies_before_storing_the_new_pair_has_used_the_early_refresh(login) -> None:
    login.warehouse.publish()
    login.warehouse.lose_rotations = True
    with pytest.raises(ProcessDied):
        login.sync()
    [early] = login.warehouse.early_refreshes
    assert early["status"] == "started"

    login.warehouse.lose_rotations = False
    for tick in range(1, 4):
        login.sync(now=NOW + tick * timedelta(minutes=15))

    assert login.http.refreshed == ["refresh-1"]
    assert set(login.http.bearers) == {"bearer access-1"}


def test_a_new_pair_that_cannot_be_stored_fails_the_run_and_is_not_asked_for_again(login, monkeypatch) -> None:
    login.warehouse.publish()

    def refuse_the_row(**_rotation):
        raise RuntimeError("database is down")

    with monkeypatch.context() as patch:
        patch.setattr(login.warehouse, "rotate_whoop_private_session", refuse_the_row)
        with pytest.raises(RuntimeError, match="database is down"):
            login.sync()
    login.sync(now=NOW + timedelta(minutes=15))

    assert login.http.refreshed == ["refresh-1"]


def test_an_early_refresh_whoop_never_answers_is_not_a_refusal_and_not_repeated(login) -> None:
    login.warehouse.publish()
    login.http.answer = TimeoutError("timed out sending refresh-1")

    for tick in range(3):
        login.sync(now=NOW + tick * timedelta(minutes=15))

    assert login.http.refreshed == ["refresh-1"]
    [early] = login.warehouse.early_refreshes
    assert early["status"] == "unanswered"
    assert early["error"].startswith("[client id match: unknown, ")
    assert early["error"].endswith("] timed out sending [redacted]")
    assert login.warehouse.collection_statuses == {"ok"}


@pytest.mark.parametrize("answer", ["rotate", "refuse", ProcessDied()])
def test_the_same_login_under_a_second_account_label_gets_no_second_early_refresh(login, answer) -> None:
    login.warehouse.publish()
    login.http.answer = answer
    try:
        login.sync()
    except ProcessDied:
        pass

    later = NOW + timedelta(minutes=15)
    for account in ("second@example.com", ACCOUNT):
        login.warehouse.publish(account=account, at=later)
        login.sync(account=account, now=later)
        login.sync(account=account, now=later + timedelta(minutes=15))

    assert login.http.refreshed == ["refresh-1"]
    [early] = login.warehouse.early_refreshes
    assert early["account"] == ""


def test_a_different_login_gets_its_own_early_refresh(login) -> None:
    login.http.answer = "keep"
    for index, refresh_token in enumerate(("refresh-1", "refresh-9", "refresh-1")):
        at = NOW + index * timedelta(hours=1)
        login.warehouse.publish(refresh_token=refresh_token, at=at)
        login.sync(now=at + timedelta(minutes=5))

    assert login.http.refreshed == ["refresh-1", "refresh-9"]


@pytest.mark.parametrize("answer", ["rotate", "refuse"])
def test_a_token_due_at_its_first_sync_takes_the_normal_refresh(login, answer) -> None:
    login.warehouse.publish(access_expires_at=NOW + timedelta(minutes=1))
    login.http.answer = answer

    if answer == "refuse":
        with pytest.raises(WhoopPrivateActionRequiredError):
            login.sync()
        assert login.warehouse.collection_statuses == {WHOOP_PRIVATE_STATUS_ACTION_REQUIRED}
    else:
        login.sync()
        login.sync(now=NOW + timedelta(minutes=15))

    assert login.http.refreshed == ["refresh-1"]
    assert login.warehouse.early_refreshes == []


def test_a_login_already_rotated_is_not_refreshed_early(login) -> None:
    login.warehouse.publish(updated_at=PUBLISHED + timedelta(minutes=1))

    login.sync()

    assert login.http.refreshed == []


def test_a_disabled_source_does_not_call_the_api(monkeypatch) -> None:
    warehouse = FakeWhoopPrivateWarehouse(session=_session_row())
    client = FakeWhoopPrivateClient()

    summaries = _run(
        monkeypatch,
        warehouse=warehouse,
        client=client,
        WHOOP_PRIVATE_ENABLED="0",
    )

    assert client.calls == []
    assert summaries[0].skipped_reason


def test_every_row_mapper_fills_exactly_its_warehouse_column_tuple() -> None:
    """The mappers and `postgres.py` must agree column for column.

    ``_insert_rows`` reads ``row[column]`` for every declared column, so a
    missing key is a KeyError at write time and an extra key is silently
    dropped -- which is how a typo becomes a permanently empty column.
    """
    from personal_data_warehouse import schema

    synced_at = NOW
    rows_by_columns = [
        (schema.WHOOP_PRIVATE_CYCLE_COLUMNS, cycle_to_row(account=ACCOUNT, payload=CYCLE_RECORD["cycle"], synced_at=synced_at)),
        (schema.WHOOP_PRIVATE_SLEEP_COLUMNS, sleep_to_row(account=ACCOUNT, payload=CYCLE_RECORD["sleeps"][0], synced_at=synced_at)),
        (schema.WHOOP_PRIVATE_RECOVERY_COLUMNS, recovery_to_row(account=ACCOUNT, payload=CYCLE_RECORD["recovery"], synced_at=synced_at)),
        (schema.WHOOP_PRIVATE_WORKOUT_COLUMNS, workout_to_row(account=ACCOUNT, payload=CYCLE_RECORD["workouts"][0], synced_at=synced_at)),
        (
            schema.WHOOP_PRIVATE_SLEEP_EVENT_COLUMNS,
            sleep_event_rows(
                account=ACCOUNT,
                activity_id="sleep-abc",
                payload=[{"during": "['2026-08-23T03:12:00.000Z','2026-08-23T04:00:00.000Z')", "type": "LIGHT"}],
                synced_at=synced_at,
            )[0],
        ),
        (
            schema.WHOOP_PRIVATE_HEART_RATE_SAMPLE_COLUMNS,
            heart_rate_samples_to_rows(
                account=ACCOUNT,
                payload={"values": [{"time": 1_787_000_000_000, "data": 61}]},
                step_seconds=6,
                synced_at=synced_at,
            )[0],
        ),
        (
            schema.WHOOP_PRIVATE_JOURNAL_ENTRY_COLUMNS,
            journal_entries_to_rows(
                account=ACCOUNT,
                day="2026-08-23",
                payload={"entries": [{"question_id": 17, "answer": "false"}]},
                synced_at=synced_at,
            )[0],
        ),
        (
            schema.WHOOP_PRIVATE_SPORT_COLUMNS,
            sports_to_rows(account=ACCOUNT, payload=[{"id": 1, "name": "Running"}], synced_at=synced_at)[0],
        ),
        (
            schema.WHOOP_PRIVATE_DOCUMENT_COLUMNS,
            document_to_row(
                account=ACCOUNT,
                kind="trend",
                doc_key="VO2_MAX",
                payload={},
                collected_at=synced_at,
                synced_at=synced_at,
            ),
        ),
    ]

    for columns, row in rows_by_columns:
        assert set(row) == set(columns), f"row/column drift: {set(row) ^ set(columns)}"


# ------------------------------------------------- strain coach & friends ----


def test_the_strain_coach_target_lands_in_documents(monkeypatch) -> None:
    """The Strain Coach target is the one strain fact no table can reconstruct.

    It is a Tier-2 UI payload, so it stays raw_json under its own kind rather
    than becoming a typed column that goes quietly null on the next restyle.
    """
    warehouse = FakeWhoopPrivateWarehouse(session=_session_row())
    client = FakeWhoopPrivateClient()

    _run(monkeypatch, warehouse=warehouse, client=client)

    strain = [row for row in warehouse.documents if row["kind"] == "strain_deep_dive"]
    assert strain, "the strain deep dive carries score_target / lower_ / higher_optimal_percentage"
    assert strain[0]["doc_key"] == "2026-08-23"
    gauge = strain[0]["raw_json"]["sections"][0]["items"][0]["content"]
    assert gauge["score_target"] == pytest.approx(0.7285798037142287)


def test_behavior_insights_and_the_health_tab_land_in_documents(monkeypatch) -> None:
    warehouse = FakeWhoopPrivateWarehouse(session=_session_row())
    client = FakeWhoopPrivateClient()

    _run(monkeypatch, warehouse=warehouse, client=client)

    kinds = {(row["kind"], row["doc_key"]) for row in warehouse.documents}
    # Behavior insights are per-day: WHOOP's own attribution of journal
    # behaviors to the day's recovery, which nothing else in the warehouse holds.
    assert ("behavior_impact", "2026-08-23") in kinds
    # The health tab is account-state, not a day, so it gets a fixed key.
    assert ("health_tab", "2026-08-23") in kinds


def test_whoop_age_and_pace_of_aging_are_collected_trends(monkeypatch) -> None:
    """WHOOP Age has no other home; the trend carries its whole history."""
    warehouse = FakeWhoopPrivateWarehouse(session=_session_row())
    client = FakeWhoopPrivateClient()

    _run(monkeypatch, warehouse=warehouse, client=client)

    trends = {row["doc_key"].split(":")[0] for row in warehouse.documents if row["kind"] == "trend"}
    assert {"WHOOP_AGE", "PACE_OF_AGING"} <= trends


def test_account_snapshots_with_no_other_home_are_kept_once_per_day(monkeypatch) -> None:
    """The full behavior-impact page, the zone limits and the coach's memory."""
    warehouse = FakeWhoopPrivateWarehouse(session=_session_row())

    _run(monkeypatch, warehouse=warehouse)

    kinds = {(row["kind"], row["doc_key"]) for row in warehouse.documents}
    today = NOW.date().isoformat()
    assert {
        ("behavior_impact_summary", today),
        ("heart_rate_zones", today),
        ("coach_context", today),
    } <= kinds


def test_a_broken_new_snapshot_does_not_cost_the_day_documents(monkeypatch) -> None:
    warehouse = FakeWhoopPrivateWarehouse(session=_session_row())
    client = FakeWhoopPrivateClient(fail_error=WhoopPrivateApiError("HTTP 500"), fail_on={"coach_context"})

    with pytest.raises(RuntimeError, match="documents"):
        _run(monkeypatch, warehouse=warehouse, client=client)

    kinds = {row["kind"] for row in warehouse.documents}
    assert {"stress", "health_tab", "trend", "cardio_details"} <= kinds


def test_an_itemless_behavior_card_holds_less_than_one_with_behaviors() -> None:
    def card(items):
        return {
            "account": ACCOUNT,
            "kind": "behavior_impact",
            "doc_key": "2026-08-22",
            "synced_at": NOW,
            "raw_json": {"impact_summary_card": {"content": {"title": "BEHAVIOR INSIGHTS", "items": items}}},
        }

    named = document_substance(card([{"title_display": "Made-up habit", "trend": "POSITIVE"}]))
    assert named > document_substance(card([])) > 0


def test_naps_only_the_public_feed_has_get_their_hypnogram_once(monkeypatch) -> None:
    start = NOW - timedelta(days=90)
    warehouse = FakeWhoopPrivateWarehouse(session=_session_row())
    warehouse.naps_without_sleep_events = [("nap-1", start)]
    client = FakeWhoopPrivateClient()

    _run(monkeypatch, warehouse=warehouse, client=client)

    assert "nap-1" in [params["activity_id"] for endpoint, params in client.calls if endpoint == "sleep_events"]
    assert [row["stage"] for row in warehouse.sleep_events if row["activity_id"] == "nap-1"] == ["LIGHT", "SWS"]
    # The stored answer is the cursor, so a nap WHOOP has no stages for is not asked again.
    (asked,) = [row for row in warehouse.documents if row["kind"] == "nap_sleep_events"]
    assert (asked["doc_key"], asked["collected_at"]) == ("nap-1", start)


# -------------------------------------------------------- trend backfill ----


def test_a_failing_old_chart_does_not_cost_the_daily_snapshots(monkeypatch) -> None:
    """WHOOP serves no past copy of a snapshot, but an old chart can be asked for again."""

    class Client(FakeWhoopPrivateClient):
        def trend(self, *, metric, end_date):
            if end_date != NOW.date().isoformat():
                raise WhoopPrivateApiError("HTTP 500")
            return super().trend(metric=metric, end_date=end_date)

    warehouse = FakeWhoopPrivateWarehouse(session=_session_row(), earliest_cycle_day=date(2025, 7, 15))

    with pytest.raises(RuntimeError, match="documents"):
        _run(monkeypatch, warehouse=warehouse, client=Client())

    assert {"behavior_impact_summary", "heart_rate_zones", "coach_context"} <= {
        row["kind"] for row in warehouse.documents
    }


def _stored_trend(metric: str, month: str) -> dict:
    return {"account": ACCOUNT, "kind": "trend", "doc_key": f"{metric}:{month}", "raw_json": {}, "synced_at": NOW}


@pytest.mark.parametrize(
    ("stored", "asked"),
    [
        # A chart holds six months, so each step goes back five.
        (["2026-08", "2026-07"], ("2026-02-28", "2026-02")),
        (["2026-08", "2026-02"], ("2025-09-30", "2025-09")),
        # The oldest chart already reaches the account's first cycle.
        (["2026-08", "2025-12"], None),
    ],
)
def test_trend_history_walks_back_to_the_first_cycle(monkeypatch, stored, asked) -> None:
    warehouse = FakeWhoopPrivateWarehouse(
        session=_session_row(),
        earliest_cycle_day=date(2025, 7, 15),
        stored_documents=[_stored_trend("STEPS", month) for month in stored],
    )
    client = FakeWhoopPrivateClient()

    _run(monkeypatch, warehouse=warehouse, client=client, WHOOP_PRIVATE_TREND_METRICS="STEPS")

    today = NOW.date().isoformat()
    ends = [params["end_date"] for endpoint, params in client.calls if endpoint == "trend"]
    assert ends == [today, *([asked[0]] if asked else [])]
    if asked:
        row = next(row for row in warehouse.documents if row["doc_key"] == f"STEPS:{asked[1]}")
        # Dated by the chart, not by the fetch: the view infers years from it.
        assert row["collected_at"].date().isoformat() == asked[0]


# ------------------------------------------------------ document backfill ----


def test_day_documents_backfill_towards_the_first_cycle(monkeypatch) -> None:
    """Historic days are walked backwards, bounded per run.

    The floor is the account's first cycle, not `full_sync_start`: a member has
    no deep dives before they had a WHOOP, and walking to 2015 would spend
    thousands of requests re-confirming that.
    """
    warehouse = FakeWhoopPrivateWarehouse(
        session=_session_row(),
        earliest_cycle_day=date(2026, 8, 18),
    )
    client = FakeWhoopPrivateClient()

    _run(
        monkeypatch,
        warehouse=warehouse,
        client=client,
        WHOOP_PRIVATE_DOCUMENTS_BACKFILL_DAYS_PER_RUN="2",
    )

    days = sorted({row["doc_key"] for row in warehouse.documents if row["kind"] == "strain_deep_dive"})
    # The lookback day (today) plus two backfilled days, newest first.
    assert days == ["2026-08-21", "2026-08-22", "2026-08-23"]


def test_a_backfilled_day_is_never_fetched_twice(monkeypatch) -> None:
    """The documents table is the cursor, so a resumed run skips what it has."""
    stored = [
        {"account": ACCOUNT, "kind": kind, "doc_key": day}
        for kind in WhoopPrivateSyncRunner.DAY_DOCUMENT_KINDS
        for day in ("2026-08-22", "2026-08-21")
    ]
    warehouse = FakeWhoopPrivateWarehouse(
        session=_session_row(),
        stored_documents=stored,
        earliest_cycle_day=date(2026, 8, 18),
    )
    client = FakeWhoopPrivateClient()

    _run(
        monkeypatch,
        warehouse=warehouse,
        client=client,
        WHOOP_PRIVATE_DOCUMENTS_BACKFILL_DAYS_PER_RUN="2",
    )

    fetched = sorted(params["day"] for endpoint, params in client.calls if endpoint == "strain_deep_dive")
    # Today is always refreshed (an in-progress day changes); 08-22 and 08-21
    # are already stored, so the budget moves on to the next two older days.
    assert fetched == ["2026-08-19", "2026-08-20", "2026-08-23"]


def test_the_backfill_stops_at_the_first_cycle_and_does_not_run_forever(monkeypatch) -> None:
    stored = [
        {"account": ACCOUNT, "kind": kind, "doc_key": f"2026-08-{day:02d}"}
        for kind in ("strain_deep_dive", "behavior_impact", "stress", "sleep_deep_dive")
        for day in range(18, 23)
    ]
    warehouse = FakeWhoopPrivateWarehouse(
        session=_session_row(),
        stored_documents=stored,
        earliest_cycle_day=date(2026, 8, 18),
    )
    client = FakeWhoopPrivateClient()

    _run(
        monkeypatch,
        warehouse=warehouse,
        client=client,
        WHOOP_PRIVATE_DOCUMENTS_BACKFILL_DAYS_PER_RUN="30",
    )

    fetched = sorted(params["day"] for endpoint, params in client.calls if endpoint == "strain_deep_dive")
    assert fetched == ["2026-08-23"], "nothing older than the first cycle should be requested"


def test_no_document_backfill_before_cycles_have_landed(monkeypatch) -> None:
    """Cycles sync first; with no cycle yet there is no floor, so do not guess."""
    warehouse = FakeWhoopPrivateWarehouse(session=_session_row(), earliest_cycle_day=None)
    client = FakeWhoopPrivateClient()

    _run(
        monkeypatch,
        warehouse=warehouse,
        client=client,
        WHOOP_PRIVATE_DOCUMENTS_BACKFILL_DAYS_PER_RUN="30",
    )

    days = sorted({row["doc_key"] for row in warehouse.documents if row["kind"] == "strain_deep_dive"})
    assert days == ["2026-08-23"]


def test_a_partially_stored_day_only_fetches_the_kinds_it_is_missing(monkeypatch) -> None:
    """`stress` and `sleep_deep_dive` predate the newer kinds, so historic days
    are half-filled. Re-fetching a stored 1.7 MB `stress` day would spend the
    run's budget restating it."""
    stored = [
        {"account": ACCOUNT, "kind": kind, "doc_key": "2026-08-22"}
        for kind in ("stress", "sleep_deep_dive")
    ]
    warehouse = FakeWhoopPrivateWarehouse(
        session=_session_row(),
        stored_documents=stored,
        earliest_cycle_day=date(2026, 8, 22),
    )
    client = FakeWhoopPrivateClient()

    _run(
        monkeypatch,
        warehouse=warehouse,
        client=client,
        WHOOP_PRIVATE_DOCUMENTS_BACKFILL_DAYS_PER_RUN="5",
    )

    day_kinds = {"stress", "sleep_deep_dive", "strain_deep_dive", "behavior_impact"}
    backfilled = {
        endpoint
        for endpoint, params in client.calls
        if endpoint in day_kinds and params.get("day") == "2026-08-22"
    }
    assert backfilled == {"strain_deep_dive", "behavior_impact"}


def test_historic_days_backfill_every_day_keyed_kind(monkeypatch) -> None:
    """Every day-keyed kind gets history, megabytes included.

    `stress` and `sleep_deep_dive` are ~1.7 MB and ~935 KB per day against ~5 KB
    and 326 bytes for the other two, so this is a deliberate storage trade: an
    unpulled history is not recoverable later, and the per-run day budget is the
    dial for making the pull lighter.
    """
    warehouse = FakeWhoopPrivateWarehouse(
        session=_session_row(),
        earliest_cycle_day=date(2026, 8, 21),
    )
    client = FakeWhoopPrivateClient()

    _run(
        monkeypatch,
        warehouse=warehouse,
        client=client,
        WHOOP_PRIVATE_DOCUMENTS_BACKFILL_DAYS_PER_RUN="2",
    )

    historic = {
        (row["kind"], row["doc_key"])
        for row in warehouse.documents
        if row["doc_key"] in {"2026-08-21", "2026-08-22"}
    }
    assert historic == {
        (kind, day)
        for kind in ("stress", "sleep_deep_dive", "strain_deep_dive", "behavior_impact", "health_monitor")
        for day in ("2026-08-21", "2026-08-22")
    }


def test_documents_are_flushed_per_day_not_accumulated(monkeypatch) -> None:
    """A 20-day run would otherwise hold tens of MB of UI payload in memory."""
    warehouse = FakeWhoopPrivateWarehouse(
        session=_session_row(),
        earliest_cycle_day=date(2026, 8, 21),
    )
    client = FakeWhoopPrivateClient()

    _run(
        monkeypatch,
        warehouse=warehouse,
        client=client,
        WHOOP_PRIVATE_DOCUMENTS_BACKFILL_DAYS_PER_RUN="2",
    )

    day_batches = [
        batch
        for batch in warehouse.document_batches
        if {row["doc_key"] for row in batch} <= {"2026-08-21", "2026-08-22", "2026-08-23"}
        and {row["kind"] for row in batch} <= set(WhoopPrivateSyncRunner.DAY_DOCUMENT_KINDS)
    ]
    assert len(day_batches) == 3, "one insert per day, not one insert for the whole run"


# ------------------------------------------------- healthspan, labs, coach ----


def _days(client, endpoint):
    return [params["day"] for name, params in client.calls if name == endpoint]


def test_healthspan_walks_whoops_own_week_chain_to_the_first_week(monkeypatch) -> None:
    warehouse = FakeWhoopPrivateWarehouse(session=_session_row())
    client = FakeWhoopPrivateClient()

    _run(monkeypatch, warehouse=warehouse, client=client)

    # Today is 2026-08-23 (a Sunday, user-local); each payload names the week
    # before it, and the first week's names none.
    assert _days(client, "healthspan") == ["2026-08-23", "2026-08-16", "2026-08-09", "2026-08-02", "2026-07-26"]
    assert [row["week_start"] for row in warehouse.healthspan_weeks] == [
        date(2026, 8, 23),
        date(2026, 8, 16),
        date(2026, 8, 9),
        date(2026, 8, 2),
        date(2026, 7, 26),
    ]
    assert len(warehouse.healthspan_contributors) == 5 * 6
    raw = {(row["kind"], row["doc_key"]) for row in warehouse.documents}
    assert ("healthspan", "2026-07-26") in raw
    assert {("healthspan_bloodwork_insights", p) for p in ("SLEEP", "STRAIN", "FITNESS")} <= raw
    assert ("achievements", "HEALTHSPAN:2026-08-23") in raw


def test_a_stored_healthspan_week_is_stepped_over_by_its_recorded_chain(monkeypatch) -> None:
    warehouse = FakeWhoopPrivateWarehouse(session=_session_row())
    warehouse.healthspan_chain = {date(2026, 8, 16): date(2026, 8, 9), date(2026, 8, 9): date(2026, 8, 2)}
    client = FakeWhoopPrivateClient()

    _run(monkeypatch, warehouse=warehouse, client=client)

    # The current week is always refreshed; stored history is never re-fetched.
    assert _days(client, "healthspan") == ["2026-08-23", "2026-08-02", "2026-07-26"]


def test_the_healthspan_history_walk_is_bounded_per_run(monkeypatch) -> None:
    monkeypatch.setattr("personal_data_warehouse.whoop_private_sync.WHOOP_PRIVATE_HEALTHSPAN_WEEKS_PER_RUN", 2)
    warehouse = FakeWhoopPrivateWarehouse(session=_session_row())
    client = FakeWhoopPrivateClient()

    _run(monkeypatch, warehouse=warehouse, client=client)

    assert _days(client, "healthspan") == ["2026-08-23", "2026-08-16", "2026-08-09"]


def test_a_restyled_healthspan_screen_fails_its_collection_by_name(monkeypatch) -> None:
    class Restyled(FakeWhoopPrivateClient):
        def healthspan(self, *, day):
            self._record("healthspan", day=day)
            return {"unlocked_content": {"whoop_age_amoeba": {"style_values": {"age": 30}}, "items": []}}

    warehouse = FakeWhoopPrivateWarehouse(session=_session_row())

    with pytest.raises(RuntimeError, match="healthspan"):
        _run(monkeypatch, warehouse=warehouse, client=Restyled())

    failed = {row["collection"]: row for row in warehouse.state_rows if row["status"] == "failed"}
    assert set(failed) == {"healthspan"}
    assert "zero contributors" in failed["healthspan"]["error"]
    # Every other collection, labs and coach included, still ran.
    assert warehouse.lab_results and warehouse.coach_messages and warehouse.heart_rate_samples


def test_labs_land_one_row_per_biomarker_with_raw_documents_beside_them(monkeypatch) -> None:
    warehouse = FakeWhoopPrivateWarehouse(session=_session_row())

    _run(monkeypatch, warehouse=warehouse)

    assert {row["biomarker_id"] for row in warehouse.lab_results} == {
        "potassium",
        "estimated_glomerular_filtration_rate",
    }
    kinds = [(row["kind"], row["doc_key"]) for row in warehouse.documents if row["kind"].startswith("advanced_labs")]
    assert ("advanced_labs_test", "test-metabolic") in kinds
    assert ("advanced_labs_biomarker", "potassium") in kinds
    # The history list is the once-a-day cursor, so it is written last: a pass
    # that dies halfway is retried rather than marked done.
    assert kinds[-1] == ("advanced_labs_tests", "current")


def test_labs_are_fetched_at_most_once_a_day(monkeypatch) -> None:
    warehouse = FakeWhoopPrivateWarehouse(
        session=_session_row(),
        state={(ACCOUNT, "labs"): {"collection_signature": "", "watermark_updated_at": NOW - timedelta(hours=2)}},
    )
    warehouse.document_synced_at = {"advanced_labs_tests": {"current": NOW - timedelta(hours=2)}}
    client = FakeWhoopPrivateClient()

    _run(monkeypatch, warehouse=warehouse, client=client)

    assert not [name for name, _ in client.calls if name.startswith("advanced_labs") or name == "biomarker_test"]
    assert warehouse.lab_results == []

    warehouse.document_synced_at = {"advanced_labs_tests": {"current": NOW - timedelta(hours=25)}}
    _run(monkeypatch, warehouse=warehouse, client=client)

    assert warehouse.lab_results


def test_coach_history_is_read_once_page_one_already_holds_everything(monkeypatch) -> None:
    warehouse = FakeWhoopPrivateWarehouse(session=_session_row())
    client = FakeWhoopPrivateClient()

    _run(monkeypatch, warehouse=warehouse, client=client)

    # Page two only repeated page one's tail, so the walk stopped there
    # instead of following next_token forever.
    assert [params["next_token"] for name, params in client.calls if name == "coach_conversations"] == [
        None,
        "page-2",
    ]
    assert {row["conversation_id"] for row in warehouse.coach_messages} == {"conv-today", "conv-oct6", "conv-2025"}


def test_older_coach_conversations_already_stored_are_not_refetched(monkeypatch) -> None:
    monkeypatch.setattr("personal_data_warehouse.whoop_private_sync.WHOOP_PRIVATE_COACH_RECENT_CONVERSATIONS", 1)
    warehouse = FakeWhoopPrivateWarehouse(session=_session_row())
    warehouse.coach_conversation_ids = {"conv-today", "conv-oct6", "conv-2025"}
    client = FakeWhoopPrivateClient()

    _run(monkeypatch, warehouse=warehouse, client=client)

    # The newest conversation can still be growing, so it is always re-read.
    assert [params["conversation_id"] for name, params in client.calls if name == "coach_conversation"] == [
        "conv-today"
    ]


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        # What the live bootstrap actually sends (2026-10-11): no colon. Until
        # then only "-04:00" parsed, so every "user-local" day in this source
        # was silently a UTC day and coach chats were dated four hours early.
        ("-0400", timedelta(hours=-4)),
        ("-04:00", timedelta(hours=-4)),
        ("+0530", timedelta(hours=5, minutes=30)),
        ("+05:30", timedelta(hours=5, minutes=30)),
        ("", timedelta(0)),
        ("garbage", timedelta(0)),
    ],
)
def test_the_bootstrap_timezone_offset_parses_with_or_without_a_colon(value, expected) -> None:
    assert parse_timezone_offset(value) == expected


def test_stored_coach_conversations_are_redated_from_the_list_every_run(monkeypatch) -> None:
    """Messages carry no time, so the list is the only dating source.

    A conversation stored under a wrong date (the colon-less offset above)
    is never re-fetched once it is older than the recent few, so its date
    has to be corrected from the list, not from a re-read.
    """
    warehouse = FakeWhoopPrivateWarehouse(session=_session_row())
    warehouse.coach_conversation_ids = {"conv-today", "conv-oct6", "conv-2025"}

    _run(monkeypatch, warehouse=warehouse)

    dated = {ref.conversation_id: ref for ref in warehouse.coach_redated}
    assert set(dated) == {"conv-today", "conv-oct6", "conv-2025"}
    # 21:15:00 on 2025-11-02 at -04:00 is 01:15 UTC the next day.
    assert dated["conv-2025"].started_at == datetime(2025, 11, 3, 1, 15, tzinfo=UTC)


def test_every_workout_is_asked_for_its_strength_log_and_a_404_is_stored_empty(monkeypatch) -> None:
    # A strength log can be linked to a cardio workout, so the sport does not
    # say which workouts carry one; a workout with none answers 404.
    warehouse = FakeWhoopPrivateWarehouse(session=_session_row())
    warehouse.workouts_without_document["strength_workout"] = [("workout-lift", NOW - timedelta(days=5))]
    client = FakeWhoopPrivateClient()
    client.strength_logs = {"workout-lift": {"activity_id": "workout-lift", "workout_groups": []}}

    _run(monkeypatch, warehouse=warehouse, client=client)

    fetched = [params["activity_id"] for endpoint, params in client.calls if endpoint == "strength_workout"]
    assert fetched == ["workout-xyz", "workout-lift"]
    logs = {row["doc_key"]: row for row in warehouse.documents if row["kind"] == "strength_workout"}
    assert logs["workout-xyz"]["raw_json"] == {}
    assert logs["workout-lift"]["raw_json"]["activity_id"] == "workout-lift"
    assert logs["workout-lift"]["collected_at"] == NOW - timedelta(days=5)
    assert {"account": ACCOUNT, "kind": "strength_workout", "limit": 25} in warehouse.workout_document_lookups
