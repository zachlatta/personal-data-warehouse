"""marts_health views over WHOOP's raw documents, end to end.

Each payload below is trimmed from the live API's shape (2026-10-14) with
invented values: the views walk JSON paths, so a path that is wrong only shows
up as an empty or NULL column, and these tests are what catch it.
"""

from __future__ import annotations

from datetime import UTC, date, datetime

import pytest

from personal_data_warehouse.postgres import PostgresWarehouse
from personal_data_warehouse.whoop_private_sync import document_to_row
from tests.test_marts_layering import _dicts, warehouse  # noqa: F401 - fixture

ACCOUNT = "zach"
NOW = datetime(2026, 10, 14, 2, 0, tzinfo=UTC)

STRENGTH_LOG = {
    "activity_id": "lift-1",
    "weightlifting_workout_id": "wl-1",
    "name": "Lower Body Strength 30",
    "during": "['2025-01-15T10:08:00.319Z','2025-01-15T10:22:31.940Z')",
    "total_effective_volume_kg": 1000.0,
    "scaled_msk_strain_score": 3.8,
    "total_strain_score": 7.9,
    "cardio_strain_score": 5.5,
    "cardio_strain_contribution_percent": 0.6,
    "msk_strain_contribution_percent": 0.4,
    "msk_intensity_percent": 0.25,
    "workout_groups": [
        {
            "workout_exercises": [
                {
                    "sets": [
                        {
                            "weight_kg": 50.0,
                            "number_of_reps": 8,
                            "during": "['2025-01-15T10:08:12.879Z','2025-01-15T10:16:27.522Z')",
                            "msk_total_volume_kg": 400.0,
                            "time_in_seconds": None,
                            "complete": True,
                        },
                        {
                            "weight_kg": 55.0,
                            "number_of_reps": 6,
                            "during": "['2025-01-15T10:17:09.908Z','2025-01-15T10:18:12.824Z')",
                            "msk_total_volume_kg": 330.0,
                            "time_in_seconds": None,
                            "complete": False,
                        },
                    ],
                    "exercise_details": {
                        "exercise_id": "LEGPRESS_PULLEYMACHINE",
                        "name": "Leg Press",
                        "translated_muscle_groups": "Legs",
                        "translated_equipment": "Machine",
                        "translated_movement_pattern": "Squat",
                        "exercise_type": "STRENGTH",
                    },
                }
            ]
        }
    ],
}

STRAIN_DEEP_DIVE = {
    "sections": [
        {
            "items": [
                {
                    "type": "SCORE_GAUGE",
                    "content": {
                        "score_display": "8.0",
                        "gauge_fill_percentage": 0.38,
                        "score_target": 0.6,
                        "lower_optimal_percentage": 0.5,
                        "higher_optimal_percentage": 0.75,
                    },
                }
            ]
        }
    ]
}


def _tile(metric: str, value: str, unit: str, band: str, status: str = "POSITIVE_RANGE") -> dict:
    return {
        "type": "KEY_METRIC_TILE",
        "content": {
            "id": metric,
            "key_metric_tile_title_display": metric.title(),
            "key_metric_tile_stat_value_display": value,
            "key_metric_tile_suffix_display": unit,
            "key_metric_tile_trend_display": band,
            "key_metric_tile_trend_type": status,
        },
    }


HEALTH_MONITOR = {
    "title": "HEALTH MONITOR",
    "items": [
        _tile("RHR", "60", "bpm", "within 57 - 66"),
        _tile("SKIN_TEMPERATURE_FAHRENHEIT", "+0.5", "°F", "within -1.3 to +0.9"),
        _tile("HRV", "28", "ms", "low < 30", "CONCERN_RANGE"),
        {"type": "MENU_ITEM", "content": {}},
    ],
}


def _stat(display: str) -> dict:
    return {"stat_display": display}


STRESS = {
    "stress_state": "BALANCED",
    "gauge": {"gauge_score_display": "2.1", "gauge_subtext_display": "MEDIUM"},
    "stress_graph": {"stress_graph_vow_display": "50% of your time was medium."},
    "trend_list": [
        {
            "header": {"title_display": "TOTAL DAY"},
            "trend_stats": {"low": _stat("10:40"), "medium": _stat("11:35"), "high": _stat("1:45")},
        },
        {
            "header": {"title_display": "SLEEP"},
            "trend_stats": {"low": _stat("5:30"), "medium": _stat("1:00"), "high": _stat("0:15")},
        },
    ],
}


def _trend(points: list[tuple[str, str]], *, units: str | None = None, bars: bool = False) -> dict:
    details = [{"primary_contextual_display": label, "value_display": value} for label, value in points]
    if bars:
        plot = {"bar_groups": [{"bars": [{"data_scrubber_details": d}]} for d in details]}
    else:
        plot = {"segments": [{"points": [{"data_scrubber_details": d} for d in details]}]}
    return {
        "six_month_time_segment": {
            "metrics": [{"metric_units_display": units}],
            "graph": {"plots": [{"type": "BAR_PLOT" if bars else "LINE_PLOT", "plot": plot}]},
        }
    }


def _doc(kind: str, key: str, payload, *, collected_at: datetime = NOW) -> dict:
    return document_to_row(
        account=ACCOUNT, kind=kind, doc_key=key, payload=payload, collected_at=collected_at, synced_at=NOW
    )


def _seed(wh: PostgresWarehouse) -> None:
    wh.ensure_whoop_private_tables()
    wh.insert_whoop_private_documents(
        [
            _doc("strength_workout", "lift-1", STRENGTH_LOG),
            _doc("strength_workout", "walk-1", {}),
            _doc(
                "strength_prs",
                "2026-10-13",
                {"tiles": [{"exercise_id": "LEGPRESS", "name": "Leg Press", "volume_input_value": "100",
                            "volume_input_units": "lbs", "volume_input_format": "WEIGHT"}]},
            ),
            _doc("strength_prs", "2026-10-14", {"tiles": [{"exercise_id": "LEGPRESS", "name": "Leg Press",
                                                           "volume_input_value": "110", "volume_input_units": "lbs"}]}),
            _doc("strain_deep_dive", "2026-10-12", STRAIN_DEEP_DIVE),
            _doc("health_monitor", "2026-10-12", HEALTH_MONITOR),
            _doc("stress", "2026-10-12", STRESS),
            _doc("stress", "2026-10-01", {}),
            # A December point in a January snapshot belongs to the year before.
            _doc(
                "trend",
                "STEPS:2026-01",
                _trend([("TUE, DEC 30", "9,000"), ("WED, JAN 7", "10,000")], bars=True),
                collected_at=datetime(2026, 1, 7, 12, tzinfo=UTC),
            ),
            # A newer snapshot restates Jan 7 and wins.
            _doc(
                "trend",
                "STEPS:2026-02",
                _trend([("WED, JAN 7", "10,500"), ("TUE, FEB 3", "12,345")], bars=True),
                collected_at=datetime(2026, 2, 3, 12, tzinfo=UTC),
            ),
            _doc("trend", "STRESS_DURING_SLEEP:2026-10", _trend([("MON, OCT 12", "2:34")], units="hr")),
            _doc(
                "cardio_details",
                "run-1",
                {"map": {"gps_coordinates": [{"latitude": 40.0, "longitude": -75.0},
                                             {"latitude": 40.01, "longitude": -75.01}]}},
            ),
            _doc("cardio_details", "walk-1", {"map": None}),
        ]
    )


def test_strength_sets_are_one_row_per_set_with_the_exercise_and_workout(warehouse: PostgresWarehouse) -> None:
    _seed(warehouse)
    rows = _dicts(warehouse, "marts_health_strength_sets", order_by="set_index")

    assert len(rows) == 2  # the workout with no log contributes nothing
    first, second = rows
    assert first["workout_id"] == "lift-1"
    assert first["exercise_name"] == "Leg Press"
    assert first["muscle_groups"] == "Legs"
    assert first["reps"] == 8
    assert first["weight_kg"] == pytest.approx(50.0)
    assert first["weight_lb"] == pytest.approx(110.2)
    assert first["volume_kg"] == pytest.approx(400.0)
    assert first["set_start_at"] == datetime(2025, 1, 15, 10, 8, 12, 879000, tzinfo=UTC)
    assert first["workout_start_at"] == datetime(2025, 1, 15, 10, 8, 0, 319000, tzinfo=UTC)
    assert first["is_complete"] == 1 and second["is_complete"] == 0
    assert first["workout_muscular_strain"] == pytest.approx(3.8)
    assert first["workout_cardio_strain"] == pytest.approx(5.5)
    # WHOOP's "percent" fields are fractions; the view reads them as percents.
    assert first["workout_cardio_strain_percent"] == pytest.approx(60)
    assert first["workout_muscular_strain_percent"] == pytest.approx(40)
    assert first["workout_muscular_intensity_percent"] == pytest.approx(25)


def test_strength_prs_mark_the_newest_snapshot(warehouse: PostgresWarehouse) -> None:
    _seed(warehouse)
    latest = [row for row in _dicts(warehouse, "marts_health_strength_prs") if row["is_latest"] == 1]

    assert [(row["snapshot_day"], row["pr_value"], row["pr_units"]) for row in latest] == [
        (date(2026, 10, 14), 110.0, "lbs")
    ]


def test_strain_targets_are_in_strain_units(warehouse: PostgresWarehouse) -> None:
    _seed(warehouse)
    (row,) = _dicts(warehouse, "marts_health_strain_targets")

    assert row["day"] == date(2026, 10, 12)
    assert row["strain"] == pytest.approx(8.0)
    assert row["target_strain"] == pytest.approx(12.6)
    assert (row["optimal_low"], row["optimal_high"]) == (pytest.approx(10.5), pytest.approx(15.75))


def test_health_monitor_parses_each_baseline_shape(warehouse: PostgresWarehouse) -> None:
    _seed(warehouse)
    rows = {row["metric"]: row for row in _dicts(warehouse, "marts_health_health_monitor")}

    assert set(rows) == {"RHR", "SKIN_TEMPERATURE_FAHRENHEIT", "HRV"}
    assert (rows["RHR"]["value"], rows["RHR"]["baseline_low"], rows["RHR"]["baseline_high"]) == (60, 57, 66)
    skin = rows["SKIN_TEMPERATURE_FAHRENHEIT"]
    assert (skin["value"], skin["baseline_low"], skin["baseline_high"]) == (0.5, -1.3, 0.9)
    hrv = rows["HRV"]
    assert hrv["value"] == 28
    assert hrv["baseline_low"] is None and hrv["baseline_value"] == 30
    assert hrv["baseline_relation"] == "low" and hrv["status"] == "CONCERN_RANGE"


def test_stress_days_read_hours_per_scope(warehouse: PostgresWarehouse) -> None:
    _seed(warehouse)
    rows = {row["scope"]: row for row in _dicts(warehouse, "marts_health_stress_days")}

    assert set(rows) == {"TOTAL DAY", "SLEEP"}  # the empty early day has no gauge
    total = rows["TOTAL DAY"]
    assert total["stress_score"] == pytest.approx(2.1)
    assert total["low_hours"] == pytest.approx(10 + 40 / 60)
    assert total["high_hours"] == pytest.approx(1.75)


def test_trend_points_infer_the_year_and_prefer_the_newest_snapshot(warehouse: PostgresWarehouse) -> None:
    _seed(warehouse)
    steps = {
        row["day"]: row["value"]
        for row in _dicts(warehouse, "marts_health_trend_points")
        if row["metric"] == "STEPS"
    }

    assert steps == {date(2025, 12, 30): 9000, date(2026, 1, 7): 10500, date(2026, 2, 3): 12345}
    (sleep,) = [r for r in _dicts(warehouse, "marts_health_trend_points") if r["metric"] == "STRESS_DURING_SLEEP"]
    assert sleep["value"] == pytest.approx(2 + 34 / 60) and sleep["unit"] == "hr"


def test_workout_routes_are_ordered_points(warehouse: PostgresWarehouse) -> None:
    _seed(warehouse)
    rows = _dicts(warehouse, "marts_health_workout_routes", order_by="point_index")

    assert [(r["workout_id"], r["point_index"], r["latitude"]) for r in rows] == [
        ("run-1", 1, 40.0),
        ("run-1", 2, 40.01),
    ]


def test_single_row_snapshots_are_rekeyed_by_day_once(warehouse: PostgresWarehouse) -> None:
    warehouse.ensure_whoop_private_tables()
    collected = datetime(2026, 10, 13, 20, tzinfo=UTC)
    warehouse.insert_whoop_private_documents(
        [
            _doc("health_tab", "current", {"v": 1}, collected_at=collected),
            _doc("weekly_plan", "current", {"v": 1}, collected_at=collected),
            _doc("achievements", "HEALTHSPAN", {"v": 1}, collected_at=collected),
            _doc("trend", "VO2_MAX", {"v": 1}, collected_at=collected),
            # Already on the new key: a stale old copy of the same day goes.
            _doc("trend", "STEPS:2026-10", {"v": 2}, collected_at=collected),
            _doc("trend", "STEPS", {"v": 1}, collected_at=collected),
            _doc("advanced_labs", "current", {"v": 1}, collected_at=collected),
        ]
    )

    warehouse.ensure_whoop_private_tables()
    warehouse.ensure_whoop_private_tables()

    keys = {
        (row[0], row[1]): row[2]
        for row in warehouse._query("SELECT kind, doc_key, raw_json FROM @whoop_private_documents")
    }
    assert keys == {
        ("health_tab", "2026-10-13"): {"v": 1},
        ("weekly_plan", "2026-10-13"): {"v": 1},
        ("achievements", "HEALTHSPAN:2026-10-13"): {"v": 1},
        ("trend", "VO2_MAX:2026-10"): {"v": 1},
        ("trend", "STEPS:2026-10"): {"v": 2},
        # The labs cursor is not a snapshot and keeps its key.
        ("advanced_labs", "current"): {"v": 1},
    }


# ---------------------------------------------------------------------------
# Weekly Plan: marts_health.weekly_plan and marts_health.weekly_plan_results
# ---------------------------------------------------------------------------

PLAN_ID = "plan-0000"


def _sleep_section(progress: str, *, checkmark: str = "DISABLED", target: str = "8:00+ Hours") -> dict:
    return {
        "id": "SLEEP_HOURS",
        "goal_cards": [
            {
                "type": "GOAL_GRAPHING_CARD",
                "content": {
                    "title": target,
                    "checkmark_style": checkmark,
                    "progress_display": progress,
                    "graph": {"plots": []},
                },
            }
        ],
    }


def _hr_section(percent: str, elapsed: str | None, *, capped_ms: int, checkmark: str = "DISABLED") -> dict:
    breakdown = {"total_progress_steps": 1500000, "current_progress_steps": capped_ms, "upper_right_display": "0:25:00"}
    if elapsed is not None:
        breakdown["upper_left_display"] = elapsed
    return {
        "id": "HR_ZONES_FOUR_TO_FIVE",
        "goal_cards": [
            {
                "type": "GOAL_PROGRESS_CARD",
                "content": {
                    "title": "HR Zones 4-5 Time",
                    "checkmark_style": checkmark,
                    "progress_display": percent,
                    "progress_breakdown": breakdown,
                },
            }
        ],
    }


def _activity_card(goal: str, progress: str, *, checkmark: str = "DISABLED") -> dict:
    return {
        "type": "GOAL_TILE",
        "content": {
            "id": goal,
            "goal_days": 4,
            "title_display": goal.replace("ACTIVITIES_", "").title(),
            "checkmark_style": checkmark,
            "progress_display": progress,
            "days": [{"title_display": "MON", "style": "ACTIVITY_COMPLETE"}],
        },
    }


def _plan(sections, *, summary=None, percent: int = 25) -> dict:
    doc = {
        "plan": {
            "header_items": [
                {
                    "type": "CURRENT_PLAN_TILE",
                    "content": {
                        "title_display": "Custom",
                        "destination": {"parameters": {"plan_id": PLAN_ID}},
                    },
                }
            ],
            "progress_bar": {"percent_value": percent},
            "goal_section": sections,
        }
    }
    if summary is not None:
        doc["summary"] = summary
    return doc


def _summary(items: list[tuple[str, str, str]]) -> dict:
    return {
        "plan_id": PLAN_ID,
        "summary": {
            "title_display": "SUMMARY",
            "items": [{"title_display": t, "progress_display": p, "style": s} for t, p, s in items],
        },
    }


def _full_week(sleep: str, percent: str, elapsed: str | None, capped_ms: int, strain: str, recovery: str, **kw) -> dict:
    return _plan(
        [
            _sleep_section(sleep),
            _hr_section(percent, elapsed, capped_ms=capped_ms, checkmark="ENABLED" if capped_ms >= 1500000 else "DISABLED"),
            {
                "id": "ACTIVITIES",
                "goal_cards": [
                    _activity_card("ACTIVITIES_ANY_STRAIN", strain),
                    _activity_card("ACTIVITIES_ANY_RECOVERY", recovery),
                ],
            },
        ],
        **kw,
    )


def _seed_weekly_plan(wh: PostgresWarehouse) -> None:
    wh.ensure_whoop_private_tables()
    at = lambda day: datetime(2026, 11, day, 23, tzinfo=UTC)  # noqa: E731
    wh.insert_whoop_private_documents(
        [
            # Week of Mon 2026-11-02: a mid-week snapshot, then the last one.
            _doc("weekly_plan", "2026-11-04", _full_week("9:47", "47%", "0:11:51", 711000, "2/4", "0/4"), collected_at=at(4)),
            _doc("weekly_plan", "2026-11-08", _full_week("5:52", "47%", "0:11:51", 711000, "5/4", "1/4"), collected_at=at(8)),
            # Week of Mon 2026-11-09: over 100% HR time; the steps are capped at the target.
            _doc(
                "weekly_plan",
                "2026-11-09",
                _full_week(
                    "5:41", "248%", "1:02:13", 1500000, "1/4", "0/4",
                    summary=_summary([("8:00+ Hours of Sleep", "5:44", "MISSED"),
                                      ("25 Minutes in HR Zones 4-5", "0:11", "MISSED"),
                                      ("Activity Goals", "1/5", "MISSED")]),
                ),
                collected_at=at(9),
            ),
            # A later Monday-to-Thursday doc restates the verdict and wins.
            _doc(
                "weekly_plan",
                "2026-11-11",
                _full_week(
                    "5:36", "248%", None, 1500000, "3/4", "0/4",
                    summary=_summary([("8:00+ Hours of Sleep", "5:46", "MISSED"),
                                      ("25 Minutes in HR Zones 4-5", "0:11", "MISSED"),
                                      ("Activity Goals", "5/5", "COMPLETE")]),
                ),
                collected_at=at(11),
            ),
            # Friday: summary is a JSON null, as WHOOP sends it.
            _doc("weekly_plan", "2026-11-13", _full_week("5:33", "248%", "1:02:13", 1500000, "3/4", "0/4", summary=None)
                 | {"summary": None}, collected_at=at(13)),
            # Week of Mon 2026-11-16: restyled strings parse to NULL and keep the raw display.
            _doc(
                "weekly_plan",
                "2026-11-16",
                _plan(
                    [
                        _sleep_section("about eight hours", target="Sleep more"),
                        _hr_section("lots", None, capped_ms=5000),
                        {"id": "ACTIVITIES", "goal_cards": [_activity_card("ACTIVITIES_ANY_STRAIN", "two of three")]},
                    ],
                    summary=_summary([("8:00+ Hours of Sleep", "most nights", "COMPLETE"),
                                      ("25 Minutes in HR Zones 4-5", "1:02", "COMPLETE")]),
                ),
                collected_at=at(16),
            ),
            # Week of Mon 2026-11-23: no goal sections and no usable summary.
            _doc("weekly_plan", "2026-11-23", {"plan": {"goal_section": None}, "summary": None}, collected_at=at(23)),
            _doc("weekly_plan", "2026-11-24", {"plan": {}}, collected_at=at(24)),
            _doc("weekly_plan", "2026-11-25", {"summary": {"plan_id": PLAN_ID, "summary": {"items": []}}},
                 collected_at=at(25)),
            # Not a weekly plan, and not a date key: never read.
            _doc("health_tab", "2026-11-04", _full_week("1:00", "1%", None, 0, "0/4", "0/4")),
        ]
    )


def _plan_rows(wh: PostgresWarehouse) -> dict[tuple[date, str], dict]:
    return {(row["snapshot_day"], row["goal_id"]): row for row in _dicts(wh, "marts_health_weekly_plan")}


def test_weekly_plan_parses_every_goal_of_a_mid_week_snapshot(warehouse: PostgresWarehouse) -> None:
    _seed_weekly_plan(warehouse)
    rows = _plan_rows(warehouse)
    day = date(2026, 11, 4)

    assert {goal for snapshot, goal in rows if snapshot == day} == {
        "SLEEP_HOURS", "HR_ZONES_FOUR_TO_FIVE", "ACTIVITIES_ANY_STRAIN", "ACTIVITIES_ANY_RECOVERY",
    }
    sleep = rows[(day, "SLEEP_HOURS")]
    assert sleep["account"] == ACCOUNT
    assert sleep["week_start"] == date(2026, 11, 2)
    assert sleep["collected_at"] == datetime(2026, 11, 4, 23, tzinfo=UTC)
    assert (sleep["plan_name"], sleep["plan_id"], sleep["plan_progress_percent"]) == ("Custom", PLAN_ID, 25)
    assert sleep["title"] == "8:00+ Hours"
    assert (sleep["target_seconds"], sleep["progress_seconds"]) == (28800, 9 * 3600 + 47 * 60)
    assert sleep["progress_percent"] == pytest.approx(122.3)
    assert sleep["target_days"] is None and sleep["progress_days"] is None
    assert sleep["goal_met"] == 0 and sleep["progress_display"] == "9:47"

    hr = rows[(day, "HR_ZONES_FOUR_TO_FIVE")]
    # The displayed percent (floored) times the target; the exact time is beside it.
    assert hr["target_seconds"] == 1500
    assert hr["progress_seconds"] == pytest.approx(0.47 * 1500)
    assert hr["elapsed_seconds"] == 11 * 60 + 51
    assert hr["progress_percent"] == pytest.approx(47.0)
    assert sleep["elapsed_seconds"] is None
    assert hr["goal_met"] == 0 and hr["progress_display"] == "47%"

    strain = rows[(day, "ACTIVITIES_ANY_STRAIN")]
    assert (strain["target_days"], strain["progress_days"]) == (4, 2)
    assert strain["target_seconds"] is None and strain["progress_seconds"] is None
    assert strain["progress_percent"] == pytest.approx(50.0)
    recovery = rows[(day, "ACTIVITIES_ANY_RECOVERY")]
    assert (recovery["target_days"], recovery["progress_days"]) == (4, 0)


def test_weekly_plan_hr_time_above_the_target_is_not_capped(warehouse: PostgresWarehouse) -> None:
    _seed_weekly_plan(warehouse)
    rows = _plan_rows(warehouse)

    over = rows[(date(2026, 11, 9), "HR_ZONES_FOUR_TO_FIVE")]
    # The steps stop at the target (capped); the percent and the elapsed display do not.
    assert over["target_seconds"] == 1500
    assert over["progress_seconds"] == pytest.approx(2.48 * 1500)
    assert over["progress_percent"] == pytest.approx(248.0)
    assert over["elapsed_seconds"] == 3600 + 2 * 60 + 13
    assert over["goal_met"] == 1
    # Without the elapsed display, progress still reads from the percent.
    no_elapsed = rows[(date(2026, 11, 11), "HR_ZONES_FOUR_TO_FIVE")]
    assert no_elapsed["progress_seconds"] == pytest.approx(2.48 * 1500)
    assert no_elapsed["elapsed_seconds"] is None
    # Activity days above the target are kept, not capped.
    assert rows[(date(2026, 11, 8), "ACTIVITIES_ANY_STRAIN")]["progress_days"] == 5


def test_weekly_plan_restyled_strings_parse_to_null_and_keep_the_display(warehouse: PostgresWarehouse) -> None:
    _seed_weekly_plan(warehouse)
    rows = _plan_rows(warehouse)
    day = date(2026, 11, 16)

    sleep = rows[(day, "SLEEP_HOURS")]
    assert (sleep["target_seconds"], sleep["progress_seconds"], sleep["progress_percent"]) == (None, None, None)
    assert sleep["progress_display"] == "about eight hours"
    hr = rows[(day, "HR_ZONES_FOUR_TO_FIVE")]
    assert hr["target_seconds"] == 1500
    assert (hr["progress_seconds"], hr["progress_percent"], hr["elapsed_seconds"]) == (None, None, None)
    assert hr["progress_display"] == "lots"
    strain = rows[(day, "ACTIVITIES_ANY_STRAIN")]
    # The target falls back to goal_days; the count is unreadable.
    assert (strain["target_days"], strain["progress_days"], strain["progress_percent"]) == (4, None, None)
    assert strain["progress_display"] == "two of three"


def test_weekly_plan_skips_docs_without_goal_sections(warehouse: PostgresWarehouse) -> None:
    _seed_weekly_plan(warehouse)
    rows = _plan_rows(warehouse)

    assert {snapshot for snapshot, _ in rows} == {
        date(2026, 11, 4), date(2026, 11, 8), date(2026, 11, 9), date(2026, 11, 11),
        date(2026, 11, 13), date(2026, 11, 16),
    }


def test_weekly_plan_marks_one_latest_snapshot_per_week(warehouse: PostgresWarehouse) -> None:
    _seed_weekly_plan(warehouse)
    rows = _dicts(warehouse, "marts_health_weekly_plan")

    latest = sorted((r["week_start"], r["snapshot_day"], r["goal_id"]) for r in rows if r["is_latest_in_week"] == 1)
    assert latest == sorted(
        [(date(2026, 11, 2), date(2026, 11, 8), goal) for goal in
         ("SLEEP_HOURS", "HR_ZONES_FOUR_TO_FIVE", "ACTIVITIES_ANY_STRAIN", "ACTIVITIES_ANY_RECOVERY")]
        + [(date(2026, 11, 9), date(2026, 11, 13), goal) for goal in
           ("SLEEP_HOURS", "HR_ZONES_FOUR_TO_FIVE", "ACTIVITIES_ANY_STRAIN", "ACTIVITIES_ANY_RECOVERY")]
        + [(date(2026, 11, 16), date(2026, 11, 16), goal) for goal in
           ("SLEEP_HOURS", "HR_ZONES_FOUR_TO_FIVE", "ACTIVITIES_ANY_STRAIN")]
    )
    assert all(r["is_latest_in_week"] == 0 for r in rows if r["snapshot_day"] == date(2026, 11, 4))


def test_weekly_plan_results_judge_the_previous_week_from_its_newest_summary(warehouse: PostgresWarehouse) -> None:
    _seed_weekly_plan(warehouse)
    rows = _dicts(warehouse, "marts_health_weekly_plan_results", order_by="week_start, item_index")

    assert [(r["week_start"], r["item_index"], r["goal_id"], r["status"]) for r in rows] == [
        (date(2026, 11, 2), 1, "SLEEP_HOURS", "MISSED"),
        (date(2026, 11, 2), 2, "HR_ZONES_FOUR_TO_FIVE", "MISSED"),
        (date(2026, 11, 2), 3, "ACTIVITIES", "COMPLETE"),
        (date(2026, 11, 9), 1, "SLEEP_HOURS", "COMPLETE"),
        (date(2026, 11, 9), 2, "HR_ZONES_FOUR_TO_FIVE", "COMPLETE"),
    ]
    sleep, hr, activities = rows[:3]
    # The 2026-11-11 doc restates the verdict and wins over the Monday one.
    assert (sleep["snapshot_day"], sleep["collected_at"]) == (date(2026, 11, 11), datetime(2026, 11, 11, 23, tzinfo=UTC))
    assert sleep["account"] == ACCOUNT and sleep["plan_id"] == PLAN_ID
    assert (sleep["title"], sleep["progress_display"], sleep["progress_seconds"]) == (
        "8:00+ Hours of Sleep", "5:46", 5 * 3600 + 46 * 60,
    )
    assert (hr["progress_seconds"], hr["progress_count"]) == (660, None)
    assert (activities["progress_count"], activities["target_count"], activities["progress_seconds"]) == (5, 5, None)
    # A restyled verdict keeps its raw display and parses to NULL.
    restyled = rows[3]
    assert (restyled["progress_display"], restyled["progress_seconds"], restyled["progress_count"]) == (
        "most nights", None, None,
    )
    assert rows[4]["progress_seconds"] == 3600 + 2 * 60


def test_weekly_plan_columns_say_their_units(warehouse: PostgresWarehouse) -> None:
    warehouse.ensure_whoop_private_tables()

    def comments(logical: str) -> dict[str, str]:
        return dict(
            warehouse._query(
                """
                SELECT a.attname, col_description(a.attrelid, a.attnum)
                FROM pg_attribute a
                WHERE a.attrelid = %s::regclass AND a.attnum > 0
                """,
                (warehouse.sql_relation(logical),),
            )
        )

    plan = comments("marts_health_weekly_plan")
    assert "uncapped" in plan["progress_seconds"]
    assert "Monday" in plan["week_start"]
    assert "COMPLETE or MISSED" in comments("marts_health_weekly_plan_results")["status"]


def test_weekly_plan_flags_are_bigint_like_every_warehouse_boolean(warehouse: PostgresWarehouse) -> None:
    # Warehouse booleans are bigint 0/1 (strength_prs.is_latest), not boolean.
    warehouse.ensure_whoop_private_tables()
    types = dict(
        warehouse._query(
            """
            SELECT a.attname, format_type(a.atttypid, a.atttypmod)
            FROM pg_attribute a
            WHERE a.attrelid = %s::regclass AND a.attname IN ('goal_met', 'is_latest_in_week')
            """,
            (warehouse.sql_relation("marts_health_weekly_plan"),),
        )
    )
    assert types == {"goal_met": "bigint", "is_latest_in_week": "bigint"}


def test_weekly_plan_hr_falls_back_to_the_elapsed_time_when_the_percent_is_restyled(
    warehouse: PostgresWarehouse,
) -> None:
    warehouse.ensure_whoop_private_tables()
    warehouse.insert_whoop_private_documents(
        [
            _doc("weekly_plan", "2026-11-04", _plan([_hr_section("most of it", "0:12:05", capped_ms=725000)])),
            _doc("weekly_plan", "2026-11-05", _plan([_hr_section("64%", "twelve minutes", capped_ms=730000)])),
        ]
    )
    rows = _plan_rows(warehouse)

    restyled_percent = rows[(date(2026, 11, 4), "HR_ZONES_FOUR_TO_FIVE")]
    assert restyled_percent["progress_seconds"] == restyled_percent["elapsed_seconds"] == 12 * 60 + 5
    restyled_elapsed = rows[(date(2026, 11, 5), "HR_ZONES_FOUR_TO_FIVE")]
    assert restyled_elapsed["elapsed_seconds"] is None
    assert restyled_elapsed["progress_seconds"] == pytest.approx(0.64 * 1500)


def _strain_day(steps: str, average: str | None, zones: str = "1:30") -> dict:
    def tile(name: str, title: str, status: str, subtitle: str | None) -> dict:
        return {"id": f"CONTRIBUTORS_TILE_{name}", "title": title, "status": status, "status_subtitle": subtitle}

    return {
        "sections": [
            {
                "items": [
                    {
                        "type": "CONTRIBUTORS_TILE",
                        "content": {
                            "id": "STRAIN_CONTRIBUTORS_TILE",
                            "metrics": [
                                tile("HR_ZONES_1_3", "HEART RATE ZONES 1-3", zones, "0:45"),
                                tile("STEPS", "STEPS", steps, average),
                            ],
                        },
                    }
                ]
            }
        ]
    }


def test_strain_contributors_are_numbers_beside_their_thirty_day_average(warehouse: PostgresWarehouse) -> None:
    warehouse.ensure_whoop_private_tables()
    warehouse.insert_whoop_private_documents(
        [
            _doc("strain_deep_dive", "2026-01-02", _strain_day("12,345", "10,000")),
            _doc("strain_deep_dive", "2026-01-01", _strain_day("--", None, zones="--")),
        ]
    )
    rows = {(row["day"], row["metric"]): row for row in _dicts(warehouse, "marts_health_strain_contributors")}

    steps = rows[(date(2026, 1, 2), "STEPS")]
    assert (steps["value"], steps["average_30d"], steps["unit"]) == (12345.0, 10000.0, "steps")
    zones = rows[(date(2026, 1, 2), "HR_ZONES_1_3")]
    assert (zones["value"], zones["average_30d"], zones["unit"]) == (1.5, 0.75, "hours")
    assert rows[(date(2026, 1, 1), "STEPS")]["value"] is None


def test_behavior_impacts_and_heart_rate_zones_mark_the_newest_snapshot(warehouse: PostgresWarehouse) -> None:
    def page(percent: str) -> dict:
        return {
            "tiles": [
                {
                    "type": "IMPACT_TILE",
                    "content": {
                        "impact_cards": [
                            {
                                "impact_uuid": "impact-1",
                                "impact_card_title_display": "Made-up habit",
                                "impact_percentage_display": percent,
                                "yes_answer_count": {"answer_count_text_display": "7"},
                                "no_answer_count": {"answer_count_text_display": "21"},
                            }
                        ]
                    },
                },
                {"type": "DIVIDER", "content": None},
                {
                    "type": "INSUFFICIENT_IMPACT_TILE",
                    "content": {"impact_cards": [{"impact_uuid": "impact-2", "impact_card_title_display": "Rare habit"}]},
                },
            ]
        }

    warehouse.ensure_whoop_private_tables()
    warehouse.insert_whoop_private_documents(
        [
            _doc("behavior_impact_summary", "2026-01-01", page("+2%")),
            _doc("behavior_impact_summary", "2026-01-02", page("-3%")),
            _doc("heart_rate_zones", "2026-01-02", {"zones": [{"id": "ZONE_1", "min": 90, "max": 110}]}),
        ]
    )
    latest = {
        row["behavior"]: row
        for row in _dicts(warehouse, "marts_health_behavior_impacts")
        if row["is_latest"] == 1
    }

    habit = latest["Made-up habit"]
    assert (habit["snapshot_day"], habit["recovery_impact_percent"]) == (date(2026, 1, 2), -3.0)
    assert (habit["yes_count"], habit["no_count"]) == (7, 21)
    assert latest["Rare habit"]["recovery_impact_percent"] is None
    (zone,) = _dicts(warehouse, "marts_health_heart_rate_zones")
    assert (zone["zone"], zone["min_bpm"], zone["max_bpm"], zone["is_latest"]) == (1, 90, 110, 1)


def test_a_behavior_card_keeps_its_behaviors_when_whoop_empties_it_the_next_day(
    warehouse: PostgresWarehouse,
) -> None:
    """WHOOP names the behaviors on today's card only; the lookback re-reads yesterday's."""

    def card(items: list[dict]) -> dict:
        return {"impact_summary_card": {"content": {"title": "BEHAVIOR INSIGHTS", "items": items}}}

    warehouse.ensure_whoop_private_tables()
    named = card([{"title_display": "Made-up habit", "trend": "POSITIVE"}])
    warehouse.insert_whoop_private_documents([_doc("behavior_impact", "2026-01-02", card([]))])
    warehouse.insert_whoop_private_documents([_doc("behavior_impact", "2026-01-02", named)])
    warehouse.insert_whoop_private_documents([_doc("behavior_impact", "2026-01-02", card([]))])

    (row,) = _dicts(warehouse, "marts_health_behavior_impact_days")
    assert (row["day"], row["behavior"], row["impact"]) == (date(2026, 1, 2), "Made-up habit", "POSITIVE")


def test_trend_points_from_an_earlier_year_carry_it_in_the_label(warehouse: PostgresWarehouse) -> None:
    """WHOOP adds the year to a point from another year than today's: 'TUE, NOV 25, 2025'."""
    warehouse.ensure_whoop_private_tables()
    warehouse.insert_whoop_private_documents(
        [
            _doc(
                "trend",
                "VO2_MAX:2026-02",
                _trend([("TUE, NOV 25, 2025", "41"), ("TUE, FEB 3", "42")]),
                collected_at=datetime(2026, 2, 28, 12, tzinfo=UTC),
            )
        ]
    )
    rows = _dicts(warehouse, "marts_health_trend_points", order_by="day")
    assert [(row["day"], row["value"]) for row in rows] == [(date(2025, 11, 25), 41.0), (date(2026, 2, 3), 42.0)]


def test_naps_without_sleep_events_come_from_the_public_feed_once(warehouse: PostgresWarehouse) -> None:
    warehouse.ensure_whoop_private_tables()
    warehouse._command(
        "INSERT INTO @whoop_sleeps (account, sleep_id, nap, score_state, start_at, end_at) VALUES "
        "('zach', 'nap-new', 1, 'SCORED', '2026-01-03 18:00Z', '2026-01-03 18:30Z'), "
        "('zach', 'nap-asked', 1, 'SCORED', '2026-01-02 18:00Z', '2026-01-02 18:30Z'), "
        "('zach', 'nap-pending', 1, 'PENDING_SCORE', '2026-01-04 18:00Z', '2026-01-04 18:30Z'), "
        "('zach', 'night', 0, 'SCORED', '2026-01-02 03:00Z', '2026-01-02 11:00Z')"
    )
    warehouse.insert_whoop_private_documents([_doc("nap_sleep_events", "nap-asked", [])])

    assert warehouse.whoop_naps_without_sleep_events(account=ACCOUNT, limit=5) == [
        ("nap-new", datetime(2026, 1, 3, 18, tzinfo=UTC))
    ]
