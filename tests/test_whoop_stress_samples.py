"""Unit and integration tests for WHOOP Stress Monitor per-minute samples."""

from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta
from typing import Any
from urllib.parse import quote

import pytest

from personal_data_warehouse.postgres import PostgresWarehouse
from personal_data_warehouse.whoop_private_stress import (
    backfill_whoop_private_stress_samples,
    parse_clock_label_minutes,
    parse_stress_anchor,
    parse_whoop_stress_samples,
)
from personal_data_warehouse.whoop_private_sync import document_to_row
from tests.test_marts_layering import _column_types, _dicts, warehouse  # noqa: F401 - fixture

ACCOUNT = "member-1"
SYNCED_AT = datetime(2026, 11, 29, 12, 0, tzinfo=UTC)


def _stress_doc(
    *,
    anchor_iso: str | None,
    segments: list[list[tuple[float, str, str, str]]],
    include_overlay_plot: bool = True,
) -> dict[str, Any]:
    """Build a synthetic WHOOP stress document matching the live BFF shape.

    Each tuple in ``segments`` is ``(position_x, clock_label, value_display, level)``.
    """
    plots: list[dict[str, Any]] = [
        {
            "type": "LINE_PLOT",
            "plot": {
                "segments": [
                    {
                        "points": [
                            {
                                "position_x": px,
                                "data_scrubber_details": {
                                    "primary_contextual_display": label,
                                    "value_display": value,
                                    "secondary_contextual_display": level,
                                },
                            }
                            for px, label, value, level in seg
                        ]
                    }
                    for seg in segments
                ]
            },
        }
    ]
    if include_overlay_plot:
        plots.append({"type": "OVERLAY_PLOT", "plot": {"markers": []}})

    doc: dict[str, Any] = {
        "extended24_hour_graph": {"graph": {"plots": plots}},
    }
    if anchor_iso is not None:
        encoded = quote(anchor_iso, safe="")
        doc["typeform_url"] = (
            f"https://api.prod.whoop.com/url-mapping-service/v1/STRESS_FEEDBACK"
            f"?userId=1&stressScore=1.0&stressScoreTimestamp={encoded}"
        )
    return doc


def test_parse_clock_label_minutes() -> None:
    assert parse_clock_label_minutes("12:00 AM") == 0
    assert parse_clock_label_minutes("12:05 AM") == 5
    assert parse_clock_label_minutes("1:00 AM") == 60
    assert parse_clock_label_minutes("12:00 PM") == 720
    assert parse_clock_label_minutes("3:27 PM") == 15 * 60 + 27
    assert parse_clock_label_minutes("11:59 PM") == 23 * 60 + 59
    assert parse_clock_label_minutes("13:00 PM") is None
    assert parse_clock_label_minutes("2:60 AM") is None
    assert parse_clock_label_minutes("") is None
    assert parse_clock_label_minutes(None) is None


def test_parse_stress_anchor_truncates_to_minute() -> None:
    doc = _stress_doc(anchor_iso="2026-11-29T08:52:06.330Z", segments=[])
    assert parse_stress_anchor(doc) == datetime(2026, 11, 29, 8, 52, tzinfo=UTC)


def test_normal_day_utc_minus_5() -> None:
    """(a) Normal day, UTC-5, last label equals anchor; includes a gap across segments."""
    # Anchor 2026-11-28T20:02:41Z -> 3:02 PM UTC-5.
    # Points at 2:50 PM, 2:51 PM, (10-min gap), 3:01 PM, 3:02 PM.
    doc = _stress_doc(
        anchor_iso="2026-11-28T20:02:41.000Z",
        segments=[
            [
                (0.100, "2:50 PM", "0.4", "LOW"),
                (0.101, "2:51 PM", "0.8", "LOW"),
            ],
            [
                (0.111, "3:01 PM", "1.6", "MEDIUM"),
                (0.112, "3:02 PM", "2.4", "HIGH"),
            ],
        ],
    )
    res = parse_whoop_stress_samples(doc, account=ACCOUNT, doc_key="2026-11-28", synced_at=SYNCED_AT)
    assert res.skip_reason is None
    assert res.utc_offset_minutes == -300
    assert [(r["sample_at"], r["point_index"], r["stress"], r["level"]) for r in res.rows] == [
        (datetime(2026, 11, 28, 19, 50, tzinfo=UTC), 0, 0.4, "LOW"),
        (datetime(2026, 11, 28, 19, 51, tzinfo=UTC), 0, 0.8, "LOW"),
        (datetime(2026, 11, 28, 20, 1, tzinfo=UTC), 0, 1.6, "MEDIUM"),
        (datetime(2026, 11, 28, 20, 2, tzinfo=UTC), 0, 2.4, "HIGH"),
    ]


def test_window_crossing_local_midnight() -> None:
    """(b) Window crossing local midnight (11:58 PM -> 12:01 AM)."""
    # Anchor 2026-11-29T05:01:15Z -> 12:01 AM UTC-5.
    doc = _stress_doc(
        anchor_iso="2026-11-29T05:01:15Z",
        segments=[
            [
                (0.990, "11:58 PM", "0.5", "LOW"),
                (0.991, "11:59 PM", "0.6", "LOW"),
                (0.992, "12:00 AM", "0.7", "LOW"),
                (0.993, "12:01 AM", "0.8", "LOW"),
            ]
        ],
    )
    res = parse_whoop_stress_samples(doc, account=ACCOUNT, doc_key="2026-11-28", synced_at=SYNCED_AT)
    assert res.skip_reason is None
    assert res.utc_offset_minutes == -300
    assert [r["sample_at"] for r in res.rows] == [
        datetime(2026, 11, 29, 4, 58, tzinfo=UTC),
        datetime(2026, 11, 29, 4, 59, tzinfo=UTC),
        datetime(2026, 11, 29, 5, 0, tzinfo=UTC),
        datetime(2026, 11, 29, 5, 1, tzinfo=UTC),
    ]


def test_dst_spring_forward_and_fall_back_and_travel_offset() -> None:
    """(c) DST spring-forward (2026-03-08), fall-back (2025-11-02), and UTC-8 travel offset."""
    # Spring forward: 1:58 AM EST (06:58Z), 1:59 AM EST (06:59Z), 3:00 AM EDT (07:00Z), 3:01 AM EDT (07:01Z)
    # position_x advances uniformly at 0.001 per real minute.
    spring_doc = _stress_doc(
        anchor_iso="2026-03-08T07:01:10Z",
        segments=[
            [
                (0.100, "1:58 AM", "0.4", "LOW"),
                (0.101, "1:59 AM", "0.5", "LOW"),
                (0.102, "3:00 AM", "0.6", "LOW"),
                (0.103, "3:01 AM", "0.7", "LOW"),
            ]
        ],
    )
    spring = parse_whoop_stress_samples(
        spring_doc, account=ACCOUNT, doc_key="2026-03-08", synced_at=SYNCED_AT
    )
    assert spring.skip_reason is None
    assert spring.utc_offset_minutes == -240  # anchor is after spring forward (EDT, UTC-4)
    assert [r["sample_at"] for r in spring.rows] == [
        datetime(2026, 3, 8, 6, 58, tzinfo=UTC),
        datetime(2026, 3, 8, 6, 59, tzinfo=UTC),
        datetime(2026, 3, 8, 7, 0, tzinfo=UTC),
        datetime(2026, 3, 8, 7, 1, tzinfo=UTC),
    ]

    # Fall back: 1:58 AM EDT (05:58Z), 1:59 AM EDT (05:59Z), 1:00 AM EST (06:00Z), 1:01 AM EST (06:01Z)
    fall_doc = _stress_doc(
        anchor_iso="2025-11-02T06:01:05Z",
        segments=[
            [
                (0.100, "1:58 AM", "0.4", "LOW"),
                (0.101, "1:59 AM", "0.5", "LOW"),
                (0.102, "1:00 AM", "0.6", "LOW"),
                (0.103, "1:01 AM", "0.7", "LOW"),
            ]
        ],
    )
    fall = parse_whoop_stress_samples(
        fall_doc, account=ACCOUNT, doc_key="2025-11-02", synced_at=SYNCED_AT
    )
    assert fall.skip_reason is None
    assert fall.utc_offset_minutes == -300  # anchor is after fall back (EST, UTC-5)
    assert [r["sample_at"] for r in fall.rows] == [
        datetime(2025, 11, 2, 5, 58, tzinfo=UTC),
        datetime(2025, 11, 2, 5, 59, tzinfo=UTC),
        datetime(2025, 11, 2, 6, 0, tzinfo=UTC),
        datetime(2025, 11, 2, 6, 1, tzinfo=UTC),
    ]

    # Travel offset: UTC-8 (PST). Anchor 2026-11-27T07:30:00Z -> 11:30 PM UTC-8.
    travel_doc = _stress_doc(
        anchor_iso="2026-11-27T07:30:22Z",
        segments=[
            [
                (0.500, "11:29 PM", "1.1", "MEDIUM"),
                (0.501, "11:30 PM", "1.2", "MEDIUM"),
            ]
        ],
    )
    travel = parse_whoop_stress_samples(
        travel_doc, account=ACCOUNT, doc_key="2026-11-26", synced_at=SYNCED_AT
    )
    assert travel.skip_reason is None
    assert travel.utc_offset_minutes == -480
    assert [r["sample_at"] for r in travel.rows] == [
        datetime(2026, 11, 27, 7, 29, tzinfo=UTC),
        datetime(2026, 11, 27, 7, 30, tzinfo=UTC),
    ]

    # Positive extreme travel offset: UTC+13 (New Zealand summer, NZDT).
    # Anchor 2026-01-15T10:30:10Z -> 11:30 PM UTC+13.
    nzdt_doc = _stress_doc(
        anchor_iso="2026-01-15T10:30:10Z",
        segments=[
            [
                (0.500, "11:29 PM", "0.7", "LOW"),
                (0.501, "11:30 PM", "0.9", "LOW"),
            ]
        ],
    )
    nzdt = parse_whoop_stress_samples(
        nzdt_doc, account=ACCOUNT, doc_key="2026-01-15", synced_at=SYNCED_AT
    )
    assert nzdt.skip_reason is None
    assert nzdt.utc_offset_minutes == 780
    assert [r["sample_at"] for r in nzdt.rows] == [
        datetime(2026, 1, 15, 10, 29, tzinfo=UTC),
        datetime(2026, 1, 15, 10, 30, tzinfo=UTC),
    ]


def test_repeated_minute_label_keeps_both_ordered() -> None:
    """(d) Repeated minute label keeps both points ordered by point_index."""
    doc = _stress_doc(
        anchor_iso="2026-11-28T15:02:00Z",
        segments=[
            [
                (0.100, "10:00 AM", "0.5", "LOW"),
                (0.101, "10:01 AM", "1.2", "MEDIUM"),
                (0.1015, "10:01 AM", "1.5", "MEDIUM"),
                (0.102, "10:02 AM", "2.1", "HIGH"),
            ]
        ],
    )
    res = parse_whoop_stress_samples(doc, account=ACCOUNT, doc_key="2026-11-28", synced_at=SYNCED_AT)
    assert res.skip_reason is None
    assert [(r["sample_at"], r["point_index"], r["stress"]) for r in res.rows] == [
        (datetime(2026, 11, 28, 15, 0, tzinfo=UTC), 0, 0.5),
        (datetime(2026, 11, 28, 15, 1, tzinfo=UTC), 0, 1.2),
        (datetime(2026, 11, 28, 15, 1, tzinfo=UTC), 1, 1.5),
        (datetime(2026, 11, 28, 15, 2, tzinfo=UTC), 0, 2.1),
    ]


def test_missing_anchor_or_null_graph_or_bad_label_returns_no_rows() -> None:
    """(e) Missing typeform_url, null extended24_hour_graph, or unparseable label -> no rows, no error."""
    no_anchor = _stress_doc(anchor_iso=None, segments=[[(0.1, "10:00 AM", "0.5", "LOW")]])
    r1 = parse_whoop_stress_samples(no_anchor, account=ACCOUNT, doc_key="2026-11-28", synced_at=SYNCED_AT)
    assert r1.rows == [] and r1.skip_reason == "missing_anchor"

    null_graph = {
        "typeform_url": "https://api.prod.whoop.com/?stressScoreTimestamp=2026-11-28T15%3A00%3A00Z",
        "extended24_hour_graph": None,
    }
    r2 = parse_whoop_stress_samples(null_graph, account=ACCOUNT, doc_key="2026-11-28", synced_at=SYNCED_AT)
    assert r2.rows == [] and r2.skip_reason == "missing_extended_graph"

    bad_label = _stress_doc(
        anchor_iso="2026-11-28T15:00:00Z",
        segments=[[(0.1, "not-a-time", "0.5", "LOW")]],
    )
    r3 = parse_whoop_stress_samples(bad_label, account=ACCOUNT, doc_key="2026-11-28", synced_at=SYNCED_AT)
    assert r3.rows == [] and r3.skip_reason == "unparseable_label"


def test_insert_document_materializes_and_replaces_stress_samples_and_mart_view(
    warehouse: PostgresWarehouse, caplog: pytest.LogCaptureFixture
) -> None:
    """(f) Storing and re-storing a stress doc replaces rows atomically; mart view exposes typed rows."""
    warehouse.ensure_whoop_private_tables()
    doc_v1 = _stress_doc(
        anchor_iso="2026-11-28T20:02:00Z",
        segments=[
            [
                (0.100, "3:00 PM", "0.4", "LOW"),
                (0.101, "3:01 PM", "1.3", "MEDIUM"),
                (0.1015, "3:01 PM", "1.7", "MEDIUM"),
                (0.102, "3:02 PM", "2.5", "HIGH"),
            ]
        ],
    )
    warehouse.insert_whoop_private_documents(
        [
            document_to_row(
                account=ACCOUNT,
                kind="stress",
                doc_key="2026-11-28",
                payload=doc_v1,
                collected_at=datetime(2026, 11, 28, 0, 0, tzinfo=UTC),
                synced_at=SYNCED_AT,
            )
        ]
    )

    mart_rows = _dicts(warehouse, "marts_health_stress_samples", order_by="sample_at, stress")
    assert len(mart_rows) == 4
    assert [
        (r["account"], r["sample_at"], r["stress"], r["level"]) for r in mart_rows
    ] == [
        (ACCOUNT, datetime(2026, 11, 28, 20, 0, tzinfo=UTC), 0.4, "LOW"),
        (ACCOUNT, datetime(2026, 11, 28, 20, 1, tzinfo=UTC), 1.3, "MEDIUM"),
        (ACCOUNT, datetime(2026, 11, 28, 20, 1, tzinfo=UTC), 1.7, "MEDIUM"),
        (ACCOUNT, datetime(2026, 11, 28, 20, 2, tzinfo=UTC), 2.5, "HIGH"),
    ]
    assert _column_types(warehouse, "marts_health_stress_samples") == [
        ("account", "text"),
        ("sample_at", "timestamp with time zone"),
        ("stress", "double precision"),
        ("level", "text"),
    ]

    # Re-storing the same doc_key with different timestamps/values replaces old rows cleanly.
    doc_v2 = _stress_doc(
        anchor_iso="2026-11-28T20:05:00Z",
        segments=[
            [
                (0.200, "3:04 PM", "0.9", "LOW"),
                (0.201, "3:05 PM", "2.1", "HIGH"),
            ]
        ],
    )
    warehouse.insert_whoop_private_documents(
        [
            document_to_row(
                account=ACCOUNT,
                kind="stress",
                doc_key="2026-11-28",
                payload=doc_v2,
                collected_at=datetime(2026, 11, 28, 0, 0, tzinfo=UTC),
                synced_at=SYNCED_AT + timedelta(minutes=5),
            )
        ]
    )

    mart_rows_v2 = _dicts(warehouse, "marts_health_stress_samples", order_by="sample_at")
    assert [(r["sample_at"], r["stress"], r["level"]) for r in mart_rows_v2] == [
        (datetime(2026, 11, 28, 20, 4, tzinfo=UTC), 0.9, "LOW"),
        (datetime(2026, 11, 28, 20, 5, tzinfo=UTC), 2.1, "HIGH"),
    ]

    # Storing a stress doc with no anchor logs a warning and stores no rows without raising.
    with caplog.at_level(logging.WARNING):
        warehouse.insert_whoop_private_documents(
            [
                document_to_row(
                    account=ACCOUNT,
                    kind="stress",
                    doc_key="2026-11-29",
                    payload={"extended24_hour_graph": None},
                    collected_at=datetime(2026, 11, 29, 0, 0, tzinfo=UTC),
                    synced_at=SYNCED_AT,
                )
            ]
        )
    assert any("missing_anchor" in rec.message for rec in caplog.records)
    assert len(_dicts(warehouse, "marts_health_stress_samples")) == 2


@pytest.mark.parametrize(
    "answer",
    [
        {},
        None,
        {"extended24_hour_graph": None},
        {"title": "Stress Monitor", "extended24_hour_graph": None},
    ],
    ids=["empty", "null", "null_graph", "no_graph"],
)
def test_a_stress_answer_without_a_graph_keeps_the_stored_day(
    warehouse: PostgresWarehouse, answer: Any
) -> None:
    warehouse.ensure_whoop_private_tables()
    good = _stress_doc(
        anchor_iso="2026-11-28T20:02:00Z",
        segments=[[(0.100, "3:01 PM", "0.5", "LOW"), (0.101, "3:02 PM", "1.9", "MEDIUM")]],
    )
    asked_again = SYNCED_AT + timedelta(days=12)
    for payload, synced_at in ((good, SYNCED_AT), (answer, asked_again)):
        warehouse.insert_whoop_private_documents(
            [
                document_to_row(
                    account=ACCOUNT,
                    kind="stress",
                    doc_key="2026-11-28",
                    payload=payload,
                    collected_at=datetime(2026, 11, 28, 0, 0, tzinfo=UTC),
                    synced_at=synced_at,
                )
            ]
        )

    stored = warehouse.get_whoop_private_document(account=ACCOUNT, kind="stress", doc_key="2026-11-28")
    assert stored is not None and stored["raw_json"] == good
    assert stored["synced_at"] == asked_again, "a kept day still counts as asked"
    assert len(_dicts(warehouse, "marts_health_stress_samples")) == 2
    # The rebuild reads the stored document, so it must find the graph there too.
    backfill_whoop_private_stress_samples(warehouse)
    assert len(_dicts(warehouse, "marts_health_stress_samples")) == 2


def test_backfill_is_idempotent_and_rebuilds_from_stored_documents(
    warehouse: PostgresWarehouse,
) -> None:
    warehouse.ensure_whoop_private_tables()
    doc_ok = _stress_doc(
        anchor_iso="2026-11-28T20:02:00Z",
        segments=[
            [
                (0.100, "3:01 PM", "0.5", "LOW"),
                (0.101, "3:02 PM", "1.9", "MEDIUM"),
            ]
        ],
    )
    doc_empty = {"extended24_hour_graph": None}

    # Insert raw documents directly (simulating pre-existing stored documents before this feature).
    warehouse._insert_rows(
        "whoop_private_documents",
        [
            document_to_row(
                account=ACCOUNT,
                kind="stress",
                doc_key="2026-11-28",
                payload=doc_ok,
                collected_at=datetime(2026, 11, 28, 0, 0, tzinfo=UTC),
                synced_at=SYNCED_AT,
            ),
            document_to_row(
                account=ACCOUNT,
                kind="stress",
                doc_key="2026-11-29",
                payload=doc_empty,
                collected_at=datetime(2026, 11, 29, 0, 0, tzinfo=UTC),
                synced_at=SYNCED_AT,
            ),
        ],
        (
            "account",
            "kind",
            "doc_key",
            "collected_at",
            "raw_json",
            "synced_at",
            "sync_version",
        ),
    )
    assert _dicts(warehouse, "marts_health_stress_samples") == []

    summary1 = backfill_whoop_private_stress_samples(warehouse)
    assert summary1.documents_scanned == 2
    assert summary1.documents_parsed == 1
    assert summary1.documents_skipped == 1
    assert summary1.samples_written == 2
    assert summary1.skip_reasons == {"missing_anchor": 1}

    # Second run is idempotent and produces identical rows.
    summary2 = backfill_whoop_private_stress_samples(warehouse)
    assert summary2 == summary1
    rows = _dicts(warehouse, "marts_health_stress_samples", order_by="sample_at")
    assert [(r["sample_at"], r["stress"], r["level"]) for r in rows] == [
        (datetime(2026, 11, 28, 20, 1, tzinfo=UTC), 0.5, "LOW"),
        (datetime(2026, 11, 28, 20, 2, tzinfo=UTC), 1.9, "MEDIUM"),
    ]


def test_backfill_cli_entry_point_builds_its_warehouse_and_prints_the_summary(
    warehouse: PostgresWarehouse,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    # The console script ran nowhere but production until this test: its main()
    # imported a helper from the wrong module and died before reading a document.
    import json
    import sys

    import personal_data_warehouse.config as config
    import personal_data_warehouse.warehouse as warehouse_module
    from personal_data_warehouse.whoop_private_stress import main

    warehouse.ensure_whoop_private_tables()
    doc_ok = _stress_doc(
        anchor_iso="2026-11-28T20:02:00Z",
        segments=[[(0.100, "3:01 PM", "0.5", "LOW"), (0.101, "3:02 PM", "1.9", "MEDIUM")]],
    )
    warehouse._insert_rows(
        "whoop_private_documents",
        [
            document_to_row(
                account=ACCOUNT,
                kind="stress",
                doc_key="2026-11-28",
                payload=doc_ok,
                collected_at=datetime(2026, 11, 28, 0, 0, tzinfo=UTC),
                synced_at=SYNCED_AT,
            )
        ],
        ("account", "kind", "doc_key", "collected_at", "raw_json", "synced_at", "sync_version"),
    )
    sentinel_settings = object()
    monkeypatch.setattr(config, "load_settings", lambda **_: sentinel_settings)
    monkeypatch.setattr(
        warehouse_module,
        "warehouse_from_settings",
        lambda settings: warehouse if settings is sentinel_settings else None,
    )
    monkeypatch.setattr(sys, "argv", ["personal-data-warehouse-whoop-stress-backfill"])

    main()

    assert json.loads(capsys.readouterr().out.strip().splitlines()[-1]) == {
        "documents_parsed": 1,
        "documents_scanned": 1,
        "documents_skipped": 0,
        "samples_written": 2,
        "skip_reasons": {},
    }
    assert len(_dicts(warehouse, "marts_health_stress_samples")) == 2


def test_in_progress_day_overlap_does_not_steal_or_delete_previous_day_rows(
    warehouse: PostgresWarehouse,
) -> None:
    """An in-progress day overlapping yesterday must not overwrite yesterday's doc_key."""
    warehouse.ensure_whoop_private_tables()
    day1 = _stress_doc(
        anchor_iso="2026-11-30T23:01:00Z",
        segments=[
            [
                (0.500, "6:00 PM", "0.8", "LOW"),
                (0.501, "6:01 PM", "1.4", "MEDIUM"),
            ]
        ],
    )
    # In-progress day2 still overlaps 23:01Z from day1.
    day2_early = _stress_doc(
        anchor_iso="2026-11-30T23:02:00Z",
        segments=[
            [
                (0.501, "6:01 PM", "1.4", "MEDIUM"),
                (0.502, "6:02 PM", "2.2", "HIGH"),
            ]
        ],
    )
    # Later, day2 slides forward and no longer includes 23:01Z.
    day2_later = _stress_doc(
        anchor_iso="2026-11-30T23:03:00Z",
        segments=[
            [
                (0.502, "6:02 PM", "2.2", "HIGH"),
                (0.503, "6:03 PM", "0.9", "LOW"),
            ]
        ],
    )
    warehouse.insert_whoop_private_documents(
        [
            document_to_row(
                account=ACCOUNT,
                kind="stress",
                doc_key="2026-11-30",
                payload=day1,
                collected_at=datetime(2026, 11, 30, 0, 0, tzinfo=UTC),
                synced_at=SYNCED_AT,
            )
        ]
    )
    warehouse.insert_whoop_private_documents(
        [
            document_to_row(
                account=ACCOUNT,
                kind="stress",
                doc_key="2026-12-01",
                payload=day2_early,
                collected_at=datetime(2026, 12, 1, 0, 0, tzinfo=UTC),
                synced_at=SYNCED_AT,
            )
        ]
    )
    warehouse.insert_whoop_private_documents(
        [
            document_to_row(
                account=ACCOUNT,
                kind="stress",
                doc_key="2026-12-01",
                payload=day2_later,
                collected_at=datetime(2026, 12, 1, 0, 0, tzinfo=UTC),
                synced_at=SYNCED_AT + timedelta(minutes=1),
            )
        ]
    )

    rows = _dicts(warehouse, "marts_health_stress_samples", order_by="sample_at")
    assert [(r["sample_at"], r["stress"], r["level"]) for r in rows] == [
        (datetime(2026, 11, 30, 23, 0, tzinfo=UTC), 0.8, "LOW"),
        (datetime(2026, 11, 30, 23, 1, tzinfo=UTC), 1.4, "MEDIUM"),
        (datetime(2026, 11, 30, 23, 2, tzinfo=UTC), 2.2, "HIGH"),
        (datetime(2026, 11, 30, 23, 3, tzinfo=UTC), 0.9, "LOW"),
    ]
