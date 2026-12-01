"""Parse WHOOP private ``stress`` documents into typed per-minute samples.

WHOOP's Stress Monitor BFF payload (stored as ``base_whoop_private.documents``
with ``kind = 'stress'``) carries ~1,380 per-minute points inside
``extended24_hour_graph.graph.plots[].plot.segments[].points[]``. Each point
has a normalized x-coordinate (``position_x`` in ``[0, 1]``) and scrubber text:
a stress value (``0.0``-``3.0``), a local clock label (``"3:27 PM"``, with no
date), and a band label (``"LOW"``/``"MEDIUM"``/``"HIGH"``).

Timestamp reconstruction rule:
1. Anchor: ``stressScoreTimestamp`` query parameter on top-level
   ``typeform_url``, parsed as UTC and truncated to the minute. It matches the
   last point's local minute.
2. Per-document UTC offset: ``last_label_minutes - anchor_utc_minutes``,
   wrapped modulo 24h into ``(-11h, +13h]`` (``-659..+780`` minutes). A 24h
   clock modulo cannot distinguish a 26h IANA range (``-12..+14h``), so
   ``(-11h, +13h]`` keeps Hawaii (``-10h``) and New Zealand summer (``+13h``)
   while wrapping only ``-12h..-11h`` and ``+14h``.
3. Backwards walk: sort points by ``position_x`` ascending and walk backwards
   from the anchor, subtracting ``(next_label - curr_label) mod 1440`` minutes
   (0 for a repeated minute). On DST transitions (e.g. ``1:59 AM -> 3:00 AM``
   spring forward or ``1:59 AM -> 1:00 AM`` fall back) or mid-day timezone
   changes, the local clock jumps by an integer number of hours while
   ``position_x`` advances linearly with true elapsed UTC time; when the
   document has at least two 1-minute steps, we estimate ``minutes_per_px``
   from their median ``dx`` and adjust ``delta_min`` by the nearest multiple of
   60 minutes that matches ``(next_px - curr_px) * minutes_per_px``.
4. Repeated minutes: both points are kept at the same minute-truncated
   ``sample_at`` (no synthetic sub-minute offset is invented) and ordered by
   ``point_index`` (0, 1, ...) in ``position_x`` order.
5. Failure mode: if a document has no ``extended24_hour_graph`` / points, no
   valid ``stressScoreTimestamp`` anchor, or any unparseable point label or
   value, return zero rows for that document and record the skip reason rather
   than guessing.
"""

from __future__ import annotations

import argparse
import json
import logging
import math
import re
import statistics
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any
from urllib.parse import parse_qs, urlparse

if TYPE_CHECKING:
    from personal_data_warehouse.postgres import PostgresWarehouse

_CLOCK_RE = re.compile(r"^\s*(\d{1,2}):(\d{2})\s*([AP]M)\s*$", re.IGNORECASE)
_MINUTES_PER_DAY = 24 * 60


@dataclass(frozen=True)
class _RawPoint:
    position_x: float
    label_minutes: int
    stress: float
    level: str


@dataclass(frozen=True)
class StressParseResult:
    rows: list[dict[str, Any]]
    utc_offset_minutes: int | None = None
    skip_reason: str | None = None


@dataclass(frozen=True)
class StressBackfillSummary:
    documents_scanned: int
    documents_parsed: int
    documents_skipped: int
    samples_written: int
    skip_reasons: dict[str, int]


def parse_clock_label_minutes(label: Any) -> int | None:
    """Parse a 12-hour clock label like ``'3:27 PM'`` to minutes since midnight."""
    if not isinstance(label, str):
        return None
    match = _CLOCK_RE.match(label)
    if match is None:
        return None
    hour = int(match.group(1))
    minute = int(match.group(2))
    period = match.group(3).upper()
    if not (1 <= hour <= 12 and 0 <= minute <= 59):
        return None
    hour_24 = (hour % 12) + (12 if period == "PM" else 0)
    return hour_24 * 60 + minute


def parse_stress_anchor(payload: Mapping[str, Any]) -> datetime | None:
    """Extract ``stressScoreTimestamp`` from ``typeform_url`` as a minute-truncated UTC datetime."""
    url = payload.get("typeform_url")
    if not isinstance(url, str) or not url.strip():
        return None
    params = parse_qs(urlparse(url).query)
    raw_values = params.get("stressScoreTimestamp")
    if not raw_values or not raw_values[0]:
        return None
    raw_ts = raw_values[0].strip()
    if raw_ts.endswith("Z"):
        raw_ts = raw_ts[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(raw_ts)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return None
    return parsed.astimezone(UTC).replace(second=0, microsecond=0)


def _compute_utc_offset_minutes(last_label_minutes: int, anchor: datetime) -> int:
    # Wrap modulo 24h into (-11h, +13h] (-659..+780 minutes): keeps Hawaii
    # (-10h) and New Zealand summer (+13h); a 24h clock cannot represent a 26h
    # span, so only Samoa (-11h), Baker Island (-12h), and Kiribati (+14h) wrap.
    anchor_utc_minutes = anchor.hour * 60 + anchor.minute
    offset = (last_label_minutes - anchor_utc_minutes) % _MINUTES_PER_DAY
    if offset > 780:
        offset -= _MINUTES_PER_DAY
    if offset <= -660:
        offset += _MINUTES_PER_DAY
    return offset


def _extract_raw_points(payload: Mapping[str, Any]) -> tuple[list[_RawPoint], str | None]:
    extended = payload.get("extended24_hour_graph")
    if not isinstance(extended, Mapping):
        return [], "missing_extended_graph"
    graph = extended.get("graph")
    if not isinstance(graph, Mapping):
        return [], "missing_extended_graph"
    plots = graph.get("plots")
    if not isinstance(plots, list):
        return [], "missing_extended_graph"

    raw_points: list[_RawPoint] = []
    for plot_wrapper in plots:
        if not isinstance(plot_wrapper, Mapping):
            continue
        inner = plot_wrapper.get("plot")
        if not isinstance(inner, Mapping):
            continue
        segments = inner.get("segments")
        if not isinstance(segments, list):
            continue
        for segment in segments:
            if not isinstance(segment, Mapping):
                continue
            points = segment.get("points")
            if not isinstance(points, list):
                continue
            for point in points:
                if not isinstance(point, Mapping):
                    return [], "unparseable_point"
                px = point.get("position_x")
                if isinstance(px, bool) or not isinstance(px, (int, float)) or not math.isfinite(float(px)):
                    return [], "unparseable_position_x"
                details = point.get("data_scrubber_details")
                if not isinstance(details, Mapping):
                    return [], "missing_scrubber_details"
                label_minutes = parse_clock_label_minutes(details.get("primary_contextual_display"))
                if label_minutes is None:
                    return [], "unparseable_label"
                raw_val = details.get("value_display")
                if raw_val is None or isinstance(raw_val, bool):
                    return [], "unparseable_value"
                try:
                    stress = float(str(raw_val).strip())
                except ValueError:
                    return [], "unparseable_value"
                if not math.isfinite(stress):
                    return [], "unparseable_value"
                level = str(details.get("secondary_contextual_display") or "").strip()
                raw_points.append(
                    _RawPoint(
                        position_x=float(px),
                        label_minutes=label_minutes,
                        stress=stress,
                        level=level,
                    )
                )

    if not raw_points:
        return [], "no_points"
    raw_points.sort(key=lambda pt: pt.position_x)
    return raw_points, None


def _estimate_minutes_per_px(points: list[_RawPoint]) -> float | None:
    one_min_dxs = [
        points[i + 1].position_x - points[i].position_x
        for i in range(len(points) - 1)
        if (points[i + 1].label_minutes - points[i].label_minutes) % _MINUTES_PER_DAY == 1
        and points[i + 1].position_x > points[i].position_x
    ]
    if len(one_min_dxs) < 2:
        return None
    median_dx = statistics.median(one_min_dxs)
    if median_dx <= 0:
        return None
    return 1.0 / median_dx


def parse_whoop_stress_samples(
    raw_json: Any,
    *,
    account: str,
    doc_key: str,
    synced_at: datetime,
    sync_version: int = 1,
) -> StressParseResult:
    """Reconstruct typed per-minute stress sample rows from one ``stress`` document."""
    payload: Any = raw_json
    if isinstance(payload, (bytes, bytearray)):
        payload = payload.decode("utf-8", errors="replace")
    if isinstance(payload, str):
        try:
            payload = json.loads(payload)
        except json.JSONDecodeError:
            return StressParseResult(rows=[], skip_reason="invalid_json")
    if not isinstance(payload, Mapping):
        return StressParseResult(rows=[], skip_reason="invalid_payload")

    anchor = parse_stress_anchor(payload)
    if anchor is None:
        return StressParseResult(rows=[], skip_reason="missing_anchor")

    points, err = _extract_raw_points(payload)
    if err is not None:
        return StressParseResult(rows=[], skip_reason=err)

    n = len(points)
    utc_offset_minutes = _compute_utc_offset_minutes(points[-1].label_minutes, anchor)
    minutes_per_px = _estimate_minutes_per_px(points)

    # Walk backwards from the anchor in position_x order.
    timestamps: list[datetime] = [anchor] * n
    for i in range(n - 2, -1, -1):
        delta_min = (points[i + 1].label_minutes - points[i].label_minutes) % _MINUTES_PER_DAY
        if minutes_per_px is not None:
            expected_min = (points[i + 1].position_x - points[i].position_x) * minutes_per_px
            hour_shift = round((expected_min - delta_min) / 60.0)
            if hour_shift != 0:
                candidate = delta_min + 60 * hour_shift
                if candidate >= 0:
                    delta_min = candidate
        timestamps[i] = timestamps[i + 1] - timedelta(minutes=delta_min)

    # Keep repeated minutes at their minute-truncated timestamp; point_index
    # (0, 1, ...) preserves position_x order within each minute.
    counts_by_ts: dict[datetime, int] = {}
    rows: list[dict[str, Any]] = []
    for pt, ts in zip(points, timestamps, strict=True):
        point_index = counts_by_ts.get(ts, 0)
        counts_by_ts[ts] = point_index + 1
        rows.append(
            {
                "account": account,
                "doc_key": doc_key,
                "sample_at": ts,
                "point_index": point_index,
                "stress": pt.stress,
                "level": pt.level,
                "utc_offset_minutes": utc_offset_minutes,
                "synced_at": synced_at,
                "sync_version": sync_version,
            }
        )
    return StressParseResult(rows=rows, utc_offset_minutes=utc_offset_minutes)


def backfill_whoop_private_stress_samples(
    warehouse: PostgresWarehouse,
    *,
    account: str | None = None,
    logger: logging.Logger | None = None,
) -> StressBackfillSummary:
    """Idempotently populate ``base_whoop_private.stress_samples`` from stored ``stress`` documents.

    Makes zero WHOOP API calls. Processes one stored document per transaction
    (delete-then-insert for ``(account, doc_key)``) so memory stays bounded and
    interrupted runs can be safely re-run.
    """
    log = logger or logging.getLogger(__name__)
    warehouse.ensure_whoop_private_tables()
    doc_keys = warehouse.list_whoop_private_stress_document_keys(account=account)

    documents_scanned = 0
    documents_parsed = 0
    documents_skipped = 0
    samples_written = 0
    skip_reasons: dict[str, int] = {}

    for doc_account, doc_key in doc_keys:
        documents_scanned += 1
        doc = warehouse.get_whoop_private_document(
            account=doc_account, kind="stress", doc_key=doc_key
        )
        if doc is None:
            continue
        result = parse_whoop_stress_samples(
            doc["raw_json"],
            account=doc_account,
            doc_key=doc_key,
            synced_at=doc["synced_at"],
            sync_version=int(doc.get("sync_version") or 1),
        )
        if result.skip_reason is not None:
            documents_skipped += 1
            skip_reasons[result.skip_reason] = skip_reasons.get(result.skip_reason, 0) + 1
            log.warning(
                "whoop_private stress backfill: skipped account=%s doc_key=%s reason=%s",
                doc_account,
                doc_key,
                result.skip_reason,
            )
            warehouse.replace_whoop_private_stress_samples_for_doc(
                account=doc_account, doc_key=doc_key, rows=[]
            )
            continue
        warehouse.replace_whoop_private_stress_samples_for_doc(
            account=doc_account, doc_key=doc_key, rows=result.rows
        )
        documents_parsed += 1
        samples_written += len(result.rows)

    log.info(
        "whoop_private stress backfill: scanned=%d parsed=%d skipped=%d samples=%d skip_reasons=%s",
        documents_scanned,
        documents_parsed,
        documents_skipped,
        samples_written,
        skip_reasons,
    )
    return StressBackfillSummary(
        documents_scanned=documents_scanned,
        documents_parsed=documents_parsed,
        documents_skipped=documents_skipped,
        samples_written=samples_written,
        skip_reasons=skip_reasons,
    )


def main() -> None:
    parser = argparse.ArgumentParser(
        description=(
            "Backfill base_whoop_private.stress_samples from stored "
            "base_whoop_private.documents (kind='stress') without API calls."
        )
    )
    parser.add_argument(
        "--account",
        default=None,
        help="Optional WHOOP private account to restrict the backfill to.",
    )
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    from personal_data_warehouse.config import load_settings
    from personal_data_warehouse.postgres import warehouse_from_settings

    settings = load_settings(require_gmail=False)
    warehouse = warehouse_from_settings(settings)
    summary = backfill_whoop_private_stress_samples(
        warehouse,
        account=args.account,
        logger=logging.getLogger("personal_data_warehouse.whoop_private_stress"),
    )
    print(
        json.dumps(
            {
                "documents_scanned": summary.documents_scanned,
                "documents_parsed": summary.documents_parsed,
                "documents_skipped": summary.documents_skipped,
                "samples_written": summary.samples_written,
                "skip_reasons": summary.skip_reasons,
            },
            sort_keys=True,
        )
    )


if __name__ == "__main__":
    main()
