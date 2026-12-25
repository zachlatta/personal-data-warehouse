"""Rebuild WHOOP's stored one-second heart rate from its six-second endpoint.

``metrics-service`` accepts ``step=6`` at the finest, but it does not
interpolate. It walks the stored samples: the first one at or after ``start``,
then each time the first one at least 6.000 seconds after the one it returned.
Six requests whose ``start`` moves by one second therefore carry six different
sixths of the series.

**Six requests are not enough.** Stored samples are about, not exactly, a
second apart. When the sixth sample arrives 5.99 s later the walk skips it and
takes the seventh, and from there on that request returns the same samples as
the neighbouring one. The seconds it should have carried are missing until the
end of the window. So the holes are asked for again, each request starting just
after the last known sample before the first unexplained hole. Such a request
either returns the missing samples or proves the hole is real, so the loop
always moves forward.
"""

from __future__ import annotations

from bisect import bisect_right
from collections.abc import Callable
from dataclasses import dataclass

STEP_MILLIS = 6_000
#: Neighbouring samples further apart than this have a second missing between them.
HOLE_MILLIS = 1_500
#: A request that starts this long after a known sample cannot return it, and
#: cannot miss the next one.
PAST_SAMPLE_MILLIS = 500

#: ``fetch(start_ms, end_ms)`` returns ``{sample time in epoch ms: bpm}``.
FetchGrid = Callable[[int, int], dict[int, int]]


@dataclass(frozen=True)
class SecondSeries:
    #: Every sample found, by epoch milliseconds. A zero is WHOOP's own marker
    #: for "no reading"; a second that is not here at all was never stored.
    samples: dict[int, int]
    requests: int
    #: False when ``max_requests`` ran out with holes still unexplained.
    complete: bool


def assemble_second_series(
    fetch: FetchGrid, *, start_ms: int, end_ms: int, max_requests: int
) -> SecondSeries:
    """Every stored sample in ``[start_ms, end_ms)``, and whether that is proven."""
    samples: dict[int, int] = {}
    proven_empty: list[tuple[int, int]] = []
    requests = 0

    def ask(start: int) -> None:
        nonlocal requests
        requests += 1
        grid = {at: bpm for at, bpm in fetch(start, end_ms).items() if start <= at < end_ms}
        samples.update(grid)
        # What the walk stepped over holds no sample.
        looked_from = start
        for at in sorted(grid):
            if at > looked_from:
                proven_empty.append((looked_from, at))
            looked_from = at + STEP_MILLIS
        if looked_from < end_ms:
            proven_empty.append((looked_from, end_ms))

    ask(start_ms)
    if not any(samples.values()):
        # Strap off, or before the first reading: one request says so.
        return SecondSeries(samples={}, requests=requests, complete=True)
    for shift in range(1, min(6, max_requests)):
        ask(start_ms + shift * 1_000)
    while (hole := _first_unexplained_hole(samples, proven_empty, start_ms, end_ms)) is not None:
        if requests >= max_requests:
            return SecondSeries(samples=samples, requests=requests, complete=False)
        ask(hole)
    return SecondSeries(samples=samples, requests=requests, complete=True)


def _first_unexplained_hole(
    samples: dict[int, int], proven_empty: list[tuple[int, int]], start_ms: int, end_ms: int
) -> int | None:
    """Where to ask next, or None when every hole is known to be real."""
    empties = sorted(proven_empty)
    # reach[i]: how far any of the first i+1 empty stretches extends.
    reach: list[int] = []
    for _, stop in empties:
        reach.append(max(stop, reach[-1] if reach else stop))
    starts = [start for start, _ in empties]
    known = sorted(samples)
    # The walk from ``start_ms`` itself already proved the leading edge.
    for before, after in zip(known, [*known[1:], end_ms]):
        if after - before <= HOLE_MILLIS:
            continue
        ask_from = before + PAST_SAMPLE_MILLIS
        index = bisect_right(starts, ask_from) - 1
        if index < 0 or reach[index] < after:
            return ask_from
    return None


def whole_seconds(samples: dict[int, int]) -> dict[int, int]:
    """``{epoch second: bpm}``, the grain the strap's own series is stored at.

    A sample belongs to the second it falls in. A few ms of drift across a
    second's edge can put two samples in one second and none beside it; the
    empty neighbour then takes the extra one, so no reading is lost.
    """
    seconds: dict[int, int] = {}
    for at in sorted(samples):
        second = at // 1_000
        if second in seconds:
            if second - 1 not in seconds:
                seconds[second - 1] = seconds[second]
            elif at % 1_000 >= 500:
                second += 1
            else:
                continue
        seconds[second] = samples[at]
    return seconds
