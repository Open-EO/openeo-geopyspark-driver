"""
Chunk a temporal dimension into consecutive, non-overlapping windows of an ISO 8601 duration
(e.g. for `apply_neighborhood` with a temporal `size` like "P1M" or "P10D").

All datetimes are expected to be naive UTC (like `SpaceTimeKey.instant` in geopyspark).
"""

import bisect
import datetime
import re
from typing import List, Sequence

from dateutil.relativedelta import relativedelta

# Duration pattern from the openEO process specification (e.g. `apply_neighborhood` size/overlap "value").
_ISO8601_DURATION_REGEX = re.compile(
    r"^(-?)P(?=\d|T\d)(?:(\d+)Y)?(?:(\d+)M)?(?:(\d+)([DW]))?(?:T(?:(\d+)H)?(?:(\d+)M)?(?:(\d+(?:\.\d+)?)S)?)?$"
)

DEFAULT_MAX_WINDOWS = 100_000


def parse_iso8601_duration(duration: str) -> relativedelta:
    """
    Parse a strictly positive ISO 8601 duration (e.g. "P1M", "P10D", "P1Y6M", "PT6H") to a `relativedelta`.

    :raises ValueError: for invalid, negative or zero durations.
    """
    match = _ISO8601_DURATION_REGEX.match(duration) if isinstance(duration, str) else None
    if not match:
        raise ValueError(f"invalid ISO 8601 duration {duration!r}")
    sign, years, months, days, day_unit, hours, minutes, seconds = match.groups()
    if sign:
        raise ValueError(f"duration must be positive, but got {duration!r}")
    seconds = float(seconds or 0)
    whole_seconds = int(seconds)
    delta = relativedelta(
        years=int(years or 0),
        months=int(months or 0),
        days=int(days or 0) * (7 if day_unit == "W" else 1),
        hours=int(hours or 0),
        minutes=int(minutes or 0),
        seconds=whole_seconds,
        microseconds=round((seconds - whole_seconds) * 1_000_000),
    )
    if not delta:
        raise ValueError(f"duration must be positive, but got {duration!r}")
    return delta


def window_anchor(start: datetime.datetime, size: relativedelta) -> datetime.datetime:
    """
    Calendar-aligned start of the first window containing `start`:
    January 1st for year-only sizes, the first day of the month for sizes with a month component,
    and midnight of the start day otherwise (days, weeks, hours, minutes, seconds).
    """
    anchor = datetime.datetime.combine(start.date(), datetime.time.min)
    if size.months:
        anchor = anchor.replace(day=1)
    elif size.years:
        anchor = anchor.replace(month=1, day=1)
    return anchor


def temporal_window_bounds(
    start: datetime.datetime,
    end: datetime.datetime,
    size: relativedelta,
    max_windows: int = DEFAULT_MAX_WINDOWS,
) -> List[datetime.datetime]:
    """
    Boundaries `b` of consecutive, half-open windows `[b[i], b[i+1])` of the given size,
    covering `start` up to and including `end`.

    Boundaries are computed as `anchor + i * size` (instead of cumulatively adding `size`)
    to avoid drift due to month-end clamping.

    :raises ValueError: when more than `max_windows` windows would be needed.
    """
    anchor = window_anchor(start, size)
    bounds = [anchor]
    while len(bounds) < 2 or bounds[-1] <= end:
        if len(bounds) > max_windows:
            raise ValueError(
                f"temporal window size {size} results in more than {max_windows} windows between {start} and {end}"
            )
        bounds.append(anchor + size * len(bounds))
    return bounds


def window_index(bounds: Sequence[datetime.datetime], instant: datetime.datetime) -> int:
    """Index `i` of the window `[bounds[i], bounds[i+1])` containing `instant`, or -1 if not covered."""
    i = bisect.bisect_right(bounds, instant) - 1
    return i if 0 <= i < len(bounds) - 1 else -1
