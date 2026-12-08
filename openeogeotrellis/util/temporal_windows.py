"""
Chunk a temporal dimension into consecutive windows of an ISO 8601 duration, optionally with overlap
(e.g. for `apply_neighborhood` with a temporal `size` like "P1M" or "P10D").

All datetimes are expected to be naive UTC (like `SpaceTimeKey.instant` in geopyspark).
"""

import bisect
import datetime
import itertools
import re
from typing import List, Optional, Sequence, Tuple

from dateutil.relativedelta import relativedelta

# Duration pattern from the openEO process specification (e.g. `apply_neighborhood` size/overlap "value").
_ISO8601_DURATION_REGEX = re.compile(
    r"^(-?)P(?=\d|T\d)(?:(\d+)Y)?(?:(\d+)M)?(?:(\d+)([DW]))?(?:T(?:(\d+)H)?(?:(\d+)M)?(?:(\d+(?:\.\d+)?)S)?)?$"
)

DEFAULT_MAX_WINDOWS = 100_000


def parse_iso8601_duration(duration: str, allow_zero: bool = False) -> relativedelta:
    """
    Parse a positive ISO 8601 duration (e.g. "P1M", "P10D", "P1Y6M", "PT6H") to a `relativedelta`.

    :param allow_zero: accept zero durations (e.g. "P0D"), resulting in an empty (falsy) `relativedelta`.
    :raises ValueError: for invalid or negative durations, and zero durations unless allowed.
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
    if not delta and not allow_zero:
        raise ValueError(f"duration must be positive, but got {duration!r}")
    return delta


def window_anchor(start: datetime.datetime, size: relativedelta) -> datetime.datetime:
    """
    Calendar-aligned start of the first window containing `start`:
    January 1st for year-only sizes, the first day of the month for sizes with a month component,
    and midnight of the start day otherwise (days, weeks, hours, minutes, seconds, and years with those like "P1Y1D").
    """
    anchor = datetime.datetime.combine(start.date(), datetime.time.min)
    if size.months:
        return anchor.replace(day=1)
    year_only = not any([size.days, size.hours, size.minutes, size.seconds, size.microseconds])
    if size.years and year_only:
        return anchor.replace(month=1, day=1)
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


class TemporalWindows:
    """
    Consecutive, half-open windows `[bounds[i], bounds[i+1])`,
    optionally extended with `overlap` on both sides: `[bounds[i] - overlap, bounds[i+1] + overlap)`.
    """

    def __init__(self, bounds: Sequence[datetime.datetime], overlap: Optional[relativedelta] = None):
        if len(bounds) < 2:
            raise ValueError(f"at least 2 window bounds required, but got {bounds!r}")
        self.bounds = list(bounds)
        self.overlap = overlap or None
        self._lower = [b - overlap for b in self.bounds[:-1]] if overlap else self.bounds[:-1]
        self._upper = [b + overlap for b in self.bounds[1:]] if overlap else self.bounds[1:]
        # Month-end clamping can make the shifted bounds non-monotonic (e.g. Mar 30 18:00 - P1M > Mar 31 00:00 - P1M),
        # so bisect on monotonic envelopes to find candidates, and check those exactly.
        self._lower_envelope = list(itertools.accumulate(reversed(self._lower), min))[::-1]
        self._upper_envelope = list(itertools.accumulate(self._upper, max))

    def __len__(self) -> int:
        return len(self.bounds) - 1

    def __repr__(self) -> str:
        return (
            f"TemporalWindows({len(self)} windows from {self.bounds[0]} to {self.bounds[-1]}, overlap={self.overlap})"
        )

    def start(self, i: int) -> datetime.datetime:
        return self.bounds[i]

    def contains(self, i: int, instant: datetime.datetime) -> bool:
        """Is `instant` in window `i`, without overlap?"""
        return self.bounds[i] <= instant < self.bounds[i + 1]

    def window_start(self, instant: datetime.datetime) -> Optional[datetime.datetime]:
        """Start of the window (without overlap) containing `instant`, or None if not covered."""
        i = bisect.bisect_right(self.bounds, instant) - 1
        return self.bounds[i] if 0 <= i < len(self) else None

    def indices(self, instant: datetime.datetime) -> List[int]:
        """Indices of all windows (including their overlap) containing `instant` (empty if not covered)."""
        first = bisect.bisect_right(self._upper_envelope, instant)
        last = bisect.bisect_right(self._lower_envelope, instant) - 1
        return [i for i in range(first, last + 1) if self._lower[i] <= instant < self._upper[i]]

    def to_epoch_millis(self) -> Tuple[List[int], List[int], List[int]]:
        """
        Window bounds, extended (with overlap) window starts and extended window ends in epoch millis
        (e.g. for `org.openeo.geotrellis.udf.TemporalWindows`).
        """
        return (
            [_epoch_millis_ceil(b) for b in self.bounds],
            [_epoch_millis_ceil(b) for b in self._lower],
            [_epoch_millis_ceil(b) for b in self._upper],
        )


_EPOCH = datetime.datetime(1970, 1, 1)


def _epoch_millis_ceil(instant: datetime.datetime) -> int:
    # Round up: an instant in whole millis `t` is `>= instant` (or `< instant`) iff it is `>=` (or `<`) the result.
    return -((_EPOCH - instant) // datetime.timedelta(milliseconds=1))
