"""
Chunk a temporal dimension into consecutive windows of an ISO 8601 duration, optionally with overlap
(e.g. for `apply_neighborhood` with a temporal `size` like "P1M" or "P10D").

All datetimes are expected to be naive UTC (like `SpaceTimeKey.instant` in geopyspark).
"""

import datetime
import re
from typing import Dict, Iterable, List, Optional, Tuple, Union

from dateutil.relativedelta import relativedelta

# Duration pattern from the openEO process specification (e.g. `apply_neighborhood` size/overlap "value").
_ISO8601_DURATION_REGEX = re.compile(
    r"^(-?)P(?=\d|T\d)(?:(\d+)Y)?(?:(\d+)M)?(?:(\d+)([DW]))?(?:T(?=\d)(?:(\d+)H)?(?:(\d+)M)?(?:(\d+(?:\.\d+)?)S)?)?$"
)

DEFAULT_MAX_WINDOWS = 100_000
DEFAULT_MAX_OVERLAP_WINDOWS = 1_000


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


def find_day_with_multiple_instants(
    instants: Iterable[Union[datetime.datetime, int]],
) -> Optional[Tuple[datetime.date, Tuple[datetime.datetime, datetime.datetime]]]:
    """
    Check if any UTC calendar day has more than one distinct instant.

    Accepts naive UTC or timezone-aware `datetime.datetime` objects, or epoch millisecond `int`s
    (as on JVM `SpaceTimeKey.instant()`).
    Returns `(utc_date, (first_instant, second_instant))` (naive UTC, sorted) for the first
    UTC day found with more than one distinct instant, or `None` if every UTC day has at most one.
    """
    seen_per_day: Dict[datetime.date, datetime.datetime] = {}
    for instant in instants:
        if isinstance(instant, datetime.datetime):
            dt = instant.astimezone(datetime.timezone.utc).replace(tzinfo=None) if instant.tzinfo else instant
        else:
            dt = datetime.datetime.fromtimestamp(int(instant) / 1000, tz=datetime.timezone.utc).replace(tzinfo=None)
        day = dt.date()
        prev = seen_per_day.get(day)
        if prev is None:
            seen_per_day[day] = dt
        elif prev != dt:
            return day, (prev, dt) if prev < dt else (dt, prev)
    return None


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


class TemporalWindows:
    """
    Consecutive, half-open windows `[start(i), start(i + 1))` for every (also negative) window index `i`,
    with `start(i) = anchor + i * size` (instead of cumulatively adding `size`, to avoid drift due to month-end clamping),
    optionally extended with `overlap` on both sides: `[start(i) - overlap, start(i + 1) + overlap)`.

    The windows are computed on the fly, so every instant is in a window
    (also outside the time range of a layer's metadata, e.g. after a UDF that changed the labels).
    """

    def __init__(self, anchor: datetime.datetime, size: relativedelta, overlap: Optional[relativedelta] = None):
        if not size or any(v < 0 for v in _components(size)):
            raise ValueError(f"window size must be positive, but got {size!r}")
        if overlap and any(v < 0 for v in _components(overlap)):
            raise ValueError(f"overlap must not be negative, but got {overlap!r}")
        self.anchor = anchor
        self.size = size
        self.overlap = overlap or None
        size_months, size_fixed = _split(size)
        # To estimate the window of an instant (exact without months, otherwise off by at most a few windows).
        self._average_size = size_months * _AVERAGE_MONTH + size_fixed
        overlap_months, overlap_fixed = _split(overlap or relativedelta())
        # Upper limit of the shift by the overlap (a month has at most 31 days).
        self._max_overlap = overlap_months * datetime.timedelta(days=31) + overlap_fixed

    @classmethod
    def covering(
        cls,
        start: datetime.datetime,
        end: datetime.datetime,
        size: relativedelta,
        overlap: Optional[relativedelta] = None,
        max_windows: int = DEFAULT_MAX_WINDOWS,
        max_overlap_windows: int = DEFAULT_MAX_OVERLAP_WINDOWS,
    ) -> "TemporalWindows":
        """
        Windows anchored at the calendar-aligned start of the window containing `start` (see `window_anchor`).

        :raises ValueError: when more than `max_windows` windows are needed to cover `start` up to and including `end`,
            or when `overlap` relative to `size` would replicate each instant into more than `max_overlap_windows` windows.
        """
        windows = cls(window_anchor(start, size), size, overlap=overlap)
        if windows.index(end) - windows.index(start) + 1 > max_windows:
            raise ValueError(
                f"temporal window size {size} results in more than {max_windows} windows between {start} and {end}"
            )
        if windows.overlap and 2 * windows._max_overlap // windows._average_size + 1 > max_overlap_windows:
            raise ValueError(
                f"temporal overlap {overlap} relative to window size {size} results in more than"
                f" {max_overlap_windows} overlapping windows per instant"
            )
        return windows

    def __repr__(self) -> str:
        return f"TemporalWindows(anchor={self.anchor}, size={self.size}, overlap={self.overlap})"

    def start(self, i: int) -> datetime.datetime:
        """Start of window `i` (inclusive, without overlap)."""
        return self.anchor + self.size * i

    def contains(self, i: int, instant: datetime.datetime) -> bool:
        """Is `instant` in window `i`, without overlap?"""
        return self.start(i) <= instant < self.start(i + 1)

    def index(self, instant: datetime.datetime) -> int:
        """Index of the window (without overlap) containing `instant`."""
        i = (instant - self.anchor) // self._average_size
        while self.start(i) > instant:
            i -= 1
        while self.start(i + 1) <= instant:
            i += 1
        return i

    def window_start(self, instant: datetime.datetime) -> datetime.datetime:
        """Start of the window (without overlap) containing `instant`."""
        return self.start(self.index(instant))

    def indices(self, instant: datetime.datetime) -> List[int]:
        """Indices of all windows (including their overlap) containing `instant`."""
        if not self.overlap:
            return [self.index(instant)]
        # Month-end clamping can make the extended windows non-monotonic
        # (e.g. Mar 30 18:00 - P1M > Mar 31 00:00 - P1M), so check all candidates.
        first = self.index(instant - self._max_overlap)
        last = self.index(instant + self._max_overlap)
        return [
            i
            for i in range(first, last + 1)
            if self.start(i) - self.overlap <= instant < self.start(i + 1) + self.overlap
        ]

    def to_jvm_args(self) -> Tuple[int, int, int, int, int]:
        """
        Anchor (epoch micros), size (months, micros) and overlap (months, micros),
        e.g. for `org.openeo.geotrellis.udf.CalendarTemporalWindows`.
        """
        size_months, size_fixed = _split(self.size)
        overlap_months, overlap_fixed = _split(self.overlap or relativedelta())
        return (
            (self.anchor - _EPOCH) // _MICROSECOND,
            size_months,
            size_fixed // _MICROSECOND,
            overlap_months,
            overlap_fixed // _MICROSECOND,
        )


_EPOCH = datetime.datetime(1970, 1, 1)
_MICROSECOND = datetime.timedelta(microseconds=1)
# Average month of the Gregorian calendar.
_AVERAGE_MONTH = datetime.timedelta(days=30.436875)


def _components(delta: relativedelta) -> Tuple[int, ...]:
    return (delta.years, delta.months, delta.days, delta.hours, delta.minutes, delta.seconds, delta.microseconds)


def _split(delta: relativedelta) -> Tuple[int, datetime.timedelta]:
    """Calendar months and fixed part of a `relativedelta` (which first adds the months, then the fixed part)."""
    return delta.years * 12 + delta.months, datetime.timedelta(
        days=delta.days,
        hours=delta.hours,
        minutes=delta.minutes,
        seconds=delta.seconds,
        microseconds=delta.microseconds,
    )
