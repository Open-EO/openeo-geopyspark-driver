import datetime

import pytest
from dateutil.relativedelta import relativedelta

from openeogeotrellis.util.temporal_windows import (
    TemporalWindows,
    parse_iso8601_duration,
    temporal_window_bounds,
    window_anchor,
)


def dt(*args) -> datetime.datetime:
    return datetime.datetime(*args)


class TestParseIso8601Duration:
    @pytest.mark.parametrize(
        ["duration", "expected"],
        [
            ("P1D", relativedelta(days=1)),
            ("P10D", relativedelta(days=10)),
            ("P1W", relativedelta(days=7)),
            ("P2W", relativedelta(days=14)),
            ("P1M", relativedelta(months=1)),
            ("P3M", relativedelta(months=3)),
            ("P12M", relativedelta(years=1)),
            ("P1Y", relativedelta(years=1)),
            ("P1Y6M", relativedelta(years=1, months=6)),
            ("P1M15D", relativedelta(months=1, days=15)),
            ("P1DT6H", relativedelta(days=1, hours=6)),
            ("PT6H", relativedelta(hours=6)),
            ("PT1M", relativedelta(minutes=1)),
            ("PT30S", relativedelta(seconds=30)),
            ("PT0.5S", relativedelta(microseconds=500_000)),
            ("P1Y2M3DT4H5M6S", relativedelta(years=1, months=2, days=3, hours=4, minutes=5, seconds=6)),
        ],
    )
    def test_valid(self, duration, expected):
        assert parse_iso8601_duration(duration) == expected

    def test_p1w_equals_p7d(self):
        assert parse_iso8601_duration("P1W") == parse_iso8601_duration("P7D")

    @pytest.mark.parametrize(
        "duration",
        [
            "",
            "P",
            "PT",
            "P1",
            "1D",
            "2M",
            "p1m",
            "P1m",
            " P1M",
            "P1M ",
            "P-1D",
            "P0.5D",
            "P1.5M",
            "P1W2D",
            "month",
            None,
            1,
        ],
    )
    def test_invalid(self, duration):
        with pytest.raises(ValueError, match="invalid ISO 8601 duration"):
            parse_iso8601_duration(duration)

    @pytest.mark.parametrize("duration", ["-P1D", "-P1M", "P0D", "PT0S", "P0Y0M0DT0H0M0S", "PT0.0000001S"])
    def test_not_positive(self, duration):
        with pytest.raises(ValueError, match="duration must be positive"):
            parse_iso8601_duration(duration)

    @pytest.mark.parametrize("duration", ["P0D", "PT0S", "P0Y0M0DT0H0M0S"])
    def test_allow_zero(self, duration):
        assert parse_iso8601_duration(duration, allow_zero=True) == relativedelta()
        assert not parse_iso8601_duration(duration, allow_zero=True)

    @pytest.mark.parametrize("duration", ["-P1D", "-P0D", "P1m", 0])
    def test_allow_zero_invalid(self, duration):
        with pytest.raises(ValueError):
            parse_iso8601_duration(duration, allow_zero=True)

    def test_allow_zero_positive(self):
        assert parse_iso8601_duration("P2D", allow_zero=True) == relativedelta(days=2)


class TestWindowAnchor:
    @pytest.mark.parametrize(
        ["size", "expected"],
        [
            ("P1D", dt(2017, 9, 25)),
            ("P10D", dt(2017, 9, 25)),
            ("P1W", dt(2017, 9, 25)),
            ("PT6H", dt(2017, 9, 25)),
            ("P1M", dt(2017, 9, 1)),
            ("P3M", dt(2017, 9, 1)),
            ("P1M15D", dt(2017, 9, 1)),
            ("P1Y6M", dt(2017, 9, 1)),
            ("P1Y", dt(2017, 1, 1)),
            ("P12M", dt(2017, 1, 1)),
            ("P1Y1D", dt(2017, 9, 25)),
            ("P1YT6H", dt(2017, 9, 25)),
        ],
    )
    def test_anchor(self, size, expected):
        assert window_anchor(dt(2017, 9, 25, 11, 37), parse_iso8601_duration(size)) == expected


class TestTemporalWindowBounds:
    def test_monthly(self):
        bounds = temporal_window_bounds(dt(2017, 9, 25, 11, 37), dt(2017, 12, 1), relativedelta(months=1))
        assert bounds == [dt(2017, 9, 1), dt(2017, 10, 1), dt(2017, 11, 1), dt(2017, 12, 1), dt(2018, 1, 1)]

    def test_end_on_boundary_is_covered(self):
        bounds = temporal_window_bounds(dt(2017, 1, 1), dt(2017, 3, 1), relativedelta(months=1))
        assert bounds == [dt(2017, 1, 1), dt(2017, 2, 1), dt(2017, 3, 1), dt(2017, 4, 1)]

    def test_extent_shorter_than_one_window(self):
        bounds = temporal_window_bounds(dt(2017, 9, 25), dt(2017, 9, 26), relativedelta(months=1))
        assert bounds == [dt(2017, 9, 1), dt(2017, 10, 1)]

    def test_single_instant(self):
        bounds = temporal_window_bounds(dt(2017, 9, 25, 11, 37), dt(2017, 9, 25, 11, 37), relativedelta(days=10))
        assert bounds == [dt(2017, 9, 25), dt(2017, 10, 5)]

    def test_ten_days(self):
        bounds = temporal_window_bounds(dt(2017, 9, 25, 11, 37), dt(2017, 10, 25, 11, 37), relativedelta(days=10))
        assert bounds == [dt(2017, 9, 25), dt(2017, 10, 5), dt(2017, 10, 15), dt(2017, 10, 25), dt(2017, 11, 4)]

    def test_leap_year(self):
        bounds = temporal_window_bounds(dt(2020, 2, 10), dt(2020, 3, 5), relativedelta(days=10))
        assert bounds == [dt(2020, 2, 10), dt(2020, 2, 20), dt(2020, 3, 1), dt(2020, 3, 11)]

    def test_yearly_over_leap_day(self):
        bounds = temporal_window_bounds(dt(2020, 2, 29), dt(2021, 3, 1), relativedelta(years=1))
        assert bounds == [dt(2020, 1, 1), dt(2021, 1, 1), dt(2022, 1, 1)]

    def test_no_drift_over_many_months(self):
        size = relativedelta(months=1, days=15)
        bounds = temporal_window_bounds(dt(2017, 1, 10), dt(2020, 1, 1), size)
        assert bounds[0] == dt(2017, 1, 1)
        assert bounds[1] == dt(2017, 2, 16)
        assert bounds[2] == dt(2017, 3, 31)
        assert all(bounds[i] == dt(2017, 1, 1) + size * i for i in range(len(bounds)))

    def test_sub_daily(self):
        bounds = temporal_window_bounds(dt(2017, 9, 25, 7, 0), dt(2017, 9, 25, 13, 0), relativedelta(hours=6))
        assert bounds == [dt(2017, 9, 25, 0), dt(2017, 9, 25, 6), dt(2017, 9, 25, 12), dt(2017, 9, 25, 18)]

    def test_max_windows(self):
        with pytest.raises(ValueError, match="results in more than 10 windows"):
            temporal_window_bounds(dt(2017, 1, 1), dt(2017, 12, 31), relativedelta(days=1), max_windows=10)
        assert len(temporal_window_bounds(dt(2017, 1, 1), dt(2017, 1, 10), relativedelta(days=1), max_windows=10)) == 11


class TestTemporalWindows:
    bounds = [dt(2017, 9, 1), dt(2017, 10, 1), dt(2017, 11, 1)]

    def test_basics(self):
        windows = TemporalWindows(self.bounds)
        assert len(windows) == 2
        assert windows.overlap is None
        assert [windows.start(i) for i in range(len(windows))] == [dt(2017, 9, 1), dt(2017, 10, 1)]
        assert "2 windows" in repr(windows)

    def test_too_few_bounds(self):
        with pytest.raises(ValueError, match="at least 2 window bounds"):
            TemporalWindows([dt(2017, 9, 1)])

    def test_zero_overlap_is_no_overlap(self):
        assert TemporalWindows(self.bounds, overlap=relativedelta()).overlap is None

    @pytest.mark.parametrize(
        ["instant", "expected"],
        [
            (dt(2017, 9, 1), [0]),
            (dt(2017, 9, 25, 11, 37), [0]),
            (dt(2017, 9, 30, 23, 59, 59), [0]),
            (dt(2017, 10, 1), [1]),
            (dt(2017, 10, 31, 23), [1]),
            (dt(2017, 8, 31), []),
            (dt(2017, 11, 1), []),
        ],
    )
    def test_indices_without_overlap(self, instant, expected):
        assert list(TemporalWindows(self.bounds).indices(instant)) == expected

    @pytest.mark.parametrize(
        ["instant", "expected"],
        [
            # Window 0: [2017-08-27, 2017-10-06), window 1: [2017-09-26, 2017-11-06)
            (dt(2017, 8, 26, 23), []),
            (dt(2017, 8, 27), [0]),
            (dt(2017, 9, 25, 23), [0]),
            (dt(2017, 9, 26), [0, 1]),
            (dt(2017, 10, 1), [0, 1]),
            (dt(2017, 10, 5, 23), [0, 1]),
            (dt(2017, 10, 6), [1]),
            (dt(2017, 11, 5, 23), [1]),
            (dt(2017, 11, 6), []),
        ],
    )
    def test_indices_with_overlap(self, instant, expected):
        windows = TemporalWindows(self.bounds, overlap=relativedelta(days=5))
        assert list(windows.indices(instant)) == expected

    def test_indices_with_large_overlap(self):
        bounds = [dt(2017, 1, d) for d in range(1, 11)]
        windows = TemporalWindows(bounds, overlap=relativedelta(days=2))
        assert list(windows.indices(dt(2017, 1, 5, 12))) == [2, 3, 4, 5, 6]
        assert list(windows.indices(dt(2016, 12, 30))) == [0]
        assert list(windows.indices(dt(2017, 1, 11, 23))) == [8]

    def test_indices_with_clamped_month_overlap(self):
        # Subtracting one month from both 2017-03-30 and 2017-03-31 gives 2017-02-28
        # Window 0: [2017-02-28, 2017-04-30), window 1: [2017-02-28, 2017-05-01)
        bounds = [dt(2017, 3, 30), dt(2017, 3, 31), dt(2017, 4, 1)]
        windows = TemporalWindows(bounds, overlap=relativedelta(months=1))
        assert list(windows.indices(dt(2017, 2, 27))) == []
        assert list(windows.indices(dt(2017, 2, 28))) == [0, 1]
        assert list(windows.indices(dt(2017, 4, 29, 23))) == [0, 1]
        assert list(windows.indices(dt(2017, 4, 30))) == [1]
        assert list(windows.indices(dt(2017, 5, 1))) == []

    def test_indices_with_non_monotonic_sub_daily_bounds(self):
        # Subtracting one month from 2017-03-30T18:00 gives 2017-02-28T18:00, but from 2017-03-31T00:00 2017-02-28T00:00
        bounds = [dt(2017, 3, 30, 12), dt(2017, 3, 30, 18), dt(2017, 3, 31), dt(2017, 3, 31, 6)]
        windows = TemporalWindows(bounds, overlap=relativedelta(months=1))
        lower = [b - relativedelta(months=1) for b in bounds[:-1]]
        upper = [b + relativedelta(months=1) for b in bounds[1:]]
        assert lower != sorted(lower)
        instants = [dt(2017, 2, 28) + datetime.timedelta(hours=h) for h in range(0, 24 * 62, 3)]
        for instant in instants:
            expected = [i for i in range(len(windows)) if lower[i] <= instant < upper[i]]
            assert windows.indices(instant) == expected, instant

    def test_window_start(self):
        windows = TemporalWindows(self.bounds, overlap=relativedelta(days=5))
        assert windows.window_start(dt(2017, 9, 25)) == dt(2017, 9, 1)
        assert windows.window_start(dt(2017, 10, 1)) == dt(2017, 10, 1)
        assert windows.window_start(dt(2017, 8, 31)) is None
        assert windows.window_start(dt(2017, 11, 1)) is None

    @pytest.mark.parametrize("overlap", [None, relativedelta(days=5)])
    def test_contains(self, overlap):
        windows = TemporalWindows(self.bounds, overlap=overlap)
        assert windows.contains(0, dt(2017, 9, 1))
        assert windows.contains(0, dt(2017, 9, 30, 23))
        assert not windows.contains(0, dt(2017, 10, 1))
        assert not windows.contains(1, dt(2017, 9, 30, 23))
        assert windows.contains(1, dt(2017, 10, 1))
        assert not windows.contains(1, dt(2017, 11, 1))

    def test_to_epoch_millis(self):
        windows = TemporalWindows(self.bounds, overlap=relativedelta(days=5))
        assert windows.to_epoch_millis() == (
            [1504224000000, 1506816000000, 1509494400000],
            [1503792000000, 1506384000000],
            [1507248000000, 1509926400000],
        )
        assert TemporalWindows(self.bounds).to_epoch_millis() == (
            [1504224000000, 1506816000000, 1509494400000],
            [1504224000000, 1506816000000],
            [1506816000000, 1509494400000],
        )

    def test_to_epoch_millis_rounds_up(self):
        bounds = [dt(1970, 1, 1, 0, 0, 0, 1), dt(1970, 1, 1, 0, 0, 0, 1000), dt(1969, 12, 31, 23, 59, 59, 999_999)]
        assert TemporalWindows(sorted(bounds)).to_epoch_millis()[0] == [0, 1, 1]
