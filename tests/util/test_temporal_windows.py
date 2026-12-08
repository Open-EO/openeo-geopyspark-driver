import datetime

import pytest
from dateutil.relativedelta import relativedelta

from openeogeotrellis.util.temporal_windows import (
    parse_iso8601_duration,
    temporal_window_bounds,
    window_anchor,
    window_index,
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


class TestWindowIndex:
    bounds = [dt(2017, 9, 1), dt(2017, 10, 1), dt(2017, 11, 1)]

    @pytest.mark.parametrize(
        ["instant", "expected"],
        [
            (dt(2017, 9, 1), 0),
            (dt(2017, 9, 25, 11, 37), 0),
            (dt(2017, 9, 30, 23, 59, 59), 0),
            (dt(2017, 10, 1), 1),
            (dt(2017, 10, 31, 23), 1),
            (dt(2017, 8, 31), -1),
            (dt(2017, 11, 1), -1),
        ],
    )
    def test_window_index(self, instant, expected):
        assert window_index(self.bounds, instant) == expected
