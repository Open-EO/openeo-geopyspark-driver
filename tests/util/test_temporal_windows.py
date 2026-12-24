import datetime

import pytest
from dateutil.relativedelta import relativedelta

from openeogeotrellis.util.temporal_windows import (
    TemporalWindows,
    find_day_with_multiple_instants,
    parse_iso8601_duration,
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
            "P1DT",
            "P1MT",
            "P1YT",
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


def covering_starts(start, end, size) -> list:
    windows = TemporalWindows.covering(start, end, size)
    return [windows.start(i) for i in range(windows.index(start), windows.index(end) + 2)]


class TestTemporalWindowsCovering:
    def test_monthly(self):
        starts = covering_starts(dt(2017, 9, 25, 11, 37), dt(2017, 12, 1), relativedelta(months=1))
        assert starts == [dt(2017, 9, 1), dt(2017, 10, 1), dt(2017, 11, 1), dt(2017, 12, 1), dt(2018, 1, 1)]

    def test_end_on_boundary_is_covered(self):
        starts = covering_starts(dt(2017, 1, 1), dt(2017, 3, 1), relativedelta(months=1))
        assert starts == [dt(2017, 1, 1), dt(2017, 2, 1), dt(2017, 3, 1), dt(2017, 4, 1)]

    def test_extent_shorter_than_one_window(self):
        starts = covering_starts(dt(2017, 9, 25), dt(2017, 9, 26), relativedelta(months=1))
        assert starts == [dt(2017, 9, 1), dt(2017, 10, 1)]

    def test_single_instant(self):
        starts = covering_starts(dt(2017, 9, 25, 11, 37), dt(2017, 9, 25, 11, 37), relativedelta(days=10))
        assert starts == [dt(2017, 9, 25), dt(2017, 10, 5)]

    def test_ten_days(self):
        starts = covering_starts(dt(2017, 9, 25, 11, 37), dt(2017, 10, 25, 11, 37), relativedelta(days=10))
        assert starts == [dt(2017, 9, 25), dt(2017, 10, 5), dt(2017, 10, 15), dt(2017, 10, 25), dt(2017, 11, 4)]

    def test_leap_year(self):
        starts = covering_starts(dt(2020, 2, 10), dt(2020, 3, 5), relativedelta(days=10))
        assert starts == [dt(2020, 2, 10), dt(2020, 2, 20), dt(2020, 3, 1), dt(2020, 3, 11)]

    def test_yearly_over_leap_day(self):
        starts = covering_starts(dt(2020, 2, 29), dt(2021, 3, 1), relativedelta(years=1))
        assert starts == [dt(2020, 1, 1), dt(2021, 1, 1), dt(2022, 1, 1)]

    def test_no_drift_over_many_months(self):
        size = relativedelta(months=1, days=15)
        windows = TemporalWindows.covering(dt(2017, 1, 10), dt(2020, 1, 1), size)
        assert windows.start(0) == dt(2017, 1, 1)
        assert windows.start(1) == dt(2017, 2, 16)
        assert windows.start(2) == dt(2017, 3, 31)
        assert windows.start(-1) == dt(2016, 11, 16)
        assert all(windows.start(i) == dt(2017, 1, 1) + size * i for i in range(-30, 30))

    def test_sub_daily(self):
        starts = covering_starts(dt(2017, 9, 25, 7, 0), dt(2017, 9, 25, 13, 0), relativedelta(hours=6))
        assert starts == [dt(2017, 9, 25, 6), dt(2017, 9, 25, 12), dt(2017, 9, 25, 18)]

    def test_max_windows(self):
        with pytest.raises(ValueError, match="results in more than 10 windows"):
            TemporalWindows.covering(dt(2017, 1, 1), dt(2017, 12, 31), relativedelta(days=1), max_windows=10)
        windows = TemporalWindows.covering(dt(2017, 1, 1), dt(2017, 1, 10), relativedelta(days=1), max_windows=10)
        assert windows.index(dt(2017, 1, 10)) == 9

    def test_overlap(self):
        windows = TemporalWindows.covering(dt(2017, 1, 1), dt(2017, 1, 10), relativedelta(days=1), relativedelta(days=1))
        assert windows.overlap == relativedelta(days=1)

    def test_max_overlap_windows(self):
        with pytest.raises(ValueError, match="more than 10 overlapping windows per instant"):
            TemporalWindows.covering(
                dt(2017, 1, 1),
                dt(2017, 1, 2),
                relativedelta(days=1),
                overlap=relativedelta(days=10),
                max_overlap_windows=10,
            )
        # Huge overlap should raise ValueError rather than OverflowError
        with pytest.raises(ValueError, match="overlapping windows per instant"):
            TemporalWindows.covering(
                dt(2017, 1, 1),
                dt(2017, 1, 2),
                relativedelta(days=1),
                overlap=relativedelta(years=10_000),
            )
        windows = TemporalWindows.covering(
            dt(2017, 1, 1),
            dt(2017, 1, 2),
            relativedelta(days=1),
            overlap=relativedelta(days=4),
            max_overlap_windows=10,
        )
        assert windows.overlap == relativedelta(days=4)


class TestTemporalWindows:
    # "P1M", anchored at 2017-09-01
    anchor = dt(2017, 9, 1)
    size = relativedelta(months=1)

    def test_basics(self):
        windows = TemporalWindows(self.anchor, self.size)
        assert windows.overlap is None
        assert [windows.start(i) for i in range(-1, 3)] == [
            dt(2017, 8, 1),
            dt(2017, 9, 1),
            dt(2017, 10, 1),
            dt(2017, 11, 1),
        ]
        assert repr(windows) == "TemporalWindows(anchor=2017-09-01 00:00:00, size=relativedelta(months=+1), overlap=None)"

    @pytest.mark.parametrize(
        ["size", "overlap"],
        [
            (relativedelta(), None),
            (relativedelta(days=-1), None),
            (relativedelta(months=1, days=-1), None),
            (relativedelta(months=1), relativedelta(days=-1)),
        ],
    )
    def test_invalid(self, size, overlap):
        with pytest.raises(ValueError):
            TemporalWindows(self.anchor, size, overlap=overlap)

    def test_zero_overlap_is_no_overlap(self):
        assert TemporalWindows(self.anchor, self.size, overlap=relativedelta()).overlap is None

    @pytest.mark.parametrize(
        ["instant", "expected"],
        [
            (dt(2017, 9, 1), [0]),
            (dt(2017, 9, 25, 11, 37), [0]),
            (dt(2017, 9, 30, 23, 59, 59), [0]),
            (dt(2017, 10, 1), [1]),
            (dt(2017, 10, 31, 23), [1]),
            (dt(2017, 8, 31), [-1]),
            (dt(2017, 11, 1), [2]),
            # Also far outside the time range of a layer
            (dt(2020, 1, 1), [28]),
            (dt(1970, 1, 1), [-572]),
        ],
    )
    def test_indices_without_overlap(self, instant, expected):
        assert TemporalWindows(self.anchor, self.size).indices(instant) == expected

    @pytest.mark.parametrize(
        ["instant", "expected"],
        [
            # Window -1: [2017-07-27, 2017-09-06), window 0: [2017-08-27, 2017-10-06), window 1: [2017-09-26, 2017-11-06)
            (dt(2017, 8, 26, 23), [-1]),
            (dt(2017, 8, 27), [-1, 0]),
            (dt(2017, 9, 25, 23), [0]),
            (dt(2017, 9, 26), [0, 1]),
            (dt(2017, 10, 1), [0, 1]),
            (dt(2017, 10, 5, 23), [0, 1]),
            (dt(2017, 10, 6), [1]),
            (dt(2017, 11, 5, 23), [1, 2]),
            (dt(2017, 11, 6), [2]),
        ],
    )
    def test_indices_with_overlap(self, instant, expected):
        windows = TemporalWindows(self.anchor, self.size, overlap=relativedelta(days=5))
        assert windows.indices(instant) == expected

    def test_indices_with_large_overlap(self):
        windows = TemporalWindows(dt(2017, 1, 1), relativedelta(days=1), overlap=relativedelta(days=2))
        assert windows.indices(dt(2017, 1, 5, 12)) == [2, 3, 4, 5, 6]

    def test_indices_with_clamped_month_overlap(self):
        # Shifting by one month clamps Jan 29-31 and Mar 29-31 to Feb 28, keeping the time of day,
        # so windows starting at 12:00 extend to Feb 28 12:00 and windows starting at 00:00 to Feb 28 00:00.
        windows = TemporalWindows(dt(2017, 3, 30), relativedelta(hours=12), overlap=relativedelta(months=1))
        assert windows.start(-1) - windows.overlap == dt(2017, 2, 28, 12)
        assert windows.start(0) - windows.overlap == dt(2017, 2, 28)
        assert windows.start(-120) + windows.overlap == dt(2017, 2, 28)
        assert windows.start(-119) + windows.overlap == dt(2017, 2, 28, 12)
        excluded = {-121, -119, -117, -3, -1, 1}
        assert windows.indices(dt(2017, 2, 28, 6)) == [i for i in range(-122, 3) if i not in excluded]

    @pytest.mark.parametrize(
        ["anchor", "size", "overlap", "n", "first", "last"],
        [
            # Non-monotonic extended starts: 2017-03-30T18:00 - P1M > 2017-03-31T00:00 - P1M
            (dt(2017, 3, 30), relativedelta(hours=6), relativedelta(months=1), 600, dt(2017, 1, 15), dt(2017, 6, 15)),
            (dt(2017, 1, 1), relativedelta(months=1, days=15), None, 50, dt(2014, 1, 1), dt(2020, 1, 1)),
            (dt(2020, 2, 29), relativedelta(years=1, days=1), relativedelta(months=1, days=1), 10, dt(2016, 1, 1), dt(2025, 1, 1)),
            (dt(2017, 9, 1), relativedelta(months=1), relativedelta(months=2), 100, dt(2014, 1, 1), dt(2020, 1, 1)),
            (dt(2017, 9, 25), relativedelta(days=10), relativedelta(days=30), 300, dt(2016, 1, 1), dt(2019, 1, 1)),
        ],
    )
    def test_indices_brute_force(self, anchor, size, overlap, n, first, last):
        windows = TemporalWindows(anchor, size, overlap=overlap)
        overlap = overlap or relativedelta()
        extended = [(i, anchor + size * i - overlap, anchor + size * (i + 1) + overlap) for i in range(-n, n + 1)]
        step = datetime.timedelta(hours=7, minutes=13, seconds=17)
        instant = first
        while instant < last:
            expected = [i for i, start, end in extended if start <= instant < end]
            assert expected
            assert windows.indices(instant) == expected, instant
            instant += step

    def test_window_start(self):
        windows = TemporalWindows(self.anchor, self.size, overlap=relativedelta(days=5))
        assert windows.window_start(dt(2017, 9, 25)) == dt(2017, 9, 1)
        assert windows.window_start(dt(2017, 10, 1)) == dt(2017, 10, 1)
        assert windows.window_start(dt(2017, 8, 31)) == dt(2017, 8, 1)
        assert windows.window_start(dt(2020, 1, 1)) == dt(2020, 1, 1)

    @pytest.mark.parametrize("overlap", [None, relativedelta(days=5)])
    def test_contains(self, overlap):
        windows = TemporalWindows(self.anchor, self.size, overlap=overlap)
        assert windows.contains(0, dt(2017, 9, 1))
        assert windows.contains(0, dt(2017, 9, 30, 23))
        assert not windows.contains(0, dt(2017, 10, 1))
        assert not windows.contains(1, dt(2017, 9, 30, 23))
        assert windows.contains(1, dt(2017, 10, 1))
        assert not windows.contains(1, dt(2017, 11, 1))
        assert windows.contains(-1, dt(2017, 8, 31, 23))

    def test_to_jvm_args(self):
        windows = TemporalWindows(self.anchor, self.size, overlap=relativedelta(days=5))
        assert windows.to_jvm_args() == (1504224000000000, 1, 0, 0, 5 * 24 * 3600 * 1_000_000)
        assert TemporalWindows(self.anchor, self.size).to_jvm_args() == (1504224000000000, 1, 0, 0, 0)
        windows = TemporalWindows(
            dt(1969, 12, 31),
            relativedelta(years=1, months=1, days=1, hours=1, minutes=1, seconds=1, microseconds=500_000),
            overlap=relativedelta(months=2, microseconds=1),
        )
        assert windows.to_jvm_args() == (-86_400_000_000, 13, 90_061_500_000, 2, 1)


class TestFindDayWithMultipleInstants:
    def test_empty_and_single_per_day(self):
        assert find_day_with_multiple_instants([]) is None
        assert find_day_with_multiple_instants([dt(2017, 9, 25, 11, 37)]) is None
        # Repeated identical timestamps (e.g. across spatial tiles) are one sample on that day.
        assert (
            find_day_with_multiple_instants([dt(2017, 9, 25, 11, 37), dt(2017, 9, 25, 11, 37), dt(2017, 9, 26, 0, 37)])
            is None
        )
        # Less than 24h apart but on different UTC calendar days.
        assert find_day_with_multiple_instants([dt(2017, 9, 25, 23, 0), dt(2017, 9, 26, 1, 0)]) is None

    def test_multiple_on_same_utc_day(self):
        result = find_day_with_multiple_instants(
            [dt(2017, 9, 25, 18, 0), dt(2017, 9, 26, 11, 0), dt(2017, 9, 25, 6, 0)]
        )
        assert result == (datetime.date(2017, 9, 25), (dt(2017, 9, 25, 6, 0), dt(2017, 9, 25, 18, 0)))

    def test_timezone_aware_converted_to_utc(self):
        utc = datetime.timezone.utc
        plus2 = datetime.timezone(datetime.timedelta(hours=2))
        # 2017-09-25T23:00Z and 2017-09-26T00:30+02:00 (= 2017-09-25T22:30Z) are on the same UTC day.
        result = find_day_with_multiple_instants(
            [
                datetime.datetime(2017, 9, 25, 23, 0, tzinfo=utc),
                datetime.datetime(2017, 9, 26, 0, 30, tzinfo=plus2),
            ]
        )
        assert result == (datetime.date(2017, 9, 25), (dt(2017, 9, 25, 22, 30), dt(2017, 9, 25, 23, 0)))

    def test_epoch_milliseconds(self):
        t1 = int(datetime.datetime(2017, 9, 25, 6, 0, tzinfo=datetime.timezone.utc).timestamp() * 1000)
        t2 = int(datetime.datetime(2017, 9, 25, 18, 0, tzinfo=datetime.timezone.utc).timestamp() * 1000)
        t3 = int(datetime.datetime(2017, 9, 26, 11, 0, tzinfo=datetime.timezone.utc).timestamp() * 1000)
        assert find_day_with_multiple_instants([t1, t1, t3]) is None
        assert find_day_with_multiple_instants([t2, t3, t1]) == (
            datetime.date(2017, 9, 25),
            (dt(2017, 9, 25, 6, 0), dt(2017, 9, 25, 18, 0)),
        )
        # Pre-1970 epoch ms
        assert find_day_with_multiple_instants([-1000, -5000]) == (
            datetime.date(1969, 12, 31),
            (dt(1969, 12, 31, 23, 59, 55), dt(1969, 12, 31, 23, 59, 59)),
        )
