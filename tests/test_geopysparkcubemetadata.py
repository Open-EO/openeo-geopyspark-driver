import datetime

import pytest

from openeogeotrellis.geopysparkcubemetadata import GeopysparkCubeMetadata


class TestGeopysparkCubeMetadata:

    @pytest.mark.parametrize(
        ["this_temporal_extent", "that_temporal_extent", "expected"],
        [
            (
                ("2024-09-02T00:00:00+00:00", "2024-09-03T00:00:00+00:00"),  # this fully within that
                ("2024-09-01T00:00:00+00:00", "2024-09-04T00:00:00+00:00"),
                ("2024-09-02T00:00:00+00:00", "2024-09-03T00:00:00+00:00"),
            ),
            (
                ("2024-09-01T00:00:00+00:00", "2024-09-04T00:00:00+00:00"),  # that fully within this
                ("2024-09-02T00:00:00+00:00", "2024-09-03T00:00:00+00:00"),
                ("2024-09-02T00:00:00+00:00", "2024-09-03T00:00:00+00:00"),
            ),
            (
                ("2024-09-02T00:00:00+00:00", "2024-09-04T00:00:00+00:00"),  # that intersects this on the earlier side
                ("2024-09-01T00:00:00+00:00", "2024-09-03T00:00:00+00:00"),
                ("2024-09-02T00:00:00+00:00", "2024-09-03T00:00:00+00:00"),
            ),
            (
                ("2024-09-01T00:00:00+00:00", "2024-09-03T00:00:00+00:00"),  # that intersects this on the later side
                ("2024-09-02T00:00:00+00:00", "2024-09-04T00:00:00+00:00"),
                ("2024-09-02T00:00:00+00:00", "2024-09-03T00:00:00+00:00"),
            ),
            (
                ("2024-09-01T00:00:00+00:00", "2024-09-02T00:00:00+00:00"),  # this earlier than that
                ("2024-09-03T00:00:00+00:00", "2024-09-04T00:00:00+00:00"),
                "Empty temporal extent after filtering",
            ),
            (
                ("2024-09-03T00:00:00+00:00", "2024-09-04T00:00:00+00:00"),  # this later than that
                ("2024-09-01T00:00:00+00:00", "2024-09-02T00:00:00+00:00"),
                "Empty temporal extent after filtering",
            ),
            ((None, None), (None, None), (None, None)),
            ((None, "2024-09-09"), (None, None), (None, "2024-09-09")),
            (("2024-09-09", None), (None, None), ("2024-09-09", None)),
            ((None, None), (None, "2024-09-09"), (None, "2024-09-09")),
            ((None, None), ("2024-09-09", None), ("2024-09-09", None)),
            ((None, "2024-09-09"), (None, "2024-11-11"), (None, "2024-09-09")),
            ((None, "2024-11-11"), (None, "2024-09-09"), (None, "2024-09-09")),
            (("2024-09-09", None), ("2024-11-11", None), ("2024-11-11", None)),
            (("2024-11-11", None), ("2024-09-09", None), ("2024-11-11", None)),
            ((None, "2024-09-09"), ("2024-11-11", None), "Empty temporal extent after filtering"),
            ((None, "2024-11-11"), ("2024-09-09", None), ("2024-09-09", "2024-11-11")),
            (("2024-11-11", None), (None, "2024-09-09"), "Empty temporal extent after filtering"),
            (("2024-09-09", None), (None, "2024-11-11"), ("2024-09-09", "2024-11-11")),
            (("2024-09-09", "2024-11-11"), ("2024-10-10", None), ("2024-10-10", "2024-11-11")),
            (("2024-09-09", "2024-11-11"), (None, "2024-10-10"), ("2024-09-09", "2024-10-10")),
            (("2024-10-10", None), ("2024-09-09", "2024-11-11"), ("2024-10-10", "2024-11-11")),
            ((None, "2024-10-10"), ("2024-09-09", "2024-11-11"), ("2024-09-09", "2024-10-10")),
        ],
    )
    def test_filter_temporal_overlapping_extents(self, this_temporal_extent, that_temporal_extent, expected):
        metadata = GeopysparkCubeMetadata(metadata={}, temporal_extent=this_temporal_extent)
        that_start, that_end = that_temporal_extent
        if isinstance(expected, tuple):
            assert metadata.filter_temporal(start=that_start, end=that_end).temporal_extent == expected
        elif isinstance(expected, str):
            with pytest.raises(ValueError, match=expected):
                metadata.filter_temporal(start=that_start, end=that_end)
        else:
            raise ValueError(f"Invalid test case: {expected=}")


def test_get_GSD_in_meters_band_aliases():
    metadata = GeopysparkCubeMetadata(
        {
            "cube:dimensions": {"bands": {"type": "bands", "values": ["B04"]}},
            "summaries": {"eo:bands": [{"name": "B04", "aliases": ["IMAGE_RED"], "gsd": 10}]},
        }
    )
    gsd = metadata.get_GSD_in_meters()
    assert gsd["B04"] == (10, 10)
    assert gsd["IMAGE_RED"] == (10, 10)


@pytest.mark.parametrize(
    ["initial_extent", "start", "expected_extent"],
    [
        (
            ("2017-09-25", "2017-10-25"),
            datetime.datetime(2017, 9, 1),
            ("2017-09-01", "2017-10-25"),
        ),
        (
            ("2017-09-25T11:37:00Z", "2017-10-25T11:37:00Z"),
            datetime.datetime(2017, 9, 1),
            ("2017-09-01T00:00:00Z", "2017-10-25T11:37:00Z"),
        ),
        (
            (datetime.date(2017, 9, 25), datetime.date(2017, 10, 25)),
            datetime.datetime(2017, 9, 1),
            (datetime.date(2017, 9, 1), datetime.date(2017, 10, 25)),
        ),
        (
            (datetime.datetime(2017, 9, 25, 11, 37), datetime.datetime(2017, 10, 25, 11, 37)),
            datetime.datetime(2017, 9, 1),
            (datetime.datetime(2017, 9, 1), datetime.datetime(2017, 10, 25, 11, 37)),
        ),
        (
            (
                datetime.datetime(2017, 9, 25, 11, 37, tzinfo=datetime.timezone.utc),
                datetime.datetime(2017, 10, 25, 11, 37, tzinfo=datetime.timezone.utc),
            ),
            datetime.datetime(2017, 9, 1),
            (
                datetime.datetime(2017, 9, 1, tzinfo=datetime.timezone.utc),
                datetime.datetime(2017, 10, 25, 11, 37, tzinfo=datetime.timezone.utc),
            ),
        ),
        (
            (
                datetime.datetime(2017, 9, 25, 13, 37, tzinfo=datetime.timezone(datetime.timedelta(hours=2))),
                datetime.datetime(2017, 10, 25, 13, 37, tzinfo=datetime.timezone(datetime.timedelta(hours=2))),
            ),
            datetime.datetime(2017, 9, 1, 0, 0),
            (
                datetime.datetime(2017, 9, 1, 2, 0, tzinfo=datetime.timezone(datetime.timedelta(hours=2))),
                datetime.datetime(2017, 10, 25, 13, 37, tzinfo=datetime.timezone(datetime.timedelta(hours=2))),
            ),
        ),
        (
            ("2017-09-01", "2017-10-25"),
            datetime.datetime(2017, 9, 10),
            ("2017-09-01", "2017-10-25"),
        ),
        (
            (None, "2017-10-25"),
            datetime.datetime(2017, 9, 1),
            (None, "2017-10-25"),
        ),
    ],
)
def test_with_extended_temporal_extent_start(initial_extent, start, expected_extent):
    metadata = GeopysparkCubeMetadata(
        metadata={"cube:dimensions": {"t": {"type": "temporal", "extent": list(initial_extent)}}},
        temporal_extent=initial_extent,
    )
    updated = metadata.with_extended_temporal_extent_start(start)
    assert updated.temporal_extent == expected_extent
    assert updated.temporal_dimension.extent == expected_extent
