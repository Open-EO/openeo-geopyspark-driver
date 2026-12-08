import datetime
from typing import List, Tuple
from unittest import skip

import numpy as np
import pytest
from geopyspark import SpaceTimeKey, Tile
from numpy.testing import assert_array_almost_equal
from openeo_driver.errors import FeatureUnsupportedException, ProcessParameterInvalidException
from openeo_driver.utils import EvalEnv

from .data import get_test_data_file


def test_apply_neighborhood_no_overlap(imagecollection_with_two_bands_and_three_dates):
    the_date = datetime.datetime(2017, 9, 25, 11, 37)
    graph = {
        "abs": {
            "arguments": {
                "p": {
                    "from_parameter": "data"
                },
                "base": 2
            },
            "process_id": "power",
            "result": True
        }
    }
    input = imagecollection_with_two_bands_and_three_dates.pyramid.levels[0].to_spatial_layer(the_date).stitch().cells
    result = imagecollection_with_two_bands_and_three_dates.apply_neighborhood(
        process=graph,
        size=[{'dimension': 'x', 'unit': 'px', 'value': 32}, {'dimension': 'y', 'unit': 'px', 'value': 32},
              {'dimension': 't', 'value': "P1D"}],
        overlap=[],
        context={},
        env=EvalEnv(),
    )
    result_array = result.pyramid.levels[0].to_spatial_layer(the_date).stitch().cells
    print(result_array)
    expected_result = np.power(2, input)
    print(expected_result)
    assert_array_almost_equal(expected_result, result_array)


@pytest.mark.parametrize("udf", [("udf_noop"), ("udf_noop_jep")])
def test_apply_neighborhood_overlap_udf(imagecollection_with_two_bands_and_three_dates, udf, request):
    udf = request.getfixturevalue(udf)
    the_date = datetime.datetime(2017, 9, 25, 11, 37)
    input = imagecollection_with_two_bands_and_three_dates.pyramid.levels[0].to_spatial_layer(the_date).stitch().cells
    result = imagecollection_with_two_bands_and_three_dates.apply_neighborhood(
        process=udf,
        size=[{'dimension': 'x', 'unit': 'px', 'value': 32}, {'dimension': 'y', 'unit': 'px', 'value': 32}],
        overlap=[{'dimension': 'x', 'unit': 'px', 'value': 8}, {'dimension': 'y', 'unit': 'px', 'value': 8}],
        context={},
        env=EvalEnv()
    )
    result_xarray = result._to_xarray()
    first_band = result_xarray.sel(bands='red', t=the_date)
    # assert_array_almost_equal(input[0],first_band[ :input.shape[1], :input.shape[2]])
    print(first_band)
    result_array = result.pyramid.levels[0].to_spatial_layer(the_date).stitch().cells

    subresult = result_array[:input.shape[0], :input.shape[1], :input.shape[2]]
    assert_array_almost_equal(input, subresult)


def test_apply_metadata(imagecollection_with_two_bands_and_three_dates, identity_udf_rename_bands):

    the_date = datetime.datetime(2017, 9, 25, 11, 37)

    result = imagecollection_with_two_bands_and_three_dates.apply_neighborhood(
        process=identity_udf_rename_bands,
        size=[{'dimension': 'x', 'unit': 'px', 'value': 32}, {'dimension': 'y', 'unit': 'px', 'value': 32}],
        overlap=[{'dimension': 'x', 'unit': 'px', 'value': 8}, {'dimension': 'y', 'unit': 'px', 'value': 8}],
        context={},
        env=EvalEnv()
    )
    assert result.metadata.band_names == ["computed_band_1", "computed_band_2"]
    result_xarray = result._to_xarray()
    assert list(result_xarray.bands.values) == ["computed_band_1", "computed_band_2"]



def test_apply_neighborhood_on_timeseries(imagecollection_with_two_bands_and_three_dates):
    the_date = datetime.datetime(2017, 9, 25, 11, 37)
    graph = {
        "power": {
            "arguments": {
                "p": {
                    "from_parameter": "data"
                },
                "base": 2
            },
            "process_id": "power",
            "result": True
        }
    }

    result = imagecollection_with_two_bands_and_three_dates.apply_neighborhood(
        process=graph,
        size=[{'dimension': 'x', 'unit': 'px', 'value': 1}, {'dimension': 'y', 'unit': 'px', 'value': 1},
              {'dimension': 't', 'value': "month"}],
        overlap=[],
        context={},
        env=EvalEnv(),
    )
    result_array = result.pyramid.levels[0].to_spatial_layer(the_date).stitch().cells
    print(result_array)
    input = imagecollection_with_two_bands_and_three_dates.pyramid.levels[0].to_spatial_layer(the_date).stitch().cells
    expected_result = np.power(2, input)
    print(expected_result)
    assert_array_almost_equal(expected_result, result_array)


def overlap_jep_multiresolution_test(image_collection, size, overlap, udf_code, is_time_series=False):
    image_collection.metadata.spatial_extent = None
    image_collection.metadata.temporal_extent = None

    udf_multiresolution = {
        "udf_process": {
            "process_id": "run_udf",
            "arguments": {
                "data": {
                    "from_parameter": "data"
                },
                "udf": udf_code,
                "runtime": "Python-Jep",
            },
            "result": True
        },
    }

    size_dict = [
        {'dimension': 'x', 'unit': 'px', 'value': size},
        {'dimension': 'y', 'unit': 'px', 'value': size}
    ]
    if is_time_series:
        size_dict.append({'dimension': 't', 'value': "P1D"})

    result = image_collection.apply_neighborhood(
        process=udf_multiresolution,
        size=size_dict,
        overlap=[{'dimension': 'x', 'unit': 'px', 'value': overlap},
                 {'dimension': 'y', 'unit': 'px', 'value': overlap}],
        context={},
        env=EvalEnv()
    )

    input_array: List[Tuple[SpaceTimeKey, Tile]] = image_collection.get_max_level().to_numpy_rdd().sortByKey().collect()
    result_array: List[Tuple[SpaceTimeKey, Tile]] = result.get_max_level().to_numpy_rdd().sortByKey().collect()
    input_head_cells = input_array[0][1].cells
    result_head_cells = result_array[0][1].cells

    # Compare if resulting array has 2x the size of the input array
    expected_shape = (2, size * 2, size * 2)
    assert expected_shape == result_head_cells.shape

    # Compare if each pixel is duplicated into 4 pixels
    assert_array_almost_equal(input_head_cells[0, :size, :size], result_head_cells[0, ::2, ::2])
    # Assert that the number of Tiles remains consistent with the resolution change: 4x(256x256)*4 == 256x(64x64)
    input_nr_pixels = len(input_array) * input_head_cells.shape[0] * input_head_cells.shape[1] * input_head_cells.shape[2]
    output_nr_pixels = len(result_array) * result_head_cells.shape[0] * result_head_cells.shape[1] * result_head_cells.shape[2]
    assert input_nr_pixels * 4 == output_nr_pixels
    # Check if the date changed
    assert input_array[0][0].instant == result_array[0][0].instant


def test_apply_neighborhood_overlap_jep_multiresolution(imagecollection_with_two_bands_and_one_date_multiple_values):
    file_name = get_test_data_file("udf_multiresolution.py")
    with open(file_name, "r") as f:
        udf_code = f.read()

    overlap_jep_multiresolution_test(imagecollection_with_two_bands_and_one_date_multiple_values, 32, 8, udf_code)


def test_apply_neighborhood_overlap_jep_multiresolution_timeseries(imagecollection_with_two_bands_and_one_date_multiple_values):
    file_name = get_test_data_file("udf_multiresolution.py")
    with open(file_name, "r") as f:
        udf_code = f.read()

    overlap_jep_multiresolution_test(imagecollection_with_two_bands_and_one_date_multiple_values, 32, 8, udf_code, is_time_series=True)


def _udf_callback(udf_code: str, runtime: str = "Python") -> dict:
    return {
        "udf_process": {
            "process_id": "run_udf",
            "arguments": {"data": {"from_parameter": "data"}, "udf": udf_code, "runtime": runtime},
            "result": True,
        }
    }


# UDF that replaces every value with the number of time steps in its chunk (0 without temporal dimension).
UDF_COUNT_TIME_STEPS = """
import xarray
from openeo.udf import XarrayDataCube

def apply_datacube(cube: XarrayDataCube, context: dict) -> XarrayDataCube:
    array = cube.get_array()
    return XarrayDataCube(xarray.ones_like(array) * array.sizes.get("t", 0))
"""

# Same, but also drops the temporal dimension.
UDF_COUNT_TIME_STEPS_REDUCE = """
import xarray
from openeo.udf import XarrayDataCube

def apply_datacube(cube: XarrayDataCube, context: dict) -> XarrayDataCube:
    array = cube.get_array()
    return XarrayDataCube(xarray.ones_like(array.isel(t=0, drop=True)) * array.sizes["t"])
"""


def _values_by_instant(cube) -> dict:
    keys = set()
    values = {}
    for key, tile in cube.pyramid.levels[0].to_numpy_rdd().collect():
        assert key not in keys, f"duplicate key {key}"
        keys.add(key)
        cells = tile.cells
        values.setdefault(key.instant, set()).update(np.unique(cells[~np.isnan(cells)]).tolist())
    return values


def _temporal_size(value) -> List[dict]:
    return [
        {"dimension": "x", "unit": "px", "value": 32},
        {"dimension": "y", "unit": "px", "value": 32},
        {"dimension": "t", "value": value},
    ]


@pytest.mark.parametrize(
    ["temporal_size", "expected_counts"],
    [
        # Input dates: 2017-09-25T11:37, 2017-09-30T00:37, 2017-10-25T11:37
        ("P1M", (2, 2, 1)),
        ("P10D", (2, 2, 1)),
        ("P1W", (2, 2, 1)),
        ("PT12H", (1, 1, 1)),
        ("P1Y", (3, 3, 3)),
        (None, (3, 3, 3)),
    ],
)
def test_apply_neighborhood_udf_temporal_windows(
    imagecollection_with_two_bands_and_three_dates, temporal_size, expected_counts
):
    result = imagecollection_with_two_bands_and_three_dates.apply_neighborhood(
        process=_udf_callback(UDF_COUNT_TIME_STEPS),
        size=_temporal_size(temporal_size),
        overlap=[],
        context={},
        env=EvalEnv(),
    )
    assert _values_by_instant(result) == {
        datetime.datetime(2017, 9, 25, 11, 37): {expected_counts[0]},
        datetime.datetime(2017, 9, 30, 0, 37): {expected_counts[1]},
        datetime.datetime(2017, 10, 25, 11, 37): {expected_counts[2]},
    }


@pytest.mark.parametrize(
    ["temporal_size", "expected"],
    [
        ("P1M", {datetime.datetime(2017, 9, 1): {2}, datetime.datetime(2017, 10, 1): {1}}),
        ("P10D", {datetime.datetime(2017, 9, 25): {2}, datetime.datetime(2017, 10, 25): {1}}),
        ("P1Y", {datetime.datetime(2017, 1, 1): {3}}),
    ],
)
def test_apply_neighborhood_udf_temporal_windows_reduce_time(
    imagecollection_with_two_bands_and_three_dates, temporal_size, expected
):
    result = imagecollection_with_two_bands_and_three_dates.apply_neighborhood(
        process=_udf_callback(UDF_COUNT_TIME_STEPS_REDUCE),
        size=_temporal_size(temporal_size),
        overlap=[],
        context={},
        env=EvalEnv(),
    )
    assert _values_by_instant(result) == expected


def test_apply_neighborhood_udf_temporal_windows_null_overlap(imagecollection_with_two_bands_and_three_dates):
    result = imagecollection_with_two_bands_and_three_dates.apply_neighborhood(
        process=_udf_callback(UDF_COUNT_TIME_STEPS),
        size=_temporal_size("P1M"),
        overlap=[{"dimension": "t", "value": None}],
        context={},
        env=EvalEnv(),
    )
    assert _values_by_instant(result) == {
        datetime.datetime(2017, 9, 25, 11, 37): {2},
        datetime.datetime(2017, 9, 30, 0, 37): {2},
        datetime.datetime(2017, 10, 25, 11, 37): {1},
    }


@pytest.mark.parametrize("temporal_size", ["P0D", "-P1M", "P1m", "month", "P1.5M", 3])
def test_apply_neighborhood_udf_temporal_windows_invalid_size(
    imagecollection_with_two_bands_and_three_dates, temporal_size
):
    with pytest.raises(ProcessParameterInvalidException, match="expected an ISO 8601 duration"):
        imagecollection_with_two_bands_and_three_dates.apply_neighborhood(
            process=_udf_callback(UDF_COUNT_TIME_STEPS),
            size=_temporal_size(temporal_size),
            overlap=[],
            context={},
            env=EvalEnv(),
        )


def _temporal_overlap(value) -> List[dict]:
    return [
        {"dimension": "x", "unit": "px", "value": 0},
        {"dimension": "y", "unit": "px", "value": 0},
        {"dimension": "t", "value": value},
    ]


@pytest.mark.parametrize(
    ["temporal_size", "temporal_overlap", "expected_counts"],
    [
        # Input dates: 2017-09-25T11:37, 2017-09-30T00:37, 2017-10-25T11:37
        ("P1M", "P1M", (3, 3, 3)),
        ("P1M", "P5D", (2, 2, 2)),
        # Windows [2017-10-05, 2017-10-15) and [2017-10-15, 2017-10-25) only contain overlap data
        ("P10D", "P5D", (2, 2, 1)),
        ("P10D", "P30D", (3, 3, 3)),
        ("P1D", "P1D", (1, 1, 1)),
        ("P1D", "P5D", (2, 2, 1)),
        ("PT12H", "PT1H", (1, 1, 1)),
    ],
)
def test_apply_neighborhood_udf_temporal_overlap(
    imagecollection_with_two_bands_and_three_dates, temporal_size, temporal_overlap, expected_counts
):
    result = imagecollection_with_two_bands_and_three_dates.apply_neighborhood(
        process=_udf_callback(UDF_COUNT_TIME_STEPS),
        size=_temporal_size(temporal_size),
        overlap=_temporal_overlap(temporal_overlap),
        context={},
        env=EvalEnv(),
    )
    assert _values_by_instant(result) == {
        datetime.datetime(2017, 9, 25, 11, 37): {expected_counts[0]},
        datetime.datetime(2017, 9, 30, 0, 37): {expected_counts[1]},
        datetime.datetime(2017, 10, 25, 11, 37): {expected_counts[2]},
    }


@pytest.mark.parametrize(
    ["temporal_size", "temporal_overlap", "expected"],
    [
        ("P1M", "P5D", {datetime.datetime(2017, 9, 1): {2}, datetime.datetime(2017, 10, 1): {2}}),
        # No output for windows that only contain overlap data
        ("P10D", "P5D", {datetime.datetime(2017, 9, 25): {2}, datetime.datetime(2017, 10, 25): {1}}),
    ],
)
def test_apply_neighborhood_udf_temporal_overlap_reduce_time(
    imagecollection_with_two_bands_and_three_dates, temporal_size, temporal_overlap, expected
):
    result = imagecollection_with_two_bands_and_three_dates.apply_neighborhood(
        process=_udf_callback(UDF_COUNT_TIME_STEPS_REDUCE),
        size=_temporal_size(temporal_size),
        overlap=_temporal_overlap(temporal_overlap),
        context={},
        env=EvalEnv(),
    )
    assert _values_by_instant(result) == expected


@pytest.mark.parametrize("temporal_overlap", [None, "P0D", "PT0S"])
@pytest.mark.parametrize(
    ["temporal_size", "expected_counts"],
    [
        # "P1D" without overlap: per-date processing, without temporal dimension in the UDF
        ("P1D", (0, 0, 0)),
        ("P1M", (2, 2, 1)),
    ],
)
def test_apply_neighborhood_udf_temporal_overlap_zero(
    imagecollection_with_two_bands_and_three_dates, temporal_overlap, temporal_size, expected_counts
):
    result = imagecollection_with_two_bands_and_three_dates.apply_neighborhood(
        process=_udf_callback(UDF_COUNT_TIME_STEPS),
        size=_temporal_size(temporal_size),
        overlap=_temporal_overlap(temporal_overlap),
        context={},
        env=EvalEnv(),
    )
    assert _values_by_instant(result) == {
        datetime.datetime(2017, 9, 25, 11, 37): {expected_counts[0]},
        datetime.datetime(2017, 9, 30, 0, 37): {expected_counts[1]},
        datetime.datetime(2017, 10, 25, 11, 37): {expected_counts[2]},
    }


@pytest.mark.parametrize("temporal_overlap", ["-P1D", "P1m", "day", 1])
def test_apply_neighborhood_udf_temporal_overlap_invalid(
    imagecollection_with_two_bands_and_three_dates, temporal_overlap
):
    with pytest.raises(ProcessParameterInvalidException, match="overlap.*expected an ISO 8601 duration"):
        imagecollection_with_two_bands_and_three_dates.apply_neighborhood(
            process=_udf_callback(UDF_COUNT_TIME_STEPS),
            size=_temporal_size("P1M"),
            overlap=_temporal_overlap(temporal_overlap),
            context={},
            env=EvalEnv(),
        )


@pytest.mark.parametrize(
    ["temporal_size", "temporal_overlap"],
    [
        ("P1M", None),
        ("P1D", "P1D"),
    ],
)
def test_apply_neighborhood_udf_temporal_windows_jep_unsupported(
    imagecollection_with_two_bands_and_three_dates, temporal_size, temporal_overlap
):
    with pytest.raises(FeatureUnsupportedException, match="Python-Jep"):
        imagecollection_with_two_bands_and_three_dates.apply_neighborhood(
            process=_udf_callback(UDF_COUNT_TIME_STEPS, runtime="Python-Jep"),
            size=_temporal_size(temporal_size),
            overlap=_temporal_overlap(temporal_overlap),
            context={},
            env=EvalEnv(),
        )
