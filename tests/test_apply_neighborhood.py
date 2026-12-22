import copy
import datetime
from typing import List, Tuple
from unittest import skip

import numpy as np
import pytest
from geopyspark import SpaceTimeKey, Tile
from numpy.testing import assert_array_almost_equal
from openeo_driver.errors import ProcessParameterInvalidException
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
@pytest.mark.parametrize("runtime", ["Python", "Python-Jep"])
def test_apply_neighborhood_udf_temporal_windows(
    imagecollection_with_two_bands_and_three_dates, temporal_size, expected_counts, runtime
):
    result = imagecollection_with_two_bands_and_three_dates.apply_neighborhood(
        process=_udf_callback(UDF_COUNT_TIME_STEPS, runtime=runtime),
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
        # Full time dimension: an arbitrary date
        (None, {datetime.datetime(2020, 1, 1): {3}}),
    ],
)
@pytest.mark.parametrize("runtime", ["Python", "Python-Jep"])
def test_apply_neighborhood_udf_temporal_windows_reduce_time(
    imagecollection_with_two_bands_and_three_dates, temporal_size, expected, runtime
):
    result = imagecollection_with_two_bands_and_three_dates.apply_neighborhood(
        process=_udf_callback(UDF_COUNT_TIME_STEPS_REDUCE, runtime=runtime),
        size=_temporal_size(temporal_size),
        overlap=[],
        context={},
        env=EvalEnv(),
    )
    assert _values_by_instant(result) == expected


@pytest.mark.parametrize("runtime", ["Python", "Python-Jep"])
def test_apply_neighborhood_udf_temporal_windows_reduce_time_extends_extent(
    imagecollection_with_two_bands_and_three_dates, runtime
):
    cube = imagecollection_with_two_bands_and_three_dates
    assert cube.metadata.temporal_dimension.extent[0] > datetime.datetime(2017, 9, 1, tzinfo=datetime.timezone.utc)
    result = cube.apply_neighborhood(
        process=_udf_callback(UDF_COUNT_TIME_STEPS_REDUCE, runtime=runtime),
        size=_temporal_size("P1M"),
        overlap=[],
        context={},
        env=EvalEnv(),
    )
    # Labelled with the window start, which is before the first input time step
    assert min(_values_by_instant(result)) == datetime.datetime(2017, 9, 1)
    assert result.metadata.temporal_dimension.extent[0] == datetime.datetime(2017, 9, 1, tzinfo=datetime.timezone.utc)
    assert result.pyramid.levels[0].layer_metadata.bounds.minKey.instant == datetime.datetime(2017, 9, 1)
    utc = datetime.timezone.utc
    result.metadata.filter_temporal(datetime.datetime(2017, 9, 1, tzinfo=utc), datetime.datetime(2017, 9, 2, tzinfo=utc))
    filtered_layer = result.pyramid.levels[0].filter_by_times(
        [datetime.datetime(2017, 9, 1, tzinfo=utc), datetime.datetime(2017, 9, 2, tzinfo=utc)]
    )
    assert {key.instant for key, _ in filtered_layer.to_numpy_rdd().collect()} == {datetime.datetime(2017, 9, 1)}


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
@pytest.mark.parametrize("runtime", ["Python", "Python-Jep"])
def test_apply_neighborhood_udf_temporal_overlap(
    imagecollection_with_two_bands_and_three_dates, temporal_size, temporal_overlap, expected_counts, runtime
):
    result = imagecollection_with_two_bands_and_three_dates.apply_neighborhood(
        process=_udf_callback(UDF_COUNT_TIME_STEPS, runtime=runtime),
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
@pytest.mark.parametrize("runtime", ["Python", "Python-Jep"])
def test_apply_neighborhood_udf_temporal_overlap_reduce_time(
    imagecollection_with_two_bands_and_three_dates, temporal_size, temporal_overlap, expected, runtime
):
    result = imagecollection_with_two_bands_and_three_dates.apply_neighborhood(
        process=_udf_callback(UDF_COUNT_TIME_STEPS_REDUCE, runtime=runtime),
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
        # "P1D" without overlap: legacy 3D per-observation behavior (deprecated, see #2066)
        ("P1D", (0, 0, 0)),
        # "PT24H": per-UTC-day 4D window (always passes a "t" dimension)
        ("PT24H", (1, 1, 1)),
        ("P1M", (2, 2, 1)),
    ],
)
@pytest.mark.parametrize("runtime", ["Python", "Python-Jep"])
def test_apply_neighborhood_udf_temporal_overlap_zero(
    imagecollection_with_two_bands_and_three_dates, temporal_overlap, temporal_size, expected_counts, runtime
):
    result = imagecollection_with_two_bands_and_three_dates.apply_neighborhood(
        process=_udf_callback(UDF_COUNT_TIME_STEPS, runtime=runtime),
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


@pytest.mark.parametrize("runtime", ["Python", "Python-Jep"])
def test_apply_neighborhood_udf_temporal_windows_after_reducing_time(
    imagecollection_with_two_bands_and_three_dates, runtime
):
    # Reducing the full time dimension labels the result with 2020-01-01, outside the time range of the layer metadata
    reduced = imagecollection_with_two_bands_and_three_dates.apply_neighborhood(
        process=_udf_callback(UDF_COUNT_TIME_STEPS_REDUCE, runtime=runtime),
        size=_temporal_size(None),
        overlap=[],
        context={},
        env=EvalEnv(),
    )
    assert _values_by_instant(reduced) == {datetime.datetime(2020, 1, 1): {3}}
    result = reduced.apply_neighborhood(
        process=_udf_callback(UDF_COUNT_TIME_STEPS, runtime=runtime),
        size=_temporal_size("P1M"),
        overlap=[],
        context={},
        env=EvalEnv(),
    )
    assert _values_by_instant(result) == {datetime.datetime(2020, 1, 1): {1}}


# UDF that shifts the labels by 60 days, beyond the time range of the layer metadata.
UDF_SHIFT_DATES = """
import pandas
from openeo.udf import XarrayDataCube

def apply_datacube(cube: XarrayDataCube, context: dict) -> XarrayDataCube:
    array = cube.get_array()
    return XarrayDataCube(array.assign_coords(t=pandas.DatetimeIndex(array.t.values) + pandas.Timedelta(days=60)))
"""


@pytest.mark.parametrize(
    ["temporal_overlap", "expected_counts"],
    [
        # Shifted dates: 2017-11-24T11:37, 2017-11-29T00:37, 2017-12-24T11:37
        (None, (2, 2, 1)),
        # Window 2017-12 with overlap: [2017-11-26, 2018-01-06)
        ("P5D", (2, 2, 2)),
    ],
)
@pytest.mark.parametrize("runtime", ["Python", "Python-Jep"])
def test_apply_neighborhood_udf_temporal_windows_after_shifting_dates(
    imagecollection_with_two_bands_and_three_dates, temporal_overlap, expected_counts, runtime
):
    shifted = imagecollection_with_two_bands_and_three_dates.apply_neighborhood(
        process=_udf_callback(UDF_SHIFT_DATES, runtime=runtime),
        size=_temporal_size(None),
        overlap=[],
        context={},
        env=EvalEnv(),
    )
    result = shifted.apply_neighborhood(
        process=_udf_callback(UDF_COUNT_TIME_STEPS, runtime=runtime),
        size=_temporal_size("P1M"),
        overlap=_temporal_overlap(temporal_overlap),
        context={},
        env=EvalEnv(),
    )
    assert _values_by_instant(result) == {
        datetime.datetime(2017, 11, 24, 11, 37): {expected_counts[0]},
        datetime.datetime(2017, 11, 29, 0, 37): {expected_counts[1]},
        datetime.datetime(2017, 12, 24, 11, 37): {expected_counts[2]},
    }


def _cube_with_instants(instants: List[datetime.datetime]):
    """Cube with 2 bands of ones on 2x2 spatial keys, for each of the given (UTC) instants."""
    import geopyspark as gps
    from geopyspark.geotrellis import _convert_to_unix_time
    from pyspark import SparkContext

    from openeogeotrellis.geopysparkdatacube import GeopysparkCubeMetadata, GeopysparkDataCube

    from .datacube_fixtures import TILE_SIZE, extent, layout, openeo_metadata

    instants = [i.replace(tzinfo=datetime.timezone.utc) for i in instants]
    tile = Tile.from_numpy_array(np.ones((2, TILE_SIZE, TILE_SIZE), dtype="int"), -1)
    rdd = SparkContext.getOrCreate().parallelize(
        [(SpaceTimeKey(col, row, instant), tile) for instant in instants for col in (0, 1) for row in (0, 1)]
    )
    metadata = {
        "cellType": "int32ud-1",
        "extent": extent,
        "crs": "+proj=longlat +datum=WGS84 +no_defs ",
        "bounds": {
            "minKey": {"col": 0, "row": 0, "instant": _convert_to_unix_time(min(instants))},
            "maxKey": {"col": 1, "row": 1, "instant": _convert_to_unix_time(max(instants))},
        },
        "layoutDefinition": {"extent": extent, "tileLayout": layout},
    }
    layer = gps.TiledRasterLayer.from_numpy_rdd(gps.LayerType.SPACETIME, rdd, metadata).convert_data_type(
        "int32", no_data_value=-1
    )
    cube_metadata = copy.deepcopy(openeo_metadata)
    cube_metadata["cube:dimensions"]["t"]["extent"] = [min(instants), max(instants)]
    return GeopysparkDataCube(pyramid=gps.Pyramid({0: layer}), metadata=GeopysparkCubeMetadata(cube_metadata))


# UDF that replaces every value with 100 * the number of time steps in its chunk,
# or with the hour of the "t" attribute without temporal dimension.
UDF_TIME_STEPS_OR_HOUR = """
import pandas
import xarray
from openeo.udf import XarrayDataCube

def apply_datacube(cube: XarrayDataCube, context: dict) -> XarrayDataCube:
    array = cube.get_array()
    if "t" in array.dims:
        value = 100 * array.sizes["t"]
    else:
        value = pandas.Timestamp(array.attrs["t"]).hour
    return XarrayDataCube(xarray.ones_like(array) * value)
"""


@pytest.mark.parametrize("runtime", ["Python", "Python-Jep"])
def test_apply_neighborhood_udf_p1d_legacy_3d_with_deprecation_warning(runtime, caplog):
    cube = _cube_with_instants(
        [
            datetime.datetime(2017, 9, 25, 23, 0),
            datetime.datetime(2017, 9, 26, 1, 0),
            datetime.datetime(2017, 9, 27, 11, 0),
        ]
    )
    with caplog.at_level("WARNING"):
        result = cube.apply_neighborhood(
            process=_udf_callback(UDF_COUNT_TIME_STEPS, runtime=runtime),
            size=_temporal_size("P1D"),
            overlap=[],
            context={},
            env=EvalEnv(),
        )
    # Legacy "P1D" without overlap processes daily observations individually as 3D (no "t" dimension)
    assert _values_by_instant(result) == {
        datetime.datetime(2017, 9, 25, 23, 0): {0},
        datetime.datetime(2017, 9, 26, 1, 0): {0},
        datetime.datetime(2017, 9, 27, 11, 0): {0},
    }
    warning_records = [
        r
        for r in caplog.records
        if r.levelname == "WARNING" and "temporal size 'P1D'" in r.message and "PT24H" in r.message
    ]
    assert len(warning_records) == 1
    assert warning_records[0].audience == "user"


@pytest.mark.parametrize("runtime", ["Python", "Python-Jep"])
def test_apply_neighborhood_udf_p1d_sub_daily_raises_error(runtime, caplog):
    cube = _cube_with_instants(
        [
            datetime.datetime(2017, 9, 25, 6, 0),
            datetime.datetime(2017, 9, 25, 18, 0),
            datetime.datetime(2017, 9, 26, 11, 0),
        ]
    )
    with caplog.at_level("WARNING"):
        with pytest.raises(ProcessParameterInvalidException, match="temporal size 'P1D'.*2017-09-25.*PT24H"):
            cube.apply_neighborhood(
                process=_udf_callback(UDF_COUNT_TIME_STEPS, runtime=runtime),
                size=_temporal_size("P1D"),
                overlap=[],
                context={},
                env=EvalEnv(),
            )
    error_records = [
        r
        for r in caplog.records
        if r.levelname == "ERROR"
        and "temporal size 'P1D'" in r.message
        and "2017-09-25" in r.message
        and "PT24H" in r.message
    ]
    assert len(error_records) == 1
    assert error_records[0].audience == "user"
    assert not [r for r in caplog.records if r.levelname == "WARNING" and "deprecated" in r.message]


def test_apply_neighborhood_udf_p1d_with_overlap_sub_daily():
    cube = _cube_with_instants(
        [
            datetime.datetime(2017, 9, 25, 6, 0),
            datetime.datetime(2017, 9, 25, 18, 0),
            datetime.datetime(2017, 9, 26, 11, 0),
        ]
    )
    # With non-zero temporal overlap, "P1D" uses the 4D temporal-window path rather than the legacy 3D path.
    result = cube.apply_neighborhood(
        process=_udf_callback(UDF_COUNT_TIME_STEPS, runtime="Python"),
        size=_temporal_size("P1D"),
        overlap=_temporal_overlap("P1D"),
        context={},
        env=EvalEnv(),
    )
    assert _values_by_instant(result) == {
        datetime.datetime(2017, 9, 25, 6, 0): {3},
        datetime.datetime(2017, 9, 25, 18, 0): {3},
        datetime.datetime(2017, 9, 26, 11, 0): {3},
    }


def test_apply_neighborhood_udf_p1d_sparse_partitioner_fast_path(monkeypatch):
    from unittest import mock

    from openeogeotrellis.utils import get_jvm

    jvm = get_jvm()
    cube = _cube_with_instants(
        [
            datetime.datetime(2017, 9, 25, 6, 0),
            datetime.datetime(2017, 9, 25, 18, 0),
        ]
    )
    # Attach a SparseSpaceTimePartitioner with theKeys on the cube's RDD.
    layer = cube.pyramid.levels[0]
    srdd = layer.srdd
    keys_java = [
        jvm.geotrellis.layer.SpaceTimeKey(
            0, 0, int(datetime.datetime(2017, 9, 25, 6, 0, tzinfo=datetime.timezone.utc).timestamp() * 1000)
        ),
        jvm.geotrellis.layer.SpaceTimeKey(
            0, 0, int(datetime.datetime(2017, 9, 25, 18, 0, tzinfo=datetime.timezone.utc).timestamp() * 1000)
        ),
    ]
    fake_index = mock.MagicMock()
    fake_index.getClass.return_value.getSimpleName.return_value = "SparseSpaceTimePartitioner"
    fake_index.theKeys.return_value.isDefined.return_value = True
    fake_index.theKeys.return_value.get.return_value = keys_java
    fake_partitioner = mock.MagicMock()
    fake_partitioner.getClass.return_value.getSimpleName.return_value = "SpacePartitioner"
    fake_partitioner.index.return_value = fake_index
    fake_partitioner_opt = mock.MagicMock()
    fake_partitioner_opt.isDefined.return_value = True
    fake_partitioner_opt.get.return_value = fake_partitioner

    fake_rdd = mock.MagicMock()
    fake_rdd.partitioner.return_value = fake_partitioner_opt
    monkeypatch.setattr(srdd, "rdd", lambda: fake_rdd)
    monkeypatch.setattr(layer, "collect_keys", mock.MagicMock(side_effect=AssertionError("should not collect_keys")))

    assert cube._find_day_with_multiple_samples() == (
        datetime.date(2017, 9, 25),
        (datetime.datetime(2017, 9, 25, 6, 0), datetime.datetime(2017, 9, 25, 18, 0)),
    )


def test_apply_neighborhood_udf_p1d_daily_attrs_t(imagecollection_with_two_bands_and_three_dates):
    result = imagecollection_with_two_bands_and_three_dates.apply_neighborhood(
        process=_udf_callback(UDF_TIME_STEPS_OR_HOUR, runtime="Python"),
        size=_temporal_size("P1D"),
        overlap=[],
        context={},
        env=EvalEnv(),
    )
    assert _values_by_instant(result) == {
        datetime.datetime(2017, 9, 25, 11, 37): {11},
        datetime.datetime(2017, 9, 30, 0, 37): {0},
        datetime.datetime(2017, 10, 25, 11, 37): {11},
    }


@pytest.mark.parametrize("runtime", ["Python", "Python-Jep"])
def test_apply_neighborhood_udf_pt24h_sub_daily(runtime):
    cube = _cube_with_instants(
        [
            datetime.datetime(2017, 9, 25, 6, 0),
            datetime.datetime(2017, 9, 25, 18, 0),
            datetime.datetime(2017, 9, 26, 11, 0),
            datetime.datetime(2017, 9, 28, 0, 0),
            datetime.datetime(2017, 9, 28, 23, 59),
        ]
    )
    result = cube.apply_neighborhood(
        process=_udf_callback(UDF_TIME_STEPS_OR_HOUR, runtime=runtime),
        size=_temporal_size("PT24H"),
        overlap=[],
        context={},
        env=EvalEnv(),
    )
    # "PT24H" groups per UTC day and always passes a 4D cube with a "t" dimension, even for single-observation days
    assert _values_by_instant(result) == {
        datetime.datetime(2017, 9, 25, 6, 0): {200},
        datetime.datetime(2017, 9, 25, 18, 0): {200},
        datetime.datetime(2017, 9, 26, 11, 0): {100},
        datetime.datetime(2017, 9, 28, 0, 0): {200},
        datetime.datetime(2017, 9, 28, 23, 59): {200},
    }


@pytest.mark.parametrize("runtime", ["Python", "Python-Jep"])
def test_apply_neighborhood_udf_pt24h_sub_daily_reduce_time(runtime):
    cube = _cube_with_instants(
        [
            datetime.datetime(2017, 9, 25, 6, 0),
            datetime.datetime(2017, 9, 25, 18, 0),
            datetime.datetime(2017, 9, 26, 11, 0),
            datetime.datetime(2017, 9, 28, 0, 0),
            datetime.datetime(2017, 9, 28, 12, 0),
            datetime.datetime(2017, 9, 28, 23, 59),
        ]
    )
    result = cube.apply_neighborhood(
        process=_udf_callback(UDF_COUNT_TIME_STEPS_REDUCE, runtime=runtime),
        size=_temporal_size("PT24H"),
        overlap=[],
        context={},
        env=EvalEnv(),
    )
    assert _values_by_instant(result) == {
        datetime.datetime(2017, 9, 25): {2},
        datetime.datetime(2017, 9, 26): {1},
        datetime.datetime(2017, 9, 28): {3},
    }


# UDF that returns its input, with the dimensions in reversed order if "transpose" is set in the context.
UDF_TRANSPOSE = """
from openeo.udf import XarrayDataCube

def apply_datacube(cube: XarrayDataCube, context: dict) -> XarrayDataCube:
    array = cube.get_array()
    if context.get("transpose"):
        array = array.transpose(*reversed(array.dims))
    return XarrayDataCube(array.copy())
"""


@pytest.mark.parametrize("temporal_size", ["PT24H", "P1M", None])
@pytest.mark.parametrize("runtime", ["Python", "Python-Jep"])
def test_apply_neighborhood_udf_transposed_result(imagecollection_with_two_bands_and_three_dates, temporal_size, runtime):
    cube = imagecollection_with_two_bands_and_three_dates.apply_to_levels(lambda layer: layer.convert_data_type("float32"))

    def run(transpose: bool) -> dict:
        process = _udf_callback(UDF_TRANSPOSE, runtime=runtime)
        process["udf_process"]["arguments"]["context"] = {"transpose": transpose}
        result = cube.apply_neighborhood(
            process=process, size=_temporal_size(temporal_size), overlap=[], context={}, env=EvalEnv()
        )
        return {key: tile.cells for key, tile in result.pyramid.levels[0].to_numpy_rdd().collect()}

    expected = run(transpose=False)
    actual = run(transpose=True)
    assert len(expected) == 3
    assert any(len(np.unique(cells[~np.isnan(cells)])) > 1 for cells in expected.values())
    assert actual.keys() == expected.keys()
    for key in expected:
        np.testing.assert_array_equal(actual[key], expected[key])


# UDF that asserts input time coordinates are strictly ascending and returns their count.
UDF_ASSERT_SORTED_TIME = """
import numpy as np
import xarray
from openeo.udf import XarrayDataCube

def apply_datacube(cube: XarrayDataCube, context: dict) -> XarrayDataCube:
    array = cube.get_array()
    times = array.coords["t"].values
    assert np.all(times[1:] > times[:-1]), f"unsorted times: {times}"
    return XarrayDataCube(xarray.ones_like(array) * array.sizes["t"])
"""


@pytest.mark.parametrize("runtime", ["Python", "Python-Jep"])
def test_apply_neighborhood_udf_temporal_windows_sorted_time_slices(runtime):
    cube = _cube_with_instants(
        [
            datetime.datetime(2017, 9, 30, 12, 0),
            datetime.datetime(2017, 9, 25, 6, 0),
            datetime.datetime(2017, 10, 5, 0, 0),
            datetime.datetime(2017, 9, 27, 18, 0),
        ]
    )
    result = cube.apply_neighborhood(
        process=_udf_callback(UDF_ASSERT_SORTED_TIME, runtime=runtime),
        size=_temporal_size("P1M"),
        overlap=_temporal_overlap("P10D"),
        context={},
        env=EvalEnv(),
    )
    assert _values_by_instant(result) == {
        datetime.datetime(2017, 9, 25, 6, 0): {4},
        datetime.datetime(2017, 9, 27, 18, 0): {4},
        datetime.datetime(2017, 9, 30, 12, 0): {4},
        datetime.datetime(2017, 10, 5, 0, 0): {4},
    }


@pytest.mark.parametrize("runtime", ["Python", "Python-Jep"])
def test_apply_neighborhood_udf_temporal_windows_preserves_metadata(
    imagecollection_with_two_bands_and_three_dates, runtime
):
    cube = imagecollection_with_two_bands_and_three_dates
    result = cube.apply_neighborhood(
        process=_udf_callback(UDF_COUNT_TIME_STEPS, runtime=runtime),
        size=_temporal_size("P1M"),
        overlap=_temporal_overlap("P5D"),
        context={},
        env=EvalEnv(),
    )
    assert result.metadata.band_names == cube.metadata.band_names
    assert result.metadata.temporal_dimension.name == cube.metadata.temporal_dimension.name
    assert result.pyramid.levels[0].layer_metadata.cell_type == "float32"


def test_apply_neighborhood_udf_temporal_windows_guardrails(imagecollection_with_two_bands_and_three_dates):
    with pytest.raises(ProcessParameterInvalidException, match="more than .* windows"):
        imagecollection_with_two_bands_and_three_dates.apply_neighborhood(
            process=_udf_callback(UDF_COUNT_TIME_STEPS),
            size=_temporal_size("PT1S"),
            overlap=[],
            context={},
            env=EvalEnv(),
        )

    with pytest.raises(ProcessParameterInvalidException, match="overlapping windows per instant"):
        imagecollection_with_two_bands_and_three_dates.apply_neighborhood(
            process=_udf_callback(UDF_COUNT_TIME_STEPS),
            size=_temporal_size("PT1H"),
            overlap=_temporal_overlap("P10Y"),
            context={},
            env=EvalEnv(),
        )

    with pytest.raises(ProcessParameterInvalidException, match="overlap.*expected an ISO 8601 duration"):
        imagecollection_with_two_bands_and_three_dates.apply_neighborhood(
            process=_udf_callback(UDF_COUNT_TIME_STEPS),
            size=_temporal_size(None),
            overlap=_temporal_overlap("-P1D"),
            context={},
            env=EvalEnv(),
        )
