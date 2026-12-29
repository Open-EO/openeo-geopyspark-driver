import datetime
import gc
import json
import logging
import tempfile
import uuid
from pathlib import Path
from typing import Sequence
from unittest.mock import MagicMock

import flask
import geopandas as gpd
import geopyspark.geotrellis
import numpy as np
import numpy.testing as npt
import pytest
import xarray
from geopandas.testing import assert_geodataframe_equal
from geopyspark import Bounds, LayerType, TiledRasterLayer
from openeo_driver.datacube import DriverDataCube, DriverVectorCube
from openeo_driver.errors import OpenEOApiException
from openeo_driver.utils import EvalEnv
from openeo_driver.util.logging import LOG_HANDLER_FILE_JSON, get_logging_config
from shapely.geometry.base import BaseGeometry

from openeogeotrellis.backend import GeoPySparkBackendImplementation
from openeogeotrellis.geopysparkdatacube import GeopysparkDataCube
from openeogeotrellis.ml.aggregatespatialvectorcube import (
    AggregateSpatialVectorCube,
    AggregateSpatialVectorCubeInMemory,
    AggregateSpatialVectorCubeParquet,
)
from openeo_driver.util.logging import AudienceLoggingFilter
from openeogeotrellis.utils import to_projected_polygons
from openeogeotrellis.vectorcube import (
    AggregateSpatialResultCSV,
    AggregateSpatialResultInMemory,
    AggregateSpatialResultParquet,
)
from tests.data import get_test_data_file


@pytest.mark.parametrize(
    "file", [
        (
            str(get_test_data_file("geometries/example_aoi.pq"))
        ),
        (
            str(get_test_data_file("geometries/geoms.pq"))
        )
    ]
)
def test_from_parquet(file):

    cube = DriverVectorCube.from_fiona([file],driver="parquet",options={})
    #cube = DriverVectorCube.from_fiona(
    #    [testfile], driver="parquet",
    #    options={})
    assert cube.get_crs().to_epsg() == 4326
    mockjvm = MagicMock()
    to_projected_polygons(jvm=mockjvm, geometry=cube, crs="epsg:4326")
    fromWktMethod = mockjvm.org.openeo.geotrellis.ProjectedPolygons.fromWkt
    fromWktMethod.assert_called_once()
    assert fromWktMethod.call_args[0][1] == "EPSG:4326"


def test_filter_bands():
    with open(get_test_data_file("geometries/FeatureCollection02.json")) as f:
        geojson = json.load(f)
    input_vector_cube = DriverVectorCube.from_geojson(geojson, columns_for_cube = DriverVectorCube.COLUMN_SELECTION_ALL)
    assert(input_vector_cube.get_cube().shape == (2,2))
    output_cube = input_vector_cube.filter_bands(["id"])
    cube = output_cube.get_cube()
    assert(cube.dims == ('geometry', 'properties'))
    labels = cube.properties.values
    assert(len(labels) == 1)
    assert(labels[0] == "id")
    assert(cube.shape == (2,1))


def test_vector_to_raster(imagecollection_with_two_bands_and_one_date):
    with open(get_test_data_file("geometries/FeatureCollection02.json")) as f:
        geojson = json.load(f)
    target = imagecollection_with_two_bands_and_one_date

    input_vector_cube = DriverVectorCube.from_geojson(geojson, columns_for_cube = DriverVectorCube.COLUMN_SELECTION_NUMERICAL)
    # input_vector_cube = input_vector_cube.filter_bands(bands=["pop"]) TODO: filter_bands does not change dtype.
    input_cube = input_vector_cube.get_cube()
    assert(input_cube.shape == (2,1))
    assert(input_cube.dims == ('geometry', 'properties'))
    assert(input_cube.properties.values.tolist() == ['pop'])
    output_cube: GeopysparkDataCube = GeoPySparkBackendImplementation(use_job_registry=False).vector_to_raster(
        input_vector_cube = input_vector_cube,
        target = target
    )

    metadata: geopyspark.geotrellis.Metadata = output_cube.pyramid.levels[0].layer_metadata
    target_metadata: geopyspark.geotrellis.Metadata = target.pyramid.levels[0].layer_metadata
    target_bounds: Bounds = target_metadata.bounds
    min_spatial_key = geopyspark.SpatialKey(col = target_bounds.minKey.col, row = target_bounds.minKey.row)
    max_spatial_key = geopyspark.SpatialKey(col = target_bounds.maxKey.col, row = target_bounds.maxKey.row)
    expected_bounds = geopyspark.geotrellis.Bounds(minKey = min_spatial_key, maxKey = max_spatial_key)

    assert output_cube is not None
    assert metadata.crs == target_metadata.crs
    assert metadata.cell_type == "float64"
    assert metadata.extent == target_metadata.extent
    assert metadata.layout_definition == target_metadata.layout_definition
    assert metadata.bounds == expected_bounds
    assert metadata.tile_layout == target_metadata.tile_layout

    # output_cube.save_result(filename='test_vector_to_raster.tif', format='GTiff')
    result_layer: TiledRasterLayer = output_cube.pyramid.levels[0]
    assert result_layer.layer_type == LayerType.SPATIAL
    results_numpy = result_layer.to_numpy_rdd().collect()
    assert len(results_numpy) == 1
    tile = results_numpy[0][1][0]
    npt.assert_array_equal(np.unique(tile), np.array([1234.0, 5678.0, float('nan')]))


def test_vector_to_raster_no_numeric_bands(imagecollection_with_two_bands_and_one_date):
    with open(get_test_data_file("geometries/FeatureCollection02.json")) as f:
        geojson = json.load(f)
    target = imagecollection_with_two_bands_and_one_date
    input_vector_cube = DriverVectorCube.from_geojson(geojson, columns_for_cube = ['id'])
    with pytest.raises(OpenEOApiException):
        GeoPySparkBackendImplementation(use_job_registry=False).vector_to_raster(
            input_vector_cube = input_vector_cube,
            target = target
        )


def test_aggregatespatialvectorcube_to_vectorcube(imagecollection_with_two_bands_spatial_only):
    with open(get_test_data_file("geometries/FeatureCollection02.json")) as f:
        geojson = json.load(f)
    input_vector_cube: DriverVectorCube = DriverVectorCube.from_geojson(geojson, columns_for_cube = DriverVectorCube.COLUMN_SELECTION_ALL)
    # input_shapely: GeometryCollection = GeometryCollection(to_shapely(input_vector_cube.get_geometries().values).tolist())
    aggregate_result: AggregateSpatialVectorCube = imagecollection_with_two_bands_spatial_only.aggregate_spatial(
        input_vector_cube,
        {
            "mean1": {
                "process_id": "mean",
                "arguments": {
                    "data": {
                        "from_parameter": "data"
                    }
                },
                "result": True
            }
        }
    )
    assert isinstance(aggregate_result, AggregateSpatialVectorCube)

    # Convert the result to vector cube.
    output_vector_cube: DriverVectorCube = aggregate_result.to_driver_vector_cube()
    input_data: gpd.GeoDataFrame = aggregate_result._get_geodataframe()
    num_geometries = input_data.shape[0]
    assert input_data.shape == (num_geometries, 3)
    assert input_data.columns.tolist() == ['geometry', 'red', 'nir']

    # Check geometries.
    input_regions: gpd.GeoSeries = input_data.geometry
    output_regions: Sequence[BaseGeometry] = output_vector_cube.get_geometries()
    assert len(input_regions) == input_data.shape[0]
    for i in range(len(input_regions)):
        assert input_regions[i] == output_regions[i]

    # Check data.
    cube: xarray.DataArray = output_vector_cube.get_cube()
    assert cube.dims == ('geometry', 'bands')
    assert cube.shape == (num_geometries, 2)
    assert cube['bands'].values.tolist() == ['red', 'nir']
    assert cube.isel(geometry=0).values.tolist() == input_data.values[0, 1:].tolist()


def test_aggregatespatialresultcsv_to_vectorcube(imagecollection_with_two_bands_and_one_date):
    with open(get_test_data_file("geometries/FeatureCollection02.json")) as f:
        geojson = json.load(f)
    input_vector_cube: DriverVectorCube = DriverVectorCube.from_geojson(geojson, columns_for_cube = DriverVectorCube.COLUMN_SELECTION_ALL)
    # input_shapely: GeometryCollection = GeometryCollection(to_shapely(input_vector_cube.get_geometries().values).tolist())
    aggregate_result: AggregateSpatialResultCSV = imagecollection_with_two_bands_and_one_date.aggregate_spatial(
        input_vector_cube,
        {
            "mean1": {
                "process_id": "mean",
                "arguments": {
                    "data": {
                        "from_parameter": "data"
                    }
                },
                "result": True
            }
        }
    )
    assert isinstance(aggregate_result, AggregateSpatialResultCSV)
    # Convert the result to vector cube.
    output_vector_cube: DriverVectorCube = aggregate_result.to_driver_vector_cube()
    input_data: dict[str, list[list[float]]] = aggregate_result.get_data()  # Shape (1,2,2) (t,geometry,bands)
    first_date = list(input_data.keys())[0]
    num_dates = len(input_data)
    num_geometries = len(input_data[first_date])
    num_bands = len(input_data[first_date][0])

    # Check geometries.
    input_regions = aggregate_result._regions.get_geometries()
    output_regions = output_vector_cube.get_geometries()
    assert len(input_regions) == num_geometries
    for i in range(num_geometries):
        assert input_regions[i] == output_regions[i]

    # Check data.
    cube: xarray.DataArray = output_vector_cube.get_cube()
    assert cube.dims == ('geometry', 't', 'bands')
    assert cube.shape == (num_geometries, num_dates, num_bands)  # (2, 1, 2)
    # Mean for band 1 and 2.
    assert cube.isel(geometry=0, t=0).values.tolist() == input_data[first_date][0]


def test_aggregatespatialresultcsv_vector_to_raster(imagecollection_with_two_bands_and_three_dates):
    with open(get_test_data_file("geometries/FeatureCollection02.json")) as f:
        geojson = json.load(f)
    target = imagecollection_with_two_bands_and_three_dates
    input_vector_cube: DriverVectorCube = DriverVectorCube.from_geojson(geojson, columns_for_cube = DriverVectorCube.COLUMN_SELECTION_ALL)
    aggregate_result: AggregateSpatialResultCSV = imagecollection_with_two_bands_and_three_dates.aggregate_spatial(
        input_vector_cube,
        {
            "mean1": {
                "process_id": "mean",
                "arguments": {
                    "data": {
                        "from_parameter": "data"
                    }
                },
                "result": True
            }
        }
    )
    assert isinstance(aggregate_result, AggregateSpatialResultCSV)
    output_cube: DriverDataCube = GeoPySparkBackendImplementation(use_job_registry=False).vector_to_raster(
        input_vector_cube = aggregate_result,
        target = target
    )
    assert len(output_cube.metadata.band_dimension.bands) == 2
    assert output_cube.metadata.temporal_dimension.extent == ('2017-09-25T11:37:00Z', '2017-10-25T11:37:00Z')

    output_cube_np = output_cube.pyramid.levels[0].to_numpy_rdd().collect()
    assert len(output_cube_np) == 3
    expected_values = {
        geopyspark.SpaceTimeKey(col = 0, row = 0, instant = datetime.datetime(2017, 10, 25, 11, 37)): [2.0, 1.0],
        geopyspark.SpaceTimeKey(col = 0, row = 0, instant = datetime.datetime(2017, 9, 25, 11, 37)): [1.0, 2.0],
        geopyspark.SpaceTimeKey(col = 0, row = 0, instant = datetime.datetime(2017, 9, 30, 0, 37)): []
    }
    for i in range(3):
        space_time_key = output_cube_np[i][0]
        tile: geopyspark.Tile = output_cube_np[i][1]
        assert space_time_key in expected_values.keys()
        assert tile.cells.shape == (2, 16, 16)
        mean_band0 = np.unique(tile.cells[0]).tolist()
        mean_band1 = np.unique(tile.cells[1]).tolist()
        expected_band_values = expected_values[space_time_key]
        if len(expected_band_values) == 0:
            np.isnan(tile.cells[0]).all()
            np.isnan(tile.cells[1]).all()
        else:
            assert mean_band0[0] == expected_band_values[0] and np.isnan(mean_band0[1])
            assert mean_band1[0] == expected_band_values[1] and np.isnan(mean_band1[1])


def test_raster_to_vector_and_apply_udf(imagecollection_with_two_bands_and_three_dates, backend_implementation):
    vectorcube: DriverVectorCube = imagecollection_with_two_bands_and_three_dates.raster_to_vector()
    # Check raster_to_vector result.
    assert isinstance(vectorcube, DriverVectorCube)
    cube: xarray.DataArray = vectorcube.get_cube()
    num_geometries = vectorcube.geometry_count()
    nr_bands, nr_dates = (1, 2)
    assert cube is not None
    assert num_geometries > 1
    assert cube.shape == (num_geometries, nr_dates, nr_bands)
    assert cube.dims == ('geometry', 't', 'bands')
    assert vectorcube._geometries.shape == (num_geometries,1)

    # Polygons with the same value are merged across tile borders (one geometry per date).
    assert num_geometries == 2
    date1_values = np.array([[1.], [np.nan]])
    date2_values = np.array([[np.nan], [2.]])
    assert np.allclose(cube.isel(t=0).values, date1_values, equal_nan=True)
    assert np.allclose(cube.isel(t=1).values, date2_values, equal_nan=True)

    # Test apply_dimension with UDF on raster_to_vector result.
    process = {
        "process_graph": {
            "process_id": "run_udf",
            "result": True,
            "arguments": {
                "data": {
                    "from_parameter": "data"
                },
                "udf": "import openeo\nimport geopandas as gpd\nprint(\"hello\")\ndef apply_vectorcube(geometries: gpd.GeoDataFrame, cube: xarray.DataArray, context: dict):\n\tcube_squared = cube ** 2\n\treturn (geometries, cube_squared)",
                "runtime": "Python",
                "version": "1.0.0",
                "context": {}
            }
        }
    }
    env = EvalEnv(values = {
        "backend_implementation": backend_implementation,
    })
    vectorcube_udf_applied = vectorcube.apply_dimension(process=process, dimension=DriverVectorCube.DIM_GEOMETRY, env=env)
    assert isinstance(vectorcube_udf_applied, DriverVectorCube)
    cube_udf_applied = vectorcube_udf_applied.get_cube()
    assert cube_udf_applied.shape == cube.shape
    assert cube_udf_applied.dims == cube.dims
    assert cube_udf_applied.shape == cube.shape
    assert np.allclose(cube_udf_applied.values, cube.values ** 2, equal_nan=True)
    assert all(vectorcube_udf_applied.get_geometries() == vectorcube.get_geometries())


@pytest.mark.parametrize("index_dtype", ["int32", "int64"])
def test_aggregate_spatial_result_parquet_missing_region(tmp_path, index_dtype):
    import pandas as pd
    from shapely.geometry import GeometryCollection, box

    regions = GeometryCollection([box(0, 0, 1, 1), box(1, 1, 2, 2), box(2, 2, 3, 3)])
    df = pd.DataFrame(
        {
            "date": pd.to_datetime(["2017-01-01", "2017-01-01"], utc=True),
            "feature_index": pd.Series([0, 2], dtype=index_dtype),
            "band_0": [1.0, 3.0],
        }
    )
    parquet_dir = tmp_path / "parquet"
    parquet_dir.mkdir()
    df.to_parquet(parquet_dir / "part-0.parquet")

    actual = AggregateSpatialResultParquet(str(parquet_dir), regions=regions)
    # The region without any data (index 1) is padded, so values stay aligned with the geometries
    data = actual.get_data()
    assert list(data) == ["2017-01-01T00:00:00Z"]
    values = [row[0] for row in data["2017-01-01T00:00:00Z"]]
    assert values[0] == 1.0 and np.isnan(values[1]) and values[2] == 3.0


def test_aggregate_spatial_result_parquet_matches_csv(tmp_path):
    import pandas as pd
    from shapely.geometry import GeometryCollection, box

    regions = GeometryCollection([box(0, 0, 1, 1), box(1, 1, 2, 2)])
    df = pd.DataFrame(
        {
            "date": pd.to_datetime(["2017-01-01", "2017-01-01", "2017-01-15", "2017-01-15"], utc=True),
            "feature_index": [0, 1, 0, 1],
            "band_0": [1.0, 2.0, 3.0, 4.0],
        }
    )
    csv_dir = tmp_path / "csv"
    csv_dir.mkdir()
    df.assign(date=df["date"].dt.strftime("%Y-%m-%dT%H:%M:%S.000+00:00")).to_csv(csv_dir / "part-0.csv", index=False)
    parquet_dir = tmp_path / "parquet"
    parquet_dir.mkdir()
    df.to_parquet(parquet_dir / "part-0.parquet")

    expected = AggregateSpatialResultCSV(str(csv_dir), regions=regions).get_data()
    actual = AggregateSpatialResultParquet(str(parquet_dir), regions=regions)
    assert actual.get_data() == expected
    assert actual.get_data() == {
        "2017-01-01T00:00:00Z": [[1.0], [2.0]],
        "2017-01-15T00:00:00Z": [[3.0], [4.0]],
    }
    assert open(actual.to_csv()).read().splitlines()[0] == "date,feature_index,band_0"


def test_stream_temporal_parquet_csv(tmp_path, monkeypatch):
    import pandas as pd

    # Multiple batches, an empty first part, repeated dates, missing values and fractional seconds.
    date = pd.Timestamp("2020-07-12T13:45:00.123456+02:00")
    frame = pd.DataFrame({"date": date, "feature_index": range(8200), "band_0": 1.5})
    frame.loc[8192, "date"] = pd.NaT
    frame.loc[8193, "band_0"] = np.nan
    frame.iloc[:0].to_parquet(tmp_path / "part-0.parquet", index=False)
    frame.iloc[8196:].to_parquet(tmp_path / "part-2.parquet", index=False)
    frame.iloc[:8196].to_parquet(tmp_path / "part-1.parquet", index=False)
    result = AggregateSpatialResultParquet(str(tmp_path), regions=_regions())
    monkeypatch.setattr(pd, "read_parquet", lambda *a, **kw: pytest.fail("Unexpected full Parquet read"))
    frame["date"] = frame["date"].dt.tz_convert("UTC")
    expected = frame.to_csv(index=False, date_format="%Y-%m-%dT%H:%M:%S.%fZ")
    assert Path(result.to_csv()).read_text() == expected


def test_spatial_parquet_csv_aligns_different_columns(tmp_path):
    import pandas as pd

    parts = [pd.DataFrame({"feature_index": [i], f"band_{i}": [2.5]}) for i in range(2)]
    for i, part in enumerate(parts):
        part.to_parquet(tmp_path / f"part-{i}.parquet", index=False)
    result = AggregateSpatialVectorCubeParquet(str(tmp_path), regions=_regions())
    assert Path(result._csv_path()).read_text() == pd.concat(parts).to_csv(index=False)


_SPATIAL_AGGREGATE_PROCESS = {
    "mean1": {
        "process_id": "mean",
        "arguments": {"data": {"from_parameter": "data"}},
        "result": True,
    }
}


def _feature_collection_vector_cube() -> DriverVectorCube:
    with open(get_test_data_file("geometries/FeatureCollection02.json")) as f:
        geojson = json.load(f)
    return DriverVectorCube.from_geojson(geojson, columns_for_cube=DriverVectorCube.COLUMN_SELECTION_ALL)


def test_aggregate_spatial_vector_cube_parquet_matches_csv(tmp_path):
    import pandas as pd
    from shapely.geometry import GeometryCollection, box

    regions = GeometryCollection([box(0, 0, 1, 1), box(1, 1, 2, 2)])
    df = pd.DataFrame({"feature_index": [1, 0], "band_0": [4.0, 3.0], "band_1": [2.0, 1.0]})
    csv_dir = tmp_path / "csv"
    csv_dir.mkdir()
    df.to_csv(csv_dir / "part-0.csv", index=False)
    parquet_dir = tmp_path / "parquet"
    parquet_dir.mkdir()
    df.to_parquet(parquet_dir / "part-0.parquet")

    expected = AggregateSpatialVectorCube(str(csv_dir), regions=regions).prepare_for_json()
    actual = AggregateSpatialVectorCubeParquet(str(parquet_dir), regions=regions)
    assert actual.prepare_for_json() == expected == [[3.0, 1.0], [4.0, 2.0]]
    # conversion happens once
    assert actual.prepare_for_json() == expected


def test_aggregate_spatial_vector_cube_in_memory_matches_csv(tmp_path):
    import pandas as pd
    from shapely.geometry import GeometryCollection, box

    regions = GeometryCollection([box(0, 0, 1, 1), box(1, 1, 2, 2)])
    df = pd.DataFrame({"feature_index": [1, 0], "band_0": [4.0, 3.0]})
    jdf = MagicMock()
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr("pyspark.sql.DataFrame", lambda jdf_, session: MagicMock(toPandas=lambda: df))
        mp.setattr("pyspark.sql.SparkSession.builder", MagicMock())
        result = AggregateSpatialVectorCubeInMemory(jdf, regions=regions)
    assert result.prepare_for_json() == [[3.0], [4.0]]


def _write_csv_result(directory, *, name="part-0.csv") -> str:
    directory.mkdir()
    (directory / name).write_text("feature_index,band_0\n0,1.0\n1,2.0\n")
    return str(directory)


def _write_parquet_result(directory) -> str:
    import pandas as pd

    directory.mkdir()
    pd.DataFrame({"feature_index": [0, 1], "band_0": [1.0, 2.0]}).to_parquet(directory / "part-0.parquet")
    return str(directory)


def _regions():
    from shapely.geometry import GeometryCollection, box

    return GeometryCollection([box(0, 0, 1, 1), box(1, 1, 2, 2)])


@pytest.mark.parametrize(
    ["result_class", "write_result"],
    [
        (AggregateSpatialResultCSV, _write_csv_result),
        (AggregateSpatialResultParquet, _write_parquet_result),
        (AggregateSpatialVectorCube, _write_csv_result),
        (AggregateSpatialVectorCubeParquet, _write_parquet_result),
    ],
)
class TestAggregateSpatialResultCleanup:
    def test_directory_removed_when_result_is_garbage_collected(self, tmp_path, result_class, write_result):
        directory = write_result(tmp_path / "result")

        result = result_class(directory, regions=_regions(), cleanup=True)
        assert Path(directory).exists()

        del result
        gc.collect()
        assert not Path(directory).exists()

    def test_directory_kept_by_default(self, tmp_path, result_class, write_result):
        directory = write_result(tmp_path / "result")

        result = result_class(directory, regions=_regions())
        del result
        gc.collect()

        assert Path(directory).exists()


def test_aggregate_spatial_result_cleanup_waits_for_all_shallow_copies(tmp_path):
    directory = _write_csv_result(tmp_path / "result")
    result = AggregateSpatialVectorCube(directory, regions=_regions(), cleanup=True)

    # `SaveResult.with_format` is used while evaluating a process graph and shares the directory with the original.
    json_result = result.with_format("JSON")
    del result
    gc.collect()
    assert Path(directory).exists()
    assert json_result.prepare_for_json() == [[1.0], [2.0]]

    del json_result
    gc.collect()
    assert not Path(directory).exists()


def test_aggregate_spatial_vector_cube_response_stays_valid_after_cleanup(tmp_path):
    directory = _write_csv_result(tmp_path / "result")
    result = AggregateSpatialVectorCube(directory, regions=_regions(), format="CSV", cleanup=True)

    with flask.Flask(__name__).test_request_context():
        response = result.create_flask_response()
        del result
        gc.collect()
        assert not Path(directory).exists()
        assert b"".join(response.response).decode() == "feature_index,band_0\n0,1.0\n1,2.0\n"
        response.close()


def _in_memory_dataframe(monkeypatch, df):
    monkeypatch.setattr("pyspark.sql.DataFrame", lambda jdf_, session: MagicMock(toPandas=lambda: df))
    monkeypatch.setattr("pyspark.sql.SparkSession.builder", MagicMock())


@pytest.mark.parametrize(
    ["result_class", "write_csv"],
    [
        (AggregateSpatialResultInMemory, lambda result: result.to_csv()),
        (AggregateSpatialVectorCubeInMemory, lambda result: result._csv_path()),
    ],
)
def test_aggregate_spatial_in_memory_result_removes_its_temp_dir(monkeypatch, result_class, write_csv):
    import pandas as pd

    _in_memory_dataframe(monkeypatch, pd.DataFrame({"feature_index": [0, 1], "band_0": [1.0, 2.0]}))

    result = result_class(MagicMock(), regions=_regions())
    assert result._csv_dir is None
    # the lazily written CSV creates a temp dir that is removed when the result is garbage collected
    csv_path = Path(write_csv(result))
    directory = Path(result._csv_dir)
    assert directory.exists()
    assert csv_path.parent == directory

    del result
    gc.collect()
    assert not directory.exists()


@pytest.mark.parametrize(
    ["result_class", "write_csv"],
    [
        (AggregateSpatialResultInMemory, lambda result: result.to_csv()),
        (AggregateSpatialVectorCubeInMemory, lambda result: result._csv_path()),
    ],
)
def test_aggregate_spatial_in_memory_result_removes_temp_dir_when_writing_fails(
    monkeypatch, tmp_path, result_class, write_csv
):
    import pandas as pd

    df = MagicMock(spec=pd.DataFrame)
    df.columns = []

    def disk_full(*args, **kwargs):
        # raise a fresh exception: a stored exception instance would keep the traceback (and the result) alive
        raise OSError("disk full")

    df.to_csv.side_effect = disk_full
    _in_memory_dataframe(monkeypatch, df)
    temp_root = tmp_path / "tmp"
    temp_root.mkdir()
    monkeypatch.setattr(tempfile, "tempdir", str(temp_root))

    result = result_class(MagicMock(), regions=_regions())
    with pytest.raises(OSError, match="disk full"):
        write_csv(result)

    del result
    gc.collect()
    assert list(temp_root.iterdir()) == []


def _spatial_stats_dataframe(num_features: int):
    import pandas as pd

    return pd.DataFrame(
        {
            "feature_index": list(reversed(range(num_features))),
            "red(mean)": [float(i) for i in reversed(range(num_features))],
            "nir": [10.0 + i for i in reversed(range(num_features))],
        }
    )


def _spatial_result_variants(tmp_path, monkeypatch, vector_cube):
    """The same statistics as CSV, Parquet and in-memory `aggregate_spatial` result."""
    df = _spatial_stats_dataframe(len(vector_cube.get_geometries()))
    csv_dir = tmp_path / "csv"
    csv_dir.mkdir()
    df.to_csv(csv_dir / "part-0.csv", index=False)
    parquet_dir = tmp_path / "parquet"
    parquet_dir.mkdir()
    df.to_parquet(parquet_dir / "part-0.parquet")
    _in_memory_dataframe(monkeypatch, df)
    return {
        "csv": AggregateSpatialVectorCube(str(csv_dir), regions=vector_cube),
        "parquet": AggregateSpatialVectorCubeParquet(str(parquet_dir), regions=vector_cube),
        "in_memory": AggregateSpatialVectorCubeInMemory(MagicMock(), regions=vector_cube),
    }


def _csv_files(directory) -> list:
    return sorted(Path(directory).glob("*.csv"))


def test_aggregate_spatial_vector_cube_parquet_and_in_memory_equal_csv_conversions(tmp_path, monkeypatch):
    vector_cube = _feature_collection_vector_cube()
    results = _spatial_result_variants(tmp_path, monkeypatch, vector_cube)

    expected_json = results["csv"].prepare_for_json()
    expected_geoparquet = gpd.read_parquet(results["csv"].to_geoparquet(str(tmp_path / "csv.parquet")))
    expected_geodataframe = results["csv"]._get_geodataframe()
    for name in ["parquet", "in_memory"]:
        result = results[name]
        assert result.prepare_for_json() == expected_json
        geoparquet = gpd.read_parquet(result.to_geoparquet(str(tmp_path / f"{name}.parquet")))
        assert_geodataframe_equal(geoparquet, expected_geoparquet)
        assert_geodataframe_equal(result._get_geodataframe(), expected_geodataframe)
        expected_cube = results["csv"].to_driver_vector_cube()
        assert result.to_driver_vector_cube().get_bounding_box() == expected_cube.get_bounding_box()


def test_aggregate_spatial_vector_cube_parquet_does_not_convert_to_csv_unless_requested(tmp_path, monkeypatch):
    vector_cube = _feature_collection_vector_cube()
    result = _spatial_result_variants(tmp_path, monkeypatch, vector_cube)["parquet"]

    result.prepare_for_json()
    result.to_geoparquet(str(tmp_path / "out.parquet"))
    result._get_geodataframe()
    assert _csv_files(result._csv_dir) == []

    csv_path = Path(result._csv_path())
    assert _csv_files(result._csv_dir) == [csv_path]
    assert result._csv_path() == str(csv_path)


def test_aggregate_spatial_vector_cube_parquet_without_output_raises_empty_result(tmp_path):
    parquet_dir = tmp_path / "parquet"
    parquet_dir.mkdir()
    result = AggregateSpatialVectorCubeParquet(str(parquet_dir), regions=_regions())

    with pytest.raises(OpenEOApiException, match="did not generate any output"):
        result.prepare_for_json()


def test_aggregate_spatial_vector_cube_in_memory_does_not_write_csv_unless_requested(tmp_path, monkeypatch):
    vector_cube = _feature_collection_vector_cube()
    result = _spatial_result_variants(tmp_path, monkeypatch, vector_cube)["in_memory"]

    # repeated conversions keep working: the in-memory data is not modified by them
    assert result.prepare_for_json() == result.prepare_for_json()
    result.to_geoparquet(str(tmp_path / "out.parquet"))
    result._get_geodataframe()
    assert result._csv_dir is None

    csv_path = Path(result._csv_path())
    assert _csv_files(result._csv_dir) == [csv_path]
    assert result._csv_path() == str(csv_path)


@pytest.mark.parametrize("variant", ["parquet", "in_memory"])
def test_aggregate_spatial_vector_cube_csv_response_matches_csv_result(tmp_path, monkeypatch, variant):
    vector_cube = _feature_collection_vector_cube()
    results = _spatial_result_variants(tmp_path, monkeypatch, vector_cube)

    with flask.Flask(__name__).test_request_context():
        expected = b"".join(results["csv"].with_format("CSV").create_flask_response().response)
        actual = b"".join(results[variant].with_format("CSV").create_flask_response().response)
    assert actual == expected


def _temporal_stats_dataframe(num_features: int):
    import pandas as pd

    dates = pd.to_datetime(["2017-01-01", "2017-01-15"], utc=True)
    return pd.DataFrame(
        {
            "date": [date for date in dates for _ in range(num_features)],
            "feature_index": list(range(num_features)) * len(dates),
            "red": [float(i) for i in range(len(dates) * num_features)],
            "nir": [100.0 + i for i in range(len(dates) * num_features)],
        }
    )


def _temporal_result_variants(tmp_path, monkeypatch, vector_cube, df=None):
    """The same statistics as CSV, Parquet and in-memory `aggregate_spatial` result (with time dimension)."""
    if df is None:
        df = _temporal_stats_dataframe(len(vector_cube.get_geometries()))
    csv_dir = tmp_path / "csv"
    csv_dir.mkdir()
    # the date format written by the JVM
    df.assign(date=df["date"].dt.strftime("%Y-%m-%dT%H:%M:%S.000+00:00")).to_csv(csv_dir / "part-0.csv", index=False)
    parquet_dir = tmp_path / "parquet"
    parquet_dir.mkdir()
    df.to_parquet(parquet_dir / "part-0.parquet")
    _in_memory_dataframe(monkeypatch, df.copy())
    return {
        "csv": AggregateSpatialResultCSV(str(csv_dir), regions=vector_cube),
        "parquet": AggregateSpatialResultParquet(str(parquet_dir), regions=vector_cube),
        "in_memory": AggregateSpatialResultInMemory(MagicMock(), regions=vector_cube),
    }


@pytest.mark.parametrize("variant", ["parquet", "in_memory"])
def test_aggregate_spatial_result_parquet_and_in_memory_equal_csv_conversions(tmp_path, monkeypatch, variant):
    vector_cube = _feature_collection_vector_cube()
    results = _temporal_result_variants(tmp_path, monkeypatch, vector_cube)
    expected, actual = results["csv"], results[variant]

    assert actual.get_data() == expected.get_data()
    assert len(actual.get_data()) == 2
    assert actual.raster_bands == expected.raster_bands
    assert actual.to_covjson() == expected.to_covjson()
    assert actual.prepare_for_json() == expected.prepare_for_json()

    expected_geoparquet = gpd.read_parquet(expected.to_geoparquet(str(tmp_path / "expected.parquet")))
    geoparquet = gpd.read_parquet(actual.to_geoparquet(str(tmp_path / "actual.parquet")))
    assert_geodataframe_equal(geoparquet, expected_geoparquet)

    xarray.testing.assert_equal(
        xarray.open_dataset(actual.to_netcdf(str(tmp_path / "actual.nc"))),
        xarray.open_dataset(expected.to_netcdf(str(tmp_path / "expected.nc"))),
    )
    xarray.testing.assert_equal(
        actual.to_driver_vector_cube().get_cube(), expected.to_driver_vector_cube().get_cube()
    )


@pytest.mark.parametrize("variant", ["parquet", "in_memory"])
def test_aggregate_spatial_result_parquet_and_in_memory_do_not_write_csv_unless_requested(
    tmp_path, monkeypatch, variant
):
    vector_cube = _feature_collection_vector_cube()
    result = _temporal_result_variants(tmp_path, monkeypatch, vector_cube)[variant]

    result.get_data()
    result.prepare_for_json()
    result.to_covjson()
    result.to_geoparquet(str(tmp_path / "out.parquet"))
    result.to_netcdf(str(tmp_path / "out.nc"))
    result.to_driver_vector_cube()
    if variant == "in_memory":
        assert result._csv_dir is None
    else:
        assert _csv_files(result._csv_dir) == []

    csv_path = Path(result.to_csv())
    assert _csv_files(result._csv_dir) == [csv_path]
    lines = csv_path.read_text().splitlines()
    assert lines[0] == "date,feature_index,red,nir"
    assert lines[1].startswith("2017-01-01T00:00:00.") and lines[1].split(",")[0].endswith("Z")
    # generated once
    assert Path(result.to_csv()) == csv_path
    assert _csv_files(result._csv_dir) == [csv_path]


def test_aggregate_spatial_result_in_memory_non_utc_spark_session_timezone(monkeypatch):
    import pandas as pd

    # Spark `toPandas()` returns naive timestamps in `spark.sql.session.timeZone`:
    # 2017-07-01 12:00:00 in Europe/Brussels (CEST, UTC+2) is 2017-07-01T10:00:00Z.
    df = pd.DataFrame(
        {
            "date": pd.to_datetime(["2017-07-01 12:00:00", "2017-01-15 11:00:00"]),
            "feature_index": [0, 0],
            "band_0": [1.0, 2.0],
        }
    )
    session = MagicMock()
    session.conf.get.side_effect = lambda key, default=None: (
        "Europe/Brussels" if key == "spark.sql.session.timeZone" else default
    )
    builder = MagicMock()
    builder.getOrCreate.return_value = session
    monkeypatch.setattr("pyspark.sql.SparkSession.builder", builder)
    monkeypatch.setattr("pyspark.sql.DataFrame", lambda jdf_, sess: MagicMock(toPandas=lambda: df.copy()))

    result = AggregateSpatialResultInMemory(MagicMock(), regions=_regions())
    assert result.get_data() == {
        "2017-07-01T10:00:00Z": [[1.0], [pytest.approx(float("nan"), nan_ok=True)]],
        "2017-01-15T10:00:00Z": [[2.0], [pytest.approx(float("nan"), nan_ok=True)]],
    }


def test_aggregate_spatial_result_parquet_without_output(tmp_path):
    parquet_dir = tmp_path / "parquet"
    parquet_dir.mkdir()
    result = AggregateSpatialResultParquet(str(parquet_dir), regions=_regions())

    with pytest.raises(OpenEOApiException, match="did not generate any output"):
        result.get_data()
    assert result.to_csv() is None


@pytest.mark.parametrize("variant", ["parquet", "in_memory"])
def test_aggregate_spatial_result_parquet_and_in_memory_empty_dataframe(tmp_path, monkeypatch, variant):
    import pandas as pd

    df = pd.DataFrame(
        {
            "date": pd.Series([], dtype="datetime64[ns, UTC]"),
            "feature_index": pd.Series([], dtype="int64"),
            "band_0": pd.Series([], dtype="float64"),
        }
    )
    result = _temporal_result_variants(tmp_path, monkeypatch, _regions(), df=df)[variant]

    assert result.get_data() == {}


def test_zonal_statistics_spatial_parquet_output(imagecollection_with_two_bands_spatial_only, monkeypatch):
    from openeogeotrellis.testing import gps_config_overrides

    jvm_adapter = MagicMock()
    monkeypatch.setattr(GeopysparkDataCube, "_compute_stats_geotrellis", lambda self: jvm_adapter)

    with gps_config_overrides(aggregate_spatial_output_format="parquet"):
        result = imagecollection_with_two_bands_spatial_only.aggregate_spatial(
            _feature_collection_vector_cube(), _SPATIAL_AGGREGATE_PROCESS
        )

    assert isinstance(result, AggregateSpatialVectorCubeParquet)
    args = jvm_adapter.compute_generic_timeseries_from_spatial_datacube.call_args.args
    assert len(args) == 7
    assert args[-2:] == ("parquet", "file")


def test_zonal_statistics_spatial_in_memory_output(imagecollection_with_two_bands_spatial_only, monkeypatch):
    from openeogeotrellis.testing import gps_config_overrides

    jvm_adapter = MagicMock()
    monkeypatch.setattr(GeopysparkDataCube, "_compute_stats_geotrellis", lambda self: jvm_adapter)
    monkeypatch.setattr(
        "openeogeotrellis.geopysparkdatacube.AggregateSpatialVectorCubeInMemory",
        lambda jdf, regions, metadata=None: ("in-memory", jdf),
    )

    with gps_config_overrides(aggregate_spatial_in_memory_max_polygons=1000):
        result = imagecollection_with_two_bands_spatial_only.aggregate_spatial(
            _feature_collection_vector_cube(), _SPATIAL_AGGREGATE_PROCESS
        )

    assert result == ("in-memory", jvm_adapter.compute_generic_timeseries_dataframe_from_spatial_datacube.return_value)
    jvm_adapter.compute_generic_timeseries_from_spatial_datacube.assert_not_called()


def test_zonal_statistics_spatial_default_still_csv(imagecollection_with_two_bands_spatial_only, monkeypatch):
    jvm_adapter = MagicMock()
    monkeypatch.setattr(GeopysparkDataCube, "_compute_stats_geotrellis", lambda self: jvm_adapter)

    result = imagecollection_with_two_bands_spatial_only.aggregate_spatial(
        _feature_collection_vector_cube(), _SPATIAL_AGGREGATE_PROCESS
    )

    assert type(result) is AggregateSpatialVectorCube
    assert len(jvm_adapter.compute_generic_timeseries_from_spatial_datacube.call_args.args) == 5


def _point_regions():
    from shapely.geometry import GeometryCollection, Point

    return GeometryCollection([Point(5.07, 51.21), Point(5.08, 51.22)])


def test_zonal_statistics_wkt_parquet_output(imagecollection_with_two_bands_and_one_date, monkeypatch):
    from openeogeotrellis.testing import gps_config_overrides

    jvm_adapter = MagicMock()
    monkeypatch.setattr(GeopysparkDataCube, "_compute_stats_geotrellis", lambda self: jvm_adapter)

    with gps_config_overrides(aggregate_spatial_output_format="parquet"):
        result = imagecollection_with_two_bands_and_one_date.zonal_statistics(_point_regions(), "mean")

    assert isinstance(result, AggregateSpatialResultParquet)
    args = jvm_adapter.compute_generic_timeseries_from_datacube.call_args.args
    assert len(args) == 7
    assert args[-2:] == ("parquet", "file")


def test_zonal_statistics_wkt_in_memory_output(imagecollection_with_two_bands_and_one_date, monkeypatch):
    from openeogeotrellis.testing import gps_config_overrides

    jvm_adapter = MagicMock()
    monkeypatch.setattr(GeopysparkDataCube, "_compute_stats_geotrellis", lambda self: jvm_adapter)
    monkeypatch.setattr(
        "openeogeotrellis.geopysparkdatacube.AggregateSpatialResultInMemory",
        lambda jdf, regions, metadata=None: ("in-memory", jdf),
    )

    with gps_config_overrides(aggregate_spatial_in_memory_max_polygons=1000):
        result = imagecollection_with_two_bands_and_one_date.zonal_statistics(_point_regions(), "mean")

    assert result == ("in-memory", jvm_adapter.compute_generic_timeseries_dataframe_from_datacube.return_value)
    jvm_adapter.compute_generic_timeseries_from_datacube.assert_not_called()


def test_zonal_statistics_wkt_default_still_csv(imagecollection_with_two_bands_and_one_date, monkeypatch):
    jvm_adapter = MagicMock()
    monkeypatch.setattr(GeopysparkDataCube, "_compute_stats_geotrellis", lambda self: jvm_adapter)

    result = imagecollection_with_two_bands_and_one_date.zonal_statistics(_point_regions(), "mean")

    assert type(result) is AggregateSpatialResultCSV
    assert len(jvm_adapter.compute_generic_timeseries_from_datacube.call_args.args) == 5


@pytest.mark.parametrize(
    ["config", "expected_type"],
    [
        ({"aggregate_spatial_output_format": "parquet"}, AggregateSpatialVectorCubeParquet),
        ({"aggregate_spatial_in_memory_max_polygons": 1000}, AggregateSpatialVectorCubeInMemory),
    ],
)
def test_aggregate_spatial_vector_cube_output_options_with_jvm(
    imagecollection_with_two_bands_spatial_only, config, expected_type
):
    from openeogeotrellis.testing import gps_config_overrides

    cube = imagecollection_with_two_bands_spatial_only
    vector_cube = _feature_collection_vector_cube()

    expected = cube.aggregate_spatial(vector_cube, _SPATIAL_AGGREGATE_PROCESS)
    assert type(expected) is AggregateSpatialVectorCube
    with gps_config_overrides(**config):
        result = cube.aggregate_spatial(vector_cube, _SPATIAL_AGGREGATE_PROCESS)

    assert type(result) is expected_type
    assert result.prepare_for_json() == expected.prepare_for_json()


@pytest.mark.parametrize(
    ["output_format", "expected_type"],
    [("csv", AggregateSpatialVectorCube), ("parquet", AggregateSpatialVectorCubeParquet)],
)
def test_aggregate_spatial_vector_cube_distributed_output_with_jvm(
    imagecollection_with_two_bands_spatial_only, tmp_path, output_format, expected_type
):
    from openeogeotrellis.testing import gps_config_overrides

    cube = imagecollection_with_two_bands_spatial_only
    vector_cube = _feature_collection_vector_cube()

    expected = cube.aggregate_spatial(vector_cube, _SPATIAL_AGGREGATE_PROCESS)
    root = tmp_path / "distributed"
    with gps_config_overrides(
        aggregate_spatial_output_format=output_format,
        aggregate_spatial_output_filesystem="distributed",
        # `file://` is resolved by the same Hadoop filesystem API as `s3a://`
        aggregate_spatial_distributed_output_root=f"file://{root}",
    ):
        result = cube.aggregate_spatial(vector_cube, _SPATIAL_AGGREGATE_PROCESS)

    assert type(result) is expected_type
    assert result.prepare_for_json() == expected.prepare_for_json()
    assert list(root.iterdir()) == []


def _csv_result_with_udf_data(tmp_path) -> AggregateSpatialResultCSV:
    (tmp_path / "result.csv").write_text(
        "feature_index,date,avg(band_0)\n0,2021-01-05T00:00:00.000Z,1.0\n1,2021-01-05T00:00:00.000Z,2.0\n"
    )
    return AggregateSpatialResultCSV(str(tmp_path), regions=None)


def test_aggregate_spatial_result_csv_supports_udf_logs_user_facing(tmp_path, caplog):
    caplog.set_level(logging.DEBUG)
    audience_filter = AudienceLoggingFilter()
    caplog.handler.addFilter(audience_filter)
    try:
        result = _csv_result_with_udf_data(tmp_path)
        assert result.supports_udf("import logging\nlogging.warning('top-level UDF log')\ndef udf_apply_udf_data(d): pass")
        with pytest.raises(ModuleNotFoundError):
            result.supports_udf("import no_such_module_for_udf_test")
    finally:
        caplog.handler.removeFilter(audience_filter)

    audiences = {record.getMessage(): record.audience for record in caplog.records}
    assert audiences["top-level UDF log"] == "user"
    assert audiences["run_udf: UDF failed"] == "user"


def test_aggregate_spatial_result_csv_run_udf_logs_user_facing_in_executor(tmp_path):
    marker = f"udf-{uuid.uuid4()}"
    udf = f"""
import logging
from openeo.udf import UdfData

def udf_apply_udf_data(udf_data: UdfData) -> float:
    logging.warning("log {marker}")
    raise ValueError("failure {marker}")
"""
    result = _csv_result_with_udf_data(tmp_path)
    with pytest.raises(Exception):
        result.run_udf(udf, env=EvalEnv())

    log_file = get_logging_config()["handlers"][LOG_HANDLER_FILE_JSON]["filename"]
    records = [json.loads(line) for line in log_file.read_text().splitlines() if marker in line]
    audiences = {r["message"]: r["audience"] for r in records}
    assert audiences[f"log {marker}"] == "user"
    assert audiences["run_udf: UDF failed"] == "user"
    assert any(f"ValueError: failure {marker}" in r.get("exc_info", "") for r in records)
