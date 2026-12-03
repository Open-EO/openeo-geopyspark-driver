"""
Manual benchmark for the `aggregate_spatial` output options
(https://github.com/Open-EO/openeo-geotrellis-extensions/issues/972, part of #671).

Compares `aggregate_spatial_output_format` (csv/parquet), `aggregate_spatial_output_filesystem` (file/distributed)
and the in-memory result (`aggregate_spatial_in_memory_max_polygons`) for a growing number of polygons:
wall time (aggregation + conversion to the final Python result), peak JVM heap and peak Python allocations.
It also checks that all variants return the same result.

Not part of the regular test run, enable explicitly:

    OPENEO_BENCHMARK_AGGREGATE_SPATIAL=1 pytest tests/test_aggregate_spatial_benchmark.py -s

Options (environment variables):
- OPENEO_BENCHMARK_POLYGONS: comma separated polygon counts (default "1000,10000")
- OPENEO_BENCHMARK_OUTPUT: also write the markdown report to this file
"""

import contextlib
import gc
import os
import time
import tracemalloc
from pathlib import Path

import numpy as np
import pytest
from shapely.geometry import GeometryCollection, box, mapping

from openeogeotrellis.testing import gps_config_overrides
from openeogeotrellis.utils import get_jvm

pytestmark = pytest.mark.skipif(
    not os.environ.get("OPENEO_BENCHMARK_AGGREGATE_SPATIAL"),
    reason="manual benchmark, set OPENEO_BENCHMARK_AGGREGATE_SPATIAL=1 to run",
)

EXTENT_DEGREES = 4.0
TILE_SIZE = 128
TILES_PER_SIDE = 16
DATES = 3
BANDS = ["red", "nir"]

# (label, config overrides)
VARIANTS = [
    ("csv/file", {}),
    ("parquet/file", {"aggregate_spatial_output_format": "parquet"}),
    ("csv/distributed", {"aggregate_spatial_output_filesystem": "distributed"}),
    (
        "parquet/distributed",
        {"aggregate_spatial_output_format": "parquet", "aggregate_spatial_output_filesystem": "distributed"},
    ),
    ("in-memory", {"aggregate_spatial_in_memory_max_polygons": "all"}),
]

_SPATIAL_REDUCER = {
    "mean1": {"process_id": "mean", "arguments": {"data": {"from_parameter": "data"}}, "result": True},
}


def _polygon_counts():
    return [int(n) for n in os.environ.get("OPENEO_BENCHMARK_POLYGONS", "1000,10000").split(",")]


def _regions(count: int) -> GeometryCollection:
    """`count` squares on a regular grid (all within the extent of the cube)."""
    side = int(np.ceil(np.sqrt(count)))
    cell = EXTENT_DEGREES / side
    boxes = []
    for i in range(count):
        x, y = (i % side) * cell, (i // side) * cell
        boxes.append(box(x + 0.1 * cell, y + 0.1 * cell, x + 0.9 * cell, y + 0.9 * cell))
    return GeometryCollection(boxes)


def _layer(spatial: bool):
    import datetime

    import pytz
    from geopyspark.geotrellis import SpaceTimeKey, SpatialKey, Tile, _convert_to_unix_time
    from geopyspark.geotrellis.constants import LayerType
    from geopyspark.geotrellis.layer import TiledRasterLayer
    from pyspark import SparkContext

    extent = {"xmin": 0.0, "ymin": 0.0, "xmax": EXTENT_DEGREES, "ymax": EXTENT_DEGREES}
    rng = np.random.default_rng(42)
    dates = [datetime.datetime(2017, 9, 1 + 10 * d, 11, 37, tzinfo=pytz.UTC) for d in range(DATES)]

    def tile():
        return Tile.from_numpy_array(rng.integers(0, 10000, (len(BANDS), TILE_SIZE, TILE_SIZE), dtype="int32"), -1)

    cols_rows = [(c, r) for c in range(TILES_PER_SIDE) for r in range(TILES_PER_SIDE)]
    if spatial:
        records = [(SpatialKey(c, r), tile()) for c, r in cols_rows]
        bounds = {"minKey": {"col": 0, "row": 0}, "maxKey": {"col": TILES_PER_SIDE - 1, "row": TILES_PER_SIDE - 1}}
        layer_type = LayerType.SPATIAL
    else:
        records = [(SpaceTimeKey(c, r, d), tile()) for d in dates for c, r in cols_rows]
        bounds = {
            "minKey": {"col": 0, "row": 0, "instant": _convert_to_unix_time(dates[0])},
            "maxKey": {
                "col": TILES_PER_SIDE - 1,
                "row": TILES_PER_SIDE - 1,
                "instant": _convert_to_unix_time(dates[-1]),
            },
        }
        layer_type = LayerType.SPACETIME

    metadata = {
        "cellType": "int32ud-1",
        "extent": extent,
        "crs": "+proj=longlat +datum=WGS84 +no_defs ",
        "bounds": bounds,
        "layoutDefinition": {
            "extent": extent,
            "tileLayout": {
                "layoutCols": TILES_PER_SIDE,
                "layoutRows": TILES_PER_SIDE,
                "tileCols": TILE_SIZE,
                "tileRows": TILE_SIZE,
            },
        },
    }
    rdd = SparkContext.getOrCreate().parallelize(records, numSlices=TILES_PER_SIDE)
    return TiledRasterLayer.from_numpy_rdd(layer_type, rdd, metadata).convert_data_type("int32", no_data_value=-1)


def _cube(spatial: bool):
    import geopyspark as gps

    from openeogeotrellis.geopysparkdatacube import GeopysparkCubeMetadata, GeopysparkDataCube
    from tests.datacube_fixtures import openeo_metadata, openeo_metadata_spatial

    metadata = openeo_metadata_spatial() if spatial else openeo_metadata
    layer = _layer(spatial)
    layer.persist()
    layer.count()  # materialize once, so timings do not include building the input
    return GeopysparkDataCube(pyramid=gps.Pyramid({0: layer}), metadata=GeopysparkCubeMetadata(metadata))


def _heap_pools():
    management = get_jvm().java.lang.management
    return [p for p in management.ManagementFactory.getMemoryPoolMXBeans() if str(p.getType()).startswith("Heap")]


@contextlib.contextmanager
def _measure():
    """
    Yields a dict that is filled with `seconds`, `jvm_heap_peak_mb` and `python_peak_mb`.

    In local Spark mode the executors share the JVM heap of the driver, so the JVM heap peak
    (above what is retained before the run, e.g. the cached input) also contains the aggregation itself.
    """
    gc.collect()
    get_jvm().java.lang.System.gc()
    pools = _heap_pools()
    baseline = sum(p.getUsage().getUsed() for p in pools)
    for pool in pools:
        pool.resetPeakUsage()
    tracemalloc.start()
    stats = {}
    start = time.perf_counter()
    try:
        yield stats
    finally:
        stats["seconds"] = time.perf_counter() - start
        stats["python_peak_mb"] = tracemalloc.get_traced_memory()[1] / 2**20
        tracemalloc.stop()
        stats["jvm_heap_peak_mb"] = (sum(p.getPeakUsage().getUsed() for p in pools) - baseline) / 2**20


def _run(cube, spatial: bool, regions, overrides: dict, tmp_path: Path):
    config = dict(overrides)
    if config.get("aggregate_spatial_in_memory_max_polygons") == "all":
        config["aggregate_spatial_in_memory_max_polygons"] = len(regions.geoms) + 1
    if config.get("aggregate_spatial_output_filesystem") == "distributed":
        # `file://` is resolved by the same Hadoop filesystem API as `s3a://`
        config["aggregate_spatial_distributed_output_root"] = f"file://{tmp_path}"

    with gps_config_overrides(**config), _measure() as stats:
        if spatial:
            from openeo_driver.datacube import DriverVectorCube

            geojson = {
                "type": "FeatureCollection",
                "features": [
                    {"type": "Feature", "properties": {}, "geometry": mapping(geometry)} for geometry in regions.geoms
                ],
            }
            vector_cube = DriverVectorCube.from_geojson(geojson)
            result = cube.aggregate_spatial(vector_cube, _SPATIAL_REDUCER)
            data = result.prepare_for_json()
        else:
            result = cube.zonal_statistics(regions, "mean")
            data = result.get_data()
    stats["result_type"] = type(result).__name__
    return data, stats


def _flatten(data, prefix=""):
    """Flatten nested dicts/lists to {path: value}, so the values can be compared with a tolerance."""
    if isinstance(data, dict):
        items = data.items()
    elif isinstance(data, (list, tuple)):
        items = enumerate(data)
    else:
        return {prefix: data}
    flat = {}
    for key, value in items:
        flat.update(_flatten(value, f"{prefix}/{key}"))
    return flat


def _assert_same_result(actual, expected, message: str):
    actual, expected = _flatten(actual), _flatten(expected)
    assert actual.keys() == expected.keys(), message
    # The CSV round trip (pandas' default float parser) is not exact to the last digit.
    assert actual == pytest.approx(expected, rel=1e-9, nan_ok=True), message


def _report(rows) -> str:
    header = (
        "| cube | polygons | variant | seconds | JVM heap peak above baseline (MB) | Python peak (MB) | result type |"
    )
    lines = [header, "|" + "---|" * 7]
    for r in rows:
        lines.append(
            f"| {r['cube']} | {r['polygons']} | {r['variant']} | {r['seconds']:.1f} "
            f"| {r['jvm_heap_peak_mb']:.0f} | {r['python_peak_mb']:.1f} | {r['result_type']} |"
        )
    return "\n".join(lines)


@pytest.mark.parametrize("spatial", [False, True], ids=["temporal", "spatial"])
def test_aggregate_spatial_output_options(spatial, tmp_path):
    cube = _cube(spatial)
    rows = []
    for count in _polygon_counts():
        regions = _regions(count)
        # warm-up (JIT, Spark executors), not reported
        _run(cube, spatial, _regions(10), {}, tmp_path)

        baseline = None
        for label, overrides in VARIANTS:
            data, stats = _run(cube, spatial, regions, overrides, tmp_path)
            if baseline is None:
                baseline = data
            _assert_same_result(data, baseline, f"{label} differs from {VARIANTS[0][0]} for {count} polygons")
            rows.append({"cube": "spatial" if spatial else "temporal", "polygons": count, "variant": label, **stats})

    report = _report(rows)
    print("\n" + report)
    output = os.environ.get("OPENEO_BENCHMARK_OUTPUT")
    if output:
        with open(output, "a") as f:
            f.write(report + "\n\n")
    assert list(tmp_path.iterdir()) == [], "distributed output was not cleaned up"
