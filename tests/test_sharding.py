import copy
import json
import re
import threading
import time
from pathlib import Path
from typing import Optional

import pytest
import numpy as np
import zarr
from openeo.util import ensure_dir
from openeo_driver.backend import LoadParameters
from openeo_driver.dry_run import DryRunDataTracer
from openeo_driver.errors import OpenEOApiException
from openeo_driver.save_result import RasterCubeResult
from openeo_driver.utils import EvalEnv
from py4j.protocol import Py4JJavaError
from pyspark.errors.exceptions.captured import convert_exception

from openeogeotrellis.constants import EVAL_ENV_KEY
from openeogeotrellis.deploy.batch_job import run_job
from openeogeotrellis.layercatalog import GeoPySparkLayerCatalog
from openeogeotrellis.geopysparkdatacube import GeopysparkDataCube
from openeogeotrellis.job_results.items import SaveResultFormatOptions
from openeogeotrellis.sharding import (
    Shard,
    ShardingNotPossible,
    evaluate_sharded,
    ineligibility_reason,
    run_bounded,
)
from openeogeotrellis.testing import gps_config_overrides
from openeogeotrellis.zarr_sharding import ShardedZarrSaveResult


def _graph(
    *,
    format: str = "zarr",
    bbox=None,
    temporal_extent=None,
    extra_nodes: Optional[dict] = None,
    data_node: str = "lc",
    shard_size: Optional[dict] = None,
    chunk_size: Optional[dict] = None,
) -> dict:
    options = {"to_zip": False}
    if shard_size is not None:
        options["shard_size"] = shard_size
    if chunk_size is not None:
        options["chunk_size"] = chunk_size
    return {
        "lc": {
            "process_id": "load_collection",
            "arguments": {
                "id": "TestCollection-LonLat16x16",
                "temporal_extent": temporal_extent or ["2021-01-05", "2021-01-07"],
                "spatial_extent": bbox or {"west": 0.0, "south": 0.0, "east": 4.0, "north": 4.0},
                "bands": ["Longitude", "Latitude", "Day"],
            },
        },
        **(extra_nodes or {}),
        "save": {
            "process_id": "save_result",
            "arguments": {
                "data": {"from_node": data_node},
                "format": format,
                "options": options,
            },
            "result": True,
        },
    }


@pytest.mark.parametrize("key", ["sat:orbit_state", "properties.sat:orbit_state", "orbitDirection"])
@pytest.mark.parametrize("orbit", ["AUTO", "auto", "ascending", "descending"])
def test_orbit_shard_planning(key, orbit, monkeypatch):
    catalog = GeoPySparkLayerCatalog(all_metadata=[])
    monkeypatch.setattr(catalog, "_load_collection_cached", lambda *args, **kwargs: "loaded")
    eq = {"process_id": "eq", "arguments": {"x": {"from_parameter": "value"}, "y": orbit}, "result": True}
    params = LoadParameters(properties={key: {"process_graph": {"eq": eq}}})
    env = EvalEnv({EVAL_ENV_KEY.SHARD: Shard.planning(), EVAL_ENV_KEY.DO_EXTENT_CHECK: False})
    if orbit.lower() == "auto":
        with pytest.raises(ShardingNotPossible, match="full load extent"):
            catalog.load_collection("SENTINEL1_GRD", params, env)
    else:
        assert catalog.load_collection("SENTINEL1_GRD", params, env) == "loaded"


class TestIneligibilityReason:
    def test_load_collection_save_result(self):
        assert ineligibility_reason(_graph()) is None

    def test_case_of_format_does_not_matter(self):
        assert ineligibility_reason(_graph(format="Zarr")) is None

    def test_callbacks_of_supported_processes(self):
        graph = _graph(
            extra_nodes={
                "apply": {
                    "process_id": "apply",
                    "arguments": {
                        "data": {"from_node": "lc"},
                        "process": {
                            "process_graph": {
                                "mul": {
                                    "process_id": "multiply",
                                    "arguments": {"x": {"from_parameter": "x"}, "y": 2},
                                    "result": True,
                                }
                            }
                        },
                    },
                },
                "reduce": {
                    "process_id": "reduce_dimension",
                    "arguments": {
                        "data": {"from_node": "apply"},
                        "dimension": "t",
                        "reducer": {
                            "process_graph": {
                                "max": {
                                    "process_id": "max",
                                    "arguments": {"data": {"from_parameter": "data"}},
                                    "result": True,
                                }
                            }
                        },
                    },
                },
            },
            data_node="reduce",
        )
        assert ineligibility_reason(graph) is None

    def test_other_format(self):
        assert "format 'GTiff' is not supported" in ineligibility_reason(_graph(format="GTiff"))

    def test_without_save_result(self):
        graph = _graph()
        del graph["save"]
        assert "exactly one save_result" in ineligibility_reason(graph)

    def test_two_save_results(self):
        graph = _graph()
        graph["save2"] = {
            "process_id": "save_result",
            "arguments": {"data": {"from_node": "lc"}, "format": "zarr"},
        }
        assert "exactly one save_result" in ineligibility_reason(graph)

    @pytest.mark.parametrize("process_id", ["resample_spatial", "apply_kernel", "filter_spatial", "aggregate_spatial"])
    def test_process_that_needs_neighbours_or_geometries(self, process_id):
        graph = _graph(
            extra_nodes={process_id: {"process_id": process_id, "arguments": {"data": {"from_node": "lc"}}}},
            data_node=process_id,
        )
        assert f"process {process_id!r}" in ineligibility_reason(graph)

    def test_load_stac(self):
        graph = _graph()
        graph["lc"] = {"process_id": "load_stac", "arguments": {"url": "https://stac.test"}}
        assert "load_stac" in ineligibility_reason(graph)

    @pytest.mark.parametrize("dimension", ["x", "Y", {"from_parameter": "dim"}, None])
    def test_spatial_dimension(self, dimension):
        graph = _graph(
            extra_nodes={
                "reduce": {
                    "process_id": "reduce_dimension",
                    "arguments": {"data": {"from_node": "lc"}, "dimension": dimension},
                }
            },
            data_node="reduce",
        )
        assert "reduce_dimension over dimension" in ineligibility_reason(graph)

    def test_udf_in_callback(self):
        graph = _graph(
            extra_nodes={
                "apply": {
                    "process_id": "apply",
                    "arguments": {
                        "data": {"from_node": "lc"},
                        "process": {
                            "process_graph": {
                                "udf": {
                                    "process_id": "run_udf",
                                    "arguments": {"data": {"from_parameter": "x"}},
                                    "result": True,
                                }
                            }
                        },
                    },
                }
            },
            data_node="apply",
        )
        assert "run_udf" in ineligibility_reason(graph)


class TestShard:
    def test_restricts_spatial_extent_only(self):
        load_params = LoadParameters(
            temporal_extent=("2021-01-05", "2021-01-07"),
            spatial_extent={"west": 0.0, "south": 0.0, "east": 4.0, "north": 4.0, "crs": "EPSG:4326"},
            bands=["Flat:1"],
        )
        restricted = Shard(index=1, count=4, bbox=(1.0, 2.0, 3.0, 4.0), epsg=32631).restrict_load_params(load_params)
        assert restricted.spatial_extent == {
            "west": 1.0,
            "south": 2.0,
            "east": 3.0,
            "north": 4.0,
            "crs": "EPSG:32631",
        }
        assert restricted.temporal_extent == ("2021-01-05", "2021-01-07")
        assert restricted.bands == ["Flat:1"]
        assert load_params.spatial_extent["east"] == 4.0, "original should not be modified"

    def test_without_bbox_does_not_restrict(self):
        load_params = LoadParameters(spatial_extent={"west": 0.0, "south": 0.0, "east": 4.0, "north": 4.0})
        assert Shard.whole_output().restrict_load_params(load_params) is load_params

    def test_equality_for_the_load_collection_cache(self):
        assert Shard(1, 4, (1.0, 2.0, 3.0, 4.0), 4326) == Shard(1, 4, (1.0, 2.0, 3.0, 4.0), 4326)
        assert Shard(1, 4, (1.0, 2.0, 3.0, 4.0), 4326) != Shard(2, 4, (3.0, 2.0, 5.0, 4.0), 4326)


class TestRunBounded:
    def test_results_in_order(self):
        assert run_bounded(list(range(10)), lambda x: x * x, parallelism=3) == [x * x for x in range(10)]

    def test_no_items(self):
        assert run_bounded([], lambda x: x, parallelism=3) == []

    def test_parallelism_is_the_limit_and_is_used(self):
        lock = threading.Lock()
        active = 0
        max_active = 0

        def work(_):
            nonlocal active, max_active
            with lock:
                active += 1
                max_active = max(max_active, active)
            time.sleep(0.05)
            with lock:
                active -= 1

        run_bounded(list(range(12)), work, parallelism=3)
        assert max_active == 3

    def test_items_are_only_submitted_when_there_is_room(self):
        started = []
        release = threading.Event()

        def work(item):
            started.append(item)
            release.wait(timeout=5)

        runner = threading.Thread(target=lambda: run_bounded(list(range(6)), work, parallelism=2))
        runner.start()
        try:
            time.sleep(0.3)
            assert sorted(started) == [0, 1]
        finally:
            release.set()
            runner.join(timeout=10)
        assert sorted(started) == list(range(6))

    def test_failure_is_raised_and_stops_submission(self):
        started = []

        def work(item):
            started.append(item)
            if item == 1:
                raise ValueError("shard 1 failed")
            time.sleep(0.05)

        with pytest.raises(ValueError, match="shard 1 failed"):
            run_bounded(list(range(20)), work, parallelism=2)
        assert len(started) < 20

    def test_failure_cancels_running_items(self):
        cancelled = []
        both_started = threading.Barrier(2)
        stop = threading.Event()

        def work(item):
            both_started.wait(timeout=5)
            if item == 0:
                raise RuntimeError("boom")
            stop.wait(timeout=5)

        def cancel(item):
            cancelled.append(item)
            stop.set()

        with pytest.raises(RuntimeError, match="boom"):
            run_bounded([0, 1, 2, 3], work, parallelism=2, cancel=cancel)
        assert cancelled == [1]

    def test_first_failure_wins(self):
        def work(item):
            if item == 0:
                raise ValueError("original failure")
            time.sleep(0.1)
            raise RuntimeError("consequence of the cancellation")

        def cancel(item):
            pass

        with pytest.raises(ValueError, match="original failure"):
            run_bounded([0, 1], work, parallelism=2, cancel=cancel)


class TestEvaluateSharded:
    def test_ineligible_graph_is_not_evaluated(self):
        evaluated = []
        result = evaluate_sharded(
            _graph(format="GTiff"),
            evaluate=lambda shard, tracer: evaluated.append(shard),
            parallelism=2,
        )
        assert result is None
        assert evaluated == []

    def test_sharding_not_possible_during_evaluation(self):
        def evaluate(shard, tracer):
            raise ShardingNotPossible("no global extent")

        assert evaluate_sharded(_graph(), evaluate=evaluate, parallelism=2) is None

    def test_other_errors_are_not_swallowed(self):
        def evaluate(shard, tracer):
            raise ValueError("bad process graph")

        with pytest.raises(ValueError, match="bad process graph"):
            evaluate_sharded(_graph(), evaluate=evaluate, parallelism=2)

    def test_result_that_is_not_a_cube_is_kept(self):
        calls = []

        def evaluate(shard, tracer):
            calls.append((shard, tracer))
            return {"a": "json result"}

        evaluation = evaluate_sharded(_graph(), evaluate=evaluate, parallelism=2)
        assert evaluation.result == {"a": "json result"}
        assert calls == [(Shard.planning(), evaluation.tracer)]
        assert isinstance(evaluation.tracer, DryRunDataTracer)

    def test_cube_result_is_wrapped(self):
        from openeogeotrellis.geopysparkdatacube import GeopysparkDataCube

        cube = GeopysparkDataCube.__new__(GeopysparkDataCube)
        plain = RasterCubeResult(cube, format="Zarr", options={"to_zip": False})
        plain.options["extra"] = 1

        evaluation = evaluate_sharded(_graph(), evaluate=lambda shard, tracer: plain, parallelism=3)
        sharded = evaluation.result
        assert isinstance(sharded, ShardedZarrSaveResult)
        assert sharded.cube is cube
        assert sharded.format == "Zarr"
        assert sharded.options is plain.options
        assert sharded._parallelism == 3


def _run_job(tmp_path: Path, name: str, graph: dict, job_options: Optional[dict] = None) -> dict:
    job_dir = ensure_dir(tmp_path / name)
    metadata_file = job_dir / "metadata.json"
    run_job(
        {"process_graph": copy.deepcopy(graph), "job_options": job_options or {}},
        output_file=job_dir / "out.zarr",
        metadata_file=metadata_file,
        api_version="1.0.0",
        job_dir=job_dir,
        dependencies={},
        user_id="jenkins",
    )
    return json.loads(metadata_file.read_text())


def _zarr_asset_path(metadata: dict) -> Path:
    assets = metadata["assets"]
    assert len(assets) == 1
    asset = next(iter(assets.values()))
    assert asset["type"] == "application/vnd+zarr"
    return Path(asset["href"])


def _zarr_files(path: Path) -> dict:
    """Contents of all files of a Zarr store, by relative path"""
    return {str(p.relative_to(path)): p.read_bytes() for p in sorted(path.rglob("*")) if p.is_file()}


def _zarr_arrays(path: Path) -> dict:
    """Data of all arrays of a Zarr store, by name"""
    group = zarr.open_group(path, mode="r")
    return {name: array[...] for name, array in group.arrays()}


def _assert_same_zarr_data(actual: Path, expected: Path):
    actual_arrays = _zarr_arrays(actual)
    expected_arrays = _zarr_arrays(expected)
    assert actual_arrays.keys() == expected_arrays.keys()
    for name, expected_data in expected_arrays.items():
        np.testing.assert_array_equal(actual_arrays[name], expected_data, err_msg=name)


def _assert_same_zarr_store(actual: Path, expected: Path):
    """Compare Zarr v3 store layout (file set), metadata JSON, and decoded array values.

    Binary shard files are compared via decoded values rather than raw bytes because
    zarr-java's sharding_indexed codec encodes inner chunks in parallel, so inner chunk
    ordering inside a shard file can vary between writes.
    """
    actual_files = _zarr_files(actual)
    expected_files = _zarr_files(expected)
    assert actual_files.keys() == expected_files.keys()
    for rel in expected_files:
        if rel.endswith("zarr.json"):
            assert json.loads(actual_files[rel]) == json.loads(expected_files[rel]), rel
    _assert_same_zarr_data(actual, expected)


@pytest.mark.parametrize(
    ["bbox", "temporal_extent", "shard_size", "chunk_size", "expected_shards"],
    [
        ({"west": 0.0, "south": 0.0, "east": 4.0, "north": 4.0}, None, {"x": 32, "y": 32}, None, 4),
        ({"west": 0.0, "south": 0.0, "east": 4.0, "north": 4.0}, None, {"x": 16, "y": 16}, None, 16),
        # shards at the border are smaller
        ({"west": 0.0, "south": 0.0, "east": 5.0, "north": 3.0}, None, {"x": 32, "y": 32}, None, 6),
        # rectangular shards with custom inner chunks and temporal shard_size > 1
        (
            {"west": 0.0, "south": 0.0, "east": 4.0, "north": 4.0},
            ["2021-01-05", "2021-01-25"],
            {"t": 2, "x": 64, "y": 32},
            {"t": 1, "x": 8, "y": 8},
            2,
        ),
    ],
)
def test_sharded_zarr_is_equal_to_unsharded_zarr(
    tmp_path, caplog, bbox, temporal_extent, shard_size, chunk_size, expected_shards
):
    caplog.set_level("INFO")
    graph = _graph(bbox=bbox, temporal_extent=temporal_extent, shard_size=shard_size, chunk_size=chunk_size)

    start = time.time()
    unsharded = _run_job(tmp_path, "unsharded", graph)
    unsharded_seconds = time.time() - start
    start = time.time()
    sharded = _run_job(tmp_path, "sharded", graph, job_options={"sharding": True, "shard-parallelism": 2})
    sharded_seconds = time.time() - start
    print(f"{expected_shards} shards: sharded {sharded_seconds:.1f}s, unsharded {unsharded_seconds:.1f}s")
    assert "computing ShardPlan" in caplog.text
    assert f"in {expected_shards} shards" in caplog.text
    assert re.search(rf"{expected_shards} shards, \d+ tiles written in", caplog.text)

    sharded_path = _zarr_asset_path(sharded)
    unsharded_path = _zarr_asset_path(unsharded)
    assert sharded_path != unsharded_path

    sharded_arrays = _zarr_arrays(sharded_path)
    assert {"Longitude", "Latitude", "Day"} <= sharded_arrays.keys()
    assert any(not np.isnan(a).all() for a in sharded_arrays.values())
    _assert_same_zarr_store(sharded_path, unsharded_path)

    group = zarr.open_group(sharded_path, mode="r")
    lon = group["Longitude"]
    assert lon.shards == (shard_size.get("t", 1), shard_size["y"], shard_size["x"])
    if chunk_size is not None:
        assert lon.chunks == (chunk_size["t"], chunk_size["y"], chunk_size["x"])

    assert sharded["start_datetime"] == unsharded["start_datetime"]
    assert sharded["end_datetime"] == unsharded["end_datetime"]
    assert sharded["bbox"] == unsharded["bbox"]


def test_no_sharding_by_default(tmp_path, caplog):
    caplog.set_level("INFO")
    metadata = _run_job(tmp_path, "default", _graph())
    assert _zarr_asset_path(metadata).exists()
    assert "shards" not in caplog.text


@pytest.mark.parametrize(
    ["graph", "expected_log"],
    [
        (_graph(format="GTiff"), "format 'GTiff' is not supported"),
        (
            _graph(bbox={"west": 0.0, "south": 0.0, "east": 4.0, "north": 4.0}, shard_size={"x": 256, "y": 256}),
            "fits in a single shard",
        ),
    ],
)
def test_falls_back_to_unsharded(tmp_path, caplog, graph, expected_log):
    caplog.set_level("WARNING")
    metadata = _run_job(tmp_path, "fallback", graph, job_options={"sharding": True})
    assert expected_log in caplog.text
    assert metadata["assets"]


def test_shard_size_that_is_not_a_multiple_of_the_tile_size_falls_back(tmp_path, caplog):
    caplog.set_level("WARNING")
    job_options = {"sharding": True, "shard-parallelism": 2}
    metadata = _run_job(
        tmp_path,
        "fallback",
        _graph(shard_size={"x": 24, "y": 24}, chunk_size={"x": 8, "y": 8}),
        job_options=job_options,
    )
    assert "not a multiple of the tile size" in caplog.text
    assert _zarr_asset_path(metadata).exists()


def test_planning_error_converted_by_pyspark_falls_back(tmp_path, caplog, monkeypatch):
    # pyspark converts JVM exceptions once a SparkSession was created in the process (e.g. by other tests)
    plan_shards = GeopysparkDataCube.plan_shards

    def converting_plan_shards(self, shard_size, shard_size_x=None, **kwargs):
        try:
            return plan_shards(self, shard_size, shard_size_x, **kwargs)
        except Py4JJavaError as e:
            raise convert_exception(e.java_exception) from None

    monkeypatch.setattr(GeopysparkDataCube, "plan_shards", converting_plan_shards)
    caplog.set_level("WARNING")
    job_options = {"sharding": True, "shard-parallelism": 2}
    metadata = _run_job(
        tmp_path,
        "fallback",
        _graph(shard_size={"x": 24, "y": 24}, chunk_size={"x": 8, "y": 8}),
        job_options=job_options,
    )
    assert "not a multiple of the tile size 16x16" in caplog.text
    assert "JVM stacktrace" not in caplog.text
    assert _zarr_asset_path(metadata).exists()


def test_shard_size_defaults_to_backend_config(tmp_path, caplog):
    caplog.set_level("INFO")
    with gps_config_overrides(default_shard_size=32):
        _run_job(tmp_path, "sharded", _graph(), job_options={"sharding": True})
    assert "in 4 shards" in caplog.text


@pytest.mark.parametrize("shard_size", [0, -32, "32", 32.5, True, {"x": 0}, {"x": -32}, {"x": 32.5}, {"x": True}])
def test_invalid_shard_size_format_option(shard_size):
    with pytest.raises(OpenEOApiException, match="shard_size"):
        SaveResultFormatOptions.parse("Zarr", {"shard_size": shard_size}, has_temporal_dimension=True)


def test_shard_size_format_option():
    options = SaveResultFormatOptions.parse("Zarr", {"shard_size": {"x": 512, "y": 512}}, has_temporal_dimension=True)
    assert options.shard_size == {"x": 512, "y": 512}
    assert SaveResultFormatOptions.parse("Zarr", {}, has_temporal_dimension=True).shard_size is None


@pytest.mark.parametrize(
    ["extent", "expected_log"],
    [
        # whole chunks (of 1 degree): shards are computed from a bbox that is intersected with the extent of the shard
        ({"west": 1.0, "south": 1.0, "east": 5.0, "north": 4.0}, "in 4 shards"),
        # chunks at the border are partial (pixel-aligned, not tile-aligned): still computed shard by shard
        ({"west": 0.5, "south": 0.7, "east": 4.4, "north": 4.3}, "in 4 shards"),
    ],
)
def test_filter_bbox(tmp_path, caplog, extent, expected_log):
    caplog.set_level("INFO")
    filter_bbox = {"process_id": "filter_bbox", "arguments": {"data": {"from_node": "lc"}, "extent": extent}}
    graph = _graph(
        bbox={"west": 0.0, "south": 0.0, "east": 6.0, "north": 6.0},
        extra_nodes={"fb": filter_bbox},
        data_node="fb",
        shard_size={"x": 32, "y": 32},
    )
    unsharded = _run_job(tmp_path, "unsharded", graph)
    sharded = _run_job(tmp_path, "sharded", graph, job_options={"sharding": True, "shard-parallelism": 2})
    assert expected_log in caplog.text

    sharded_path = _zarr_asset_path(sharded)
    unsharded_path = _zarr_asset_path(unsharded)
    assert sharded_path != unsharded_path
    _assert_same_zarr_store(sharded_path, unsharded_path)


def test_shard_failure_fails_the_job(tmp_path, monkeypatch):
    from openeogeotrellis.geopysparkdatacube import GeopysparkDataCube

    original = GeopysparkDataCube.save_zarr_shard

    def failing(self, zarr_file, plan, shard, **kwargs):
        if shard.index() == 2:
            raise RuntimeError("shard 2 failed")
        return original(self, zarr_file, plan, shard, **kwargs)

    monkeypatch.setattr(GeopysparkDataCube, "save_zarr_shard", failing)
    with pytest.raises(RuntimeError, match="shard 2 failed"):
        _run_job(
            tmp_path,
            "failing",
            _graph(shard_size={"x": 16, "y": 16}),
            job_options={"sharding": True, "shard-parallelism": 1},
        )


def test_post_dry_run_called_once_across_shards(tmp_path, monkeypatch):
    from openeogeotrellis.backend import GeoPySparkBackendImplementation

    post_dry_run_calls = []
    original = GeoPySparkBackendImplementation.post_dry_run

    def spy_post_dry_run(self, *args, **kwargs):
        post_dry_run_calls.append(kwargs.get("source_constraints"))
        return original(self, *args, **kwargs)

    monkeypatch.setattr(GeoPySparkBackendImplementation, "post_dry_run", spy_post_dry_run)

    graph = _graph(shard_size={"x": 32, "y": 32})
    unsharded = _run_job(tmp_path, "unsharded", graph)
    post_dry_run_calls.clear()

    sharded = _run_job(tmp_path, "sharded", graph, job_options={"sharding": True, "shard-parallelism": 2})
    assert len(post_dry_run_calls) == 1
    _assert_same_zarr_store(_zarr_asset_path(sharded), _zarr_asset_path(unsharded))


def test_fallback_re_evaluates_whole_output_and_reuses_post_dry_run(tmp_path, monkeypatch):
    from openeogeotrellis.backend import GeoPySparkBackendImplementation
    from openeogeotrellis.layercatalog import GeoPySparkLayerCatalog

    seen_shards = []
    orig_load = GeoPySparkLayerCatalog.load_collection

    def spy_load(self, collection_id, load_params, env, *args, **kwargs):
        seen_shards.append(env.get("shard"))
        return orig_load(self, collection_id, load_params, env, *args, **kwargs)

    post_dry_run_calls = 0
    orig_post_dry_run = GeoPySparkBackendImplementation.post_dry_run

    def spy_post_dry_run(self, *args, **kwargs):
        nonlocal post_dry_run_calls
        post_dry_run_calls += 1
        return orig_post_dry_run(self, *args, **kwargs)

    monkeypatch.setattr(GeoPySparkLayerCatalog, "load_collection", spy_load)
    monkeypatch.setattr(GeoPySparkBackendImplementation, "post_dry_run", spy_post_dry_run)

    # shard_size=64x64 fits in 1 shard -> triggers _write_unsharded fallback
    graph = _graph(shard_size={"x": 64, "y": 64})
    unsharded = _run_job(tmp_path, "unsharded", graph)
    seen_shards.clear()
    post_dry_run_calls = 0

    fallback = _run_job(tmp_path, "fallback", graph, job_options={"sharding": True, "shard-parallelism": 2})
    assert post_dry_run_calls == 1
    assert seen_shards == [Shard.planning(), Shard.whole_output()]
    _assert_same_zarr_store(_zarr_asset_path(fallback), _zarr_asset_path(unsharded))


def test_load_stac_metadata_only_uses_empty_datacube_seq(monkeypatch):
    import datetime as dt
    from unittest.mock import MagicMock
    import pystac
    from openeo_driver.backend import LoadParameters
    from openeo_driver.utils import EvalEnv
    from openeogeotrellis import load_stac as load_stac_mod
    from openeogeotrellis.constants import EVAL_ENV_KEY
    from openeogeotrellis.stac.asset_table import AssetTable, ResolutionTracker
    from openeogeotrellis.stac.item_collection import ItemCollection, StacSource

    dummy_item = pystac.Item(
        id="item-1",
        geometry={
            "type": "Polygon",
            "coordinates": [[[2.5, 49.5], [3.0, 49.5], [3.0, 50.0], [2.5, 50.0], [2.5, 49.5]]],
        },
        bbox=[2.5, 49.5, 3.0, 50.0],
        datetime=dt.datetime(2024, 6, 25, tzinfo=dt.timezone.utc),
        properties={},
    )
    monkeypatch.setattr(
        load_stac_mod,
        "construct_item_collection",
        lambda **kwargs: StacSource(
            item_collection=ItemCollection([dummy_item]),
            collection_summary={},
            band_names=["B04"],
            netcdf_with_time_dimension=False,
        ),
    )
    tracker = ResolutionTracker()
    tracker.track(key="B04", epsg=32631, res=(10.0, 10.0))
    monkeypatch.setattr(
        load_stac_mod,
        "build_asset_table",
        lambda **kwargs: AssetTable(
            items=[],
            resolution_tracker=tracker,
            observed_epsgs={32631},
            stac_bbox=None,
            opensearch_link_titles_map={"B04": "B04"},
            asset_band_names=["B04"],
            collected_link_band_names={"B04"},
        ),
    )
    opensearch_spy = MagicMock(side_effect=AssertionError("build_opensearch_features must not be called in planning"))
    monkeypatch.setattr(load_stac_mod, "build_opensearch_features", opensearch_spy)

    env = EvalEnv(
        {
            EVAL_ENV_KEY.PYRAMID_LEVELS: "highest",
            EVAL_ENV_KEY.SHARD: Shard.planning(),
            EVAL_ENV_KEY.GLOBAL_EXTENT: load_stac_mod.BoundingBox(
                west=468000.0, south=5483280.0, east=500000.0, north=5515280.0, crs="EPSG:32631"
            ),
        }
    )
    load_params = LoadParameters(
        spatial_extent={
            "west": 470000.0,
            "south": 5484000.0,
            "east": 490000.0,
            "north": 5504000.0,
            "crs": "EPSG:32631",
        },
        temporal_extent=("2024-06-20", "2024-07-05"),
        bands=["B04"],
    )

    cube = load_stac_mod.load_stac(url="https://example.test/stac", load_params=load_params, env=env)
    assert opensearch_spy.call_count == 0
    assert cube.get_max_level().srdd.rdd().isEmpty()

    plan = cube.plan_shards(1024, 1024, strict_cropping=True)
    assert plan.epsg() == 32631
    assert plan.aligned()
    assert plan.shardCount() == 4
    assert plan.rows() == 2000
    assert plan.cols() == 2000


def test_empty_leader_and_follower_shards_are_skipped(tmp_path, caplog, monkeypatch):
    from openeogeotrellis.layercatalog import GeoPySparkLayerCatalog
    from openeogeotrellis.load_stac import NoDataAvailableException

    orig_load = GeoPySparkLayerCatalog.load_collection

    def load_with_empty_shards(self, collection_id, load_params, env, *args, **kwargs):
        shard = env.get("shard")
        if shard is not None and shard.bbox is not None and shard.index in (0, 2):
            raise NoDataAvailableException(message=f"No data for shard {shard.index}")
        return orig_load(self, collection_id, load_params, env, *args, **kwargs)

    monkeypatch.setattr(GeoPySparkLayerCatalog, "load_collection", load_with_empty_shards)
    caplog.set_level("INFO")

    graph = _graph(shard_size={"x": 32, "y": 32})
    sharded = _run_job(tmp_path, "sharded_empty", graph, job_options={"sharding": True, "shard-parallelism": 2})

    assert "shard 1/4 has no data, skipping" in caplog.text
    assert "shard 3/4 has no data, skipping" in caplog.text

    arrays = _zarr_arrays(_zarr_asset_path(sharded))
    lon = arrays["Longitude"]
    # 4 shards of 32x32 over 64x64: shard 0 (top-left) and shard 2 (bottom-left) are skipped (all NaN),
    # shard 1 (top-right) and shard 3 (bottom-right) have valid data.
    assert np.isnan(lon[:, :32, :32]).all()
    assert np.isnan(lon[:, 32:, :32]).all()
    assert not np.isnan(lon[:, :32, 32:]).all()
    assert not np.isnan(lon[:, 32:, 32:]).all()


def test_all_shards_no_data_raises_no_data_available(tmp_path, monkeypatch):
    from openeogeotrellis.layercatalog import GeoPySparkLayerCatalog
    from openeogeotrellis.load_stac import NoDataAvailableException

    orig_load = GeoPySparkLayerCatalog.load_collection

    def load_all_empty(self, collection_id, load_params, env, *args, **kwargs):
        shard = env.get("shard")
        if shard is not None and shard.bbox is not None:
            raise NoDataAvailableException(message=f"No data for shard {shard.index}")
        return orig_load(self, collection_id, load_params, env, *args, **kwargs)

    monkeypatch.setattr(GeoPySparkLayerCatalog, "load_collection", load_all_empty)

    with pytest.raises(OpenEOApiException, match="the output has no data") as exc_info:
        _run_job(
            tmp_path,
            "all_empty",
            _graph(shard_size={"x": 32, "y": 32}),
            job_options={"sharding": True, "shard-parallelism": 2},
        )
    assert exc_info.value.code == "NoDataAvailable"


def test_non_no_data_api_exception_in_shard_fails_the_job(tmp_path, monkeypatch):
    from openeogeotrellis.layercatalog import GeoPySparkLayerCatalog

    orig_load = GeoPySparkLayerCatalog.load_collection

    def load_failing_shard(self, collection_id, load_params, env, *args, **kwargs):
        shard = env.get("shard")
        if shard is not None and shard.bbox is not None and shard.index == 2:
            raise OpenEOApiException(status_code=500, code="Internal", message="transient catalog failure")
        return orig_load(self, collection_id, load_params, env, *args, **kwargs)

    monkeypatch.setattr(GeoPySparkLayerCatalog, "load_collection", load_failing_shard)

    with pytest.raises(OpenEOApiException, match="transient catalog failure") as exc_info:
        _run_job(
            tmp_path,
            "failing_api",
            _graph(shard_size={"x": 32, "y": 32}),
            job_options={"sharding": True, "shard-parallelism": 2},
        )
    assert exc_info.value.code == "Internal"


@pytest.mark.parametrize(
    ["save_filename", "filename_prefix", "expected"],
    [
        ("s3://my-bucket/batch_jobs/j-1/out", None, "s3://my-bucket/batch_jobs/j-1/out.zarr"),
        ("s3://my-bucket/batch_jobs/j-1/out", "europe_s2", "s3://my-bucket/batch_jobs/j-1/europe_s2.zarr"),
        ("s3://my-bucket/batch_jobs/j-1/out.zarr", "europe_s2", "s3://my-bucket/batch_jobs/j-1/europe_s2.zarr"),
        ("/batch_jobs/j-1/out", "europe_s2", "/batch_jobs/j-1/europe_s2.zarr"),
    ],
)
def test_zarr_path_preserves_s3_uri(save_filename, filename_prefix, expected):
    assert GeopysparkDataCube.zarr_path(save_filename, filename_prefix) == expected


def test_sharded_zarr_writes_to_s3_job_bucket_when_not_zipped(tmp_path, monkeypatch):
    from openeogeotrellis.deploy.batch_job import GeoPySparkJobResultsHooks
    from openeogeotrellis.utils import get_jvm

    seen_shard_paths = []
    seen_finalize_paths = []
    orig_save_shard = GeopysparkDataCube.save_zarr_shard
    local_backing = tmp_path / "s3_backing" / "my_zarr.zarr"
    local_backing.parent.mkdir(parents=True, exist_ok=True)

    def spy_save_shard(self, zarr_file, plan, shard, **kwargs):
        seen_shard_paths.append(zarr_file)
        return orig_save_shard(self, str(local_backing), plan, shard, **kwargs)

    zarr_writer = get_jvm().org.openeo.geotrellis.zarr.ZarrWriter
    orig_finalize = zarr_writer.finalizeZarr

    class _FakeZarrWriter:
        def finalizeZarr(self, zarr_file, leader):
            seen_finalize_paths.append(zarr_file)
            return orig_finalize(str(local_backing), leader)

    orig_prepare = GeoPySparkJobResultsHooks.prepare_result_options

    def fake_prepare(self, result):
        orig_prepare(self, result)
        result.options["use_s3proxy"] = True
        result.options["s3_bucket"] = "test-bucket"

    monkeypatch.setattr(GeopysparkDataCube, "save_zarr_shard", spy_save_shard)
    monkeypatch.setattr(GeoPySparkJobResultsHooks, "prepare_result_options", fake_prepare)
    import openeogeotrellis.zarr_sharding as zarr_sharding_mod

    orig_get_jvm = zarr_sharding_mod.get_jvm

    class _FakeJvm:
        class org:
            class openeo:
                class geotrellis:
                    class zarr:
                        ZarrWriter = _FakeZarrWriter()

    monkeypatch.setattr(zarr_sharding_mod, "get_jvm", lambda: _FakeJvm())

    graph = _graph(shard_size={"x": 32, "y": 32})
    graph["save"]["arguments"]["options"]["filename_prefix"] = "my_zarr"
    metadata = _run_job(tmp_path, "s3_sharded", graph, job_options={"sharding": True, "shard-parallelism": 2})

    expected_s3 = f"s3://test-bucket/{str(tmp_path / 's3_sharded').lstrip('/')}/my_zarr.zarr"
    assert len(seen_shard_paths) == 4
    assert all(p == expected_s3 for p in seen_shard_paths)
    assert seen_finalize_paths == [expected_s3]
    assets = list(metadata["assets"].values())
    assert len(assets) == 1
    assert assets[0]["href"] == expected_s3
    assert assets[0]["type"] == "application/vnd+zarr"
    assert orig_get_jvm is not None


def test_sharded_zarr_to_zip_with_s3_job_bucket_falls_back_to_unsharded(tmp_path, caplog, monkeypatch):
    from openeogeotrellis.deploy.batch_job import GeoPySparkJobResultsHooks

    orig_prepare = GeoPySparkJobResultsHooks.prepare_result_options

    def fake_prepare(self, result):
        orig_prepare(self, result)
        result.options["use_s3proxy"] = True
        result.options["s3_bucket"] = "test-bucket"

    monkeypatch.setattr(GeoPySparkJobResultsHooks, "prepare_result_options", fake_prepare)
    caplog.set_level("WARNING")

    graph = _graph(shard_size={"x": 32, "y": 32})
    graph["save"]["arguments"]["options"]["to_zip"] = True
    metadata = _run_job(tmp_path, "s3_zip_fallback", graph, job_options={"sharding": True, "shard-parallelism": 2})

    assert "writing to the S3 job bucket is not supported" in caplog.text
    assets = list(metadata["assets"].values())
    assert len(assets) == 1
    assert assets[0]["href"].endswith(".zarr.zip")
    assert Path(assets[0]["href"]).exists()


def test_raster_metadata_skips_s3_zarr_prefix(tmp_path):
    from openeogeotrellis.job_results.raster_metadata import _get_metadata_callback

    def fail_localize(href, job_dir):
        raise AssertionError(f"localize_asset must not be called for S3 zarr prefix: {href}")

    res = _get_metadata_callback(
        asset_md={
            "href": "s3://test-bucket/batch_jobs/j-1/europe.zarr",
            "roles": ["data"],
            "type": "application/vnd+zarr",
        },
        job_dir=tmp_path,
        asset_key="europe",
        job_id="j-1",
        gdalinfo_from_file=False,
        gdalinfo_use_subprocess=False,
        localize_asset=fail_localize,
    )
    assert res is None


def test_zarr_to_zip_on_non_fuse_kube_uploads_zip_to_s3_and_cleans_staging(tmp_path, monkeypatch):
    import zipfile
    from openeogeotrellis.deploy.batch_job import GeoPySparkJobResultsHooks
    from openeogeotrellis.testing import gps_config_overrides

    s3_objects = {}
    seen_write_paths = []

    class _FakePaginator:
        def paginate(self, Bucket, Prefix):
            keys = sorted(k for (b, k) in s3_objects if b == Bucket and k.startswith(Prefix))
            yield {"Contents": [{"Key": k} for k in keys]} if keys else {}

    class _FakeS3Client:
        def get_paginator(self, name):
            assert name == "list_objects_v2"
            return _FakePaginator()

        def download_file(self, bucket, key, filename):
            Path(filename).write_bytes(s3_objects[(bucket, key)])

        def upload_file(self, filename, bucket, key):
            s3_objects[(bucket, key)] = Path(filename).read_bytes()

        def delete_objects(self, Bucket, Delete):
            for entry in Delete["Objects"]:
                s3_objects.pop((Bucket, entry["Key"]), None)

    fake_s3 = _FakeS3Client()
    orig_save_executors = GeopysparkDataCube._save_zarr_executors

    def spy_save_executors(self, layer, path, zarr_options):
        seen_write_paths.append(path)
        bucket, prefix = GeopysparkDataCube._split_s3_uri(path)
        local_stage = tmp_path / "exec_stage" / "store.zarr"
        local_stage.parent.mkdir(parents=True, exist_ok=True)
        java_item = orig_save_executors(self, layer, str(local_stage), zarr_options)
        for f in local_stage.rglob("*"):
            if f.is_file():
                rel = f.relative_to(local_stage).as_posix()
                s3_objects[(bucket, f"{prefix.rstrip('/')}/{rel}")] = f.read_bytes()
        return java_item

    orig_prepare = GeoPySparkJobResultsHooks.prepare_result_options

    def fake_prepare(self, result):
        orig_prepare(self, result)
        result.options["use_s3proxy"] = True
        result.options["s3_bucket"] = "test-bucket"
        result.options["s3_client"] = fake_s3

    monkeypatch.setattr(GeopysparkDataCube, "_save_zarr_executors", spy_save_executors)
    monkeypatch.setattr(GeoPySparkJobResultsHooks, "prepare_result_options", fake_prepare)
    monkeypatch.setenv("KUBE", "true")
    monkeypatch.setattr(GeoPySparkJobResultsHooks, "publish_metadata_file", lambda self, metadata_file: None)

    graph = _graph(shard_size={"x": 32, "y": 32})
    graph["save"]["arguments"]["options"]["to_zip"] = True
    graph["save"]["arguments"]["options"]["filename_prefix"] = "my_zarr"
    with gps_config_overrides(fuse_mount_batchjob_s3_bucket=False):
        metadata = _run_job(tmp_path, "non_fuse_zip", graph, job_options={"sharding": False})

    assert len(seen_write_paths) == 1
    assert seen_write_paths[0].startswith("s3://test-bucket/")
    assert "_tmp_" in seen_write_paths[0]

    expected_key = f"{str(tmp_path / 'non_fuse_zip').lstrip('/')}/my_zarr.zarr.zip"
    expected_href = f"s3://test-bucket/{expected_key}"
    assets = list(metadata["assets"].values())
    assert len(assets) == 1
    assert assets[0]["href"] == expected_href
    assert assets[0]["type"] == "application/zip"

    # Staging objects must be cleaned up, leaving only the uploaded zip
    assert list(s3_objects.keys()) == [("test-bucket", expected_key)]
    zip_path = tmp_path / "downloaded.zip"
    zip_path.write_bytes(s3_objects[("test-bucket", expected_key)])
    with zipfile.ZipFile(zip_path) as zf:
        names = set(zf.namelist())
        assert "zarr.json" in names
        assert "Longitude/zarr.json" in names


def test_order_shards_z_order():
    from openeogeotrellis.sharding import _order_shards_z_order

    class _FakeBounds:
        def __init__(self, row_min, col_min):
            self._row = row_min
            self._col = col_min

        def rowMin(self):
            return self._row

        def colMin(self):
            return self._col

    class _FakeShard:
        def __init__(self, idx, row, col):
            self._idx = idx
            self._bounds = _FakeBounds(row * 2, col * 2)

        def index(self):
            return self._idx

        def tileBounds(self):
            return self._bounds

    class _FakeList:
        def __init__(self, items):
            self._items = items

        def get(self, i):
            return self._items[i]

    class _FakePlan:
        def __init__(self, items):
            self._items = items

        def shardCount(self):
            return len(self._items)

        def shards(self):
            return _FakeList(self._items)

        def shardRows(self):
            return 32

        def shardCols(self):
            return 32

        def tileRows(self):
            return 16

        def tileCols(self):
            return 16

    # 4x4 grid in row-major order: indices 0..15
    items = [_FakeShard(r * 4 + c, r, c) for r in range(4) for c in range(4)]
    ordered = _order_shards_z_order(_FakePlan(items))
    # First 4 shards form the top-left 2x2 block: (0,0), (0,1), (1,0), (1,1)
    assert [s.index() for s in ordered] == [0, 1, 4, 5, 2, 3, 6, 7, 8, 9, 12, 13, 10, 11, 14, 15]
