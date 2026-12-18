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
from py4j.protocol import Py4JJavaError
from pyspark.errors.exceptions.captured import convert_exception

from openeogeotrellis.deploy.batch_job import run_job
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

    @pytest.mark.parametrize("process_id", ["filter_spatial", "aggregate_spatial", "mask_polygon"])
    def test_process_that_needs_geometries(self, process_id):
        graph = _graph(
            extra_nodes={process_id: {"process_id": process_id, "arguments": {"data": {"from_node": "lc"}}}},
            data_node=process_id,
        )
        assert f"process {process_id!r}" in ineligibility_reason(graph)

    def test_eligible_focal_and_mask_and_merge_processes(self):
        graph = _graph(
            extra_nodes={
                "kernel": {
                    "process_id": "apply_kernel",
                    "arguments": {"data": {"from_node": "lc"}, "kernel": [[0, 1, 0], [1, 1, 1], [0, 1, 0]]},
                },
                "masked": {
                    "process_id": "mask",
                    "arguments": {"data": {"from_node": "kernel"}, "mask": {"from_node": "lc"}},
                },
                "merged": {
                    "process_id": "merge_cubes",
                    "arguments": {"cube1": {"from_node": "masked"}, "cube2": {"from_node": "lc"}},
                },
            },
            data_node="merged",
        )
        assert ineligibility_reason(graph) is None

    def test_apply_neighborhood_eligibility(self):
        valid_size = [
            {"dimension": "x", "value": 16, "unit": "px"},
            {"dimension": "y", "value": 16, "unit": "px"},
            {"dimension": "t", "value": "P1D"},
        ]
        valid_overlap = [
            {"dimension": "x", "value": 2, "unit": "px"},
            {"dimension": "y", "value": 2, "unit": "px"},
        ]
        udf_cb = {
            "process_graph": {
                "udf": {
                    "process_id": "run_udf",
                    "arguments": {
                        "data": {"from_parameter": "data"},
                        "udf": "def apply_datacube(c, ctx): return c",
                        "runtime": "Python",
                    },
                    "result": True,
                }
            }
        }
        eligible = _graph(
            extra_nodes={
                "nb": {
                    "process_id": "apply_neighborhood",
                    "arguments": {
                        "data": {"from_node": "lc"},
                        "size": valid_size,
                        "overlap": valid_overlap,
                        "process": udf_cb,
                    },
                }
            },
            data_node="nb",
        )
        assert ineligibility_reason(eligible) is None

        # Global spatial size (null) must remain ineligible
        global_x = _graph(
            extra_nodes={
                "nb": {
                    "process_id": "apply_neighborhood",
                    "arguments": {
                        "data": {"from_node": "lc"},
                        "size": [
                            {"dimension": "x", "value": None, "unit": "px"},
                            {"dimension": "y", "value": 16, "unit": "px"},
                        ],
                        "process": udf_cb,
                    },
                }
            },
            data_node="nb",
        )
        assert "positive numeric size" in ineligibility_reason(global_x)

    def test_resample_spatial_eligibility(self):
        # Directly on load_collection (pushdown-safe): eligible
        pushed_down = _graph(
            extra_nodes={
                "rs": {
                    "process_id": "resample_spatial",
                    "arguments": {
                        "data": {"from_node": "lc"},
                        "projection": 3857,
                        "resolution": 100,
                        "method": "bilinear",
                    },
                }
            },
            data_node="rs",
        )
        assert ineligibility_reason(pushed_down) is None

        # Geocode method: ineligible
        geocode = _graph(
            extra_nodes={
                "rs": {
                    "process_id": "resample_spatial",
                    "arguments": {
                        "data": {"from_node": "lc"},
                        "projection": 3857,
                        "resolution": 100,
                        "method": "geocode",
                    },
                }
            },
            data_node="rs",
        )
        assert "geocode" in ineligibility_reason(geocode)

        # Mid-graph reprojection after apply (pushdown blocked): ineligible
        mid_graph = _graph(
            extra_nodes={
                "ap": {
                    "process_id": "apply",
                    "arguments": {
                        "data": {"from_node": "lc"},
                        "process": {
                            "process_graph": {
                                "abs": {
                                    "process_id": "absolute",
                                    "arguments": {"x": {"from_parameter": "x"}},
                                    "result": True,
                                }
                            }
                        },
                    },
                },
                "rs": {
                    "process_id": "resample_spatial",
                    "arguments": {"data": {"from_node": "ap"}, "projection": 3857, "resolution": 100},
                },
            },
            data_node="rs",
        )
        assert "pushed down" in ineligibility_reason(mid_graph)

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

    def test_restrict_load_params_expands_by_halo_and_clamps_to_output_bbox(self):
        load_params = LoadParameters(
            spatial_extent={"west": 0.0, "south": 0.0, "east": 4.0, "north": 4.0, "crs": "EPSG:4326"},
            pixel_buffer=(1.5, 1.5),
        )
        # Top-left shard (0, 2, 2, 4) inside output (0, 0, 4, 4), cell size 1/16 deg -> ceil(1.5) = 2 px = 0.125 deg
        shard = Shard(
            index=0,
            count=4,
            bbox=(0.0, 2.0, 2.0, 4.0),
            epsg=4326,
            output_bbox=(0.0, 0.0, 4.0, 4.0),
            cell_size=(1.0 / 16.0, 1.0 / 16.0),
        )
        restricted = shard.restrict_load_params(load_params)
        assert restricted.spatial_extent == {
            "west": 0.0,  # clamped to output_bbox west
            "south": 1.875,  # expanded into southern neighbor shard
            "east": 2.125,  # expanded into eastern neighbor shard
            "north": 4.0,  # clamped to output_bbox north
            "crs": "EPSG:4326",
        }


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
        assert calls == [(Shard.whole_output(), evaluation.tracer)]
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
        # rectangular shards with custom inner chunks
        (
            {"west": 0.0, "south": 0.0, "east": 4.0, "north": 4.0},
            None,
            {"x": 64, "y": 32},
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
        # chunks at the border are partial: the output grid can not be shared by shards
        ({"west": 0.5, "south": 0.7, "east": 4.4, "north": 4.3}, "output grid can not be shared by shards"),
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
            job_options={"sharding": True, "shard-parallelism": 1, "shard-retries": 0},
        )
    assert not (tmp_path / "failing" / "out.zarr").exists()


def test_sharded_zarr_with_disjoint_dates_across_shards(tmp_path, monkeypatch):
    """Shards covering disjoint subsets of timestamps (plus an empty shard) assemble into one sorted global time axis."""
    # TestCollection-LonLat16x16 generates days 5, 15, 25 -> 3 dates across 4 shards (2x2 of 32 px on 64x64)
    graph = _graph(
        bbox={"west": 0.0, "south": 0.0, "east": 4.0, "north": 4.0},
        shard_size={"x": 32, "y": 32},
    )
    graph["lc"]["arguments"]["temporal_extent"] = ["2021-01-01", "2021-01-28"]

    # Shard 0: day 5 only; shard 1: day 15 & 25; shard 2: empty; shard 3: day 25 only
    shard_temporal_filter = {
        0: ("2021-01-01", "2021-01-10"),
        1: ("2021-01-10", "2021-01-28"),
        3: ("2021-01-20", "2021-01-28"),
    }

    original_save = GeopysparkDataCube.save_zarr_shard

    def filtered_save(self, zarr_file, plan, shard, *, reference=None, format_opts=None):
        idx = shard.index()
        if idx == 2:
            # Pass shard 2's cube against shard 0's bounds so ZarrWriter filters out all tiles (real empty shard)
            other_shard = plan.shards().get(0)
            return original_save(self, zarr_file, plan, other_shard, reference=reference, format_opts=format_opts)
        cube = self.filter_temporal(*shard_temporal_filter[idx])
        return original_save(cube, zarr_file, plan, shard, reference=reference, format_opts=format_opts)

    monkeypatch.setattr(GeopysparkDataCube, "save_zarr_shard", filtered_save)
    sharded = _run_job(tmp_path, "disjoint", graph, job_options={"sharding": True, "shard-parallelism": 2})
    sharded_path = _zarr_asset_path(sharded)
    assert not (sharded_path / ".shard_staging").exists()

    arrays = _zarr_arrays(sharded_path)
    time_ms = arrays["time"]
    assert list(time_ms) == sorted(set(time_ms))
    assert len(time_ms) == 3

    # Day band stores day-of-month (5, 15, 25). Check each shard quadrant got only its dates and NaN elsewhere:
    # Spatial layout is 64x64: shard 0 = top-left (y 0..32, x 0..32), shard 1 = top-right (y 0..32, x 32..64),
    # shard 2 = bottom-left (y 32..64, x 0..32), shard 3 = bottom-right (y 32..64, x 32..64)
    day = arrays["Day"]
    assert day.shape == (3, 64, 64)
    # Shard 0: only t=0 (day 5) populated
    assert np.all(day[0, :32, :32] == 5)
    assert np.isnan(day[1, :32, :32]).all()
    assert np.isnan(day[2, :32, :32]).all()
    # Shard 1: t=1 (day 15) and t=2 (day 25) populated
    assert np.isnan(day[0, :32, 32:]).all()
    assert np.all(day[1, :32, 32:] == 15)
    assert np.all(day[2, :32, 32:] == 25)
    # Shard 2: empty
    assert np.isnan(day[:, 32:, :32]).all()
    # Shard 3: only t=2 (day 25) populated
    assert np.isnan(day[0, 32:, 32:]).all()
    assert np.isnan(day[1, 32:, 32:]).all()
    assert np.all(day[2, 32:, 32:] == 25)


def test_sharded_zarr_staged_temporal_shard_size_falls_back(tmp_path, caplog):
    caplog.set_level("WARNING")
    graph = _graph(
        temporal_extent=["2021-01-05", "2021-01-25"],
        shard_size={"t": 2, "x": 32, "y": 32},
    )
    metadata = _run_job(tmp_path, "temporal_fallback", graph, job_options={"sharding": True, "shard-parallelism": 2})
    assert "requires a known global time axis" in caplog.text
    zarr_path = _zarr_asset_path(metadata)
    assert zarr_path.exists()
    group = zarr.open_group(zarr_path, mode="r")
    assert group["Longitude"].shards == (2, 32, 32)


def test_sharded_zarr_spatial_cube_equals_unsharded(tmp_path):
    reduce_t = {
        "process_id": "reduce_dimension",
        "arguments": {
            "data": {"from_node": "lc"},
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
    }
    graph = _graph(extra_nodes={"red": reduce_t}, data_node="red", shard_size={"x": 32, "y": 32})
    unsharded = _run_job(tmp_path, "unsharded_spatial", graph)
    sharded = _run_job(tmp_path, "sharded_spatial", graph, job_options={"sharding": True, "shard-parallelism": 2})

    sharded_path = _zarr_asset_path(sharded)
    unsharded_path = _zarr_asset_path(unsharded)
    assert "time" not in _zarr_arrays(sharded_path)
    _assert_same_zarr_store(sharded_path, unsharded_path)


def test_sharded_zarr_all_empty_shards_raises_no_data_and_cleans_up(tmp_path, monkeypatch):
    original_save = GeopysparkDataCube.save_zarr_shard

    def empty_save(self, zarr_file, plan, shard, *, reference=None, format_opts=None):
        # Pass each shard's cube against a disjoint shard's bounds so every shard writes 0 tiles
        disjoint_shard = plan.shards().get((shard.index() + 1) % plan.shardCount())
        return original_save(self, zarr_file, plan, disjoint_shard, reference=reference, format_opts=format_opts)

    monkeypatch.setattr(GeopysparkDataCube, "save_zarr_shard", empty_save)
    with pytest.raises(OpenEOApiException) as exc_info:
        _run_job(
            tmp_path,
            "all_empty",
            _graph(shard_size={"x": 32, "y": 32}),
            job_options={"sharding": True, "shard-parallelism": 2},
        )
    assert exc_info.value.code == "NoDataAvailable"
    assert not (tmp_path / "all_empty" / "out.zarr").exists()


def test_sharded_zarr_stac11_and_zip_parity(tmp_path):
    """Sharded Zarr output produces the same STAC 1.1 item metadata (bbox, geometry, datetimes, filename prefix, zip) as unsharded."""
    graph = _graph(shard_size={"x": 32, "y": 32})
    graph["save"]["arguments"]["options"]["to_zip"] = True

    unsharded = _run_job(tmp_path, "unsharded_stac11", graph, job_options={"stac-version": "1.1"})
    sharded = _run_job(
        tmp_path,
        "sharded_stac11",
        graph,
        job_options={"sharding": True, "shard-parallelism": 2, "stac-version": "1.1"},
    )

    assert sharded["bbox"] == unsharded["bbox"]
    assert sharded["geometry"] == unsharded["geometry"]
    assert sharded["start_datetime"] == unsharded["start_datetime"]
    assert sharded["end_datetime"] == unsharded["end_datetime"]

    assert len(sharded["items"]) == len(unsharded["items"]) == 1
    sharded_item = sharded["items"][0]
    unsharded_item = unsharded["items"][0]
    assert sharded_item["geometry"] == unsharded_item["geometry"]
    assert sharded_item["bbox"] == unsharded_item["bbox"]
    assert sharded_item["properties"] == unsharded_item["properties"]

    assert list(sharded_item["assets"].keys()) == list(unsharded_item["assets"].keys()) == ["openEO"]
    sharded_asset = sharded_item["assets"]["openEO"]
    unsharded_asset = unsharded_item["assets"]["openEO"]
    assert Path(sharded_asset["href"]).name == Path(unsharded_asset["href"]).name == "openEO_save.zarr.zip"
    assert Path(sharded_asset["href"]).exists()
    assert {k: v for k, v in sharded_asset.items() if k != "href"} == {
        k: v for k, v in unsharded_asset.items() if k != "href"
    }
    assert sharded_asset["type"] == "application/zip"


def test_sharded_derived_from_links_are_deduplicated(tmp_path, monkeypatch):
    """Input products registered across multiple shards appear only once in derived_from links."""
    from openeogeotrellis.utils import get_jvm

    jvm = get_jvm()
    tracker_cls = jvm.org.openeo.geotrelliscommon.BatchJobMetadataTracker
    tracker_cls.clearGlobalTracker()
    tracker_cls.setGlobalTracking(True)
    try:
        original_save = GeopysparkDataCube.save_zarr_shard

        def tracking_save(self, zarr_file, plan, shard, *, reference=None, format_opts=None):
            tracker = tracker_cls.tracker("")
            products = jvm.java.util.ArrayList()
            products.add(tracker_cls.ProductIdAndUrl("SHARED_PROD", "https://catalogue/SHARED_PROD"))
            products.add(
                tracker_cls.ProductIdAndUrl(
                    f"SHARD_{shard.index()}_PROD", f"https://catalogue/SHARD_{shard.index()}_PROD"
                )
            )
            tracker.addInputProductsWithUrls("TestCollection-LonLat16x16", products)
            return original_save(self, zarr_file, plan, shard, reference=reference, format_opts=format_opts)

        monkeypatch.setattr(GeopysparkDataCube, "save_zarr_shard", tracking_save)
        metadata = _run_job(
            tmp_path,
            "dedupe",
            _graph(shard_size={"x": 32, "y": 32}),
            job_options={"sharding": True, "shard-parallelism": 2},
        )
    finally:
        tracker_cls.clearGlobalTracker()
        tracker_cls.setGlobalTracking(False)

    derived_hrefs = [link["href"] for link in metadata.get("links", []) if link.get("rel") == "derived_from"]
    assert derived_hrefs.count("https://catalogue/SHARED_PROD") == 1
    assert set(derived_hrefs) == {
        "https://catalogue/SHARED_PROD",
        "https://catalogue/SHARD_0_PROD",
        "https://catalogue/SHARD_1_PROD",
        "https://catalogue/SHARD_2_PROD",
        "https://catalogue/SHARD_3_PROD",
    }


def test_zarr_path_preserves_s3_scheme_with_filename_prefix():
    assert (
        GeopysparkDataCube.zarr_path("s3://my-bucket/jobs/j1/out.zarr", filename_prefix="openEO_save")
        == "s3://my-bucket/jobs/j1/openEO_save.zarr"
    )
    assert (
        GeopysparkDataCube.zarr_path("s3://my-bucket/jobs/j1/out", filename_prefix="openEO_save")
        == "s3://my-bucket/jobs/j1/openEO_save.zarr"
    )


def test_sharded_zarr_s3_job_bucket_path_and_zip_fallback():
    from openeogeotrellis.job_results.items import SaveResultFormatOptions

    cube = GeopysparkDataCube.__new__(GeopysparkDataCube)
    plain = RasterCubeResult(
        cube,
        format="Zarr",
        options={
            "batch_mode": True,
            "use_s3proxy": True,
            "s3_bucket": "job-bucket",
            "prefix_filename_with_node_id": True,
            "to_zip": False,
        },
        pg_node_id="save1",
    )
    sharded = ShardedZarrSaveResult.from_result(plain, evaluate_shard=lambda s: plain, parallelism=2)
    format_opts = SaveResultFormatOptions.parse("Zarr", sharded.options, has_temporal_dimension=True)
    assert sharded._supports_job_bucket(format_opts) is True
    assert sharded._zarr_file("/jobs/j1/out.zarr", format_opts) == "s3://job-bucket/jobs/j1/openEO_save1.zarr"

    zip_opts = SaveResultFormatOptions.parse("Zarr", {**sharded.options, "to_zip": True}, has_temporal_dimension=True)
    assert sharded._supports_job_bucket(zip_opts) is False


def test_evaluate_sharded_shares_feature_cache_across_whole_output_and_shards():
    from openeogeotrellis.utils import get_jvm

    seen_shards = []

    def evaluate(shard, tracer):
        seen_shards.append(shard)
        cube = GeopysparkDataCube.__new__(GeopysparkDataCube)
        return RasterCubeResult(cube, format="Zarr", options={"to_zip": False})

    evaluation = evaluate_sharded(_graph(), evaluate=evaluate, parallelism=2)
    sharded = evaluation.result
    assert isinstance(sharded, ShardedZarrSaveResult)
    assert sharded._feature_cache is not None
    assert len(seen_shards) == 1
    assert seen_shards[0].feature_cache is sharded._feature_cache

    # Feature cache does not affect Shard equality/hashing (used by _load_collection_cached)
    other_cache = get_jvm().org.openeo.opensearch.OpenSearchFeatureCache()
    assert Shard(0, 4, (0.0, 0.0, 2.0, 2.0), 4326, feature_cache=sharded._feature_cache) == Shard(
        0, 4, (0.0, 0.0, 2.0, 2.0), 4326, feature_cache=other_cache
    )
    assert hash(Shard(0, 4, (0.0, 0.0, 2.0, 2.0), 4326, feature_cache=sharded._feature_cache)) == hash(
        Shard(0, 4, (0.0, 0.0, 2.0, 2.0), 4326, feature_cache=other_cache)
    )


def test_sharded_zarr_apply_kernel_equals_unsharded_across_shard_seams(tmp_path):
    """apply_kernel loads a pixel halo around each shard so interior shard seams match unsharded bit-for-bit."""
    kernel_node = {
        "process_id": "apply_kernel",
        "arguments": {
            "data": {"from_node": "lc"},
            "kernel": [
                [0.0625, 0.125, 0.0625],
                [0.125, 0.25, 0.125],
                [0.0625, 0.125, 0.0625],
            ],
        },
    }
    graph = _graph(extra_nodes={"kernel": kernel_node}, data_node="kernel", shard_size={"x": 32, "y": 32})

    unsharded = _run_job(tmp_path, "unsharded_kernel", graph)
    sharded = _run_job(tmp_path, "sharded_kernel", graph, job_options={"sharding": True, "shard-parallelism": 2})

    _assert_same_zarr_store(_zarr_asset_path(sharded), _zarr_asset_path(unsharded))


def test_sharded_zarr_mask_and_merge_cubes_equals_unsharded(tmp_path):
    """mask (with replacement) and merge_cubes produce identical Zarr output sharded vs unsharded."""
    mask_cond = {
        "process_id": "apply",
        "arguments": {
            "data": {"from_node": "lc"},
            "process": {
                "process_graph": {
                    "gt": {"process_id": "gt", "arguments": {"x": {"from_parameter": "x"}, "y": 2.0}, "result": True}
                }
            },
        },
    }
    masked = {
        "process_id": "mask",
        "arguments": {"data": {"from_node": "lc"}, "mask": {"from_node": "cond"}, "replacement": -1.0},
    }
    merged = {
        "process_id": "merge_cubes",
        "arguments": {
            "cube1": {"from_node": "masked"},
            "cube2": {"from_node": "lc"},
            "overlap_resolver": {
                "process_graph": {
                    "add": {
                        "process_id": "add",
                        "arguments": {"x": {"from_parameter": "x"}, "y": {"from_parameter": "y"}},
                        "result": True,
                    }
                }
            },
        },
    }
    graph = _graph(
        extra_nodes={"cond": mask_cond, "masked": masked, "merged": merged},
        data_node="merged",
        shard_size={"x": 32, "y": 32},
    )

    unsharded = _run_job(tmp_path, "unsharded_mask_merge", graph)
    sharded = _run_job(tmp_path, "sharded_mask_merge", graph, job_options={"sharding": True, "shard-parallelism": 2})

    _assert_same_zarr_store(_zarr_asset_path(sharded), _zarr_asset_path(unsharded))


def test_sharded_zarr_apply_neighborhood_with_overlap_equals_unsharded(tmp_path):
    """apply_neighborhood UDF with spatial overlap loads shard halos so seam pixels match unsharded."""
    udf_code = """
from openeo.udf import XarrayDataCube
import xarray as xr

def apply_datacube(cube: XarrayDataCube, context: dict) -> XarrayDataCube:
    arr = cube.get_array()
    # Spatial 3x3 rolling mean so border pixels depend on the overlap halo
    rolled = arr.rolling(x=3, y=3, center=True, min_periods=1).mean()
    return XarrayDataCube(rolled)
"""
    nb_node = {
        "process_id": "apply_neighborhood",
        "arguments": {
            "data": {"from_node": "lc"},
            "size": [
                {"dimension": "x", "value": 16, "unit": "px"},
                {"dimension": "y", "value": 16, "unit": "px"},
                {"dimension": "t", "value": "PT24H"},
            ],
            "overlap": [
                {"dimension": "x", "value": 2, "unit": "px"},
                {"dimension": "y", "value": 2, "unit": "px"},
            ],
            "process": {
                "process_graph": {
                    "udf": {
                        "process_id": "run_udf",
                        "arguments": {
                            "data": {"from_parameter": "data"},
                            "udf": udf_code,
                            "runtime": "Python",
                        },
                        "result": True,
                    }
                }
            },
        },
    }
    graph = _graph(extra_nodes={"nb": nb_node}, data_node="nb", shard_size={"x": 32, "y": 32})

    unsharded = _run_job(tmp_path, "unsharded_nb", graph)
    sharded = _run_job(tmp_path, "sharded_nb", graph, job_options={"sharding": True, "shard-parallelism": 2})

    _assert_same_zarr_store(_zarr_asset_path(sharded), _zarr_asset_path(unsharded))


def test_shard_transient_failure_recovers_on_retry_with_exact_parity(tmp_path, monkeypatch, caplog):
    """A transient shard failure is retried in-driver and produces identical output."""
    import openeogeotrellis.sharding as sharding_mod

    caplog.set_level("WARNING")
    orig_eval_sharded = sharding_mod.evaluate_sharded
    monkeypatch.setattr(
        sharding_mod,
        "evaluate_sharded",
        lambda *args, **kwargs: orig_eval_sharded(*args, **{**kwargs, "retry_backoff_seconds": 0.0}),
    )

    attempts_by_shard: Dict[int, int] = {}
    original_save = GeopysparkDataCube.save_zarr_shard

    def flaky_save(self, zarr_file, plan, shard, **kwargs):
        idx = shard.index()
        attempts_by_shard[idx] = attempts_by_shard.get(idx, 0) + 1
        if idx == 2 and attempts_by_shard[idx] <= 2:
            raise RuntimeError(f"transient executor loss on attempt {attempts_by_shard[idx]}")
        return original_save(self, zarr_file, plan, shard, **kwargs)

    graph = _graph(shard_size={"x": 32, "y": 32})
    unsharded = _run_job(tmp_path, "unsharded_retry", graph)

    monkeypatch.setattr(GeopysparkDataCube, "save_zarr_shard", flaky_save)
    sharded = _run_job(
        tmp_path,
        "sharded_retry",
        graph,
        job_options={"sharding": True, "shard-parallelism": 2, "shard-retries": 2},
    )

    assert attempts_by_shard[2] == 3
    assert "shard 3/4" in caplog.text
    assert "attempt 1/3" in caplog.text
    assert "attempt 2/3" in caplog.text
    assert "transient executor loss" in caplog.text
    _assert_same_zarr_store(_zarr_asset_path(sharded), _zarr_asset_path(unsharded))


def test_shard_exhausted_retries_fails_job_with_no_partial_results(tmp_path, monkeypatch, caplog):
    """If a shard still fails after all retries, the job fails and removes the unfinalized Zarr store."""
    import openeogeotrellis.sharding as sharding_mod

    caplog.set_level("WARNING")
    orig_eval_sharded = sharding_mod.evaluate_sharded
    monkeypatch.setattr(
        sharding_mod,
        "evaluate_sharded",
        lambda *args, **kwargs: orig_eval_sharded(*args, **{**kwargs, "retry_backoff_seconds": 0.0}),
    )

    attempts = 0
    original_save = GeopysparkDataCube.save_zarr_shard

    def always_failing(self, zarr_file, plan, shard, **kwargs):
        nonlocal attempts
        if shard.index() == 1:
            attempts += 1
            raise RuntimeError("persistent executor OOM")
        return original_save(self, zarr_file, plan, shard, **kwargs)

    monkeypatch.setattr(GeopysparkDataCube, "save_zarr_shard", always_failing)
    with pytest.raises(RuntimeError, match="persistent executor OOM"):
        _run_job(
            tmp_path,
            "exhausted",
            _graph(shard_size={"x": 32, "y": 32}),
            job_options={"sharding": True, "shard-parallelism": 2, "shard-retries": 2},
        )
    assert attempts == 3
    assert "failed permanently after 3/3 attempt(s)" in caplog.text
    assert "bbox=" in caplog.text
    assert not (tmp_path / "exhausted" / "out.zarr").exists()


def test_shard_non_retryable_error_fails_immediately(tmp_path, monkeypatch):
    """Deterministic user/API errors (e.g. OpenEOApiException) fail immediately without burning retries."""
    attempts = 0
    original_save = GeopysparkDataCube.save_zarr_shard

    def user_error(self, zarr_file, plan, shard, **kwargs):
        nonlocal attempts
        if shard.index() == 0:
            attempts += 1
            raise OpenEOApiException(status_code=400, code="InvalidInput", message="bad parameter")
        return original_save(self, zarr_file, plan, shard, **kwargs)

    monkeypatch.setattr(GeopysparkDataCube, "save_zarr_shard", user_error)
    with pytest.raises(OpenEOApiException, match="bad parameter"):
        _run_job(
            tmp_path,
            "non_retryable",
            _graph(shard_size={"x": 32, "y": 32}),
            job_options={"sharding": True, "shard-parallelism": 1, "shard-retries": 3},
        )
    assert attempts == 1
    assert not (tmp_path / "non_retryable" / "out.zarr").exists()


def test_shard_retry_after_real_spark_job_failure_does_not_poison_listeners(tmp_path, monkeypatch):
    """A real failing Spark job on attempt 1 recovers on attempt 2 without poisoning Spark listeners."""
    import geopyspark as gps
    import openeogeotrellis.sharding as sharding_mod
    from openeogeotrellis.utils import get_jvm

    orig_eval_sharded = sharding_mod.evaluate_sharded
    monkeypatch.setattr(
        sharding_mod,
        "evaluate_sharded",
        lambda *args, **kwargs: orig_eval_sharded(*args, **{**kwargs, "retry_backoff_seconds": 0.0}),
    )

    sc = gps.get_spark_context()
    jvm = get_jvm()
    log_listener = jvm.org.openeo.sparklisteners.LogErrorSparkListener()
    progress_listener = jvm.org.openeo.sparklisteners.BatchJobProgressListener()
    sc._jsc.sc().addSparkListener(log_listener)
    sc._jsc.sc().addSparkListener(progress_listener)

    attempts = 0
    original_save = GeopysparkDataCube.save_zarr_shard

    def fail_spark_job_once(self, zarr_file, plan, shard, **kwargs):
        nonlocal attempts
        if shard.index() == 0:
            attempts += 1
            if attempts == 1:
                # Trigger an actual Spark stage/job failure on the SparkContext
                def boom(_):
                    raise RuntimeError("simulated Spark task failure")

                sc.parallelize([1], 1).map(boom).collect()
        return original_save(self, zarr_file, plan, shard, **kwargs)

    try:
        graph = _graph(shard_size={"x": 32, "y": 32})
        unsharded = _run_job(tmp_path, "unsharded_spark_retry", graph)

        monkeypatch.setattr(GeopysparkDataCube, "save_zarr_shard", fail_spark_job_once)
        sharded = _run_job(
            tmp_path,
            "sharded_spark_retry",
            graph,
            job_options={"sharding": True, "shard-parallelism": 1, "shard-retries": 1},
        )
    finally:
        sc._jsc.sc().removeSparkListener(log_listener)
        sc._jsc.sc().removeSparkListener(progress_listener)

    assert attempts == 2
    assert log_listener.getStagesCompleted() > 0
    _assert_same_zarr_store(_zarr_asset_path(sharded), _zarr_asset_path(unsharded))


class TestSparkTaskBackpressure:
    def _fake_sc(self, conf_values: dict, active_stages: dict):
        class FakeConf:
            def get(self, key, default=""):
                return conf_values.get(key, default)

        class FakeStageInfo:
            def __init__(self, num_tasks, num_completed):
                self.numTasks = num_tasks
                self.numCompletedTasks = num_completed

        class FakeTracker:
            def getActiveStageIds(self):
                return list(active_stages.keys())

            def getStageInfo(self, sid):
                pair = active_stages.get(sid)
                return FakeStageInfo(*pair) if pair is not None else None

        class FakeSC:
            def getConf(self):
                return FakeConf()

            def statusTracker(self):
                return FakeTracker()

        return FakeSC()

    def test_uses_configured_max_executors_and_never_deadlocks_when_zero_in_flight(self):
        from openeogeotrellis.sharding import SparkTaskBackpressure

        # maxExecutors=4, executor.cores=2 => 8 max cores, backlog_factor=2.0 => target=16 tasks
        stages = {1: (20, 2)}  # 18 pending+active tasks (>= 16)
        sc = self._fake_sc(
            {"spark.dynamicAllocation.maxExecutors": "4", "spark.executor.cores": "2"},
            stages,
        )
        bp = SparkTaskBackpressure(sc, backlog_factor=2.0)
        assert bp.target_tasks == 16
        # Must always allow submission when in_flight == 0 to avoid dynamic-allocation deadlock
        assert bp.can_submit(in_flight=0) is True
        # When already in flight and backlog >= target, pause submission
        assert bp.can_submit(in_flight=1) is False
        # Once tasks complete and backlog drops below target, allow submission again
        stages[1] = (20, 10)  # 10 pending+active tasks (< 16)
        assert bp.can_submit(in_flight=1) is True

    def test_local_mode_without_max_executors_disables_task_cap(self):
        from openeogeotrellis.sharding import SparkTaskBackpressure

        sc = self._fake_sc({}, {1: (100, 0)})
        bp = SparkTaskBackpressure(sc)
        assert bp.target_tasks is None
        assert bp.can_submit(in_flight=2) is True

    def test_run_bounded_respects_can_submit_backpressure(self):
        allow_second = threading.Event()
        started = []
        release_all = threading.Event()

        def work(item):
            started.append(item)
            release_all.wait(timeout=5)
            return item * 2

        def can_submit(in_flight):
            return in_flight == 0 or allow_second.is_set()

        out = []
        runner = threading.Thread(
            target=lambda: out.extend(
                run_bounded(
                    [0, 1, 2],
                    work,
                    parallelism=2,
                    can_submit=can_submit,
                    poll_interval_seconds=0.05,
                )
            )
        )
        runner.start()
        try:
            time.sleep(0.2)
            assert started == [0]
            allow_second.set()
            time.sleep(0.2)
            assert sorted(started) == [0, 1]
        finally:
            release_all.set()
            runner.join(timeout=10)
        assert out == [0, 2, 4]


def test_shard_active_timeout_retries_and_does_not_timeout_queued_shards(tmp_path, monkeypatch, caplog):
    """Per-shard timeout measures active execution time only, cancels & retries timed-out shards, and logs progress."""
    import openeogeotrellis.sharding as sharding_mod

    caplog.set_level("INFO")
    orig_eval_sharded = sharding_mod.evaluate_sharded
    monkeypatch.setattr(
        sharding_mod,
        "evaluate_sharded",
        lambda *args, **kwargs: orig_eval_sharded(*args, **{**kwargs, "retry_backoff_seconds": 0.0}),
    )

    attempts: Dict[int, int] = {}
    original_save = GeopysparkDataCube.save_zarr_shard

    def slow_once_on_shard0(self, zarr_file, plan, shard, **kwargs):
        idx = shard.index()
        attempts[idx] = attempts.get(idx, 0) + 1
        if idx == 0 and attempts[idx] == 1:
            # Exceed active timeout (0.3s) on shard 0 attempt 1; queued shards 1..3 wait > 0.3s but must not time out
            time.sleep(0.5)
        return original_save(self, zarr_file, plan, shard, **kwargs)

    graph = _graph(shard_size={"x": 32, "y": 32})
    unsharded = _run_job(tmp_path, "unsharded_timeout", graph)

    monkeypatch.setattr(GeopysparkDataCube, "save_zarr_shard", slow_once_on_shard0)
    sharded = _run_job(
        tmp_path,
        "sharded_timeout",
        graph,
        job_options={
            "sharding": True,
            "shard-parallelism": 1,
            "shard-retries": 1,
            "shard-timeout-seconds": 0.3,
        },
    )

    assert attempts[0] == 2
    assert attempts[1] == 1
    assert attempts[2] == 1
    assert attempts[3] == 1
    assert "exceeded active timeout" in caplog.text
    assert "Sharded output progress: 4/4 shards completed (100%)." in caplog.text
    _assert_same_zarr_store(_zarr_asset_path(sharded), _zarr_asset_path(unsharded))
