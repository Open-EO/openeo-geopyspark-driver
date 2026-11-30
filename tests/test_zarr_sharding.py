import copy
import json
import threading
import time
from pathlib import Path
from typing import Optional

import pytest
import xarray
from openeo.util import ensure_dir
from openeo_driver.backend import LoadParameters
from openeo_driver.dry_run import DryRunDataTracer
from openeo_driver.save_result import RasterCubeResult

from openeogeotrellis.deploy.batch_job import run_job
from openeogeotrellis.zarr_sharding import (
    ShardedZarrSaveResult,
    ZarrShard,
    ZarrShardingNotPossible,
    evaluate_sharded,
    ineligibility_reason,
    run_bounded,
)


def _graph(*, format: str = "zarr", bbox=None, extra_nodes: Optional[dict] = None, data_node: str = "lc") -> dict:
    return {
        "lc": {
            "process_id": "load_collection",
            "arguments": {
                "id": "TestCollection-LonLat16x16",
                "temporal_extent": ["2021-01-05", "2021-01-07"],
                "spatial_extent": bbox or {"west": 0.0, "south": 0.0, "east": 4.0, "north": 4.0},
                "bands": ["Longitude", "Latitude", "Day"],
            },
        },
        **(extra_nodes or {}),
        "save": {
            "process_id": "save_result",
            "arguments": {"data": {"from_node": data_node}, "format": format, "options": {"to_zip": False}},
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
        assert "not zarr" in ineligibility_reason(_graph(format="GTiff"))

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


class TestZarrShard:
    def test_restricts_spatial_extent_only(self):
        load_params = LoadParameters(
            temporal_extent=("2021-01-05", "2021-01-07"),
            spatial_extent={"west": 0.0, "south": 0.0, "east": 4.0, "north": 4.0, "crs": "EPSG:4326"},
            bands=["Flat:1"],
        )
        restricted = ZarrShard(index=1, count=4, bbox=(1.0, 2.0, 3.0, 4.0), epsg=32631).restrict_load_params(
            load_params
        )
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
        assert ZarrShard.whole_output().restrict_load_params(load_params) is load_params

    def test_equality_for_the_load_collection_cache(self):
        assert ZarrShard(1, 4, (1.0, 2.0, 3.0, 4.0), 4326) == ZarrShard(1, 4, (1.0, 2.0, 3.0, 4.0), 4326)
        assert ZarrShard(1, 4, (1.0, 2.0, 3.0, 4.0), 4326) != ZarrShard(2, 4, (3.0, 2.0, 5.0, 4.0), 4326)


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
            shard_size=512,
            parallelism=2,
        )
        assert result is None
        assert evaluated == []

    def test_sharding_not_possible_during_evaluation(self):
        def evaluate(shard, tracer):
            raise ZarrShardingNotPossible("no global extent")

        assert evaluate_sharded(_graph(), evaluate=evaluate, shard_size=512, parallelism=2) is None

    def test_other_errors_are_not_swallowed(self):
        def evaluate(shard, tracer):
            raise ValueError("bad process graph")

        with pytest.raises(ValueError, match="bad process graph"):
            evaluate_sharded(_graph(), evaluate=evaluate, shard_size=512, parallelism=2)

    def test_result_that_is_not_a_zarr_cube_is_kept(self):
        calls = []

        def evaluate(shard, tracer):
            calls.append((shard, tracer))
            return {"a": "json result"}

        evaluation = evaluate_sharded(_graph(), evaluate=evaluate, shard_size=512, parallelism=2)
        assert evaluation.result == {"a": "json result"}
        assert calls == [(ZarrShard.whole_output(), evaluation.tracer)]
        assert isinstance(evaluation.tracer, DryRunDataTracer)

    def test_cube_result_is_wrapped(self):
        from openeogeotrellis.geopysparkdatacube import GeopysparkDataCube

        cube = GeopysparkDataCube.__new__(GeopysparkDataCube)
        plain = RasterCubeResult(cube, format="Zarr", options={"to_zip": False})
        plain.options["extra"] = 1

        evaluation = evaluate_sharded(_graph(), evaluate=lambda shard, tracer: plain, shard_size=512, parallelism=3)
        sharded = evaluation.result
        assert isinstance(sharded, ShardedZarrSaveResult)
        assert sharded.cube is cube
        assert sharded.format == "Zarr"
        assert sharded.options is plain.options
        assert sharded._shard_size == 512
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
    assert asset["type"] == "application/x-zarr"
    return Path(asset["href"])


def _zarr_files(path: Path) -> dict:
    """Contents of all files of a Zarr store, by relative path"""
    return {str(p.relative_to(path)): p.read_bytes() for p in sorted(path.rglob("*")) if p.is_file()}


@pytest.mark.parametrize(
    ["bbox", "shard_size", "expected_shards"],
    [
        ({"west": 0.0, "south": 0.0, "east": 4.0, "north": 4.0}, 32, 4),
        ({"west": 0.0, "south": 0.0, "east": 4.0, "north": 4.0}, 16, 16),
        # shards at the border are smaller
        ({"west": 0.0, "south": 0.0, "east": 5.0, "north": 3.0}, 32, 6),
    ],
)
def test_sharded_zarr_is_equal_to_unsharded_zarr(tmp_path, caplog, bbox, shard_size, expected_shards):
    caplog.set_level("INFO")
    graph = _graph(bbox=bbox)

    start = time.time()
    unsharded = _run_job(tmp_path, "unsharded", graph)
    unsharded_seconds = time.time() - start
    start = time.time()
    sharded = _run_job(
        tmp_path,
        "sharded",
        graph,
        job_options={"zarr-sharding": True, "zarr-shard-size": shard_size, "zarr-shard-parallelism": 2},
    )
    sharded_seconds = time.time() - start
    print(f"{expected_shards} shards: sharded {sharded_seconds:.1f}s, unsharded {unsharded_seconds:.1f}s")
    assert f"computing ZarrShardPlan" in caplog.text
    assert f"in {expected_shards} shards" in caplog.text

    sharded_path = _zarr_asset_path(sharded)
    unsharded_path = _zarr_asset_path(unsharded)
    assert sharded_path != unsharded_path

    ds_unsharded = xarray.open_zarr(unsharded_path)
    ds_sharded = xarray.open_zarr(sharded_path)
    xarray.testing.assert_identical(ds_sharded.compute(), ds_unsharded.compute())
    assert ds_sharded.sizes == ds_unsharded.sizes
    assert set(ds_sharded.data_vars) == {"Longitude", "Latitude", "Day"}
    assert any(ds_sharded[v].notnull().any() for v in ds_sharded.data_vars)

    # not only the data, but the complete store is the same
    assert _zarr_files(sharded_path) == _zarr_files(unsharded_path)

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
        (_graph(format="GTiff"), "not zarr"),
        (_graph(bbox={"west": 0.0, "south": 0.0, "east": 4.0, "north": 4.0}), "fits in a single shard"),
    ],
)
def test_falls_back_to_unsharded(tmp_path, caplog, graph, expected_log):
    caplog.set_level("WARNING")
    job_options = {"zarr-sharding": True, "zarr-shard-size": 256}
    metadata = _run_job(tmp_path, "fallback", graph, job_options=job_options)
    assert expected_log in caplog.text
    assert metadata["assets"]


def test_shard_size_that_is_not_a_multiple_of_the_chunk_size_falls_back(tmp_path, caplog):
    caplog.set_level("WARNING")
    job_options = {"zarr-sharding": True, "zarr-shard-size": 24, "zarr-shard-parallelism": 2}
    metadata = _run_job(tmp_path, "fallback", _graph(), job_options=job_options)
    assert "not a multiple of the chunk size" in caplog.text
    assert _zarr_asset_path(metadata).exists()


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
            _graph(),
            job_options={"zarr-sharding": True, "zarr-shard-size": 16, "zarr-shard-parallelism": 1},
        )
