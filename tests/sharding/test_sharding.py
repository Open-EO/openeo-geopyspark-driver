import copy
import json
import threading
import time
from pathlib import Path
from typing import List, Optional

import pytest
import xarray
from openeo.util import ensure_dir
from openeo_driver.backend import LoadParameters
from openeo_driver.dry_run import DryRunDataTracer
from openeo_driver.errors import OpenEOApiException
from openeo_driver.save_result import JSONResult
from py4j.protocol import Py4JJavaError
from pyspark.errors.exceptions.captured import convert_exception

from openeogeotrellis.deploy.batch_job import run_job
from openeogeotrellis.geopysparkdatacube import GeopysparkDataCube
from openeogeotrellis.job_results.items import SaveResultFormatOptions
from openeogeotrellis.testing import gps_config_overrides
from openeogeotrellis.sharding import runner as sharding_runner
from openeogeotrellis.sharding.eligibility import ineligibility_reason as _ineligibility_reason
from openeogeotrellis.sharding.execution import run_bounded
from openeogeotrellis.sharding.plan import Shard, ShardingNotPossible
from openeogeotrellis.sharding.runner import ShardedJobRunner
from openeogeotrellis.sharding.writers import shardable_formats


def ineligibility_reason(process_graph: dict) -> Optional[str]:
    return _ineligibility_reason(process_graph, formats=shardable_formats())


def _graph(
    *,
    format: str = "zarr",
    bbox=None,
    extra_nodes: Optional[dict] = None,
    data_node: str = "lc",
    shard_size: Optional[int] = None,
) -> dict:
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
            "arguments": {
                "data": {"from_node": data_node},
                "format": format,
                "options": {"to_zip": False, **({"shard_size": shard_size} if shard_size else {})},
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
        assert "format 'GTiff' can not be written shard by shard" in ineligibility_reason(_graph(format="GTiff"))

    def test_formats_are_given(self):
        assert _ineligibility_reason(_graph(format="GTiff"), formats={"gtiff"}) is None
        assert "can not be written shard by shard" in _ineligibility_reason(_graph(), formats={"gtiff"})

    def test_without_save_result(self):
        graph = _graph()
        del graph["save"]
        assert "no save_result" in ineligibility_reason(graph)

    def test_two_save_results(self):
        graph = _graph()
        graph["save2"] = {
            "process_id": "save_result",
            "arguments": {"data": {"from_node": "lc"}, "format": "zarr"},
        }
        assert ineligibility_reason(graph) is None

    def test_two_save_results_with_one_other_format(self):
        graph = _graph()
        graph["save2"] = {
            "process_id": "save_result",
            "arguments": {"data": {"from_node": "lc"}, "format": "netCDF"},
        }
        assert "format 'netCDF'" in ineligibility_reason(graph)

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
        restricted = Shard(index=1, count=4, bbox=(1.0, 2.0, 3.0, 4.0), epsg=32631).restrict_load_params(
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


class TestTryCreate:
    def test_ineligible_graph_is_not_evaluated(self):
        evaluated = []
        result = ShardedJobRunner.try_create(
            _graph(format="GTiff"),
            evaluate=lambda shard, tracer: evaluated.append(shard),
            wrap=lambda result: [result],
            parallelism=2,
        )
        assert result is None
        assert evaluated == []

    def test_sharding_not_possible_during_evaluation(self):
        def evaluate(shard, tracer):
            raise ShardingNotPossible("no global extent")

        assert ShardedJobRunner.try_create(_graph(), evaluate=evaluate, wrap=lambda r: [r], parallelism=2) is None

    def test_other_errors_are_not_swallowed(self):
        def evaluate(shard, tracer):
            raise ValueError("bad process graph")

        with pytest.raises(ValueError, match="bad process graph"):
            ShardedJobRunner.try_create(_graph(), evaluate=evaluate, wrap=lambda r: [r], parallelism=2)

    def test_whole_output_is_evaluated_with_the_returned_tracer(self):
        calls = []

        def evaluate(shard, tracer):
            calls.append((shard, tracer))
            return {"a": "json result"}

        evaluation = ShardedJobRunner.try_create(_graph(), evaluate=evaluate, wrap=lambda r: [r], parallelism=2)
        assert evaluation.result == {"a": "json result"}
        assert calls == [(Shard.whole_output(), evaluation.tracer)]
        assert isinstance(evaluation.tracer, DryRunDataTracer)

    def test_shards_are_evaluated_with_their_own_tracer_and_wrapped(self):
        calls = []

        def evaluate(shard, tracer):
            calls.append((shard, tracer))
            return f"result of {shard.index}"

        evaluation = ShardedJobRunner.try_create(
            _graph(), evaluate=evaluate, wrap=lambda r: [r, r], parallelism=2
        )
        shard = Shard(index=1, count=4, bbox=(1.0, 2.0, 3.0, 4.0), epsg=4326)
        assert evaluation.runner._evaluate_shard(shard) == ["result of 1", "result of 1"]
        assert calls[-1][0] == shard
        assert calls[-1][1] is not evaluation.tracer

    def test_results_that_are_not_cubes_are_not_sharded(self, tmp_path):
        evaluated = []
        runner = ShardedJobRunner(evaluate_shard=evaluated.append, parallelism=2)
        assert runner.write_all([JSONResult({"a": 1})], str(tmp_path)) is False
        assert evaluated == []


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


def _zarr_asset_paths(metadata: dict) -> List[Path]:
    assets = metadata["assets"]
    assert all(asset["type"] == "application/vnd+zarr" for asset in assets.values())
    return sorted(Path(asset["href"]) for asset in assets.values())


def _zarr_asset_path(metadata: dict) -> Path:
    [path] = _zarr_asset_paths(metadata)
    return path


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
    graph = _graph(bbox=bbox, shard_size=shard_size)

    start = time.time()
    unsharded = _run_job(tmp_path, "unsharded", graph)
    unsharded_seconds = time.time() - start
    start = time.time()
    sharded = _run_job(tmp_path, "sharded", graph, job_options={"sharding": True, "shard-parallelism": 2})
    sharded_seconds = time.time() - start
    print(f"{expected_shards} shards: sharded {sharded_seconds:.1f}s, unsharded {unsharded_seconds:.1f}s")
    assert "sharding: computing ShardPlan" in caplog.text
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
    assert sharded["geometry"] == unsharded["geometry"]
    assert _assets_without_href(sharded) == _assets_without_href(unsharded)


def _assets_without_href(metadata: dict) -> dict:
    return {
        key: {k: v for k, v in asset.items() if k != "href"} for key, asset in metadata["assets"].items()
    }


def test_sharded_zarr_without_time_dimension(tmp_path, caplog):
    caplog.set_level("INFO")
    reduce = {
        "process_id": "reduce_dimension",
        "arguments": {
            "data": {"from_node": "lc"},
            "dimension": "t",
            "reducer": {
                "process_graph": {
                    "max": {"process_id": "max", "arguments": {"data": {"from_parameter": "data"}}, "result": True}
                }
            },
        },
    }
    graph = _graph(extra_nodes={"reduce": reduce}, data_node="reduce", shard_size=32)
    unsharded = _run_job(tmp_path, "unsharded", graph)
    sharded = _run_job(tmp_path, "sharded", graph, job_options={"sharding": True, "shard-parallelism": 2})
    assert "in 4 shards" in caplog.text

    assert _zarr_files(_zarr_asset_path(sharded)) == _zarr_files(_zarr_asset_path(unsharded))
    assets = _assets_without_href(sharded)
    assert assets == _assets_without_href(unsharded)
    [asset] = assets.values()
    assert asset["start_datetime"] and asset["end_datetime"]


def test_no_sharding_by_default(tmp_path, caplog):
    caplog.set_level("INFO")
    metadata = _run_job(tmp_path, "default", _graph())
    assert _zarr_asset_path(metadata).exists()
    assert "shards" not in caplog.text


@pytest.mark.parametrize(
    ["graph", "expected_log"],
    [
        (_graph(format="GTiff", shard_size=256), "can not be written shard by shard"),
        (
            _graph(bbox={"west": 0.0, "south": 0.0, "east": 4.0, "north": 4.0}, shard_size=256),
            "fits in a single shard",
        ),
    ],
)
def test_falls_back_to_unsharded(tmp_path, caplog, graph, expected_log):
    caplog.set_level("WARNING")
    metadata = _run_job(tmp_path, "fallback", graph, job_options={"sharding": True})
    assert expected_log in caplog.text
    assert metadata["assets"]


def test_shard_size_is_rounded_up_to_whole_tiles(tmp_path, caplog):
    caplog.set_level("INFO")
    graph = _graph(shard_size=24)
    unsharded = _run_job(tmp_path, "unsharded", graph)
    sharded = _run_job(tmp_path, "sharded", graph, job_options={"sharding": True, "shard-parallelism": 2})
    assert "32 pixel shards" in caplog.text
    assert "in 4 shards" in caplog.text
    assert _zarr_files(_zarr_asset_path(sharded)) == _zarr_files(_zarr_asset_path(unsharded))


def test_planning_error_converted_by_pyspark_falls_back(tmp_path, caplog, monkeypatch):
    # pyspark converts JVM exceptions once a SparkSession was created in the process (e.g. by other tests)
    plan_shards = sharding_runner.plan_shards

    def converting_plan_shards(cube, **kwargs):
        try:
            return plan_shards(cube, **{**kwargs, "shard_size": -1})
        except Py4JJavaError as e:
            raise convert_exception(e.java_exception) from None

    monkeypatch.setattr(sharding_runner, "plan_shards", converting_plan_shards)
    caplog.set_level("WARNING")
    job_options = {"sharding": True, "shard-parallelism": 2}
    metadata = _run_job(tmp_path, "fallback", _graph(shard_size=32), job_options=job_options)
    assert "the shard size -1 is not positive" in caplog.text
    assert "JVM stacktrace" not in caplog.text
    assert _zarr_asset_path(metadata).exists()


def test_shard_size_defaults_to_backend_config(tmp_path, caplog):
    caplog.set_level("INFO")
    with gps_config_overrides(default_shard_size=32):
        _run_job(tmp_path, "sharded", _graph(), job_options={"sharding": True})
    assert "in 4 shards" in caplog.text


@pytest.mark.parametrize("shard_size", [0, -32, "32", 32.5, True])
def test_invalid_shard_size_format_option(shard_size):
    with pytest.raises(OpenEOApiException, match="shard_size"):
        SaveResultFormatOptions.parse("Zarr", {"shard_size": shard_size}, has_temporal_dimension=True)


def test_shard_size_format_option():
    options = SaveResultFormatOptions.parse("Zarr", {"shard_size": 512}, has_temporal_dimension=True)
    assert options.shard_size == 512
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
        shard_size=32,
    )
    unsharded = _run_job(tmp_path, "unsharded", graph)
    sharded = _run_job(tmp_path, "sharded", graph, job_options={"sharding": True, "shard-parallelism": 2})
    assert expected_log in caplog.text

    sharded_path = _zarr_asset_path(sharded)
    unsharded_path = _zarr_asset_path(unsharded)
    assert sharded_path != unsharded_path
    assert _zarr_files(sharded_path) == _zarr_files(unsharded_path)
    xarray.testing.assert_identical(
        xarray.open_zarr(sharded_path).compute(), xarray.open_zarr(unsharded_path).compute()
    )


def test_two_save_results(tmp_path, caplog):
    caplog.set_level("INFO")
    graph = _graph(shard_size=32)
    graph["save"]["arguments"]["options"]["filename_prefix"] = "first"
    graph["ndvi"] = {
        "process_id": "ndvi",
        "arguments": {"data": {"from_node": "lc"}, "red": "Longitude", "nir": "Latitude"},
    }
    graph["save2"] = {
        "process_id": "save_result",
        "arguments": {
            "data": {"from_node": "ndvi"},
            "format": "zarr",
            "options": {"to_zip": False, "shard_size": 32, "filename_prefix": "second"},
        },
    }
    unsharded = _run_job(tmp_path, "unsharded", graph)
    sharded = _run_job(tmp_path, "sharded", graph, job_options={"sharding": True, "shard-parallelism": 2})
    assert "in 4 shards" in caplog.text

    unsharded_paths = _zarr_asset_paths(unsharded)
    sharded_paths = _zarr_asset_paths(sharded)
    assert [p.name for p in sharded_paths] == [p.name for p in unsharded_paths]
    assert len(sharded_paths) == 2
    for sharded_path, unsharded_path in zip(sharded_paths, unsharded_paths):
        assert _zarr_files(sharded_path) == _zarr_files(unsharded_path)


def test_shard_failure_fails_the_job(tmp_path, monkeypatch):
    original = GeopysparkDataCube.write_zarr_region
    calls = []

    def failing(self, *args, **kwargs):
        calls.append(args)
        if len(calls) == 3:
            raise RuntimeError("shard 2 failed")
        return original(self, *args, **kwargs)

    monkeypatch.setattr(GeopysparkDataCube, "write_zarr_region", failing)
    with pytest.raises(RuntimeError, match="shard 2 failed"):
        _run_job(
            tmp_path,
            "failing",
            _graph(shard_size=16),
            job_options={"sharding": True, "shard-parallelism": 1},
        )
