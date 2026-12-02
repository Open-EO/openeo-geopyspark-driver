"""
Computing the single Zarr output of a batch job shard by shard (opt-in, job option ``zarr-sharding``).

The process graph is evaluated once per shard, with the load of the collection restricted to the area of that shard,
so every shard is a separate, much smaller Spark job. At most ``zarr-shard-parallelism`` of them run at the same time.
All shards use the chunk grid that the unsharded save would have used, so the result is the same Zarr.

Whenever a job can not be sharded safely, it is computed the normal way and the reason is logged.
"""

import dataclasses
import logging
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Tuple, TypeVar, Union

import geopyspark as gps
from openeo_driver.backend import LoadParameters
from openeo_driver.dry_run import DryRunDataTracer
from openeo_driver.errors import OpenEOApiException
from openeo_driver.save_result import RasterCubeResult
from py4j.protocol import Py4JJavaError
from pyspark.errors import PySparkException

from openeogeotrellis.config import get_backend_config
from openeogeotrellis.geopysparkdatacube import GeopysparkDataCube, writes_to_job_bucket
from openeogeotrellis.job_results.items import SaveResultFormatOptions
from openeogeotrellis.utils import get_jvm, mdc_include
from openeogeotrellis.util.runtime import get_job_id

_log = logging.getLogger(__name__)

T = TypeVar("T")
R = TypeVar("R")


class ZarrShardingNotPossible(OpenEOApiException):
    """The job can not be computed shard by shard; it has to be computed the normal way."""

    status_code = 400
    code = "ZarrShardingNotPossible"

    def __init__(self, reason: str):
        super().__init__(message=f"Computing the Zarr output shard by shard is not possible: {reason}")


@dataclasses.dataclass(frozen=True)
class ZarrShard:
    """
    The part of a Zarr output that a process graph evaluation (see ``EVAL_ENV_KEY.ZARR_SHARD``) is restricted to.
    Without a bounding box, the evaluation is not restricted, but it does use the chunk grid that all shards have to share.
    """

    index: int = 0
    count: int = 1
    bbox: Optional[Tuple[float, float, float, float]] = None  # west, south, east, north
    epsg: Optional[int] = None  # CRS of the bounding box

    @classmethod
    def whole_output(cls) -> "ZarrShard":
        return cls()

    def restrict_load_params(self, load_params: LoadParameters) -> LoadParameters:
        if self.bbox is None:
            return load_params
        west, south, east, north = self.bbox
        restricted = load_params.copy()
        restricted.spatial_extent = {
            "west": west,
            "south": south,
            "east": east,
            "north": north,
            "crs": f"EPSG:{self.epsg}",
        }
        return restricted


# Processes that act on every pixel and on every chunk of the output independently, or along a non-spatial dimension.
# Left out on purpose, because shards of their result would not (all) share the chunk grid of the output:
# - processes that need neighbouring pixels (apply_kernel, apply_neighborhood, resample_spatial, UDFs, ...): the buffer
#   is propagated in LoadParameters.pixel_buffer and the loaders do read it, but it extends the loaded area beyond the
#   global extent, which moves the tile grid of the shards. Resampling changes the grid altogether.
# - processes with geometries (filter_spatial, aggregate_spatial, ...): the loaders load the geometries in
#   LoadParameters.aggregate_spatial_geometries, and not only the (shard) extent.
# filter_bbox is fine: it only intersects the extent of the shard. If its bbox is not aligned with the tiles,
# the output grid is not shared and the plan falls back to the unsharded save.
_CUBE_PROCESSES = {
    "load_collection",
    "filter_bbox",
    "filter_temporal",
    "filter_bands",
    "apply",
    "apply_dimension",
    "reduce_dimension",
    "ndvi",
    "rename_labels",
    "add_dimension",
    "drop_dimension",
    "save_result",
}
_DIMENSION_PROCESSES = {"apply_dimension", "reduce_dimension"}
_SPATIAL_DIMENSIONS = {"x", "y"}
_CALLBACK_PROCESSES = {
    "absolute", "add", "and", "array_create", "array_element", "between", "ceil", "clip", "count", "divide", "eq",
    "exp", "first", "floor", "gt", "gte", "if", "int", "is_nan", "is_nodata", "is_valid", "last", "linear_scale_range",
    "ln", "log", "lt", "lte", "max", "mean", "median", "min", "mod", "multiply", "neq", "normalized_difference",
    "not", "or", "power", "product", "round", "sd", "sgn", "sqrt", "subtract", "sum", "variance", "xor",
}  # fmt: skip


def _nested_graphs(value: Any) -> Iterable[dict]:
    """Callbacks in the arguments of a process graph node."""
    if isinstance(value, dict):
        if isinstance(value.get("process_graph"), dict):
            yield value["process_graph"]
        else:
            for v in value.values():
                yield from _nested_graphs(v)
    elif isinstance(value, (list, tuple)):
        for v in value:
            yield from _nested_graphs(v)


def ineligibility_reason(process_graph: dict) -> Optional[str]:
    """
    Why the Zarr output of this process graph can not be computed shard by shard, judging by the process graph only;
    None if it can.
    """
    save_results = []

    def check(graph: dict, *, nested: bool) -> Optional[str]:
        allowed = _CALLBACK_PROCESSES if nested else _CUBE_PROCESSES
        for node_id, node in graph.items():
            process_id = node.get("process_id")
            arguments = node.get("arguments") or {}
            if process_id not in allowed:
                return f"process {process_id!r} (node {node_id!r}) is not supported"
            if process_id in _DIMENSION_PROCESSES:
                dimension = arguments.get("dimension")
                if not isinstance(dimension, str) or dimension.lower() in _SPATIAL_DIMENSIONS:
                    return f"{process_id} over dimension {dimension!r} (node {node_id!r}) is not supported"
            if process_id == "save_result":
                save_results.append(arguments.get("format"))
            for sub_graph in _nested_graphs(arguments):
                if reason := check(sub_graph, nested=True):
                    return reason
        return None

    if reason := check(process_graph, nested=False):
        return reason
    if len(save_results) != 1:
        return f"expected exactly one save_result, found {len(save_results)}"
    if not (isinstance(save_results[0], str) and save_results[0].lower() == "zarr"):
        return f"the save_result format is {save_results[0]!r}, not zarr"
    return None


class _Skipped(Exception):
    """A call that was not started because another call failed."""


def run_bounded(
    items: Sequence[T],
    function: Callable[[T], R],
    *,
    parallelism: int,
    cancel: Optional[Callable[[T], None]] = None,
) -> List[R]:
    """
    Call ``function`` for each item, with at most ``parallelism`` calls at the same time. An item is only submitted once
    there is room for it, so the number of pending calls is bounded as well (back pressure).

    The first failure is raised, after the calls that were already running have ended: it prevents new calls from
    starting and ``cancel`` is called with every item that is still running.

    :return: the results, in the order of the items
    """
    permits = threading.BoundedSemaphore(parallelism)
    lock = threading.Lock()
    running: Dict[int, T] = {}
    failures: List[BaseException] = []
    results: List[Optional[R]] = [None] * len(items)

    def call(position: int, item: T) -> None:
        try:
            if failures:
                raise _Skipped()
            results[position] = function(item)
        except _Skipped:
            pass
        except BaseException as e:
            with lock:
                first_failure = not failures
                failures.append(e)
                others = [other for p, other in running.items() if p != position]
            if first_failure and cancel:
                for other in others:
                    try:
                        cancel(other)
                    except Exception:
                        _log.warning(f"Failed to cancel {other!r}", exc_info=True)
        finally:
            with lock:
                running.pop(position, None)
            permits.release()

    with ThreadPoolExecutor(max_workers=parallelism, thread_name_prefix="zarr-shard") as pool:
        for position, item in enumerate(items):
            permits.acquire()
            if failures:
                permits.release()
                break
            with lock:
                running[position] = item
            pool.submit(call, position, item)
        # leaving the with-block waits for the calls that are running

    if failures:
        raise failures[0]
    return results  # type: ignore[return-value]


def _java_error_message(error: Union[Py4JJavaError, PySparkException]) -> str:
    # Once a SparkSession exists in this process, pyspark converts a Py4JJavaError to a PySparkException
    if isinstance(error, Py4JJavaError):
        return error.java_exception.getMessage()
    return (error.getMessage() or str(error)).split("\n\nJVM stacktrace:", 1)[0]


class ShardedZarrSaveResult(RasterCubeResult):
    """
    The result of a process graph that saves a single Zarr, computed shard by shard when it is written.

    ``cube`` is the cube of the whole output. It is never computed (but for the fallback below): its metadata describes the
    output and it determines the shards.
    """

    _evaluate_shard: Callable[[ZarrShard], Any]
    _parallelism: int

    @classmethod
    def from_result(
        cls,
        result: RasterCubeResult,
        *,
        evaluate_shard: Callable[[ZarrShard], Any],
        parallelism: int,
    ) -> "ShardedZarrSaveResult":
        sharded = cls.__new__(cls)
        sharded.__dict__.update(result.__dict__)  # also the state that is set on the result later (options, exports)
        sharded._evaluate_shard = evaluate_shard
        sharded._parallelism = parallelism
        return sharded

    def write_assets(self, directory: Union[str, Path]) -> Dict[str, dict]:
        cube: GeopysparkDataCube = self.cube
        format_opts = SaveResultFormatOptions.parse(
            self.format, self.options, has_temporal_dimension=cube.metadata.has_temporal_dimension()
        )

        if format_opts.batch_mode and writes_to_job_bucket(self.options):
            return self._write_unsharded(directory, "writing to the S3 job bucket is not supported")
        shard_size = format_opts.shard_size or get_backend_config().default_zarr_shard_size
        try:
            plan = cube.plan_zarr_shards(shard_size, strict_cropping=format_opts.strict_cropping)
        except (Py4JJavaError, PySparkException) as e:
            return self._write_unsharded(directory, _java_error_message(e))
        if plan.epsg() == -1 or not plan.aligned():
            return self._write_unsharded(directory, f"the output grid can not be shared by shards: {plan}")
        if plan.shardCount() <= 1:
            return self._write_unsharded(directory, f"the output fits in a single shard: {plan}")

        zarr_file = cube.zarr_path(str(directory), format_opts.filename_prefix)
        self._write_shards(zarr_file, plan)
        # TODO: add the bbox and temporal extent that the item of an unsharded write has
        #   (needs the JVM to describe the whole output)
        assets = cube.zarr_assets(str(directory), zarr_file, to_zip=format_opts.to_zip)
        item_id = str(uuid.uuid4())
        return {item_id: {"id": item_id, "assets": assets}}

    def _write_unsharded(self, directory, reason: str) -> Dict[str, dict]:
        _log.warning(f"save_result zarr: not computing shard by shard, because {reason}")
        return super().write_assets(directory)

    def _write_shards(self, zarr_file: str, plan) -> None:
        sc = gps.get_spark_context()
        jvm = get_jvm()
        request_id_key = jvm.org.openeo.logging.JsonLayout.RequestId()
        request_id = sc.getLocalProperty(request_id_key)
        job_group_prefix = f"{get_job_id(default='zarr')}-shard"
        shards = [plan.shards().get(i) for i in range(plan.shardCount())]
        count = len(shards)
        _log.info(f"save_result zarr: computing {plan} in {count} shards, {self._parallelism} at a time")
        start = time.time()

        def job_group(shard_info) -> str:
            return f"{job_group_prefix}-{shard_info.index()}"

        def write_shard(shard_info, reference):
            index = shard_info.index()
            shard = ZarrShard(
                index=index,
                count=count,
                bbox=(shard_info.xmin(), shard_info.ymin(), shard_info.xmax(), shard_info.ymax()),
                epsg=plan.epsg(),
            )
            if request_id is not None:
                mdc_include(sc, get_jvm(), request_id_key, request_id)
            sc.setJobGroup(job_group(shard_info), f"zarr shard {index + 1}/{count}", interruptOnCancel=True)
            shard_start = time.time()
            _log.info(f"save_result zarr: shard {index + 1}/{count} started: {shard_info}")
            result = self._evaluate_shard(shard)
            shard_cube = result.cube if isinstance(result, RasterCubeResult) else None
            if not isinstance(shard_cube, GeopysparkDataCube):
                raise RuntimeError(f"Shard {index + 1}/{count} did not evaluate to a cube but to {result!r}")
            shard_result = shard_cube.save_zarr_shard(zarr_file, plan, shard_info, reference=reference)
            _log.info(
                f"save_result zarr: shard {index + 1}/{count} done in {time.time() - shard_start:.1f}s: {shard_result}"
            )
            return shard_result

        def cancel(shard_info) -> None:
            _log.warning(f"save_result zarr: cancelling shard {shard_info.index() + 1}/{count}")
            sc.cancelJobGroup(job_group(shard_info))

        # The first shard with data creates the structure of the store. The others only add chunks to it, in parallel.
        leader = None
        position = 0
        while leader is None and position < count:
            shard_result = run_bounded(
                [shards[position]], lambda s: write_shard(s, None), parallelism=1, cancel=cancel
            )[0]
            position += 1
            if shard_result.metadataWritten():
                leader = shard_result
        if leader is None:
            raise OpenEOApiException(
                status_code=400, code="NoDataAvailable", message="save_result zarr: the output has no data"
            )

        followers = run_bounded(
            shards[position:], lambda s: write_shard(s, leader), parallelism=self._parallelism, cancel=cancel
        )
        chunks = leader.chunksWritten() + sum(f.chunksWritten() for f in followers)

        jvm.org.openeo.geotrellis.zarr.ZarrWriter.finalizeZarr(zarr_file, leader)
        _log.info(f"save_result zarr: {count} shards, {chunks} chunks written in {time.time() - start:.1f}s")


@dataclasses.dataclass(frozen=True)
class ShardedEvaluation:
    result: Any
    tracer: DryRunDataTracer


def evaluate_sharded(
    process_graph: dict,
    *,
    evaluate: Callable[[ZarrShard, DryRunDataTracer], Any],
    parallelism: int,
) -> Optional[ShardedEvaluation]:
    """
    Evaluate the process graph of a job that is to be computed shard by shard.

    :param process_graph: the process graph, which is not modified
    :param evaluate: evaluates a copy of the process graph for the given shard, with the given tracer
    :return: the result, which computes the shards when it is written, together with the tracer of its evaluation;
        None if the process graph can not be computed shard by shard.
        The result is a plain, but fixed grid, result if it turns out only after the evaluation.
    """
    if reason := ineligibility_reason(process_graph):
        _log.warning(f"save_result zarr: not computing shard by shard, because {reason}")
        return None

    tracer = DryRunDataTracer()
    try:
        result = evaluate(ZarrShard.whole_output(), tracer)
    except ZarrShardingNotPossible as e:
        _log.warning(f"save_result zarr: not computing shard by shard: {e.message}")
        return None

    if not (
        isinstance(result, RasterCubeResult)
        and result.is_format("zarr")
        and isinstance(result.cube, GeopysparkDataCube)
    ):
        _log.warning(f"save_result zarr: not computing shard by shard, because the result is {result!r}")
        return ShardedEvaluation(result, tracer)

    def evaluate_shard(shard: ZarrShard) -> Any:
        return evaluate(shard, DryRunDataTracer())

    sharded = ShardedZarrSaveResult.from_result(result, evaluate_shard=evaluate_shard, parallelism=parallelism)
    return ShardedEvaluation(sharded, tracer)
