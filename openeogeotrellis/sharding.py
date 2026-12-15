"""
Computing the single output of a batch job shard by shard (opt-in, job option ``sharding``).

The process graph is evaluated once per shard, with the load of the collection restricted to the area of that shard,
so every shard is a separate, much smaller Spark job. At most ``shard-parallelism`` of them run at the same time.
All shards use the tile grid that the unsharded save would have used, so the result is the same.
Writing the shards is specific to the output format, see ``ShardedSaveResult`` (only Zarr for now).

Whenever a job can not be sharded safely, it is computed the normal way and the reason is logged.
"""

import dataclasses
import logging
import math
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Tuple, Type, TypeVar, Union

import geopyspark as gps
from openeo_driver.backend import LoadParameters
from openeo_driver.dry_run import DryRunDataTracer
from openeo_driver.errors import OpenEOApiException
from openeo_driver.save_result import RasterCubeResult
from openeo_driver.util.logging import UserFacingLogger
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


class ShardingNotPossible(OpenEOApiException):
    """The job can not be computed shard by shard; it has to be computed the normal way."""

    status_code = 400
    code = "ShardingNotPossible"

    def __init__(self, reason: str):
        super().__init__(message=f"Computing the output shard by shard is not possible: {reason}")


_RESAMPLE_HALO_PIXELS: Dict[str, float] = {
    "near": 0.0,
    "bilinear": 2.0,
    "average": 2.0,
    "mode": 2.0,
    "min": 2.0,
    "max": 2.0,
    "med": 2.0,
    "q1": 2.0,
    "q3": 2.0,
    "cubic": 4.0,
    "cubicspline": 4.0,
    "lanczos": 4.0,
}


def _halo_pixels(load_params: LoadParameters) -> Tuple[float, float]:
    """Spatial halo (in output pixels, `(x, y)`) needed around a shard's extent to avoid seam artifacts."""
    halo_x = 0.0
    halo_y = 0.0
    if load_params.pixel_buffer is not None:
        halo_x = max(halo_x, float(load_params.pixel_buffer[0]))
        halo_y = max(halo_y, float(load_params.pixel_buffer[1]))
    custom_mask = load_params.custom_mask
    if isinstance(custom_mask, dict) and custom_mask:
        mask_px = max(
            float(custom_mask.get("erosion_kernel_size") or 0),
            float(custom_mask.get("kernel1_size") or 0) / 2.0,
            float(custom_mask.get("kernel2_size") or 0) / 2.0,
        )
        halo_x = max(halo_x, mask_px)
        halo_y = max(halo_y, mask_px)
    if load_params.target_crs is not None or load_params.target_resolution is not None:
        resample_px = _RESAMPLE_HALO_PIXELS.get(str(load_params.resample_method or "near").lower(), 4.0)
        halo_x = max(halo_x, resample_px)
        halo_y = max(halo_y, resample_px)
    return (halo_x, halo_y)


@dataclasses.dataclass(frozen=True)
class Shard:
    """
    The part of an output that a process graph evaluation (see ``EVAL_ENV_KEY.SHARD``) is restricted to.
    Without a bounding box, the evaluation is not restricted, but it does use the tile grid that all shards have to share.
    """

    index: int = 0
    count: int = 1
    bbox: Optional[Tuple[float, float, float, float]] = None  # west, south, east, north
    epsg: Optional[int] = None  # CRS of the bounding box
    output_bbox: Optional[Tuple[float, float, float, float]] = dataclasses.field(default=None, repr=False)
    cell_size: Optional[Tuple[float, float]] = dataclasses.field(default=None, repr=False)
    feature_cache: Any = dataclasses.field(default=None, compare=False, hash=False, repr=False)

    @classmethod
    def whole_output(cls, feature_cache: Any = None) -> "Shard":
        return cls(feature_cache=feature_cache)

    def restrict_load_params(self, load_params: LoadParameters) -> LoadParameters:
        if self.bbox is None:
            return load_params
        west, south, east, north = self.bbox
        halo_x_px, halo_y_px = _halo_pixels(load_params)
        if (halo_x_px > 0 or halo_y_px > 0) and self.cell_size is not None:
            halo_x = math.ceil(halo_x_px) * self.cell_size[0]
            halo_y = math.ceil(halo_y_px) * self.cell_size[1]
            west -= halo_x
            south -= halo_y
            east += halo_x
            north += halo_y
            if self.output_bbox is not None:
                out_west, out_south, out_east, out_north = self.output_bbox
                west = max(west, out_west)
                south = max(south, out_south)
                east = min(east, out_east)
                north = min(north, out_north)
        restricted = load_params.copy()
        restricted.spatial_extent = {
            "west": west,
            "south": south,
            "east": east,
            "north": north,
            "crs": f"EPSG:{self.epsg}",
        }
        return restricted


def _sharded_save_result_types() -> Dict[str, Type["ShardedSaveResult"]]:
    """The output formats (lower case) that can be computed shard by shard, with the type that writes their shards."""
    # imported here, because the format specific implementations build on this module
    from openeogeotrellis.zarr_sharding import ShardedZarrSaveResult

    return {"zarr": ShardedZarrSaveResult}


# Processes that act pixel/tile-locally, along a non-spatial dimension, or with a bounded spatial halo that
# ``Shard.restrict_load_params`` injects at load time and ``ZarrWriter.saveZarrShardGeneric`` crops back at write time.
# Left out on purpose:
# - processes with geometries (filter_spatial, aggregate_spatial, mask_polygon, ...): loaders load geometries in
#   LoadParameters.aggregate_spatial_geometries rather than only the shard extent.
# - mid-graph reprojection (resample_spatial with projection after a pushdown blocker): reprojecting a shard's
#   layout independently would shift the output tile grid.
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
    "mask",
    "merge_cubes",
    "apply_kernel",
    "to_scl_dilation_mask",
    "mask_scl_dilation",
    "apply_neighborhood",
    "resample_spatial",
    "save_result",
}
_RESAMPLE_PUSHDOWN_SAFE = {"load_collection", "filter_bbox", "filter_temporal", "filter_bands", "resample_spatial"}
_DIMENSION_PROCESSES = {"apply_dimension", "reduce_dimension"}
_SPATIAL_DIMENSIONS = {"x", "y"}
_CALLBACK_PROCESSES = {
    "absolute", "add", "and", "array_create", "array_element", "between", "ceil", "clip", "count", "divide", "eq",
    "exp", "first", "floor", "gt", "gte", "if", "int", "is_nan", "is_nodata", "is_valid", "last", "linear_scale_range",
    "ln", "log", "lt", "lte", "max", "mean", "median", "min", "mod", "multiply", "neq", "normalized_difference",
    "not", "or", "power", "product", "round", "sd", "sgn", "sqrt", "subtract", "sum", "variance", "xor",
}  # fmt: skip


def _is_single_node_udf(sub_graph: dict) -> bool:
    return len(sub_graph) == 1 and next(iter(sub_graph.values())).get("process_id") == "run_udf"


def _apply_neighborhood_ineligibility(node_id: str, arguments: dict) -> Optional[str]:
    size = arguments.get("size")
    if not isinstance(size, list):
        return f"apply_neighborhood (node {node_id!r}) requires an explicit spatial size list"
    size_by_dim = {str(entry.get("dimension", "")).lower(): entry for entry in size if isinstance(entry, dict)}
    for dim in _SPATIAL_DIMENSIONS:
        entry = size_by_dim.get(dim)
        if not entry or entry.get("unit") != "px":
            return f"apply_neighborhood (node {node_id!r}) requires pixel size for dimension {dim!r}"
        value = entry.get("value")
        if not isinstance(value, (int, float)) or isinstance(value, bool) or value <= 0:
            return f"apply_neighborhood (node {node_id!r}) requires a positive numeric size for dimension {dim!r}"
    overlap = arguments.get("overlap") or []
    if not isinstance(overlap, list):
        return f"apply_neighborhood (node {node_id!r}) has invalid overlap"
    for entry in overlap:
        if isinstance(entry, dict) and str(entry.get("dimension", "")).lower() in _SPATIAL_DIMENSIONS:
            value = entry.get("value")
            if value not in (None, 0, 0.0) and entry.get("unit") != "px":
                return f"apply_neighborhood (node {node_id!r}) requires pixel overlap for spatial dimensions"
    return None


def _can_pushdown_resample(graph: dict, node_id: str) -> bool:
    visited = set()
    current = node_id
    while current is not None:
        if current in visited or current not in graph:
            return False
        visited.add(current)
        node = graph[current]
        pid = node.get("process_id")
        if pid not in _RESAMPLE_PUSHDOWN_SAFE:
            return False
        if pid == "load_collection":
            return True
        data_ref = (node.get("arguments") or {}).get("data")
        if isinstance(data_ref, dict) and isinstance(data_ref.get("from_node"), str):
            current = data_ref["from_node"]
        else:
            return False
    return False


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
    Why the output of this process graph can not be computed shard by shard, judging by the process graph only;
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
            if process_id == "apply_neighborhood":
                if reason := _apply_neighborhood_ineligibility(node_id, arguments):
                    return reason
            if process_id == "resample_spatial":
                if arguments.get("method") == "geocode":
                    return f"resample_spatial with method 'geocode' (node {node_id!r}) is not supported"
                if arguments.get("projection") is not None and not _can_pushdown_resample(graph, node_id):
                    return (
                        f"resample_spatial with projection (node {node_id!r}) is only supported when "
                        "pushed down to load_collection"
                    )
            if process_id == "save_result":
                save_results.append(arguments.get("format"))
            for sub_graph in _nested_graphs(arguments):
                if process_id == "apply_neighborhood" and _is_single_node_udf(sub_graph):
                    continue
                if reason := check(sub_graph, nested=True):
                    return reason
        return None

    if reason := check(process_graph, nested=False):
        return reason
    if len(save_results) != 1:
        return f"expected exactly one save_result, found {len(save_results)}"
    if not (isinstance(save_results[0], str) and save_results[0].lower() in _sharded_save_result_types()):
        return f"the save_result format {save_results[0]!r} is not supported"
    return None


class ShardTimeoutError(TimeoutError):
    """A single shard attempt exceeded its active-execution timeout."""


class _Skipped(Exception):
    """A call that was not started because another call failed."""


def _configured_cluster_cores(sc) -> Optional[int]:
    """
    Configured maximum executor cores from SparkConf (`maxExecutors` or `executor.instances` times `executor.cores`).
    Returns None when neither is configured (e.g. local mode), so task-based back pressure never caps off
    `sc.defaultParallelism` when dynamic allocation starts at a small `minExecutors`.
    """
    try:
        conf = sc.getConf()
        max_exec = conf.get("spark.dynamicAllocation.maxExecutors", "") or conf.get("spark.executor.instances", "")
        if not max_exec:
            return None
        max_exec_int = int(max_exec)
        if max_exec_int <= 0:
            return None
        cores = int(conf.get("spark.executor.cores", "") or 1)
        return max(1, max_exec_int * max(1, cores))
    except Exception:
        return None


def _active_and_pending_tasks(sc) -> Optional[int]:
    """Current number of active + pending tasks across all active Spark stages, or None if unavailable."""
    try:
        tracker = sc.statusTracker()
        total = 0
        for stage_id in tracker.getActiveStageIds():
            info = tracker.getStageInfo(stage_id)
            if info is not None:
                total += max(0, int(info.numTasks) - int(info.numCompletedTasks))
        return total
    except Exception:
        return None


class SparkTaskBackpressure:
    """
    Dynamic task-based back pressure gate for shard submission.

    Targets `backlog_factor * configured_max_cores` active+pending tasks across the cluster (never capping off
    `sc.defaultParallelism` so dynamic allocation can still scale up from `minExecutors`), and always allows
    submitting when `in_flight == 0` to prevent deadlock.
    """

    def __init__(self, sc, *, backlog_factor: float = 2.0, target_tasks: Optional[int] = None):
        self._sc = sc
        if target_tasks is not None:
            self.target_tasks: Optional[int] = max(1, int(target_tasks))
        else:
            cores = _configured_cluster_cores(sc)
            self.target_tasks = max(1, int(math.ceil(cores * backlog_factor))) if cores is not None else None

    def can_submit(self, in_flight: int) -> bool:
        if in_flight <= 0 or self.target_tasks is None:
            return True
        backlog = _active_and_pending_tasks(self._sc)
        if backlog is None:
            return True
        return backlog < self.target_tasks


def run_bounded(
    items: Sequence[T],
    function: Callable[[T], R],
    *,
    parallelism: int,
    cancel: Optional[Callable[[T], None]] = None,
    can_submit: Optional[Callable[[int], bool]] = None,
    poll_interval_seconds: float = 0.5,
) -> List[R]:
    """
    Call ``function`` for each item, with at most ``parallelism`` calls at the same time. An item is only submitted once
    there is room for it (and ``can_submit(in_flight)`` returns True, if provided), so the number of pending calls is
    bounded as well (back pressure).

    The first failure is raised, after the calls that were already running have ended: it prevents new calls from
    starting and ``cancel`` is called with every item that is still running.

    :return: the results, in the order of the items
    """
    lock = threading.Lock()
    cond = threading.Condition(lock)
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
            with cond:
                first_failure = not failures
                failures.append(e)
                others = [other for p, other in running.items() if p != position]
                cond.notify_all()
            if first_failure and cancel:
                for other in others:
                    try:
                        cancel(other)
                    except Exception:
                        _log.warning(f"Failed to cancel {other!r}", exc_info=True)
        finally:
            with cond:
                running.pop(position, None)
                cond.notify_all()

    with ThreadPoolExecutor(max_workers=parallelism, thread_name_prefix="shard") as pool:
        for position, item in enumerate(items):
            with cond:
                while not failures:
                    in_flight = len(running)
                    if in_flight >= parallelism:
                        cond.wait()
                        continue
                    if can_submit is not None and not can_submit(in_flight):
                        cond.wait(timeout=poll_interval_seconds)
                        continue
                    break
                if failures:
                    break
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


_NON_RETRYABLE_JAVA_EXCEPTIONS = frozenset(
    {
        "java.lang.IllegalArgumentException",
        "java.lang.IllegalStateException",
        "java.lang.UnsupportedOperationException",
    }
)


def _is_retryable_shard_error(exc: BaseException) -> bool:
    """
    Whether a shard failure looks transient (executor loss, Spark stage/task failure, I/O error) and is worth
    retrying in-driver, versus deterministic user/configuration/invariant errors that should fail immediately.
    """
    if not isinstance(exc, Exception):
        return False
    if isinstance(exc, (OpenEOApiException, SyntaxError, TypeError, ValueError, KeyError, AttributeError, NameError)):
        return False
    if isinstance(exc, Py4JJavaError):
        try:
            java_cls = exc.java_exception.getClass().getName()
            if java_cls in _NON_RETRYABLE_JAVA_EXCEPTIONS:
                return False
        except Exception:
            pass
    return True


def _error_summary(exc: BaseException) -> str:
    if isinstance(exc, (Py4JJavaError, PySparkException)):
        return f"{type(exc).__name__}: {_java_error_message(exc)}"
    return f"{type(exc).__name__}: {exc}"


class ShardedSaveResult(RasterCubeResult):
    """
    The result of a process graph that saves a single data cube, computed shard by shard when it is written.

    ``cube`` is the cube of the whole output. It is never computed (but for the fallback to an unsharded write):
    its metadata describes the output and it determines the shards.
    Subclasses write the shards in their output format, see ``_write_shard`` and ``_finalize``.
    """

    _evaluate_shard: Callable[[Shard], Any]
    _parallelism: int
    _retries: int = 0
    _retry_backoff_seconds: float = 1.0
    _shard_timeout_seconds: Optional[float] = None
    _feature_cache: Any = None

    @classmethod
    def from_result(
        cls,
        result: RasterCubeResult,
        *,
        evaluate_shard: Callable[[Shard], Any],
        parallelism: int,
        retries: int = 0,
        retry_backoff_seconds: float = 1.0,
        shard_timeout_seconds: Optional[float] = None,
        feature_cache: Any = None,
    ) -> "ShardedSaveResult":
        sharded = cls.__new__(cls)
        sharded.__dict__.update(result.__dict__)  # also the state that is set on the result later (options, exports)
        sharded._evaluate_shard = evaluate_shard
        sharded._parallelism = parallelism
        sharded._retries = retries
        sharded._retry_backoff_seconds = retry_backoff_seconds
        sharded._shard_timeout_seconds = shard_timeout_seconds
        sharded._feature_cache = feature_cache
        return sharded

    def write_assets(self, directory: Union[str, Path]) -> Dict[str, dict]:
        cube: GeopysparkDataCube = self.cube
        format_opts = SaveResultFormatOptions.parse(
            self.format, self.options, has_temporal_dimension=cube.metadata.has_temporal_dimension()
        )

        if format_opts.batch_mode and writes_to_job_bucket(self.options) and not self._supports_job_bucket(format_opts):
            return self._write_unsharded(directory, "writing to the S3 job bucket is not supported")
        default_shard_size = get_backend_config().default_shard_size
        configured_shard_size = format_opts.shard_size or {}
        shard_size_y = configured_shard_size.get("y", default_shard_size)
        shard_size_x = configured_shard_size.get("x", default_shard_size)
        if format_opts.chunk_size:
            chunk_y = format_opts.chunk_size.get("y")
            chunk_x = format_opts.chunk_size.get("x")
            if (chunk_y and shard_size_y % chunk_y != 0) or (chunk_x and shard_size_x % chunk_x != 0):
                return self._write_unsharded(
                    directory,
                    f"shard_size ({shard_size_y}x{shard_size_x}) is not a multiple of chunk_size ({chunk_y}x{chunk_x})",
                )
        try:
            plan = cube.plan_shards(shard_size_y, shard_size_x, strict_cropping=format_opts.strict_cropping)
        except (Py4JJavaError, PySparkException) as e:
            return self._write_unsharded(directory, _java_error_message(e))
        if plan.epsg() == -1 or not plan.aligned():
            return self._write_unsharded(directory, f"the output grid can not be shared by shards: {plan}")
        if plan.shardCount() <= 1:
            return self._write_unsharded(directory, f"the output fits in a single shard: {plan}")

        _log.info(
            f"save_result {self.format}: computing {plan} in {plan.shardCount()} shards, {self._parallelism} at a time"
        )
        try:
            return self._write_shards(directory, format_opts, plan)
        except ShardingNotPossible as e:
            return self._write_unsharded(directory, e.message)

    def _write_shards(self, directory: Union[str, Path], format_opts: SaveResultFormatOptions, plan) -> Dict[str, dict]:
        """
        Compute (see ``_compute_shards``) and write all shards of the plan (a JVM ``ShardPlan``) to ``directory``.

        If ``_init_output`` initialises the output up front, all shards run in parallel immediately. Otherwise,
        shards are written one by one until one has data (the leader) and the remaining shards (followers) run
        in parallel against it. See the JVM ``ShardResult``.

        :return: the items, like ``write_assets``
        """
        shards = [plan.shards().get(i) for i in range(plan.shardCount())]
        start = time.time()

        def write(reference) -> Callable[[GeopysparkDataCube, Any], Any]:
            return lambda shard_cube, shard_info: self._write_shard(
                shard_cube, directory, format_opts, plan, shard_info, reference=reference
            )

        init_result = self._init_output(directory, format_opts, plan)
        if init_result is not None:
            try:
                results = self._compute_shards(plan, shards, write(init_result), parallelism=self._parallelism)
            except BaseException:
                self._abort_output(directory, format_opts, init_result)
                raise
            tiles = sum(r.tilesWritten() for r in results)
            if tiles == 0:
                self._abort_output(directory, format_opts, init_result)
                raise OpenEOApiException(
                    status_code=400,
                    code="NoDataAvailable",
                    message=f"save_result {self.format}: the output has no data",
                )
            items = self._finalize(directory, format_opts, init_result, results)
            _log.info(
                f"save_result {self.format}: {len(shards)} shards, {tiles} tiles written in {time.time() - start:.1f}s"
            )
            return items

        leader = None
        position = 0
        while leader is None and position < len(shards):
            shard_result = self._compute_shards(plan, [shards[position]], write(None), parallelism=1)[0]
            position += 1
            if shard_result.initialisedOutput():
                leader = shard_result
        if leader is None:
            raise OpenEOApiException(
                status_code=400, code="NoDataAvailable", message=f"save_result {self.format}: the output has no data"
            )

        followers = self._compute_shards(plan, shards[position:], write(leader), parallelism=self._parallelism)
        tiles = leader.tilesWritten() + sum(f.tilesWritten() for f in followers)
        items = self._finalize(directory, format_opts, leader, [leader, *followers])
        _log.info(
            f"save_result {self.format}: {len(shards)} shards, {tiles} tiles written in {time.time() - start:.1f}s"
        )
        return items

    def _supports_job_bucket(self, format_opts: SaveResultFormatOptions) -> bool:
        """Whether this sharded writer can write straight to the S3 job bucket."""
        return False

    def _init_output(
        self,
        directory: Union[str, Path],
        format_opts: SaveResultFormatOptions,
        plan,
    ):
        """
        Optionally initialise the output on the driver before any shard runs, returning a JVM ``ShardResult``
        reference so all shards can run in parallel immediately. Return ``None`` to use leader-first init.
        """
        return None

    def _abort_output(
        self,
        directory: Union[str, Path],
        format_opts: SaveResultFormatOptions,
        init_result,
    ) -> None:
        """Clean up an output created by ``_init_output`` when all shards are empty or a shard fails."""

    def _write_shard(
        self,
        shard_cube: GeopysparkDataCube,
        directory: Union[str, Path],
        format_opts: SaveResultFormatOptions,
        plan,
        shard_info,
        *,
        reference,
    ):
        """
        Write the cube of one shard (a JVM ``ShardInfo``) of the plan to the output.

        :param reference: the JVM ``ShardResult`` of the leader or ``_init_output``; None if not initialised yet
        :return: the JVM ``ShardResult`` of the shard
        """
        raise NotImplementedError

    def _finalize(
        self,
        directory: Union[str, Path],
        format_opts: SaveResultFormatOptions,
        leader,
        shard_results: Sequence = (),
    ) -> Dict[str, dict]:
        """
        Complete the output, once all shards are written.

        :param leader: the JVM ``ShardResult`` that initialised the output
        :param shard_results: the JVM ``ShardResult``s of all computed shards
        :return: the items, like ``write_assets``
        """
        raise NotImplementedError

    def _write_unsharded(self, directory, reason: str) -> Dict[str, dict]:
        _log.warning(f"save_result {self.format}: not computing shard by shard, because {reason}")
        return super().write_assets(directory)

    def _compute_shards(
        self,
        plan,
        shards: Sequence,
        write: Callable[[GeopysparkDataCube, Any], R],
        *,
        parallelism: int,
    ) -> List[R]:
        """
        Evaluate the process graph for each of the given shards (JVM ``ShardInfo``s) of the plan and call ``write``
        with the resulting cube and the shard, at most ``parallelism`` shards at the same time (see ``run_bounded``).
        Every shard is a separate Spark job group, which is cancelled if another shard fails.

        :return: the results of ``write``, in the order of the shards
        """
        sc = gps.get_spark_context()
        jvm = get_jvm()
        request_id_key = jvm.org.openeo.logging.JsonLayout.RequestId()
        request_id = sc.getLocalProperty(request_id_key)
        job_group_prefix = f"{get_job_id(default='output')}-shard"
        count = plan.shardCount()
        output_extent = plan.outputExtent()
        output_bbox = (output_extent.xmin(), output_extent.ymin(), output_extent.xmax(), output_extent.ymax())
        cell_size = (output_extent.width() / plan.cols(), output_extent.height() / plan.rows())
        max_attempts = 1 + max(0, self._retries)
        aborted = threading.Event()
        progress_lock = threading.Lock()
        completed_shards = 0
        milestone_step = max(1, count // 10)
        batch_start = time.monotonic()
        backpressure = SparkTaskBackpressure(sc)

        def job_group(shard_info) -> str:
            return f"{job_group_prefix}-{shard_info.index()}"

        def compute_shard(shard_info):
            nonlocal completed_shards
            index = shard_info.index()
            shard = Shard(
                index=index,
                count=count,
                bbox=(shard_info.xmin(), shard_info.ymin(), shard_info.xmax(), shard_info.ymax()),
                epsg=plan.epsg(),
                output_bbox=output_bbox,
                cell_size=cell_size,
                feature_cache=self._feature_cache,
            )
            for attempt in range(1, max_attempts + 1):
                if aborted.is_set():
                    raise _Skipped()
                if request_id is not None:
                    mdc_include(sc, get_jvm(), request_id_key, request_id)
                attempt_suffix = f" (attempt {attempt}/{max_attempts})" if attempt > 1 else ""
                group_id = job_group(shard_info)
                sc.setJobGroup(
                    group_id,
                    f"shard {index + 1}/{count}{attempt_suffix}",
                    interruptOnCancel=True,
                )
                shard_start = time.time()
                _log.info(f"save_result {self.format}: shard {index + 1}/{count}{attempt_suffix} started: {shard_info}")
                timed_out = threading.Event()
                timer: Optional[threading.Timer] = None
                if self._shard_timeout_seconds is not None:

                    def on_timeout(gid=group_id, evt=timed_out, idx=index):
                        evt.set()
                        _log.warning(
                            f"save_result {self.format}: shard {idx + 1}/{count}{attempt_suffix} "
                            f"exceeded active timeout ({self._shard_timeout_seconds:.1f}s); cancelling job group {gid}"
                        )
                        try:
                            sc.cancelJobGroup(gid)
                        except Exception:
                            _log.warning(f"Failed to cancel timed-out job group {gid}", exc_info=True)

                    timer = threading.Timer(self._shard_timeout_seconds, on_timeout)
                    timer.daemon = True
                    timer.start()
                try:
                    result = self._evaluate_shard(shard)
                    shard_cube = result.cube if isinstance(result, RasterCubeResult) else None
                    if not isinstance(shard_cube, GeopysparkDataCube):
                        raise RuntimeError(f"Shard {index + 1}/{count} did not evaluate to a cube but to {result!r}")
                    written = write(shard_cube, shard_info)
                    if timed_out.is_set():
                        raise ShardTimeoutError(
                            f"shard {index + 1}/{count} exceeded active timeout of {self._shard_timeout_seconds:.1f}s"
                        )
                    with progress_lock:
                        completed_shards += 1
                        done = completed_shards
                    elapsed = time.monotonic() - batch_start
                    pct = 100.0 * done / count
                    _log.info(
                        f"save_result {self.format}: shard {index + 1}/{count}{attempt_suffix} done in "
                        f"{time.time() - shard_start:.1f}s ({done}/{count} shards, {pct:.1f}%, elapsed {elapsed:.1f}s): {written}"
                    )
                    if done == count or done % milestone_step == 0:
                        UserFacingLogger(_log).info(
                            f"Sharded output progress: {done}/{count} shards completed ({pct:.0f}%)."
                        )
                    return written
                except BaseException as exc:
                    if timed_out.is_set() and not isinstance(exc, ShardTimeoutError):
                        exc = ShardTimeoutError(
                            f"shard {index + 1}/{count} exceeded active timeout of {self._shard_timeout_seconds:.1f}s"
                        )
                    can_retry = attempt < max_attempts and not aborted.is_set() and _is_retryable_shard_error(exc)
                    if can_retry:
                        delay = self._retry_backoff_seconds * (2 ** (attempt - 1))
                        _log.warning(
                            f"save_result {self.format}: shard {index + 1}/{count} "
                            f"(bbox={shard.bbox}, epsg={shard.epsg}) failed on attempt {attempt}/{max_attempts}: "
                            f"{_error_summary(exc)}; retrying in {delay:.1f}s"
                        )
                        if delay > 0 and aborted.wait(timeout=delay):
                            raise _Skipped()
                        continue
                    _log.error(
                        f"save_result {self.format}: shard {index + 1}/{count} "
                        f"(bbox={shard.bbox}, epsg={shard.epsg}) failed permanently after "
                        f"{attempt}/{max_attempts} attempt(s): {_error_summary(exc)}"
                    )
                    aborted.set()
                    raise
                finally:
                    if timer is not None:
                        timer.cancel()

        def cancel(shard_info) -> None:
            aborted.set()
            _log.warning(f"save_result {self.format}: cancelling shard {shard_info.index() + 1}/{count}")
            sc.cancelJobGroup(job_group(shard_info))

        return run_bounded(
            shards,
            compute_shard,
            parallelism=parallelism,
            cancel=cancel,
            can_submit=backpressure.can_submit if backpressure.target_tasks is not None else None,
        )


@dataclasses.dataclass(frozen=True)
class ShardedEvaluation:
    result: Any
    tracer: DryRunDataTracer


def _new_feature_cache() -> Any:
    """Create a per-job JVM ``OpenSearchFeatureCache`` if a SparkContext/JVM is active, else None."""
    try:
        if gps.get_spark_context() is None:
            return None
        return get_jvm().org.openeo.opensearch.OpenSearchFeatureCache()
    except Exception:
        return None


def evaluate_sharded(
    process_graph: dict,
    *,
    evaluate: Callable[[Shard, DryRunDataTracer], Any],
    parallelism: int,
    retries: int = 0,
    retry_backoff_seconds: float = 1.0,
    shard_timeout_seconds: Optional[float] = None,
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
        _log.warning(f"save_result: not computing shard by shard, because {reason}")
        return None

    feature_cache = _new_feature_cache()
    tracer = DryRunDataTracer()
    try:
        result = evaluate(Shard.whole_output(feature_cache=feature_cache), tracer)
    except ShardingNotPossible as e:
        _log.warning(f"save_result: not computing shard by shard: {e.message}")
        return None

    sharded_type = None
    if isinstance(result, RasterCubeResult) and isinstance(result.cube, GeopysparkDataCube):
        sharded_type = next((t for f, t in _sharded_save_result_types().items() if result.is_format(f)), None)
    if sharded_type is None:
        _log.warning(f"save_result: not computing shard by shard, because the result is {result!r}")
        return ShardedEvaluation(result, tracer)

    def evaluate_shard(shard: Shard) -> Any:
        return evaluate(shard, DryRunDataTracer())

    sharded = sharded_type.from_result(
        result,
        evaluate_shard=evaluate_shard,
        parallelism=parallelism,
        retries=retries,
        retry_backoff_seconds=retry_backoff_seconds,
        shard_timeout_seconds=shard_timeout_seconds,
        feature_cache=feature_cache,
    )
    return ShardedEvaluation(sharded, tracer)
