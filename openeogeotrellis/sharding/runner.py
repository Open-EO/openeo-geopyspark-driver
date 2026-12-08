import dataclasses
import logging
import time
from typing import Any, Callable, List, Optional

import geopyspark as gps
from openeo_driver.dry_run import DryRunDataTracer
from openeo_driver.save_result import RasterCubeResult, SaveResult
from py4j.protocol import Py4JJavaError
from pyspark.errors import PySparkException

from openeogeotrellis.config import get_backend_config
from openeogeotrellis.geopysparkdatacube import GeopysparkDataCube
from openeogeotrellis.job_results.items import SaveResultFormatOptions
from openeogeotrellis.sharding.eligibility import ineligibility_reason
from openeogeotrellis.sharding.execution import java_error_message, run_bounded
from openeogeotrellis.sharding.plan import Shard, ShardingNotPossible, plan_shards, shards_of
from openeogeotrellis.sharding.writers import ShardWriter, shard_writer_for, shardable_formats
from openeogeotrellis.util.runtime import get_job_id
from openeogeotrellis.utils import get_jvm, mdc_include

_log = logging.getLogger(__name__)


@dataclasses.dataclass(frozen=True)
class ShardedEvaluation:
    """The evaluation of the whole output, which is not computed, and the runner that computes it shard by shard."""

    result: Any
    tracer: DryRunDataTracer
    runner: "ShardedJobRunner"


class ShardedJobRunner:
    """
    Computes and writes the results of a batch job shard by shard (see ``write_all``), with a separate evaluation of the
    process graph per shard.
    """

    def __init__(self, *, evaluate_shard: Callable[[Shard], List[SaveResult]], parallelism: int):
        """
        :param evaluate_shard: evaluates a copy of the process graph for the given shard, returns its results
        """
        self._evaluate_shard = evaluate_shard
        self._parallelism = parallelism

    @classmethod
    def try_create(
        cls,
        process_graph: dict,
        *,
        evaluate: Callable[[Shard, DryRunDataTracer], Any],
        wrap: Callable[[Any], List[SaveResult]],
        parallelism: int,
    ) -> Optional[ShardedEvaluation]:
        """
        Evaluate the process graph of a job that is to be computed shard by shard.

        :param process_graph: the process graph, which is not modified
        :param evaluate: evaluates a copy of the process graph for the given shard, with the given tracer
        :param wrap: turns an evaluation result into ``SaveResult``s, see ``wrap_evaluation_result``
        :return: the evaluation of the whole output (with the tile grid that shards share) and the runner;
            None if the process graph can not be computed shard by shard.
        """
        if reason := ineligibility_reason(process_graph, formats=shardable_formats()):
            _log.warning(f"sharding: not computing shard by shard, because {reason}")
            return None

        tracer = DryRunDataTracer()
        try:
            result = evaluate(Shard.whole_output(), tracer)
        except ShardingNotPossible as e:
            _log.warning(f"sharding: not computing shard by shard, because {e.reason}")
            return None

        runner = cls(evaluate_shard=lambda shard: wrap(evaluate(shard, DryRunDataTracer())), parallelism=parallelism)
        return ShardedEvaluation(result, tracer, runner)

    def write_all(self, results: List[SaveResult], directory: str) -> bool:
        """
        Compute and write the data of the results shard by shard. Their normal ``write_assets`` completes them after
        that, without computing them again.

        :return: whether the results were computed shard by shard; if not, nothing is computed (nor changed),
            so ``write_assets`` computes them the normal way.
        """
        try:
            writers, plan = self._prepare(results, directory)
        except ShardingNotPossible as e:
            _log.warning(f"sharding: not computing shard by shard, because {e.reason}")
            return False
        self._write_shards(writers, plan)
        for writer in writers:
            writer.finalize()
        return True

    @staticmethod
    def _prepare(results: List[SaveResult], directory: str):
        writers: List[ShardWriter] = []
        plan = None
        for result in results:
            if not (isinstance(result, RasterCubeResult) and isinstance(result.cube, GeopysparkDataCube)):
                raise ShardingNotPossible(f"the result is {result!r}")
            writer_class = shard_writer_for(result.format)
            if writer_class is None:
                raise ShardingNotPossible(f"format {result.format!r} can not be written shard by shard")
            format_options = SaveResultFormatOptions.parse(
                result.format, result.options, has_temporal_dimension=result.cube.metadata.has_temporal_dimension()
            )
            writer = writer_class(result, directory, format_options)
            try:
                result_plan = plan_shards(
                    result.cube,
                    shard_size=format_options.shard_size or get_backend_config().default_shard_size,
                    grid_requirement=writer.grid_requirement,
                    strict_cropping=format_options.strict_cropping,
                )
            except (Py4JJavaError, PySparkException) as e:
                raise ShardingNotPossible(java_error_message(e))
            if result_plan.epsg() == -1 or not result_plan.aligned():
                raise ShardingNotPossible(f"the output grid can not be shared by shards: {result_plan}")
            if plan is not None and result_plan.toString() != plan.toString():
                raise ShardingNotPossible(f"the results have different shards: {plan} and {result_plan}")
            plan = result_plan
            writers.append(writer)
        if plan is None:
            raise ShardingNotPossible("there are no results")
        if plan.shardCount() <= 1:
            raise ShardingNotPossible(f"the output fits in a single shard: {plan}")
        for writer in writers:
            writer.prepare(plan)
        return writers, plan

    def _write_shards(self, writers: List[ShardWriter], plan) -> None:
        sc = gps.get_spark_context()
        request_id_key = get_jvm().org.openeo.logging.JsonLayout.RequestId()
        request_id = sc.getLocalProperty(request_id_key)
        job_group_prefix = f"{get_job_id(default='job')}-shard"
        shards = shards_of(plan)
        count = len(shards)
        _log.info(f"sharding: computing {plan} in {count} shards, {self._parallelism} at a time")
        start = time.time()

        def job_group(shard: Shard) -> str:
            return f"{job_group_prefix}-{shard.index}"

        def write_shard(shard_and_java_shard) -> int:
            shard, java_shard = shard_and_java_shard
            if request_id is not None:
                mdc_include(sc, get_jvm(), request_id_key, request_id)
            sc.setJobGroup(job_group(shard), f"shard {shard.index + 1}/{count}", interruptOnCancel=True)
            shard_start = time.time()
            _log.info(f"sharding: shard {shard.index + 1}/{count} started: {java_shard}")
            shard_results = self._evaluate_shard(shard)
            if len(shard_results) != len(writers):
                raise RuntimeError(
                    f"Shard {shard.index + 1}/{count} has {len(shard_results)} results instead of {len(writers)}"
                )
            written = 0
            # the evaluation of a shard yields its results in the same order as the evaluation of the whole output
            for writer, shard_result in zip(writers, shard_results):
                if not (
                    isinstance(shard_result, RasterCubeResult)
                    and isinstance(shard_result.cube, GeopysparkDataCube)
                    and shard_result.format == writer.result.format
                ):
                    raise RuntimeError(f"Shard {shard.index + 1}/{count} has an unexpected result {shard_result!r}")
                written += writer.write_shard(shard_result.cube, java_shard)
            _log.info(
                f"sharding: shard {shard.index + 1}/{count} done in {time.time() - shard_start:.1f}s, {written} written"
            )
            return written

        def cancel(shard_and_java_shard) -> None:
            shard, _ = shard_and_java_shard
            _log.warning(f"sharding: cancelling shard {shard.index + 1}/{count}")
            sc.cancelJobGroup(job_group(shard))

        # As long as an output needs it, shards are written one by one, e.g. until the first shard with data
        # has created the structure of the output. The other shards are written in parallel.
        total = 0
        position = 0
        while position < count and any(writer.needs_initialising_shard for writer in writers):
            total += run_bounded([shards[position]], write_shard, parallelism=1, cancel=cancel)[0]
            position += 1
        total += sum(run_bounded(shards[position:], write_shard, parallelism=self._parallelism, cancel=cancel))
        _log.info(f"sharding: {count} shards, {total} written in {time.time() - start:.1f}s")
