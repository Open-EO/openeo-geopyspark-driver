"""
Automatic tuning of performance related job options.

1. A `JobProfile` gathers facts about the job (process graph, collections, estimated input pixels)
   and resolves the `ResourceHints` of the processes and collections involved.
2. `JobOptionTuner`s determine appropriate job options based on that profile.

When anything fails, no tuning is applied.
"""

from __future__ import annotations

import abc
import logging
from copy import deepcopy
from functools import cached_property
from typing import Callable, Dict, FrozenSet, List, Optional, Sequence, Tuple

from openeo_driver.dry_run import SourceConstraint
from openeo_driver.processes import ProcessRegistry
from openeo_driver.utils import EvalEnv

from openeogeotrellis.config import get_backend_config
from openeogeotrellis.config.job_option_tuning import BACKEND_DEFAULT, JobOptionTuning, ResourceHints
from openeogeotrellis.job_results.result_metadata import CollectNodesVisitor
from openeogeotrellis.util.byteunit import byte_string_as

_log = logging.getLogger(__name__)

DryRun = Callable[[], Tuple[EvalEnv, List[SourceConstraint]]]


class JobProfile:
    """Facts about a job. Expensive facts (dry run, pixel estimate) are only computed when needed."""

    def __init__(
        self,
        *,
        process_graph: dict,
        dry_run: DryRun,
        process_registry: ProcessRegistry,
        estimate_input_pixel: Callable[[EvalEnv, List[SourceConstraint]], Optional[float]],
        get_collection_metadata: Callable[[str], dict],
        tuning: JobOptionTuning,
    ):
        self._process_graph = process_graph
        self._dry_run = dry_run
        self._process_registry = process_registry
        self._estimate_input_pixel = estimate_input_pixel
        self._get_collection_metadata = get_collection_metadata
        self.tuning = tuning

    @cached_property
    def nodes(self) -> List[dict]:
        # deepcopy because the visitor modifies the process graph in place
        return CollectNodesVisitor().accept_process_graph(deepcopy(self._process_graph)).nodes

    @cached_property
    def is_small_job(self) -> bool:
        """
        Few process graph nodes, no UDFs or user-defined processes,
        only included collections and few estimated input pixels.
        """
        criteria = self.tuning.small_job
        if len(self.nodes) >= criteria.max_nodes:
            return False

        for node in self.nodes:
            process_id = node.get("process_id")
            if process_id == "run_udf":
                return False
            # Same resolution as `apply_process`: anything not found in the backend registry
            # (e.g. "user" namespace or remote URL namespace) is a user-defined process.
            if not self._process_registry.contains(process_id, namespace=node.get("namespace") or "backend"):
                return False

        env, source_constraints = self._dry_run()
        # Input pixels can only be estimated for load_collection, and only reliably for some collections.
        if any(
            source_id.process_id != "load_collection" or source_id.arguments[0] not in criteria.included_collections
            for source_id, _ in source_constraints
        ):
            return False
        estimated_input_pixel = self._estimate_input_pixel(env, source_constraints)
        # Unknown size (some estimate failed) could be large, so don't consider it small.
        # An estimate of 0 (e.g. no sources found, or a point extent) is suspicious, so don't consider that small either.
        return estimated_input_pixel is not None and 0 < estimated_input_pixel < criteria.max_estimated_input_pixel

    @cached_property
    def resource_hints(self) -> List[ResourceHints]:
        """Resource hints of all processes and collections in the job."""
        hints = []
        for node in self.nodes:
            if hint := self.tuning.process_hints.get(node.get("process_id")):
                hints.append(hint)
        _, source_constraints = self._dry_run()
        for source_id, _ in source_constraints:
            # Sources that are not `load_collection` are no small job, hence out of scope for tuning.
            if source_id.process_id != "load_collection":
                raise ValueError(f"No resource hints for source {source_id.process_id!r}")
            hints.append(self._collection_hint(source_id.arguments[0]))
        return hints

    def _collection_hint(self, collection_id: str, _seen: FrozenSet[str] = frozenset()) -> ResourceHints:
        if collection_id in _seen:
            raise ValueError(f"Circular collection reference {collection_id!r}")
        metadata = self._get_collection_metadata(collection_id)
        vito = metadata.get("_vito") or {}
        data_source = vito.get("data_source") or {}
        merged = data_source.get("merged_collections")
        if merged:
            # Virtual merged collection: combine the hints of the underlying collections.
            return _combine_hints([self._collection_hint(cid, _seen | {collection_id}) for cid in merged])
        if resources := vito.get("resources"):
            return ResourceHints.from_dict(resources)
        return self.tuning.data_source_type_hints.get(data_source.get("type"), ResourceHints())

    @cached_property
    def uses_python(self) -> bool:
        return any(h.uses_python for h in self.resource_hints)

    @cached_property
    def min_executor_memory_overhead_bytes(self) -> int:
        """Lower bound for executor-memoryOverhead from the config and all hints."""
        overheads = [self.tuning.memory.min_executor_memory_overhead]
        overheads += [h.min_executor_memory_overhead for h in self.resource_hints if h.min_executor_memory_overhead]
        return max(_overhead_bytes(v) for v in overheads)


def _overhead_bytes(value: str) -> int:
    if value == BACKEND_DEFAULT:
        value = get_backend_config().default_executor_memoryOverhead
    return byte_string_as(value)


def _combine_hints(hints: Sequence[ResourceHints]) -> ResourceHints:
    overheads = [h.min_executor_memory_overhead for h in hints if h.min_executor_memory_overhead]
    return ResourceHints(
        uses_python=any(h.uses_python for h in hints),
        min_executor_memory_overhead=max(overheads, key=_overhead_bytes, default=None),
    )


class JobOptionTuner(abc.ABC):
    """Determines a set of job options (and only those listed in `owned_options`) for a job."""

    name: str
    owned_options: FrozenSet[str]

    @abc.abstractmethod
    def enabled(self, tuning: JobOptionTuning) -> bool: ...

    @abc.abstractmethod
    def tune(self, profile: JobProfile) -> Dict[str, object]:
        """Job options to set, or an empty dict if the tuner does not apply."""


class MaxExecutorsTuner(JobOptionTuner):
    """Proof of concept: rigid `max-executors` for small jobs."""

    name = "max-executors"
    owned_options = frozenset({"max-executors"})

    def enabled(self, tuning: JobOptionTuning) -> bool:
        return tuning.max_executors.enabled

    def tune(self, profile: JobProfile) -> Dict[str, object]:
        if not profile.is_small_job:
            return {}
        return {"max-executors": profile.tuning.max_executors.small_job_max_executors}


class MemoryTuner(JobOptionTuner):
    """Lean memory settings for small jobs that don't use Python."""

    name = "memory"
    owned_options = frozenset({"python-memory", "executor-memory", "executor-memoryOverhead"})

    def enabled(self, tuning: JobOptionTuning) -> bool:
        return tuning.memory.enabled

    def tune(self, profile: JobProfile) -> Dict[str, object]:
        if not profile.is_small_job or profile.uses_python:
            return {}
        # TODO: scale executor-memory (in tiers) with the estimated input pixels
        overhead_mib = -(-profile.min_executor_memory_overhead_bytes // 1024**2)
        return {
            "python-memory": "disable",
            "executor-memory": profile.tuning.memory.small_job_executor_memory,
            "executor-memoryOverhead": f"{overhead_mib}m",
        }


TUNERS: Sequence[JobOptionTuner] = (MaxExecutorsTuner(), MemoryTuner())


def determine_auto_job_options(
    *,
    profile: JobProfile,
    logger_adapter: logging.LoggerAdapter,
    tuners: Sequence[JobOptionTuner] = TUNERS,
) -> dict:
    """
    Job options determined by the enabled tuners,
    or an empty dict when there is nothing to tune or something went wrong.
    """
    active = [t for t in tuners if t.enabled(profile.tuning)]
    if not active:
        return {}
    try:
        job_options: dict = {}
        reasons = []
        for tuner in active:
            tuned = tuner.tune(profile)
            if not set(tuned) <= tuner.owned_options:
                raise ValueError(f"Tuner {tuner.name!r} set options it does not own: {set(tuned) - tuner.owned_options}")
            if overlap := set(tuned) & set(job_options):
                raise ValueError(f"Conflicting tuning of {overlap}")
            if tuned:
                job_options.update(tuned)
                reasons.append(tuner.name)
    except Exception as e:
        logger_adapter.warning(f"Failed to determine automatic job options, not tuning: {e!r}", exc_info=True)
        return {}
    if job_options:
        logger_adapter.info(f"Automatic job option tuning by {reasons}: injecting {job_options=}")
    return job_options
