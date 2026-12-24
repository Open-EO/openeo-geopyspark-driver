"""
Automatic tuning of performance related job options.

1. A `JobProfile` gathers facts about the job (process graph, collections, estimated input pixels).
2. The `JobOptionTuner`s listed in the backend config `job_option_tuners`
   (see `openeogeotrellis.config.job_option_tuning`) determine appropriate job options based on that profile.

When anything fails, no tuning is applied.
"""

from __future__ import annotations

import logging
from copy import deepcopy
from functools import cached_property
from typing import Callable, Dict, List, Optional, Sequence, Tuple

from openeo_driver.dry_run import VECTOR_SOURCE_PROCESSES, SourceConstraint
from openeo_driver.processes import ProcessRegistry
from openeo_driver.utils import EvalEnv

from openeogeotrellis.config.job_option_tuning import JobOptionTuner, SmallJobCriteria
from openeogeotrellis.job_results.result_metadata import CollectNodesVisitor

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
        estimate_input_pixel: Callable[..., Optional[float]],
        get_collection_metadata: Callable[[str], dict],
    ):
        self._process_graph = process_graph
        self._dry_run = dry_run
        self._process_registry = process_registry
        self._estimate_input_pixel = estimate_input_pixel
        self.get_collection_metadata = get_collection_metadata
        self._is_small_job: Dict[SmallJobCriteria, bool] = {}

    @cached_property
    def nodes(self) -> List[dict]:
        # deepcopy because the visitor modifies the process graph in place
        return CollectNodesVisitor().accept_process_graph(deepcopy(self._process_graph)).nodes

    @cached_property
    def estimated_input_pixel(self) -> Optional[float]:
        return self._estimate_input_pixel(*self._dry_run())

    def estimated_input_pixel_bounded(self, stop_above: float) -> Optional[float]:
        """
        Like `estimated_input_pixel`, but the estimation stops as soon as the total is above `stop_above`.
        In that case, the returned value is just a lower bound (still above `stop_above`), not the full estimate.
        """
        if "estimated_input_pixel" in self.__dict__:
            return self.estimated_input_pixel
        estimate = self._estimate_input_pixel(*self._dry_run(), stop_above=stop_above)
        if estimate is None or estimate <= stop_above:
            # Not stopped early: this is the full estimate, so cache it for other tuners
            self.__dict__["estimated_input_pixel"] = estimate
        return estimate

    @cached_property
    def collection_ids(self) -> List[str]:
        """Ids of the loaded collections. Fails for other sources, which are out of scope for tuning."""
        collection_ids = []
        for source_id, _ in self._raster_source_constraints():
            if source_id.process_id != "load_collection":
                raise ValueError(f"Unsupported source {source_id.process_id!r}")
            collection_ids.append(source_id.arguments[0])
        return collection_ids

    @cached_property
    def has_udf_or_user_defined_process(self) -> bool:
        """Whether the process graph (including child process graphs) runs UDFs or user-defined processes."""
        for node in self.nodes:
            process_id = node.get("process_id")
            if process_id == "run_udf":
                return True
            # Same resolution as `apply_process`: anything not found in the backend registry
            # (e.g. "user" namespace or remote URL namespace) is a user-defined process.
            if not self._process_registry.contains(process_id, namespace=node.get("namespace") or "backend"):
                return True
        return False

    def _raster_source_constraints(self) -> List[SourceConstraint]:
        """Source constraints of the dry run, without vector sources (e.g. `load_url`), which load no raster input pixels."""
        _, source_constraints = self._dry_run()
        return [(s, c) for s, c in source_constraints if s.process_id not in VECTOR_SOURCE_PROCESSES]

    @cached_property
    def has_only_load_collection_sources(self) -> bool:
        return all(source_id.process_id == "load_collection" for source_id, _ in self._raster_source_constraints())

    def is_small_job(self, criteria: SmallJobCriteria) -> bool:
        if criteria not in self._is_small_job:
            self._is_small_job[criteria] = self._check_small_job(criteria)
        return self._is_small_job[criteria]

    def _check_small_job(self, criteria: SmallJobCriteria) -> bool:
        """
        Few process graph nodes, no UDFs or user-defined processes,
        only included collections and few estimated input pixels.
        """
        if len(self.nodes) >= criteria.max_nodes:
            return False

        if self.has_udf_or_user_defined_process:
            return False

        # Input pixels can only be estimated for load_collection, and only reliably for some collections.
        if any(
            source_id.process_id != "load_collection" or source_id.arguments[0] not in criteria.included_collections
            for source_id, _ in self._raster_source_constraints()
        ):
            return False
        estimated_input_pixel = self.estimated_input_pixel_bounded(stop_above=criteria.max_estimated_input_pixel)
        # Unknown size (some estimate failed) could be large, so don't consider it small.
        # An estimate of 0 (e.g. no sources found, or a point extent) is suspicious, so don't consider that small either.
        return estimated_input_pixel is not None and 0 < estimated_input_pixel < criteria.max_estimated_input_pixel


def determine_auto_job_options(
    *,
    profile: JobProfile,
    tuners: Sequence[JobOptionTuner],
    logger_adapter: logging.LoggerAdapter,
) -> dict:
    """
    Job options determined by the given tuners,
    or an empty dict when there is nothing to tune or something went wrong.
    """
    if not tuners:
        return {}
    try:
        job_options: dict = {}
        reasons = []
        for tuner in tuners:
            tuned = tuner.tune(profile)
            if not set(tuned) <= tuner.owned_options:
                raise ValueError(
                    f"Tuner {type(tuner).__name__!r} set options it does not own: {set(tuned) - tuner.owned_options}"
                )
            if overlap := set(tuned) & set(job_options):
                raise ValueError(f"Conflicting tuning of {overlap}")
            if tuned:
                job_options.update(tuned)
                reasons.append(type(tuner).__name__)
    except Exception as e:
        logger_adapter.warning(f"Failed to determine automatic job options, not tuning: {e!r}", exc_info=True)
        return {}
    if job_options:
        logger_adapter.info(f"Automatic job option tuning by {reasons}: injecting {job_options=}")
    return job_options
