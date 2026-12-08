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
from typing import Callable, Dict, FrozenSet, List, Optional, Sequence, Tuple

from openeo_driver.backend import UserDefinedProcessMetadata
from openeo_driver.dry_run import SourceConstraint
from openeo_driver.processes import ProcessRegistry
from openeo_driver.processgraph import get_process_definition_from_url
from openeo_driver.util.http import is_http_url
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
        estimate_input_pixel: Callable[[EvalEnv, List[SourceConstraint]], Optional[float]],
        get_collection_metadata: Callable[[str], dict],
        get_user_defined_process: Callable[[str], Optional[UserDefinedProcessMetadata]] = lambda process_id: None,
    ):
        self._process_graph = process_graph
        self._get_user_defined_process = get_user_defined_process
        self._dry_run = dry_run
        self._process_registry = process_registry
        self._estimate_input_pixel = estimate_input_pixel
        self.get_collection_metadata = get_collection_metadata
        self._is_small_job: Dict[SmallJobCriteria, bool] = {}

    @cached_property
    def nodes(self) -> List[dict]:
        return _collect_nodes(self._process_graph)

    @cached_property
    def expanded_nodes(self) -> List[dict]:
        """
        Like `nodes`, but with user-defined processes (remote URL or "user" namespace)
        recursively replaced by the nodes of their process graph.
        Fails for processes that can not be resolved.
        """
        return self._expand(self.nodes, seen=frozenset())

    def _expand(self, nodes: List[dict], seen: FrozenSet[Tuple[str, Optional[str]]]) -> List[dict]:
        expanded = []
        for node in nodes:
            process_id = node.get("process_id")
            namespace = node.get("namespace")
            process_graph = self._get_udp_process_graph(process_id, namespace)
            if process_graph is None:
                expanded.append(node)
                continue
            if (process_id, namespace) in seen:
                raise ValueError(f"Recursive user-defined process {process_id!r}")
            expanded.extend(self._expand(_collect_nodes(process_graph), seen=seen | {(process_id, namespace)}))
        return expanded

    def _get_udp_process_graph(self, process_id: str, namespace: Optional[str]) -> Optional[dict]:
        """Process graph of a user-defined process, or None for a predefined process. Same resolution as `apply_process`."""
        if is_http_url(namespace):
            return get_process_definition_from_url(process_id=process_id, url=namespace).process_graph
        if self._process_registry.contains(process_id, namespace=namespace or "backend"):
            return None
        if namespace in (None, "user") and (udp := self._get_user_defined_process(process_id)):
            return udp.process_graph
        raise ValueError(f"Unknown process {process_id!r} (namespace {namespace!r})")

    @cached_property
    def estimated_input_pixel(self) -> Optional[float]:
        return self._estimate_input_pixel(*self._dry_run())

    @cached_property
    def collection_ids(self) -> List[str]:
        """Ids of the loaded collections. Fails for other sources, which are out of scope for tuning."""
        _, source_constraints = self._dry_run()
        collection_ids = []
        for source_id, _ in source_constraints:
            if source_id.process_id != "load_collection":
                raise ValueError(f"Unsupported source {source_id.process_id!r}")
            collection_ids.append(source_id.arguments[0])
        return collection_ids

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

        for node in self.nodes:
            process_id = node.get("process_id")
            if process_id == "run_udf":
                return False
            # Same resolution as `apply_process`: anything not found in the backend registry
            # (e.g. "user" namespace or remote URL namespace) is a user-defined process.
            if not self._process_registry.contains(process_id, namespace=node.get("namespace") or "backend"):
                return False

        # Input pixels can only be estimated for load_collection, and only reliably for some collections.
        _, source_constraints = self._dry_run()
        if any(
            source_id.process_id != "load_collection" or source_id.arguments[0] not in criteria.included_collections
            for source_id, _ in source_constraints
        ):
            return False
        estimated_input_pixel = self.estimated_input_pixel
        # Unknown size (some estimate failed) could be large, so don't consider it small.
        # An estimate of 0 (e.g. no sources found, or a point extent) is suspicious, so don't consider that small either.
        return estimated_input_pixel is not None and 0 < estimated_input_pixel < criteria.max_estimated_input_pixel


def _collect_nodes(process_graph: dict) -> List[dict]:
    # deepcopy because the visitor modifies the process graph in place
    return CollectNodesVisitor().accept_process_graph(deepcopy(process_graph)).nodes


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
                raise ValueError(f"Tuner {tuner.name!r} set options it does not own: {set(tuned) - tuner.owned_options}")
            if overlap := set(tuned) & set(job_options):
                raise ValueError(f"Conflicting tuning of {overlap}")
            if tuned:
                job_options.update(tuned)
                reasons.append(tuner.name)
                if tuner.skip_later_tuners:
                    break
    except Exception as e:
        logger_adapter.warning(f"Failed to determine automatic job options, not tuning: {e!r}", exc_info=True)
        return {}
    if job_options:
        logger_adapter.info(f"Automatic job option tuning by {reasons}: injecting {job_options=}")
    return job_options
