"""
Job option tuners: automatic tuning of performance related job options
(see `openeogeotrellis.job_option_tuning`).

A tuner is enabled by listing it in the backend config `job_option_tuners`,
and is configured through its own attributes, e.g.:

    job_option_tuners=[
        # Driver-only CWL jobs: no executors, and no further tuning
        NoExecutorsTuner(skip_later_tuners=True),
        MaxExecutorsTuner(small_job=SmallJobCriteria(included_collections=["SENTINEL2_L2A"]), max_executors=5),
    ]

Tuners are applied in order. If multiple applied tuners set the same option, no tuning is done at all.

More info on small jobs: https://github.com/Open-EO/openeo-geopyspark-driver/issues/1104
"""

from __future__ import annotations

import abc
from typing import TYPE_CHECKING, ClassVar, Dict, FrozenSet, Optional, Sequence, Tuple

import attrs

if TYPE_CHECKING:
    from openeogeotrellis.job_option_tuning import JobProfile

# Value for `ResourceHints.min_executor_memory_overhead`: use the backend config `default_executor_memoryOverhead`.
BACKEND_DEFAULT = "default"


@attrs.frozen
class ResourceHints:
    """Resource needs of a process or collection, used to decide which job options can safely be tuned."""

    # Python code runs on the executors (UDF, sar_backscatter, Sentinel 3 loading, ...):
    # such jobs need the python related memory settings of the user/backend defaults.
    uses_python: bool = False
    # Lower bound for `executor-memoryOverhead` (e.g. "1G"), for example for heavy native memory use.
    # Use `BACKEND_DEFAULT` to require the `default_executor_memoryOverhead` of the backend.
    min_executor_memory_overhead: Optional[str] = None

    @classmethod
    def from_dict(cls, data: dict, defaults: Optional[ResourceHints] = None) -> ResourceHints:
        """
        Parse the `_vito.resources` block of layer catalog metadata.
        Fields that are not explicitly supplied are taken from `defaults`.
        """
        defaults = defaults or cls()
        return cls(
            uses_python=bool(data.get("uses_python", defaults.uses_python)),
            min_executor_memory_overhead=data.get(
                "min_executor_memory_overhead", defaults.min_executor_memory_overhead
            ),
        )


@attrs.frozen
class SmallJobCriteria:
    """A job is small when it has few nodes, no UDFs or user-defined processes,
    only included collections and few estimated input pixels."""

    max_nodes: int = 5
    max_estimated_input_pixel: float = 1_000_000
    # Only collections that are very reliable can be part of a small job.
    # E.g. `["SENTINEL2_L2A", "COPERNICUS_30"]`.
    included_collections: Tuple[str, ...] = attrs.field(default=(), converter=tuple)


def _overhead_bytes(value: str) -> int:
    from openeogeotrellis.config import get_backend_config
    from openeogeotrellis.util.byteunit import byte_string_as

    if value == BACKEND_DEFAULT:
        value = get_backend_config().default_executor_memoryOverhead
    return byte_string_as(value)


def _combine_hints(hints: Sequence[ResourceHints]) -> ResourceHints:
    overheads = [h.min_executor_memory_overhead for h in hints if h.min_executor_memory_overhead]
    return ResourceHints(
        uses_python=any(h.uses_python for h in hints),
        min_executor_memory_overhead=max(overheads, key=_overhead_bytes, default=None),
    )


@attrs.frozen
class JobOptionTuner(abc.ABC):
    """
    Determines a set of job options (and only those listed in `owned_options`) for a job.
    Enabled by listing an instance in the backend config `job_option_tuners`.
    Tuners are applied in order. Tuners that apply to the same job must not set the same options.
    """

    name: ClassVar[str]
    owned_options: ClassVar[FrozenSet[str]]

    # When this tuner applies to a job, the tuners listed after it are skipped.
    skip_later_tuners: bool = attrs.field(default=False, kw_only=True)

    @abc.abstractmethod
    def tune(self, profile: JobProfile) -> Dict[str, object]:
        """Job options to set, or an empty dict if the tuner does not apply."""


@attrs.frozen
class MaxExecutorsTuner(JobOptionTuner):
    """Rigid proof of concept: fixed `max-executors` for small jobs.
    On Kubernetes, keep this >= minExecutors (2) of the SparkApplication."""

    name = "max-executors"
    owned_options = frozenset({"max-executors"})

    small_job: SmallJobCriteria = attrs.Factory(SmallJobCriteria)
    max_executors: int = 5

    def tune(self, profile: JobProfile) -> Dict[str, object]:
        if not profile.is_small_job(self.small_job):
            return {}
        return {"max-executors": self.max_executors}


@attrs.frozen
class NoExecutorsTuner(JobOptionTuner):
    """
    No Spark executors (driver only) for jobs that, after expanding user-defined processes,
    only use processes that run without executors, e.g. `run_cwl_to_stac`
    (the CWL runs in separate pods, the driver copies the resulting STAC catalog).
    Requires a SparkApplication template that disables dynamic allocation when max-executors is 0.
    """

    name = "no-executors"
    owned_options = frozenset({"min-executors", "max-executors"})

    # The job must use at least one of these processes ...
    driver_only_processes: Tuple[str, ...] = attrs.field(default=("run_cwl_to_stac",), converter=tuple)
    # ... and can additionally only use these processes.
    allowed_processes: Tuple[str, ...] = attrs.field(default=("save_result",), converter=tuple)

    def tune(self, profile: JobProfile) -> Dict[str, object]:
        process_ids = {node.get("process_id") for node in profile.expanded_nodes}
        driver_only = set(self.driver_only_processes)
        if not (process_ids & driver_only) or not process_ids <= driver_only | set(self.allowed_processes):
            return {}
        return {"min-executors": 0, "max-executors": 0}


def _default_process_hints() -> Dict[str, ResourceHints]:
    return {
        "run_udf": ResourceHints(uses_python=True),
        "sar_backscatter": ResourceHints(uses_python=True),
        "predict_onnx": ResourceHints(min_executor_memory_overhead=BACKEND_DEFAULT),
    }


def _default_data_source_type_hints() -> Dict[str, ResourceHints]:
    return {
        # Sentinel 3 and Sentinel 5P loading
        "file-s3": ResourceHints(uses_python=True),
        "file-s5p": ResourceHints(uses_python=True),
    }


@attrs.frozen
class MemoryTuner(JobOptionTuner):
    """Lean memory settings for small jobs that don't use Python."""

    name = "memory"
    owned_options = frozenset({"python-memory", "executor-memory", "executor-memoryOverhead"})

    small_job: SmallJobCriteria = attrs.Factory(SmallJobCriteria)
    executor_memory: str = "1400m"
    # Lower bound of `executor-memoryOverhead`, hints can only raise it.
    min_executor_memory_overhead: str = "600m"
    # Resource hints per process id. Kept in backend config, so they are not leaked through the process specs.
    process_hints: Dict[str, ResourceHints] = attrs.Factory(_default_process_hints)
    # Default resource hints per `_vito.data_source.type`, for fields not set in `_vito.resources`.
    data_source_type_hints: Dict[str, ResourceHints] = attrs.Factory(_default_data_source_type_hints)

    def tune(self, profile: JobProfile) -> Dict[str, object]:
        if not profile.is_small_job(self.small_job):
            return {}
        hints = self._resource_hints(profile)
        if any(h.uses_python for h in hints):
            return {}
        # TODO: scale executor-memory (in tiers) with the estimated input pixels
        overheads = [self.min_executor_memory_overhead]
        overheads += [h.min_executor_memory_overhead for h in hints if h.min_executor_memory_overhead]
        overhead_mib = -(-max(_overhead_bytes(v) for v in overheads) // 1024**2)
        return {
            "python-memory": "disable",
            "executor-memory": self.executor_memory,
            "executor-memoryOverhead": f"{overhead_mib}m",
        }

    def _resource_hints(self, profile: JobProfile) -> Sequence[ResourceHints]:
        """Resource hints of all processes and collections in the job."""
        hints = [h for node in profile.nodes if (h := self.process_hints.get(node.get("process_id")))]
        for collection_id in profile.collection_ids:
            hints.append(self._collection_hint(profile, collection_id))
        return hints

    def _collection_hint(
        self, profile: JobProfile, collection_id: str, _seen: FrozenSet[str] = frozenset()
    ) -> ResourceHints:
        if collection_id in _seen:
            raise ValueError(f"Circular collection reference {collection_id!r}")
        vito = profile.get_collection_metadata(collection_id).get("_vito") or {}
        data_source = vito.get("data_source") or {}
        if merged := data_source.get("merged_collections"):
            # Virtual merged collection: combine the hints of the underlying collections.
            return _combine_hints([self._collection_hint(profile, cid, _seen | {collection_id}) for cid in merged])
        type_hint = self.data_source_type_hints.get(data_source.get("type"), ResourceHints())
        if resources := vito.get("resources"):
            # Explicit catalog hints override the data source type fallback field by field.
            return ResourceHints.from_dict(resources, defaults=type_hint)
        return type_hint
