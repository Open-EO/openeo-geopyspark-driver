"""
Job option tuners: automatic tuning of performance related job options
(see `openeogeotrellis.job_option_tuning`).

A tuner is enabled by listing it in the backend config `job_option_tuners`.

More info on small jobs: https://github.com/Open-EO/openeo-geopyspark-driver/issues/1104
"""

from __future__ import annotations

import abc
import math
from typing import (
    TYPE_CHECKING,
    Dict,
    FrozenSet,
    List,
    Optional,
    Sequence,
    Tuple,
    Union,
)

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
    included_collections: Union[Tuple[str, ...], List[str]] = attrs.field(default=(), converter=tuple)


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
    """

    @property
    @abc.abstractmethod
    def owned_options(self) -> FrozenSet[str]:
        """Job options this tuner may set."""

    @abc.abstractmethod
    def tune(self, profile: JobProfile) -> Dict[str, object]:
        """Job options to set, or an empty dict if the tuner does not apply."""


def _validate_min_executors(instance, attribute, value):
    if value is not None and not (0 <= value <= instance.max_executors):
        raise ValueError(f"min_executors should be between 0 and max_executors ({instance.max_executors}), got {value}")


@attrs.frozen
class ExecutorTuning(JobOptionTuner):
    """
    Fixed `max-executors` (and optionally `min-executors`) for small jobs.
    Without `min_executors`, the backend default `default_min_executors` applies,
    so `max_executors` should not be below it.
    On Kubernetes, `min_executors=0` allows running on the driver only until executors are needed.
    """

    owned_options = frozenset({"max-executors", "min-executors"})

    small_job: SmallJobCriteria = attrs.Factory(SmallJobCriteria)
    max_executors: int = attrs.field(default=5, validator=attrs.validators.ge(1))
    min_executors: Optional[int] = attrs.field(default=None, validator=_validate_min_executors)

    def tune(self, profile: JobProfile) -> Dict[str, object]:
        if not profile.is_small_job(self.small_job):
            return {}
        if self.min_executors is None:
            from openeogeotrellis.config import get_backend_config

            default_min_executors = get_backend_config().default_min_executors
            if self.max_executors < default_min_executors:
                raise ValueError(
                    f"max_executors {self.max_executors} is below default_min_executors {default_min_executors}:"
                    " set min_executors explicitly"
                )
            return {"max-executors": self.max_executors}
        return {"max-executors": self.max_executors, "min-executors": self.min_executors}


# Deprecated alias, kept for backend configs that still use the old name.
MaxExecutorsTuner = ExecutorTuning


def _validate_max_executors_bounds(instance, attribute, value):
    lower, upper = value
    if not (1 <= lower <= upper):
        raise ValueError(f"max_executors_bounds should satisfy 1 <= lower <= upper, got {value}")


def _validate_scaling_min_executors(instance, attribute, value):
    if not (0 <= value <= instance.max_executors_bounds[0]):
        raise ValueError(
            f"min_executors should be between 0 and the lower max_executors bound"
            f" ({instance.max_executors_bounds[0]}), got {value}"
        )


@attrs.frozen
class ScalingExecutorTuner(JobOptionTuner):
    """
    `max-executors` proportional to the estimated input pixels:
    one executor per `pixels_per_executor`, clamped to `max_executors_bounds`.
    Only applies to jobs that meet `criteria` (by default no upper limit on the estimated input pixels).
    """

    owned_options = frozenset({"max-executors", "min-executors"})

    criteria: SmallJobCriteria = attrs.Factory(lambda: SmallJobCriteria(max_estimated_input_pixel=math.inf))
    pixels_per_executor: float = attrs.field(default=250_000_000, validator=attrs.validators.gt(0))
    max_executors_bounds: Tuple[int, int] = attrs.field(
        default=(1, 20), converter=tuple, validator=_validate_max_executors_bounds
    )
    min_executors: int = attrs.field(default=1, validator=_validate_scaling_min_executors)

    def tune(self, profile: JobProfile) -> Dict[str, object]:
        if not profile.is_small_job(self.criteria):
            return {}
        lower, upper = self.max_executors_bounds
        needed = math.ceil(profile.estimated_input_pixel / self.pixels_per_executor)
        return {"max-executors": min(max(needed, lower), upper), "min-executors": self.min_executors}


@attrs.frozen
class FirstApplicableTuner(JobOptionTuner):
    """
    Only applies the first of the given tuners that applies (returns options), so that tuners that set
    the same options can be combined, e.g. a stricter setting for very small jobs and a looser one for small jobs.
    Order matters: put the most specific (strictest criteria) tuner first.
    """

    tuners: Tuple[JobOptionTuner, ...] = attrs.field(converter=tuple, validator=attrs.validators.min_len(1))

    @property
    def owned_options(self) -> FrozenSet[str]:
        return frozenset(o for t in self.tuners for o in t.owned_options)

    def tune(self, profile: JobProfile) -> Dict[str, object]:
        for tuner in self.tuners:
            if tuned := tuner.tune(profile):
                return tuned
        return {}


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
        # Sentinel 1 backscatter computed with Orfeo
        "creodias-s1-backscatter": ResourceHints(uses_python=True),
    }


def _job_resource_hints(
    profile: JobProfile,
    process_hints: Dict[str, ResourceHints],
    data_source_type_hints: Dict[str, ResourceHints],
) -> List[ResourceHints]:
    """Resource hints of all processes and collections in the job."""
    hints = [h for node in profile.nodes if (h := process_hints.get(node.get("process_id", "")))]
    for collection_id in profile.collection_ids:
        hints.append(_collection_hint(profile, collection_id, data_source_type_hints))
    return hints


def _collection_hint(
    profile: JobProfile,
    collection_id: str,
    data_source_type_hints: Dict[str, ResourceHints],
    _seen: FrozenSet[str] = frozenset(),
) -> ResourceHints:
    if collection_id in _seen:
        raise ValueError(f"Circular collection reference {collection_id!r}")
    vito = profile.get_collection_metadata(collection_id).get("_vito") or {}
    data_source = vito.get("data_source") or {}
    if merged := data_source.get("merged_collections"):
        # Virtual merged collection: combine the hints of the underlying collections.
        return _combine_hints(
            [_collection_hint(profile, cid, data_source_type_hints, _seen | {collection_id}) for cid in merged]
        )
    type_hint = data_source_type_hints.get(data_source.get("type", ""), ResourceHints())
    if resources := vito.get("resources"):
        # Explicit catalog hints override the data source type fallback field by field.
        return ResourceHints.from_dict(resources, defaults=type_hint)
    return type_hint


def _overhead_mib(overheads: Sequence[str]) -> str:
    return f"{-(-max(_overhead_bytes(v) for v in overheads) // 1024**2)}m"


@attrs.frozen
class MemoryTuner(JobOptionTuner):
    """Lean memory settings for small jobs that don't use Python."""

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
        hints = _job_resource_hints(profile, self.process_hints, self.data_source_type_hints)
        if any(h.uses_python for h in hints):
            return {}
        # TODO: scale executor-memory (in tiers) with the estimated input pixels
        overheads = [self.min_executor_memory_overhead]
        overheads += [h.min_executor_memory_overhead for h in hints if h.min_executor_memory_overhead]
        return {
            "python-memory": "disable",
            "executor-memory": self.executor_memory,
            "executor-memoryOverhead": _overhead_mib(overheads),
        }


@attrs.frozen
class PythonMemoryTuner(JobOptionTuner):
    """
    `python-memory: disable` for jobs without Python code on the executors, regardless of their size.

    Python code runs on the executors for UDFs, user-defined processes (which may contain UDFs),
    processes and collections with a `uses_python` resource hint (e.g. `sar_backscatter`, Sentinel 3/5P loading)
    and JSON output: such jobs are not tuned.

    Without python-memory, executors still need headroom for native memory (e.g. GDAL) on top of the JVM heap:
    in practice jobs used part of the python-memory for that.
    So `executor-memoryOverhead` is raised to at least `min_executor_memory_overhead`
    (and never below the backend default or the resource hints).
    """

    owned_options = frozenset({"python-memory", "executor-memoryOverhead"})

    min_executor_memory_overhead: str = "1536m"
    process_hints: Dict[str, ResourceHints] = attrs.Factory(_default_process_hints)
    data_source_type_hints: Dict[str, ResourceHints] = attrs.Factory(_default_data_source_type_hints)
    # `save_result` formats that are written by Python code on the executors.
    python_output_formats: FrozenSet[str] = attrs.field(
        default=frozenset({"JSON"}), converter=lambda formats: frozenset(f.upper() for f in formats)
    )

    def tune(self, profile: JobProfile) -> Dict[str, object]:
        if profile.has_udf_or_user_defined_process or not profile.has_only_load_collection_sources:
            return {}
        for node in profile.nodes:
            if node.get("process_id") == "save_result":
                output_format = (node.get("arguments") or {}).get("format")
                if not isinstance(output_format, str) or output_format.upper() in self.python_output_formats:
                    return {}
        hints = _job_resource_hints(profile, self.process_hints, self.data_source_type_hints)
        if any(h.uses_python for h in hints):
            return {}
        overheads = [self.min_executor_memory_overhead, BACKEND_DEFAULT]
        overheads += [h.min_executor_memory_overhead for h in hints if h.min_executor_memory_overhead]
        return {"python-memory": "disable", "executor-memoryOverhead": _overhead_mib(overheads)}


def validate_disjoint_tuners(instance, attribute, tuners: Sequence[JobOptionTuner]):
    owned = [o for t in tuners for o in t.owned_options]
    if duplicates := {o for o in owned if owned.count(o) > 1}:
        raise ValueError(f"Job option tuners must own disjoint options, but {sorted(duplicates)} are shared")
