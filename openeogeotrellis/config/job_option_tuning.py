"""
Backend configuration for the automatic tuning of performance related job options
(see `openeogeotrellis.job_option_tuning`).
More info on small jobs: https://github.com/Open-EO/openeo-geopyspark-driver/issues/1104
"""

from __future__ import annotations

from typing import Dict, List, Optional

import attrs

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
    def from_dict(cls, data: dict) -> ResourceHints:
        """Parse the `_vito.resources` block of layer catalog metadata."""
        return cls(
            uses_python=bool(data.get("uses_python", False)),
            min_executor_memory_overhead=data.get("min_executor_memory_overhead"),
        )


@attrs.frozen
class SmallJobCriteria:
    """A job is small when it has few nodes, no UDFs or user-defined processes,
    only included collections and few estimated input pixels."""

    max_nodes: int = 5
    max_estimated_input_pixel: float = 1_000_000
    # Only collections that are very reliable can be part of a small job.
    # E.g. `["SENTINEL2_L2A", "COPERNICUS_30"]`.
    included_collections: List[str] = attrs.Factory(list)


@attrs.frozen
class MaxExecutorsTuning:
    """Rigid proof of concept: fixed `max-executors` for small jobs.
    On Kubernetes, keep this >= minExecutors (2) of the SparkApplication."""

    enabled: bool = False
    small_job_max_executors: int = 5


@attrs.frozen
class MemoryTuning:
    """Lean memory settings for small jobs that don't use Python."""

    enabled: bool = False
    small_job_executor_memory: str = "1400m"
    # Lower bound of `executor-memoryOverhead`, hints can only raise it.
    min_executor_memory_overhead: str = "600m"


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
class JobOptionTuning:
    small_job: SmallJobCriteria = attrs.Factory(SmallJobCriteria)
    max_executors: MaxExecutorsTuning = attrs.Factory(MaxExecutorsTuning)
    memory: MemoryTuning = attrs.Factory(MemoryTuning)
    # Resource hints per process id. Kept in backend config, so they are not leaked through the process specs.
    process_hints: Dict[str, ResourceHints] = attrs.Factory(_default_process_hints)
    # Fallback resource hints per `_vito.data_source.type`, for collections without `_vito.resources`.
    data_source_type_hints: Dict[str, ResourceHints] = attrs.Factory(_default_data_source_type_hints)
