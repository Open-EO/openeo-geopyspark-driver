import collections
import contextlib
import logging
import os
import shutil
import subprocess
import time
import typing
import sys
import tempfile
import textwrap
from pathlib import Path
from typing import Dict, Iterable, Iterator, Optional, Tuple, Union, Set

import openeo.udf
import pyspark
from openeo.udf.run_code import extract_udf_dependencies
from openeo.util import TimingLogger
from openeo_driver.errors import OpenEOApiException
from openeo_driver.processes import ProcessRegistry
from openeo_driver.processgraph import get_process_definition_from_url
from openeo_driver.util.http import is_http_url

from openeogeotrellis.config import get_backend_config
from openeogeotrellis.config.constants import UDF_DEPENDENCIES_INSTALL_MODE
from openeo_driver.util.logging import DeveloperLogger, UserFacingLogger, user_code_log_context
from openeogeotrellis.utils import ensure_executor_logging
from openeogeotrellis.udf.dependency_cache import cached_udf_dependencies

_log = logging.getLogger(__name__)
_dev_log = DeveloperLogger(_log)
_user_log = UserFacingLogger(_log)


class _UdfDependencyPath(str):
    """Distinguish a context's sys.path entry from equal entries added elsewhere."""


# Reusable constant to streamline discoverability and grep-ability of this folder name.
UDF_PYTHON_DEPENDENCIES_FOLDER_NAME = "udf-py-deps.d"
UDF_PYTHON_DEPENDENCIES_ARCHIVE_NAME = "udf-py-deps.zip"


class _NoOpMetric:
    def labels(self, **kwargs):
        return self

    def set(self, value: float, **kwargs):
        pass

    def inc(self, amount: float = 1, **kwargs):
        pass


try:
    from prometheus_client import Counter, Gauge, start_http_server
except ImportError:
    Counter = None
    Gauge = None
    start_http_server = None


_PROMETHEUS_METRICS_PORT = int(os.environ.get("OPENEO_OTEL_PROMETHEUS_METRICS_PORT_PYTHON", "9465"))
_PROMETHEUS_METRICS_ENABLED = os.environ.get("OPENEO_OTEL_ENABLED", "False").lower() in ["true", "t", "1"]
_udf_execution_time_ms = _NoOpMetric()
_udf_execution_count = _NoOpMetric()
_metrics_initialized = False


def _initialize_prometheus_metrics():
    global _metrics_initialized, _udf_execution_time_ms, _udf_execution_count

    if _metrics_initialized or Gauge is None:
        return


    if _PROMETHEUS_METRICS_PORT <= 0 or not _PROMETHEUS_METRICS_ENABLED:
        _metrics_initialized = True
        return

    _dev_log.warning(
        "Prometheus metrics are enabled. This is intended for development and debugging purposes only, and may have a small performance impact."
    )
    _udf_execution_time_ms = Gauge(
        "openeo_udf_execution_time_ms",
        "Time spent executing a UDF in milliseconds.",
        labelnames=["node_id"],
    )
    _udf_execution_count = Counter(
        "openeo_udf_execution",
        "Number of times a UDF has been executed.",
        labelnames=["node_id"],
    )

    try:
        _dev_log.debug(f"Starting Prometheus metrics server on port {_PROMETHEUS_METRICS_PORT}")
        start_http_server(_PROMETHEUS_METRICS_PORT)
    except OSError:
        _dev_log.warning(f"Failed to start Prometheus metrics server on port {_PROMETHEUS_METRICS_PORT}")
        pass

    _metrics_initialized = True


@contextlib.contextmanager
def _start_udf_execution_gauge():
    _initialize_prometheus_metrics()
    yield _udf_execution_time_ms


def _record_udf_execution_gauge_metrics(
    gauge,
    *,
    duration_ms: float,
    node_id: Optional[str] = None,
    require_executor_context: bool = True,
):
    _initialize_prometheus_metrics()
    gauge.labels(node_id=node_id or "").set(duration_ms)
    _udf_execution_count.labels(node_id=node_id or "").inc()


class UdfDependencyHandlingFailure(OpenEOApiException):
    code = "UdfDependencyHandlingFailure"
    message = "Unspecified failure while handling UDF dependencies."


@ensure_executor_logging
def run_udf_code(
    code: str,
    data: openeo.udf.UdfData,
    require_executor_context: bool = True,
    *,
    node_id: Optional[str] = None,
) -> openeo.udf.UdfData:
    """
    Wrapper around `openeo.udf.run_udf_code` for some additional guardrails and checks.

    ``node_id`` identifies the process-graph UDF node in Prometheus metrics.
    Calls outside a process graph use an empty node_id label.
    """
    if require_executor_context:
        code += "\n\n" + textwrap.dedent(
            f"""
            # UDF code tail added by {run_udf_code.__module__}.{run_udf_code.__name__}
            import {assert_running_in_executor.__module__}
            {assert_running_in_executor.__module__}.assert_running_in_executor()
            """
        )

    context = contextlib.nullcontext()

    has_managed_udf_dependencies = bool(_extract_python_udf_dependencies(code))
    if has_managed_udf_dependencies:
        udf_python_dependencies_archive_path = os.environ.get("UDF_PYTHON_DEPENDENCIES_ARCHIVE_PATH")
        install_mode = get_backend_config().udf_dependencies_install_mode
        _dev_log.info(f"run_udf with {install_mode=} {udf_python_dependencies_archive_path=}")
        if install_mode == UDF_DEPENDENCIES_INSTALL_MODE.ZIP:
            if udf_python_dependencies_archive_path and Path(udf_python_dependencies_archive_path).exists():
                context = python_udf_dependency_context_from_archive(archive=udf_python_dependencies_archive_path)
            else:
                # TODO: make this an exception instead of warning?
                _dev_log.info(
                    f"Empty/non-existent UDF_PYTHON_DEPENDENCIES_ARCHIVE_PATH {udf_python_dependencies_archive_path}"
                )

    with context:
        with _start_udf_execution_gauge() as gauge:
            t0 = time.perf_counter()
            try:
                with user_code_log_context(_log, "run_udf: UDF failed"):
                    return openeo.udf.run_udf_code(code=code, data=data)
            finally:
                _record_udf_execution_gauge_metrics(
                    gauge=gauge,
                    duration_ms=(time.perf_counter() - t0) * 1000.0,
                    node_id=node_id,
                    require_executor_context=require_executor_context,
                )


def assert_running_in_executor():
    """
    Check that we are running in an executor process, not a driver
    based on `pyspark.SparkContext._assert_on_driver`
    """
    task_context = pyspark.TaskContext.get()
    if task_context is None:
        raise RuntimeError("Not running in PySpark executor context.")


class UdfRuntimeSpecified(typing.NamedTuple):
    """
    UDF runtime as specified in a `run_udf` process in a process graph
    (runtime is required, but version is optional)
    """

    # Runtime name, e.g. "Python", "Python-Jep", ...
    name: str

    # Runtime version (if explicitly specified), e.g. "3.11", "3.14"
    version: Optional[str] = None


class UdfSpecified(typing.NamedTuple):
    """
    UDF code and runtime info as specified in a `run_udf` process in a process graph
    """

    # UDF source code
    code: str

    # UDF runtime info
    runtime: UdfRuntimeSpecified


def collect_udfs(process_graph: dict, process_registry: Optional[ProcessRegistry] = None) -> Iterator[UdfSpecified]:
    """
    Recursively traverse a process graph in flat graph representation and collect UDFs.

    :return: Iterator of `UdfSpecified` entries (containing UDF source, code, runtime name and version)
    """
    for node_id, node in process_graph.items():
        process_id = node["process_id"]
        arguments = node.get("arguments", {})
        namespace = node.get("namespace")

        if process_id == "run_udf":
            yield UdfSpecified(
                code=arguments.get("udf"),
                runtime=UdfRuntimeSpecified(
                    name=arguments.get("runtime"),
                    version=arguments.get("version"),
                ),
            )

        for argument_id, argument in arguments.items():
            if isinstance(argument, dict) and "process_graph" in argument:
                yield from collect_udfs(argument["process_graph"])

        # Try to detect UDF usage from remote process definitions (URL as namespace)
        if namespace and is_http_url(namespace):
            try:
                process_definition = get_process_definition_from_url(process_id=process_id, url=namespace)
                yield from collect_udfs(process_definition.process_graph)
            except Exception as e:
                _user_log.warning(f"collect_udf: skipping failure on {node=} ({node_id=}): {e!r}")

        # Try to detect UDF usage hidden in custom processes from the process registry
        # TODO: this is intentionally limited to namespaced custom processes. Also support namespace=None?
        if namespace and process_registry and process_registry.contains(name=process_id, namespace=namespace):
            try:
                spec = process_registry.get_spec(name=process_id, namespace=namespace)
                if pg := spec.get("process_graph"):
                    yield from collect_udfs(pg)
            except Exception as e:
                _user_log.warning(f"collect_udf: skipping failure on {node=} ({node_id=}): {e!r}")


def _extract_python_udf_dependencies(code: str):
    try:
        return extract_udf_dependencies(code)
    except ValueError as exc:
        _user_log.warning("Invalid Python UDF dependency metadata: %s", exc)
        raise


def collect_python_udf_dependencies(process_graph: dict) -> Dict[UdfRuntimeSpecified, Set[str]]:
    """
    Collect dependencies (imports) from Python UDFs in a given process graph,

    :return: Dictionary of dependencies (set) per `UdfRuntimeSpecified`
    """
    dependencies = collections.defaultdict(set)
    for udf in collect_udfs(process_graph):
        if udf.runtime.name.lower().startswith("python"):
            dependencies[udf.runtime].update(_extract_python_udf_dependencies(udf.code) or [])

    return dict(dependencies)


def install_python_udf_dependencies(
    dependencies: Iterable[str],
    target: Union[str, Path],
    *,
    retries: int = 2,
    timeout: float = 5,
    index: Optional[str] = None,
    run_context: Optional[str] = None,
):
    """
    Install Python UDF dependencies in a target directory

    :param dependencies: Iterable of dependency package names
    :param target: Directory where to install dependencies
    """
    command = [
        sys.executable,
        "-m",
        "pip",
        "install",
        "--target",
        str(target),
        "--progress-bar",
        "off",
        "--disable-pip-version-check",
        "--no-input",
        "--retries",
        str(retries),
        "--timeout",
        str(timeout),
    ]

    index = index or get_backend_config().udf_dependencies_pypi_index
    if index:
        command.extend(["--index", index])

    # TODO: --cache-dir
    command.extend(sorted(set(dependencies)))

    with TimingLogger(title=f"Installing Python UDF dependencies with {command} ({run_context=})", logger=_dev_log.info):
        # TODO: by piping stdout and stderr to same pipe, we simplify the work necessary to avoid deadlocks.
        #       However, this means that we lose the ability to distinguish between stdout and stderr.
        process = subprocess.Popen(
            args=command,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            encoding="utf-8",
        )
        process.stdin.close()

        output_excerpt = []
        with process.stdout:
            for i, line in enumerate(iter(process.stdout.readline, "")):
                _user_log.log(
                    level=logging.ERROR if "ERROR" in line else logging.DEBUG,
                    msg=f"pip output:{i} {line.rstrip()}",
                )
                if len(output_excerpt) < 5 or "ERROR" in line:
                    output_excerpt.append(line)

        exit_code = process.wait()
        _user_log.info(f"pip install exited with exit code {exit_code}")
        if exit_code != 0:
            raise UdfDependencyHandlingFailure(
                message=f"pip install of UDF dependencies failed with {exit_code=} ({output_excerpt=})"
            )


def build_python_udf_dependencies_archive(
    dependencies: Iterable[str],
    *,
    target: Union[str, Path],
    format: str = "zip",
    retries: int = 2,
    timeout: float = 5,
    index: Optional[str] = None,
) -> Path:
    """
    Install Python UDF dependencies in a temp directory
    and package them into an archive file (e.g. a zip or tar file).

    :param dependencies: Iterable of dependency package names
    :param target: path for the target archive file
    :param format: Archive format (e.g. "zip", "tar", "gztar", ... see `shutil.make_archive`)
    """

    with tempfile.TemporaryDirectory(prefix="udfpydeps-pack-") as temp_root:
        temp_root = Path(temp_root)

        # Start with installing the dependencies in a temp directory
        temp_install = temp_root / "packages"
        install_python_udf_dependencies(
            dependencies=dependencies,
            target=temp_install,
            retries=retries,
            timeout=timeout,
            index=index,
            run_context="build_python_udf_dependencies_archive",
        )

        # Put installed packages in a temp archive
        temp_archive_base_name = temp_root / "archive"
        # Archive everything in a ZIP file
        with TimingLogger(
            title=f"Archiving Python UDF dependencies from {temp_install} to {format} archive {temp_archive_base_name}",
            logger=_dev_log.info,
        ):
            temp_archive = shutil.make_archive(base_name=temp_archive_base_name, format=format, root_dir=temp_install)
            temp_archive = Path(temp_archive)

        # Copy the archive to the target location
        target = Path(target)
        _dev_log.info(f"Copying UDF dep archive {temp_archive} ({temp_archive.stat().st_size} bytes) to {target}")
        shutil.copy(src=temp_archive, dst=target)

        return target


@contextlib.contextmanager
def python_udf_dependency_context_from_archive(archive: Union[str, Path]):
    """
    Temporarily add locally cached UDF dependencies to the Python path.
    """
    with cached_udf_dependencies(archive) as extra_deps:
        path_entry = _UdfDependencyPath(extra_deps)
        sys.path.append(path_entry)
        try:
            yield extra_deps
        finally:
            for index, item in enumerate(sys.path):
                if item is path_entry:
                    del sys.path[index]
                    break
