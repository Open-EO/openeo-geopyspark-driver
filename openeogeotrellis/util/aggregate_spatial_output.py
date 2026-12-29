"""
Output location of `aggregate_spatial` results written by the JVM
(openeo-geotrellis-extensions `AggregateOutputOptions`, https://github.com/Open-EO/openeo-geotrellis-extensions/issues/671).

The JVM writes either to a local path (`file`, typically on a volume shared between driver and executors)
or to the distributed filesystem of Spark (`distributed`, e.g. `s3a://bucket/dir`), which needs no shared volume.
In the latter case the result files are fetched through the Hadoop filesystem API of Spark
(so the credentials, endpoint and retry settings of the Spark `fs.s3a.*` configuration apply),
and removed from the distributed filesystem again.

The driver-local directories holding the result (also the ones of the `file` output and of in-memory results)
are removed by `DirectoryCleanup` when the result object that uses them is no longer referenced
(https://github.com/Open-EO/openeo-geotrellis-extensions/issues/973).
"""

import logging
import shutil
import tempfile
import time
import uuid
import weakref
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime

from openeo_driver.errors import OpenEOApiException

from openeogeotrellis.config import get_backend_config
from openeogeotrellis.utils import get_jvm, temp_csv_dir

_log = logging.getLogger(__name__)

CSV = "csv"
PARQUET = "parquet"
FILE = "file"
DISTRIBUTED = "distributed"

# `_SUCCESS` is written by Spark when the (single file) result is completely committed.
_SUCCESS_MARKER = "_SUCCESS"
_FETCH_MAX_TRIES = 5
_FETCH_RETRY_SECONDS = 2


def read_aggregate_parquet(paths):
    """Read the complete statistics when the requested format needs all rows."""
    import pandas as pd

    return pd.read_parquet(paths[0]) if len(paths) == 1 else pd.concat(map(pd.read_parquet, paths))


def write_aggregate_csv(paths, destination, *, prepare=None):
    """Stream ordered Spark Parquet parts, including a header even for an empty result."""
    import pyarrow.parquet as pq

    schema = None
    with open(destination, "w", encoding="utf-8", newline="") as output:
        for path in paths:
            with pq.ParquetFile(path) as part:
                if schema is None:
                    schema = part.schema_arrow
                    schema.empty_table().to_pandas().to_csv(output, index=False)
                elif not schema.equals(part.schema_arrow):
                    # Non-uniform parts need pandas' column alignment and type promotion.
                    output.seek(0)
                    output.truncate()
                    frame = read_aggregate_parquet(paths)
                    if prepare is not None:
                        frame = prepare(frame)
                    frame.to_csv(output, index=False)
                    return

                # Serial decoding keeps Arrow's buffers small while pandas writes the previous rows.
                for batch in part.iter_batches(batch_size=8192, use_threads=False):
                    frame = batch.to_pandas(use_threads=False)
                    if prepare is not None:
                        frame = prepare(frame)
                    frame.to_csv(output, header=False, index=False)


def _remove_dir(directory: str):
    try:
        shutil.rmtree(directory)
        _log.info(f"Removed temporary aggregate_spatial directory {directory!r}")
    except FileNotFoundError:
        pass
    except Exception as e:
        _log.warning(f"Failed to remove temporary aggregate_spatial directory {directory!r}: {e!r}")


class DirectoryCleanup:
    """
    Removes a directory when this object is garbage collected or when the interpreter exits.

    Keep a reference to it in every object that uses the directory. Shallow copies of such an object
    (e.g. `SaveResult.with_format`) share the reference, so the directory is only removed
    when the last user is gone.
    """

    def __init__(self, directory):
        self.directory = str(directory)
        self._finalizer = weakref.finalize(self, _remove_dir, self.directory)


@dataclass(frozen=True)
class AggregateSpatialOutput:
    """Where the JVM writes an `aggregate_spatial` result, and how to get it in a driver-local directory."""

    format: str
    filesystem: str
    path: str

    @classmethod
    def from_config(cls, message: str = "n/a") -> "AggregateSpatialOutput":
        config = get_backend_config()
        output_format = config.aggregate_spatial_output_format
        if output_format not in (CSV, PARQUET):
            raise ValueError(
                f"Unsupported aggregate_spatial_output_format {output_format!r}, expected {CSV!r} or {PARQUET!r}"
            )
        filesystem = config.aggregate_spatial_output_filesystem
        if filesystem == FILE:
            path = temp_csv_dir(message=message)
        elif filesystem == DISTRIBUTED:
            root = config.aggregate_spatial_distributed_output_root
            if not root:
                raise ValueError(
                    "aggregate_spatial_output_filesystem 'distributed' requires aggregate_spatial_distributed_output_root"
                    " (e.g. 's3a://bucket/aggregate_spatial')"
                )
            timestamp = datetime.today().strftime("%Y%m%d_%H%M")
            path = f"{root.rstrip('/')}/{timestamp}_{uuid.uuid4().hex}"
            _log.info(f"Using distributed aggregate_spatial output {path!r}: {message}")
        else:
            raise ValueError(
                f"Unsupported aggregate_spatial_output_filesystem {filesystem!r}, expected {FILE!r} or {DISTRIBUTED!r}"
            )
        return cls(format=output_format, filesystem=filesystem, path=path)

    def jvm_args(self) -> tuple:
        """Trailing arguments for the `compute_generic_timeseries_*` methods of `ComputeStatsGeotrellisAdapter`."""
        if self.format == CSV and self.filesystem == FILE:
            # Legacy signature: keeps working with geotrellis-extensions builds without output options.
            return (self.path,)
        return (self.path, self.format, self.filesystem)

    def write_and_fetch(self, write: Callable[..., None]) -> str:
        """
        Let the JVM write the result by calling `write(*self.jvm_args())`
        and return a driver-local directory containing the result file(s).

        For `file` output, the directory is removed if writing fails.
        For `distributed` output, the files are copied to a driver-local temporary directory
        and the distributed output is removed afterwards, also when writing or fetching fails.

        The caller owns the returned directory (see `DirectoryCleanup`).
        """
        if self.filesystem == FILE:
            try:
                write(*self.jvm_args())
            except BaseException:
                shutil.rmtree(self.path, ignore_errors=True)
                raise
            return self.path

        try:
            write(*self.jvm_args())
            return self._fetch()
        finally:
            self._delete_distributed()

    def _hadoop_fs(self):
        import geopyspark

        path = get_jvm().org.apache.hadoop.fs.Path(self.path)
        hadoop_conf = geopyspark.get_spark_context()._jsc.hadoopConfiguration()
        return path.getFileSystem(hadoop_conf), path

    def _fetch(self, max_tries: int = _FETCH_MAX_TRIES, retry_seconds: float = _FETCH_RETRY_SECONDS) -> str:
        from py4j.protocol import Py4JJavaError

        local_dir = tempfile.mkdtemp(prefix="aggregate_spatial_distributed_")
        try:
            for attempt in range(1, max_tries + 1):
                try:
                    if self._copy_to_local(local_dir):
                        return local_dir
                    error = f"{_SUCCESS_MARKER} not (yet) available"
                except Py4JJavaError as e:
                    error = str(e.java_exception)
                if attempt < max_tries:
                    seconds = retry_seconds * 2 ** (attempt - 1)
                    _log.warning(
                        f"Fetching {self.path!r} failed ({error}). Try {attempt}/{max_tries} (sleep:{seconds} seconds)"
                    )
                    time.sleep(seconds)
                else:
                    raise OpenEOApiException(
                        status_code=500,
                        code="EmptyResult",
                        message=f"aggregate_spatial output not available after {max_tries} tries: {error}"
                        f" (intermediate output path on the server: {self.path})",
                    )
        except BaseException:
            shutil.rmtree(local_dir, ignore_errors=True)
            raise

    def _copy_to_local(self, local_dir: str) -> bool:
        """Copy the result files to `local_dir`; return False if the result is not (completely) available."""
        jvm = get_jvm()
        fs, path = self._hadoop_fs()
        if not fs.exists(jvm.org.apache.hadoop.fs.Path(path, _SUCCESS_MARKER)):
            return False
        for status in fs.listStatus(path):
            source = status.getPath()
            name = source.getName()
            if name.startswith(("_", ".")):
                continue
            destination = jvm.org.apache.hadoop.fs.Path(f"file://{local_dir}/{name}")
            # Raw local filesystem: no checksum files next to the copy.
            fs.copyToLocalFile(False, source, destination, True)
        _log.info(f"Fetched {self.path!r} to {local_dir!r}")
        return True

    def _delete_distributed(self):
        try:
            fs, path = self._hadoop_fs()
            fs.delete(path, True)
        except Exception as e:
            _log.warning(f"Failed to clean up distributed aggregate_spatial output {self.path!r}: {e!r}")
