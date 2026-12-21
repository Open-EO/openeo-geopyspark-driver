"""Local, cross-worker cache for unpacked Python UDF dependencies."""

import contextlib
import fcntl
import hashlib
import logging
import shutil
import tarfile
import tempfile
from pathlib import Path
from typing import Iterator, Union

from openeo.util import TimingLogger
from openeo_driver.util.logging import DeveloperLogger

_log = logging.getLogger(__name__)
_dev_log = DeveloperLogger(_log)
_ENTRY_PREFIX = "archive-"
_STAGING_PREFIX = "unpacking-"


@contextlib.contextmanager
def _lock(path: Path, operation: int):
    with path.open("a+b") as lock_file:
        fcntl.flock(lock_file, operation)
        try:
            yield
        finally:
            fcntl.flock(lock_file, fcntl.LOCK_UN)


def _cache_root() -> Path:
    root = Path(tempfile.gettempdir()) / "openeo-udf-dependencies"
    root.mkdir(parents=True, exist_ok=True)
    return root


@contextlib.contextmanager
def cached_udf_dependencies(archive: Union[str, Path]) -> Iterator[Path]:
    archive = Path(archive)
    # The archive is assumed to stay unchanged for the lifetime of a job, so its path identifies the content.
    key = hashlib.sha256(str(archive).encode("utf-8")).hexdigest()
    root = _cache_root()
    entry = root / f"{_ENTRY_PREFIX}{key}"
    if entry.is_dir():
        yield entry / "packages"
        return
    with _lock(root / ".lock", fcntl.LOCK_EX):
        if not entry.is_dir():
            with tempfile.TemporaryDirectory(prefix=_STAGING_PREFIX, dir=root) as staging:
                staging = Path(staging)
                packages = staging / "packages"
                packages.mkdir()
                with TimingLogger(
                    title=f"Extracting Python UDF dependencies from {archive} to {packages}", logger=_dev_log.info
                ):
                    if tarfile.is_tarfile(archive):
                        shutil.unpack_archive(filename=archive, extract_dir=packages, filter="data")
                    else:
                        shutil.unpack_archive(filename=archive, extract_dir=packages)
                staging.rename(entry)
    yield entry / "packages"
