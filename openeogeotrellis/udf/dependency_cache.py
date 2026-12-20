"""Local, cross-worker cache for unpacked Python UDF dependencies."""

import contextlib
import errno
import fcntl
import hashlib
import logging
import os
import shutil
import stat
import tarfile
import tempfile
from pathlib import Path
from typing import Iterator, Union

import pyspark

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
    candidates = []
    if pyspark.SparkFiles._is_running_on_worker:
        candidates.append(Path(pyspark.SparkFiles.getRootDirectory()))
    candidates.extend([Path.cwd(), Path(tempfile.gettempdir())])

    for parent in candidates:
        root = parent / f".openeo-udf-dependencies-{os.getuid()}"
        try:
            root.mkdir(mode=0o700, exist_ok=True)
        except OSError as exc:
            if exc.errno in (errno.EACCES, errno.EPERM, errno.EROFS):
                continue
            raise
        info = root.lstat()
        if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
            raise RuntimeError(f"UDF dependency cache must be a private directory owned by the current user: {root}")
        return root
    raise PermissionError("No writable local directory for the UDF dependency cache")


def _archive_identity(archive: Path) -> tuple:
    info = archive.stat()
    return (str(archive.resolve()), info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns)


@contextlib.contextmanager
def cached_udf_dependencies(archive: Union[str, Path]) -> Iterator[Path]:
    archive = Path(archive)
    identity = _archive_identity(archive)
    key = hashlib.sha256(repr(identity).encode("utf-8")).hexdigest()
    root = _cache_root()
    entry = root / f"{_ENTRY_PREFIX}{key}"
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
                if _archive_identity(archive) != identity:
                    raise RuntimeError(f"UDF dependency archive changed while extracting: {archive}")
                staging.rename(entry)
    yield entry / "packages"
