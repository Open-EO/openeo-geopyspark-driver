import gc
import logging
from pathlib import Path

import pytest
from openeo_driver.errors import OpenEOApiException

from openeogeotrellis.testing import gps_config_overrides
from openeogeotrellis.util import aggregate_spatial_output
from openeogeotrellis.util.aggregate_spatial_output import AggregateSpatialOutput, DirectoryCleanup


def test_from_config_default_is_legacy_file_csv():
    output = AggregateSpatialOutput.from_config()

    assert (output.format, output.filesystem) == ("csv", "file")
    assert Path(output.path).is_dir()
    assert output.jvm_args() == (output.path,)


def test_from_config_file_parquet():
    with gps_config_overrides(aggregate_spatial_output_format="parquet"):
        output = AggregateSpatialOutput.from_config()

    assert (output.format, output.filesystem) == ("parquet", "file")
    assert output.jvm_args() == (output.path, "parquet", "file")


def test_from_config_distributed():
    with gps_config_overrides(
        aggregate_spatial_output_filesystem="distributed",
        aggregate_spatial_distributed_output_root="s3a://tmp-bucket/aggregate_spatial/",
    ):
        output = AggregateSpatialOutput.from_config()
        other = AggregateSpatialOutput.from_config()

    assert output.path.startswith("s3a://tmp-bucket/aggregate_spatial/2")
    assert "//aggregate_spatial//" not in output.path
    assert output.path != other.path
    assert output.jvm_args() == (output.path, "csv", "distributed")


def test_from_config_distributed_requires_root():
    with (
        gps_config_overrides(aggregate_spatial_output_filesystem="distributed"),
        pytest.raises(ValueError, match="aggregate_spatial_distributed_output_root"),
    ):
        AggregateSpatialOutput.from_config()


def test_from_config_unsupported_filesystem():
    with gps_config_overrides(aggregate_spatial_output_filesystem="hdfs"), pytest.raises(ValueError, match="hdfs"):
        AggregateSpatialOutput.from_config()


def test_from_config_unsupported_format(tmp_path):
    with (
        gps_config_overrides(
            aggregate_spatial_output_format="json",
            shared_temp_parent_candidates=[str(tmp_path)],
        ),
        pytest.raises(ValueError, match="json"),
    ):
        AggregateSpatialOutput.from_config()
    assert list(tmp_path.iterdir()) == []


def test_write_and_fetch_file(tmp_path):
    output = AggregateSpatialOutput(format="csv", filesystem="file", path=str(tmp_path))
    written = []

    result = output.write_and_fetch(lambda *args: written.append(args))

    assert result == str(tmp_path)
    assert written == [(str(tmp_path),)]
    assert tmp_path.exists()


def test_write_and_fetch_file_cleans_up_when_write_fails(tmp_path):
    result_dir = tmp_path / "result"
    result_dir.mkdir()
    output = AggregateSpatialOutput(format="csv", filesystem="file", path=str(result_dir))

    def write(*args):
        (result_dir / "part-0.csv").write_text("partial")
        raise RuntimeError("write failed")

    with pytest.raises(RuntimeError, match="write failed"):
        output.write_and_fetch(write)

    assert not result_dir.exists()


def test_directory_cleanup_removes_directory_when_garbage_collected(tmp_path):
    directory = tmp_path / "result"
    directory.mkdir()
    (directory / "part-0.csv").write_text("feature_index\n0\n")

    cleanup = DirectoryCleanup(directory)
    assert directory.exists()

    del cleanup
    gc.collect()
    assert not directory.exists()


def test_directory_cleanup_also_runs_at_exit(tmp_path):
    assert DirectoryCleanup(tmp_path)._finalizer.atexit


def test_directory_cleanup_missing_directory(tmp_path, caplog):
    cleanup = DirectoryCleanup(tmp_path / "already-gone")
    del cleanup
    gc.collect()

    assert not [r for r in caplog.records if r.levelno >= logging.WARNING]


def test_directory_cleanup_failure_is_only_logged(tmp_path, monkeypatch, caplog):
    def rmtree(path):
        raise PermissionError("not allowed")

    monkeypatch.setattr(aggregate_spatial_output.shutil, "rmtree", rmtree)
    cleanup = DirectoryCleanup(tmp_path)
    del cleanup
    gc.collect()

    assert "Failed to remove temporary aggregate_spatial directory" in caplog.text
    assert tmp_path.exists()


def _distributed_output(tmp_path: Path, output_format="csv") -> AggregateSpatialOutput:
    # The Hadoop filesystem API resolves a `file://` URI the same way as an `s3a://` one.
    return AggregateSpatialOutput(
        format=output_format, filesystem="distributed", path=f"file://{tmp_path}/distributed/result"
    )


def _remote_dir(output: AggregateSpatialOutput) -> Path:
    return Path(output.path.removeprefix("file://"))


def _write_result(directory: Path, success: bool = True):
    directory.mkdir(parents=True)
    (directory / "part-00000-abc-c000.csv").write_text("feature_index,band_0\n0,1.0\n")
    (directory / ".part-00000-abc-c000.csv.crc").write_text("crc")
    if success:
        (directory / "_SUCCESS").write_text("")


def test_write_and_fetch_distributed(tmp_path):
    output = _distributed_output(tmp_path)
    written = []

    def write(*args):
        written.append(args)
        _write_result(_remote_dir(output))

    local_dir = Path(output.write_and_fetch(write))

    assert written == [(output.path, "csv", "distributed")]
    assert sorted(p.name for p in local_dir.iterdir()) == ["part-00000-abc-c000.csv"]
    assert (local_dir / "part-00000-abc-c000.csv").read_text() == "feature_index,band_0\n0,1.0\n"
    assert not local_dir.is_relative_to(tmp_path)
    assert not _remote_dir(output).exists()


def test_write_and_fetch_distributed_waits_for_success_marker(tmp_path, monkeypatch):
    output = _distributed_output(tmp_path)
    sleeps = []

    def sleep(seconds):
        sleeps.append(seconds)
        if len(sleeps) == 2:
            (_remote_dir(output) / "_SUCCESS").write_text("")

    monkeypatch.setattr(aggregate_spatial_output.time, "sleep", sleep)

    local_dir = Path(output.write_and_fetch(lambda *args: _write_result(_remote_dir(output), success=False)))

    assert sleeps == [2, 4]
    assert [p.name for p in local_dir.iterdir()] == ["part-00000-abc-c000.csv"]
    assert not _remote_dir(output).exists()


def test_write_and_fetch_distributed_not_available(tmp_path, monkeypatch):
    output = _distributed_output(tmp_path)
    sleeps = []
    monkeypatch.setattr(aggregate_spatial_output.time, "sleep", sleeps.append)

    with pytest.raises(OpenEOApiException, match="not available after 5 tries"):
        output.write_and_fetch(lambda *args: None)

    assert sleeps == [2, 4, 8, 16]


def test_write_and_fetch_distributed_cleans_up_when_write_fails(tmp_path):
    output = _distributed_output(tmp_path)

    def write(*args):
        _write_result(_remote_dir(output), success=False)
        raise RuntimeError("write failed")

    with pytest.raises(RuntimeError, match="write failed"):
        output.write_and_fetch(write)

    assert not _remote_dir(output).exists()
