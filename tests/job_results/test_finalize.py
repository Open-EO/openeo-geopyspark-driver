import json
import logging
import re
from pathlib import Path
from typing import List, Optional

import dirty_equals
import pytest
from openeo_driver.dry_run import DryRunDataTracer
from openeo_driver.save_result import JSONResult, SaveResult

from openeogeotrellis.integrations.job_storage import get_job_storage
from openeogeotrellis.job_results.finalize import finalize_job, write_failure_metadata
from openeogeotrellis.job_results.settings import JobResultsSettings, ResultCubeMetadata


def _settings(**overrides) -> JobResultsSettings:
    values = dict(
        job_id="j-123",
        stac11_mode=False,
        omit_derived_from_links=False,
        detailed_asset_metadata=True,
        concurrent_save_results=1,
        remove_exported_assets=False,
        export_workspace_enable_merge=False,
        max_soft_errors_ratio=0.0,
        institution="VITO - dummy-version",
        processing_facility="VITO - SPARK",
        processing_software="openeo-geotrellis-dummy-version",
        provider={},
        gdalinfo_from_file=True,
        gdalinfo_use_subprocess=False,
        item_collection_glob="items_*.json",
        job_storage=get_job_storage(),
        export_workspace_merge_derived_from_links=True,
    )
    values.update(overrides)
    return JobResultsSettings(**values)


class _RecordingHooks:
    """A recording fake `JobResultsHooks`: no JVM, no deployment branching."""

    def __init__(self):
        self.calls: List[tuple] = []

    def result_cube_metadata(self, result: SaveResult) -> ResultCubeMetadata:
        self.calls.append(("result_cube_metadata", result))
        return ResultCubeMetadata(epsg=None, instruments=[])

    def usage_metadata(self, *, omit_derived_from_links: bool = False) -> dict:
        self.calls.append(("usage_metadata", omit_derived_from_links))
        return {"usage": {}, "links": [], "auxiliary_links": []}

    def detailed_metrics(self) -> Optional[dict]:
        return None

    def prepare_result_options(self, result: SaveResult) -> None:
        self.calls.append(("prepare_result_options", result))

    def after_assets_written(self, assets_metadata: List[dict], job_dir: Path) -> None:
        self.calls.append(("after_assets_written", list(assets_metadata), job_dir))

    def before_export_workspace(self) -> None:
        self.calls.append(("before_export_workspace",))

    def localize_asset(self, href: str, job_dir: Path) -> Optional[Path]:
        self.calls.append(("localize_asset", href, job_dir))
        return None

    def output_href(self, href: str) -> str:
        return href

    def publish_metadata_file(self, metadata_file: Path) -> None:
        self.calls.append(("publish_metadata_file", metadata_file))

    def publish_auxiliary_file(self, path: Path, job_dir: Path, *, for_export_workspace: bool) -> str:
        self.calls.append(("publish_auxiliary_file", path, job_dir, for_export_workspace))
        return f"file://{path}"

    def summarize_exception(self, e: Exception) -> str:
        return f"summarized: {e}"

    def call_names(self) -> List[str]:
        return [call[0] for call in self.calls]


class _SoftErrorHooks(_RecordingHooks):
    def __init__(self, soft_error_ratio: float):
        super().__init__()
        self._soft_error_ratio = soft_error_ratio

    def usage_metadata(self, *, omit_derived_from_links: bool = False) -> dict:
        self.calls.append(("usage_metadata", omit_derived_from_links))
        return {
            "usage": {"sar_backscatter_soft_errors": {"value": self._soft_error_ratio, "unit": "fraction"}},
            "links": [],
            "auxiliary_links": [],
        }


class _FailingResult(SaveResult):
    def write_assets(self, directory) -> dict:
        raise RuntimeError("write_assets boom")


class _FakeResult(SaveResult):
    """A `SaveResult` that writes a single, uniquely-named asset (unlike `JSONResult`,
    which always writes to the same "result.json" regardless of which result it is)."""

    def __init__(self, asset_name: str, content: dict, **kwargs):
        super().__init__(**kwargs)
        self._asset_name = asset_name
        self._content = content

    def write_assets(self, directory) -> dict:
        output_dir = Path(directory).parent
        asset_path = output_dir / self._asset_name
        asset_path.write_text(json.dumps(self._content))
        return {self._asset_name: {"href": str(asset_path), "roles": ["data"], "type": "application/json"}}


class _GeometryTracer(DryRunDataTracer):
    def __init__(self, geometry=None):
        super().__init__()
        self._geometry = geometry

    def get_last_geometry(self, operation="aggregate_spatial"):
        return self._geometry


def _job_paths(tmp_path):
    job_dir = tmp_path / "job"
    job_dir.mkdir()
    output_file = job_dir / "openEO.json"
    metadata_file = job_dir / "job_metadata.json"
    return job_dir, output_file, metadata_file


def _read_metadata(metadata_file: Path) -> dict:
    return json.loads(metadata_file.read_text())


def test_single_result(tmp_path):
    job_dir, output_file, metadata_file = _job_paths(tmp_path)
    hooks = _RecordingHooks()

    finalize_job(
        JSONResult({"a": 1}),
        tracer=DryRunDataTracer(),
        process_graph={"nop": {"process_id": "discard_result", "arguments": {}, "result": True}},
        job_specification={"process_graph": {}},
        job_dir=job_dir,
        output_file=output_file,
        metadata_file=metadata_file,
        settings=_settings(),
        hooks=hooks,
        workspace_repository=None,
    )

    metadata = _read_metadata(metadata_file)
    assert list(metadata["assets"].keys()) == ["result.json"]
    assert "after_assets_written" in hooks.call_names()
    # early, mid and final writes
    assert hooks.call_names().count("publish_metadata_file") == 3


@pytest.mark.parametrize("detailed_metrics", [None, {"metrics": {"load_pixel_total": {"unit": "megapixel", "data": {"S2": 12.0}}}}])
def test_detailed_metrics_logged(tmp_path, caplog, detailed_metrics):
    caplog.set_level(logging.INFO)
    job_dir, output_file, metadata_file = _job_paths(tmp_path)

    stored_documents = []

    class _MetricsHooks(_RecordingHooks):
        def detailed_metrics(self) -> Optional[dict]:
            return detailed_metrics

        def publish_auxiliary_file(self, path: Path, job_dir: Path, *, for_export_workspace: bool) -> str:
            # the document is in a temp dir that is cleaned up afterwards
            stored_documents.append(json.loads(path.read_text()))
            return super().publish_auxiliary_file(path, job_dir, for_export_workspace=for_export_workspace)

    hooks = _MetricsHooks()

    finalize_job(
        JSONResult({"a": 1}),
        tracer=DryRunDataTracer(),
        process_graph={"nop": {"process_id": "discard_result", "arguments": {}, "result": True}},
        job_specification={"process_graph": {}},
        job_dir=job_dir,
        output_file=output_file,
        metadata_file=metadata_file,
        settings=_settings(),
        hooks=hooks,
        workspace_repository=None,
    )

    messages = [m for m in caplog.messages if m.startswith("Detailed metrics of job")]
    metrics_links = [
        link for link in _read_metadata(metadata_file).get("links", []) if link.get("title") == "Detailed metrics"
    ]
    published = [c for c in hooks.calls if c[0] == "publish_auxiliary_file"]
    if detailed_metrics:
        assert messages == [f"Detailed metrics of job {_settings().job_id}: {json.dumps(detailed_metrics)}"]
        assert len(metrics_links) == 1
        assert metrics_links[0]["rel"] == "related"
        assert metrics_links[0]["type"] == "application/json"
        assert metrics_links[0]["href"].endswith("detailed-metrics.json")
        assert len(published) == 1
        assert published[0][1].name == "detailed-metrics.json"
        assert published[0][2] == job_dir
        assert stored_documents == [detailed_metrics]
    else:
        assert messages == []
        assert metrics_links == []
        assert published == []


def test_multiple_results(tmp_path):
    job_dir, output_file, metadata_file = _job_paths(tmp_path)
    hooks = _RecordingHooks()

    finalize_job(
        [_FakeResult("a.json", {"a": 1}), _FakeResult("b.json", {"b": 2})],
        tracer=DryRunDataTracer(),
        process_graph={"nop": {"process_id": "discard_result", "arguments": {}, "result": True}},
        job_specification={"process_graph": {}},
        job_dir=job_dir,
        output_file=output_file,
        metadata_file=metadata_file,
        settings=_settings(),
        hooks=hooks,
        workspace_repository=None,
    )

    metadata = _read_metadata(metadata_file)
    assert set(metadata["assets"].keys()) == {"a.json", "b.json"}


def test_threaded_writing(tmp_path):
    job_dir, output_file, metadata_file = _job_paths(tmp_path)
    hooks = _RecordingHooks()

    finalize_job(
        [_FakeResult("a.json", {"a": 1}), _FakeResult("b.json", {"b": 2})],
        tracer=DryRunDataTracer(),
        process_graph={"nop": {"process_id": "discard_result", "arguments": {}, "result": True}},
        job_specification={"process_graph": {}},
        job_dir=job_dir,
        output_file=output_file,
        metadata_file=metadata_file,
        settings=_settings(concurrent_save_results=2),
        hooks=hooks,
        workspace_repository=None,
    )

    metadata = _read_metadata(metadata_file)
    assert set(metadata["assets"].keys()) == {"a.json", "b.json"}


def test_stac11_mode(tmp_path):
    job_dir, output_file, metadata_file = _job_paths(tmp_path)
    hooks = _RecordingHooks()

    finalize_job(
        JSONResult({"a": 1}),
        tracer=DryRunDataTracer(),
        process_graph={"nop": {"process_id": "discard_result", "arguments": {}, "result": True}},
        job_specification={"process_graph": {}},
        job_dir=job_dir,
        output_file=output_file,
        metadata_file=metadata_file,
        settings=_settings(stac11_mode=True),
        hooks=hooks,
        workspace_repository=None,
    )

    metadata = _read_metadata(metadata_file)
    assert len(metadata["items"]) == 1
    item = metadata["items"][0]
    assert list(item["assets"].keys()) == ["result.json"]


def test_sample_by_feature_with_geometry(tmp_path):
    job_dir, output_file, metadata_file = _job_paths(tmp_path)
    hooks = _RecordingHooks()
    result = JSONResult({"a": 1})
    result.options["sample_by_feature"] = True
    geometry = object()

    finalize_job(
        result,
        tracer=_GeometryTracer(geometry=geometry),
        process_graph={"nop": {"process_id": "discard_result", "arguments": {}, "result": True}},
        job_specification={"process_graph": {}},
        job_dir=job_dir,
        output_file=output_file,
        metadata_file=metadata_file,
        settings=_settings(),
        hooks=hooks,
        workspace_repository=None,
    )

    assert result.options["geometries"] is geometry


def test_sample_by_feature_without_geometry(tmp_path):
    job_dir, output_file, metadata_file = _job_paths(tmp_path)
    hooks = _RecordingHooks()
    result = JSONResult({"a": 1})
    result.options["sample_by_feature"] = True

    finalize_job(
        result,
        tracer=_GeometryTracer(geometry=None),
        process_graph={"nop": {"process_id": "discard_result", "arguments": {}, "result": True}},
        job_specification={"process_graph": {}},
        job_dir=job_dir,
        output_file=output_file,
        metadata_file=metadata_file,
        settings=_settings(),
        hooks=hooks,
        workspace_repository=None,
    )

    assert "geometries" not in result.options


def test_soft_error_ratio_exceeded(tmp_path):
    job_dir, output_file, metadata_file = _job_paths(tmp_path)
    hooks = _SoftErrorHooks(soft_error_ratio=0.5)

    with pytest.raises(ValueError, match="Too many soft errors"):
        finalize_job(
            JSONResult({"a": 1}),
            tracer=DryRunDataTracer(),
            process_graph={"nop": {"process_id": "discard_result", "arguments": {}, "result": True}},
            job_specification={"process_graph": {}},
            job_dir=job_dir,
            output_file=output_file,
            metadata_file=metadata_file,
            settings=_settings(max_soft_errors_ratio=0.1),
            hooks=hooks,
            workspace_repository=None,
        )

    # the `finally` write still happened
    assert metadata_file.exists()


def test_failure_during_asset_writing_still_writes_metadata(tmp_path):
    job_dir, output_file, metadata_file = _job_paths(tmp_path)
    hooks = _RecordingHooks()

    with pytest.raises(RuntimeError, match="write_assets boom"):
        finalize_job(
            _FailingResult(),
            tracer=DryRunDataTracer(),
            process_graph={"nop": {"process_id": "discard_result", "arguments": {}, "result": True}},
            job_specification={"process_graph": {}},
            job_dir=job_dir,
            output_file=output_file,
            metadata_file=metadata_file,
            settings=_settings(),
            hooks=hooks,
            workspace_repository=None,
        )

    # the early write succeeded and the `finally` write re-wrote the same (still empty) metadata
    metadata = _read_metadata(metadata_file)
    assert metadata.get("assets", {}) == {}
    assert hooks.call_names().count("publish_metadata_file") == 2


def test_write_failure_metadata(tmp_path):
    _, _, metadata_file = _job_paths(tmp_path)
    hooks = _RecordingHooks()

    write_failure_metadata(metadata_file=metadata_file, settings=_settings(), hooks=hooks)

    metadata = _read_metadata(metadata_file)
    assert metadata.get("assets", {}) == {}
    assert hooks.call_names() == ["usage_metadata", "publish_metadata_file"]


def test_write_failure_metadata_stac11_mode(tmp_path):
    _, _, metadata_file = _job_paths(tmp_path)
    hooks = _RecordingHooks()

    write_failure_metadata(metadata_file=metadata_file, settings=_settings(stac11_mode=True), hooks=hooks)

    metadata = _read_metadata(metadata_file)
    assert metadata["items"] == []


def test_metadata_write_phases_logged(tmp_path, caplog):
    caplog.set_level(logging.INFO)
    job_dir, output_file, metadata_file = _job_paths(tmp_path)

    finalize_job(
        JSONResult({"a": 1}),
        tracer=DryRunDataTracer(),
        process_graph={"nop": {"process_id": "discard_result", "arguments": {}, "result": True}},
        job_specification={"process_graph": {}},
        job_dir=job_dir,
        output_file=output_file,
        metadata_file=metadata_file,
        settings=_settings(),
        hooks=_RecordingHooks(),
        workspace_repository=None,
    )

    file_info = f"file_size={metadata_file.stat().st_size}"
    path = re.escape(str(metadata_file))
    messages = [m for m in caplog.messages if "job metadata" in m]
    assert messages == [
        f"Writing job metadata (phase='initial') to {metadata_file} (current state: non-existent)",
        dirty_equals.IsStr(
            regex=rf"Wrote job metadata \(phase='initial'\) to {path}: \d+ characters, resulting state: file_size=\d+"
        ),
        dirty_equals.IsStr(
            regex=rf"Writing job metadata \(phase='assets-written'\) to {path} \(current state: file_size=\d+\)"
        ),
        dirty_equals.IsStr(
            regex=rf"Wrote job metadata \(phase='assets-written'\) to {path}: \d+ characters, resulting state: file_size=\d+"
        ),
        dirty_equals.IsStr(regex=rf"Writing job metadata \(phase='final'\) to {path} \(current state: file_size=\d+\)"),
        dirty_equals.IsStr(
            regex=rf"Wrote job metadata \(phase='final'\) to {path}: \d+ characters, resulting state: {file_info}"
        ),
    ]


class _NanAssetResult(_FakeResult):
    """A `SaveResult` whose written asset metadata contains a NaN (not allowed in standard JSON)."""

    def write_assets(self, directory) -> dict:
        assets = super().write_assets(directory)
        for asset in assets.values():
            asset["raster:bands"] = [{"name": "b1", "nodata": float("nan")}]
        return assets


def test_metadata_serialization_failure_keeps_previous_file(tmp_path):
    """
    The asset metadata (with NaN) only becomes part of the job metadata after the assets are written,
    so the "initial" write succeeds, but the "assets-written" and "final" (re)writes fail to serialize.
    These failing writes should not truncate the previously written metadata file.
    """
    job_dir, output_file, metadata_file = _job_paths(tmp_path)
    hooks = _RecordingHooks()

    with pytest.raises(ValueError, match="Failed to serialize job metadata \\(phase='final'\\)") as exc_info:
        finalize_job(
            _NanAssetResult("a.json", {"a": 1}),
            tracer=DryRunDataTracer(),
            process_graph={"nop": {"process_id": "discard_result", "arguments": {}, "result": True}},
            job_specification={"process_graph": {}},
            job_dir=job_dir,
            output_file=output_file,
            metadata_file=metadata_file,
            settings=_settings(),
            hooks=hooks,
            workspace_repository=None,
        )

    assert isinstance(exc_info.value.__cause__, ValueError)
    assert "Out of range float values are not JSON compliant" in str(exc_info.value.__cause__)

    # the initial metadata file is not truncated by the failing (re)writes
    metadata = _read_metadata(metadata_file)
    assert metadata.get("assets", {}) == {}
    assert hooks.call_names().count("publish_metadata_file") == 1
    # no leftover temp files
    assert sorted(p.name for p in job_dir.iterdir()) == ["a.json", "job_metadata.json"]


def test_metadata_write_is_atomic(tmp_path, monkeypatch):
    """A failure while writing the file should leave the previous metadata file intact."""
    _, _, metadata_file = _job_paths(tmp_path)
    hooks = _RecordingHooks()
    write_failure_metadata(metadata_file=metadata_file, settings=_settings(), hooks=hooks)
    original = metadata_file.read_text()
    assert len(original) > 0

    class _FailingFile:
        def __init__(self, f):
            self._f = f

        def __enter__(self):
            return self

        def __exit__(self, *args):
            self._f.close()

        def write(self, text):
            self._f.write(text[:10])
            raise OSError("No space left on device")

    real_open = open
    monkeypatch.setattr("builtins.open", lambda *args, **kwargs: _FailingFile(real_open(*args, **kwargs)))

    with pytest.raises(OSError, match="No space left on device"):
        write_failure_metadata(metadata_file=metadata_file, settings=_settings(), hooks=hooks)

    monkeypatch.undo()
    assert metadata_file.read_text() == original
    assert sorted(p.name for p in metadata_file.parent.iterdir()) == ["job_metadata.json"]
