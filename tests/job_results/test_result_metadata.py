from pathlib import Path

from openeo_driver.constants import ASSET_PROPERTY
from openeo_driver.dry_run import DryRunDataTracer
from openeo_driver.save_result import JSONResult, NullResult

from openeogeotrellis.integrations.job_storage import get_job_storage
from openeogeotrellis.job_results.result_metadata import (
    CollectNodesVisitor,
    _extract_temporal_extent_from_items,
    assemble_result_metadata,
    convert_asset_outputs_to_s3_urls,
    convert_legacy_properties,
    extract_result_metadata,
    href_from_job_local_path,
)
from openeogeotrellis.job_results.settings import JobResultsSettings, ResultCubeMetadata
from openeogeotrellis.testing import gps_config_overrides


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


def test_assemble_result_metadata_without_gdal():
    tracer = DryRunDataTracer()
    result = JSONResult({"a": 1})
    metadata = assemble_result_metadata(
        tracer=tracer,
        result=result,
        job_dir=Path("/tmp/job-123"),
        unique_process_ids={"load_collection", "save_result"},
        apply_gdal=False,
        result_cube_metadata=lambda r: ResultCubeMetadata(epsg=4326, instruments=["msi"]),
        settings=_settings(),
        summarize_exception=lambda e: str(e),
        extract_asset_metadata=lambda *a, **kw: (_ for _ in ()).throw(AssertionError("should not be called")),
        asset_metadata={"openEO.tif": {"href": "openEO.tif"}},
    )

    assert metadata["assets"] == {"openEO.tif": {"href": "openEO.tif"}}
    assert metadata["epsg"] == 4326
    assert metadata["instruments"] == ["msi"]
    assert metadata["processing:facility"] == "VITO - SPARK"
    assert metadata["processing:software"] == "openeo-geotrellis-dummy-version"
    assert set(metadata["unique_process_ids"]) == {"load_collection", "save_result"}
    assert metadata["providers"] == []


def test_assemble_result_metadata_null_result_has_no_assets():
    tracer = DryRunDataTracer()
    metadata = assemble_result_metadata(
        tracer=tracer,
        result=NullResult(),
        job_dir=Path("/tmp/job-123"),
        unique_process_ids=set(),
        apply_gdal=False,
        result_cube_metadata=lambda r: ResultCubeMetadata(epsg=None, instruments=[]),
        settings=_settings(),
        summarize_exception=lambda e: str(e),
        extract_asset_metadata=lambda *a, **kw: None,
        asset_metadata={"should-be-ignored.tif": {"href": "should-be-ignored.tif"}},
    )
    assert "assets" not in metadata


def test_assemble_result_metadata_apply_gdal_calls_extract_asset_metadata():
    calls = []

    def fake_extract_asset_metadata(job_result_metadata, asset_metadata, job_dir, epsg):
        calls.append((asset_metadata, job_dir, epsg))
        job_result_metadata["assets"] = asset_metadata

    tracer = DryRunDataTracer()
    metadata = assemble_result_metadata(
        tracer=tracer,
        result=JSONResult({"a": 1}),
        job_dir=Path("/tmp/job-123"),
        unique_process_ids=set(),
        apply_gdal=True,
        result_cube_metadata=lambda r: ResultCubeMetadata(epsg=None, instruments=[]),
        settings=_settings(),
        summarize_exception=lambda e: str(e),
        extract_asset_metadata=fake_extract_asset_metadata,
        asset_metadata={"openEO.tif": {"href": "openEO.tif"}},
    )

    assert calls == [({"openEO.tif": {"href": "openEO.tif"}}, Path("/tmp/job-123"), None)]
    assert metadata["assets"] == {"openEO.tif": {"href": "openEO.tif"}}


def test_assemble_result_metadata_apply_gdal_error_is_summarized(caplog):
    def failing_extract_asset_metadata(*args, **kwargs):
        raise ValueError("boom")

    tracer = DryRunDataTracer()
    metadata = assemble_result_metadata(
        tracer=tracer,
        result=JSONResult({"a": 1}),
        job_dir=Path("/tmp/job-123"),
        unique_process_ids=set(),
        apply_gdal=True,
        result_cube_metadata=lambda r: ResultCubeMetadata(epsg=None, instruments=[]),
        settings=_settings(),
        summarize_exception=lambda e: f"summarized: {e}",
        extract_asset_metadata=failing_extract_asset_metadata,
        asset_metadata={},
    )
    # the gdal extraction failure is swallowed and logged, not raised
    assert "assets" not in metadata
    assert "summarized: boom" in caplog.text


def test_convert_asset_outputs_to_s3_urls():
    job_metadata = {
        "assets": {"a.tif": {"href": "a.tif"}, "b.tif": {"href": "s3://already/there.tif"}},
        "items": [{"assets": {"c.tif": {"href": "c.tif"}}}],
    }

    result = convert_asset_outputs_to_s3_urls(job_metadata, output_href=lambda href: f"s3://bucket/{href}")

    assert result["assets"]["a.tif"]["href"] == "s3://bucket/a.tif"
    assert result["assets"]["b.tif"]["href"] == "s3://already/there.tif"
    assert result["items"][0]["assets"]["c.tif"]["href"] == "s3://bucket/c.tif"
    # original is untouched
    assert job_metadata["assets"]["a.tif"]["href"] == "a.tif"


def test_href_from_job_local_path_file():
    href = href_from_job_local_path("/tmp/aux.txt", job_storage=get_job_storage())
    assert href == "file:///tmp/aux.txt"


def test_href_from_job_local_path_s3():
    with gps_config_overrides(job_storage_type="aws_s3", job_aws_s3_bucket_name="my-bucket"):
        href = href_from_job_local_path("/tmp/aux.txt", job_storage=get_job_storage())
    assert href == "s3://my-bucket/tmp/aux.txt"


def test_href_from_job_local_path_azure():
    with gps_config_overrides(
        job_storage_type="azure_blob",
        job_azure_storage_account_name="acc",
        job_azure_storage_container_name="cont",
    ):
        href = href_from_job_local_path("/tmp/aux.txt", job_storage=get_job_storage())
    assert href == "https://acc.blob.core.windows.net/cont/tmp/aux.txt"


def test_collect_nodes():
    process_graph = {
        "lc": {"process_id": "load_collection", "arguments": {"id": "S2"}},
        "apply": {
            "process_id": "apply",
            "arguments": {
                "data": {"from_node": "lc"},
                "process": {
                    "process_graph": {
                        "abs": {"process_id": "absolute", "arguments": {"x": {"from_parameter": "x"}}},
                        "add": {
                            "process_id": "add",
                            "arguments": {"x": {"from_node": "abs"}, "y": 1},
                            "result": True,
                        },
                    }
                },
            },
        },
        "save": {"process_id": "save_result", "arguments": {"data": {"from_node": "apply"}}, "result": True},
    }
    assert len(CollectNodesVisitor().accept_process_graph(process_graph).nodes) == 5


def test_collect_nodes_shared_node():
    """A node referenced multiple times is counted once."""
    process_graph = {
        "lc": {"process_id": "load_collection", "arguments": {"id": "S2"}},
        "merge": {
            "process_id": "merge_cubes",
            "arguments": {"cube1": {"from_node": "lc"}, "cube2": {"from_node": "lc"}},
            "result": True,
        },
    }
    assert len(CollectNodesVisitor().accept_process_graph(process_graph).nodes) == 2


class TestExtractTemporalExtentFromItems:
    def test_range_with_null_datetime(self):
        items = [
            {
                "properties": {
                    "datetime": None,
                    "start_datetime": "2020-01-01T00:00:00Z",
                    "end_datetime": "2020-01-10T00:00:00Z",
                }
            }
        ]
        start, end = _extract_temporal_extent_from_items(items)
        assert start.isoformat().startswith("2020-01-01")
        assert end.isoformat().startswith("2020-01-10")

    def test_item_without_date_is_ignored(self):
        assert _extract_temporal_extent_from_items([{"properties": {"datetime": None}}]) == (None, None)

    def test_only_datetime(self):
        start, end = _extract_temporal_extent_from_items([{"properties": {"datetime": "2020-01-05T00:00:00Z"}}])
        assert start == end
        assert start.isoformat().startswith("2020-01-05")

    def test_multiple_items_take_min_start_and_max_end(self):
        items = [
            {
                "properties": {
                    "datetime": None,
                    "start_datetime": "2020-01-03T00:00:00Z",
                    "end_datetime": "2020-01-04T00:00:00Z",
                }
            },
            {"properties": {"datetime": "2020-01-01T00:00:00Z"}},
            {
                "properties": {
                    "datetime": None,
                    "start_datetime": "2020-01-02T00:00:00Z",
                    "end_datetime": "2020-01-10T00:00:00Z",
                }
            },
        ]
        start, end = _extract_temporal_extent_from_items(items)
        assert start.isoformat().startswith("2020-01-01")
        assert end.isoformat().startswith("2020-01-10")

    def test_partial_range_falls_back_to_datetime(self):
        items = [{"properties": {"datetime": "2020-01-05T00:00:00Z", "start_datetime": "2020-01-01T00:00:00Z"}}]
        start, end = _extract_temporal_extent_from_items(items)
        assert start.isoformat().startswith("2020-01-01")
        assert end.isoformat().startswith("2020-01-05")

    def test_item_without_properties(self):
        assert _extract_temporal_extent_from_items([{"id": "a", "assets": {}}]) == (None, None)


class TestExtractResultMetadataTemporalExtent:
    def test_temporal_extent_from_items_without_source_constraints(self):
        items = [
            {
                "properties": {
                    "datetime": None,
                    "start_datetime": "2020-01-01T00:00:00Z",
                    "end_datetime": "2020-01-10T00:00:00Z",
                }
            }
        ]
        metadata = extract_result_metadata(DryRunDataTracer(), stac_items=items)
        assert metadata["start_datetime"] == "2020-01-01T00:00:00Z"
        assert metadata["end_datetime"] == "2020-01-10T00:00:00Z"

    def test_source_constraints_take_precedence_over_items(self):
        tracer = DryRunDataTracer()
        tracer.load_collection(collection_id="S2", arguments={"temporal_extent": ["2021-01-01", "2021-02-01"]})
        items = [{"properties": {"datetime": "2020-01-05T00:00:00Z"}}]
        metadata = extract_result_metadata(tracer, stac_items=items)
        assert metadata["start_datetime"] == "2021-01-01T00:00:00Z"
        assert metadata["end_datetime"] == "2021-02-01T00:00:00Z"


def test_convert_legacy_properties():
    results_metadata = {
        "assets": {"a.tif": {"href": "/jobs/j-123/a.tif", "output_dir": "/jobs/j-123"}},
        "items": [
            {
                "id": "item1",
                "assets": {"b.tif": {"href": "s3://bucket/j-123/b.tif", "output_dir": "s3://bucket/j-123"}},
            }
        ],
    }

    assert convert_legacy_properties(results_metadata) == {
        "assets": {"a.tif": {"href": "/jobs/j-123/a.tif", ASSET_PROPERTY.OUTPUT_DIR: "/jobs/j-123"}},
        "items": [
            {
                "id": "item1",
                "assets": {
                    "b.tif": {"href": "s3://bucket/j-123/b.tif", ASSET_PROPERTY.OUTPUT_DIR: "s3://bucket/j-123"}
                },
            }
        ],
    }


def test_convert_legacy_properties_current_properties_take_precedence():
    results_metadata = {"assets": {"a.tif": {"output_dir": "/legacy", ASSET_PROPERTY.OUTPUT_DIR: "/current"}}}

    assert convert_legacy_properties(results_metadata) == {"assets": {"a.tif": {ASSET_PROPERTY.OUTPUT_DIR: "/current"}}}


def test_convert_legacy_properties_empty():
    assert convert_legacy_properties({}) == {}
    assert convert_legacy_properties(None) is None
    assert convert_legacy_properties({"assets": None, "items": None}) == {"assets": None, "items": None}
