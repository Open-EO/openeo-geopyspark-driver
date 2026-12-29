import datetime as dt
from pathlib import PurePath, Path
from typing import Set, List
from urllib.parse import urlparse

import botocore.exceptions
import mock
from openeo_driver.workspace import MergeOptions
from pystac import Catalog, Collection, Extent, SpatialExtent, TemporalExtent, Item, CatalogType, Asset, Link, RelType
import pytest

from openeo_driver.errors import InternalException
from openeo_driver.util.date_math import now_utc
from openeogeotrellis.integrations.s3_client import S3ClientBuilder
from openeogeotrellis.integrations.s3proxy.exceptions import S3ProxyClientUnavailable
from openeogeotrellis.workspace import ObjectStorageWorkspace
from openeogeotrellis.workspace.custom_stac_io import CustomStacIO


@pytest.mark.parametrize("remove_original", [False, True])
@pytest.mark.parametrize("relative_source_file", [False, True])
def test_import_file(tmp_path, mock_s3_client, mock_s3_bucket, remove_original, relative_source_file):
    source_directory = tmp_path / "src"
    source_directory.mkdir()
    source_file_absolute = source_directory / "file"
    source_file_absolute.touch()
    source_file_mtime_ns = source_file_absolute.stat().st_mtime_ns
    if relative_source_file:
        source_file = source_file_absolute.relative_to(source_directory)
    else:
        source_file = source_file_absolute
    merge = "some/target"

    workspace = ObjectStorageWorkspace(bucket=mock_s3_bucket.name, region="waw3-1")
    workspace_uri = workspace.import_file(
        common_path=source_directory, file=source_file, merge=merge, remove_original=remove_original
    )

    assert workspace_uri == f"s3://{workspace.bucket}/{merge}/{source_file_absolute.name}"

    expected_asset_key = f"{merge}/{source_file_absolute.name}"
    assert _workspace_keys(mock_s3_client, workspace.bucket, prefix=merge) == {expected_asset_key}

    asset_object_metadata = mock_s3_bucket.Object(key=expected_asset_key).metadata
    assert asset_object_metadata["md5"] == "d41d8cd98f00b204e9800998ecf8427e"
    assert int(asset_object_metadata["mtime"]) == pytest.approx(source_file_mtime_ns, abs=1_000_000_000)  # 1s leeway

    assert source_file_absolute.exists() != remove_original


@pytest.mark.parametrize("remove_original", [False, True])
def test_import_object(tmp_path, mock_s3_client, mock_s3_bucket, remove_original):
    source_bucket = target_bucket = mock_s3_bucket.name
    source_key = "some/source/object"
    merge = "some/target"
    assert source_key != merge

    source_directory = tmp_path / "src"
    source_directory.mkdir()
    source_file = source_directory / "file"
    source_file.touch()

    with open(source_file, "rb") as f:
        mock_s3_client.put_object(Bucket=source_bucket, Key=source_key, Body=f.read())

    assert _workspace_keys(mock_s3_client, source_bucket, prefix=source_key) == {source_key}

    workspace = ObjectStorageWorkspace(bucket=target_bucket, region="eu-nl")
    workspace_uri = workspace.import_object(
        common_path="some/source/",
        s3_uri=f"s3://{source_bucket}/{source_key}",
        merge=merge,
        remove_original=remove_original,
    )

    assert workspace_uri == f"s3://{target_bucket}/some/target/object"
    assert _workspace_keys(mock_s3_client, workspace.bucket, prefix=merge) == {"some/target/object"}

    if remove_original:
        assert _workspace_keys(mock_s3_client, source_bucket) == {"some/target/object"}
    else:
        assert _workspace_keys(mock_s3_client, source_bucket) == {source_key, "some/target/object"}


@pytest.fixture
def cross_region_buckets(mock_s3_client, mock_s3_bucket, mocked_s3_client_builder, monkeypatch):
    """
    A results bucket served by a different region than the workspace bucket
    returns (source_bucket, source_client, target_client).
    """
    source_bucket = "openeo-fake-results-bucketname"
    source_s3 = mocked_s3_client_builder(region_name="eu-west-1")
    source_s3.create_bucket(Bucket=source_bucket, CreateBucketConfiguration={"LocationConstraint": "eu-west-1"})
    target_s3 = mocked_s3_client_builder()  # TEST_AWS_REGION_NAME, like mock_s3_bucket
    clients = {source_bucket: source_s3, mock_s3_bucket.name: target_s3}
    monkeypatch.setattr(S3ClientBuilder, "from_bucket", lambda bucket: clients[bucket])
    return source_bucket, source_s3, target_s3


@pytest.mark.parametrize("remove_original", [False, True])
def test_import_object_cross_region_streams(mock_s3_client, mock_s3_bucket, cross_region_buckets, remove_original):
    source_bucket, source_s3, target_s3 = cross_region_buckets
    source_key = "batch_jobs/j-123/openEO.tif"
    source_s3.put_object(
        Bucket=source_bucket,
        Key=source_key,
        Body=b"openEO.tif\n",
        Metadata={"md5": "abc"},
        ContentType="image/tiff",
        ContentEncoding="gzip",
    )

    workspace = ObjectStorageWorkspace(bucket=mock_s3_bucket.name, region="waw3-1")
    with mock.patch.object(target_s3, "copy_object") as copy_object:
        workspace_uri = workspace.import_object(
            common_path="batch_jobs/j-123",
            s3_uri=f"s3://{source_bucket}/{source_key}",
            merge="some/target",
            remove_original=remove_original,
        )

    copy_object.assert_not_called()
    assert workspace_uri == f"s3://{mock_s3_bucket.name}/some/target/openEO.tif"
    target_object = mock_s3_bucket.Object(key="some/target/openEO.tif")
    assert target_object.get()["Body"].read() == b"openEO.tif\n"
    assert target_object.metadata == {"md5": "abc"}
    assert target_object.content_type == "image/tiff"
    assert target_object.content_encoding == "gzip"
    assert _workspace_keys(source_s3, source_bucket) == (set() if remove_original else {source_key})


@pytest.mark.parametrize("remove_original", [False, True])
def test_merge_cross_region_streams(tmp_path, mock_s3_client, mock_s3_bucket, cross_region_buckets, remove_original):
    source_bucket, source_s3, target_s3 = cross_region_buckets
    source_key = "src/object_asset.tif"
    source_s3.put_object(Bucket=source_bucket, Key=source_key, Body=b"object_asset.tif\n")

    new_collection = _collection(
        root_path=tmp_path / "new_collection",
        collection_id="new_collection",
        asset_hrefs=[f"s3://{source_bucket}/{source_key}"],
        s3_client=source_s3,
    )

    merge = PurePath("some/target/collection.json")
    workspace = ObjectStorageWorkspace(bucket=mock_s3_bucket.name, region="waw3-1")
    with mock.patch.object(target_s3, "copy_object") as copy_object:
        workspace.merge(new_collection, merge, remove_original=remove_original)

    copy_object.assert_not_called()
    target_object = mock_s3_bucket.Object(key=f"{merge}_items/object_asset.tif")
    assert target_object.get()["Body"].read() == b"object_asset.tif\n"
    assert _workspace_keys(source_s3, source_bucket) == (set() if remove_original else {source_key})


def test_import_object_same_region_copy_failure_falls_back_to_streaming(mock_s3_client, mock_s3_bucket, caplog):
    source_bucket = target_bucket = mock_s3_bucket.name
    source_key = "some/source/object"
    mock_s3_client.put_object(Bucket=source_bucket, Key=source_key, Body=b"data", Metadata={"md5": "abc"})

    workspace = ObjectStorageWorkspace(bucket=target_bucket, region="waw3-1")
    access_denied = botocore.exceptions.ClientError({"Error": {"Code": "AccessDenied"}}, "CopyObject")
    with mock.patch(
        "botocore.client.BaseClient._make_api_call",
        new=_failing_api_call(operation_name="CopyObject", error=access_denied),
    ):
        workspace_uri = workspace.import_object(
            common_path="some/source/", s3_uri=f"s3://{source_bucket}/{source_key}", merge="some/target"
        )

    assert workspace_uri == f"s3://{target_bucket}/some/target/object"
    target_object = mock_s3_bucket.Object(key="some/target/object")
    assert target_object.get()["Body"].read() == b"data"
    assert target_object.metadata == {"md5": "abc"}

    (fallback_log,) = [r for r in caplog.records if "falling back to streaming" in r.message]
    assert fallback_log.levelname == "WARNING"
    assert fallback_log.audience == "developer"


def test_import_object_no_s3_client_available(mock_s3_client, mock_s3_bucket, monkeypatch, caplog):
    def from_bucket(bucket):
        raise S3ProxyClientUnavailable(f"Failed to build proxy S3 client for bucket {bucket!r}")

    monkeypatch.setattr(S3ClientBuilder, "from_bucket", from_bucket)

    workspace = ObjectStorageWorkspace(bucket=mock_s3_bucket.name, region="waw3-1")
    with pytest.raises(InternalException, match="Exporting results to the workspace failed unexpectedly"):
        workspace.import_object(
            common_path="some/source/", s3_uri="s3://openeo-fake-results-bucketname/some/source/object", merge="target"
        )

    (critical_log,) = [r for r in caplog.records if r.levelname == "CRITICAL"]
    assert "openeo-fake-results-bucketname" in critical_log.message
    assert critical_log.audience == "developer"


def _failing_api_call(operation_name: str, error: Exception):
    from botocore.client import BaseClient

    og_make_api_call = BaseClient._make_api_call

    def make_api_call(self, op_name, api_params):
        if op_name == operation_name:
            raise error
        return og_make_api_call(self, op_name, api_params)

    return make_api_call

@pytest.mark.parametrize("remove_original", [False, True])
@pytest.mark.parametrize(
    "merge",
    [
        PurePath("some/target/collection.json"),
        PurePath("collection.json"),
    ],
)
@pytest.mark.parametrize("merge_derived_from_links", [True, False])
def test_merge_new(
    mock_s3_client, mock_s3_bucket, tmp_path, merge: PurePath, remove_original: bool, merge_derived_from_links: bool
):
    test_region = "eu-nl"

    source_directory = tmp_path / "src"
    source_directory.mkdir()
    disk_asset_path = source_directory / "disk_asset.tif"

    with open(disk_asset_path, "w") as f:
        f.write("disk_asset.tif\n")
    disk_asset_mtime_ns = disk_asset_path.stat().st_mtime_ns

    source_bucket = target_bucket = mock_s3_bucket.name
    source_key = "src/object_asset.tif"

    mock_s3_client.put_object(
        Bucket=source_bucket,
        Key=source_key,
        Body="object_asset.tif\n",
        Metadata={"md5": "187812e0004062471a40ed0063f6f9d8", "mtime": "1756477240123456789"},
    )

    new_collection = _collection(
        root_path=source_directory / "new_collection",
        collection_id="new_collection",
        asset_hrefs=[str(disk_asset_path), f"s3://{source_bucket}/{source_key}"],
        s3_client=mock_s3_client,
    )

    workspace = ObjectStorageWorkspace(bucket=target_bucket, region=test_region)
    merge_options = MergeOptions(merge_derived_from_links=merge_derived_from_links)
    imported_collection = workspace.merge(new_collection, merge, remove_original, merge_options)

    assert isinstance(imported_collection, Collection)

    asset_workspace_uris = {
        asset_key: asset.extra_fields["alternate"]["s3"]
        for item in imported_collection.get_items()
        for asset_key, asset in item.get_assets().items()
    }

    assert asset_workspace_uris == {
        "disk_asset.tif": f"s3://{target_bucket}/{merge}_items/disk_asset.tif",
        "object_asset.tif": f"s3://{target_bucket}/{merge}_items/object_asset.tif",
    }

    assert _workspace_keys(mock_s3_client, target_bucket, prefix=f"{merge}") == {
        f"{merge}",
        f"{merge}_items/disk_asset.tif.json",
        f"{merge}_items/disk_asset.tif",
        f"{merge}_items/object_asset.tif.json",
        f"{merge}_items/object_asset.tif",
    }

    disk_asset_object_metadata = mock_s3_bucket.Object(key=f"{merge}_items/disk_asset.tif").metadata
    assert disk_asset_object_metadata["md5"] == "2132afe6fed0b020888c10872309a98e"
    assert int(disk_asset_object_metadata["mtime"]) == pytest.approx(
        disk_asset_mtime_ns, abs=1_000_000_000  # 1s leeway
    )

    object_asset_object_metadata = mock_s3_bucket.Object(key=f"{merge}_items/object_asset.tif").metadata
    assert object_asset_object_metadata["md5"] == "187812e0004062471a40ed0063f6f9d8"
    assert object_asset_object_metadata["mtime"] == "1756477240123456789"

    assert disk_asset_path.exists() != remove_original
    assert bool(_workspace_keys(mock_s3_client, workspace.bucket, prefix=source_key)) != remove_original

    exported_collection = Collection.from_file(f"s3://{workspace.bucket}/{merge}", stac_io=CustomStacIO(test_region))
    assert exported_collection.validate_all() == 2

    disk_item, object_item = [item for item in exported_collection.get_items()]

    assert disk_item.id == "disk_asset.tif"
    assert disk_item.collection_id == exported_collection.id
    assert disk_item.get_self_href() == f"s3://{workspace.bucket}/{merge}_items/{disk_item.id}.json"
    exported_disk_asset = disk_item.get_assets().pop("disk_asset.tif")
    assert exported_disk_asset.get_absolute_href() == f"s3://{workspace.bucket}/{merge}_items/{disk_item.id}"

    assert object_item.id == "object_asset.tif"
    assert object_item.collection_id == exported_collection.id
    assert object_item.get_self_href() == f"s3://{workspace.bucket}/{merge}_items/{object_item.id}.json"
    exported_object_asset = object_item.get_assets().pop("object_asset.tif")
    assert exported_object_asset.get_absolute_href() == f"s3://{workspace.bucket}/{merge}_items/{object_item.id}"

    assert _downloadable_assets(exported_collection, mock_s3_client) == 2

    assert [link.to_dict() for link in exported_collection.get_links(rel=RelType.DERIVED_FROM)] == (
        [
            {
                "rel": "derived_from",
                "href": "https://src.test/new_collection/disk_asset.tif",
            },
            {
                "rel": "derived_from",
                "href": "https://src.test/new_collection/object_asset.tif",
            },
        ]
        if merge_derived_from_links
        else []
    )


@pytest.mark.parametrize("remove_original", [False, True])
@pytest.mark.parametrize(
    "merge",
    [
        PurePath("some/target/collection.json"),
        PurePath("collection.json"),
    ],
)
@pytest.mark.parametrize("merge_derived_from_links", [True, False])
def test_merge_into_existing(
    tmp_path, mock_s3_client, mock_s3_bucket, merge, remove_original, merge_derived_from_links
):
    test_region = "waw3-1"

    source_directory = tmp_path / "src"
    source_directory.mkdir()
    disk_asset_path = source_directory / "disk_asset.tif"

    with open(disk_asset_path, "w") as f:
        f.write("disk_asset.tif\n")

    source_bucket = target_bucket = mock_s3_bucket.name
    source_key = "src/object_asset.tif"

    mock_s3_client.put_object(Bucket=source_bucket, Key=source_key, Body="object_asset.tif\n")

    existing_collection = _collection(
        root_path=tmp_path / "src" / "existing_collection",
        collection_id="existing_collection",
        asset_hrefs=[str(disk_asset_path)],
        spatial_extent=SpatialExtent([[0, 50, 2, 52]]),
        temporal_extent=TemporalExtent([[
            dt.datetime.fromisoformat("2024-11-01T00:00:00+00:00"),
            dt.datetime.fromisoformat("2024-11-03T00:00:00+00:00")
        ]]),
    )

    new_collection = _collection(
        root_path=tmp_path / "src" / "new_collection",
        collection_id="new_collection",
        asset_hrefs=[f"s3://{source_bucket}/{source_key}"],
        spatial_extent=SpatialExtent([[1, 51, 3, 53]]),
        temporal_extent=TemporalExtent([[
            dt.datetime.fromisoformat("2024-11-02T00:00:00+00:00"),
            dt.datetime.fromisoformat("2024-11-04T00:00:00+00:00")
        ]]),
        s3_client=mock_s3_client,
    )

    workspace = ObjectStorageWorkspace(target_bucket, region=test_region)
    merge_options = MergeOptions(merge_derived_from_links=merge_derived_from_links)

    workspace.merge(
        existing_collection,
        target=merge,
        remove_original=remove_original,
        merge_options=merge_options,
    )
    imported_collection = workspace.merge(
        new_collection,
        target=merge,
        remove_original=remove_original,
        merge_options=merge_options,
    )

    assert isinstance(imported_collection, Collection)

    asset_workspace_uris = {
        asset_key: asset.extra_fields["alternate"]["s3"]
        for item in imported_collection.get_items()
        for asset_key, asset in item.get_assets().items()
    }

    assert asset_workspace_uris == {
        "object_asset.tif": f"s3://{target_bucket}/{merge}_items/object_asset.tif",
    }

    assert _workspace_keys(mock_s3_client, target_bucket, prefix=f"{merge}") == {
        f"{merge}",
        f"{merge}_items/disk_asset.tif",
        f"{merge}_items/disk_asset.tif.json",
        f"{merge}_items/object_asset.tif",
        f"{merge}_items/object_asset.tif.json",
    }

    assert disk_asset_path.exists() != remove_original
    assert bool(_workspace_keys(mock_s3_client, target_bucket, prefix=source_key)) != remove_original

    exported_collection = Collection.from_file(f"s3://{workspace.bucket}/{merge}", stac_io=CustomStacIO(test_region))

    assert exported_collection.extent.spatial.bboxes == [[0, 50, 3, 53]]
    assert exported_collection.extent.temporal.intervals == [[
        dt.datetime.fromisoformat("2024-11-01T00:00:00+00:00"),
        dt.datetime.fromisoformat("2024-11-04T00:00:00+00:00")
    ]]

    assert exported_collection.validate_all() == 2

    items = [item for item in exported_collection.get_items()]
    assert len(items) == 2
    assert all(item.collection_id == exported_collection.id for item in items)

    assert _downloadable_assets(exported_collection, mock_s3_client) == 2

    assert [link.to_dict() for link in exported_collection.get_links(rel=RelType.DERIVED_FROM)] == (
        [
            {
                "rel": "derived_from",
                "href": "https://src.test/existing_collection/disk_asset.tif",
            },
            {
                "rel": "derived_from",
                "href": "https://src.test/new_collection/object_asset.tif",
            },
        ]
        if merge_options.merge_derived_from_links
        else []
    )


def test_merge_into_existing_does_not_rewrite_existing_items(tmp_path, mock_s3_client, mock_s3_bucket):
    test_region = "waw3-1"
    merge = PurePath("some/target/collection.json")
    bucket = mock_s3_bucket.name

    source_directory = tmp_path / "src"
    source_directory.mkdir()
    existing_asset_paths = []
    for name in ["existing_1.tif", "existing_2.tif"]:
        path = source_directory / name
        path.write_text(f"{name}\n")
        existing_asset_paths.append(str(path))
    new_asset_path = source_directory / "new.tif"
    new_asset_path.write_text("new.tif\n")

    existing_collection = _collection(
        root_path=source_directory / "existing_collection",
        collection_id="existing_collection",
        asset_hrefs=existing_asset_paths,
    )
    new_collection = _collection(
        root_path=source_directory / "new_collection",
        collection_id="new_collection",
        asset_hrefs=[str(new_asset_path)],
    )

    workspace = ObjectStorageWorkspace(bucket, region=test_region)
    # Version IDs detect even byte-identical rewrites within the same second.
    mock_s3_client.put_bucket_versioning(Bucket=bucket, VersioningConfiguration={"Status": "Enabled"})
    workspace.merge(existing_collection, target=merge)

    def existing_item_objects() -> dict:
        objects = mock_s3_client.list_object_versions(Bucket=bucket, Prefix=f"{merge}_items/existing_")["Versions"]
        return {
            obj["Key"]: (obj["VersionId"], obj["ETag"], obj["LastModified"])
            for obj in objects
            if obj["IsLatest"] and obj["Key"].endswith(".json")
        }

    before = existing_item_objects()
    assert set(before) == {f"{merge}_items/existing_1.tif.json", f"{merge}_items/existing_2.tif.json"}

    workspace.merge(new_collection, target=merge)

    assert existing_item_objects() == before

    exported_collection = Collection.from_file(f"s3://{bucket}/{merge}", stac_io=CustomStacIO(test_region))
    assert sorted(item.id for item in exported_collection.get_items()) == [
        "existing_1.tif",
        "existing_2.tif",
        "new.tif",
    ]
    assert exported_collection.validate_all() == 3

    new_item = exported_collection.get_item("new.tif")
    assert new_item.get_self_href() == f"s3://{bucket}/{merge}_items/new.tif.json"
    assert new_item.collection_id == exported_collection.id


@pytest.mark.parametrize(
    "merge",
    [
        PurePath("some/target/my_catalog.json"),
        PurePath("my_catalog.json"),
    ],
)
def test_merge_catalog_new(mock_s3_client, mock_s3_bucket, tmp_path, merge: PurePath):
    test_region = "eu-nl"

    source_directory = tmp_path / "src"
    source_directory.mkdir()
    disk_asset_path = source_directory / "disk_asset.tif"
    with open(disk_asset_path, "w") as f:
        f.write("disk_asset.tif\n")

    new_catalog = Catalog(id="new_catalog", description="new_catalog")
    item = Item(id="disk_asset.tif", geometry=None, bbox=None, datetime=now_utc(), properties={})
    item.add_asset(key="disk_asset.tif", asset=Asset(href=str(disk_asset_path)))
    new_catalog.add_item(item)
    new_catalog.normalize_and_save(
        root_href=str(source_directory / "new_catalog"), catalog_type=CatalogType.SELF_CONTAINED
    )

    workspace = ObjectStorageWorkspace(bucket=mock_s3_bucket.name, region=test_region)
    assert not _workspace_keys(mock_s3_client, workspace.bucket)

    imported_catalog = workspace.merge(new_catalog, merge)

    assert isinstance(imported_catalog, Catalog)
    assert not isinstance(imported_catalog, Collection)

    asset_workspace_uris = {
        asset_key: asset.extra_fields["alternate"]["s3"]
        for item in imported_catalog.get_items()
        for asset_key, asset in item.get_assets().items()
    }
    assert asset_workspace_uris == {"disk_asset.tif": f"s3://{workspace.bucket}/{merge}_items/disk_asset.tif"}

    assert _workspace_keys(mock_s3_client, workspace.bucket) == {
        f"{merge}",
        f"{merge}_items/disk_asset.tif.json",
        f"{merge}_items/disk_asset.tif",
    }

    exported_catalog = Catalog.from_file(f"s3://{workspace.bucket}/{merge}", stac_io=CustomStacIO(test_region))
    assert not Collection.matches_object_type(exported_catalog.to_dict())
    assert exported_catalog.validate_all() == 1

    (exported_item,) = exported_catalog.get_items()
    assert exported_item.get_self_href() == f"s3://{workspace.bucket}/{merge}_items/disk_asset.tif.json"
    exported_asset = exported_item.get_assets().pop("disk_asset.tif")
    assert exported_asset.get_absolute_href() == f"s3://{workspace.bucket}/{merge}_items/disk_asset.tif"

    assert _downloadable_assets(exported_catalog, mock_s3_client) == 1


def test_custom_stac_io_logs_client_error_context(mock_s3_bucket, caplog):
    custom_stac_io = CustomStacIO()

    with pytest.raises(botocore.exceptions.ClientError):
        custom_stac_io.read_text(f"s3://{mock_s3_bucket.name}/some/object")

    with pytest.raises(botocore.exceptions.ClientError):
        custom_stac_io.write_text(f"s3://unknown_bucket/some/object", txt='{"stac_version": "1.1.0"}')

    assert "could not get object at key some/object: [NoSuchKey] The specified key does not exist." in caplog.messages
    assert (
        "could not put object at key some/object: [NoSuchBucket] The specified bucket does not exist" in caplog.messages
    )


def test_merge_new_AccessDenied(mock_s3_client, mock_s3_bucket, tmp_path, caplog):
    """Treat AccessDenied and KeyNotFound in the same way: the Collection document does not exist yet."""

    from botocore.client import BaseClient

    og_make_api_call = BaseClient._make_api_call

    def raise_access_denied(self, operation_name, api_params):
        if operation_name == "GetObject":
            raise botocore.exceptions.ClientError({"Error": {"Code": "AccessDenied", "Message": None}}, operation_name)

        return og_make_api_call(self, operation_name, api_params)

    with mock.patch("botocore.client.BaseClient._make_api_call", new=raise_access_denied):
        new_collection = _collection(root_path=tmp_path, collection_id="new_collection")

        workspace = ObjectStorageWorkspace(mock_s3_bucket.name, region="waw3-1")
        target = PurePath("some/target/collection.json")
        workspace.merge(new_collection, target)

    assert _workspace_keys(mock_s3_client, workspace.bucket) == {str(target)}

    AccessDenied_log = [
        log for log in caplog.records if log.name == "openeogeotrellis.workspace.object_storage_workspace"
    ][0]

    assert AccessDenied_log.levelname == "INFO"
    assert (
        AccessDenied_log.message == "got AccessDenied for key some/target/collection.json; assuming it does not exist"
    )
    assert AccessDenied_log.exc_info


def _collection(
    root_path: Path,
    collection_id: str,
    asset_hrefs: List[str] = None,
    spatial_extent: SpatialExtent = SpatialExtent([[-180, -90, 180, 90]]),
    temporal_extent: TemporalExtent = TemporalExtent([[None, None]]),
    s3_client=None,
) -> Collection:
    if asset_hrefs is None:
        asset_hrefs = []

    collection = Collection(
        id=collection_id,
        description=collection_id,
        extent=Extent(spatial_extent, temporal_extent),
    )

    for asset_href in asset_hrefs:
        asset_href_parts = urlparse(asset_href)
        asset_filename = asset_href_parts.path.split("/")[-1]

        item = Item(id=asset_filename, geometry=None, bbox=None, datetime=now_utc(), properties={})
        asset = Asset(href=asset_href)

        item.add_asset(key=asset_filename, asset=asset)
        collection.add_item(item)

        collection.add_link(Link(rel=RelType.DERIVED_FROM, target=f"https://src.test/{collection_id}/{asset_filename}"))

    collection.normalize_and_save(root_href=str(root_path), catalog_type=CatalogType.SELF_CONTAINED)

    assert collection.validate_all() == len(asset_hrefs)
    assert _downloadable_assets(collection, s3_client) == len(asset_hrefs)

    return collection


def _workspace_keys(s3_client, bucket, prefix=None) -> Set[str]:
    kwargs = dict(Bucket=bucket)
    if prefix:
        kwargs["Prefix"] = prefix

    return {obj["Key"] for obj in s3_client.list_objects_v2(**kwargs).get("Contents", [])}


def _downloadable_assets(collection: Collection, s3_client=None) -> int:
    assets = [asset for item in collection.get_items(recursive=True) for asset in item.get_assets().values()]

    for asset in assets:
        url_parts = urlparse(asset.get_absolute_href())

        if url_parts.scheme in ["", "file"]:
            assert Path(url_parts.path).exists()
        elif url_parts.scheme == "s3":
            assert s3_client
            bucket = url_parts.netloc
            key = url_parts.path.lstrip("/")
            assert _workspace_keys(s3_client, bucket, prefix=key)

    return len(assets)
