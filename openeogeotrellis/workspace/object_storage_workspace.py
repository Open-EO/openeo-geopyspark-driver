from __future__ import annotations

import logging
import os
from pathlib import Path, PurePath
from typing import TYPE_CHECKING, Union
from urllib.parse import urlparse

import botocore.exceptions
from boto3.s3.transfer import TransferConfig

from openeo_driver.errors import InternalException
from openeo_driver.utils import remove_slash_prefix
from openeo_driver.workspace import MergeOptions, Workspace, _merge_collection_metadata
import pystac
from pystac import STACObject, Collection, CatalogType, Item, Asset, Catalog, RelType
from pystac.layout import HrefLayoutStrategy, CustomLayoutStrategy

from .custom_stac_io import CustomStacIO
from openeogeotrellis.integrations.s3proxy.exceptions import S3ProxyClientUnavailable
from openeogeotrellis.job_results.util import md5_checksum
from openeogeotrellis.util.audience_logging import DeveloperLogger
from openeogeotrellis.utils import S3ClientBuilder

if TYPE_CHECKING:
    from mypy_boto3_s3.type_defs import CopySourceTypeDef

_log = logging.getLogger(__name__)
_dev_log = DeveloperLogger(_log)

# standard object headers that server-side copy_object preserves; forward them when streaming instead
_FORWARDED_OBJECT_HEADERS = ("ContentType", "ContentEncoding", "ContentDisposition", "ContentLanguage", "CacheControl")


class ObjectStorageWorkspace(Workspace):
    # TODO: support exporting auxiliary files ("_expose_auxiliary")

    MULTIPART_THRESHOLD_IN_MB = 50

    def __init__(self, bucket: str, region: str):
        self.bucket = bucket
        self.region = region
        self._stac_io = CustomStacIO(region=region)

    def import_file(self, common_path: Union[str, Path], file: Path, merge: str, remove_original: bool = False) -> str:
        merge = os.path.normpath(merge)
        subdirectory = remove_slash_prefix(merge)
        if file.is_absolute():
            file_relative = file.relative_to(common_path)
        else:
            file_relative = file
        file_absolute = Path(common_path) / file_relative

        MB = 1024 ** 2
        config = TransferConfig(multipart_threshold=self.MULTIPART_THRESHOLD_IN_MB * MB)

        key = f"{subdirectory}/{file_relative}"
        self._s3_client(self.bucket).upload_file(
            str(file_absolute),
            self.bucket,
            key,
            Config=config,
            ExtraArgs={"Metadata": self._object_metadata(file_absolute)},
        )

        if remove_original:
            file_absolute.unlink()

        workspace_uri = f"s3://{self.bucket}/{key}"

        _log.debug(f"{'moved' if remove_original else 'uploaded'} {file_absolute} to {workspace_uri}")
        return workspace_uri

    def import_object(
        self, common_path: Union[str, Path], s3_uri: str, merge: str, remove_original: bool = False
    ) -> str:
        uri_parts = urlparse(s3_uri)

        if not uri_parts.scheme or uri_parts.scheme.lower() != "s3":
            raise ValueError(s3_uri)

        source_bucket = uri_parts.netloc
        source_key = remove_slash_prefix(uri_parts.path[1:])
        file_relative = Path(source_key).relative_to(remove_slash_prefix(common_path))

        target_key = f"{merge}/{file_relative}"

        self._copy_s3_object(source_bucket, source_key, target_key, remove_original)

        workspace_uri = f"s3://{self.bucket}/{target_key}"

        _log.debug(f"{'moved' if remove_original else 'copied'} s3://{source_bucket}/{source_key} to {workspace_uri}")
        return workspace_uri

    def merge(
        self,
        stac_resource: STACObject,
        target: PurePath,
        remove_original: bool = False,
        merge_options: MergeOptions = MergeOptions(),
    ) -> STACObject:
        if not target.suffix:
            # limitation of recent pystac
            raise ValueError("merge argument requires a file extension")

        stac_resource = stac_resource.full_copy()

        # TODO: reduce code duplication with openeo_driver.workspace.DiskWorkspace
        def href_layout_strategy() -> HrefLayoutStrategy:
            def collection_func(_: Catalog, parent_dir: str, is_root: bool) -> str:
                if not is_root:
                    raise NotImplementedError("nested collections")
                # make the collection file end up at $target, not at $target/collection.json
                return f"{parent_dir.rstrip('/')}/{target.name}"

            def item_func(item: Item, parent_dir: str) -> str:
                unique_item_filename = item.id.replace("/", "_")
                return f"{parent_dir.rstrip('/')}/{target.name}_items/{unique_item_filename}.json"

            return CustomLayoutStrategy(
                collection_func=collection_func, catalog_func=collection_func, item_func=item_func
            )

        def replace_asset_href(asset: Asset) -> Asset:
            if urlparse(asset.href).scheme not in ["", "file", "s3"]:  # TODO: convenient place; move elsewhere?
                raise ValueError(asset.href)

            # TODO: crummy way to export assets after STAC Collection has been written to disk with new asset hrefs;
            #  it ends up in the asset metadata on disk
            original_absolute_href = asset.href
            asset.extra_fields["_original_absolute_href"] = original_absolute_href
            if original_absolute_href.startswith("s3"):
                asset.href = Path(original_absolute_href).name
            else:
                common_path = os.path.commonpath([original_absolute_href, collection_base_dir])
                asset.href = original_absolute_href.replace(common_path + "/","")
            return asset

        if isinstance(stac_resource, Catalog):  # includes Collection
            new_collection = stac_resource
            new_collection.make_all_asset_hrefs_absolute()

            if not merge_options.merge_derived_from_links:
                new_collection.clear_links(rel=RelType.DERIVED_FROM)

            existing_collection = None
            try:
                existing_collection = pystac.read_file(f"s3://{self.bucket}/{target}", stac_io=self._stac_io)
            except botocore.exceptions.ClientError as e:
                error_code = e.response["Error"]["Code"]
                if error_code == "AccessDenied":
                    # lack of a ListBucket permission returns AccessDenied instead of NotFound for unknown keys
                    _log.info(f"got {error_code} for key {target}; assuming it does not exist", exc_info=True)
                elif error_code != "NoSuchKey":
                    raise

            assert new_collection.self_href.startswith("/"), f"expected path on disk but got {new_collection.self_href}"
            collection_base_dir = Path(new_collection.self_href).parent

            if not existing_collection:
                new_collection.normalize_hrefs(
                    root_href=f"s3://{self.bucket}/{self._parent_prefix(target)}", strategy=href_layout_strategy()
                )
                new_collection = new_collection.map_assets(lambda _, asset: replace_asset_href(asset))
                new_collection.save(CatalogType.SELF_CONTAINED, stac_io=self._stac_io)

                for new_item in new_collection.get_items():
                    for new_asset in new_item.assets.values():
                        workspace_uri = self._copy(
                            new_asset.extra_fields["_original_absolute_href"],
                            new_item.get_self_href(),
                            remove_original,
                            collection_base_dir,
                        )
                        new_asset.extra_fields["alternate"] = {"s3": workspace_uri}
            else:
                assert isinstance(
                    new_collection, Collection
                ), f"Can only merge a Collection into an existing Collection. Was type: {new_collection}"
                merged_collection = _merge_collection_metadata(existing_collection, new_collection)
                new_collection = new_collection.map_assets(lambda _, asset: replace_asset_href(asset))

                for new_item in new_collection.get_items():
                    new_item.clear_links()  # sever ties with previous collection
                    merged_collection.add_item(new_item, strategy=href_layout_strategy())

                # skip_unresolved: only (re)write the collection and the newly added items; resolving the
                # existing items would GET and PUT every one of them, which is slow for large collections
                merged_collection.normalize_hrefs(
                    root_href=f"s3://{self.bucket}/{self._parent_prefix(target)}",
                    strategy=href_layout_strategy(),
                    skip_unresolved=True,
                )
                merged_collection.save(CatalogType.SELF_CONTAINED)

                for new_item in new_collection.get_items():
                    for new_asset in new_item.assets.values():
                        workspace_uri = self._copy(
                            new_asset.extra_fields["_original_absolute_href"],
                            new_item.get_self_href(),
                            remove_original,
                            collection_base_dir,
                        )
                        new_asset.extra_fields["alternate"] = {"s3": workspace_uri}

            return new_collection
        else:
            raise NotImplementedError(stac_resource)

    def _copy(self, asset_uri: str, item_s3_uri: str, remove_original: bool, collection_base_dir: Path) -> str:
        source_uri_parts = urlparse(asset_uri)
        source_path = Path(source_uri_parts.path)

        item_uri_parts = urlparse(item_s3_uri)
        target_prefix = "/".join(item_uri_parts.path[1:].split("/")[:-1])
        if asset_uri.startswith("s3"):
            target_name = Path(asset_uri).name
        else:
            common_path = os.path.commonpath([collection_base_dir, asset_uri])
            target_name = asset_uri.replace(common_path + "/", "")
        target_key = f"{target_prefix}/{target_name}"

        workspace_uri = f"s3://{self.bucket}/{target_key}"

        if source_uri_parts.scheme in ["", "file"]:
            self._s3_client(self.bucket).upload_file(
                str(source_path), self.bucket, target_key, ExtraArgs={"Metadata": self._object_metadata(source_path)}
            )

            if remove_original:
                source_path.unlink()

            _log.debug(f"{'moved' if remove_original else 'uploaded'} {source_path.absolute()} to {workspace_uri}")
        elif source_uri_parts.scheme == "s3":
            source_bucket = source_uri_parts.netloc
            source_key = str(source_path).lstrip("/")

            self._copy_s3_object(source_bucket, source_key, target_key, remove_original)

            _log.debug(
                f"{'moved' if remove_original else 'copied'} s3://{source_bucket}/{source_key}" f" to {workspace_uri}"
            )
        else:
            raise ValueError(asset_uri)

        return workspace_uri

    def _copy_s3_object(self, source_bucket: str, source_key: str, target_key: str, remove_original: bool) -> None:
        """
        Copy an object into the workspace bucket: server-side if both buckets are served by the same endpoint
        and region, otherwise (or if that fails, e.g. a workspace role without access to the source bucket)
        by streaming it through this process.
        """
        source_s3 = self._s3_client(source_bucket)
        target_s3 = self._s3_client(self.bucket)

        copied = False
        if self._same_s3_endpoint(source_s3, target_s3):
            try:
                src: CopySourceTypeDef = {"Bucket": source_bucket, "Key": source_key}
                target_s3.copy_object(CopySource=src, Bucket=self.bucket, Key=target_key)
                copied = True
            except botocore.exceptions.ClientError as e:
                _dev_log.warning(
                    f"server-side copy of s3://{source_bucket}/{source_key} to s3://{self.bucket}/{target_key}"
                    f" failed ({e.response['Error'].get('Code')}); falling back to streaming",
                    exc_info=True,
                )

        if not copied:
            source_object = source_s3.get_object(Bucket=source_bucket, Key=source_key)
            extra_args = {"Metadata": source_object.get("Metadata", {})}
            extra_args.update({k: source_object[k] for k in _FORWARDED_OBJECT_HEADERS if source_object.get(k)})
            target_s3.upload_fileobj(
                source_object["Body"],
                self.bucket,
                target_key,
                Config=TransferConfig(multipart_threshold=self.MULTIPART_THRESHOLD_IN_MB * 1024**2),
                ExtraArgs=extra_args,
            )

        if remove_original:
            source_s3.delete_object(Bucket=source_bucket, Key=source_key)

    def _s3_client(self, bucket: str):
        try:
            return S3ClientBuilder.from_bucket(bucket)
        except S3ProxyClientUnavailable:
            # bucket configs for workspaces and job results are expected to be in place: alert on this
            _dev_log.critical(
                f"Unexpected: no S3 client available for bucket {bucket!r}"
                f" (workspace bucket {self.bucket!r} in region {self.region!r})",
                exc_info=True,
            )
            raise InternalException(
                "Exporting results to the workspace failed unexpectedly. This is an issue on our side;"
                " please contact support and mention your job id."
            ) from None

    @staticmethod
    def _same_s3_endpoint(a, b) -> bool:
        return a.meta.region_name == b.meta.region_name and a.meta.endpoint_url == b.meta.endpoint_url

    @staticmethod
    def _object_metadata(source_file: Path) -> dict:
        return {
            "md5": md5_checksum(source_file),
            "mtime": str(source_file.stat().st_mtime_ns),
        }

    @staticmethod
    def _parent_prefix(target: PurePath) -> str:
        return "" if len(target.parts) == 1 else str(target.parent)
