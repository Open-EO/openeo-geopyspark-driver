"""
Item/asset dict handling for ``GeopysparkDataCube.write_assets``.

The GeoTrellis writers (openeo-geotrellis-extensions) return STAC items
(``Item.toJson``); this module converts them to dicts and holds the
parsed ``format_options``.
"""

import json
import os
import pathlib
import uuid
from dataclasses import dataclass, field
from typing import Dict, Iterable, List, Optional, Union

from openeo_driver.errors import OpenEOApiException
from openeo_driver.utils import smart_bool

from .util import GDALINFO_SUFFIX

_SUPPORTED_FORMATS = ("GTIFF", "PNG", "NETCDF", "JSON", "ZARR", "DEBUG_GENERAL")
_VALID_ZARR_BLOCK_DIMS = ("t", "y", "x")


def _parse_zarr_block_sizes(
    raw, option_name: str, *, allow_false: bool = False
) -> Optional[Union[Dict[str, int], bool]]:
    if raw is None:
        return None
    if allow_false and raw is False:
        return False
    if not isinstance(raw, dict):
        extra = " (or false to disable sharding)" if allow_false else ""
        raise OpenEOApiException(
            message=f"{option_name} must be a mapping of dimension names ('t', 'x', 'y') to positive integers{extra}. Got: {raw!r}",
            status_code=400,
        )
    parsed: Dict[str, int] = {}
    for raw_key, val in raw.items():
        if not isinstance(raw_key, str):
            raise OpenEOApiException(
                message=f"{option_name} dimension names must be strings ('t', 'x', or 'y'). Got: {raw_key!r}",
                status_code=400,
            )
        key = "t" if raw_key == "time" else raw_key
        if key not in _VALID_ZARR_BLOCK_DIMS:
            raise OpenEOApiException(
                message=f"Unsupported dimension {raw_key!r} in {option_name} (expected 't', 'x', or 'y').",
                status_code=400,
            )
        if key in parsed:
            raise OpenEOApiException(
                message=f"Duplicate dimension {key!r} in {option_name}.",
                status_code=400,
            )
        if isinstance(val, bool) or not isinstance(val, int) or val <= 0:
            raise OpenEOApiException(
                message=f"{option_name} value for dimension {raw_key!r} must be a positive integer. Got: {val!r}",
                status_code=400,
            )
        parsed[key] = val
    return parsed


@dataclass(frozen=True)
class SaveResultFormatOptions:
    """Parsed and validated ``format``/``format_options`` for ``write_assets``."""

    format: str
    tiled: bool = False
    stitch: bool = False
    tile_grid: Optional[str] = None
    sample_by_feature: bool = False
    feature_id_property: Optional[str] = None
    batch_mode: bool = False
    overviews: str = "AUTO"
    overview_resample: str = "near"
    colormap: Optional[dict] = None
    description: str = ""
    filename_prefix: Optional[str] = None
    separate_asset_per_band: bool = False
    bands_metadata: dict = field(default_factory=dict)
    file_metadata: dict = field(default_factory=dict)
    attach_gdalinfo_assets: bool = False
    retain_nodata_tiles: bool = False
    filepath_per_band: Optional[List[str]] = None
    strict_cropping: bool = True
    compression: str = "deflate"
    predictor: int = 1
    zlevel: int = 6
    tile_size: Optional[int] = None
    bigtiff: bool = True
    add_bands_statistics: bool = False
    to_zip: bool = True
    prefix_filename_with_node_id: bool = False
    shard_size: Optional[Union[Dict[str, int], bool]] = None
    chunk_size: Optional[Dict[str, int]] = None

    @staticmethod
    def parse(format: str, format_options: Optional[dict], *, has_temporal_dimension: bool) -> "SaveResultFormatOptions":
        """
        Parse and validate ``format``/``format_options``, raising the same
        ``OpenEOApiException``s (same messages) as the original inline checks.

        Only the checks that don't depend on the cube's actual layer type
        (spatial vs. temporal, which can change during writing) are done
        eagerly here. ``validate_tile_grid_with_separate_asset_per_band``,
        ``validate_filepath_per_band_with_temporal_dimension`` and
        ``validate_sample_by_feature_with_separate_asset_per_band`` must be
        called from the exact spots the original code checked them, to avoid
        rejecting combinations that used to be silently ignored (e.g.
        ``filepath_per_band`` combined with ``stitch``).
        """
        format = format.upper()
        format_options = format_options or {}
        file_metadata = format_options.get("file_metadata", {})
        attach_gdalinfo_assets = format_options.get("attach_gdalinfo_assets", False)
        separate_asset_per_band = smart_bool(format_options.get("separate_asset_per_band", False))
        raw_shard_size = format_options.get("shard_size")
        raw_chunk_size = format_options.get("chunk_size")

        if format not in _SUPPORTED_FORMATS:
            raise OpenEOApiException(
                message="Format {f!r} is not supported".format(f=format), code="FormatUnsupported", status_code=400
            )
        if attach_gdalinfo_assets and format != "GTIFF":
            raise OpenEOApiException(f"attach_gdalinfo_assets is only supported with format GTIFF. Was: {format}")
        if separate_asset_per_band and format != "GTIFF":
            raise OpenEOApiException(f"separate_asset_per_band is only supported with format GTIFF. Was: {format}")
        if raw_shard_size is not None and format != "ZARR":
            raise OpenEOApiException(
                message=f"shard_size is only supported with format ZARR. Was: {format}", status_code=400
            )
        if raw_chunk_size is not None and format != "ZARR":
            raise OpenEOApiException(
                message=f"chunk_size is only supported with format ZARR. Was: {format}", status_code=400
            )

        shard_size = _parse_zarr_block_sizes(raw_shard_size, "shard_size", allow_false=True)
        chunk_size = _parse_zarr_block_sizes(raw_chunk_size, "chunk_size", allow_false=False)
        if isinstance(shard_size, dict) and isinstance(chunk_size, dict):
            for dim, s_val in shard_size.items():
                if dim in chunk_size and s_val % chunk_size[dim] != 0:
                    raise OpenEOApiException(
                        message=f"shard_size for dimension {dim!r} ({s_val}) must be a multiple of chunk_size ({chunk_size[dim]}).",
                        status_code=400,
                    )

        options = SaveResultFormatOptions(
            format=format,
            tiled=format_options.get("tiled", False),
            stitch=format_options.get("stitch", False),
            tile_grid=format_options.get("tile_grid", None),
            sample_by_feature=format_options.get("sample_by_feature", False),
            feature_id_property=format_options.get("feature_id_property", None),
            batch_mode=format_options.get("batch_mode", False),
            overviews=format_options.get("overviews", "AUTO"),
            overview_resample=format_options.get("overview_method", "near"),
            colormap=format_options.get("colormap", None),
            description=file_metadata.get("description", ""),
            filename_prefix=format_options.get("filename_prefix", None),
            separate_asset_per_band=separate_asset_per_band,
            bands_metadata=format_options.get("bands_metadata", {}),
            file_metadata=file_metadata,
            attach_gdalinfo_assets=attach_gdalinfo_assets,
            retain_nodata_tiles=format_options.get("retain_nodata_tiles", False),
            filepath_per_band=format_options.get("filepath_per_band", None),
            strict_cropping=format_options.get("strict_cropping", True),
            compression=format_options.get("compression", "deflate"),
            predictor=format_options.get("predictor", 1),
            zlevel=format_options.get("ZLEVEL", 6),
            tile_size=format_options.get("tile_size"),
            bigtiff=format_options.get("bigtiff", True),
            add_bands_statistics=format_options.get("add_bands_statistics", True),
            to_zip=format_options.get("to_zip", True),
            prefix_filename_with_node_id=format_options.get("prefix_filename_with_node_id", False),
            shard_size=shard_size,
            chunk_size=chunk_size,
        )

        if options.format == "GTIFF" and not options.stitch:
            options.validate_filepath_per_band_with_temporal_dimension(has_temporal_dimension=has_temporal_dimension)
            options.validate_tile_grid_with_separate_asset_per_band()

        return options

    def validate_filepath_per_band_with_temporal_dimension(self, *, has_temporal_dimension: bool) -> None:
        if self.filepath_per_band and has_temporal_dimension:
            raise OpenEOApiException("filepath_per_band is not supported with temporal dimension")

    def validate_tile_grid_with_separate_asset_per_band(self) -> None:
        if self.tile_grid and self.separate_asset_per_band:
            raise OpenEOApiException(message="separate_asset_per_band is not supported with tile_grid")

    def validate_sample_by_feature_with_separate_asset_per_band(self) -> None:
        if self.separate_asset_per_band:
            raise OpenEOApiException(message="separate_asset_per_band is not supported with sample_by_feature")


def items_from_java(java_items: Iterable) -> Dict[str, dict]:
    """Convert the STAC items returned by openeo-geotrellis-extensions (``Item.toJson``) to dicts keyed by item id."""
    items = [json.loads(java_item.toJson()) for java_item in java_items]
    return {item["id"]: item for item in items}


def single_asset_item(*, asset_key: str, asset: dict, item_extra: Optional[dict] = None) -> Dict[str, dict]:
    """Build the single-uuid-item, single-asset shape used by stitched batch NetCDF and the fallback format."""
    item_id = str(uuid.uuid4())
    item = {"id": item_id, "assets": {asset_key: asset}}
    if item_extra:
        item.update(item_extra)
    return {item_id: item}


def add_gdalinfo_objects(assets: Dict[str, dict], *, attach_gdalinfo_assets: bool, save_directory: str) -> Dict[str, dict]:
    if not attach_gdalinfo_assets:
        return assets
    assets_to_add = {}
    for value in assets.values():
        href_path = str(value["href"])
        gdalinfo_path = href_path + GDALINFO_SUFFIX
        if os.path.exists(gdalinfo_path):
            obj = {"href": gdalinfo_path, "type": "application/json", "roles": ["metadata"]}
            if "bbox" in value:
                obj["bbox"] = value["bbox"]
            if "geometry" in value:
                obj["geometry"] = value["geometry"]
            if "datetime" in value:
                obj["datetime"] = value["datetime"]
            name_key = str(pathlib.Path(gdalinfo_path).relative_to(save_directory))
            assets_to_add[name_key] = obj
    return {**assets, **assets_to_add}
