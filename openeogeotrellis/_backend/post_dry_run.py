from __future__ import annotations

import dataclasses
import collections
import collections.abc
import logging
import math
from typing import Callable, List, Tuple, Union, Dict, Set, Optional

import pyproj
from openeo.util import deep_get
from openeo_driver.backend import AbstractCollectionCatalog, LoadParameters
from openeo_driver.constants import RESAMPLE_SPATIAL_ALIGN
from openeo_driver.dry_run import SourceConstraint
from openeo_driver.errors import CollectionNotFoundException
from openeo_driver.util.geometry import BoundingBox, epsg_code_or_none
from openeo_driver.util.utm import is_auto_utm_crs, is_utm_crs
from openeo_driver.utils import EvalEnv
from openeogeotrellis.constants import DUMMY_STAC_URL, EVAL_ENV_KEY

import openeogeotrellis.load_stac
from openeogeotrellis.stac.projection import ProjectionMetadata
from openeogeotrellis.util.geometry import BoundingBoxMerger
from openeo_driver.util.logging import DeveloperLogger
from openeogeotrellis.util.logging import TrackingIter
from openeogeotrellis.util.math import logarithmic_round
from openeogeotrellis.util.projection import is_utm_epsg_code, spans_multiple_utm_zones

_log = logging.getLogger(__name__)
_dev_log = DeveloperLogger(_log)

# Max STAC items sampled in post_dry_run when a spatial extent is already provided.
# When more items exist, grid CRS/resolution/origin are derived from this sample and applied to extent_orig.
POST_DRY_RUN_STAC_MAX_ITEMS = 20


def two_float_tuple(value) -> Tuple[float, float]:
    res = tuple(value)
    if not (len(res) == 2 and all(isinstance(v, (float, int)) for v in res)):
        raise ValueError(f"Expected a tuple of two floats, got: {value!r}")
    return res


class _GridInfo:
    """
    Container for basic sampling/grid info:
    - required: CRS
    - optional: resolution
    - optional: grid bounds
    """

    __slots__ = ("crs_raw", "crs_epsg", "resolution", "extent_x", "extent_y")

    def __init__(
        self,
        *,
        crs: Union[str, int],
        resolution: Union[Tuple[float, float], List[float], None] = None,
        extent_x: Union[Tuple[float, float], List[float], None] = None,
        extent_y: Union[Tuple[float, float], List[float], None] = None,
    ):
        self.crs_raw: Union[str, int] = crs
        self.crs_epsg = epsg_code_or_none(crs)
        self.resolution = two_float_tuple(resolution) if resolution else None
        self.extent_x = two_float_tuple(extent_x) if extent_x else None
        self.extent_y = two_float_tuple(extent_y) if extent_y else None

    def __repr__(self) -> str:
        return f"_GridInfo(crs={self.crs_raw!r}, resolution={self.resolution!r}, extent_x={self.extent_x!r}, extent_y={self.extent_y!r})"

    def _key(self) -> tuple:
        return (self.crs_raw, self.resolution, self.extent_x, self.extent_y)

    def __hash__(self):
        return hash(self._key())
    def __eq__(self, other) -> bool:
        if isinstance(other, _GridInfo):
            return self._key() == other._key()
        return NotImplemented

    @classmethod
    def from_datacube_metadata(cls, metadata: dict) -> _GridInfo:
        """Construct from STAC-style 'datacube' metadata ("cube:dimensions")."""
        # TODO: leverage pystac here instead of DIY parsing?
        # TODO: "cube:dimensions" is not ideal for precise pixel grid deduction
        #       this path should be eliminated in favor of more precise
        #       metadata (e.g. proj:bbox/proj:transform etc) from individual items.
        [dim_x] = [d for d in metadata["cube:dimensions"].values() if d["type"] == "spatial" and d["axis"] == "x"]
        [dim_y] = [d for d in metadata["cube:dimensions"].values() if d["type"] == "spatial" and d["axis"] == "y"]

        # reference_system is optional, but defaults to EPSG code 4326.
        crs_x = dim_x.get("reference_system", 4326)
        crs_y = dim_y.get("reference_system", 4326)
        if crs_x != crs_y:
            _log.warning(f"Different CRS for x and y dimension ({crs_x=}, {crs_y=}). Using CRS from x dimension.")
        crs = crs_x

        # Extent is required for both dimensions
        extent_x = dim_x.get("extent", None)
        extent_y = dim_y.get("extent", None)
        if not extent_x or not extent_y:
            _dev_log.debug(f"Missing (required) x or y extent metadata for {metadata.get('id')!r} in {dim_x=}, {dim_y=}")

        # Step is optional
        if "step" in dim_x and "step" in dim_y:
            resolution = dim_x.get("step"), dim_y.get("step")
        else:
            resolution = None

        return cls(crs=crs, extent_x=extent_x, extent_y=extent_y, resolution=resolution)


def _snap_bbox(
    bbox: BoundingBox,
    *,
    resolution: tuple[float, float],
    extent_x: Tuple[float, float],
    extent_y: Tuple[float, float],
) -> BoundingBox:
    """
    Snap (aka align) given bbox bounds to grid defined by the resolution and extents
    """
    # TODO: for small resolutions (e.g. when working with fractional lonlat degrees),
    #       the numerical precision of this implementation is poor (as observed in unit tests)

    def snap(v: float, extent_v: Tuple[float, float], rounding: Callable, resolution: float):
        v_min, vmax = extent_v
        if v < v_min:
            v = v_min
        elif v > vmax:
            v = vmax
        else:
            v = v_min + resolution * rounding((v - v_min) / resolution)
        return v

    aligned = BoundingBox(
        west=snap(bbox.west, extent_x, math.floor, resolution[0]),
        east=snap(bbox.east, extent_x, math.ceil, resolution[0]),
        south=snap(bbox.south, extent_y, math.floor, resolution[1]),
        north=snap(bbox.north, extent_y, math.ceil, resolution[1]),
        crs=bbox.crs,
    )
    return aligned


def _align_extent(
    extent: BoundingBox,
    *,
    source: _GridInfo,
    target: _GridInfo,
) -> BoundingBox:
    if target.resolution is None and source.resolution is None:
        _dev_log.info(f"Not realigning {extent=} ({source=})")
        return extent

    if (
        source.crs_epsg == 4326
        and target.crs_epsg == 4326
        and extent.crs == "EPSG:4326"
        and source.extent_x
        and source.extent_y
        and (target.resolution is None or target.resolution == source.resolution)
    ):
        aligned = _snap_bbox(
            bbox=extent,
            resolution=target.resolution or source.resolution,
            extent_x=source.extent_x,
            extent_y=source.extent_y,
        )
        _dev_log.info(f"Realigned input extent {extent} into {aligned}")
        return aligned
    elif is_auto_utm_crs(source.crs_raw):
        # TODO: also align non-auto UTM
        # TODO: why not realign above 20m?
        if source.resolution and source.resolution[0] <= 20:
            res = target.resolution if all(target.resolution) else source.resolution
            # TODO: support reprojection to user specified UTM instead of "best" UTM?
            aligned = extent.reproject_to_best_utm().round_to_resolution(res[0], res[1])
            _dev_log.info(f"Realigned input extent {extent} into {aligned}")
            return aligned
        else:
            _dev_log.info(f"Not realigning {extent=} because auto-UTM (AUTO:42001) and {source.resolution=}")
            return extent
    else:
        _dev_log.info(f"Not realigning {extent=} ({source=}, {target=})")
        return extent


def _buffer_extent(
    extent: BoundingBox, *, buffer: Union[Tuple[float, float], int, float], sampling: _GridInfo
) -> BoundingBox:
    if isinstance(buffer, (int, float)):
        buffer = (buffer, buffer)
    if sampling.crs_raw and sampling.resolution:
        # Scale buffer from pixels to target CRS units
        dx, dy = [r * math.ceil(b) for r, b in zip(sampling.resolution, buffer)]
        extent = extent.reproject(sampling.crs_raw).buffer(dx=dx, dy=dy)
    else:
        _log.warning(f"Not buffering extent with {buffer=} because incomplete {sampling=}.")
    return extent


@dataclasses.dataclass(frozen=True)
class AlignedExtentResult:
    # The final "aligned" extent
    extent: BoundingBox
    # Intermediate results or variants, useful for debugging or other reasons
    variants: Dict[str, Union[BoundingBox, None]]


def _extract_spatial_extent_from_constraint(
    source_constraint: SourceConstraint, *, catalog: AbstractCollectionCatalog
) -> Union[None, AlignedExtentResult]:
    """
    Extract spatial extent from given source constraint (if any), and align it to target grid.

    If no spatial extent is found, returns None.
    Otherwise returns a tuple of (original_extent, aligned_extent).
    """
    source_id, constraint = source_constraint
    source_process = source_id.process_id
    if source_process == "load_collection":
        collection_id = source_id.arguments[0]
        return _extract_spatial_extent_from_constraint_load_collection(
            collection_id=collection_id, constraint=constraint, catalog=catalog
        )
    elif source_process == "load_stac":
        url = source_id.arguments[0]
        return _extract_spatial_extent_from_constraint_load_stac(stac_url=url, constraint=constraint)
    else:
        # TODO?
        return None


def _apply_resample_and_buffer(
    *,
    extent_aligned: Union[BoundingBox, None],
    extent_orig: Union[BoundingBox, None],
    extent_variants: Dict[str, Union[BoundingBox, None]],
    constraint: dict,
    target_grid: Optional[_GridInfo],
) -> Tuple[Union[BoundingBox, None], Optional[_GridInfo]]:
    if (
        "resample" in constraint
        and (resample_crs := constraint["resample"].get("target_crs"))
        and (resample_resolution := constraint["resample"].get("resolution"))
    ):
        to_resample = extent_orig or extent_aligned
        target_grid = _GridInfo(crs=resample_crs, resolution=resample_resolution)

        resample_align = constraint["resample"].get("align")
        extent_resampled = _resample_extent(
            to_resample, crs=resample_crs, resolution=resample_resolution, align=resample_align
        )
        _dev_log.debug(f"Resampled {to_resample=} to {extent_resampled=} (using {target_grid=} and {resample_align=})")
        extent_variants["resampled"] = extent_resampled
        extent_aligned = extent_resampled

    if target_grid and (pixel_buffer_size := deep_get(constraint, "pixel_buffer", "buffer_size", default=None)):
        extent_pixel_buffered = _buffer_extent(extent_aligned, buffer=pixel_buffer_size, sampling=target_grid)
        extent_variants["pixel_buffered"] = extent_pixel_buffered
        extent_aligned = extent_pixel_buffered

    return extent_aligned, target_grid


def _align_extent_for_stac_auto_utm_collection(
    *,
    metadata: dict,
    constraint: dict,
    feature_flags: Optional[dict],
) -> Optional[AlignedExtentResult]:
    """
    Fast path for STAC-backed collections whose catalog metadata defines an auto-UTM grid
    with known native resolution (via `cube:dimensions` step or `cellsize_override`).
    Avoids querying the STAC API when the process graph already supplies a spatial extent.
    """
    if not deep_get(metadata, "_vito", "data_source", "realign", default=True):
        return None
    extent_from_pg = constraint.get("spatial_extent") or constraint.get("weak_spatial_extent")
    if not extent_from_pg or "cube:dimensions" not in metadata:
        return None
    try:
        source_grid = _GridInfo.from_datacube_metadata(metadata=metadata)
    except (KeyError, ValueError):
        return None

    cellsize_override = (feature_flags or {}).get("cellsize_override")
    native_res_raw = cellsize_override or source_grid.resolution
    if not (is_auto_utm_crs(source_grid.crs_raw) and native_res_raw):
        return None

    native_res = two_float_tuple(native_res_raw)
    if native_res[0] > 20 or native_res[1] > 20:
        return None
    extent_orig = BoundingBox.from_dict(extent_from_pg, default_crs=4326)
    extent_variants: Dict[str, Union[BoundingBox, None]] = {"original": extent_orig}

    resample_resolution = deep_get(constraint, "resample", "resolution", default=None)
    resample_crs = deep_get(constraint, "resample", "target_crs", default=None)
    align_res = two_float_tuple(resample_resolution) if (resample_resolution and not resample_crs) else native_res
    extent_aligned: Union[BoundingBox, None] = extent_orig.reproject_to_best_utm().round_to_resolution(
        align_res[0], align_res[1]
    )
    extent_variants["target_aligned"] = extent_aligned
    target_grid: Optional[_GridInfo] = _GridInfo(crs=extent_aligned.crs, resolution=align_res)

    extent_aligned, _ = _apply_resample_and_buffer(
        extent_aligned=extent_aligned,
        extent_orig=extent_orig,
        extent_variants=extent_variants,
        constraint=constraint,
        target_grid=target_grid,
    )
    _dev_log.info(
        f"_align_extent_for_stac_auto_utm_collection: aligned {extent_orig=} to {extent_aligned=} "
        f"without STAC API query (collection={metadata.get('id')!r}, res={align_res})"
    )
    return AlignedExtentResult(extent=extent_aligned, variants=extent_variants)


def _align_extent_to_sampled_proj_metadata(
    *,
    extent_orig: BoundingBox,
    projection_metadatas: Set[ProjectionMetadata],
    target_grid: Optional[_GridInfo],
    feature_flags: Optional[dict] = None,
) -> Tuple[Optional[BoundingBox], Optional[_GridInfo]]:
    """
    When a STAC search was truncated by the post_dry_run sample cap, align `extent_orig`
    to the grid CRS, resolution, and pixel origin inferred from the sampled items rather
    than using the incomplete union of sampled item footprints.
    """
    cellsize_override = (feature_flags or {}).get("cellsize_override")
    res_raw = cellsize_override or (target_grid.resolution if target_grid else None)
    if not res_raw:
        return None, target_grid
    res = two_float_tuple(res_raw)

    observed_epsgs = {p.epsg for p in projection_metadatas if p.epsg is not None}
    if observed_epsgs and all(is_utm_epsg_code(e) for e in observed_epsgs):
        if len(observed_epsgs) > 1 or spans_multiple_utm_zones(extent_orig):
            target_crs: Union[str, int] = f"EPSG:{extent_orig.best_utm()}"
        else:
            [only_epsg] = observed_epsgs
            target_crs = f"EPSG:{only_epsg}"
    elif target_grid and target_grid.crs_raw:
        target_crs = target_grid.crs_raw
    else:
        return None, target_grid

    target_epsg = epsg_code_or_none(target_crs)
    offset_x, offset_y = 0.0, 0.0
    for p in projection_metadatas:
        if p.epsg == target_epsg and p.bbox:
            p_res = p.resolution(fail_on_miss=False)
            if p_res and math.isclose(p_res[0], res[0], rel_tol=1e-6) and math.isclose(p_res[1], res[1], rel_tol=1e-6):
                offset_x = p.bbox[0] % res[0]
                offset_y = p.bbox[1] % res[1]
                break

    aligned = extent_orig.reproject(target_crs).round_to_resolution(
        res[0], res[1], offset_x=offset_x, offset_y=offset_y
    )
    return aligned, _GridInfo(crs=aligned.crs, resolution=res)


def _extract_spatial_extent_from_constraint_load_collection(
    collection_id: str, *, constraint: dict, catalog: AbstractCollectionCatalog
) -> Union[None, AlignedExtentResult]:
    try:
        metadata = catalog.get_collection_metadata(collection_id)
    except CollectionNotFoundException:
        metadata = {}

    if deep_get(metadata, "_vito", "data_source", "type", default=None) == "stac":
        stac_url = deep_get(metadata, "_vito", "data_source", "url")
        load_stac_feature_flags = deep_get(metadata, "_vito", "data_source", "load_stac_feature_flags", default={})
        if fast_result := _align_extent_for_stac_auto_utm_collection(
            metadata=metadata, constraint=constraint, feature_flags=load_stac_feature_flags
        ):
            return fast_result
        return _extract_spatial_extent_from_constraint_load_stac(
            stac_url=stac_url, constraint=constraint, feature_flags=load_stac_feature_flags
        )

    # TODO Extracting pixel grid info from collection metadata might might be unreliable
    #       and should be replaced by more precise item-level metadata where possible.
    source_grid = _GridInfo.from_datacube_metadata(metadata=metadata)
    # TODO #275 eliminate this VITO specific handling?
    do_realign = deep_get(metadata, "_vito", "data_source", "realign", default=True)

    extent_from_pg = constraint.get("spatial_extent") or constraint.get("weak_spatial_extent")
    if not extent_from_pg:
        return None

    extent_orig: BoundingBox = BoundingBox.from_dict(extent_from_pg, default_crs=4326)
    extent_variants = {"original": extent_orig}
    extent_aligned = extent_orig

    target_grid = _GridInfo(
        crs=deep_get(constraint, "resample", "target_crs", default=None) or source_grid.crs_raw,
        resolution=deep_get(constraint, "resample", "resolution", default=None) or source_grid.resolution,
    )

    # TODO: shouldn't the pixel buffering be applied after the alignment?
    if pixel_buffer_size := deep_get(constraint, "pixel_buffer", "buffer_size", default=None):
        extent_pixel_buffered = _buffer_extent(extent_aligned, buffer=pixel_buffer_size, sampling=target_grid)
        extent_variants["pixel_buffered"] = extent_pixel_buffered
        extent_aligned = extent_pixel_buffered

    load_in_native_grid = (target_grid.crs_raw == source_grid.crs_raw) or (
        is_auto_utm_crs(source_grid.crs_raw) and (is_utm_crs(target_grid.crs_epsg))
    )
    if load_in_native_grid and do_realign:
        extent_aligned = _align_extent(extent=extent_aligned, source=source_grid, target=target_grid)
        extent_variants["target_aligned"] = extent_aligned

    return AlignedExtentResult(extent=extent_aligned, variants=extent_variants)


def _extract_spatial_extent_from_constraint_load_stac(
    stac_url: str, *, constraint: dict, feature_flags: Optional[dict] = None
) -> Union[None, AlignedExtentResult]:
    if stac_url == DUMMY_STAC_URL:
        return None
    spatial_extent_from_pg = constraint.get("spatial_extent") or constraint.get("weak_spatial_extent")

    extent_orig: Union[BoundingBox, None] = BoundingBox.from_dict_or_none(spatial_extent_from_pg, default_crs=4326)
    extent_variants = {"original": extent_orig}
    # TODO: improve logging: e.g. automatically include stac URL and what context we are in
    _dev_log.info(f"_extract_spatial_extent_from_constraint_load_stac {stac_url=} {extent_orig=}")

    spatiotemporal_extent = openeogeotrellis.load_stac.spatiotemporal_extent_from_load_params(
        spatial_extent=spatial_extent_from_pg,
        temporal_extent=constraint.get("temporal_extent") or (None, None),
    )
    spatial_filtering_geometries = openeogeotrellis.load_stac.SpatialFilteringGeometries(
        # TODO: avoid duplication with "aggregate_spatial_geometries" from _extract_load_parameters
        geometries=constraint.get("aggregate_spatial", {}).get("geometries")
        or constraint.get("filter_spatial", {}).get("geometries")
    )

    property_filter_pg_map = constraint.get("properties")

    sample_max_items = POST_DRY_RUN_STAC_MAX_ITEMS if extent_orig is not None else None
    _dev_log.info(f"Calling construct_item_collection for {stac_url=} ({sample_max_items=})")
    stac_source = openeogeotrellis.load_stac.construct_item_collection(
        url=stac_url,
        spatiotemporal_extent=spatiotemporal_extent,
        spatial_filtering_geometries=spatial_filtering_geometries,
        property_filter_pg_map=property_filter_pg_map,
        feature_flags=feature_flags,
        stac_io=None,  # TODO?
        max_items=sample_max_items,
    )
    item_collection = stac_source.item_collection
    if (
        sample_max_items is not None
        and item_collection.truncated
        and not item_collection.items
        and property_filter_pg_map
    ):
        _dev_log.info(
            f"Sampled {sample_max_items} items for {stac_url=} yielded 0 items after property filtering; "
            "retrying without sample cap"
        )
        stac_source = openeogeotrellis.load_stac.construct_item_collection(
            url=stac_url,
            spatiotemporal_extent=spatiotemporal_extent,
            spatial_filtering_geometries=spatial_filtering_geometries,
            property_filter_pg_map=property_filter_pg_map,
            feature_flags=feature_flags,
            stac_io=None,  # TODO?
        )
        item_collection = stac_source.item_collection

    # Collect set of (uqique) asset projection metadata items
    _dev_log.info(f"Collecting projection metadata from {len(item_collection.items)} items")
    fix_proj_transform = feature_flags and feature_flags.get("fix_proj_transform", False)
    projection_metadatas: Set[ProjectionMetadata] = {
        ProjectionMetadata.from_asset(
            asset=asset, item=item, fix_proj_transform=fix_proj_transform
        )
        for item, band_assets in item_collection.iter_items_with_band_assets()
        for asset in band_assets.values()
    }

    _dev_log.info(
        f"Collected {len(projection_metadatas)} projection metadata entries" f" from {len(item_collection.items)} items"
    )

    # Determine most common grid (CRS and resolution) among assets
    target_grid = _determine_best_grid_from_proj_metadata(projection_metadatas)
    target_crs = target_grid.crs_raw if target_grid else None
    _dev_log.info(f"Determined {target_grid=} {target_crs=}")

    if sample_max_items is not None and item_collection.truncated and extent_orig is not None:
        extent_aligned, target_grid = _align_extent_to_sampled_proj_metadata(
            extent_orig=extent_orig,
            projection_metadatas=projection_metadatas,
            target_grid=target_grid,
            feature_flags=feature_flags,
        )
        if extent_aligned is not None:
            extent_variants["target_aligned"] = extent_aligned
    else:
        # Merge asset bounding boxes (full native extent, and "aligned" part of covered extent).
        # Batch by CRS: compute min/max within each CRS group to avoid
        # per-element reprojection overhead in the merger.
        assets_full_bbox_merger = BoundingBoxMerger(crs=target_crs)
        aligned_extent_coverage_merger = BoundingBoxMerger(crs=target_crs)
        tracking_iter_merge = TrackingIter()
        for proj_metadata in tracking_iter_merge(projection_metadatas):
            if asset_bbox := proj_metadata.to_bounding_box():
                assets_full_bbox_merger.add(asset_bbox)
                if extent_orig and (extent_coverage := proj_metadata.coverage_for(extent_orig)):
                    aligned_extent_coverage_merger.add(extent_coverage)
        assets_full_bbox = assets_full_bbox_merger.get()
        assets_covered_bbox = aligned_extent_coverage_merger.get()
        _dev_log.info(
            f"Merged bounding boxes: {assets_full_bbox=} {assets_covered_bbox=} {tracking_iter_merge.summary()=}"
        )
        extent_variants["assets_full_bbox"] = assets_full_bbox
        extent_variants["assets_covered_bbox"] = assets_covered_bbox
        extent_aligned = assets_covered_bbox or assets_full_bbox

    extent_aligned, target_grid = _apply_resample_and_buffer(
        extent_aligned=extent_aligned,
        extent_orig=extent_orig,
        extent_variants=extent_variants,
        constraint=constraint,
        target_grid=target_grid,
    )

    if not extent_aligned:
        # TODO: better way to handle this?
        _dev_log.warning(
            f"No aligned extent could be determined for {stac_url=} with {constraint=} ({len(item_collection.items)=} {len(projection_metadatas)=}). Falling back on (non-aligned) {extent_orig=}."
        )
        extent_aligned = extent_orig

    _dev_log.info(f"_extract_spatial_extent_from_constraint_load_stac result: {extent_aligned=} for {stac_url=}")
    return AlignedExtentResult(extent=extent_aligned, variants=extent_variants)


def _determine_best_grid_from_proj_metadata(
    projection_metadatas: collections.abc.Collection[ProjectionMetadata],
) -> Union[_GridInfo, None]:
    """
    Determine best CRS+resolution (e.g. most common)
    from list or projection metadata items
    """

    # Find most common CRS
    crs_histogram = collections.Counter(p.code for p in projection_metadatas if p.code)
    _dev_log.debug(f"_determine_best_grid_from_proj_metadata: {crs_histogram=}")
    if not crs_histogram:
        return None
    target_crs = crs_histogram.most_common(1)[0][0]

    # Determine typical resolution in target CRS (using rounding to avoid precision issues)
    resolution_bins = collections.defaultdict(list)
    for p in projection_metadatas:
        if res := p.resolution(fail_on_miss=False):
            res_rounded = tuple(logarithmic_round(r, base=10, delta=0.0001) for r in res)
            resolution_bins[res_rounded].append(res)
    _dev_log.debug(f"_determine_best_grid_from_proj_metadata: {resolution_bins.keys()=}")
    if resolution_bins:
        best_bin = max(resolution_bins.values(), key=len)
        target_resolution = collections.Counter(best_bin).most_common(1)[0][0]
    else:
        target_resolution = None

    grid = _GridInfo(crs=target_crs, resolution=target_resolution)
    _dev_log.debug(f"_determine_best_grid_from_proj_metadata: {grid=}")
    return grid


def _resample_extent(
    extent: BoundingBox,
    *,
    crs: Union[str, int],
    resolution: Union[Tuple[float, float], List[float]],
    align: Union[None, str] = None,
) -> BoundingBox:
    target_grid = _GridInfo(crs=crs, resolution=resolution)

    reproject = pyproj.Transformer.from_crs(crs_from=extent.crs, crs_to=target_grid.crs_epsg, always_xy=True).transform
    if align == RESAMPLE_SPATIAL_ALIGN.UPPER_LEFT:
        offset_x, offset_y = reproject(extent.west, extent.north)
    elif align == RESAMPLE_SPATIAL_ALIGN.UPPER_RIGHT:
        offset_x, offset_y = reproject(extent.east, extent.north)
    elif align == RESAMPLE_SPATIAL_ALIGN.LOWER_LEFT:
        offset_x, offset_y = reproject(extent.west, extent.south)
    elif align == RESAMPLE_SPATIAL_ALIGN.LOWER_RIGHT:
        offset_x, offset_y = reproject(extent.east, extent.south)
    else:
        if align is not None:
            _log.warning(f"Ignoring invalid resample {align=}")
        offset_x, offset_y = 0, 0

    extent_resampled = extent.reproject(target_grid.crs_epsg)
    extent_resampled = extent_resampled.round_to_resolution(
        *target_grid.resolution, offset_x=offset_x, offset_y=offset_y
    )
    return extent_resampled

class SpatialExtentExtractionError(Exception):
    pass


def determine_global_extent(
    *,
    source_constraints: List[SourceConstraint],
    catalog: AbstractCollectionCatalog,
) -> dict:
    """
    Go through all source constraints, extract the aligned extent from each (possibly with variations)
    and merge to a global extent
    """
    # TODO: how to determine best target CRS for global extent?
    #       e.g. add stats to AlignedExtentResult for better informed decision?
    aligned_merger = BoundingBoxMerger()
    variant_mergers: Dict[str, BoundingBoxMerger] = collections.defaultdict(BoundingBoxMerger)
    for source_id, constraint in source_constraints:
        try:
            aligned_extent_result = _extract_spatial_extent_from_constraint((source_id, constraint), catalog=catalog)
        except Exception as e:
            raise SpatialExtentExtractionError(
                f"Failed to extract spatial extent from {source_id=} with {constraint=}: {e=}"
            ) from e
        if aligned_extent_result:
            aligned_merger.add(aligned_extent_result.extent)
            for name, ext in aligned_extent_result.variants.items():
                if ext:
                    variant_mergers[name].add(ext)
                else:
                    # TODO: logging this for now. Need for deeper investigation?
                    _dev_log.info(
                        f"determine_global_extent: skipping {name=} from {source_id=} with {aligned_extent_result.variants=}"
                    )

    global_extent: BoundingBox = aligned_merger.get()
    global_extent_variants: Dict[str, BoundingBox] = {name: merger.get() for name, merger in variant_mergers.items()}

    return {
        EVAL_ENV_KEY.GLOBAL_EXTENT: global_extent,
        "global_extent_variants": global_extent_variants,
    }


def post_dry_run(
    *,
    source_constraints: List[SourceConstraint],
    catalog: AbstractCollectionCatalog,
) -> dict:
    global_extent = determine_global_extent(source_constraints=source_constraints, catalog=catalog)
    return {
        **global_extent,
    }


def get_global_extent(*, load_params: LoadParameters, env: EvalEnv) -> Union[BoundingBox, None]:
    """
    Helper to get "global_extent" from load parameters (legacy approach)
    or evaluation env (new post-dry-run approach).
    """
    # TODO this is a short-term adapter to migrate from load_params to env approach,
    #      so ideally this can be removed once migration is completed
    if global_extent := env.get(EVAL_ENV_KEY.GLOBAL_EXTENT):
        _dev_log.debug(f"get_global_extent from env: {global_extent=}")
        return global_extent
    elif load_params.global_extent:
        _dev_log.debug(f"get_global_extent from load_params: {load_params.global_extent=}")
        return BoundingBox.from_dict(load_params.global_extent)
    else:
        return None
