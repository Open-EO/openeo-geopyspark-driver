"""
STAC based estimation of the (native) dimension sizes of a data cube to load
(number of pixels along x and y, number of temporal observations),
based on `StacSizeEstimator` of the openEO Python client.

See `plans/1104-stac-based-cube-size-estimation.md`.
"""

from __future__ import annotations

import datetime as dt
import json
import logging
import math
from typing import Any, Hashable, List, Optional, Tuple, Union

import attrs
import dateutil.parser
import numpy
import pyproj
import shapely
from openeo.metadata._estimates import (
    StacSizeEstimator,
    _RequestFailure,
    _SpatialGrid,
    _bbox_to_wgs84,
    _cql2_filter_from_properties,
)
from openeo.util import BBoxDict, normalize_crs_or_passthrough
from openeo.utils.caching import CACHE_MISS, BasicCache
from openeo_driver.backend import LoadParameters
from openeo_driver.util.geometry import reproject_bounding_box
from openeo_driver.util.utm import auto_utm_epsg_for_geometry
from openeo_driver.utils import EvalEnv, smart_bool
from openeo_driver.util.caching import BoundedTtlCache
from shapely.geometry import box
from shapely.geometry.base import BaseGeometry

_log = logging.getLogger(__name__)


class _StacRequestCache(BasicCache):
    """
    Bounded cache of STAC (GET) requests for `StacSizeEstimator` in a long-running process:
    successful responses are kept longer than failures (e.g. temporary unavailability or rate limiting).
    """

    def __init__(self, *, ttl: float = 60 * 60, failure_ttl: float = 5 * 60, max_size: int = 1000):
        self._successes = BoundedTtlCache(ttl=ttl, max_size=max_size)
        self._failures = BoundedTtlCache(ttl=failure_ttl, max_size=max_size)

    def get(self, key: Hashable, *, default: Any = None) -> Any:
        if (value := self._successes.get(key, CACHE_MISS)) is not CACHE_MISS:
            return value
        return self._failures.get(key, default)

    def set(self, key: Hashable, value: Any) -> None:
        (self._failures if isinstance(value, _RequestFailure) else self._successes).set(key, value)

    def clear(self) -> None:
        self._successes.flush()
        self._failures.flush()


_request_cache = _StacRequestCache()


@attrs.frozen
class DimensionSizeEstimate:
    """Estimated sizes of the spatial and temporal dimensions (None when unknown)."""

    x: Optional[int] = None
    y: Optional[int] = None
    t: Optional[int] = None
    # Native CRS of the collection (from STAC items if possible, else from the collection metadata)
    crs: Any = None


def get_stac_collection_url(metadata: dict) -> Optional[str]:
    """
    Get the URL of the STAC collection behind an openEO collection (layer catalog metadata), if any:
    the URL of a STAC based collection, or else its `derived_from` link
    (same as used by the openEO Python client, which keeps client and backend estimates consistent).
    """
    data_source = (metadata.get("_vito") or {}).get("data_source") or {}
    data_source_type = data_source.get("type") or ""
    if data_source_type == "merged_by_common_name" or data_source_type.startswith("virtual:"):
        # Merged collections have no single STAC collection (and their links are a merge of the underlying ones)
        return None
    candidates = []
    if data_source_type == "stac":
        candidates.append(data_source.get("url"))
    candidates.extend(link.get("href") for link in metadata.get("links") or [] if link.get("rel") == "derived_from")
    return next((url for url in candidates if isinstance(url, str) and url.startswith(("http://", "https://"))), None)


def _native_crs(metadata: dict) -> Any:
    crs = ((metadata.get("cube:dimensions") or {}).get("x") or {}).get("reference_system", 4326)
    if isinstance(crs, dict):
        crs = (crs.get("id") or {}).get("code")
    return normalize_crs_or_passthrough(crs) if crs is not None else None


def _stac_native_crs(estimator: StacSizeEstimator, bbox: BBoxDict, datetime, filter=None) -> Any:
    """Native CRS from the STAC items matching the bbox (reuses the cached probe request of the estimator)."""
    try:
        bounds = _bbox_to_wgs84(bbox)
        probe = estimator._probe(bounds, datetime, filter) if bounds else None
        if probe is None:
            return None
        crs = (estimator._item_grid(probe) or _SpatialGrid(1, 1, None)).crs or estimator._probe_crs(probe)
        return normalize_crs_or_passthrough(crs) if crs is not None else None
    except Exception as e:
        _log.debug(f"Failed to get native CRS from STAC items: {e!r}")
        return None


def _grid_from_steps(metadata: dict) -> Optional[_SpatialGrid]:
    """Spatial grid from the `step` of the spatial dimensions of the collection metadata, if any."""
    dimensions = metadata.get("cube:dimensions") or {}
    x_step = (dimensions.get("x") or {}).get("step")
    y_step = (dimensions.get("y") or {}).get("step")
    crs = _native_crs(metadata)
    if all(isinstance(s, (int, float)) and not isinstance(s, bool) and s > 0 for s in [x_step, y_step]) and crs:
        return _SpatialGrid(x_resolution=x_step, y_resolution=y_step, crs=crs)
    return None


# Size (in degrees) of the bounding box around the center of the spatial extent to estimate the temporal
# dimension size from: the number of observations at a single location, rather than the number of distinct
# acquisition days anywhere in a large extent (which would e.g. approach daily for Sentinel-2 over a continent).
TEMPORAL_PROBE_SIZE = 0.01


def _temporal_probe_bbox(bbox: BBoxDict) -> BBoxDict:
    """Small bounding box (in EPSG:4326) around the center of the given one, or the bounding box itself."""
    bounds = _bbox_to_wgs84(bbox)
    if not bounds:
        return bbox
    west, south, east, north = bounds
    if west > east or (east - west <= TEMPORAL_PROBE_SIZE and north - south <= TEMPORAL_PROBE_SIZE):
        return bbox
    x, y, d = (west + east) / 2, (south + north) / 2, TEMPORAL_PROBE_SIZE / 2
    return BBoxDict(west=x - d, south=y - d, east=x + d, north=y + d, crs=4326)


def _estimate_temporal_dimension_size(
    estimator: StacSizeEstimator, *, bbox: BBoxDict, datetime, exclusive_end, filter: Optional[dict]
) -> Optional[int]:
    """Like `StacSizeEstimator.estimate_temporal_dimension_size`, but unknown for a full single-day probe page."""
    t = estimator.estimate_temporal_dimension_size(
        bbox=bbox, datetime=datetime, exclusive_end=exclusive_end, filter=filter
    )
    bounds = _bbox_to_wgs84(bbox)
    probe = estimator._probe(bounds, datetime, filter) if bounds else None
    if t is not None and t < 2 and probe and len(probe.features) >= estimator.limit:
        # Full probe page within a single day: can not be extrapolated, so the actual size is unknown.
        return None
    return t


def cql2_filter_from_properties(metadata: dict, properties: Optional[dict]) -> Optional[dict]:
    """
    CQL2-JSON filter from the `properties` (property filter process graphs) of a `load_collection`,
    with the `property_filter_adaptations` of the collection (if any),
    falling back on the generic translation of the openeo client, or None when not possible.
    """
    from openeogeotrellis.stac.property_filter import AdaptingPropertyFilter, PropertyFilter

    if not properties:
        return None
    data_source = (metadata.get("_vito") or {}).get("data_source") or {}
    adaptations = (data_source.get("load_stac_feature_flags") or {}).get("property_filter_adaptations")
    try:
        if adaptations:
            return AdaptingPropertyFilter(properties, adaptations=adaptations).to_cql2_json()
        return PropertyFilter(properties).to_cql2_json()
    except Exception:
        return _cql2_filter_from_properties(properties)


def estimate_load_collection_dimension_sizes(
    *,
    metadata: dict,
    spatial_extent: dict,
    temporal_extent: Tuple[Optional[str], Optional[str]],
    time_budget: float = 5.0,
    properties: Optional[dict] = None,
) -> Optional[DimensionSizeEstimate]:
    """
    Estimate the native dimension sizes of a `load_collection` from the STAC collection behind it.
    The temporal dimension size is estimated as the number of observations around the center of the spatial extent.

    :param metadata: layer catalog metadata of the collection
    :param spatial_extent: bounding box (`west`, `south`, `east`, `north` and optional `crs`) to load
    :param temporal_extent: (normalized) temporal extent to load (end exclusive)
    :param time_budget: overall time budget (in seconds) of the STAC requests
    :param properties: (optional) `properties` of the `load_collection` (e.g. cloud cover predicates),
        best-effort translated to a CQL2 filter on the STAC item search.
        When the filtered temporal estimate fails, it is retried without filter (an upper limit).

    :return: estimated dimension sizes, or None when there is no STAC collection to estimate from.
    """
    url = get_stac_collection_url(metadata)
    if not url:
        return None
    bbox = BBoxDict(
        west=spatial_extent["west"],
        south=spatial_extent["south"],
        east=spatial_extent["east"],
        north=spatial_extent["north"],
        crs=spatial_extent.get("crs") or 4326,
    )
    start, end = temporal_extent
    cql2_filter = cql2_filter_from_properties(metadata, properties)
    estimator = StacSizeEstimator(url, time_budget=time_budget, cache=_request_cache)
    x, y = estimator.estimate_spatial_dimension_sizes(
        bbox=bbox, datetime=(start, end), fallback_grid=_grid_from_steps(metadata), filter=cql2_filter
    ) or (None, None)
    crs = _stac_native_crs(estimator, bbox, (start, end), cql2_filter) or _native_crs(metadata)
    data_source = (metadata.get("_vito") or {}).get("data_source") or {}
    if smart_bool(data_source.get("consider_as_singular_time_step", False)):
        t = 1
    else:
        t = None
        probe_bbox = _temporal_probe_bbox(bbox)
        for f in ([cql2_filter] if cql2_filter else []) + [None]:
            t = _estimate_temporal_dimension_size(
                estimator, bbox=probe_bbox, datetime=(start, end), exclusive_end=end, filter=f
            )
            if t is not None:
                break
    return DimensionSizeEstimate(x=x, y=y, t=t, crs=crs)


# Pixel size (in tiles) at which loading of vector features is assumed to be padded
_GEOMETRY_CHUNK_PIXELS = 128
# Limits on the (inline) vector features to analyze, to keep the cost in time and memory bounded
# (worst case about 1s).
_MAX_GEOMETRIES = 2000
_MAX_GEOMETRY_COORDINATES = 200_000
# The backend loads pixels in chunks with power of 2 sizes (starting at 64 pixels).
# Empirically (fleet jobs), the smallest loaded area is 128 pixels along each axis (64 pixel chunk + padding).
_MIN_CHUNK_PIXELS = 128
# Beyond this size, rounding up to a power of 2 is no longer assumed
_MAX_ROUNDED_CHUNK_PIXELS = 512


def _round_up_to_chunk(size: float) -> float:
    """Round a number of pixels along one axis up to a power of 2 (at least `_MIN_CHUNK_PIXELS`)."""
    if size > _MAX_ROUNDED_CHUNK_PIXELS:
        return size
    return float(max(_MIN_CHUNK_PIXELS, 2 ** math.ceil(math.log2(max(size, 1)))))


def _geometry_coverage_fraction(
    geometries: Any,
    spatial_extent: dict,
    native_sizes: Tuple[int, int],
    chunk_pixels: Optional[int] = None,
) -> Optional[float]:
    """
    Fraction of the bounding box `spatial_extent` that is actually loaded when the vector features are
    pushed down into the load parameters (e.g. from `aggregate_spatial`/`filter_spatial`):
    the area of the features, padded with half a chunk to account for the chunks (tiles) that are loaded as a whole.
    Can be slightly above 1 because of this padding.

    Only inline vector data is considered: returns None for e.g. a `DelayedVector` (external vector file,
    which should not be loaded here) or when there are too many features or coordinates.
    """
    import geopandas
    from openeo_driver.datacube import DriverVectorCube

    if chunk_pixels is None:
        chunk_pixels = _GEOMETRY_CHUNK_PIXELS
    try:
        if isinstance(geometries, DriverVectorCube):
            series = geopandas.GeoSeries(geometries.get_geometries(), crs=geometries.get_crs())
        elif isinstance(geometries, BaseGeometry):
            series = geopandas.GeoSeries([geometries], crs=4326)
        else:
            return None
        series = series[~(series.isna() | series.is_empty)]
        if len(series) <= 1:
            # A single feature: the spatial extent (its bounding box) is the best simple estimate
            return None
        if len(series) > _MAX_GEOMETRIES:
            _log.info(f"Not estimating coverage of vector features: too many features ({len(series)})")
            return None
        nr_coordinates = int(shapely.get_num_coordinates(numpy.asarray(series)).sum())
        if nr_coordinates > _MAX_GEOMETRY_COORDINATES:
            _log.info(f"Not estimating coverage of vector features: too many coordinates ({nr_coordinates})")
            return None

        extent_crs = pyproj.CRS.from_user_input(spatial_extent.get("crs") or "EPSG:4326")
        if series.crs != extent_crs:
            series = series.to_crs(extent_crs)

        west, south, east, north = (spatial_extent[k] for k in ("west", "south", "east", "north"))
        bbox_area = (east - west) * (north - south)
        if bbox_area <= 0:
            return None
        cell = max((east - west) / max(native_sizes[0], 1), (north - south) / max(native_sizes[1], 1))
        padding = 0.5 * chunk_pixels * cell
        geometries = numpy.asarray(series)
        if padding > 0:
            simplified = shapely.simplify(geometries, padding / 4, preserve_topology=True)
            geometries = shapely.buffer(simplified, padding, quad_segs=2)
        return shapely.union_all(geometries).area / bbox_area
    except Exception as e:
        _log.warning(f"Failed to estimate coverage of vector features: {e!r}")
        return None


def _target_grid_dimension_sizes(
    spatial_extent: dict, target_resolution: Union[float, Tuple, List], target_crs
) -> Optional[Tuple[int, int]]:
    """
    Number of pixels along x and y when (bbox of) the spatial extent is resampled
    to the given target resolution and CRS, or None when the target grid is not well-defined.
    """
    if isinstance(target_resolution, (int, float)):
        target_resolution = (target_resolution, target_resolution)
    if not target_resolution or len(target_resolution) < 1:
        return None
    x_res = float(target_resolution[0])
    y_res = float(target_resolution[1] if len(target_resolution) > 1 else target_resolution[0])
    if x_res <= 0 or y_res <= 0 or target_crs is None:
        # E.g. resample_spatial(resolution=0, projection=4326): native resolution in target CRS
        return None

    srs = spatial_extent.get("crs") or "EPSG:4326"

    if isinstance(target_crs, dict):
        target_crs = (target_crs.get("id") or {}).get("code") or pyproj.CRS.from_json_dict(target_crs).to_epsg()
    if isinstance(target_crs, str) and target_crs.upper().replace(":", "") in {"AUTO42001"}:
        west, south = spatial_extent["west"], spatial_extent["south"]
        east, north = spatial_extent["east"], spatial_extent["north"]
        target_crs = auto_utm_epsg_for_geometry(box(west, south, east, north), srs)
    target_epsg = pyproj.CRS.from_user_input(target_crs).to_epsg()
    if target_epsg is None:
        return None
    target_crs = f"EPSG:{target_epsg}"
    if pyproj.CRS.from_user_input(srs).to_epsg() != target_epsg:
        spatial_extent = reproject_bounding_box(spatial_extent, from_crs=srs, to_crs=target_crs)
    nx = math.ceil(abs(spatial_extent["east"] - spatial_extent["west"]) / x_res)
    ny = math.ceil(abs(spatial_extent["north"] - spatial_extent["south"]) / y_res)
    return nx, ny


def estimate_load_collection_pixels_from_stac(
    collection_id: str,
    load_params: LoadParameters,
    env: EvalEnv,
    time_budget: float = 10.0,
    dimension_size_cache: Optional[dict] = None,
) -> Tuple[Optional[float], Optional[dict]]:
    """
    Estimate the number of pixels a load_collection will load (pixels x temporal observations x bands),
    based on the STAC collection behind it (see `openeogeotrellis.stac.size_estimation`).

    The STAC estimate is at the highest (native) resolution. When a target resolution is known
    (e.g. from `resample_spatial`, in the target CRS or else the native CRS of the collection), resampling is assumed to happen at load time,
    so the spatial dimension sizes are computed on that target grid instead.
    The number of temporal observations is not affected by resampling.

    Note that the estimate is based on the bounding box of the spatial extent (not on aggregation geometries).

    :param dimension_size_cache: optional dict to reuse STAC estimates between `load_collection`s of the same job
        with the same collection, spatial and temporal extent.
    :return: tuple (estimated_pixels, error). Exactly one of them is None.
    """
    # Local import to avoid import time overhead and circularity issues
    from openeogeotrellis.layercatalog import _get_load_collection_pixel_params
    from openeogeotrellis.utils import get_extent_warning_message

    params = _get_load_collection_pixel_params(collection_id, load_params, env, strict=False)
    if isinstance(params, dict):
        return None, params
    spatial_extent = dict(params.load_params.spatial_extent)
    if isinstance(spatial_extent.get("crs"), int):
        spatial_extent["crs"] = f"EPSG:{spatial_extent['crs']}"
    if message := get_extent_warning_message(spatial_extent):
        return None, {"code": "InvalidExtent", "message": f"collection_id {collection_id!r}: {message}"}

    metadata = env.backend_implementation.catalog.get_collection_metadata(collection_id=collection_id)
    start, end = params.load_params.temporal_extent
    if start == end:
        # A single date (e.g. `["2026-03-20", "2026-03-20"]`) loads that whole day, so make the end exclusive
        end = (dateutil.parser.parse(end) + dt.timedelta(days=1)).isoformat()
    properties = params.load_params.properties
    cache_key = (
        collection_id,
        json.dumps(spatial_extent, sort_keys=True, default=str),
        start,
        end,
        json.dumps(properties, sort_keys=True, default=str),
    )
    if dimension_size_cache is not None and cache_key in dimension_size_cache:
        stac_estimate = dimension_size_cache[cache_key]
    else:
        stac_estimate = estimate_load_collection_dimension_sizes(
            metadata=metadata,
            spatial_extent=spatial_extent,
            temporal_extent=(start, end),
            time_budget=time_budget,
            properties=properties,
        )
        if dimension_size_cache is not None:
            dimension_size_cache[cache_key] = stac_estimate
    if stac_estimate is None:
        return None, {"code": "NoStacEstimate", "message": f"No STAC collection for {collection_id!r}"}
    if None in (stac_estimate.x, stac_estimate.y, stac_estimate.t):
        return None, {
            "code": "NoStacEstimate",
            "message": f"Incomplete STAC estimate for {collection_id!r}: {stac_estimate}",
        }

    nr_bands = params.nr_bands
    native_pixels = float(stac_estimate.x * stac_estimate.y * stac_estimate.t * nr_bands)
    x, y = stac_estimate.x, stac_estimate.y
    target_resolution = params.load_params.target_resolution
    target_crs = params.load_params.target_crs
    resampled = False
    if target_resolution is not None:
        # E.g. resample_spatial without projection: resample in the native CRS (preferably from the STAC items)
        target_crs = target_crs if target_crs is not None else (stac_estimate.crs or _native_crs(metadata))
        if target_sizes := _target_grid_dimension_sizes(spatial_extent, target_resolution, target_crs):
            x, y = target_sizes
            resampled = True
    coverage = _geometry_coverage_fraction(
        params.load_params.aggregate_spatial_geometries, spatial_extent, (stac_estimate.x, stac_estimate.y)
    )
    if coverage is None:
        x, y = _round_up_to_chunk(x), _round_up_to_chunk(y)
    estimated_pixels = float(x * y * (coverage if coverage is not None else 1.0) * stac_estimate.t * nr_bands)
    _log.info(
        f"load_stac/load_collection {collection_id!r}: {estimated_pixels=:.4g}"
        f" ({x=} {y=} t={stac_estimate.t} {nr_bands=} {resampled=} {coverage=} {target_resolution=} {target_crs=});"
        f" at highest resolution: {native_pixels=:.4g} (x={stac_estimate.x} y={stac_estimate.y})"
    )
    return estimated_pixels, None
