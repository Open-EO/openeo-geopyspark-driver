"""
STAC based estimation of the (native) dimension sizes of a data cube to load
(number of pixels along x and y, number of temporal observations),
based on `StacSizeEstimator` of the openEO Python client.

See `plans/1104-stac-based-cube-size-estimation.md`.
"""

from __future__ import annotations

from typing import Any, Hashable, Optional, Tuple

import attrs
from openeo.metadata._estimates import StacSizeEstimator, _bbox_to_wgs84, _RequestFailure, _SpatialGrid
from openeo.util import BBoxDict, normalize_crs_or_passthrough
from openeo.utils.caching import CACHE_MISS, BasicCache
from openeo_driver.util.caching import BoundedTtlCache
from openeo_driver.utils import smart_bool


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


# Size (in degrees) of the bounding box around the center of the spatial extent to estimate the temporal
# dimension size from: the number of observations at a single location, rather than the number of distinct
# acquisition days anywhere in a large extent (which would e.g. approach daily for Sentinel-2 over a continent).
TEMPORAL_PROBE_SIZE = 0.01


class _FilteringStacSizeEstimator(StacSizeEstimator):
    """`StacSizeEstimator` that applies a CQL2-JSON filter (e.g. `eo:cloud_cover`) to its item search probes."""

    def __init__(self, *args, cql2_filter: Optional[dict] = None, **kwargs):
        super().__init__(*args, **kwargs)
        self._cql2_filter = cql2_filter

    def _request_json(self, method: str, url: str, **kwargs) -> Optional[dict]:
        if method == "POST" and self._cql2_filter and isinstance(kwargs.get("json"), dict):
            kwargs["json"] = {**kwargs["json"], "filter": self._cql2_filter, "filter-lang": "cql2-json"}
        return super()._request_json(method, url, **kwargs)

    def estimate_temporal_dimension_size(self, *, bbox: BBoxDict, datetime=None, exclusive_end=None) -> Optional[int]:
        t = super().estimate_temporal_dimension_size(bbox=bbox, datetime=datetime, exclusive_end=exclusive_end)
        bounds = _bbox_to_wgs84(bbox)
        probe = self._probe(bounds, datetime) if bounds else None
        if t is not None and t < 2 and probe and len(probe.features) >= self.limit:
            # Full probe page within a single day: can not be extrapolated, so the actual size is unknown.
            return None
        return t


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


@attrs.frozen
class DimensionSizeEstimate:
    """Estimated sizes of the spatial and temporal dimensions (None when unknown)."""

    x: Optional[int] = None
    y: Optional[int] = None
    t: Optional[int] = None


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


def _grid_from_steps(metadata: dict) -> Optional[_SpatialGrid]:
    """Spatial grid from the `step` of the spatial dimensions of the collection metadata, if any."""
    dimensions = metadata.get("cube:dimensions") or {}
    x_step = (dimensions.get("x") or {}).get("step")
    y_step = (dimensions.get("y") or {}).get("step")
    crs = _native_crs(metadata)
    if all(isinstance(s, (int, float)) and not isinstance(s, bool) and s > 0 for s in [x_step, y_step]) and crs:
        return _SpatialGrid(x_resolution=x_step, y_resolution=y_step, crs=crs)
    return None


def cql2_filter_from_properties(metadata: dict, properties: Optional[dict]) -> Optional[dict]:
    """
    CQL2-JSON filter from the `properties` (property filter process graphs) of a `load_collection`,
    with the `property_filter_adaptations` of the collection (if any), or None when not possible.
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
        return None


def estimate_load_collection_dimension_sizes(
    *,
    metadata: dict,
    spatial_extent: dict,
    temporal_extent: Tuple[Optional[str], Optional[str]],
    time_budget: float = 5.0,
    cql2_filter: Optional[dict] = None,
) -> Optional[DimensionSizeEstimate]:
    """
    Estimate the native dimension sizes of a `load_collection` from the STAC collection behind it.
    The temporal dimension size is estimated as the number of observations around the center of the spatial extent.

    :param metadata: layer catalog metadata of the collection
    :param spatial_extent: bounding box (`west`, `south`, `east`, `north` and optional `crs`) to load
    :param temporal_extent: (normalized) temporal extent to load (end exclusive)
    :param time_budget: overall time budget (in seconds) of the STAC requests
    :param cql2_filter: CQL2-JSON filter (e.g. from the `load_collection` property filters) for the temporal estimate.
        When the filtered search fails, the temporal estimate is retried without filter (an upper limit).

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
    estimator = _FilteringStacSizeEstimator(url, time_budget=time_budget, cache=_request_cache)
    x, y = estimator.estimate_spatial_dimension_sizes(
        bbox=bbox, datetime=(start, end), fallback_grid=_grid_from_steps(metadata)
    ) or (None, None)
    data_source = (metadata.get("_vito") or {}).get("data_source") or {}
    if smart_bool(data_source.get("consider_as_singular_time_step", False)):
        t = 1
    else:
        # Separate estimators (with a shared time budget deadline): their probe caches are filter specific.
        t = None
        probe_bbox = _temporal_probe_bbox(bbox)
        for f in ([cql2_filter] if cql2_filter else []) + [None]:
            temporal_estimator = _FilteringStacSizeEstimator(
                url, time_budget=time_budget, cache=_request_cache, cql2_filter=f
            )
            temporal_estimator._deadline = estimator._deadline
            t = temporal_estimator.estimate_temporal_dimension_size(
                bbox=probe_bbox, datetime=(start, end), exclusive_end=end
            )
            if t is not None:
                break
    return DimensionSizeEstimate(x=x, y=y, t=t)
