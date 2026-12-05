# Plan: integrate STAC based cube size estimation (python client #827 work) in the geopyspark driver (#1104)

## Current state in the driver

All size estimation funnels through `openeogeotrellis/layercatalog.py`:

- `_get_load_collection_pixel_params()` (~L1269): derives inputs
  - temporal: `GeoPySparkLayerCatalog.estimate_number_of_temporal_observations()` (~L973):
    `interval / cube:dimensions.t.step` (default `P10D`!), or 1 with `consider_as_singular_time_step`.
    This is the weakest part (e.g. S2 is ~2-3 days revisit, not 10).
  - spatial: average of per-band `gsd` (meters, Auto42001) reprojected to native CRS cell size,
    with permissive fallback `max_gsd`/50 km (or error with `strict=True`).
  - bands: `len(load_params.bands)`.
- `estimate_datacube_pixels()` (~L1506): bbox / cell size x t x bands, plus
  `resample_spatial` target resolution override, sync 20000x20000 check, extent sanity checks,
  and `aggregate_spatial` geometry-area refinement above threshold.

Consumers:
1. **Extent check** (block too large requests): `extra_validation_load_collection()` → `is_layer_too_large()`,
   called from `GeoPySparkLayerCatalog.load_collection()` (`do_extent_check`, sync → `ProcessGraphComplexityException`)
   and `GpsProcessing.extra_validation()` (`/validation`). Thresholds `1e11` / `1e10` (SentinelHub) or env override.
2. **Dynamic job options**: job option tuning (`openeogeotrellis/job_option_tuning.py`, `JobProfile`, configured
   with `GpsBackendConfig.job_option_tuners`) via `GpsProcessing.calculate_estimated_input_pixel(strict=True)`
   vs `SmallJobCriteria.max_estimated_input_pixel`,
   restricted to whitelisted `SmallJobCriteria.included_collections` because estimates are unreliable.
3. Not in scope: `GeopysparkDataCube.calculate_layer_size_in_pixels()` (works on the actually loaded layer, not an estimate).
4. Not covered at all today: `load_stac` sources.

## What the client branch offers (`openeo/metadata/_estimates.py`)

`StacSizeEstimator(collection_url)` with
- `estimate_spatial_dimension_sizes(bbox=, datetime=, fallback_grid=) -> (nx, ny) | None`
  (actual item `proj:transform` grid → dimension `step` → restricted `gsd`),
- `estimate_temporal_dimension_size(bbox=, datetime=) -> int | None` (distinct days, extrapolated from one probe page),
- one `POST /search` probe shared by both, 2 s request timeout, 5 s budget, all errors contained (→ `None`).

These methods take plain inputs (bbox dict, interval), so they are usable without client `CubeMetadata`.
The `CubeMetadata` wiring (`with_estimated_dimension_sizes`, `_EstimatedSize`) is client-only and not needed in the driver.

## Phase 0: alignment in the python client

Private module is no concern (we develop both packages), so align the client side as needed:
- Done: injectable request cache (`StacSizeEstimator(..., cache=...)`, implementing `openeo.utils.caching.BasicCache`).
  The process-wide default (unbounded, failures cached forever) is fine for a notebook, not for a long-running web app:
  the driver passes a `BoundedTtlCache` (`openeo_driver.util.caching`), so cached failures expire too.
- Keep timeout/budget/session configurable (already the case) so the driver can tune them per use case.
- Possibly expose richer results (which grid source was used: item/step/gsd; whether temporal was extrapolated),
  useful for driver logging/decisions (e.g. only trust `item` grids for small-job detection).
- Release, then bump `openeo>=...` in `setup.py` of the driver.

## Phase 1: driver plumbing + shadow mode (no behavior change) ✅ (shadow at batch job start only)

- New module `openeogeotrellis/stac/size_estimation.py`, next to the existing STAC decision logic
  (`stac/extents.py`, `stac/projection.py`, `stac/target_grid.py`, ...), keeping `layercatalog.py` from growing further:
  - `get_stac_collection_url(metadata) -> Optional[str]`, first http(s) match of:
    1. `_vito.data_source.url` when `_vito.data_source.type == "stac"`,
    2. `derived_from` link in collection `links` (same source the client uses → consistent client/server numbers).
    None for `merged_by_common_name`/`virtual:*` and SentinelHub without STAC link → fallback.
    (Explicit override like `_vito.data_source.size_estimation_stac_url`: not added yet, only if needed.)
  - `estimate_load_collection_dimension_sizes(metadata, spatial_extent, temporal_extent, time_budget)
    -> Optional[DimensionSizeEstimate(x, y, t)]`, with fallback grid from `cube:dimensions` x/y `step`
    and `t=1` for `consider_as_singular_time_step` collections.
  - Process-wide `_StacRequestCache` (implements `openeo.utils.caching.BasicCache`, injected in `StacSizeEstimator`):
    two `BoundedTtlCache`s, successes kept 1h, `_RequestFailure` markers only 5min.
- Config in `GpsBackendConfig` (`openeogeotrellis/config/config.py`):
  `stac_size_estimation: str = "off"` (`"off"` | `"shadow"`, `"on"` comes in Phase 2)
  and `stac_size_estimation_time_budget: float = 2.0`.
- `layercatalog.compare_load_collection_size_estimates()`: reuses `_get_load_collection_pixel_params()`
  (normalized spatial/temporal extent, nr of bands) and returns legacy (pixels, t) and STAC (url, x, y, t, pixels).
- Shadow hook `GpsBatchJobs._shadow_stac_size_estimation()` in `_start_job`, right after the (shared, lazy) dry run,
  independent of user performance options: logs `STAC size estimation shadow mode: {json}` per `load_collection`.
  Fully guarded: failures only log a warning.
  (Hooking into `JobProfile._check_small_job` was avoided: pixels are only estimated there after the other
  small-job checks pass, which would give sparse data.)
- Not (yet) done:
  - shadow mode in sync requests / `extra_validation` (latency on every request),
  - request-scoped memoization of estimates (process-wide request cache covers the STAC side),
  - running shadow estimation in a background thread to avoid job start latency (bounded by the time budget).
- Caveats of the comparison: STAC estimate is at native resolution (no `resample_*` target resolution)
  and bbox based (no `aggregate_spatial` geometries), unlike the legacy estimate.

## Phase 2: use STAC estimates in the pixel computation (`on` mode)

Restructure `estimate_datacube_pixels()` around explicit dimension sizes instead of `bbox / cell size`:
- `nt`: STAC temporal estimate if available, else current `estimate_number_of_temporal_observations()`.
  Keep `consider_as_singular_time_step` → 1 as override.
- `nx, ny`: STAC spatial estimate (native grid) if available, else current gsd/cell-size path.
  Note: client uses the finest asset grid; that matches the driver better than the current per-band
  average gsd, since the driver loads mixed-resolution bands on a single (finest) grid.
- Keep in the driver: `resample_spatial` target resolution/CRS override (recompute nx, ny on target grid),
  `aggregate_spatial` geometry-area refinement (scale nx*ny by geometry/bbox area ratio),
  sync 20000x20000 check, extent sanity/UTM range checks.
- Probe ignores `properties` filters (e.g. `eo:cloud_cover`) → over-estimate of `nt`: acceptable for upper-limit checks.

## Phase 3: switch consumers, lowest risk first

1. **Small-job detection** (`JobProfile` in `openeogeotrellis/job_option_tuning.py`, `SmallJobCriteria` in `openeogeotrellis/config/job_option_tuning.py`): failure → `None` → "not small", so safe.
   Optionally relax/replace the `SmallJobCriteria.included_collections` whitelist with "STAC estimate available with item grid".
   Latency is added at job start (web app); bounded by budget + cache.
2. **Extent check** (sync + batch `do_extent_check`): false positives block users, so only switch after shadow data
   shows the new estimate is not systematically higher than the old one near the thresholds
   (old temporal default P10D under-estimates dense collections → thresholds may need re-tuning).
   Added latency on every sync request: consider a smaller budget (e.g. 2-3 s) for this path.
3. **`load_stac` sources**: new coverage; `url` argument is directly the STAC collection URL
   (only for collection URLs with a `/search`-capable API; static catalogs → no estimate, as today).
   Extend `calculate_estimated_input_pixel()`/`extra_validation()` to also iterate `load_stac` source constraints.

## Testing

- Unit tests with `requests_mock` against minimal STAC collection/root/search fixtures (reuse `tests/data/stac/` style),
  clearing the estimator request cache between tests (fixture).
- Existing tests in `tests/test_layercatalog.py`, `tests/test_backend.py` (`test_calculate_estimated_input_pixel_*`,
  small job tests) must keep passing in `off` mode; add parametrized variants for `on` mode.
- Make sure no test triggers real network calls (STAC URLs in test catalogs!): default `off` in test config,
  or block unmocked requests.

## Open questions

- Whether the driver should rather get a thin "estimate service"
  shared with other backends (openeo-python-driver?) instead of calling the client directly.
- Trust model: should the driver only use item-grid based spatial estimates (not `gsd`) for decisions?
- Threshold re-tuning for `LARGE_LAYER_THRESHOLD_IN_PIXELS(_SENTINELHUB)` once shadow data is available.
- Network access from batch job drivers (extent check in batch) to the STAC APIs: allowed everywhere?
