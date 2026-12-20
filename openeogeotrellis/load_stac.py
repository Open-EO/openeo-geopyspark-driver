from __future__ import annotations

import datetime as dt
import logging
import time
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Union

import pystac
import pystac.stac_io
from geopyspark import LayerType
from openeo.util import TimingLogger
from openeo_driver.backend import LoadParameters
import openeo_driver.backend
from openeo_driver.datacube import DriverVectorCube
from openeo_driver.errors import (
    OpenEOApiException,
    ProcessParameterInvalidException,
)
from openeo_driver.users import User
from openeo_driver.util.geometry import BoundingBox, epsg_code_or_none
from openeo_driver.utils import EvalEnv

from openeogeotrellis.constants import EVAL_ENV_KEY
from openeo_driver.util.logging import DeveloperLogger
from openeogeotrellis.geopysparkcubemetadata import GeopysparkCubeMetadata
from openeogeotrellis.util.projection import is_utm_epsg_code, spans_multiple_utm_zones
from openeogeotrellis.utils import get_jvm, map_optional, normalize_temporal_extent, to_projected_polygons

# STAC source resolution / item collection construction
from openeogeotrellis.stac.extents import (
    SpatialFilteringGeometries,
    SpatioTemporalExtent,
    TemporalExtent,
    spatiotemporal_extent_from_load_params,
)
from openeogeotrellis.stac.exceptions import LoadStacException
from openeogeotrellis.stac.item_collection import construct_item_collection
from openeogeotrellis.stac.property_filter import PropertyFilterPGMap

# Per-item/per-asset analysis (projection metadata, band/pixel decisions)
from openeogeotrellis.stac.asset_table import (
    SAR_COMPUTED_BAND_NAMES,
    AssetTable,
    get_pixel_value_scaling_mode,
    build_asset_table,
)

# Target grid (EPSG/cellsize) selection
from openeogeotrellis.stac.target_grid import TargetGrid, select_target_grid

if TYPE_CHECKING:

    from openeogeotrellis.geopysparkdatacube import GeopysparkDataCube

logger = logging.getLogger(__name__)
_dev_log = DeveloperLogger(logger)

# Max STAC items sampled during metadata-only shard planning when a spatial extent is provided.
SHARD_PLANNING_STAC_MAX_ITEMS = 10


class NoDataAvailableException(OpenEOApiException):
    status_code = 400
    code = "NoDataAvailable"
    message = "There is no data available for the given extents."


@dataclass
class _LoadStacContext:
    """Context object containing all inputs needed to build a datacube."""
    pyramid_factory: Any
    projected_polygons: Any
    from_date: dt.datetime
    to_date: dt.datetime
    metadata_properties: Dict[str, Any]
    correlation_id: str
    data_cube_parameters: Any
    opensearch_client: Any
    single_level: bool
    items_found: bool
    allow_empty_cubes: bool
    extent: Any
    extent_crs: Any
    netcdf_with_time_dimension: bool
    requested_bbox: Optional[BoundingBox]
    metadata: GeopysparkCubeMetadata
    spatiotemporal_extent: SpatioTemporalExtent
    target_grid: TargetGrid
    url: str
    jvm: Any
    metadata_only: bool = False


def get_stac_item_collection_filename(*, pg_node_id: str) -> str:
    return f"stac-item-collection-{pg_node_id}.json"


def build_opensearch_features(*, asset_table: AssetTable, jvm: Any) -> Any:
    """Translate an `AssetTable` into a populated JVM FixedFeaturesOpenSearchClient."""
    opensearch_client = jvm.org.openeo.geotrellis.file.FixedFeaturesOpenSearchClient()

    for item in asset_table.items:
        builder = (
            jvm.org.openeo.opensearch.OpenSearchResponses.featureBuilder()
            .withId(item.item_id)
            .withCollectionId(item.collection_id)
            .withNominalDate(item.nominal_date)
        )

        for link in item.links:
            if link.data_type is not None:
                if link.nodata is not None:
                    builder = builder.addLink(
                        link.href,  # scala arg `href: String`
                        link.asset_id,  # scala arg `title: String`
                        link.pixel_value_scale,  # scala arg `pixelValueScale: Double`
                        link.pixel_value_offset,  # scala arg `pixelValueOffset: Double`
                        link.band_names,  # scala arg `bandNames: java.util.List[String]`
                        link.data_type,
                        link.nodata,
                    )
                else:
                    builder = builder.addLink(
                        link.href,
                        link.asset_id,
                        link.pixel_value_scale,
                        link.pixel_value_offset,
                        link.band_names,
                        link.data_type,
                    )
            else:
                builder = builder.addLink(
                    link.href,
                    link.asset_id,
                    link.pixel_value_scale,
                    link.pixel_value_offset,
                    link.band_names,
                )

        for metadata_link in item.metadata_links:
            builder = builder.addLink(metadata_link.href, metadata_link.asset_id, metadata_link.band_names)

        if item.crs_epsg:
            builder = builder.withCRS(f"EPSG:{item.crs_epsg}")
        if item.raster_extent:
            builder = builder.withRasterExtent(*item.raster_extent)
        if item.resolution is not None:
            builder = builder.withResolution(float(item.resolution))
        if item.bbox_wsen:
            builder = builder.withBBox(*item.bbox_wsen)
        if item.geometry_wkt is not None:
            builder = builder.withGeometryFromWkt(item.geometry_wkt)
        if item.self_url:
            builder = builder.withSelfUrl(item.self_url)

        logger.debug(f"opensearch.addFeature {item.item_id=}")
        opensearch_client.addFeature(builder.build())

    return opensearch_client


def build_pyramid_factory(
    *,
    netcdf_with_time_dimension: bool,
    opensearch_client: Any,
    opensearch_link_titles_map: Dict[str, str],
    source_band_names: List[str],
    requested_band_names: List[str],
    asset_band_names: Optional[List[str]],
    cell_width: float,
    cell_height: float,
    url: str,
    env: EvalEnv,
    jvm: Any,
) -> Any:
    """
    Build and return the JVM PyramidFactory (or NetCDFCollection) for the datacube.

    For NetCDF collections with an embedded time dimension a NetCDFCollection class
    reference is returned.  For all other cases a fully initialised PyramidFactory
    instance is returned.
    """
    if netcdf_with_time_dimension:
        # TODO: avoid `asset_band_names` as it is ill-defined here (outside its original for-loop scoped life cycle)
        if asset_band_names:  # When no products are found, asset_band_names is None
            sorted_bands_from_catalog = sorted(asset_band_names)
            if requested_band_names != sorted_bands_from_catalog:
                # TODO: Pass band_names to NetCDFCollection, just like PyramidFactory.
                logger.warning(
                    f"load_stac: Band order should be alphabetical for NetCDF STAC-catalog with a time dimension. "
                    f"Was {requested_band_names}, but should be {sorted_bands_from_catalog} instead.",
                )
        logger.debug("Creating NetCDFCollection pyramid factory")
        return jvm.org.openeo.geotrellis.layers.NetCDFCollection
    else:
        opensearch_link_titles = [opensearch_link_titles_map.get(b, b) for b in source_band_names]
        logger.debug(f"Creating PyramidFactory for {len(opensearch_link_titles)} band(s): {opensearch_link_titles}")
        logger.debug(f"{opensearch_link_titles=} (from {source_band_names=} and {opensearch_link_titles_map=})")
        max_soft_errors_ratio = env.get(EVAL_ENV_KEY.MAX_SOFT_ERRORS_RATIO, 0.0)
        return jvm.org.openeo.geotrellis.file.PyramidFactory(
            opensearch_client,
            url,  # openSearchCollectionId, not important
            opensearch_link_titles,  # openSearchLinkTitles
            None,  # rootPath, not important
            # TODO how does this work? Specifying a cell size without any reference to the corresponding CRS?
            jvm.geotrellis.raster.CellSize(float(cell_width), float(cell_height)),  # maxSpatialResolution
            False,  # experimental
            max_soft_errors_ratio,
        )


def _sar_backscatter_computed_band_names(load_params: LoadParameters) -> List[str]:
    """Bands computed by the JVM sar_backscatter (v3) implementation rather than loaded from an asset."""
    args = load_params.sar_backscatter
    if args is None:
        return []
    # TODO: `contributing_area` is not supported by the JVM implementation
    return [band for band in SAR_COMPUTED_BAND_NAMES if getattr(args, band, False)]


def _prepare_context(
    url: str,
    *,
    load_params: LoadParameters,
    env: EvalEnv,
    layer_properties: Optional[PropertyFilterPGMap] = None,
    batch_jobs: Optional[openeo_driver.backend.BatchJobs] = None,
    normalized_band_selection: Optional[List[str]] = None,
    stac_io: Optional[pystac.stac_io.StacIO] = None,
    feature_flags: Optional[Dict[str, Any]] = None,
    data_cube_parameters: Optional[Any] = None,
    serialize_item_collection: bool = True,
    pg_node_id: Optional[str] = None,
) -> _LoadStacContext:
    """
    Prepare all metadata and inputs needed to build/load a datacube from raster files.

    :param normalized_band_selection: (Optional) list of normalized band names
        of the bands selected by the user or, as fallback, defined in the openEO collection metadata.
        Intended for openEO `load_collection` use cases, where:
        - openEO collection metadata only exposes a subset of all bands in the STAC collection
        - user is allowed to use band name aliases/variants defined in openEO collection metadata,
          like "eo:common_name" (from STAC EO extension)
          and "aliases" (non-standardized openeo-geopyspark-driver feature).
          `normalized_band_selection` must contain the standard band names after resolving these aliases.
    """
    from openeogeotrellis import datacube_parameters

    # Feature flags: merge global (e.g. from layer catalog info) and user-provided (higher precedence)
    feature_flags = {**(feature_flags or {}), **load_params.get("featureflags", {})}

    _dev_log.info(f"load_stac with {url=} {load_params=} {feature_flags=}")

    # Collect some  feature flags
    allow_empty_cubes = feature_flags.get("allow_empty_cube", env.get(EVAL_ENV_KEY.ALLOW_EMPTY_CUBES, False))
    pixel_value_scaling_mode = get_pixel_value_scaling_mode(feature_flags=feature_flags, url=url)

    if use_raw_asset_href := feature_flags.get("use_raw_asset_href", False):
        logger.warning(f"Usage of feature flag {use_raw_asset_href=}, which is not recommended")

    # Merge property filters from layer catalog and user-provided load_params (with precedence to load_params)
    property_filter_pg_map: PropertyFilterPGMap = {
        **(layer_properties or {}),
        **(load_params.properties or {}),
    }

    user: Optional[User] = env.get("user")

    requested_bbox = BoundingBox.from_dict_or_none(load_params.spatial_extent, default_crs="EPSG:4326")
    requested_temporal_extent = TemporalExtent.from_load_param_extent(load_params.temporal_extent)

    # TODO normalize_temporal_extent replaces 'None' with "2000-01-01", which is not a good fallback date.
    from_date, until_date = map(dt.datetime.fromisoformat, normalize_temporal_extent(load_params.temporal_extent))
    to_date = (
        dt.datetime.combine(until_date, dt.time.max, until_date.tzinfo)
        if from_date == until_date
        else until_date - dt.timedelta(milliseconds=1)
    )
    spatiotemporal_extent = spatiotemporal_extent_from_load_params(
        spatial_extent=load_params.spatial_extent,
        temporal_extent=load_params.temporal_extent,
    )
    spatial_filtering_geometries = SpatialFilteringGeometries(geometries=load_params.aggregate_spatial_geometries)

    # Band selection: subset of bands to load from STAC assets.
    # Prefer `normalized_band_selection` (if available) over raw `load_params.bands`
    # as the former is result of resolving aliases/common_name to standard/expected band names.
    band_selection: Union[List[str], None] = normalized_band_selection or load_params.bands
    # Computed `sar_backscatter` bands are requested like normal bands; the asset table attaches them to an annotation asset.
    sar_computed_band_names = _sar_backscatter_computed_band_names(load_params)
    if sar_computed_band_names:
        band_selection = (band_selection or []) + [b for b in sar_computed_band_names if b not in (band_selection or [])]
    logger.debug(f"{band_selection=} (from {normalized_band_selection=} and {load_params.bands=})")

    collected_link_band_names = set()

    shard = env.get(EVAL_ENV_KEY.SHARD)
    metadata_only = bool(shard and shard.metadata_only)
    single_level = env.get(EVAL_ENV_KEY.PYRAMID_LEVELS, "all") != "all"

    try:
        # `available_band_names`: all bands that were detected in STAC metadata,
        #       mainly to be used as fallback band listing when no user-specified band selection was made,
        #       and bit of validation too where appropriate.
        stac_start = time.perf_counter()
        planning_max_items = (
            SHARD_PLANNING_STAC_MAX_ITEMS if (metadata_only and single_level and requested_bbox is not None) else None
        )
        with TimingLogger(title=f"construct_item_collection({url=})", logger=_dev_log.info):
            stac_source = construct_item_collection(
                url=url,
                spatiotemporal_extent=spatiotemporal_extent,
                property_filter_pg_map=property_filter_pg_map,
                batch_jobs=batch_jobs,
                env=env,
                feature_flags=feature_flags,
                stac_io=stac_io,
                user=user,
                spatial_filtering_geometries=spatial_filtering_geometries,
                max_items=planning_max_items,
            )
            item_collection = stac_source.item_collection
            if (
                planning_max_items is not None
                and item_collection.truncated
                and not item_collection.items
                and property_filter_pg_map
            ):
                _dev_log.info(
                    f"Shard planning sample of {planning_max_items} items for {url=} yielded 0 items "
                    "after property filtering; retrying without sample cap"
                )
                stac_source = construct_item_collection(
                    url=url,
                    spatiotemporal_extent=spatiotemporal_extent,
                    property_filter_pg_map=property_filter_pg_map,
                    batch_jobs=batch_jobs,
                    env=env,
                    feature_flags=feature_flags,
                    stac_io=stac_io,
                    user=user,
                    spatial_filtering_geometries=spatial_filtering_geometries,
                )
                item_collection = stac_source.item_collection
            collection_summary = stac_source.collection_summary
            available_band_names = stac_source.band_names
            netcdf_with_time_dimension = stac_source.netcdf_with_time_dimension

        stac_elapsed = time.perf_counter() - stac_start
        items_found = len(item_collection.items) > 0
        logger.info(f"load_stac: retrieved {len(item_collection.items)} STAC item(s) from {url} in {stac_elapsed:.2f}s")
        if not allow_empty_cubes and not items_found:
            raise NoDataAvailableException(message=f"No data available with load_stac of {url=} ({pg_node_id})")

        if (
            not metadata_only
            and serialize_item_collection
            and pg_node_id
            and (job_dir := env.get(EVAL_ENV_KEY.JOB_DIR))
        ):
            item_collection_path = Path(job_dir) / get_stac_item_collection_filename(pg_node_id=pg_node_id)
            item_collection.to_file(path=item_collection_path)

        # The JVM sar_backscatter (v3) implementation recognizes Sentinel-1 GRD items through
        # their product/calibration/noise annotation assets, which are not band assets and must be passed explicitly.
        include_sar_annotation_assets = load_params.sar_backscatter is not None

        asset_table: AssetTable = build_asset_table(
            item_collection=item_collection,
            band_selection=band_selection,
            available_band_names=available_band_names,
            spatiotemporal_extent=spatiotemporal_extent,
            pixel_value_scaling_mode=pixel_value_scaling_mode,
            use_raw_asset_href=use_raw_asset_href,
            feature_flags=feature_flags,
            include_sar_annotation_assets=include_sar_annotation_assets,
        )
        resolution_tracker = asset_table.resolution_tracker
        observed_epsgs = asset_table.observed_epsgs
        stac_bbox = asset_table.stac_bbox
        asset_band_names = asset_table.asset_band_names
        collected_link_band_names = asset_table.collected_link_band_names

        jvm = get_jvm()
        if metadata_only and single_level and not netcdf_with_time_dimension:
            opensearch_client = None
        else:
            opensearch_client = build_opensearch_features(asset_table=asset_table, jvm=jvm)
    except OpenEOApiException:
        raise
    except Exception as e:
        raise LoadStacException(url=url, info=repr(e)) from e

    target_bbox = requested_bbox or stac_bbox

    if not target_bbox:
        raise ProcessParameterInvalidException(
            process="load_stac",
            parameter="spatial_extent",
            reason=f"Unable to derive a spatial extent from provided STAC metadata: {url}, "
            f"please provide a spatial extent.",
        )

    # Adapt the plain `collection_summary` dict returned by `construct_item_collection`
    # into a `GeopysparkCubeMetadata`.
    metadata = GeopysparkCubeMetadata(metadata=collection_summary)

    if "x" not in metadata.dimension_names():
        metadata = metadata.add_spatial_dimension(name="x", extent=[])
    if "y" not in metadata.dimension_names():
        metadata = metadata.add_spatial_dimension(name="y", extent=[])

    item_collection_temporal_extent = item_collection.get_temporal_extent()
    metadata_temporal_extent = (
        map_optional(dt.datetime.isoformat, requested_temporal_extent.from_date or item_collection_temporal_extent[0]),
        map_optional(dt.datetime.isoformat, requested_temporal_extent.to_date or item_collection_temporal_extent[1]),
    )
    logger.debug(f"_prepare_context {url=} {metadata_temporal_extent=}")
    metadata = metadata.with_temporal_extent(
        temporal_extent=metadata_temporal_extent,
        allow_adding_dimension=True,
    )

    fallback_band_names: List[str] = available_band_names.copy()
    if extra_fallback := sorted(b for b in collected_link_band_names if b not in available_band_names):
        # TODO: possible to eliminate need for this?
        logger.debug(f"Adding {extra_fallback=} to {available_band_names=}")
        fallback_band_names = available_band_names + extra_fallback
    # Source band names: normalized/standardized band names to be included in the cube,
    #   with naming as defined in openEO collection metadata or extracted from STAC metadata
    source_band_names: List[str] = normalized_band_selection or load_params.bands or fallback_band_names
    # Target band names: possibly contains user-picked aliases, expected as band names in resulting cube
    target_band_names: List[str] = load_params.bands or normalized_band_selection or fallback_band_names
    if missing_computed := [b for b in sar_computed_band_names if b not in source_band_names]:
        source_band_names = source_band_names + missing_computed
        target_band_names = target_band_names + missing_computed
    logger.debug(
        f"{source_band_names=} {target_band_names=} from {load_params.bands=} {normalized_band_selection=} {fallback_band_names=}"
    )
    if not target_band_names:
        raise OpenEOApiException(
            status_code=400,
            code="UndefinedBandSelection",
            message="Unable to determine bands in load_stac. Consider specifying bands explicitly.",
        )
    metadata = metadata.with_new_band_names(target_band_names)

    # TODO: calling this "requested" is misleading, as requested "bands" might be empty, while this variable is non-empty.
    #       Just reuse "target_band_names" here directly?
    requested_band_names = metadata.band_names

    shard_epsg = shard.epsg if shard is not None else None
    if shard_epsg is None and metadata_only and item_collection.truncated and spans_multiple_utm_zones(target_bbox):
        global_extent = env.get(EVAL_ENV_KEY.GLOBAL_EXTENT)
        global_epsg = epsg_code_or_none(global_extent.crs) if global_extent is not None else None
        shard_epsg = global_epsg if is_utm_epsg_code(global_epsg) else target_bbox.best_utm()

    target_grid = select_target_grid(
        resolution_tracker=resolution_tracker,
        observed_epsgs=observed_epsgs,
        source_band_names=source_band_names,
        target_bbox=target_bbox,
        feature_flags=feature_flags,
        load_params=load_params,
        shard_epsg=shard_epsg,
    )

    pyramid_factory = build_pyramid_factory(
        netcdf_with_time_dimension=netcdf_with_time_dimension,
        opensearch_client=opensearch_client,
        opensearch_link_titles_map=asset_table.opensearch_link_titles_map,
        source_band_names=source_band_names,
        requested_band_names=requested_band_names,
        asset_band_names=asset_band_names,
        cell_width=target_grid.cell_width,
        cell_height=target_grid.cell_height,
        url=url,
        env=env,
        jvm=jvm,
    )

    extent = jvm.geotrellis.vector.Extent(*map(float, target_bbox.as_wsen_tuple()))
    extent_crs = target_bbox.crs

    geometries = load_params.aggregate_spatial_geometries
    if isinstance(geometries, DriverVectorCube) and geometries.geometry_count() == 0:
        geometries = None

    if not geometries:
        projected_polygons = jvm.org.openeo.geotrellis.ProjectedPolygons.fromExtent(extent, extent_crs)
    else:
        projected_polygons = to_projected_polygons(jvm, geometries, crs=extent_crs, buffer_points=True)

    projected_polygons = getattr(getattr(jvm.org.openeo.geotrellis, "ProjectedPolygons$"), "MODULE$").reproject(
        projected_polygons, target_grid.epsg
    )

    metadata_properties = {}
    correlation_id = env.get(EVAL_ENV_KEY.CORRELATION_ID, "")

    if data_cube_parameters is not None:
        single_level = env.get(EVAL_ENV_KEY.PYRAMID_LEVELS, "all") != "all"
    else:
        data_cube_parameters, single_level = datacube_parameters.create(load_params=load_params, env=env, jvm=jvm)
    getattr(data_cube_parameters, "layoutScheme_$eq")("FloatingLayoutScheme")

    tilesize = feature_flags.get("tilesize", None)
    if tilesize:
        getattr(data_cube_parameters, "tileSize_$eq")(tilesize)

    return _LoadStacContext(
        pyramid_factory=pyramid_factory,
        projected_polygons=projected_polygons,
        from_date=from_date,
        to_date=to_date,
        metadata_properties=metadata_properties,
        correlation_id=correlation_id,
        data_cube_parameters=data_cube_parameters,
        opensearch_client=opensearch_client,
        single_level=single_level,
        items_found=items_found,
        allow_empty_cubes=allow_empty_cubes,
        extent=extent,
        extent_crs=extent_crs,
        netcdf_with_time_dimension=netcdf_with_time_dimension,
        requested_bbox=requested_bbox,
        metadata=metadata,
        spatiotemporal_extent=spatiotemporal_extent,
        target_grid=target_grid,
        url=url,
        jvm=jvm,
        metadata_only=metadata_only,
    )


def _build_datacube(context: _LoadStacContext) -> "GeopysparkDataCube":
    """
    Build the raster pyramid using (heavy) raster loading operations.
    This function performs the actual calls to the PyramidFactory to load raster files.
    """
    from geopyspark import Pyramid, TiledRasterLayer

    from openeogeotrellis.geopysparkdatacube import GeopysparkDataCube

    # Unpack context
    pyramid_factory = context.pyramid_factory
    projected_polygons = context.projected_polygons
    from_date = context.from_date
    to_date = context.to_date
    metadata_properties = context.metadata_properties
    correlation_id = context.correlation_id
    data_cube_parameters = context.data_cube_parameters
    opensearch_client = context.opensearch_client
    single_level = context.single_level
    items_found = context.items_found
    allow_empty_cubes = context.allow_empty_cubes
    extent = context.extent
    extent_crs = context.extent_crs
    netcdf_with_time_dimension = context.netcdf_with_time_dimension
    requested_bbox = context.requested_bbox
    metadata = context.metadata
    spatiotemporal_extent = context.spatiotemporal_extent
    url = context.url
    jvm = context.jvm

    try:
        if netcdf_with_time_dimension:
            logger.debug("_build_datacube: calling NetCDFCollection.datacube_seq")
            pyramid = pyramid_factory.datacube_seq(
                projected_polygons,
                from_date.isoformat(),
                to_date.isoformat(),
                metadata_properties,
                correlation_id,
                data_cube_parameters,
                opensearch_client,
            )
        elif single_level:
            if context.metadata_only or (not items_found and allow_empty_cubes):
                logger.debug("_build_datacube: calling PyramidFactory.empty_datacube_seq")
                pyramid = pyramid_factory.empty_datacube_seq(
                    projected_polygons,
                    from_date.isoformat(),
                    to_date.isoformat(),
                    data_cube_parameters,
                )
            else:
                logger.debug("_build_datacube: calling PyramidFactory.datacube_seq")
                pyramid = pyramid_factory.datacube_seq(
                    projected_polygons,
                    from_date.isoformat(),
                    to_date.isoformat(),
                    metadata_properties,
                    correlation_id,
                    data_cube_parameters,
                )
        else:
            if requested_bbox:
                extent = jvm.geotrellis.vector.Extent(*map(float, requested_bbox.as_wsen_tuple()))
                extent_crs = requested_bbox.crs
            else:
                extent = jvm.geotrellis.vector.Extent(-180.0, -90.0, 180.0, 90.0)
                extent_crs = "EPSG:4326"

            if not items_found and allow_empty_cubes:
                logger.debug("_build_datacube: calling PyramidFactory.empty_pyramid_seq")
                pyramid = pyramid_factory.empty_pyramid_seq(
                    extent, extent_crs, from_date.isoformat(), to_date.isoformat()
                )
            else:
                logger.debug("_build_datacube: calling PyramidFactory.pyramid_seq")
                pyramid = pyramid_factory.pyramid_seq(
                    extent, extent_crs, from_date.isoformat(), to_date.isoformat(), metadata_properties, correlation_id
                )
        logger.debug(f"load_stac: _build_datacube: done {context.url}")
    except Exception as e:
        raise OpenEOApiException(
            message=f"load_stac: Error when constructing datacube from {url}: {e}",
            status_code=500,
        ) from e

    if not spatiotemporal_extent.temporal_extent.is_unbounded():
        metadata = metadata.filter_temporal(*spatiotemporal_extent.temporal_extent.isoformat())

    metadata = metadata.filter_bbox(
        west=extent.xmin(),
        south=extent.ymin(),
        east=extent.xmax(),
        north=extent.ymax(),
        crs=extent_crs,
    )

    temporal_tiled_raster_layer = jvm.geopyspark.geotrellis.TemporalTiledRasterLayer
    option = jvm.scala.Option

    # noinspection PyProtectedMember
    levels = {
        pyramid.apply(index)._1(): TiledRasterLayer(
            LayerType.SPACETIME,
            temporal_tiled_raster_layer(option.apply(pyramid.apply(index)._1()), pyramid.apply(index)._2()),
        )
        for index in range(0, pyramid.size())
    }

    return GeopysparkDataCube(pyramid=Pyramid(levels), metadata=metadata)


def load_stac(
    url: str,
    *,
    load_params: LoadParameters,
    env: EvalEnv,
    layer_properties: Optional[PropertyFilterPGMap] = None,
    batch_jobs: Optional[openeo_driver.backend.BatchJobs] = None,
    normalized_band_selection: Optional[List[str]] = None,
    stac_io: Optional[pystac.stac_io.StacIO] = None,
    feature_flags: Optional[Dict[str, Any]] = None,
    data_cube_parameters: Optional[Any] = None,
    pg_node_id: Optional[str] = None,
) -> "GeopysparkDataCube":
    """

    :param normalized_band_selection: (Optional) list of normalized band names
        of the bands selected by the user or, as fallback, defined in the openEO collection metadata.
        Intended for openEO `load_collection` use cases, where:
        - openEO collection metadata only exposes a subset of all bands in the STAC collection
        - user is allowed to use band name aliases/variants defined in openEO collection metadata,
          like "eo:common_name" (from STAC EO extension)
          and "aliases" (non-standardized openeo-geopyspark-driver feature).
          `normalized_band_selection` must contain the standard band names after resolving these aliases.
    """
    context = _prepare_context(
        url=url,
        load_params=load_params,
        env=env,
        layer_properties=layer_properties,
        batch_jobs=batch_jobs,
        normalized_band_selection=normalized_band_selection,
        stac_io=stac_io,
        feature_flags=feature_flags,
        data_cube_parameters=data_cube_parameters,
        pg_node_id=pg_node_id,
    )
    return _build_datacube(context)
