import argparse
import datetime as dt
import gzip
import json
import logging
import math
import sys
import zipfile
from copy import deepcopy, copy
from functools import lru_cache
from typing import TYPE_CHECKING, Dict, Iterable, List, NamedTuple, Optional, Tuple, Union
from pathlib import Path
from urllib.parse import urlparse

import dateutil.parser
import geopyspark
import py4j.protocol
import pyproj
import pytz
import flask

from openeo.metadata import Band
from openeo.util import TimingLogger, deep_get, str_truncate
from openeo_driver import filter_properties
from openeo_driver.backend import CollectionCatalog, LoadParameters, QueryablesListing
from openeo_driver.datacube import DriverVectorCube
from openeo_driver.delayed_vector import DelayedVector
from openeo_driver.datastructs import SarBackscatterArgs
from openeo_driver.errors import OpenEOApiException, InternalException, ProcessGraphComplexityException
from openeo_driver.filter_properties import extract_literal_match
from openeo_driver.util.geometry import reproject_bounding_box
from openeo_driver.util.utm import auto_utm_epsg_for_geometry
from openeo_driver.utils import read_json, EvalEnv, WhiteListEvalEnv, smart_bool
from shapely.geometry import box
from shapely.geometry.base import BaseGeometry

from openeogeotrellis import sentinel_hub, datacube_parameters
from openeogeotrellis.catalog.enrich import enrich_catalog_metadata
from openeogeotrellis._backend import post_dry_run
import openeogeotrellis.collections.s1backscatter_orfeo
from openeogeotrellis.collections.testing import load_test_collection
from openeogeotrellis.config import get_backend_config
from openeogeotrellis.configparams import ConfigParams
from openeogeotrellis.constants import EVAL_ENV_KEY
from openeogeotrellis.geopysparkdatacube import GeopysparkDataCube, GeopysparkCubeMetadata
from openeogeotrellis.geopysparkcubemetadata import clean_number_pair
from openeogeotrellis.load_stac import load_stac
from openeogeotrellis.sharding import ShardingNotPossible
from openeogeotrellis.stac.property_filter import auto_orbit_keys
from openeogeotrellis.util.projection import is_utm_epsg_code
from openeogeotrellis.processgraphvisiting import GeotrellisTileProcessGraphVisitor
from openeo_driver.util.logging import DeveloperLogger
from openeogeotrellis.utils import (
    dict_merge_recursive,
    to_projected_polygons,
    get_jvm,
    normalize_temporal_extent,
    calculate_rough_area,
    parse_approximate_isoduration,
    reproject_cellsize,
    get_extent_warning_message,
    typechecked,
)
from openeogeotrellis.vault import Vault

if TYPE_CHECKING:
    from openeogeotrellis.stac.size_estimation import DimensionSizeEstimate

WHITELIST = [
    EVAL_ENV_KEY.VAULT_TOKEN,
    EVAL_ENV_KEY.SENTINEL_HUB_CLIENT_ALIAS,
    EVAL_ENV_KEY.MAX_SOFT_ERRORS_RATIO,
    EVAL_ENV_KEY.DEPENDENCIES,
    EVAL_ENV_KEY.PYRAMID_LEVELS,
    EVAL_ENV_KEY.REQUIRE_BOUNDS,
    EVAL_ENV_KEY.CORRELATION_ID,
    EVAL_ENV_KEY.USER,
    EVAL_ENV_KEY.ALLOW_EMPTY_CUBES,
    EVAL_ENV_KEY.DO_EXTENT_CHECK,
    EVAL_ENV_KEY.PARAMETERS,
    EVAL_ENV_KEY.OPENEO_API_VERSION,
    EVAL_ENV_KEY.GLOBAL_EXTENT,
    EVAL_ENV_KEY.JOB_DIR,
    # TODO: this linking/allow-listing of job options and eval env keys feels quite cumbersome
    EVAL_ENV_KEY.STAC_API_FILTER_BY_GEOMETRY,
    EVAL_ENV_KEY.SHARD,
]
LARGE_LAYER_THRESHOLD_IN_PIXELS = pow(10, 11)
LARGE_LAYER_THRESHOLD_IN_PIXELS_SENTINELHUB = pow(10, 10)

logger = logging.getLogger(__name__)
_dev_log = DeveloperLogger(logger)


class GeoPySparkLayerCatalog(CollectionCatalog):
    def __init__(self, all_metadata: List[dict], vault: Vault = None):
        super().__init__(all_metadata=all_metadata)
        self._default_sentinel_hub_client_id = None
        self._default_sentinel_hub_client_secret = None
        self._vault = vault

    def set_default_sentinel_hub_credentials(self, client_id: str, client_secret: str):
        self._default_sentinel_hub_client_id = client_id
        self._default_sentinel_hub_client_secret = client_secret

    @TimingLogger(title="load_collection", logger=logger)
    def load_collection(
        self, collection_id: str, load_params: LoadParameters, env: EvalEnv, pg_node_id: Optional[str] = None
    ) -> GeopysparkDataCube:

        if smart_bool(env.get(EVAL_ENV_KEY.DO_EXTENT_CHECK, True)):
            env_validate = env.push({
                "allow_check_missing_products": False,
            })
            try:
                issues = extra_validation_load_collection(collection_id, load_params, env_validate)
            except Exception as e:
                issues = [{"code": "Internal", "message": str(e)}]
                logger.warning(f"Error during extra_validation_load_collection: {e!r}")
            # Only care for certain errors and make list of strings:
            issues = [e["message"] for e in issues if e["code"] == "ExtentTooLarge"]
            if issues:
                if env.get("sync_job", False):
                    raise ProcessGraphComplexityException(
                        ProcessGraphComplexityException.message + f" Reasons: {' '.join(issues)}"
                    )
                else:
                    raise ProcessGraphComplexityException(
                        "Found some issues in the process graph. Disable this check with 'job_options.do_extent_check'. Issues: "
                        + " ".join(issues)
                    )

        if shard := env.get(EVAL_ENV_KEY.SHARD):
            # During planning the callback parameters are available and the extent is still global.
            if auto_orbit_keys(load_params.properties or {}, env):
                raise ShardingNotPossible("AUTO orbit selection requires the full load extent")
            load_params = shard.restrict_load_params(load_params)

        return self._load_collection_cached(
            collection_id, load_params, WhiteListEvalEnv(env, WHITELIST), pg_node_id=pg_node_id
        )

    @lru_cache(maxsize=40)
    def _load_collection_cached(
        self, collection_id: str, load_params: LoadParameters, env: EvalEnv, pg_node_id: Optional[str] = None
    ) -> GeopysparkDataCube:
        logger.info(
            f"load_collection: Creating raster datacube for {collection_id=} ({pg_node_id=}) with {load_params=}, {env=}"
        )

        from_date, to_date = temporal_extent = normalize_temporal_extent(load_params.temporal_extent)
        spatial_extent = load_params.spatial_extent

        west = spatial_extent.get("west", None)
        east = spatial_extent.get("east", None)
        north = spatial_extent.get("north", None)
        south = spatial_extent.get("south", None)
        srs = spatial_extent.get("crs", 'EPSG:4326')
        if isinstance(srs, int):
            srs = 'EPSG:%s' % str(srs)

        spatial_bounds_present = all(b is not None for b in [west, south, east, north])
        if not spatial_bounds_present:
            if env.get(EVAL_ENV_KEY.REQUIRE_BOUNDS, False):
                raise OpenEOApiException(code="MissingSpatialFilter", status_code=400,
                                         message="No spatial filter could be derived to load this collection: {c} . Please specify a bounding box, or polygons to define your area of interest.".format(
                                             c=collection_id))
            else:
                #whole world processing, for instance in viewing services
                srs = "EPSG:4326"
                west = -180.0
                south = -90
                east = 180
                north = 90
                spatial_bounds_present=True

        metadata = GeopysparkCubeMetadata(self.get_collection_metadata(collection_id))
        layer_source_info = metadata.get("_vito", "data_source", default={})

        if layer_source_info.get("type") == "merged_by_common_name":
            logger.info(f"Resolving 'merged_by_common_name' collection {metadata.get('id')}")
            metadata = self._resolve_merged_by_common_name(
                collection_id=collection_id, metadata=metadata, load_params=load_params,
                temporal_extent=temporal_extent, spatial_extent=spatial_extent
            )
            collection_id = metadata.get("id")
            layer_source_info = metadata.get("_vito", "data_source", default={})
            logger.info(f"Resolved 'merged_by_common_name' to collection {metadata.get('id')}")

        sar_backscatter_compatible = layer_source_info.get("sar_backscatter_compatible", False)
        if load_params.sar_backscatter is not None and not sar_backscatter_compatible:
            raise OpenEOApiException(message="""Process "sar_backscatter" is not applicable for collection {c}."""
                                     .format(c=collection_id), status_code=400)

        layer_source_type = layer_source_info.get("type", "Accumulo").lower()
        is_utm = layer_source_info.get("is_utm", False)
        catalog_type = layer_source_info.get("catalog_type", "")  # E.g. STAC, Opensearch, Creodias

        postprocessing_band_graph = metadata.get("_vito", "postprocessing_bands", default=None)
        logger.debug("Cube source type: {s!r}".format(s=layer_source_type))
        cell_width = float(metadata.get("cube:dimensions", "x", "step", default=10.0))
        cell_height = float(metadata.get("cube:dimensions", "y", "step", default=10.0))

        bands = load_params.bands
        collection_band_names = metadata.band_names if metadata.has_band_dimension() else []
        if bands:
            band_indices = [metadata.get_band_index(b) for b in bands]
            metadata = metadata.filter_bands(bands)
            # Note: the `metadata.filter_bands()` includes resolving band naming ("common_name" and aliases)
            #       which we want to preserve in `normalized_band_selection`,
            #       before `metadata.rename_labels()` changes it back to the originally requested band names.
            normalized_band_selection = metadata.band_names
            metadata = metadata.rename_labels(metadata.band_dimension.name, target=bands, source=metadata.band_names)
        else:
            band_indices = None
            # Use ordered bands selection from metadata
            normalized_band_selection = metadata.band_names if metadata.has_band_dimension() else None

        logger.debug("band_indices: {b!r}".format(b=band_indices))
        # TODO: avoid this `still_needs_band_filter` ugliness.
        #       Also see https://github.com/Open-EO/openeo-geopyspark-driver/issues/29
        still_needs_band_filter = False

        #band specific gsd can override collection default
        band_gsds = [band.gsd['value'] for band in metadata.bands if band.gsd is not None]
        if len(band_gsds) > 0:

            def smallest_cell_size(band_gsd, coordinate_index):
                return (
                    min(size[coordinate_index] for size in band_gsd) if isinstance(band_gsd[0], list)
                    else band_gsd[coordinate_index]
                )

            cell_width = float(min(smallest_cell_size(band_gsd, coordinate_index=0) for band_gsd in band_gsds))
            cell_height = float(min(smallest_cell_size(band_gsd, coordinate_index=1) for band_gsd in band_gsds))

        native_crs = self._native_crs(metadata)

        metadata = metadata.filter_temporal(from_date, to_date)

        correlation_id = env.get(EVAL_ENV_KEY.CORRELATION_ID, "")
        logger.info("Correlation ID is '{cid}'".format(cid=correlation_id))

        logger.info("Detected process types:" + str(load_params.process_types))


        feature_flags = load_params.get("featureflags", {})
        experimental = feature_flags.get("experimental", False)

        pysc = geopyspark.get_spark_context()
        description = f"load_collection_{collection_id}"
        if bands:
            description += f"_{'-'.join(bands)}"
        pysc.setJobDescription(description)

        jvm = get_jvm()

        extent = None


        extent = jvm.geotrellis.vector.Extent(float(west), float(south), float(east), float(north))
        metadata = metadata.filter_bbox(west=west, south=south, east=east, north=north, crs=srs)

        geometries = load_params.aggregate_spatial_geometries
        empty_geometries = isinstance(geometries, DriverVectorCube) and len(geometries.get_geometries()) == 0
        geometries = None if empty_geometries else geometries  # TODO: ensure that driver vector cube can not have empty geometries.
        if not geometries:
            projected_polygons = jvm.org.openeo.geotrellis.ProjectedPolygons.fromExtent(extent, srs)
        else:
            projected_polygons = to_projected_polygons(
                jvm, geometries, crs=srs, buffer_points=True
            )

        shard = env.get(EVAL_ENV_KEY.SHARD)
        shard_epsg = shard.epsg if shard is not None else None

        if native_crs == 'UTM':
            if shard_epsg is not None and is_utm_epsg_code(shard_epsg):
                target_epsg_code = shard_epsg
            else:
                target_epsg_code = auto_utm_epsg_for_geometry(box(west, south, east, north), srs)
        else:
            target_epsg_code = int(native_crs.split(":")[-1])


        if (load_params.target_resolution is not None ):
            if load_params.target_resolution[0] != 0.0 and load_params.target_resolution[1] != 0.0:
                cell_width = float(load_params.target_resolution[0])
                cell_height = float(load_params.target_resolution[1])


        if (load_params.target_crs is not None ):
            if load_params.target_resolution is not None and load_params.target_resolution[0] != 0.0 and load_params.target_resolution[1] != 0.0:
                if isinstance(load_params.target_crs,int):
                    target_epsg_code = load_params.target_crs
                elif isinstance(load_params.target_crs,dict) and load_params.target_crs.get("id",{}).get("code") == 'Auto42001':
                    target_epsg_code = (
                        shard_epsg
                        if shard_epsg is not None
                        else auto_utm_epsg_for_geometry(box(west, south, east, north), srs)
                    )
                else:
                    target_epsg_code = pyproj.CRS.from_user_input(load_params.target_crs).to_epsg()

        projected_polygons_native_crs = (getattr(getattr(jvm.org.openeo.geotrellis, "ProjectedPolygons$"), "MODULE$")
                                         .reproject(projected_polygons, target_epsg_code))
        logger.debug(projected_polygons_native_crs)
        logger.debug(projected_polygons_native_crs.geometries())
        logger.debug(projected_polygons_native_crs.extent())
        logger.debug(projected_polygons_native_crs.polygons()[0].toString())

        datacubeParams, single_level = datacube_parameters.create(load_params, env, jvm)
        opensearch_endpoint = layer_source_info.get(
            "opensearch_endpoint", get_backend_config().default_opensearch_endpoint
        )
        max_soft_errors_ratio = env.get(EVAL_ENV_KEY.MAX_SOFT_ERRORS_RATIO, 0.0)
        if feature_flags.get("no_resample_on_read", False):
            logger.info("Setting NoResampleOnRead to true")
            datacubeParams.setNoResampleOnRead(True)

        val = smart_bool(feature_flags.get("use_new_feature_extent_intersection", False))
        datacubeParams.setUseNewFeatureExtentIntersection(val)

        if "use_new_feature_extent_intersection_2" in feature_flags:
            val = smart_bool(feature_flags.get("use_new_feature_extent_intersection_2"))
            logger.info(f"Setting useNewFeatureExtentIntersection2 to {val}")
            datacubeParams.setUseNewFeatureExtentIntersection2(val)

        def metadata_properties(flatten_eqs=True) -> Dict[str, object]:
            layer_properties = metadata.get("_vito", "properties", default={})
            custom_properties = load_params.properties

            all_properties = {
                property_name: filter_properties.extract_literal_match(condition, env)
                for property_name, condition in {**layer_properties, **custom_properties}.items()
            }

            def eq_value(criterion: Dict[str, object]) -> object:
                if len(criterion) != 1:
                    raise ValueError(f'expected a single "eq" criterion, was {criterion}')

                #TODO https://github.com/Open-EO/openeo-geotrellis-extensions/issues/39
                return list(criterion.values())[0]

            return ({property_name: eq_value(criterion) for property_name, criterion in all_properties.items()}
                    if flatten_eqs else all_properties)

        def accumulo_pyramid():
            pyramidFactory = jvm.org.openeo.geotrellisaccumulo.PyramidFactory(
                "hdp-accumulo-instance", ",".join(get_backend_config().zookeeper_hosts)
            )
            if layer_source_info.get("split", False):
                pyramidFactory.setSplitRanges(True)

            accumulo_layer_name = layer_source_info['data_id']
            nonlocal still_needs_band_filter
            still_needs_band_filter = bool(band_indices)

            polygons = load_params.aggregate_spatial_geometries

            if polygons:
                projected_polygons = to_projected_polygons(jvm, polygons)
                return pyramidFactory.pyramid_seq(accumulo_layer_name, projected_polygons.polygons(),
                                                  projected_polygons.crs(), from_date, to_date)
            else:
                return pyramidFactory.pyramid_seq(accumulo_layer_name, extent, srs, from_date, to_date)


        def file_s2_pyramid():
            def pyramid_factory(
                opensearch_endpoint: str,
                opensearch_collection_id: str,
                opensearch_link_titles,
                root_path: str,
            ):
                opensearch_client = jvm.org.openeo.opensearch.OpenSearchClient.apply(
                    opensearch_endpoint,
                    is_utm,
                    "",
                    metadata.band_names,
                    catalog_type,
                    metadata.parallel_query(),
                    metadata.select_one_orbit_per_day(),
                )

                return jvm.org.openeo.geotrellis.file.PyramidFactory(
                    opensearch_client,
                    opensearch_collection_id,
                    opensearch_link_titles,
                    root_path,
                    jvm.geotrellis.raster.CellSize(cell_width, cell_height),
                    experimental,
                    max_soft_errors_ratio,
                )

            return file_pyramid(pyramid_factory)


        def file_probav_pyramid():
            cell_width = float(metadata.get("cube:dimensions", "x", "step", default=10.0))
            cell_height = float(metadata.get("cube:dimensions", "y", "step", default=10.0))
            factory = jvm.org.openeo.geotrellis.file.ProbaVPyramidFactory(
                opensearch_endpoint,
                layer_source_info.get('opensearch_collection_id'),
                metadata.opensearch_link_titles,
                layer_source_info.get('root_path'),
                jvm.geotrellis.raster.CellSize(cell_width, cell_height)
            )
            return factory.pyramid_seq(extent, srs, from_date, to_date, correlation_id)


        def create_pyramid(factory):
            try:
                if single_level:
                    if shard is not None and shard.metadata_only:
                        logger.debug("create_pyramid: calling PyramidFactory.empty_datacube_seq for shard planning")
                        return factory.empty_datacube_seq(
                            projected_polygons_native_crs, from_date, to_date, datacubeParams
                        )
                    # TODO EP-3561 UTM is not always the native projection of a layer (PROBA-V), need to determine optimal projection
                    return factory.datacube_seq(
                        projected_polygons_native_crs, from_date, to_date,
                        metadata_properties(), correlation_id, datacubeParams
                    )
                else:
                    if geometries:
                        return factory.pyramid_seq(
                            projected_polygons.polygons(), projected_polygons.crs(), from_date, to_date,
                            metadata_properties(), correlation_id
                        )
                    else:
                        return factory.pyramid_seq(
                            extent, srs, from_date, to_date,
                            metadata_properties(), correlation_id
                        )
            except Exception as e:
                if isinstance(e, py4j.protocol.Py4JJavaError):
                    msg = e.java_exception.getMessage()
                else:
                    msg = str(e)
                if msg and "Could not find data for your load_collection request with catalog ID" in msg:
                    logger.error(f"create_pyramid failed: {msg}", exc_info=True)
                    raise OpenEOApiException(
                        code="NoDataAvailable", status_code=400,
                        message=f"There is no data available for the given extents. {msg}",
                    )
                raise


        def file_pyramid(pyramid_factory):
            opensearch_collection_id = layer_source_info['opensearch_collection_id']
            opensearch_link_titles = metadata.opensearch_link_titles
            root_path = layer_source_info.get('root_path',None)
            factory = pyramid_factory(opensearch_endpoint, opensearch_collection_id, opensearch_link_titles, root_path)
            return create_pyramid(factory)


        def geotiff_pyramid():
            from openeogeotrellis.collections import geotiff_files

            glob_pattern = layer_source_info['glob_pattern']
            date_regex = layer_source_info['date_regex']

            geotiffs = [
                (path, geotiff_files.derive_date(path, date_regex))
                for path in geotiff_files.list_disk_geotiffs(glob_pattern)
            ]

            return geotiff_files.load_geotiffs(
                jvm,
                collection_id=collection_id,
                geotiffs=geotiffs,
                band_names=collection_band_names,
                requested_band_names=normalized_band_selection,
                from_date=from_date,
                to_date=to_date,
                single_level=single_level,
                extent=extent,
                extent_crs=srs,
                projected_polygons=projected_polygons_native_crs,
                datacube_params=datacubeParams,
                metadata_properties=metadata_properties(),
                correlation_id=correlation_id,
            )

        def sentinel_hub_pyramid():
            # TODO: move the metadata manipulation out of this function and get rid of the nonlocal?
            nonlocal metadata

            dependencies = env.get(EVAL_ENV_KEY.DEPENDENCIES, [])
            sar_backscatter_arguments: Optional[SarBackscatterArgs] = (
                _get_sar_backscatter_arguments(load_params=load_params, env=env) if sar_backscatter_compatible else None
            )

            if dependencies:
                from openeogeotrellis.collections import geotiff_files

                dependency = dependencies.pop(0)
                source_location = dependency['source_location']
                card4l = dependency['card4l']

                # date_regex supports:
                #  - original: _20210223.tif
                #  - CARD4L: s1_rtc_0446B9_S07E035_2021_02_03_MULTIBAND.tif
                #  - tiles assembled from cache: 31UDS_7_2-20190921.tif
                date_regex = r".+(\d{4})_?(\d{2})_?(\d{2}).*\.tif"

                if source_location.startswith("file:"):
                    glob_pattern = f"{source_location}/*.tif"

                    logger.info(f"Sentinel Hub pyramid from {glob_pattern}")

                    geotiffs = [
                        (path, geotiff_files.derive_date(path, date_regex))
                        for path in geotiff_files.list_disk_geotiffs(glob_pattern)
                    ]
                else:
                    logger.info(f"Sentinel Hub pyramid from {source_location}")

                    geotiffs = [
                        (uri, geotiff_files.derive_date(urlparse(uri).path.lstrip("/"), date_regex))
                        for uri in geotiff_files.list_s3_geotiffs(
                            source_location, key_regex=r".+\.tif", recursive=True, jvm=jvm
                        )
                    ]

                if sar_backscatter_arguments and sar_backscatter_arguments.mask:
                    metadata = metadata.append_band(Band(name='mask', common_name=None, wavelength_um=None))

                if sar_backscatter_arguments and sar_backscatter_arguments.local_incidence_angle:
                    metadata = metadata.append_band(Band(name='local_incidence_angle', common_name=None,
                                                         wavelength_um=None))

                return geotiff_files.load_geotiffs(
                    jvm,
                    collection_id=collection_id,
                    geotiffs=geotiffs,
                    band_names=metadata.band_names,
                    requested_band_names=metadata.band_names,
                    from_date=from_date,
                    to_date=to_date,
                    single_level=single_level,
                    extent=extent,
                    extent_crs=srs,
                    projected_polygons=projected_polygons_native_crs,
                    datacube_params=datacubeParams,
                    metadata_properties=metadata_properties(),
                    correlation_id=correlation_id,
                    lat_lon=card4l,
                    data_type="float32",
                    nodata=0.0,
                )
            else:
                shub_band_names = metadata.band_names

                if collection_id == 'SENTINEL_5P_L2':
                    if shub_band_names == ["dataMask"]:
                        raise OpenEOApiException(
                            f"Can not load collection '{collection_id}' with only 'dataMask' band. Add 1 other band to make it work.",
                            status_code=400)
                    pruned_bands = shub_band_names.copy()
                    if "dataMask" in pruned_bands:
                        pruned_bands.remove("dataMask")
                    if len(pruned_bands) != 1:
                        raise OpenEOApiException(
                            f"Collection '{collection_id}' got requested with multiple bands: {pruned_bands}. Only one band is supported, with or without the 'dataMask' band.",
                            status_code=400)


                if collection_id == 'PLANETSCOPE':
                    if 'byoc_collection_id' in feature_flags:
                        shub_collection_id = dataset_id = feature_flags['byoc_collection_id']
                    else:
                        (condition, byoc_id) = metadata_properties(flatten_eqs=False).get('byoc_id', (None, None))
                        if condition == "eq":
                            # note: "byoc-" prefix is optional for the collection ID but dataset ID requires it
                            shub_collection_id = dataset_id = byoc_id
                            del load_params.properties['byoc_id']
                        else:
                            raise OpenEOApiException(code="MissingByocId", status_code=400,
                                                     message="Collection id is PLANETSCOPE but properties parameter does "
                                                             "not specify a byoc id.")
                else:
                    shub_collection_id = layer_source_info.get('collection_id')
                    dataset_id = layer_source_info['dataset_id']

                endpoint = layer_source_info['endpoint']
                sample_type = jvm.org.openeo.geotrellissentinelhub.SampleType.withName(
                    layer_source_info.get('sample_type', 'UINT16'))


                if sar_backscatter_arguments and sar_backscatter_arguments.mask:
                    metadata = metadata.append_band(Band(name='mask', common_name=None, wavelength_um=None))
                    shub_band_names.append('dataMask')

                if sar_backscatter_arguments and sar_backscatter_arguments.local_incidence_angle:
                    metadata = metadata.append_band(Band(name='local_incidence_angle', common_name=None,
                                                         wavelength_um=None))
                    shub_band_names.append('localIncidenceAngle')

                cell_size = jvm.geotrellis.raster.CellSize(cell_width, cell_height)
                no_data_value = metadata.get_nodata_value(load_params.bands, 0.0)

                if ConfigParams().is_kube_deploy:
                    access_token = env[EVAL_ENV_KEY.USER].internal_auth_data["access_token"]

                    pyramid_factory = jvm.org.openeo.geotrellissentinelhub.PyramidFactory.withFixedAccessToken(
                        endpoint,
                        shub_collection_id,
                        dataset_id,
                        access_token,
                        sentinel_hub.processing_options(collection_id,
                                                        sar_backscatter_arguments) if sar_backscatter_arguments else {},
                        sample_type,
                        cell_size,
                        max_soft_errors_ratio,
                        no_data_value,
                    )
                else:
                    sentinel_hub_client_alias = env.get(EVAL_ENV_KEY.SENTINEL_HUB_CLIENT_ALIAS, "default")
                    logger.debug(f"Sentinel Hub client alias: {sentinel_hub_client_alias}")

                    if sentinel_hub_client_alias == 'default':
                        sentinel_hub_client_id = self._default_sentinel_hub_client_id
                        sentinel_hub_client_secret = self._default_sentinel_hub_client_secret
                    else:
                        vault_token = env[EVAL_ENV_KEY.VAULT_TOKEN]
                        sentinel_hub_client_id, sentinel_hub_client_secret = (
                            self._vault.get_sentinel_hub_credentials(sentinel_hub_client_alias, vault_token))

                    if not sentinel_hub_client_id or not sentinel_hub_client_secret:
                        raise ValueError(
                            f"Sentinel Hub credentials for alias '{sentinel_hub_client_alias}' are not configured."
                        )

                    zookeeper_connection_string = ",".join(get_backend_config().zookeeper_hosts)
                    zookeeper_access_token_path = f"/openeo/rlguard/access_token_{sentinel_hub_client_alias}"

                    pyramid_factory = jvm.org.openeo.geotrellissentinelhub.PyramidFactory.withoutGuardedRateLimiting(
                        endpoint,
                        shub_collection_id,
                        dataset_id,
                        sentinel_hub_client_id,
                        sentinel_hub_client_secret,
                        zookeeper_connection_string,
                        zookeeper_access_token_path,
                        sentinel_hub.processing_options(collection_id,
                                                        sar_backscatter_arguments) if sar_backscatter_arguments else {},
                        sample_type,
                        cell_size,
                        max_soft_errors_ratio,
                        no_data_value,
                    )

                unflattened_metadata_properties = metadata_properties(flatten_eqs=False)
                sentinel_hub.assure_polarization_from_sentinel_bands(metadata, unflattened_metadata_properties)

                return (
                    pyramid_factory.datacube_seq(projected_polygons_native_crs.polygons(),
                                                 projected_polygons_native_crs.crs(), from_date, to_date,
                                                 shub_band_names, unflattened_metadata_properties,
                                                 datacubeParams, correlation_id) if single_level
                    else pyramid_factory.pyramid_seq(extent, srs, from_date, to_date, shub_band_names,
                                                     unflattened_metadata_properties, correlation_id))

        def globspatialonly_pyramid():
            if len(metadata.band_names) != 1:
                raise ValueError("expected a single band name for collection {cid}, got {bs} instead".format(
                    cid=collection_id, bs=metadata.band_names))

            data_glob = layer_source_info['data_glob']
            band_names = metadata.band_names
            client_type = catalog_type if catalog_type != "" else "globspatialonly"
            opensearch_client = jvm.org.openeo.opensearch.OpenSearchClient.apply(
                data_glob, False, None, band_names, client_type
            )
            factory = jvm.org.openeo.geotrellis.file.PyramidFactory(
                opensearch_client,
                "",
                band_names,
                "",
                jvm.geotrellis.raster.CellSize(cell_width, cell_height),
                False,
                max_soft_errors_ratio,
            )
            return create_pyramid(factory)

        def file_cgls_pyramid():
            data_glob = layer_source_info['data_glob']
            date_regex = layer_source_info['date_regex']
            band_names = metadata.band_names

            client_type = catalog_type if catalog_type != "" else "cgls"
            opensearch_client = jvm.org.openeo.opensearch.OpenSearchClient.apply(
                data_glob, False, date_regex, band_names, client_type
            )
            factory = jvm.org.openeo.geotrellis.file.PyramidFactory(
                opensearch_client,
                "",
                band_names,
                "",
                jvm.geotrellis.raster.CellSize(cell_width, cell_height),
                False,
                max_soft_errors_ratio,
            )
            return create_pyramid(factory)

        def file_agera5_pyramid():
            data_glob = layer_source_info['data_glob']
            date_regex = layer_source_info['date_regex']
            band_marker = layer_source_info.get('band_marker','dewpoint-temperature')
            band_names = metadata.band_names

            opensearch_client = jvm.org.openeo.opensearch.backends.Agera5SearchClient.apply(
                data_glob, False, date_regex, band_names, band_marker
            )
            factory = jvm.org.openeo.geotrellis.file.PyramidFactory(
                opensearch_client,
                "",
                band_names,
                "",
                jvm.geotrellis.raster.CellSize(cell_width, cell_height),
                False,
                max_soft_errors_ratio,
            )
            return create_pyramid(factory)


        if layer_source_type == "creodias-s1-backscatter":
            #TODO future: gradually replace orfeo by stac based implementation, migrate away from special case handling
            _sar_args = _get_sar_backscatter_arguments(load_params=load_params, env=env)
            if (
                "gamma0" in (_sar_args.coefficient or "")
                or "sigma0-terrain" in (_sar_args.coefficient or "")
                or _sar_args.local_incidence_angle
                or str(_sar_args.options.get("implementation_version", get_backend_config().sar_backscatter_default_implementation_version)) == "3"
            ):
                layer_source_type = "stac"

        if layer_source_type == 'file-s2':
            pyramid = file_s2_pyramid()
        elif layer_source_type == 'file-probav':
            pyramid = file_probav_pyramid()
        elif layer_source_type == 'geotiff':
            pyramid = geotiff_pyramid()
        elif layer_source_type == 'file-s1-coherence':
            pyramid = file_s2_pyramid()
        elif layer_source_type == 'sentinel-hub':
            pyramid = sentinel_hub_pyramid()
        elif layer_source_type == "file-cgls2":
            pyramid = file_cgls_pyramid()
        elif layer_source_type == 'file-agera5' or layer_source_type == 'file-glob':
            pyramid = file_agera5_pyramid()
        elif layer_source_type == 'file-globspatialonly':
            pyramid = globspatialonly_pyramid()
        elif layer_source_type == 'file-oscars'  or layer_source_type == "cgls_oscars":
            pyramid = file_s2_pyramid()
        elif layer_source_type == 'creodias-s1-backscatter':
            sar_backscatter_arguments = _get_sar_backscatter_arguments(load_params=load_params, env=env)
            #make a copy before modifying: it is used as a cache key
            sar_backscatter_arguments = deepcopy(sar_backscatter_arguments)
            sar_backscatter_arguments.options["resolution"] = (cell_width, cell_height)
            s1_backscatter_orfeo = openeogeotrellis.collections.s1backscatter_orfeo.get_implementation(
                version=sar_backscatter_arguments.options.get("implementation_version", "2"),
                jvm=jvm
            )
            pyramid = s1_backscatter_orfeo.creodias(
                projected_polygons=projected_polygons_native_crs,
                from_date=from_date, to_date=to_date,
                collection_id=collection_id,
                correlation_id=correlation_id,
                sar_backscatter_arguments=sar_backscatter_arguments,
                bands=bands,
                extra_properties=metadata_properties(),
                datacubeParams = datacubeParams,
                max_soft_errors_ratio=max_soft_errors_ratio,
                spatial_extent=load_params.spatial_extent,
                use_stac_client=layer_source_info.get("use_stac_client", False),
                feature_flags=layer_source_info.get("load_stac_feature_flags", {}),
            )
        elif layer_source_type == 'file-s3':
            native_cell_size = jvm.geotrellis.raster.CellSize(
                float(metadata.get("cube:dimensions", "x", "step")),
                float(metadata.get("cube:dimensions", "y", "step"))
            )
            # Local import to save some RAM and avoid potential confusing error:
            from openeogeotrellis.collections import sentinel3

            pyramid = sentinel3.pyramid(
                metadata_properties(),
                projected_polygons_native_crs,
                from_date,
                to_date,
                metadata.opensearch_link_titles,
                datacubeParams,
                native_cell_size,
                {**feature_flags, "load_stac_feature_flags": layer_source_info.get("load_stac_feature_flags", {})},
                jvm,
                spatial_extent=load_params.spatial_extent,
                use_stac_client=layer_source_info.get("use_stac_client", False),
            )
        elif layer_source_type == "file-s5p":
            native_cell_size = jvm.geotrellis.raster.CellSize(
                float(metadata.get("cube:dimensions", "x", "step")), float(metadata.get("cube:dimensions", "y", "step"))
            )
            # Local import to save some RAM and avoid potential confusing error:
            from openeogeotrellis.collections.load_sentinel5p import pyramid as s5p_pyramid

            load_stac_feature_flags = layer_source_info.get("load_stac_feature_flags", {})
            if not "url" in load_stac_feature_flags and layer_source_info.get("opensearch_endpoint"):
                logger.warning(
                    "Using legacy opensearch_endpoint for S5P collection. Please use load_stac_feature_flags.url instead."
                )
                load_stac_feature_flags["url"] = layer_source_info["opensearch_endpoint"]
            pyramid = s5p_pyramid(
                metadata_properties(),
                projected_polygons_native_crs,
                from_date,
                to_date,
                normalized_band_selection,
                datacubeParams,
                native_cell_size,
                {**feature_flags, "load_stac_feature_flags": load_stac_feature_flags},
                jvm,
                spatial_extent=load_params.spatial_extent,
                collection_id=collection_id,
            )
        elif layer_source_type == "stac":
            cube = load_stac(
                url=layer_source_info["url"],
                load_params=load_params,
                env=env,
                layer_properties=metadata.get("_vito", "properties", default={}),
                batch_jobs=None,
                normalized_band_selection=normalized_band_selection,
                feature_flags=layer_source_info.get("load_stac_feature_flags", {}),
                data_cube_parameters=datacubeParams,
                pg_node_id=pg_node_id,
            )
            pyramid = cube.pyramid.levels
            metadata = cube.metadata
        elif layer_source_type == 'accumulo':
            pyramid = accumulo_pyramid()
        elif layer_source_type == 'testing':
            import re

            tile_cols, tile_rows = map(int, re.match(r".*?(\d+)x(\d+)", collection_id).groups())
            assert tile_cols == tile_rows

            pyramid = load_test_collection(
                tile_size=tile_cols,
                collection_metadata=metadata,
                extent=extent,
                srs=srs,
                from_date=from_date,
                to_date=to_date,
                bands=bands,
                correlation_id=correlation_id
            )
        else:
            raise OpenEOApiException(message="Invalid layer source type {t!r}".format(t=layer_source_type))

        if isinstance(pyramid, dict):
            levels = pyramid
        else:
            temporal_tiled_raster_layer = jvm.geopyspark.geotrellis.TemporalTiledRasterLayer
            option = jvm.scala.Option

            levels = {
                pyramid.apply(index)._1(): geopyspark.TiledRasterLayer(
                    geopyspark.LayerType.SPACETIME,
                    temporal_tiled_raster_layer(option.apply(pyramid.apply(index)._1()), pyramid.apply(index)._2())
                )
                for index in range(0, pyramid.size())
            }

        if single_level:
            max_zoom = max(levels.keys())
            levels = {max_zoom: levels[max_zoom]}

        image_collection = GeopysparkDataCube(
            pyramid=geopyspark.Pyramid(levels),
            metadata=metadata
        )

        if postprocessing_band_graph != None:
            visitor = GeotrellisTileProcessGraphVisitor()
            image_collection = image_collection.apply_dimension(
                process=visitor.accept_process_graph(postprocessing_band_graph),
                dimension=image_collection.metadata.band_dimension.name,
                context={},
                env=EvalEnv(),
            )

        if still_needs_band_filter:
            # TODO: avoid this `still_needs_band_filter` ugliness.
            #       Also see https://github.com/Open-EO/openeo-geopyspark-driver/issues/29
            image_collection = image_collection.filter_bands(band_indices)

        pysc.setJobDescription("")

        return image_collection


    def _resolve_merged_by_common_name(
            self, collection_id: str, metadata: GeopysparkCubeMetadata, load_params: LoadParameters,
            temporal_extent: Tuple[str, str], spatial_extent: dict
    ) -> GeopysparkCubeMetadata:
        upstream_metadatas = [GeopysparkCubeMetadata(self.get_collection_metadata(cid))
                              for cid in metadata.get("_vito", "data_source", "merged_collections")]
        # Check sources in order of priority and skip ones where we can detect missing products.
        for m in sorted(upstream_metadatas, key=lambda m: m.common_name_priority(), reverse=True):
            if m.get("_vito", "data_source", "check_missing_products"):
                missing = check_missing_products(
                    collection_metadata=m,
                    temporal_extent=temporal_extent, spatial_extent=spatial_extent,
                    properties=load_params.properties,
                )
                if missing:
                    logger.info(
                        f"(common_name) {collection_id!r}: skipping {m.provider_backend()!r} because of {len(missing)} missing products: {str_truncate(repr(missing), 1000)}"
                    )
                    continue
            logger.info(f"(common_name) {collection_id!r}: using {m.provider_backend()!r}.")
            return m

        raise OpenEOApiException(message=f"No fitting provider:backend found for {collection_id!r}")

    def _native_crs(self, metadata: GeopysparkCubeMetadata) -> str:
        dimension_crss = [d.crs for d in metadata.spatial_dimensions]

        if len(dimension_crss) > 0:
            crs = dimension_crss[0]
            if isinstance(crs, dict):  # PROJJSON
                crs_id = crs['id']
                authority: str = crs_id['authority']
                code: str = crs_id['code']

                if authority.lower() == 'ogc' and code.lower() == 'auto42001':
                    return "UTM"

                if authority.lower() == 'epsg':
                    return f"EPSG:{code}"

                raise NotImplementedError(f"unsupported CRS: {crs}")

            if isinstance(crs, int):  # EPSG code
                return f"EPSG:{crs}"

            raise NotImplementedError(f"unsupported CRS format: {crs} in cube:dimension, provide an int for epsg codes or a projjson dict.")

        return "UTM"  # LANDSAT7_ETM_L2 doesn't have any, for example

    def derive_temporal_extent(
        self, collection_id: str, load_params: LoadParameters
    ) -> Tuple[Optional[str], Optional[str]]:
        metadata_json = self.get_collection_metadata(collection_id=collection_id)
        metadata = GeopysparkCubeMetadata(metadata_json)

        temporal_extent_constraints = load_params.temporal_extent

        # The first temporal interval should encompass the other temporal intervals.
        # The outer bounds are still calculated just in case.
        # https://github.com/radiantearth/stac-spec/blob/master/collection-spec/collection-spec.md#temporal-extent-object
        catalog_temporal_extent = metadata.get("extent", "temporal", "interval", default=None)
        outer_bounds = [None, None]
        if catalog_temporal_extent:
            for extent in catalog_temporal_extent:
                if extent[0]:
                    if outer_bounds[0] is None:
                        outer_bounds[0] = extent[0]
                    else:
                        outer_bounds[0] = min(outer_bounds[0], extent[0])
                if extent[1]:
                    if outer_bounds[1] is None:
                        outer_bounds[1] = extent[1]
                    else:
                        outer_bounds[1] = max(outer_bounds[1], extent[1])
        if temporal_extent_constraints is None:
            temporal_extent = outer_bounds
        else:
            # take the intersection of outer_bounds and temporal_extent
            beginnings = []
            if outer_bounds[0]:
                beginnings.append(outer_bounds[0])
            if temporal_extent_constraints[0]:
                beginnings.append(temporal_extent_constraints[0])
            if not beginnings:
                beginnings.append(None)

            ends = []
            if outer_bounds[1]:
                ends.append(outer_bounds[1])
            if temporal_extent_constraints[1]:
                ends.append(temporal_extent_constraints[1])
            if not ends:
                ends.append(None)

            temporal_extent = (
                max(beginnings),  # ISO date is sortable like a string
                min(ends),
            )
        return temporal_extent

    def estimate_number_of_temporal_observations(self,
                                                 collection_id: str,
                                                 load_params: LoadParameters,
                                                 ) -> int:
        temporal_extent = self.derive_temporal_extent(collection_id, load_params)

        metadata_json = self.get_collection_metadata(collection_id=collection_id)
        metadata = GeopysparkCubeMetadata(metadata_json)

        consider_as_singular_time_step = deep_get(metadata_json, "_vito", "data_source",
                                                  "consider_as_singular_time_step", default=False)
        if consider_as_singular_time_step:
            return 1

        # step could be explicitly 'None', so we use 'or' to specify the default
        temporal_step = metadata.get("cube:dimensions", "t", "step", default=None) or "P10D"

        # https://github.com/stac-extensions/datacube?tab=readme-ov-file#temporal-dimension-object
        temporal_step = parse_approximate_isoduration(temporal_step)
        temporal_step = temporal_step.total_seconds()

        from_date, to_date = normalize_temporal_extent((temporal_extent[0], temporal_extent[1]))
        to_date_parsed = dateutil.parser.parse(to_date).replace(tzinfo=pytz.UTC)
        from_date_parsed = dateutil.parser.parse(from_date).replace(tzinfo=pytz.UTC)
        number_of_temporal_observations = (to_date_parsed - from_date_parsed).total_seconds() / temporal_step
        number_of_temporal_observations = max(math.floor(number_of_temporal_observations), 1)
        return number_of_temporal_observations

    def get_collection_queryables(self, collection_id: Union[str, None]) -> Union[QueryablesListing, flask.Response]:
        metadata = self.get_collection_metadata(collection_id)
        data_source = deep_get(metadata, "_vito", "data_source", default={})
        if data_source.get("type") == "stac" and (url := data_source.get("url")):
            # TODO: for now (experimental phase), we just do naive redirect here.
            #       Instead: proxy+cache this document.
            #       Or include it in (precompiled) layercatalog (#1175)?
            return flask.redirect(location=f"{url}/queryables")

        return super().get_collection_queryables(collection_id=collection_id)


# Type annotation aliases to make things more self-documenting
CollectionId = str
CollectionMetadataDict = Dict[str, Union[str, dict, list]]
CatalogDict = Dict[CollectionId, CollectionMetadataDict]


def _read_catalog_file(path: Union[str, Path]) -> CatalogDict:
    path = Path(path)
    try:
        if path.is_file() and path.name.lower().endswith(".json"):
            return {coll["id"]: coll for coll in read_json(path)}
        elif path.is_file() and path.name.lower().endswith(".json.gz"):
            with gzip.open(path, mode="rt", encoding="utf-8") as f:
                return {coll["id"]: coll for coll in json.load(fp=f)}
        elif path.is_file() and path.name.lower().endswith(".zip"):
            catalog = {}
            with zipfile.ZipFile(path, mode="r") as zf:
                for name in zf.namelist():
                    if name.lower().endswith(".json"):
                        with zf.open(name, mode="r") as f:
                            data = json.load(f)
                        if isinstance(data, dict):
                            # File with single collection
                            catalog[data["id"]] = data
                        elif isinstance(data, list):
                            # File with list of collections
                            catalog.update({coll["id"]: coll for coll in data})
                        else:
                            logger.warning(f"Skipping catalog source {path!r}/{name!r}: unexpected {type(data)=}")
            return catalog
        else:
            raise ValueError(f"Unsupported catalog format {path=}")
    except Exception as e:
        raise ValueError(f"Failed to read layer catalog from {path=}: {e=}") from e


@TimingLogger(title="_get_layer_catalog", logger=_dev_log.info)
def _get_layer_catalog(
    catalog_files: Optional[List[str]] = None,
    enrich_metadata: Optional[bool] = None,
) -> CatalogDict:
    """
    Build layer catalog from JSON files (possibly compressed)
    """
    if enrich_metadata is None:
        enrich_metadata = get_backend_config().opensearch_enrich
    if catalog_files is None:
        catalog_files = get_backend_config().layer_catalog_files

    metadata: CatalogDict = {}

    logger.debug(f"_get_layer_catalog: {catalog_files=}")
    for path in catalog_files:
        logger.debug(f"_get_layer_catalog: reading {path}")
        metadata = dict_merge_recursive(metadata, _read_catalog_file(path), overwrite=True)
        logger.debug(f"_get_layer_catalog: collected {len(metadata)} collections")

    logger.debug(f"_get_layer_catalog: {enrich_metadata=}")
    if enrich_metadata:
        metadata = enrich_catalog_metadata(metadata)

    metadata = _merge_layers_with_common_name(metadata)

    return metadata


def get_layer_catalog(
    vault: Vault = None,
    # TODO: just call this arg `enrich_metadata` is this is about more than just OpenSearch
    opensearch_enrich: Optional[bool] = None,
) -> GeoPySparkLayerCatalog:
    metadata = _get_layer_catalog(enrich_metadata=opensearch_enrich)
    return GeoPySparkLayerCatalog(
        all_metadata=list(metadata.values()),
        vault=vault,
    )


def dump_layer_catalog():
    """CLI tool to dump layer catalog with enrichment"""
    cli = argparse.ArgumentParser()
    cli.add_argument("--enrich", action="store_true", help="Enable metadata enrichment.")
    cli.add_argument(
        "--catalog-file", action="append", help="Path to catalog JSON file. Can be specified multiple times."
    )
    cli.add_argument(
        "--container",
        choices=["list", "dict"],
        default="list",
        help="Top level container to list the collections in: a list like in openEO API, or a dict, keyed on collection id.",
    )
    cli.add_argument("--verbose", action="store_true")
    arguments = cli.parse_args()

    logging.basicConfig(level=logging.DEBUG if arguments.verbose else logging.DEBUG)

    metadata = _get_layer_catalog(catalog_files=arguments.catalog_file, enrich_metadata=arguments.enrich)
    if arguments.container == "list":
        metadata = list(metadata.values())
    json.dump(metadata, fp=sys.stdout, indent=2)


def _merge_layers_with_common_name(metadata: CatalogDict):
    """Merge collections with same common name. Updates metadata dict in place."""
    common_names = set(str(m["common_name"]) for m in metadata.values() if "common_name" in m)
    logger.debug(f"Creating merged collections for common names: {common_names}")
    for common_name in common_names:
        merged = {
            "id": common_name,
            "_vito": {"data_source": {
                "type": "merged_by_common_name",
                "common_name": common_name,
                "merged_collections": [],
            }},
            "providers": [],
            "links": [],
            "extent": {"spatial": {"bbox": []}, "temporal": {"interval": []}},
        }

        merge_sources = [m for m in metadata.values() if m.get("common_name") == common_name]
        # Give priority to (reference/override) values in the "virtual:merge-by-common-name" placeholder entry
        merge_sources = sorted(
            merge_sources,
            key=(lambda m: deep_get(m, "_vito", "data_source", "type", default=None) == "virtual:merge-by-common-name"),
            reverse=True,
        )
        eo_bands = {}
        logger.info(f"Merging {common_name} from {[m['id'] for m in merge_sources]}")
        for to_merge in merge_sources:
            if not deep_get(to_merge, "_vito", "data_source", "type", default="").startswith("virtual:"):
                merged["_vito"]["data_source"]["merged_collections"].append(to_merge["id"])
            # Fill some fields with first hit
            for field in ["title", "description", "keywords", "version", "license", "cube:dimensions", "summaries"]:
                if field not in merged and field in to_merge:
                    merged[field] = deepcopy(to_merge[field])
            # Fields to take union
            for field in ["providers", "links"]:
                if isinstance(to_merge.get(field), list):
                    merged[field] += deepcopy(to_merge[field])

            # Take union of bands
            for band_dim in [k for k, v in to_merge.get("cube:dimensions", {}).items() if v["type"] == "bands"]:
                if band_dim not in merged["cube:dimensions"]:
                    merged["cube:dimensions"][band_dim] = deepcopy(to_merge["cube:dimensions"][band_dim])
                else:
                    for b in to_merge["cube:dimensions"][band_dim]["values"]:
                        if b not in merged["cube:dimensions"][band_dim]["values"]:
                            merged["cube:dimensions"][band_dim]["values"].append(b)
            for b in deep_get(to_merge, "summaries", "eo:bands", default=[]):
                band_name = b["name"]
                if band_name not in eo_bands:
                    eo_bands[band_name] = b
                else:
                    # Merge some things
                    aliases = set(eo_bands[band_name].get("aliases", [])) | set(b.get("aliases", []))
                    if aliases:
                        eo_bands[band_name]["aliases"] = list(aliases)

            # Union of extents
            # TODO: make sure first bbox/interval is overall extent
            merged["extent"]["spatial"]["bbox"].extend(deep_get(to_merge, "extent", "spatial", "bbox", default=[]))
            merged["extent"]["temporal"]["interval"].extend(
                deep_get(to_merge, "extent", "temporal", "interval", default=[])
            )

        # Adapt band order under `eo:bands`, based on `cube:dimensions`
        band_dims = [k for k, v in merged.get("cube:dimensions", {}).items() if v["type"] == "bands"]
        if band_dims:
            (band_dim,) = band_dims
            merged["summaries"]["eo:bands"] = [eo_bands[b] for b in merged["cube:dimensions"][band_dim]["values"]]
            # TODO #1109 also merge/handle "common" bands under summaries (instead of legacy eo:bands)

        metadata[common_name] = merged

    return metadata


def check_missing_products(
        collection_metadata: Union[GeopysparkCubeMetadata, dict],
        temporal_extent: Tuple[str, str], spatial_extent: dict,
        properties: Optional[dict] = None,
) -> Union[List[str], None]:
    """
    Query catalogs to figure out if the data provider/source does not fully cover the desired spatiotemporal extent.
    """
    if not isinstance(collection_metadata, GeopysparkCubeMetadata):
        collection_metadata = GeopysparkCubeMetadata(collection_metadata)
    check_data = collection_metadata.get("_vito", "data_source", "check_missing_products", default=None)

    if check_data:
        logger.info(f"Check missing products for {collection_metadata.get('id')} using {check_data}")
        temporal_extent = [dateutil.parser.parse(t) if t is not None else None for t in temporal_extent]

        if "crs" in spatial_extent and spatial_extent["crs"] != 4326 and spatial_extent["crs"] != "EPSG:4326":
            spatial_extent = reproject_bounding_box(spatial_extent,from_crs=spatial_extent["crs"],to_crs="EPSG:4326")
        # Merge given properties with global layer properties
        properties = {
            **collection_metadata.get("_vito", "properties", default={}),
            **(properties or {})
        }
        query_kwargs = {
            "start_date": dt.datetime.combine(temporal_extent[0], dt.time.min),
            "end_date": dt.datetime.combine(temporal_extent[1], dt.time.max) if temporal_extent[1] is not None else None,
            "ulx": spatial_extent["west"],
            "brx": spatial_extent["east"],
            "bry": spatial_extent["south"],
            "uly": spatial_extent["north"],
        }

        if "eo:cloud_cover" in properties:
            cloud_cover_condition = extract_literal_match(properties["eo:cloud_cover"])
            cloud_cover_op, = cloud_cover_condition.keys()
            if cloud_cover_op in {"lte", "eq"}:
                query_kwargs["cldPrcnt"] = cloud_cover_condition[cloud_cover_op]
            else:
                logger.error(f"Failed to handle cloud cover condition {properties['eo:cloud_cover']}")
                raise InternalException("Failed to handle cloud cover condition")

        method = check_data.get("method")
        if method in {"creo", "terrascope"}:
            logger.warning(
                f"check_missing_products with {method=} is now unsupported. https://github.com/Open-EO/openeo-geopyspark-driver/issues/1572"
            )
            missing = []
        else:
            logger.error(f"Invalid check_missing_products data {check_data}")
            raise InternalException("Invalid check_missing_products data")

        logger.info(
            f"check_missing_products ({method}) on {collection_metadata.get('id')} detected {len(missing)} missing products."
        )
        return missing


def potential_sentinelhub(catalog, collection_id) -> bool:
    metadata_json = catalog.get_collection_metadata(collection_id=collection_id)
    metadata = GeopysparkCubeMetadata(metadata_json)
    if metadata.provider_backend() == "sentinelhub":
        return True
    for col in metadata.get("_vito", "data_source", "merged_collections", default=[]):
        if potential_sentinelhub(catalog, col):
            return True
    return False


class _LoadCollectionPixelParams(NamedTuple):
    """Inputs needed to estimate the input pixels of a load_collection."""

    load_params: LoadParameters
    metadata: GeopysparkCubeMetadata
    number_of_temporal_observations: int
    nr_bands: int
    cell_width: float
    cell_height: float
    native_crs: str
    threshold_pixels: int
    sync_job: bool


@typechecked
def _get_load_collection_pixel_params(
    collection_id: str, load_params: LoadParameters, env: EvalEnv, strict: bool = False
) -> Union[_LoadCollectionPixelParams, dict]:
    """
    Derive pixel estimation inputs for a load_collection, or return an error dict when that is not possible.

    :param strict: when True, return an error dict if no GSD was found,
        instead of falling back to a permissive default GSD.
    """
    if "backend_implementation" not in env:
        return {"code": "NoBackendImplementation", "message": "It seems like you are running in a test environment"}
    catalog: GeoPySparkLayerCatalog = env.backend_implementation.catalog
    sync_job = smart_bool(env.get("sync_job", False))
    metadata_json = catalog.get_collection_metadata(collection_id=collection_id)
    metadata = GeopysparkCubeMetadata(metadata_json)
    large_layer_threshold_in_pixels = int(
        float(
            env.get(
                "large_layer_threshold_in_pixels",
                (
                    LARGE_LAYER_THRESHOLD_IN_PIXELS_SENTINELHUB
                    if potential_sentinelhub(catalog, collection_id)
                    else LARGE_LAYER_THRESHOLD_IN_PIXELS
                ),
            )
        )
    )
    load_params_tmp = copy(load_params)  # Make shallow copy, so we can remove data_mask
    load_params_tmp.data_mask = {}  # Clear to avoid SPARK-5063 error
    load_params = deepcopy(load_params_tmp)  # deepcopy so we can modify it
    load_params.temporal_extent = normalize_temporal_extent(catalog.derive_temporal_extent(collection_id, load_params))

    spatial_extent = load_params.spatial_extent
    if spatial_extent is None or len(spatial_extent) == 0:
        spatial_extent = post_dry_run.get_global_extent(load_params=load_params, env=env)
        if spatial_extent:
            spatial_extent = spatial_extent.as_dict()
    if spatial_extent is None or len(spatial_extent) == 0:
        spatial_extent = metadata.get_overall_spatial_extent()
    load_params.spatial_extent = spatial_extent

    native_crs = metadata.get("cube:dimensions", "x", "reference_system", default="EPSG:4326")
    if isinstance(native_crs, dict):
        native_crs = native_crs.get("id", {}).get("code", None)
    if isinstance(native_crs, int):
        native_crs = f"EPSG:{native_crs}"
    if not isinstance(native_crs, str):
        return {
            "code": "InvalidNativeCRS",
            "message": f"Invalid native CRS {native_crs!r} for " f"collection {collection_id!r}",
        }

    number_of_temporal_observations: int = catalog.estimate_number_of_temporal_observations(
        collection_id,
        load_params,
    )

    band_names = load_params.bands
    if band_names:
        # Will convert aliases:
        band_names = metadata.filter_bands(band_names).band_names
    else:
        band_names = metadata.get("cube:dimensions", "bands", "values", default=["_at_least_assume_one_band_"])
    nr_bands = len(band_names)

    if collection_id == "TestCollection-LonLat4x4":
        # This layer is always 4x4 pixels, adapt resolution accordingly
        bbox_width = abs(spatial_extent["east"] - spatial_extent["west"])
        bbox_height = abs(spatial_extent["north"] - spatial_extent["south"])
        cell_width_latlon = bbox_width / 4
        cell_height_latlon = bbox_height / 4
        cell_width, cell_height = reproject_cellsize(
            spatial_extent,
            (cell_width_latlon, cell_height_latlon),
            "EPSG:4326",
            "Auto42001",
        )
    else:
        # Metadata is not always reliable, and there are cases where aliases are used, and the GSD is not found.
        # Using max_gsd is an easy workaround before we have a better solution.
        max_gsd = metadata.get_max_GSD_in_meters()
        if max_gsd is None:
            # The largest GSD I encountered was 25km. Double it as a very permissive guess:
            max_gsd = 50000
        default_gsd = (max_gsd, max_gsd)
        gsd_object = metadata.get_GSD_in_meters()
        if strict and not gsd_object:
            # Only in strict mode: the lenient mode (e.g. the extent check) keeps its permissive default.
            gsd_object = _metric_dimension_step(metadata)
        if isinstance(gsd_object, dict):
            gsd_in_meter_list = list(map(lambda x: gsd_object.get(x), band_names))
            gsd_in_meter_list = list(filter(lambda x: x is not None, gsd_in_meter_list))
            if not gsd_in_meter_list:
                if strict:
                    return {"code": "InternalError", "message": "Could not find GSD for any of the requested bands."}
                gsd_in_meter_list = [default_gsd] * nr_bands
        elif isinstance(gsd_object, tuple):
            gsd_in_meter_list = [gsd_object] * nr_bands
        else:
            if strict:
                return {"code": "InternalError", "message": "Could not find GSD."}
            gsd_in_meter_list = [default_gsd] * nr_bands

        # We need to convert GSD to resolution in order to take an average:
        px_per_m2_average_band = sum(map(lambda x: 1 / (x[0] * x[1]), gsd_in_meter_list)) / len(gsd_in_meter_list)
        px_per_m_average_band = pow(px_per_m2_average_band, 0.5)
        m_per_px_average_band = 1 / px_per_m_average_band

        res = (m_per_px_average_band, m_per_px_average_band)
        # Auto42001 is in meter
        cell_width, cell_height = reproject_cellsize(spatial_extent, res, "Auto42001", native_crs)

    return _LoadCollectionPixelParams(
        load_params=load_params,
        metadata=metadata,
        number_of_temporal_observations=number_of_temporal_observations,
        nr_bands=nr_bands,
        cell_width=cell_width,
        cell_height=cell_height,
        native_crs=native_crs,
        threshold_pixels=large_layer_threshold_in_pixels,
        sync_job=sync_job,
    )


def _metric_dimension_step(metadata: GeopysparkCubeMetadata) -> Optional[Tuple[float, float]]:
    """
    Pixel size from the `cube:dimensions` x/y step, when the collection's native CRS uses meters
    (e.g. "Auto42001" for UTM tiled collections like SENTINEL1_GRD), else None.
    """
    step = clean_number_pair(
        (
            metadata.get("cube:dimensions", "x", "step", default=None),
            metadata.get("cube:dimensions", "y", "step", default=None),
        )
    )
    if not step:
        return None
    crs = metadata.get_layer_crs()
    if crs == "Auto42001":
        return step
    try:
        axis_units = {axis.unit_name for axis in pyproj.CRS.from_user_input(crs).axis_info}
    except Exception:
        return None
    return step if axis_units == {"metre"} else None


def estimate_load_collection_pixels(
    collection_id: str,
    load_params: LoadParameters,
    env: EvalEnv,
    strict: bool = False,
    use_stac: bool = False,
    stac_time_budget: float = 2.0,
    ignore_resampling: bool = False,
    tile_based_geometries: bool = False,
) -> Tuple[Optional[float], Optional[dict]]:
    """
    Estimate the number of pixels a load_collection will load.

    :param strict: fail (return an error) when no GSD was found, instead of assuming a default.
    :param use_stac: use the STAC based estimate of the native dimension sizes (see `openeogeotrellis.stac.size_estimation`)
        where available, falling back on the legacy (heuristic) estimate per dimension.
    :param stac_time_budget: time budget (in seconds) of the STAC requests.
    :param ignore_resampling: estimate at the native resolution, ignoring `resample_spatial` (see `estimate_datacube_pixels`).
    :param tile_based_geometries: estimate the tiles covering the aggregation geometries (see `estimate_datacube_pixels`).
    :return: tuple (estimated_pixels, error). Exactly one of them is None.
    """
    if collection_id == "TestCollection-LonLat4x4":
        return 0, None
    params = _get_load_collection_pixel_params(collection_id, load_params, env, strict=strict)
    if isinstance(params, dict):
        return None, params
    native_dimension_sizes = None
    if use_stac:
        from openeogeotrellis.stac.size_estimation import (
            estimate_load_collection_dimension_sizes,
        )

        try:
            metadata_json = env.backend_implementation.catalog.get_collection_metadata(collection_id=collection_id)
            native_dimension_sizes = estimate_load_collection_dimension_sizes(
                metadata=metadata_json,
                spatial_extent=params.load_params.spatial_extent,
                temporal_extent=params.load_params.temporal_extent,
                time_budget=stac_time_budget,
                properties=params.load_params.properties,
            )
        except Exception as e:
            logger.warning(f"STAC based size estimation failed for {collection_id!r}, using legacy estimate: {e!r}")
    estimated_pixels, message = estimate_datacube_pixels(
        load_params=params.load_params,
        number_of_temporal_observations=params.number_of_temporal_observations,
        nr_bands=params.nr_bands,
        cell_width=params.cell_width,
        cell_height=params.cell_height,
        native_crs=params.native_crs,
        threshold_pixels=params.threshold_pixels,
        sync_job=params.sync_job,
        native_dimension_sizes=native_dimension_sizes,
        ignore_resampling=ignore_resampling,
        tile_based_geometries=tile_based_geometries,
    )
    if message:
        return None, {"code": "ExtentTooLarge", "message": f"collection_id {collection_id!r}: {message}"}
    return estimated_pixels, None


def compare_load_collection_size_estimates(
    collection_id: str, load_params: LoadParameters, env: EvalEnv, time_budget: float = 2.0
) -> dict:
    """
    Compare the legacy (heuristic) size estimate of a load_collection with the STAC based estimate
    (see `openeogeotrellis.stac.size_estimation`), e.g. for "shadow mode" logging.

    Note that the STAC based estimate is at native resolution (it does not take resampling into account yet),
    and is based on the bounding box (it does not take aggregation geometries into account).

    :return: dict with the legacy and STAC based estimates (values None when not available)
    """
    # Local import to avoid import time overhead and circularity issues
    from openeogeotrellis.stac.size_estimation import (
        estimate_load_collection_dimension_sizes,
        get_stac_collection_url,
    )

    params = _get_load_collection_pixel_params(collection_id, load_params, env, strict=True)
    if isinstance(params, dict):
        return {"collection_id": collection_id, "error": params}
    metadata = env.backend_implementation.catalog.get_collection_metadata(collection_id=collection_id)
    stac_url = get_stac_collection_url(metadata)
    stac_estimate = estimate_load_collection_dimension_sizes(
        metadata=metadata,
        spatial_extent=params.load_params.spatial_extent,
        temporal_extent=params.load_params.temporal_extent,
        time_budget=time_budget,
        properties=params.load_params.properties,
    )
    stac_pixels = None
    if stac_estimate and None not in (stac_estimate.x, stac_estimate.y, stac_estimate.t):
        stac_pixels = float(stac_estimate.x * stac_estimate.y * stac_estimate.t * params.nr_bands)

    # Note: `estimate_datacube_pixels` modifies the spatial extent in place
    legacy_pixels, legacy_message = estimate_datacube_pixels(
        load_params=deepcopy(params.load_params),
        number_of_temporal_observations=params.number_of_temporal_observations,
        nr_bands=params.nr_bands,
        cell_width=params.cell_width,
        cell_height=params.cell_height,
        native_crs=params.native_crs,
        threshold_pixels=params.threshold_pixels,
        sync_job=params.sync_job,
    )
    return {
        "collection_id": collection_id,
        "nr_bands": params.nr_bands,
        "legacy": {
            "pixels": legacy_pixels,
            "t": params.number_of_temporal_observations,
            "message": legacy_message,
        },
        "stac": {
            "url": stac_url,
            "x": stac_estimate and stac_estimate.x,
            "y": stac_estimate and stac_estimate.y,
            "t": stac_estimate and stac_estimate.t,
            "pixels": stac_pixels,
        },
    }


def extra_validation_load_collection(collection_id: str, load_params: LoadParameters, env: EvalEnv) -> Iterable[dict]:
    if collection_id == "TestCollection-LonLat4x4":
        # No need to check on artificial debug layer
        return
    params = _get_load_collection_pixel_params(collection_id, load_params, env)
    if isinstance(params, dict):
        yield params
        return
    load_params = params.load_params
    metadata = params.metadata
    temporal_extent = load_params.temporal_extent
    spatial_extent = load_params.spatial_extent
    allow_check_missing_products = smart_bool(env.get("allow_check_missing_products", True))

    is_layer_too_large_message = is_layer_too_large(
        load_params=load_params,
        number_of_temporal_observations=params.number_of_temporal_observations,
        nr_bands=params.nr_bands,
        cell_width=params.cell_width,
        cell_height=params.cell_height,
        native_crs=params.native_crs,
        threshold_pixels=params.threshold_pixels,
        sync_job=params.sync_job,
    )
    if is_layer_too_large_message:
        yield {"code": "ExtentTooLarge", "message": f"collection_id {collection_id!r}: {is_layer_too_large_message}"}
    elif allow_check_missing_products and metadata.get("_vito", "data_source", "check_missing_products", default=None):
        # Only check missing products when extent is not too large
        properties = load_params.properties

        products = check_missing_products(
            collection_metadata=metadata,
            temporal_extent=temporal_extent,
            spatial_extent=spatial_extent,
            properties=properties,
        )
        if products:
            for p in products:
                yield {
                    "code": "MissingProduct",
                    "message": f"Tile {p!r} in collection {collection_id!r} is not available."
                }

def is_layer_too_large(
        load_params: LoadParameters,
        number_of_temporal_observations: int,
        nr_bands: int,
        cell_width: float,
        cell_height: float,
        native_crs: str,
        threshold_pixels: int = LARGE_LAYER_THRESHOLD_IN_PIXELS,
        sync_job: bool = False,
):
    """
    Estimates the number of pixels that will be required to load this layer
    and returns a message if it exceeds the threshold.

    :param threshold_pixels: Threshold in pixels.
    See `estimate_datacube_pixels` for the other parameters.

    :return: A message if the layer exceeds the threshold in pixels (or the request is invalid). None otherwise.
    """
    estimated_pixels, message = estimate_datacube_pixels(
        load_params=load_params,
        number_of_temporal_observations=number_of_temporal_observations,
        nr_bands=nr_bands,
        cell_width=cell_width,
        cell_height=cell_height,
        native_crs=native_crs,
        threshold_pixels=threshold_pixels,
        sync_job=sync_job,
    )
    if message:
        return message
    if estimated_pixels > threshold_pixels:
        return (
            f"Requested extent is too large to process. Estimated number of pixels: {estimated_pixels:.2e}, "
            f"threshold: {threshold_pixels:.2e}."
        )
    return None


def estimate_datacube_pixels(
    load_params: LoadParameters,
    number_of_temporal_observations: int,
    nr_bands: int,
    cell_width: float,
    cell_height: float,
    native_crs: str,
    threshold_pixels: int = LARGE_LAYER_THRESHOLD_IN_PIXELS,
    sync_job: bool = False,
    native_dimension_sizes: Optional["DimensionSizeEstimate"] = None,
    ignore_resampling: bool = False,
    tile_based_geometries: bool = False,
) -> Tuple[Optional[float], Optional[str]]:
    """
    Estimates the number of pixels that will be required to load this layer.

    :param load_params: Requested load parameters.
    :param number_of_temporal_observations: Requested number of temporal observations.
    :param nr_bands: Requested number of bands.
    :param cell_width: Width of the cells/pixels.
    :param cell_height: Height of the cells/pixels.
    :param native_crs: Native CRS of the layer.
    :param sync_job: Is sync job.
    :param threshold_pixels: Threshold in pixels. Only when the bounding box based estimate exceeds it,
        the (more expensive) estimate based on the aggregation geometries is calculated and used instead.
    :param native_dimension_sizes: (e.g. STAC based) estimate of the native dimension sizes, overriding
        the number of temporal observations and (unless resampled) the number of pixels along x and y.
    :param ignore_resampling: estimate at the native resolution and CRS, ignoring the target resolution and CRS
        of `resample_spatial`: e.g. to estimate the amount of data to read rather than the size of the resampled cube.
    :param tile_based_geometries: regardless of `threshold_pixels`, estimate the pixels of the distinct
        `GEOMETRY_TILE_SIZE` tiles covering the aggregation geometries (as only those are read; unlike the
        area based estimate, this is not zero for points), capped by the bounding box based estimate.

    :return: tuple (estimated_pixels, message). If the request is invalid, estimated_pixels is None
             and message describes the problem. Otherwise message is None.
    """
    geometries = load_params.aggregate_spatial_geometries
    spatial_extent = load_params.spatial_extent
    srs = spatial_extent.get("crs", 'EPSG:4326')
    if isinstance(srs, int):
        srs = 'EPSG:%s' % str(srs)
    elif isinstance(srs, dict):
        if srs["name"] == 'AUTO 42001 (Universal Transverse Mercator)':
            srs = 'Auto42001'

    spatial_extent["crs"] = srs
    if message := get_extent_warning_message(spatial_extent):
        return None, f"Problem with spatial extent: {message}"

    if native_dimension_sizes and native_dimension_sizes.t:
        number_of_temporal_observations = native_dimension_sizes.t
    native_xy = (
        (native_dimension_sizes.x, native_dimension_sizes.y)
        if native_dimension_sizes and native_dimension_sizes.x and native_dimension_sizes.y
        else None
    )

    target_crs = native_crs
    # Resampling process overwrites native_crs and resolution from metadata.
    if load_params.target_resolution is not None and not ignore_resampling:
        # This can happen with e.g. resample_spatial(resolution=0, projection=4326)
        if load_params.target_resolution[0] != 0.0 and load_params.target_resolution[1] != 0.0:
            cell_width = float(load_params.target_resolution[0])
            cell_height = float(load_params.target_resolution[1])
            native_xy = None
            if load_params.target_crs is not None:
                target_crs = load_params.target_crs

    if isinstance(target_crs, dict):
        target_crs = target_crs.get("id", {}).get("code", None)
    if target_crs is None:
        raise InternalException("No native CRS found during pixel estimation.")
    if target_crs == "Auto42001":
        west, south = spatial_extent["west"], spatial_extent["south"]
        east, north = spatial_extent["east"], spatial_extent["north"]
        target_crs = "EPSG:%s" % str(auto_utm_epsg_for_geometry(box(west, south, east, north), srs))
    else:
        target_crs = pyproj.CRS.from_user_input(target_crs).to_epsg()
    if isinstance(target_crs, int):
        target_crs = "EPSG:%s" % str(target_crs)
    if srs != target_crs:
        target_is_utm = target_crs == "Auto42001" or target_crs.startswith("EPSG:326")
        if srs == "EPSG:4326" and target_is_utm:
            if spatial_extent["north"] > 85 or spatial_extent["south"] < -85:
                return (
                    None,
                    f"Requested spatial extent is outside the valid range for UTM reprojection to {target_crs}.",
                )
        spatial_extent = reproject_bounding_box(spatial_extent, from_crs=srs, to_crs=target_crs)
        if msg := get_extent_warning_message(spatial_extent):
            return None, f"Problem with spatial extent after reprojection to {target_crs}: {msg}"

    bbox_width = abs(spatial_extent["east"] - spatial_extent["west"])
    bbox_height = abs(spatial_extent["north"] - spatial_extent["south"])

    if native_xy:
        pixels_width, pixels_height = native_xy
        if bbox_width > 0 and bbox_height > 0:
            # Effective cell size, e.g. for the geometry based estimate below
            cell_width, cell_height = bbox_width / pixels_width, bbox_height / pixels_height
    else:
        pixels_width = bbox_width / cell_width
        pixels_height = bbox_height / cell_height
    if sync_job and (pixels_width > 20000 or pixels_height > 20000) and not geometries:
        return (
            None,
            f"Requested spatial extent is too large for a sync job {pixels_width:.0f}x{pixels_height:.0f} pixels. Max size: (20000x20000).",
        )

    estimated_pixels = pixels_width * pixels_height * number_of_temporal_observations * nr_bands
    logger.debug(
        f"estimate_datacube_pixels {estimated_pixels=} ({bbox_width=} {bbox_height=} {cell_width=} {cell_height=} {number_of_temporal_observations=} {nr_bands=})"
    )
    use_geometries = estimated_pixels > threshold_pixels or tile_based_geometries
    if use_geometries and geometries and not isinstance(geometries, dict):
        # Threshold is exceeded, but only the pixels in the geometries will be loaded if they are provided.
        # For performance, we estimate the area using a simple bounding box around each polygon.
        if isinstance(geometries, DriverVectorCube):
            geometry_list = [geometries.to_multipolygon()]
        elif isinstance(geometries, DelayedVector):
            geometry_list = list(geometries.geometries)
        elif isinstance(geometries, BaseGeometry):
            geometry_list = [geometries]
        else:
            raise TypeError(f"Unsupported geometry type: {type(geometries)}")
        geometry_cell_width, geometry_cell_height = cell_width, cell_height
        if target_crs != "EPSG:4326":
            # Geojson is always in 4326. Reproject the cell bbox from native to 4326 so we can calculate the area.
            cell_bbox = {"west": 0, "east": cell_width, "south": 0, "north": cell_height, "crs": target_crs}
            cell_bbox = reproject_bounding_box(cell_bbox, from_crs=target_crs, to_crs="EPSG:4326")
            geometry_cell_width = abs(cell_bbox["east"] - cell_bbox["west"])
            geometry_cell_height = abs(cell_bbox["north"] - cell_bbox["south"])
        if tile_based_geometries:
            surface_area_pixels = _geometry_tile_pixels(geometry_list, geometry_cell_width, geometry_cell_height)
        else:
            geometries_area = calculate_rough_area(geometry_list)
            surface_area_pixels = geometries_area / (geometry_cell_width * geometry_cell_height)
        geometries_pixels = surface_area_pixels * number_of_temporal_observations * nr_bands
        logger.debug(
            f"estimate_datacube_pixels {geometries_pixels=} ({surface_area_pixels=} {tile_based_geometries=} {geometry_cell_width=} {geometry_cell_height=} {number_of_temporal_observations=} {nr_bands=})"
        )
        estimated_pixels = min(estimated_pixels, geometries_pixels) if tile_based_geometries else geometries_pixels
    return estimated_pixels, None


# Size (in pixels) of the tiles that are read for a load_collection with aggregation geometries.
GEOMETRY_TILE_SIZE = 128


def _geometry_tile_pixels(geometries: Iterable[BaseGeometry], cell_width: float, cell_height: float) -> float:
    """
    Number of pixels in the distinct `GEOMETRY_TILE_SIZE` tiles of a tile grid (aligned to the CRS origin)
    that intersect the bounding box of each (part of a) geometry. Tiles shared by nearby geometries are counted once.
    """
    tile_width = cell_width * GEOMETRY_TILE_SIZE
    tile_height = cell_height * GEOMETRY_TILE_SIZE
    tiles = set()
    extra_tiles = 0

    def add(geometry: BaseGeometry):
        nonlocal extra_tiles
        if hasattr(geometry, "geoms"):
            for part in geometry.geoms:
                add(part)
        elif not geometry.is_empty:
            minx, miny, maxx, maxy = geometry.bounds
            col_min, col_max = math.floor(minx / tile_width), math.floor(maxx / tile_width)
            row_min, row_max = math.floor(miny / tile_height), math.floor(maxy / tile_height)
            count = (col_max - col_min + 1) * (row_max - row_min + 1)
            if count > 10_000:
                # Large geometries rarely overlap with others: avoid enumerating their tiles.
                extra_tiles += count
            else:
                tiles.update((col, row) for col in range(col_min, col_max + 1) for row in range(row_min, row_max + 1))

    for geometry in geometries:
        add(geometry)
    return (len(tiles) + extra_tiles) * GEOMETRY_TILE_SIZE**2


def _get_sar_backscatter_arguments(load_params: LoadParameters, env: EvalEnv) -> SarBackscatterArgs:
    """
    Get SarBackscatterArgs from LoadParameters if available,
    otherwise: look in process registry schema to pick defaults that
    are possibly overridden in deployment configuration.
    """
    if load_params.sar_backscatter:
        sar_backscatter_arguments = load_params.sar_backscatter
    else:
        try:
            # TODO: is it possible to avoid hardcoding `GpsProcessing` here?
            #       Note that `env.get("backend_implementation").processing` is not available here anymore
            #       because of that WhiteListEvalEnv caching business.
            #       Also note that this requires a local import to break an import cycle between
            #       openeogeotrellis.backend and openeogeotrellis.layercatalog
            import openeogeotrellis.backend
            processing = openeogeotrellis.backend.GpsProcessing()
            api_version = env.openeo_api_version()
            sar_backscatter_arguments = processing.get_default_sar_backscatter_arguments(api_version=api_version)
        except Exception as e:
            logger.warning(f"_get_sar_backscatter_arguments failed: {e!r}")
            sar_backscatter_arguments = SarBackscatterArgs()
    return sar_backscatter_arguments


if __name__ == "__main__":
    dump_layer_catalog()
