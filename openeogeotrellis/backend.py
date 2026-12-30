import sys
import concurrent.futures
import contextvars
import datetime as dt
import json
import logging
import os
import re
import shutil
import socket
import subprocess
import tempfile
import threading
import time
import traceback
import urllib
import uuid
import zipfile
import importlib.metadata
from copy import deepcopy
from decimal import Decimal
from functools import cache, lru_cache, partial, reduce
from pathlib import Path
from subprocess import CalledProcessError
from typing import Callable, Dict, Iterable, List, Optional, Tuple, Union, Set, Any
from urllib.parse import urlparse

import flask
import geopyspark as gps
import kazoo.exceptions
import openeo.udf
import pystac
import requests
import shapely.geometry.base
from deprecated import deprecated
from geopyspark import LayerType, Pyramid, TiledRasterLayer

import openeo_driver.util.changelog
from openeo.internal.process_graph_visitor import ProcessGraphVisitor
from openeo.metadata import BandDimension, Dimension, SpatialDimension, TemporalDimension
from openeo.util import TimingLogger, deep_get, dict_no_none, repr_truncate, rfc3339, str_truncate, Rfc3339
from openeo.utils.version import ComparableVersion
from openeo_driver import backend
from openeo_driver.backend import BatchJobs
from openeo_driver.backend import (
    BatchJobMetadata,
    ErrorSummary,
    LoadParameters,
    OidcProvider,
    ServiceMetadata,
    JobListing, BatchJobResultMetadata,
)
from openeo_driver.config.load import ConfigGetter
from openeo_driver.constants import ASSET_PROPERTY, DEFAULT_LOG_LEVEL_RETRIEVAL, DEFAULT_LOG_LEVEL_PROCESSING
from openeo_driver.datacube import DriverDataCube, DriverVectorCube
from openeo_driver.datastructs import SarBackscatterArgs
from openeo_driver.delayed_vector import DelayedVector
from openeo_driver.dry_run import SourceConstraint, SourceId, DryRunDataCube, DryRunDataTracer, DataSource
from openeo_driver.errors import (
    InternalException,
    JobNotFinishedException,
    OpenEOApiException,
    ServiceUnsupportedException,
    ProcessParameterInvalidException,
    ProcessUnsupportedException,
)
from openeo_driver.jobregistry import (
    DEPENDENCY_STATUS,
    JOB_STATUS,
    ElasticJobRegistry,
    PARTIAL_JOB_STATUS,
    build_elastic_job_registry,
    get_ejr_credentials_from_env,
)
from openeo_driver.ProcessGraphDeserializer import (
    ENV_FINAL_RESULT,
    ENV_SAVE_RESULT,
    ConcreteProcessing,
    _extract_load_parameters,
    ENV_MAX_BUFFER,
    ENV_DRY_RUN_TRACER,
    ENV_SOURCE_CONSTRAINTS,
)
from openeo_driver.processgraph import ProcessGraphFlatDict
from openeo_driver.save_result import ImageCollectionResult
from openeo_driver.users import User
from openeo_driver.util.date_math import now_utc
from openeo_driver.util.geometry import BoundingBox
from openeo_driver.util.http import requests_with_retry
from openeo_driver.util.utm import area_in_square_meters
from openeo_driver.utils import EvalEnv, generate_unique_id, to_hashable, WhiteListEvalEnv, smart_bool
from openeogeotrellis.job_results.result_metadata import CollectUniqueProcessIdsVisitor, convert_legacy_properties
from pandas import Timedelta
from py4j.java_gateway import JVMView
from py4j.protocol import Py4JJavaError
from pyspark import SparkContext
from pyspark.util import _parse_memory
from shapely.geometry import Polygon
from urllib3 import Retry
from xarray import DataArray
import numpy as np

import openeogeotrellis
import openeogeotrellis._backend.post_dry_run
from openeo_driver.views import OPENEO_API_VERSION_DEFAULT
from openeogeotrellis import sentinel_hub, load_stac, datacube_parameters, query_stac
from openeogeotrellis.config import get_backend_config
from openeogeotrellis.config.s3_config import S3Config
from openeogeotrellis.configparams import ConfigParams
from openeogeotrellis.constants import DUMMY_STAC_URL, EVAL_ENV_KEY, JOB_OPTION_LOG_LEVEL
from openeogeotrellis.geopysparkcubemetadata import Band
from openeogeotrellis.geopysparkdatacube import GeopysparkCubeMetadata, GeopysparkDataCube
from openeogeotrellis.integrations.credit_check import ExecutionDetails, get_etl_organization_id_str
from openeogeotrellis.integrations.credit_check_registry import get_batch_execution_details
from openeogeotrellis.integrations.etl_api import ETL_API_STATE, ETL_API_STATUS
from openeogeotrellis.integrations.identity import IDP_TOKEN_ISSUER
from openeogeotrellis.integrations.hadoop import setup_kerberos_auth
from openeogeotrellis.integrations.kubernetes import (
    k8s_job_name, kube_client,
    truncate_job_id_k8s,
    k8s_render_manifest_template,
    k8s_finalize_pod_templates,
    k8s_get_batch_job_cfg_secret_name,
    k8s_set_secret_owner_reference,
    truncate_user_id_k8s,
    ensure_kubernetes_config,
)
from openeogeotrellis.integrations.s3proxy.asset_urls import PresignedS3AssetUrls
from openeogeotrellis.integrations.s3proxy.exceptions import ProxyException, S3ProxyUnsupportedBucketType
from openeogeotrellis.integrations.s3proxy.s3_shared_context import presign_s3_urls_for_internal_usage
from openeogeotrellis.integrations.stac_auth import stac_api_auth_state
from openeogeotrellis.integrations.job_storage import get_job_storage, get_results_metadata_key, JobStorage
from openeogeotrellis.integrations.stac import ResilientStacIO
from openeogeotrellis.integrations.traefik import Traefik
from openeogeotrellis.integrations.yarn_jobrunner import YARNBatchJobRunner
from openeogeotrellis.job_costs_calculator import CostsDetails, DynamicEtlApiJobCostCalculator
from openeogeotrellis.job_option_tuning import JobProfile, determine_auto_job_options
from openeogeotrellis.job_options import JobOptions, K8SOptions, JOB_OPTION_DISABLE
from openeogeotrellis.job_registry import (
    DoubleJobRegistry,
    get_deletable_dependency_sources,
)
from openeogeotrellis.layercatalog import (
    GeoPySparkLayerCatalog,
    get_layer_catalog,
    compare_load_collection_size_estimates,
    estimate_load_collection_pixels,
    extra_validation_load_collection,
    WHITELIST,
)
from openeogeotrellis.logs import elasticsearch_logs
from openeogeotrellis.stac.size_estimation import estimate_load_collection_pixels_from_stac
from openeogeotrellis.ml.geopysparkmlmodel import GeopysparkMlModel
from openeogeotrellis.ml.modelloader import ModelLoader
from openeogeotrellis.processgraphvisiting import GeotrellisTileProcessGraphVisitor, SingleNodeUDFProcessGraphVisitor
from openeogeotrellis.sentinel_hub.batchprocessing import SentinelHubBatchProcessing
from openeogeotrellis.sentinel_hub.dependencies import SentinelHubDependencies
from openeogeotrellis.service_registry import (
    AbstractServiceRegistry,
    InMemoryServiceRegistry,
    SecondaryService,
    ServiceEntity,
    ZooKeeperServiceRegistry,
)
from openeogeotrellis.stac.own_job import extract_own_job_info
from openeogeotrellis.stac.partialjobresults import PartialJobResults
from openeogeotrellis.stac.stac_object_fetching import stac_requests_session
from openeogeotrellis.udf import (
    run_udf_code,
    UDF_PYTHON_DEPENDENCIES_FOLDER_NAME,
    UDF_PYTHON_DEPENDENCIES_ARCHIVE_NAME,
    collect_udfs,
    UdfRuntimeSpecified,
)
from openeogeotrellis.udf.udf_runtime_images import UdfRuntimeImageRepository
from openeogeotrellis.user_defined_process_repository import (
    InMemoryUserDefinedProcessRepository,
    ZooKeeperUserDefinedProcessRepository,
)
from openeogeotrellis.job_results.util import BadlyHashable, relative_asset_path
from openeo_driver.util.logging import AUDIENCE_DEVELOPER, AUDIENCE_USER, DeveloperLogger
from openeogeotrellis.util.byteunit import byte_string_as
from openeogeotrellis.utils import (
    dict_merge_recursive,
    get_jvm,
    map_optional,
    mdc_include,
    mdc_remove,
    normalize_temporal_extent,
    reproject_cellsize,
    single_value,
    to_projected_polygons,
    typechecked,
    zk_client,
)
from openeogeotrellis.vault import Vault

JOB_METADATA_FILENAME = "job_metadata.json"

logger = logging.getLogger(__name__)
_dev_log = DeveloperLogger(logger)

class GpsSecondaryServices(backend.SecondaryServices):
    """Secondary Services implementation for GeoPySpark backend"""

    def __init__(self, service_registry: AbstractServiceRegistry):
        self.service_registry = service_registry

    def service_types(self) -> dict:
        return {
            "WMTS": {
                "title": "Web Map Tile Service",
                "configuration": {
                    "version": {
                        "type": "string",
                        "description": "The WMTS version to use.",
                        "default": "1.0.0",
                        "enum": [
                            "1.0.0"
                        ]
                    },
                    "colormap": {
                        "type": "string",
                        "description": "The colormap to apply to single band layers",
                        "default": "YlGn"
                    }
                },
                "process_parameters": [
                    # TODO: we should at least have bbox and time range parameters here
                ],
                "links": [],
            }
        }

    def list_services(self, user_id: str) -> List[ServiceMetadata]:
        return list(self.service_registry.get_metadata_all(user_id).values())

    def service_info(self, user_id: str, service_id: str) -> ServiceMetadata:
        return self.service_registry.get_metadata(user_id=user_id, service_id=service_id)

    def remove_service(self, user_id: str, service_id: str) -> None:
        self.service_registry.stop_service(user_id=user_id, service_id=service_id)
        self._unproxy_service(service_id)

    def remove_services_before(self, upper: dt.datetime) -> None:
        user_services = self.service_registry.get_metadata_all_before(upper)

        for user_id, service in user_services:
            self.service_registry.stop_service(user_id=user_id, service_id=service.id)
            self._unproxy_service(service.id)

    def _create_service(self, user_id: str, process_graph: dict, service_type: str, api_version: str,
                       configuration: dict) -> str:
        # TODO: reduce code duplication between this and start_service()
        from openeo_driver.ProcessGraphDeserializer import evaluate

        if service_type.lower() != 'wmts':
            raise ServiceUnsupportedException(service_type)

        service_id = generate_unique_id(prefix="s")

        image_collection = evaluate(
            process_graph,
            env=EvalEnv({
                'version': api_version,
                'pyramid_levels': 'all',
                "backend_implementation": GeoPySparkBackendImplementation(),
            })
        )

        if (isinstance(image_collection, ImageCollectionResult)):
            image_collection = image_collection.cube
        elif(not isinstance(image_collection,GeopysparkDataCube)):
            logger.info("Can not create service for: " + str(image_collection))
            raise OpenEOApiException("Can not create service for: " + str(image_collection))

        wmts_base_url = os.getenv("WMTS_BASE_URL_PATTERN", "http://openeo.vgt.vito.be/openeo/services/%s") % service_id

        self.service_registry.persist(
            user_id,
            ServiceMetadata(
                id=service_id,
                process={"process_graph": process_graph},
                url=wmts_base_url + "/service/wmts",
                type=service_type,
                enabled=True,
                attributes={},
                configuration=configuration,
                created=now_utc(),
            ),
            api_version,
        )

        secondary_service = self._wmts_service(image_collection, configuration, wmts_base_url)

        self.service_registry.register(service_id, secondary_service)
        self._proxy_service(service_id, secondary_service.host, secondary_service.port)

        return service_id

    def start_service(self, user_id: str, service_id: str) -> None:
        from openeo_driver.ProcessGraphDeserializer import evaluate

        service: ServiceEntity = self.service_registry.get(user_id=user_id, service_id=service_id)
        service_metadata: ServiceMetadata = service.metadata

        service_type = service_metadata.type
        process_graph = service_metadata.process["process_graph"]
        api_version = service.api_version
        configuration = service_metadata.configuration

        if service_type.lower() != 'wmts':
            raise ServiceUnsupportedException(service_type)

        image_collection: GeopysparkDataCube = evaluate(
            process_graph,
            env=EvalEnv({
                'version': api_version,
                'pyramid_levels': 'all',
                "backend_implementation": GeoPySparkBackendImplementation(),
            })
        )

        wmts_base_url = os.getenv('WMTS_BASE_URL_PATTERN', 'http://openeo.vgt.vito.be/openeo/services/%s') % service_id

        secondary_service = self._wmts_service(image_collection, configuration, wmts_base_url)

        self.service_registry.register(service_id, secondary_service)
        self._proxy_service(service_id, secondary_service.host, secondary_service.port)

    def _wmts_service(self, image_collection, configuration: dict, wmts_base_url: str) -> SecondaryService:
        random_port = 0

        jvm = get_jvm()
        wmts = jvm.be.vito.eodata.gwcgeotrellis.wmts.WMTSServer.createServer(random_port, wmts_base_url)
        logger.info('Created WMTSServer: {w!s} ({u!s}/service/wmts, {p!r})'.format(w=wmts, u=wmts.getURI(), p=wmts.getPort()))

        if "colormap" in configuration:
            max_zoom = image_collection.pyramid.max_zoom
            min_zoom = min(image_collection.pyramid.levels.keys())
            reduced_resolution = max(min_zoom,max_zoom-4)
            if reduced_resolution not in image_collection.pyramid.levels:
                reduced_resolution = min_zoom
            histogram = image_collection.pyramid.levels[reduced_resolution].get_histogram()
            matplotlib_name = configuration.get("colormap", "YlGn")

            #color_map = gps.ColorMap.from_colors(breaks=[x for x in range(0,250)], color_list=gps.get_colors_from_matplotlib("YlGn"))
            color_map = gps.ColorMap.build(histogram, matplotlib_name)
            srdd_dict = {k: v.srdd.rdd() for k, v in image_collection.pyramid.levels.items()}
            wmts.addPyramidLayer("RDD", srdd_dict,color_map.cmap)
        else:
            srdd_dict = {k: v.srdd.rdd() for k, v in image_collection.pyramid.levels.items()}
            wmts.addPyramidLayer("RDD", srdd_dict)

        # TODO what is this host logic about?
        host = [l for l in
                          ([ip for ip in socket.gethostbyname_ex(socket.gethostname())[2] if not ip.startswith("127.")][:1],
                           [[(s.connect(('8.8.8.8', 53)), s.getsockname()[0], s.close()) for s in
                             [socket.socket(socket.AF_INET, socket.SOCK_DGRAM)]][0][1]])
                          if l][0][0]

        return SecondaryService(host=host, port=wmts.getPort(), server=wmts)

    def restore_services(self):
        for user_id, service_metadata in self.service_registry.get_metadata_all_before(upper=dt.datetime.max):
            if service_metadata.enabled:
                try:
                    self.start_service(user_id=user_id, service_id=service_metadata.id)
                except:
                    logger.exception("Error while restoring service: " + str(service_metadata))

    def _proxy_service(self, service_id, host, port):
        if not ConfigParams().is_ci_context:
            with zk_client() as zk:
                Traefik(zk).proxy_service(service_id, host, port)

    def _unproxy_service(self, service_id):
        if not ConfigParams().is_ci_context:
            with zk_client() as zk:
                Traefik(zk).unproxy_service(service_id)


class GeoPySparkBackendImplementation(backend.OpenEoBackendImplementation):
    def __init__(
        self,
        use_zookeeper: bool = True,
        batch_job_output_root: Optional[Path] = None,
        use_job_registry: bool = True,
        elastic_job_registry: Optional[ElasticJobRegistry] = None,
        do_ejr_health_check: bool = True,
    ):
        # TODO #283 #285: eliminate is_ci_context, use some kind of config structure
        if not use_zookeeper or ConfigParams().is_ci_context:
            user_defined_processes = InMemoryUserDefinedProcessRepository()
        else:
            user_defined_processes = ZooKeeperUserDefinedProcessRepository(
                hosts=get_backend_config().zookeeper_hosts,
                zk_client_reuse=get_backend_config().udp_registry_zookeeper_client_reuse,
            )

        requests_session = requests_with_retry(total=3, backoff_factor=2)
        vault = Vault(get_backend_config().vault_addr, requests_session)

        catalog = get_layer_catalog(vault=vault)

        jvm = get_jvm()

        conf = SparkContext.getOrCreate().getConf()
        principal = conf.get("spark.yarn.principal", conf.get("spark.kerberos.principal"))
        key_tab = conf.get("spark.yarn.keytab", conf.get("spark.kerberos.keytab"))

        if use_job_registry and not elastic_job_registry:
            # TODO #236/#498 avoid this fallback and just make sure it is always set when necessary
            _dev_log.debug("No elastic_job_registry given to GeoPySparkBackendImplementation, creating one")
            elastic_job_registry = get_elastic_job_registry(
                requests_session=requests_session, do_health_check=do_ejr_health_check
            )

        udf_runtimes = GpsUdfRuntimes()

        super().__init__(
            catalog=catalog,
            batch_jobs=GpsBatchJobs(
                catalog=catalog,
                udf_runtimes=udf_runtimes,
                jvm=jvm,
                principal=principal,
                key_tab=key_tab,
                vault=vault,
                output_root_dir=batch_job_output_root,
                elastic_job_registry=elastic_job_registry,
            ),
            user_defined_processes=user_defined_processes,
            processing=GpsProcessing(),
            udf_runtimes=udf_runtimes,
        )

        self._principal = principal
        self._key_tab = key_tab

    def capabilities_billing(self) -> dict:
        return {
            "currency": "credits",
        }

    def postprocess_capabilities(self, capabilities: dict) -> dict:
        extras = get_backend_config().capabilities_extras
        if extras:
            for key, value in extras.items():
                if key not in capabilities:
                    capabilities[key] = value
                elif key == "links":
                    capabilities["links"] += value
                else:
                    # TODO: handle more merging cases
                    logger.warning(f"postprocess_capabilities: unsupported merging of {key=}")
        return capabilities

    def health_check(self, options: Optional[dict] = None) -> dict:
        mode = (options or {}).get("mode", "spark")
        if mode == "spark":
            # Check if we have a working (Py)Spark context
            sc = SparkContext.getOrCreate()
            count = sc.parallelize([1, 2, 3], numSlices=2).map(lambda x: x * x).sum()
            res = {"mode": "spark", "status": "OK" if count == 14 else "FAIL", "count": count}
        elif mode == "jvm":
            # Check if we have a working jvm context
            jvm = get_jvm()
            pi = jvm.Math.PI
            res = {"mode": "jvm", "status": "OK" if repr(pi).startswith("3.14") else "FAIL", "pi": repr(jvm.Math.PI)}
        else:
            res = {"mode": "basic", "status": "OK"}
        return res

    def oidc_providers(self) -> List[OidcProvider]:
        return get_backend_config().oidc_providers

    def file_formats(self) -> dict:
        colormap_properties = {
            "anyOf": [
                {"type": "integer", "minimum": 0, "maximum": 4294967295},
                {
                    "type": "array",
                    "items": {"type": "number", "minimum": 0, "maximum": 1},
                    "minItems": 4,
                    "maxItems": 4,
                },
            ]
        }
        return {
            "input": {
                "GeoJSON": {
                    "title": "GeoJSON",
                    "description": "GeoJSON allows sending vector data as part of your JSON request. GeoJSON is always in EPSG:4326. ",
                    "gis_data_types": ["vector"],
                    "parameters": {},
                },
                "Parquet": {
                    "title": "(Geo)Parquet",
                    "description": "GeoParquet is an efficient binary format, to distribute large amounts of vector data.",
                    "gis_data_types": ["vector"],
                    "parameters": {},
                },
                "FlatGeobuf": {
                    "title": "FlatGeobuf",
                    "description": "Cloud-native binary vector format with optional spatial index. Supports S3 access via /vsis3/.",
                    "gis_data_types": ["vector"],
                    "parameters": {},
                },
                "GPKG": {
                    "title": "GeoPackage",
                    "description": "GeoPackage is an open, standards-based, platform-independent, portable, self-describing, compact format for transferring geospatial information.",
                    "gis_data_types": ["vector"],
                    "parameters": {},
                },
                "GTiff": {
                    "title": "GeoTiff",
                    "description": "Geotiff is one of the most widely supported formats. This backend allows reading from Geotiff to create raster data cubes.",
                    "gis_data_types": ["raster"],
                    "parameters": {}
                }
            },
            "output": {
                "GTiff": {
                    "title": "GeoTiff",
                    "description": "Cloud Optimized Geotiff is one of the most widely supported formats and thus a popular choice for further dissemination. This implementation stores all bands in one file, and creates one file per timestamp in your datacube.",
                    "gis_data_types": ["raster"],
                    "parameters": {
                        "tile_grid": {
                            "type": ["string", "null"],
                            "description": (
                                "Batch jobs only. By default, output is not split into grid cells. "
                                "With a grid, each GeoTIFF covers one cell aligned to the raster pixels, "
                                "with NoData padding where data is missing. For example, wgs84-1degree "
                                "uses one-degree cells bounded by whole degrees of longitude and latitude. "
                                "Spatial files are named <prefix>_<cell>.tif (e.g. openEO_N50E001.tif). "
                                "With a time dimension, one file per cell and date is named <prefix>_<date>_<cell>.tif."
                            ),
                            "default": None,
                            "enum": ["wgs84-1degree", "utm-100km", "utm-20km", "utm-10km"]
                        },
                        "ZLEVEL": {
                            "type": "integer",
                            "description": "Specifies the compression level used for compression. For deflate compression, use a number from 1 (lowest/fastest) to 9 (highest/slowest). For zstd compression, use a number from -7 (lowest/fastest) to 22 (highest/slowest).",
                            "default": 6
                        },
                        "compression": {
                            "type": "string",
                            "description": "Specifies the compression algorithm to use.",
                            "default": "deflate",
                            "enum": ["deflate", "zstd"]
                        },
                        "predictor": {
                            "type": "integer",
                            "description": "Specifies the GTiff prediction type: 1 (none), 2 ((integer) horizontal differencing) or 3 (floating point prediction)",
                            "default": 1
                        },
                        "sample_by_feature": {
                            "type": "boolean",
                            "default": False,
                            "description": "Set to true to write one output tiff per feature and date. Spatial features can be specified using filter_spatial. This setting is used to sample a data cube at multiple locations in a single job."
                        },
                        "feature_id_property": {
                            "type": ["string", "null"],
                            "default": None,
                            "description": "Specifies the name of the feature attribute that is to be used as feature id, by processes that require it. Can be used to link a given output back to an input feature."
                        },
                        "overviews": {
                            "type": "string",
                            "description": "Specifies the strategy to generate overviews. The default, AUTO, allows the backend to choose an optimal configuration, depending on the size of the generated tiff, and backend capabilities.",
                            "default": "AUTO",
                            "enum": ["AUTO", "OFF"]
                        },
                        "colormap": {
                            "type": ["object", "null"],
                            "description": """Allows specifying a colormap, for single band geotiffs. The colormap is a dictionary mapping band values to colors, either specified by an integer or an array of [R, G, B, A], where each value lies between 0.0 and 1.0.
Example usage:
```python
"colormap": {
    0: [1, 0, 0, 1],  # red
    1: 4294967295,  # white
}
```""",
                            "default": None,
                            "additionalProperties": colormap_properties,
                        },
                        "filename_prefix": {
                            "type": "string",
                            "description": "Specifies the filename prefix when outputting multiple files. By default, depending on the context, 'OpenEO' or a part of the input filename will be used as prefix.",
                            "default": None,
                        },
                        "separate_asset_per_band": {
                            "type": "boolean",
                            "description": "Set to true to write one output tiff per band. If there is a time dimension, the files will be split on time as well.",
                            "default": False,
                        },
                        "filepath_per_band": {
                            "type": "array",
                            "description": "Specify an array with the same amount of bands, to give each band it's separate path. Subfolders are allowed.",
                            "default": None,
                        },
                        "attach_gdalinfo_assets": {
                            "type": "boolean",
                            "description": "Attaches *_gdalinfo.json files to the output results.",
                            "default": False,
                        },
                        "tile_size": {
                            "type": ["integer", "null"],
                            "description": "Overrides tile size; typically a multiple of 16.",
                            "default": None,
                        },
                        "file_metadata": {
                            "type": ["object"],
                            "description": "Sets file-level GDAL metadata (key-value).",
                        },
                        "bands_metadata": {
                            "type": ["object", "null"],
                            "description": "Specifies band-level metadata for each band (band-(key-value)).",
                            "default": None,
                        },
                        "retain_nodata_tiles": {
                            "type": "boolean",
                            "description": "If true, tiles that contain only nodata values will be retained in the output.",
                            "default": False,
                        },
                        "add_bands_statistics":{
                            "type": "boolean",
                            "description": "If true, statistics (minimum, maximum, mean, stddev, valid_percent) will be calculated on the backend for each band and added to the output metadata.",
                            "default": False,
                        },
                    },
                },
                "PNG": {
                    "title": "Portable Network Graphics (PNG)",
                    "description": "PNG is a popular raster format used for graphics on the web. Compared to other EO raster formats, it is less flexible and standardized regarding number of bands, embedding geospatial metadata, etc.",
                    "gis_data_types": ["raster"],
                    "parameters": {
                        "colormap": {
                            "type": ["object", "null"],
                            "description": """Allows specifying a colormap, for single band PNGs. The colormap is a dictionary mapping band values to colors, either specified by an integer or an array of [R, G, B, A], where each value lies between 0.0 and 1.0.
Example usage:
```python
{"colormap": {
    0: [1, 0, 0, 1],  # red
    1: [0, 1, 0, 1],  # green
    2: [0, 0, 1, 1],  # blue
    3: 4294967295,  # white
}}
```""",
                            "default": None,
                            "additionalProperties": colormap_properties,
                        },
                    }
                },
                "CovJSON": {
                    "title": "CoverageJSON",
                    "description": "CoverageJSON is a JSON based format for geotemporal data.",
                    "gis_data_types": ["other","raster"],  # TODO: also "raster", "vector", "table"?
                    "parameters": {},
                },
                "netCDF": {
                    "title": "Network Common Data Form",
                    "description":"netCDF files allow to accurately represent an openEO datacube and its metadata.",
                    "gis_data_types": ["other", "raster"],  # TODO: also "raster", "vector", "table"?
                    "parameters": {
                        "sample_by_feature": {
                            "type": "boolean",
                            "default": False,
                            "description": "Set to true to write one output netCDF per feature, containing all bands and dates. Spatial features can be specified using filter_spatial. This setting is used to sample a data cube at multiple locations in a single job."
                        },
                        "feature_id_property": {
                            "type": ["string", "null"],
                            "default": None,
                            "description": "Specifies the name of the feature attribute that is to be used as feature id, by processes that require it. Can be used to link a given output back to an input feature."
                        },
                        "filename_prefix": {
                            "type": "string",
                            "description": "Specifies the filename prefix when outputting multiple files. By default, depending on the context, 'OpenEO' or a part of the input filename will be used as prefix.",
                            "default": None,
                        },
                        "retain_nodata_tiles": {
                            "type": "boolean",
                            "description": "If true, tiles that contain only nodata values will be retained in the output.",
                            "default": False,
                        },
                        "add_bands_statistics":{
                            "type": "boolean",
                            "description": "If true, statistics (minimum, maximum, mean, stddev, valid_percent) will be calculated on the backend for each band and added to the output metadata.",
                            "default": False,
                        },
                    },
                },
                "JSON": {
                    "title": "JavaScript Object Notation (JSON)",
                    "description": "JSON is a generic data serialization format. Being generic, it allows to represent various data types (raster, vector, table, ...). On the other side, there is little standardization for complex data structures.",
                    "gis_data_types": ["raster", "vector"],
                    "parameters": {},
                },
                "GeoJSON": {
                    "title": "GeoJSON",
                    "description": "GeoJSON is supported to export vector cube data. GeoJSON is always in EPSG:4326. ",
                    "gis_data_types": ["vector"],
                    "parameters": {},
                },
                "CSV": {
                    "title": "Comma Separated Values (CSV)",
                    "description": "CSV format is supported to export vector cube data, for instance generated by aggregate_spatial.",
                    "gis_data_types": [ "vector"],
                    "parameters": {}
                },
                "Parquet": {
                    "title": "(Geo)Parquet",
                    "description": "GeoParquet is an efficient binary format, to distribute large amounts of vector data.",
                    "gis_data_types": ["vector"],
                    "parameters": {},
                },
                "Zarr":{
                    "title":"Zarr",
                    "description": "chunked, compressed, N-dimensional arrays, designed for parallel computing (experimental)",
                    "gis_data_types": ["raster"],
                    "parameters": {
                        "filename_prefix": {
                            "type": "string",
                            "description": "Specifies the filename prefix of the Zarr output.",
                            "default": None,
                        },
                        "shard_size": {
                            "type": ["object", "null"],
                            "description": (
                                "Zarr v3 shard dimensions as a mapping of dimension names (`t`, `x`, `y`) to positive "
                                "integers (each must be a multiple of the corresponding `chunk_size`). "
                                'Defaults to `{"t": 1, "x": 4096, "y": 4096}` (clamped to the array size).'
                            ),
                            "default": {"t": 1, "x": 4096, "y": 4096},
                            "properties": {
                                "t": {"type": "integer", "minimum": 1},
                                "x": {"type": "integer", "minimum": 1},
                                "y": {"type": "integer", "minimum": 1},
                            },
                            "additionalProperties": False,
                        },
                        "chunk_size": {
                            "type": ["object", "null"],
                            "description": (
                                "Zarr v3 inner chunk dimensions as a mapping of dimension names (`t`, `x`, `y`) to "
                                "positive integers. Defaults to `t=1` and the cube's tile size (typically `256x256`)."
                            ),
                            "default": None,
                            "properties": {
                                "t": {"type": "integer", "minimum": 1},
                                "x": {"type": "integer", "minimum": 1},
                                "y": {"type": "integer", "minimum": 1},
                            },
                            "additionalProperties": False,
                        },
                    },
                },
            }
        }

    def processing_parameters(self) -> Dict[str, List[dict]]:
        options = JobOptions.list_options()
        return {
            "create_job_parameters": options,
            # TODO: probably not all these options are also valid in a synchronous processing context
            "create_synchronous_parameters": options,
        }

    def load_result(self, job_id: str, user_id: Optional[str], load_params: LoadParameters,
                    env: EvalEnv) -> GeopysparkDataCube:
        logger.info("load_result from job ID {j!r} with load params {p!r}".format(j=job_id, p=load_params))

        requested_bbox = BoundingBox.from_dict_or_none(
            load_params.spatial_extent, default_crs="EPSG:4326"
        )
        logger.info(f"{requested_bbox=}")

        if job_id.startswith("http://") or job_id.startswith("https://"):
            job_results_canonical_url = job_id
            job_results = pystac.Collection.from_file(href=job_results_canonical_url, stac_io=ResilientStacIO())

            def intersects_spatial_extent(item) -> bool:
                if not requested_bbox or item.bbox is None:
                    return True

                requested_bbox_lonlat = requested_bbox.reproject("EPSG:4326")
                return requested_bbox_lonlat.as_polygon().intersects(shapely.geometry.box(*item.bbox))

            uris_with_metadata = {
                asset.get_absolute_href(): (item.datetime.isoformat(), asset.extra_fields.get("eo:bands", []), item.bbox)
                for item in job_results.get_items()
                if intersects_spatial_extent(item)
                for asset in item.get_assets().values()
                if asset.media_type == "image/tiff; application=geotiff"
            }
            logger.info(f"{len(uris_with_metadata)=}")

            try:
                eo_bands = single_value(eo_bands for _, eo_bands, _ in uris_with_metadata.values())
                band_names = [eo_band["name"] for eo_band in eo_bands]
            except ValueError as e:
                raise OpenEOApiException(message=f"Unsupported band information for job {job_id}: {str(e)}",
                                         status_code=501)

            job_results_bbox = BoundingBox.from_wsen_tuple(
                job_results.extent.spatial.bboxes[0], crs="EPSG:4326"
            )
            source_assets = [
                (uri, timestamp, [eo_band["name"] for eo_band in eo_bands],
                 item_bbox or job_results_bbox.as_wsen_tuple())
                for uri, (timestamp, eo_bands, item_bbox) in uris_with_metadata.items()
            ]
            # TODO: this assumes that job result data is gridded in best UTM already?
            job_results_epsg = job_results_bbox.best_utm()
            logger.info(f"job result: {job_results_bbox=} {job_results_epsg=}")

        else:
            paths_with_metadata = {
                asset["href"]: (asset.get("datetime"), asset.get("bands", []), asset.get("bbox"))
                for _, asset in self.batch_jobs.get_result_assets(
                    job_id=job_id, user_id=user_id
                ).items()
                if asset["type"] == "image/tiff; application=geotiff"
            }
            logger.info(f"{paths_with_metadata=}")

            if len(paths_with_metadata) == 0:
                raise OpenEOApiException(message=f"Job {job_id} contains no results of supported type GTiff.",
                                         status_code=501)

            if not all(timestamp is not None for timestamp, _, _ in paths_with_metadata.values()):
                raise OpenEOApiException(
                    message=f"Cannot load results of job {job_id} because they lack timestamp information.",
                    status_code=400)

            logger.info(f"{len(paths_with_metadata)=}")

            try:
                eo_bands = single_value(eo_bands for _, eo_bands, _ in paths_with_metadata.values())
                band_names = [eo_band.name for eo_band in eo_bands]
            except ValueError as e:
                raise OpenEOApiException(message=f"Unsupported band information for job {job_id}: {str(e)}",
                                         status_code=501)

            job_info = self.batch_jobs.get_job_info(job_id, user_id)
            job_results_bbox = BoundingBox.from_wsen_tuple(
                job_info.bbox, crs="EPSG:4326"
            )
            source_assets = [
                (path, timestamp, [band.name for band in asset_bands],
                 asset_bbox or job_results_bbox.as_wsen_tuple())
                for path, (timestamp, asset_bands, asset_bbox) in paths_with_metadata.items()
            ]
            job_results_epsg = job_info.epsg
            logger.info(f"job result: {job_results_bbox=} {job_results_epsg=}")

        metadata = GeopysparkCubeMetadata(metadata={}, dimensions=[
            # TODO: detect actual dimensions instead of this simple default?
            SpatialDimension(name="x", extent=[]), SpatialDimension(name="y", extent=[]),
            TemporalDimension(name='t', extent=[]),
            BandDimension(name="bands", bands=[Band(band_name) for band_name in band_names])
        ])

        temporal_extent = load_params.temporal_extent or (None, None)
        from_date, to_date = normalize_temporal_extent(temporal_extent)
        metadata = metadata.filter_temporal(from_date, to_date)

        start, end = dt.datetime.fromisoformat(from_date), dt.datetime.fromisoformat(to_date)
        source_assets = [
            (uri, timestamp, asset_band_names, asset_bbox)
            for uri, timestamp, asset_band_names, asset_bbox in source_assets
            if start <= dt.datetime.fromisoformat(timestamp) < end
        ]
        if not source_assets:
            raise load_stac.NoDataAvailableException(
                message=f"No result assets of job {job_id} available for temporal extent {temporal_extent}."
            )

        jvm = get_jvm()

        opensearch_client = jvm.org.openeo.geotrellis.file.FixedFeaturesOpenSearchClient()
        for uri, timestamp, asset_band_names, asset_bbox in source_assets:
            feature = (
                jvm.org.openeo.opensearch.OpenSearchResponses.featureBuilder()
                .withId(uri)
                .withCollectionId(job_id)
                .withNominalDate(timestamp)
                .withBBox(*map(float, asset_bbox))
                .withCRS(f"EPSG:{job_results_epsg}")
                .addLink(uri, "data", 1.0, 0.0, asset_band_names)
                .build()
            )
            opensearch_client.addFeature(feature)

        raster_path = jvm.geotrellis.raster.geotiff.GeoTiffPath(source_assets[0][0])
        raster_source = jvm.geotrellis.raster.geotiff.GeoTiffRasterSource(
            raster_path, jvm.scala.Option.empty(), jvm.scala.Option.empty()
        )
        source_cell_size = raster_source.cellSize()
        single_level = env.get('pyramid_levels', 'all') != 'all'
        layout_crs = f"EPSG:{job_results_epsg}" if single_level else "EPSG:3857"
        cell_width, cell_height = reproject_cellsize(
            spatial_extent={
                "west": job_results_bbox.west,
                "south": job_results_bbox.south,
                "east": job_results_bbox.east,
                "north": job_results_bbox.north,
                "crs": job_results_bbox.crs,
            },
            input_resolution=(float(source_cell_size.width()), float(source_cell_size.height())),
            input_crs=raster_source.crs().toString(),
            to_crs=layout_crs,
        )
        max_spatial_resolution = jvm.geotrellis.raster.CellSize(
            cell_width, cell_height
        )
        pyramid_factory = jvm.org.openeo.geotrellis.file.PyramidFactory(
            opensearch_client,
            job_id,
            band_names,
            None,
            max_spatial_resolution,
            False,
            0.0,
        )
        metadata_properties = jvm.java.util.Collections.emptyMap()
        correlation_id = ""

        if single_level:
            target_bbox = requested_bbox or job_results_bbox
            logger.info(f"{target_bbox=}")

            extent = jvm.geotrellis.vector.Extent(*target_bbox.as_wsen_tuple())
            extent_crs = target_bbox.crs

            projected_polygons = jvm.org.openeo.geotrellis.ProjectedPolygons.fromExtent(
                extent, target_bbox.crs
            )
            projected_polygons = getattr(
                getattr(jvm.org.openeo.geotrellis, "ProjectedPolygons$"), "MODULE$"
            ).reproject(projected_polygons, job_results_epsg)

            data_cube_parameters = jvm.org.openeo.geotrelliscommon.DataCubeParameters()
            getattr(data_cube_parameters, "layoutScheme_$eq")("FloatingLayoutScheme")

            pyramid = pyramid_factory.datacube_seq(projected_polygons, from_date, to_date, metadata_properties,
                                                   correlation_id, data_cube_parameters)
        else:
            if requested_bbox:
                extent = jvm.geotrellis.vector.Extent(*requested_bbox.as_wsen_tuple())
                extent_crs = requested_bbox.crs
            else:
                extent = jvm.geotrellis.vector.Extent(*job_results_bbox.as_wsen_tuple())
                extent_crs = job_results_bbox.crs

            pyramid = pyramid_factory.pyramid_seq(
                extent, extent_crs, from_date, to_date, metadata_properties, correlation_id
            )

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
        levels = {pyramid.apply(index)._1(): TiledRasterLayer(LayerType.SPACETIME, temporal_tiled_raster_layer(
            option.apply(pyramid.apply(index)._1()), pyramid.apply(index)._2())) for index in
                  range(0, pyramid.size())}

        cube = GeopysparkDataCube(pyramid=gps.Pyramid(levels), metadata=metadata)

        if load_params.bands:
            cube = cube.filter_bands(load_params.bands)

        return cube

    def load_stac(
        self,
        url: str,
        *,
        load_params: LoadParameters,
        env: EvalEnv,
        pg_node_id: Optional[str] = None,
    ) -> GeopysparkDataCube:
        return self._load_stac_cached(
            url=url, load_params=load_params, env=WhiteListEvalEnv(env, WHITELIST), pg_node_id=pg_node_id
        )

    def query_stac(
        self,
        url: str,
        spatial_extent: Union[Dict, BoundingBox, None],
        temporal_extent: Tuple[Optional[str], Optional[str]],
        env: EvalEnv
    ) -> Dict:
        return self._query_stac_cached(url=url, spatial_extent=BadlyHashable(spatial_extent), temporal_extent=temporal_extent)

    @lru_cache(maxsize=20)
    def _query_stac_cached(
        self,
        url: str,
        spatial_extent: Union[BadlyHashable, BoundingBox, None],
        temporal_extent: Tuple[Optional[str], Optional[str]],
    ) -> Dict:
        if isinstance(spatial_extent, BadlyHashable):
            spatial_extent = spatial_extent.target
        item_collection = query_stac.item_collection_from_stac_query(
            url=url,
            spatial_extent=spatial_extent,
            temporal_extent=temporal_extent,
        )
        return item_collection.to_dict()

    @lru_cache(maxsize=20)
    def _load_stac_cached(
        self,
        url: str,
        *,
        load_params: LoadParameters,
        env: EvalEnv,
        pg_node_id: Optional[str] = None,
    ) -> GeopysparkDataCube:
        return load_stac.load_stac(
            url=url,
            load_params=load_params,
            env=env,
            layer_properties=None,
            batch_jobs=self.batch_jobs,
            pg_node_id=pg_node_id,
        )

    def load_ml_model(self, model_id: str) -> GeopysparkMlModel:
        """Load ML model from URL or batch job ID"""
        gps_batch_jobs: Optional[GpsBatchJobs] = self.batch_jobs

        if model_id.startswith("http"):
            return ModelLoader.load_from_url(model_id, gps_batch_jobs)
        else:
            # Load the model using a batch job id
            batch_job_id = model_id
            batch_job_dir = gps_batch_jobs.get_job_output_dir(batch_job_id)
            return ModelLoader.load_from_batch_job(Path(batch_job_dir) / "randomforest.model")

    def vector_to_raster(self, input_vector_cube: DriverVectorCube, target: DriverDataCube) -> DriverDataCube:
        """
        Rasterize all bands of the input vector cube into a DriverDataCube.

        :param input_vector_cube: DriverVectorCube that contains at least one band.
        :param target: Reference DriverDataCube used to determine the layout definition, resolution and CRS of the output raster cube.
        :return: DriverDataCube with the rasterized bands.
        """
        if not isinstance(input_vector_cube, DriverVectorCube):
            if hasattr(input_vector_cube, 'to_driver_vector_cube'):
                input_vector_cube = input_vector_cube.to_driver_vector_cube()
            else:
                raise ProcessParameterInvalidException(
                    parameter='data', process='vector_to_raster',
                    reason=f"Invalid vector cube {type(input_vector_cube)}."
                )

        if not isinstance(target, GeopysparkDataCube):
            raise ProcessParameterInvalidException(
                parameter='target', process='vector_to_raster',
                reason=f"Invalid target cube {type(target)}."
            )
        if len(target.pyramid.levels) == 0:
            raise ProcessParameterInvalidException(
                parameter='target', process='vector_to_raster',
                reason=f"Target cube {type(target)} does not contain any data."
            )
        top_layer = target.pyramid.levels[0].srdd.rdd()
        cube: DataArray = input_vector_cube.get_cube()
        if cube is None:
            raise ProcessParameterInvalidException(
                parameter='data', process='vector_to_raster',
                reason=f'Support for input vector cubes without data is not supported.'
            )

        # We only support these cases of dimensions.
        t_dim = DriverVectorCube.DIM_TIME
        allowed_dims = {
            (DriverVectorCube.DIM_GEOMETRY, t_dim, DriverVectorCube.DIM_BANDS),
            (DriverVectorCube.DIM_GEOMETRY, DriverVectorCube.DIM_BANDS),
            (DriverVectorCube.DIM_GEOMETRY, t_dim, DriverVectorCube.DIM_PROPERTIES),
            (DriverVectorCube.DIM_GEOMETRY, DriverVectorCube.DIM_PROPERTIES),
            (DriverVectorCube.DIM_GEOMETRY, t_dim),
            (DriverVectorCube.DIM_GEOMETRY,)
        }
        if cube.dims not in allowed_dims:
            raise ProcessParameterInvalidException(
                parameter='data', process='vector_to_raster',
                reason=f'Input vector cube {input_vector_cube} with dimensions {cube.dims} is not supported.'
            )
        bands_dim, time_dim = None, None
        if len(cube.dims) > 1 and str(cube.dims[-1]) != t_dim:
            bands = cube[str(cube.dims[-1])].values
            bands_dim = BandDimension(name="bands",  bands = [Band(str(b), str(b), None, None, None) for b in bands])
        if t_dim in cube.dims:
            time_extent = (cube[t_dim].min().values.tolist(), cube[t_dim].max().values.tolist())
            time_dim = TemporalDimension(name="t", extent=time_extent)

        if not np.issubdtype(cube.dtype, np.number):
            raise ProcessParameterInvalidException(
                parameter = 'data', process = 'vector_to_raster',
                reason = f'Input vector cube {input_vector_cube} is not fully numeric. Actual data type: {cube.dtype}.'
            )
        if cube.dtype != float:
            input_vector_cube = input_vector_cube.with_cube(cube.astype(float))

        # Pass over to scala using a parquet file (py4j is too slow) and convert it to a raster layer.
        file_name = "input_vector_cube.geojson"
        with tempfile.TemporaryDirectory() as tmp_dir:
            file_path = Path(tmp_dir) / file_name
            with open(str(file_path), 'w') as f:
                json.dump(input_vector_cube.to_geojson(include_properties = False), f)
            vector_to_raster = get_jvm().org.openeo.geotrellis.vector.VectorCubeMethods.vectorToRasterSpatial
            tiled_raster_layer = get_jvm().geopyspark.geotrellis.SpatialTiledRasterLayer
            layer_type = LayerType.SPATIAL
            if time_dim:
                vector_to_raster = get_jvm().org.openeo.geotrellis.vector.VectorCubeMethods.vectorToRasterTemporal
                tiled_raster_layer = get_jvm().geopyspark.geotrellis.TemporalTiledRasterLayer
                layer_type = LayerType.SPACETIME
            layer = vector_to_raster(str(file_path), top_layer)

        raster_layer = gps.TiledRasterLayer(layer_type, tiled_raster_layer.apply(0, layer))
        pyramid: Pyramid = Pyramid({0: raster_layer})

        # Create metadata.
        dimensions: List[Dimension] = list(target.metadata.spatial_dimensions)
        if bands_dim:
            dimensions.append(bands_dim)
        if time_dim:
            dimensions.append(time_dim)

        metadata: GeopysparkCubeMetadata = GeopysparkCubeMetadata(
            metadata={},
            dimensions=dimensions,
            spatial_extent=target.metadata.spatial_extent,
            temporal_extent=time_dim.extent if time_dim else None,
        )
        return GeopysparkDataCube(pyramid, metadata)

    def run_cwl(
        self,
        *,
        data,
        env: EvalEnv,
        cwl: str,
        context: dict,
    ) -> DriverDataCube:
        if data is not None:
            logger.warning("The data parameter is set, but unused when running a CWL.")
        # local import to avoid importing kubernetes on yarn backends
        from openeogeotrellis.integrations.calrissian import CwLSource, cwl_to_stac

        direct_s3_mode = smart_bool(env.get(EVAL_ENV_KEY.FORCE_S3PROXY, False))
        collection_url = cwl_to_stac(
            context,
            env,
            CwLSource.from_any(cwl),
            direct_s3_mode=direct_s3_mode,
        )

        dry_run_tracer: DryRunDataTracer = env.get(ENV_DRY_RUN_TRACER)
        if dry_run_tracer:
            # TODO: use something else than `dry_run_tracer.load_stac`
            #       to avoid risk on conflict with "regular" load_stac code flows?
            return dry_run_tracer.load_stac(url=DUMMY_STAC_URL, arguments={})

        if direct_s3_mode:
            load_stac_kwargs = {"stac_io": openeogeotrellis.integrations.stac.S3StacIO()}
        else:
            load_stac_kwargs = {}

        source_id = DataSource.load_stac(DUMMY_STAC_URL, properties={}, bands=[], env=env).get_source_id()
        load_params = _extract_load_parameters(env, source_id=source_id)

        env = env.push(
            {
                # TODO: this is apparently necessary to set explicitly, but shouldn't this be the default?
                "pyramid_levels": "highest",
            }
        )
        return openeogeotrellis.load_stac.load_stac(
            url=collection_url,
            load_params=load_params,
            env=env,
            **load_stac_kwargs,
        )

    def visit_process_graph(self, process_graph: dict) -> ProcessGraphVisitor:
        return GeoPySparkBackendImplementation.accept_process_graph(process_graph)

    @classmethod
    def accept_process_graph(cls, process_graph, default_input_parameter = None, default_input_datatype=None):
        if len(process_graph) == 1 and next(iter(process_graph.values())).get('process_id') == 'run_udf':
            return SingleNodeUDFProcessGraphVisitor().accept_process_graph(process_graph)

        return GeotrellisTileProcessGraphVisitor.create(default_input_parameter=default_input_parameter,default_input_datatype=default_input_datatype).accept_process_graph(process_graph)

    def summarize_exception(self, error: Exception) -> Union[ErrorSummary, Exception]:
        return self.summarize_exception_static(error, 2000)

    @staticmethod
    def summarize_exception_static(error: Exception, width=2000) -> ErrorSummary:
        # snippet to show the Python stack trace:
        # tb_info = traceback.extract_tb(error.__traceback__)
        # logger.warning("".join(traceback.format_list(tb_info)))

        if "Container killed on request. Exit code is 143" in str(error):
            is_client_error = False  # Give user the benefit of doubt.
            summary = "Your batch job failed because workers used too much memory. The same task was attempted multiple times. Consider increasing executor-memory, python-memory or executor-memoryOverhead or contact the developers to investigate."

        elif isinstance(error, Py4JJavaError):
            def get_exception_chain(from_java_exception) -> list:
                if from_java_exception is None:
                    return []

                return [from_java_exception] + get_exception_chain(from_java_exception.getCause())

            exception_chain = get_exception_chain(error.java_exception)
            root_cause = exception_chain[-1]
            root_cause_class_name: Optional[str] = root_cause.getClass().getName()
            root_cause_message: Optional[str] = root_cause.getMessage()

            # Snippet to get JVM stack trace:
            # get_jvm().org.apache.commons.lang.exception.ExceptionUtils.getStackTrace(root_cause)

            logger.debug(f"exception chain classes: "
                         f"{' caused by '.join(exception.getClass().getName() for exception in exception_chain)}")

            no_data_found = (root_cause_class_name == 'java.lang.AssertionError'
                             and "Cannot stitch empty collection" in root_cause_message)
            is_spark_exception = "SparkException" in error.java_exception.getClass().getName()

            def get_missing_sentinel1_band() -> Optional[str]:
                if root_cause_class_name == 'org.openeo.geotrellissentinelhub.Sentinel1BandNotPresentException':
                    return root_cause.missingBandName()

                if is_spark_exception:
                    band_name_regex = re.compile(r".*Requested band '(.+)' is not present in Sentinel 1 tile .+")
                    match = band_name_regex.search(error.java_exception.getMessage())
                    if match:
                        missing_band_name = match.group(1)
                        return missing_band_name

                return None

            missing_sentinel1_band = get_missing_sentinel1_band()

            kubernetes_exception = [e for e in exception_chain if "KubernetesClientException" in e.getClass().getName()]

            is_client_error = (root_cause_class_name == 'java.lang.IllegalArgumentException' or no_data_found or
                               missing_sentinel1_band)

            if no_data_found:
                summary = "Cannot construct an image because the given boundaries resulted in an empty image collection"
            elif "outofmemoryerror" in root_cause_class_name.lower():
                summary = "Your batch job failed because the 'driver' used too much java memory. Consider increasing driver-memory or contact the developers to investigate."
            elif is_spark_exception:
                retry_message = "Simply try submitting again, or use batch job logs to find more detailed information in case of persistent failures. Increasing executor memory may help if the root cause is not clear from the logs."
                if missing_sentinel1_band:
                    summary = (f"Requested band '{missing_sentinel1_band}' is not present in Sentinel 1 tile;"
                               f' try specifying a "polarization" property filter according to the table at'
                               f' https://docs.sentinel-hub.com/api/latest/data/sentinel-1-grd/#polarization.')
                elif len(kubernetes_exception) > 0:
                    if error.java_exception.getMessage().contains("External scheduler cannot be instantiated") :
                        summary = (f"Batch job failed to initialize, try running again, or contact support if the problem persists. Detailed cause: {kubernetes_exception[0].getMessage()} - {root_cause_message}")
                    else:
                        summary = (f"Batch job failed due to Kubernetes error, try running again, or contact support if the problem persists. Detailed cause: {kubernetes_exception[0].getMessage()} - {root_cause_message}")
                elif root_cause_message:
                    root_cause_message = root_cause_message.rstrip()
                    so_error = "failed to map segment from shared object"
                    memory_message = (
                        "Ran out of memory. If you run as a batch_job, consider increasing job_options > python-memory."
                    )
                    if so_error in root_cause_message and not so_error + ":" in root_cause_message:
                        # This error can be so obscure that we replace it with our own message:
                        # After the ":" there might be "operation not permitted", in that case we don't change the message
                        return ErrorSummary(error, True, memory_message)

                    # if root_cause_class_name == 'jep.JepException':
                    #     st = root_cause.stackTrace  # NOTE: UDF stack trace in Jep is not supported yet.
                    udf_stacktrace = GeoPySparkBackendImplementation.extract_udf_stacktrace(root_cause_message, width)
                    if udf_stacktrace:
                        if root_cause_class_name != "org.apache.spark.api.python.PythonException":
                            # one word, to be findable in elasticsearch logs
                            logger.warning(f"StackTraceButNotPythonException: {root_cause_class_name}")

                        summary = f"UDF exception while evaluating processing graph. Please check your user defined functions. stacktrace:\n{udf_stacktrace}"
                        if udf_stacktrace.endswith("MemoryError") or udf_stacktrace.endswith("std::bad_alloc"):
                            summary += "\n" + memory_message
                        return ErrorSummary(error, is_client_error, summary)

                    # Could be an error in the OpenEO stack
                    python_error = GeoPySparkBackendImplementation.extract_python_error(root_cause_message)
                    if python_error:
                        summary = f"Python exception while evaluating processing graph: {python_error}"
                        if python_error.endswith("MemoryError") or python_error.endswith("MemoryError: std::bad_alloc"):
                            # Got OOM before getting in user UDF code:
                            summary += "\n" + memory_message
                    elif (
                        "Missing an output location" in root_cause_message
                        or (  # OOM on YARN
                            "times, most recent failure:" in root_cause_message
                            and (
                                "ExecutorLostFailure" in root_cause_message
                                or "exited unexpectedly" in root_cause_message
                            )
                        )
                        or "has failed the maximum allowable number of times" in root_cause_message
                    ):
                        summary = f"A part of your process graph failed multiple times. " + retry_message
                    else:
                        summary = f"Exception during Spark execution: {root_cause_class_name}: {root_cause_message}"
                else:
                    if root_cause_class_name == "java.io.EOFException":
                        summary = f"Exception during Spark execution. " + retry_message
                    else:
                        summary = f"Exception during Spark execution: {root_cause_class_name}"
            else:
                summary = f"{root_cause_class_name}: {root_cause_message}"
            summary = str_truncate(summary, width=width)
        else:
            is_client_error = False  # Give user the benefit of doubt.
            if isinstance(error, FileNotFoundError):
                summary = repr_truncate(str(error), width=width)
            elif isinstance(error, urllib.error.HTTPError):
                summary = repr_truncate(str(error) + ": " + error.filename, width=width)
            elif isinstance(error, AssertionError) and str(error) == "":
                tb = error.__traceback__
                tb_info = traceback.extract_tb(tb)
                filename, line, func, text = tb_info[-1]
                summary = "Failed " + text
            else:
                if ConfigParams().is_kube_deploy:
                    # Conditional import just to be sure.
                    import kubernetes.client.exceptions

                    if isinstance(error, kubernetes.client.exceptions.ApiException):
                        s = "kubernetes.client.exceptions.ApiException: " + str(error).strip()
                        summary = repr_truncate(s, width=width)
                    else:
                        summary = repr_truncate(error, width=width)
                else:
                    summary = repr_truncate(error, width=width)

        return ErrorSummary(error, is_client_error, summary)

    @staticmethod
    def collapse_stack_strace(stacktrace: str, width: int) -> Optional[str]:
        if len(stacktrace) > width - 150:
            stacktrace_list = stacktrace.split("\n")
            stacktrace_list = [str_truncate(line, width=500) for line in stacktrace_list]
            stacktrace_new = "\n".join(stacktrace_list[:5] + ["... skipped stack frames ..."] + stacktrace_list[-5:])
            if len(stacktrace_new) < len(stacktrace):
                return stacktrace_new
        return stacktrace

    @staticmethod
    def extract_udf_stacktrace(full_stacktrace: str, width: int = 3000) -> Optional[str]:
        """
        Select all lines starting from <string>.
        This is what interests the user
        """
        needle = """File "<string>","""
        needle_index = full_stacktrace.find(needle)
        if needle_index != -1:
            start_index = full_stacktrace.rfind("\n", 0, needle_index) + 1
            if start_index == -1:
                start_index = 0

            # No need for the Java stack trace if we found UDF stack trace.
            # Triggering an exception in the UDF code with
            #   jvm.org.openeo.dumpGeoJson("", jvm.scala.Some(""))
            # will not add a jvm stacktrace. Instead, it wil give a connection lost error.
            end_index = full_stacktrace.find("\n\tat ", start_index)
            if end_index == -1:
                end_index = len(full_stacktrace)
            udf_stacktrace = full_stacktrace[start_index:end_index].rstrip()
            udf_stacktrace = GeoPySparkBackendImplementation.collapse_stack_strace(udf_stacktrace, width)
            return udf_stacktrace
        return None

    @staticmethod
    def extract_python_error(full_stacktrace: str) -> Optional[str]:
        """
        Select all lines a bit under 'run_udf_code'.
        This is what interests the user
        """
        lines = full_stacktrace.strip().split("\n")
        if len(lines) < 2 or not lines[0].strip().startswith("Traceback (most recent call last)"):
            return None
        # find line that shows error:
        index = next((i for i, line in enumerate(lines) if not line.startswith(" ") and i >= 1), 0)
        another_exception = "During handling of the above exception, another exception occurred"
        index2 = next((i for i, line in enumerate(lines) if another_exception in line and i > index), len(lines))
        return "\n".join(lines[index:index2]).strip()

    def changelog(self) -> Union[str, Path, flask.Response]:
        projects = [
            {
                "name": "openeo-geopyspark-driver",
                "version": importlib.metadata.version(distribution_name="openeo-geopyspark"),
                "changelog_path": openeo_driver.util.changelog.get_changelog_path(
                    data_files_dir="openeo-geopyspark-driver",
                    src_root=Path(openeogeotrellis.__file__).parent.parent,
                    filename="CHANGELOG.md",
                ),
            },
            {
                "name": "openeo-python-driver",
                "version": importlib.metadata.version(distribution_name="openeo_driver"),
                "changelog_path": openeo_driver.util.changelog.get_changelog_path(
                    data_files_dir="openeo-python-driver-data",
                    src_root=Path(openeo_driver.__file__).parent.parent,
                    filename="CHANGELOG.md",
                ),
            },
        ]

        openeo_geotrellis_extensions_jar = os.environ.get(
            "OPENEO_GEOTRELLIS_EXTENSIONS_JAR",
            # Note: this hardcoded path is based on current conventions in current docker images.
            "/opt/geotrellis-extensions-static.jar",
        )
        try:
            if Path(openeo_geotrellis_extensions_jar).exists():
                with zipfile.ZipFile(openeo_geotrellis_extensions_jar, "r") as jar:
                    changelog_content = jar.read("CHANGELOG.md").decode("utf-8")
                changelog_html = openeo_driver.util.changelog.markdown_changelog_to_html(changelog_content)
                projects.append(
                    {
                        "name": "openeo-geotrellis-extensions",
                        # TODO: extract version, e.g. from jar manifest?
                        "version": "n/a",
                        "changelog_html": changelog_html,
                    }
                )
        except Exception as exc:
            logger.warning(f"Failed to get changelog from {openeo_geotrellis_extensions_jar=}: {exc=}")

        html = openeo_driver.util.changelog.multi_project_changelog(projects=projects)
        return flask.make_response(html, {"Content-Type": "text/html"})

    def set_request_id(self, request_id: str):
        sc = SparkContext.getOrCreate()
        jvm = sc._gateway.jvm

        mdc_include(sc, jvm, jvm.org.openeo.logging.JsonLayout.RequestId(), request_id)

    def user_access_validation(self, user: User, request: flask.Request) -> User:
        # TODO: add dedicated method instead of abusing this one?
        sc = SparkContext.getOrCreate()
        jvm = sc._gateway.jvm
        user_id = user.user_id

        mdc_include(sc, jvm, jvm.org.openeo.logging.JsonLayout.UserId(), user_id)

        return user

    def after_request(self, request_id: str):
        sc = SparkContext.getOrCreate()
        jvm = sc._gateway.jvm

        jvm.org.openeo.geotrelliscommon.ScopedMetadataTracker.remove(request_id)

        for mdc_key in [jvm.org.openeo.logging.JsonLayout.RequestId(), jvm.org.openeo.logging.JsonLayout.UserId()]:
            mdc_remove(sc, jvm, mdc_key)

    def set_default_sentinel_hub_credentials(self, client_id: str, client_secret: str):
        self.batch_jobs.set_default_sentinel_hub_credentials(client_id, client_secret)
        self.catalog.set_default_sentinel_hub_credentials(client_id, client_secret)

    def set_terrascope_access_token_getter(self, get_terrascope_access_token: Callable[[User, str], str]):
        self.batch_jobs.set_terrascope_access_token_getter(get_terrascope_access_token)

    def request_costs(
        self,
        *,
        user: User,
        job_options: Union[dict, None] = None,
        request_id: str,
        success: bool,
        process_graph: Union[ProcessGraphFlatDict, None] = None,
        tracer: Union[DryRunDataTracer, None] = None,
    ) -> Optional[float]:
        """Get resource usage cost associated with (current) synchronous processing request."""

        from openeogeotrellis.job_results.result_metadata import extract_result_metadata

        if process_graph is None:
            process_graph = {}

        if tracer is None:
            tracer = DryRunDataTracer()

        user_id = user.user_id
        backend_config = get_backend_config()

        if not backend_config.use_etl_api_on_sync_processing:
            return None

        sc = SparkContext.getOrCreate()

        # TODO: replace get-or-create with a plain get to avoid unnecessary Spark accumulator creation?
        request_metadata_tracker = get_jvm().org.openeo.geotrelliscommon.ScopedMetadataTracker.apply(
            request_id, sc._jsc.sc()
        )
        sentinel_hub_processing_units = request_metadata_tracker.sentinelHubProcessingUnits()

        cpu_seconds = backend_config.default_usage_cpu_seconds
        mb_seconds = backend_config.default_usage_byte_seconds / 1024 / 1024

        title = f"Synchronous processing request {request_id!r}"

        square_meters = deep_get(extract_result_metadata(tracer), "area", "value", default=None)
        unique_process_ids = (
            CollectUniqueProcessIdsVisitor().accept_process_graph(process_graph).process_ids
            if (backend_config.etl_api_report_added_value_on_sync_processing and process_graph)
            else set()
        )

        costs = DynamicEtlApiJobCostCalculator(user).calculate_costs(
            CostsDetails(
                job_id=request_id,
                user_id=user_id,
                execution_id=request_id,
                app_state_etl_api_deprecated=ETL_API_STATE.FINISHED if success else ETL_API_STATE.FAILED,
                job_status=ETL_API_STATUS.SUCCEEDED if success else ETL_API_STATUS.FAILED,
                area_square_meters=square_meters,
                job_title=title,
                start_time=None,
                finish_time=None,
                cpu_seconds=cpu_seconds,
                mb_seconds=mb_seconds,
                sentinelhub_processing_units=(
                    sentinel_hub_processing_units
                    if sentinel_hub_processing_units and backend_config.report_usage_sentinelhub_pus
                    else None
                ),
                additional_credits_cost=None,
                unique_process_ids=list(unique_process_ids),
                job_options=job_options,
                etl_source_id=None,
            )
        )

        logger.info(
            f"request_costs sync processing {request_id=} {success=} {cpu_seconds=} {mb_seconds=} {sentinel_hub_processing_units=} {square_meters=} -> {costs=}"
        )

        return costs

    def post_dry_run(
        self,
        *,
        dry_run_result: Union[DryRunDataCube, Any],
        dry_run_tracer: DryRunDataTracer,
        source_constraints: List[SourceConstraint],
    ) -> Union[None, dict]:
        # TODO #1299/#1437 remove try-except when stable
        try:
            post_dry_run_data = openeogeotrellis._backend.post_dry_run.post_dry_run(
                source_constraints=source_constraints,
                catalog=self.catalog,
            )
            logger.info(f"post_dry_run: {post_dry_run_data=}")
            return post_dry_run_data
        except Exception as e:
            logger.warning(f"post_dry_run failed: {e}", exc_info=True)
            return None


class GpsProcessing(ConcreteProcessing):



    def __init__(self):
        super().__init__()
        registry12 = self.get_process_registry(ComparableVersion("1.2.0"))
        registry11 = self.get_process_registry(ComparableVersion("1.0.0"))

        try:
            jvm = get_jvm()
            registry = jvm.org.openeo.geotrelliscommon.CubeProcessRegistry
            processes = list(registry.listProcesses())
        except Exception as e:
            logger.debug("CubeProcessRegistry not available, skipping dynamic method generation: %s", e)
            return

        from openeo_driver.processes import ProcessArgs

        for proc in processes:
            process_id: str = proc["id"]
            description: str = proc.get("description") or f"openEO process '{process_id}' (auto-generated from CubeProcessRegistry)."
            if registry12.contains(process_id):
                continue

            def _make_handler(pid: str):
                def _handler(args: ProcessArgs, env: EvalEnv) -> DriverDataCube:
                    cube: DriverDataCube = args.get_required("data", expected_type=DriverDataCube)
                    method = getattr(cube, pid, None)
                    if method is None or not callable(method):
                        if isinstance(cube,DryRunDataCube):
                            #no-op
                            return cube
                        logger.debug(f"Method {pid} not available on cube {cube}")
                        raise ProcessUnsupportedException(process=pid)
                    # Pass all arguments except "data" as keyword arguments to the cube method.
                    remaining = {k: v for k, v in dict(args).items() if k != "data"}
                    return method(**remaining)
                _handler.__name__ = pid
                return _handler

            spec = {
                "id": process_id,
                "summary": description.splitlines()[0] if description else process_id,
                "description": description,
                "parameters": [
                    {
                        "name": "data",
                        "description": "A data cube.",
                        "schema": {"type": "object", "subtype": "datacube"},
                    }
                ],
                "returns": {
                    "description": "Processed data cube.",
                    "schema": {"type": "object", "subtype": "datacube"},
                },
            }
            handler = _make_handler(process_id)
            logger.debug(f"Registering process {process_id}, {handler=}, {spec=}")
            registry12.add_process(name=process_id, function=handler, spec=spec)
            registry11.add_process(name=process_id, function=handler, spec=spec)


    def extra_validation(
            self, process_graph: dict, env: EvalEnv, result, source_constraints: List[SourceConstraint]
    ) -> Iterable[dict]:
        try:
            env = env.push({ENV_MAX_BUFFER: {}})
            # copy because _extract_load_parameters is stateful
            source_constraints_copy = deepcopy(source_constraints)
            for source_constraint in source_constraints_copy:
                source_id, constraints = source_constraint
                if source_id.process_id == "load_collection":
                    cid = source_id.arguments[0]
                    load_params = _extract_load_parameters(env, source_id=source_id)
                    yield from extra_validation_load_collection(collection_id=cid, load_params=load_params, env=env)
        except Exception as e:
            logger.error("extra validation failed", exc_info=True)
            yield {"code": "Internal", "message": str(e)}  # TODO: just propagate errors not related to validation?

    @typechecked
    def calculate_estimated_input_pixel(
        self,
        env: EvalEnv,
        source_constraints: List[SourceConstraint],
        strict: bool = False,
        use_stac: bool = False,
        ignore_resampling: bool = False,
        tile_based_geometries: bool = False,
        stac_time_budget: Optional[float] = None,
    ) -> Optional[float]:
        """
        Estimate the total input pixels (pixels x temporal observations x bands)
        loaded by all `load_collection` source constraints.

        A `load_collection` node used by multiple branches has a source constraint per branch, but is only loaded once:
        it is counted once, with the largest estimate of its source constraints.

        :param strict: fail (return None) when no GSD was found for a collection, instead of assuming a default.
        :param use_stac: use STAC based dimension size estimates where available (see `estimate_load_collection_pixels`).
        :param ignore_resampling: estimate at native resolution, ignoring `resample_spatial`.
        :param tile_based_geometries: only count the tiles covering aggregation geometries (e.g. `aggregate_spatial`).
        :param stac_time_budget: time budget (in seconds) of the STAC requests per `load_collection`
            (default: `stac_size_estimation_time_budget` config).

        :return: estimated input pixels, or None if any `load_collection` could not be estimated.
        """
        pixels_per_source: Dict[SourceId, float] = {}
        # copy because _extract_load_parameters is stateful
        env = env.push({ENV_MAX_BUFFER: {}, ENV_SOURCE_CONSTRAINTS: deepcopy(source_constraints)})
        for source_id, _constraints in deepcopy(source_constraints):
            if source_id.process_id != "load_collection":
                continue
            cid = source_id.arguments[0]
            load_params = _extract_load_parameters(env, source_id=source_id)
            pixels, error = estimate_load_collection_pixels(
                collection_id=cid,
                load_params=load_params,
                env=env,
                strict=strict,
                use_stac=use_stac,
                stac_time_budget=(
                    stac_time_budget
                    if stac_time_budget is not None
                    else get_backend_config().stac_size_estimation_time_budget
                ),
                ignore_resampling=ignore_resampling,
                tile_based_geometries=tile_based_geometries,
            )
            if error:
                logger.warning(f"calculate_estimated_input_pixel: failed to estimate {cid!r}: {error}")
                return None
            pixels_per_source[source_id] = max(pixels, pixels_per_source.get(source_id, 0.0))
        return float(sum(pixels_per_source.values()))

    def estimate_input_pixel_for_tuning(
        self, env: EvalEnv, source_constraints: List[SourceConstraint], stac_time_budget: Optional[float] = None
    ) -> Optional[float]:
        """Estimated input pixels as used by job option tuning: the amount of data to read."""
        return self.calculate_estimated_input_pixel(
            env,
            source_constraints,
            strict=True,
            use_stac=get_backend_config().stac_size_estimation == "on",
            # The data to read does not shrink with e.g. resampling to a coarser resolution.
            ignore_resampling=True,
            tile_based_geometries=True,
            stac_time_budget=stac_time_budget,
        )

    @typechecked
    def estimate_input_pixel_from_stac(
        self,
        env: EvalEnv,
        source_constraints: List[SourceConstraint],
        time_budget: float = 10.0,
        stop_above: Optional[float] = None,
    ) -> Optional[float]:
        """
        Estimate the total input pixels (pixels x temporal observations x bands)
        loaded by all `load_collection` source constraints, based on STAC metadata
        (see `estimate_load_collection_pixels_from_stac`).

        :param time_budget: overall time budget (in seconds) for the STAC requests of all sources
            (when exhausted, the estimate is unknown: None).
        :param stop_above: early out: stop as soon as the total is above this number of pixels
            (the returned total is then only a lower bound, and no further sources are analyzed).

        :return: estimated input pixels, or None if any source could not be estimated
            (including sources other than `load_collection`, e.g. `load_stac`).
        """
        deadline = time.monotonic() + time_budget
        total_pixels = 0.0
        dimension_size_cache = {}
        # Like load_collection's own cache: identical loads (same node and load parameters) are loaded only once
        loaded = []
        # copy because _extract_load_parameters is stateful
        env = env.push({ENV_MAX_BUFFER: {}, ENV_SOURCE_CONSTRAINTS: deepcopy(source_constraints)})
        for source_id, _constraints in deepcopy(source_constraints):
            if source_id.process_id != "load_collection":
                # Pixels of other sources (e.g. load_stac) are not estimated: total would be an under-estimate
                logger.warning(f"estimate_input_pixel_from_stac: unsupported source {source_id.process_id!r}")
                return None
            cid = source_id.arguments[0]
            load_params = _extract_load_parameters(env, source_id=source_id)
            load_key = (cid, source_id.pg_node_id, load_params)
            if load_key in loaded:
                continue
            loaded.append(load_key)
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                logger.info(f"estimate_input_pixel_from_stac: time budget ({time_budget}s) exhausted at {cid!r}")
                return None
            pixels, error = estimate_load_collection_pixels_from_stac(
                collection_id=cid,
                load_params=load_params,
                env=env,
                time_budget=remaining,
                dimension_size_cache=dimension_size_cache,
            )
            if error:
                logger.warning(f"estimate_input_pixel_from_stac: failed to estimate {cid!r}: {error}")
                return None
            total_pixels += pixels
            if stop_above is not None and total_pixels > stop_above:
                logger.info(f"estimate_input_pixel_from_stac: stopping early: {total_pixels=:.4g} > {stop_above=:.4g}")
                break
        return total_pixels

    def run_udf(self, udf: str, data: openeo.udf.UdfData) -> openeo.udf.UdfData:
        if get_backend_config().allow_run_udf_in_driver:
            # TODO: remove this temporary feature flag https://github.com/Open-EO/openeo-geopyspark-driver/issues/404
            return run_udf_code(code=udf, data=data, require_executor_context=False)
        sc = SparkContext.getOrCreate()
        data_rdd = sc.parallelize([data],1)
        result_rdd = data_rdd.map(lambda d: run_udf_code(code=udf, data=d))
        result = result_rdd.collect()
        if not len(result) == 1:
            raise InternalException(message=f"run_udf result RDD with 1 element expected but got {len(result)}")
        return result[0]

    def get_default_sar_backscatter_arguments(self, api_version: Union[str, ComparableVersion]) -> SarBackscatterArgs:
        """
        Get default `sar_backscatter` arguments based on actual `sar_backscatter` spec in
        process registry (which might be deployment-specific).
        """
        kwargs = {}
        process_registry = self.get_process_registry(api_version=api_version)
        if process_registry.contains("sar_backscatter"):
            process_spec = process_registry.get_spec("sar_backscatter")
            [coefficient_param] = (p for p in process_spec["parameters"] if p["name"] == "coefficient")
            kwargs["coefficient"] = coefficient_param["default"]
        logger.info(f"get_default_sar_backscatter_arguments: {kwargs=}")
        return SarBackscatterArgs(**kwargs)


def get_elastic_job_registry(
    requests_session: Optional[requests.Session] = None,
    do_health_check: bool = True,
) -> ElasticJobRegistry:
    """Build ElasticJobRegistry instance from config"""
    config = get_backend_config()
    # Legacy EJR v1 API by default, unless v2 is opted in through `ejr_api_version` config.
    job_registry = build_elastic_job_registry(
        api_url=config.ejr_api,
        backend_id=config.ejr_backend_id,
        session=requests_session,
        preserialize_process=config.ejr_preserialize_process,
    )
    ejr_creds = get_ejr_credentials_from_env(strict=True)
    job_registry.setup_auth_oidc_client_credentials(credentials=ejr_creds)
    if do_health_check:
        job_registry.health_check(log=True)
    return job_registry


class GpsBatchJobs(backend.BatchJobs):

    def __init__(
        self,
        *,
        # TODO: clean up this overly Terrascope-coupled constructor
        catalog: GeoPySparkLayerCatalog,
        udf_runtimes: Optional["GpsUdfRuntimes"] = None,
        jvm: Optional[JVMView] = None,
        principal: Optional[str] = None,
        key_tab: Optional[str] = None,
        vault: Optional[Vault] = None,
        output_root_dir: Optional[Union[str, Path]] = None,
        elastic_job_registry: Optional[ElasticJobRegistry] = None,
        requests_session: Optional[requests.Session] = None,
    ):
        super().__init__()
        self._catalog = catalog
        self._udf_runtimes = udf_runtimes
        self._jvm = jvm
        self._principal = principal
        self._key_tab = key_tab
        self._default_sentinel_hub_client_id = None
        self._default_sentinel_hub_client_secret = None
        self._get_terrascope_access_token: Optional[Callable[[User, str], str]] = None
        self._vault = vault
        self._requests_session = requests_session or stac_requests_session()

        # TODO: Generalize assumption that output_dir == local FS? (e.g. results go to non-local S3)
        self._batch_job_work_dir_root = Path(output_root_dir or get_backend_config().batch_job_work_dir_root)

        self._double_job_registry = DoubleJobRegistry(
            elastic_job_registry=elastic_job_registry,
        )

    def set_default_sentinel_hub_credentials(self, client_id: str, client_secret: str):
        self._default_sentinel_hub_client_id = client_id
        self._default_sentinel_hub_client_secret = client_secret

    def set_terrascope_access_token_getter(self, get_terrascope_access_token: Callable[[User, str], str]):
        self._get_terrascope_access_token = get_terrascope_access_token

    def create_job(
        self,
        user: User,
        process: dict,
        api_version: str,
        metadata: dict,
        job_options: Optional[dict] = None,
    ) -> BatchJobMetadata:
        job_id = generate_unique_id(prefix="j")
        title = metadata.get("title")
        description = metadata.get("description")
        if "log_level" in metadata:
            # TODO: it's not ideal to put "log_level" (processing parameter from official spec)
            #       in job_options, which is intended for parameters that are not part of official spec.
            #       Unfortunately, it's quite involved to add a new field like "log_level"
            #       in all the appropriate job registry related places, so we do it just here for now.
            if job_options is None:
                job_options = {}
            job_options[JOB_OPTION_LOG_LEVEL] = metadata.get("log_level", DEFAULT_LOG_LEVEL_PROCESSING)

        with self._double_job_registry as registry:
            job_info = registry.create_job(
                job_id=job_id,
                user_id=user.user_id,
                process=process,
                api_version=api_version,
                job_options=job_options,
                title=title,
                description=description,
            )
        return BatchJobMetadata(
            id=job_id, process=process, status=job_info["status"],
            created=rfc3339.parse_datetime(job_info["created"]), job_options=job_options,
            title=title, description=description,
        )

    def get_job_info(self, job_id: str, user_id: str) -> BatchJobMetadata:
        with self._double_job_registry as registry:
            with TimingLogger(f"registry.get_job_metadata({job_id=}, {user_id=})", logger.debug):
                job_metadata = registry.get_job_metadata(job_id, user_id)

        # TODO: move results metadata out of BatchJobMetadata
        #  (https://github.com/Open-EO/openeo-python-driver/issues/190)
        if job_metadata.status == JOB_STATUS.FINISHED:
            results_metadata = self.load_results_metadata(job_id, user_id)

            rfc3339 = Rfc3339(propagate_none=True)

            job_metadata = job_metadata._replace(
                geometry=results_metadata.get("geometry"),
                bbox=results_metadata.get("bbox"),
                start_datetime=map_optional(rfc3339.parse_datetime, results_metadata.get("start_datetime")),
                end_datetime=map_optional(rfc3339.parse_datetime, results_metadata.get("end_datetime")),
                instruments=results_metadata.get("instruments"),
                epsg=results_metadata.get("epsg"),
                links=results_metadata.get("links"),
                usage=results_metadata.get("usage"),
                proj_shape=results_metadata.get("proj:shape"),
                proj_bbox=results_metadata.get("proj:bbox"),
            )

        return job_metadata

    def get_user_jobs(
        self,
        user_id: str,
        limit: Optional[int] = None,
        request_parameters: Optional[dict] = None,
    ) -> Union[List[BatchJobMetadata], JobListing]:
        with self._double_job_registry as registry:
            return registry.get_user_jobs(
                user_id=user_id,
                # Make sure to include title (in addition to the basic fields)
                fields=["title"],
                limit=limit,
                request_parameters=request_parameters,
            )

    # TODO: issue #232 we should get this from S3 but should there still be an output dir then?
    def get_job_output_dir(self, job_id: str) -> Path:
        # TODO: instead of flat dir with potentially a lot of subdirs (which is hard to maintain/clean up):
        #       add an intermediate level (e.g. based on job_id/user_id prefix or date or ...)?
        # TODO: this so called "output" dir is also being used for "input" (e.g. specification file, UDF deps, ...),
        #       so "work dir" would be a better name. Also see `get_job_work_dir`.
        return self._batch_job_work_dir_root / job_id

    def get_job_work_dir(self, job_id: str) -> Path:
        """
        Get the work directory for a given job, where input files can be found and output data can be stored.

        also see get_job_output_dir (deprecated)
        """
        return self._batch_job_work_dir_root / job_id



    def start_job(self, job_id: str, user: User):
        proxy_user = self.get_proxy_user(user)
        logger.info(f"Starting job {job_id!r} from user {user!r} (proxy user {proxy_user!r})",
                    extra={'job_id': job_id, 'user_id': user.user_id})

        if proxy_user:
            with self._double_job_registry as registry:
                registry.set_proxy_user(
                    job_id=job_id, user_id=user.user_id, proxy_user=proxy_user
                )

        # only fetch it when necessary (SHub collection with non-default credentials) and only once
        @lru_cache(maxsize=None)
        def _get_vault_token(sentinel_hub_client_alias: str) -> str:
            terrascope_access_token = self._get_terrascope_access_token(user, sentinel_hub_client_alias)
            return self._vault.login_jwt(terrascope_access_token)

        self._start_job(job_id, user, _get_vault_token,proxy_user=proxy_user)

    def _start_job(self, job_id: str, user: User, get_vault_token: Callable[[str], str],
                   dependencies: Union[list, None] = None,proxy_user=None):

        user_id = user.user_id
        log = logging.LoggerAdapter(logger, extra={'job_id': job_id, 'user_id': user_id})

        with self._double_job_registry as dbl_registry:
            job_info = dbl_registry.get_job(job_id=job_id, user_id=user_id)
            api_version = job_info.get("api_version", OPENEO_API_VERSION_DEFAULT)

            if dependencies is None:
                # restart logic
                current_status = job_info['status']

                if current_status in [JOB_STATUS.QUEUED, JOB_STATUS.RUNNING]:
                    return
                elif current_status == JOB_STATUS.CREATED:
                    pass
                elif current_status == [JOB_STATUS.CANCELED, JOB_STATUS.ERROR, JOB_STATUS.FINISHED]:
                    raise OpenEOApiException(
                        code="JobTransitionUnsupported",
                        message=f"Backend does not support start job for final job state {current_status}",
                        status_code=400,
                    )
                else:
                    # Another state did not exist at time of having this code so should fail to be safe
                    logger.error(
                        f"GpsBatchJobs._start_job: ill-defined job status transition from {current_status!r} to {JOB_STATUS.CREATED!r}"
                    )
                    raise OpenEOApiException(
                        code="JobTransitionNotImplemented",
                        message=f"Backend does not implement start job for state {current_status}",
                        status_code=501,
                    )

        job_process_graph = job_info["process"]["process_graph"]
        job_options = job_info.get("job_options") or {}  # can be None
        isKube = ConfigParams().is_kube_deploy
        options_class = K8SOptions if isKube else JobOptions
        # Shared by job option tuning and dependency scheduling
        dry_run = self._lazy_dry_run(
            process_graph=job_process_graph, api_version=api_version, user_id=user_id, logger_adapter=log
        )
        self._shadow_stac_size_estimation(dry_run=dry_run, logger_adapter=log)
        if not any(k in job_options for k in options_class.performance_options()):
            auto_job_options = self._determine_auto_job_options(
                process_graph=job_process_graph, api_version=api_version, dry_run=dry_run, logger_adapter=log
            )
            # Explicitly set job options (e.g. by the user or through `default_job_options`) take precedence.
            job_options = {**auto_job_options, **job_options}
            # Some job runners (e.g. YARN) read the job options from job_info again.
            job_info["job_options"] = job_options

        options = options_class.from_dict(job_options)
        options.validate()

        # Job-options are validated at this point
        execution_details: ExecutionDetails = get_batch_execution_details(job_info)
        etl_organization_id_str: str = get_etl_organization_id_str(execution_details, job_options)

        job_specification_json = json.dumps({"process_graph": job_process_graph, "job_options": job_options})

        sentinel_hub_client_alias = deep_get(job_options, 'sentinel-hub', 'client-alias', default="default")

        log.debug(f"_start_job {job_options=}")

        if "image-name" not in job_options:
            image_name = self._determine_container_image_from_process_graph(
                process_graph=job_process_graph, api_version=api_version
            )
            if image_name:
                log.info(f'No job_options["image-name"] specified, setting fallback {image_name!r}')
                job_options["image-name"] = image_name
                # Writes must happen on options_object since job_options is already parsed
                options.image_name = image_name

        if (dependencies is None
            and job_info.get("dependency_status")
            not in [
                DEPENDENCY_STATUS.AWAITING,
                DEPENDENCY_STATUS.AWAITING_RETRY,
                DEPENDENCY_STATUS.AVAILABLE,
            ]
        ):
            job_dependencies = self._schedule_and_get_dependencies(
                dry_run=dry_run,
                user_id=user_id,
                job_id=job_id,
                job_options=job_options,
                sentinel_hub_client_alias=sentinel_hub_client_alias,
                get_vault_token=get_vault_token,
                logger_adapter=log,
            )

            log.debug(f"_start_job {job_dependencies=}")

            if job_dependencies:
                with self._double_job_registry as dbl_registry:
                    dbl_registry.set_dependencies(
                        job_id=job_id, user_id=user_id, dependencies=job_dependencies
                    )
                    dbl_registry.set_dependency_status(
                        job_id=job_id, user_id=user_id, dependency_status=DEPENDENCY_STATUS.AWAITING
                    )
                    dbl_registry.set_status(job_id=job_id, user_id=user_id, status=JOB_STATUS.QUEUED)

                    return

        def as_boolean_arg(job_option_key: str, default_value: str) -> str:
            value = job_options.get(job_option_key)

            if value is None:
                return default_value
            elif isinstance(value, str):
                return value
            elif isinstance(value, bool):
                return str(value).lower()

            raise OpenEOApiException(f"invalid value {value} for job_option {job_option_key}")


        executor_memory_overhead = options.executor_memory_overhead

        queue = job_options.get("queue", "default")
        profile = as_boolean_arg("profile", default_value="false")

        propagatable_web_app_driver_envars = {
            envar: os.environ.get(envar, "")
            for envar in os.environ.get("OPENEO_PROPAGATABLE_WEB_APP_DRIVER_ENVARS", "").split()
        }

        if get_backend_config().setup_kerberos_auth:
            setup_kerberos_auth(self._principal, self._key_tab, self._jvm)


        if isKube:
            # TODO: get rid of this "isKube" anti-pattern, it makes testing of this whole code path practically impossible

            # TODO: eliminate these local imports
            from kubernetes.client.rest import ApiException

            use_goofys = as_boolean_arg("goofys", default_value="false") != "false"
            mount_tmp = as_boolean_arg("mount_tmp", default_value="false") != "false"
            use_pvc = as_boolean_arg("spark_pvc", default_value="false") != "false"

            k8sOptions: K8SOptions = options

            executor_corerequest = k8sOptions.executor_request_cores
            if executor_corerequest == "NONE":
                executor_corerequest = str(int(int(options.executor_cores) / 2 * 1000)) + "m"

            driver_corerequest = options.driver_request_cores
            if driver_corerequest == "NONE":
                driver_corerequest = str(int(options.driver_cores)  * 800) + "m"

            gdal_cachemax = str(job_options.get("gdal-cachemax", get_backend_config().default_gdal_cachemax))


            api_instance_custom_object = kube_client("CustomObject")
            api_instance_core = kube_client("Core")
            pod_namespace = ConfigParams().pod_namespace

            # Check concurrent_pod_limit constraints.
            concurrent_pod_limit = ConfigParams().concurrent_pod_limit
            if not get_backend_config().yunikorn_user_specific_queues:
                try:
                    with zk_client(hosts=get_backend_config().zookeeper_hosts) as zk:
                        zk_path = f"{get_backend_config().zookeeper_root_path}/config/users/{user_id}/concurrent_pod_limit"
                        concurrent_pod_limit = int(zk.get(zk_path)[0])
                        log.info(f"Concurrent job limit for user {user_id} found: {concurrent_pod_limit}")
                except kazoo.exceptions.NoNodeError:
                    pass
                except Exception:
                    log.warning(f"Failed to get user specific concurrent_pod_limit", exc_info=True)
                limitting_state = "RUNNING"
            else:
                limitting_state = "SUBMITTED"

            if concurrent_pod_limit != 0:
                label_selector = f"user={user_id}"
                try:
                    result = api_instance_custom_object.list_namespaced_custom_object(
                        "sparkoperator.k8s.io", "v1beta2", pod_namespace, "sparkapplications",
                        label_selector = label_selector
                    )
                except ApiException as e:
                    log.info("Exception when calling CustomObjectsApi->list_namespaced_custom_object: %s\n" % e)
                    result = {'items': []}

                limit_count = 0
                for app in result['items']:
                    if 'status' not in app or app['status']['applicationState']['state'] == limitting_state:
                        limit_count += 1
                log.debug(f"concurrent_pod_limit check: {concurrent_pod_limit=} {limit_count=}")
                if limit_count >= concurrent_pod_limit:
                    raise OpenEOApiException(
                        code="ConcurrentJobLimit",
                        message=f"Job was not started because concurrent job limit ({concurrent_pod_limit}) is reached.",
                        status_code=400,
                    )

            bucket = get_backend_config().s3_bucket_name

            output_dir = str(self.get_job_output_dir(job_id))
            job_work_dir = self.get_job_work_dir(job_id=job_id)

            job_specification_file = str(job_work_dir / "job_specification.json")
            job_storage = get_job_storage(job_dict=None)
            job_storage.upload_bytes(
                job_specification_json.encode("utf8"),
                job_specification_file.strip("/"),
            )

            eodata_mount = "/eodata2" if use_goofys else "/eodata"

            spark_app_id = k8s_job_name()

            # allow to override the image name via job options, other option would be to deduce it from the udf runtimes being used
            running_image = api_instance_core.read_namespaced_pod(name=os.environ.get("POD_NAME"), namespace=os.environ.get("POD_NAMESPACE")).spec.containers[0].image

            image_name = self._udf_runtimes.udf_runtime_image_repository.resolve_image_alias(
                options.image_name or get_backend_config().processing_container_image or running_image
            )
            log.info(f"Using {image_name=}")

            batch_job_cfg_secret_name = k8s_get_batch_job_cfg_secret_name(spark_app_id)

            max_result_size = '5g'
            if _parse_memory(max_result_size) < _parse_memory(options.driver_memory):
                max_result_size = options.driver_memory
            py_files = self._resolve_udf_dependencies_for_k8s(
                options.udf_dependency_files, job_id=job_id, user_id=user_id
            )
            archives = self._resolve_udf_dependencies_for_k8s(
                options.udf_dependency_archives, job_id=job_id, user_id=user_id
            )

            sparkapplication_dict = k8s_render_manifest_template(
                "sparkapplication.yaml.j2",
                job_name=spark_app_id,
                job_namespace=pod_namespace,
                job_specification=job_specification_file,
                output_dir=output_dir,
                output_file="out",
                metadata_file=JOB_METADATA_FILENAME,
                job_id_short=truncate_job_id_k8s(job_id),
                job_id_full=job_id,
                driver_cores=str(options.driver_cores),
                driver_corerequest=driver_corerequest,
                driver_memory=options.driver_memory,
                max_result_size=max_result_size,
                driver_memory_overhead=options.driver_memory_overhead,
                executor_cores=options.executor_cores,
                executor_corerequest=executor_corerequest,
                executor_memory=options.executor_memory,
                executor_memory_overhead=options.executor_memory_overhead,
                executor_threads_jvm=str(options.executor_threads_jvm),
                executor_stack_size=get_backend_config().default_executor_stack_size,
                python_max_memory = byte_string_as(options.python_memory or "0b") if options.python_memory != JOB_OPTION_DISABLE else JOB_OPTION_DISABLE,
                max_executors=options.max_executors,
                min_executors=options.min_executors,
                api_version=api_version,
                dependencies="[]",  # TODO: use `serialize_dependencies()` here instead? It's probably messy to get that JSON string correctly encoded in the rendered YAML.
                user_id=user_id,
                user_id_short=truncate_user_id_k8s(user_id),
                max_soft_errors_ratio=options.soft_errors_arg(),
                task_cpus=options.task_cpus,
                gdal_dataset_cache_size=str(options.gdal_dataset_cache_size),
                gdal_cachemax=gdal_cachemax,
                current_time=int(time.time()),
                aws_access_key_id=os.environ.get("AWS_ACCESS_KEY_ID"),
                aws_secret_access_key=os.environ.get("AWS_SECRET_ACCESS_KEY"),
                aws_https=os.environ.get("AWS_HTTPS","FALSE"),
                swift_access_key_id=os.environ.get("SWIFT_ACCESS_KEY_ID",os.environ.get("AWS_ACCESS_KEY_ID")),
                swift_secret_access_key=os.environ.get("SWIFT_SECRET_ACCESS_KEY",os.environ.get("AWS_SECRET_ACCESS_KEY")),
                aws_endpoint=os.environ.get("AWS_S3_ENDPOINT","data.cloudferro.com"),
                aws_region=os.environ.get("AWS_REGION","RegionOne"),
                swift_url=os.environ.get("SWIFT_URL"),
                image_name=image_name,
                openeo_backend_config=os.environ.get(ConfigGetter.OPENEO_BACKEND_CONFIG, ""),
                swift_bucket=bucket,
                zookeeper_nodes=os.environ.get("ZOOKEEPERNODES"),
                eodata_mount=eodata_mount,
                archives=",".join(archives),
                py_files=py_files,
                logging_threshold=options.log_level,
                mount_tmp=mount_tmp,
                use_pvc=use_pvc,
                access_token=user.internal_auth_data["access_token"],
                stac_api_access_tokens_snapshot=stac_api_auth_state.build_batch_job_access_tokens_snapshot(),
                fuse_mount_batchjob_s3_bucket=get_backend_config().fuse_mount_batchjob_s3_bucket,
                shared_results_pvc=get_backend_config().shared_results_pvc,
                UDF_PYTHON_DEPENDENCIES_FOLDER_NAME=UDF_PYTHON_DEPENDENCIES_FOLDER_NAME,
                udf_python_dependencies_folder_path=str(job_work_dir / UDF_PYTHON_DEPENDENCIES_FOLDER_NAME),
                udf_python_dependencies_archive_path=str(job_work_dir / UDF_PYTHON_DEPENDENCIES_ARCHIVE_NAME),
                openeo_ejr_api=get_backend_config().ejr_api or "",
                openeo_ejr_backend_id=get_backend_config().ejr_backend_id,
                openeo_ejr_oidc_client_credentials=os.environ.get("OPENEO_EJR_OIDC_CLIENT_CREDENTIALS"),
                profile=profile,
                batch_scheduler=get_backend_config().batch_scheduler,
                yunikorn_queue=get_backend_config().yunikorn_queue,
                yunikorn_scheduling_timeout=get_backend_config().yunikorn_scheduling_timeout.rstrip(),
                yunikorn_user_specific_queues=get_backend_config().yunikorn_user_specific_queues,
                separate_asset_per_band_new_partitioner=os.environ.get("SEPARATE_ASSET_PER_BAND_NEW_PARTITIONER"),
                propagatable_web_app_driver_envars=propagatable_web_app_driver_envars,
                provide_s3_profiles_and_tokens=get_backend_config().provide_s3_profiles_and_tokens,
                batch_job_cfg_secret_name=batch_job_cfg_secret_name,
                batch_job_config_dir=get_backend_config().batch_job_config_dir,
                openeo_jar_path=options.openeo_jar_path or 'local:///opt/geotrellis-extensions-static.jar',
                debug_metrics="true" if options.log_level.lower() == "debug" else "false",
                detailed_metrics="true" if options.detailed_metrics else "false",
                open_telemetry_prometheus_port=get_backend_config().otel_prometheus_metrics_port,
                force_s3proxy=k8sOptions.force_s3proxy,
                layer_catalog_init_image=os.environ.get("LAYER_CATALOG_INIT_IMAGE", "DISABLED"),
                layer_catalog_init_dir=os.environ.get("LAYER_CATALOG_INIT_DIR", "/opt/layercatalogs"),
                layer_catalog_init_pull_policy=os.environ.get("LAYER_CATALOG_INIT_IMAGE_PULL_POLICY", "IfNotPresent"),
                initdata_dir=os.environ.get("INITDATA_DIR", ""),
                credit_plan=execution_details.plan,
                etl_organization_id_str=etl_organization_id_str,
                additional_execution_metrics_file=str(self.get_job_output_dir(job_id) / "additional_execution_metrics.json")
            )
            # Only acts when the deployment's sparkapplication.yaml.j2 extends sparkapplication_podtemplate_base.yaml.j2
            pod_template_findings = k8s_finalize_pod_templates(sparkapplication_dict)
            if pod_template_findings:
                log.warning(
                    f"SparkApplication {spark_app_id} pod templates: {len(pod_template_findings)} finding(s): "
                    + "; ".join(pod_template_findings)
                )

            with self._double_job_registry as dbl_registry:
                try:
                    latest_job_status = dbl_registry.get_job(job_id=job_id, user_id=user_id)["status"]
                    if latest_job_status != JOB_STATUS.CREATED:
                        # While we can again check all different job states the only valid state to proceed is CREATED
                        # in other cases a concurrent event caused a job transition. Given that at the start of this
                        # method the state was valid it is best to just NOOP and communicate the job is started.
                        log.info(f"Job start requested, but already in state {latest_job_status}")
                        return
                    infra_id = get_backend_config().infra_id
                    status_kwargs = {"infra_id": infra_id} if infra_id else {}
                    dbl_registry.set_status(job_id=job_id, user_id=user_id, status=JOB_STATUS.QUEUED, **status_kwargs)
                    # Note: with a shared results PVC, there is nothing to create per job:
                    # the batch job just mounts a subPath of that (externally managed) claim.
                    if (
                        get_backend_config().fuse_mount_batchjob_s3_bucket
                        and not get_backend_config().shared_results_pvc
                    ):
                        persistentvolume_batch_job_results_dict = k8s_render_manifest_template(
                            "persistentvolume_batch_job_results.yaml.j2",
                            job_name=spark_app_id,
                            job_namespace=pod_namespace,
                            mounter=get_backend_config().fuse_mount_batchjob_s3_mounter,
                            mount_options=get_backend_config().fuse_mount_batchjob_s3_mount_options,
                            storage_class=get_backend_config().fuse_mount_batchjob_s3_storage_class,
                            output_dir=output_dir,
                            swift_bucket=bucket,
                        )

                        persistentvolumeclaim_batch_job_results_dict = k8s_render_manifest_template(
                            "persistentvolumeclaim_batch_job_results.yaml.j2",
                            job_name=spark_app_id,
                        )

                        api_instance_core.create_persistent_volume(persistentvolume_batch_job_results_dict, pretty=True)
                        api_instance_core.create_namespaced_persistent_volume_claim(pod_namespace, persistentvolumeclaim_batch_job_results_dict, pretty=True)
                    if get_backend_config().provide_s3_profiles_and_tokens:
                        # For now we cannot access the subject of the initial access token but generally it is the user_id
                        token_path = get_backend_config().batch_job_config_dir / "token"
                        s3_profiles_cfg_batch_secret = k8s_render_manifest_template(
                            "batch_job_cfg_secret.yaml.j2",
                            secret_name=batch_job_cfg_secret_name,
                            job_id=job_id,
                            token=IDP_TOKEN_ISSUER.get_job_token(sub_id=user_id, user_id=user_id, job_id=job_id),
                            profile_file_content=S3Config.from_backend_config(job_id, str(token_path)),
                            force_s3proxy=k8sOptions.force_s3proxy,
                        )

                        api_instance_core.create_namespaced_secret(
                            pod_namespace, s3_profiles_cfg_batch_secret, pretty=True
                        )
                    spark_app = api_instance_custom_object.create_namespaced_custom_object(
                        "sparkoperator.k8s.io",
                        "v1beta2",
                        pod_namespace,
                        "sparkapplications",
                        sparkapplication_dict,
                        pretty=True,
                    )
                    log.info(f"mapped job_id {job_id} to application ID {spark_app_id}")
                    dbl_registry.set_application_id(job_id=job_id, user_id=user_id, application_id=spark_app_id)
                    dbl_registry.set_results_metadata_uri(
                        job_id=job_id,
                        user_id=user_id,
                        results_metadata_uri=job_storage.uri(f"{str(job_work_dir).strip('/')}/{JOB_METADATA_FILENAME}"),
                    )
                    if get_backend_config().provide_s3_profiles_and_tokens:
                        # Adopt the secret (which had to be created before the Spark application that mounts it)
                        # so that Kubernetes cleans it up together with the Spark application.
                        k8s_set_secret_owner_reference(
                            api_instance_core,
                            namespace=pod_namespace,
                            secret_name=batch_job_cfg_secret_name,
                            owner=spark_app,
                            log=log,
                        )

                except ApiException as e:
                    log.error("failed to submit Spark application", exc_info=True)
                    if "AlreadyExists" in e.body:
                        raise OpenEOApiException(message=f"Your job {job_id} was already started.", status_code=400)
                    dbl_registry.set_status(job_id=job_id, user_id=user_id, status=JOB_STATUS.ERROR)

        else:
            runner = YARNBatchJobRunner(principal=self._principal, key_tab=self._key_tab)
            runner.set_default_sentinel_hub_credentials(self._default_sentinel_hub_client_id,self._default_sentinel_hub_client_secret)
            vault_token = None if sentinel_hub_client_alias == 'default' else get_vault_token(sentinel_hub_client_alias)
            job_work_dir = self.get_job_work_dir(job_id=job_id)
            application_id = runner.run_job(
                job_info,
                job_id,
                job_work_dir=job_work_dir,
                log=log,
                user_id=user_id,
                api_version=api_version,
                proxy_user=proxy_user or job_info.get("proxy_user", None),
                vault_token=vault_token,
            )
            with self._double_job_registry as dbl_registry:
                dbl_registry.set_application_id(job_id=job_id, user_id=user_id, application_id=application_id)
                dbl_registry.set_results_metadata_uri(
                    job_id=job_id,
                    user_id=user_id,
                    results_metadata_uri=f"file://{job_work_dir}/{JOB_METADATA_FILENAME}",
                )
                try:
                    dbl_registry.set_status(job_id=job_id, user_id=user_id, status=JOB_STATUS.QUEUED)
                except Exception as e:
                    log.info(
                        f"Failed to set job status to QUEUED in the job registry. The job still started so we continue anyway. {e}"
                    )

    def _resolve_udf_dependencies_for_k8s(self, uris: List[str], *, job_id: str, user_id: str) -> List[str]:
        """Resolve UDF dependency URIs (files or archives), replacing S3 URIs with presigned URLs."""
        try:
            return presign_s3_urls_for_internal_usage(
                uris,
                job_id=job_id,
                user_id=user_id,
                expiration=get_backend_config().udf_dependency_presigned_url_expiration,
            )
        except (ValueError, S3ProxyUnsupportedBucketType) as e:
            # UDF dependency URIs are user provided, so invalid ones are a bad request.
            raise OpenEOApiException(status_code=400, message=f"Invalid UDF dependency: {e}") from e
        except ProxyException as e:
            # Remaining proxy errors (e.g. no proxy configured, credentials issues) are deployment problems.
            raise OpenEOApiException(status_code=500, message=f"Failed to resolve UDF dependency: {e}") from e

    def _determine_container_image_from_process_graph(
        self, process_graph: dict, *, api_version: str = OPENEO_API_VERSION_DEFAULT
    ) -> Union[str, None]:
        try:
            process_registry = GpsProcessing().get_process_registry(api_version=api_version)
            udf_runtimes: List[UdfRuntimeSpecified] = [
                udf.runtime for udf in collect_udfs(process_graph, process_registry=process_registry)
            ]
            image_name = self._udf_runtimes.udf_runtime_image_repository.get_image_from_udf_runtimes(
                runtimes=udf_runtimes
            )
            logger.info(f"Determined container image {image_name!r} from process graph with {set(udf_runtimes)=}")
            return image_name
        except Exception as e:
            logger.warning(f"Failed to determine container image from process graph: {e}", exc_info=True)
            return None

    def _dry_run_source_constraints(
        self,
        process_graph: dict,
        api_version: Union[str, None],
        user_id: str,
        logger_adapter: logging.LoggerAdapter,
    ) -> Tuple[EvalEnv, List[SourceConstraint]]:
        from openeo_driver.dry_run import DryRunDataTracer
        from openeo_driver.ProcessGraphDeserializer import ENV_DRY_RUN_TRACER, convert_node

        # TODO: reduce code duplication between this and ProcessGraphDeserializer
        env = EvalEnv(
            {
                "user": User(user_id),
                # TODO #285: use original GeoPySparkBackendImplementation instead of recreating a new one
                #           or at least set all GeoPySparkBackendImplementation arguments correctly (e.g. through a config)
                "backend_implementation": GeoPySparkBackendImplementation(
                    use_job_registry=False,
                ),
            }
        )

        if api_version:
            env = env.push(
                {
                    "version": api_version,
                    "openeo_api_version": api_version,
                }
            )

        top_level_node = ProcessGraphVisitor.dereference_from_node_arguments(process_graph)
        result_node = process_graph[top_level_node]

        dry_run_tracer = DryRunDataTracer()
        try:
            convert_node(result_node, env=env.push({
                ENV_DRY_RUN_TRACER: dry_run_tracer,
                ENV_SAVE_RESULT: [],
                ENV_FINAL_RESULT: [None],
                "node_caching": False
            }))
        except ProcessUnsupportedException as e:
            logger_adapter.warning(f"start job encountered unknown process - ignoring: {e}")

        source_constraints = dry_run_tracer.get_source_constraints()
        logger_adapter.info("Dry run extracted these source constraints: {s}".format(s=source_constraints))
        return env, source_constraints

    @typechecked
    def _lazy_dry_run(
        self,
        process_graph: dict,
        api_version: Union[str, None],
        user_id: str,
        logger_adapter: logging.LoggerAdapter,
    ) -> Callable[[], Tuple[EvalEnv, List[SourceConstraint]]]:
        """
        Build a function that dry runs the process graph on first call and returns the cached result afterwards.
        Thread-safe: concurrent callers (e.g. a timed out job option tuning thread and the request thread)
        wait for a single dry run instead of each doing their own.
        """
        lock = threading.Lock()

        @cache
        def cached_dry_run() -> Tuple[EvalEnv, List[SourceConstraint]]:
            # deepcopy because the dry run modifies the process graph in place
            return self._dry_run_source_constraints(
                process_graph=deepcopy(process_graph),
                api_version=api_version,
                user_id=user_id,
                logger_adapter=logger_adapter,
            )

        def dry_run() -> Tuple[EvalEnv, List[SourceConstraint]]:
            with lock:
                return cached_dry_run()

        return dry_run

    @typechecked
    def _shadow_stac_size_estimation(
        self,
        dry_run: Callable[[], Tuple[EvalEnv, List[SourceConstraint]]],
        logger_adapter: logging.LoggerAdapter,
    ) -> None:
        """
        "Shadow mode" of STAC based size estimation (issue #1104):
        log the STAC based estimate of each `load_collection` next to the legacy one, without affecting the job.
        """
        config = get_backend_config()
        if config.stac_size_estimation not in ("shadow", "on"):
            return
        try:
            env, source_constraints = dry_run()
            # copy because _extract_load_parameters is stateful
            env = env.push({ENV_MAX_BUFFER: {}, ENV_SOURCE_CONSTRAINTS: deepcopy(source_constraints)})
            for source_id, _constraints in deepcopy(source_constraints):
                if source_id.process_id != "load_collection":
                    continue
                collection_id = source_id.arguments[0]
                try:
                    load_params = _extract_load_parameters(env, source_id=source_id)
                    comparison = compare_load_collection_size_estimates(
                        collection_id=collection_id,
                        load_params=load_params,
                        env=env,
                        time_budget=config.stac_size_estimation_time_budget,
                    )
                    logger_adapter.info(f"STAC size estimation shadow mode: {json.dumps(comparison, default=str)}")
                except Exception as e:
                    logger_adapter.warning(
                        f"STAC size estimation shadow mode: failed for {collection_id!r}: {e!r}", exc_info=True
                    )
        except Exception as e:
            logger_adapter.warning(f"STAC size estimation shadow mode: failed: {e!r}", exc_info=True)

    @typechecked
    def _determine_auto_job_options(
        self,
        process_graph: dict,
        api_version: Union[str, None],
        dry_run: Callable[[], Tuple[EvalEnv, List[SourceConstraint]]],
        logger_adapter: logging.LoggerAdapter,
    ) -> dict:
        """
        Return the performance related job options determined by the configured `job_option_tuners`
        (see `openeogeotrellis.job_option_tuning`), or an empty dict when there is nothing to tune.

        This runs during the synchronous start job request, so it is forced to finish
        within the configured `job_option_tuning_timeout`: on timeout, nothing is tuned.
        """
        config = get_backend_config()
        if not config.job_option_tuners:
            return {}
        timeout = config.job_option_tuning_timeout
        deadline = time.monotonic() + timeout

        def estimate_input_pixel(env, source_constraints, stop_above=None):
            if config.job_option_tuning_input_pixel_estimation == "legacy":
                return GpsProcessing().calculate_estimated_input_pixel(env, source_constraints, strict=True)
            # The STAC requests also respect the overall deadline, so that a timed out thread ends soon as well.
            # `stop_above` (early out) is not needed: the estimate per `load_collection` is cheap apart from STAC.
            return GpsProcessing().estimate_input_pixel_for_tuning(
                env,
                source_constraints,
                stac_time_budget=max(0.0, min(config.stac_size_estimation_time_budget, deadline - time.monotonic())),
            )

        profile = JobProfile(
            process_graph=process_graph,
            dry_run=dry_run,
            process_registry=GpsProcessing().get_process_registry(api_version=api_version),
            estimate_input_pixel=estimate_input_pixel,
            get_collection_metadata=self._catalog.get_collection_metadata,
        )
        # Python threads can not be killed: on timeout, the worker thread is abandoned (not waited for).
        # Its remaining work is bounded: STAC requests respect the deadline,
        # vector feature analysis is capped, and the dry run is shared with the request thread.
        executor = concurrent.futures.ThreadPoolExecutor(max_workers=1, thread_name_prefix="auto-job-options")
        try:
            # copy context (e.g. Flask request context) for request id/user id in logs
            future = executor.submit(
                contextvars.copy_context().run,
                determine_auto_job_options,
                profile=profile,
                tuners=config.job_option_tuners,
                logger_adapter=logger_adapter,
            )
            return future.result(timeout=timeout)
        except concurrent.futures.TimeoutError:
            logger_adapter.warning(f"Determining automatic job options timed out after {timeout}s: not tuning")
            return {}
        finally:
            executor.shutdown(wait=False)

    @typechecked
    def _schedule_and_get_dependencies(  # some we schedule ourselves, some already exist
        self,
        dry_run: Callable[[], Tuple[EvalEnv, List[SourceConstraint]]],
        user_id: str,
        job_id: str,
        job_options: dict,
        sentinel_hub_client_alias: str,
        get_vault_token: Callable[[str], str],
        logger_adapter: logging.LoggerAdapter,
    ) -> List[dict]:
        _, source_constraints = dry_run()

        job_dependencies = []
        batch_request_cache = {}

        for source_id, constraints in source_constraints:
            dependency: Optional[dict] = None
            if source_id.process_id == "load_collection":
                collection_id = source_id.arguments[0]
                properties_criteria = source_id.arguments[1]

                dependency = SentinelHubDependencies.schedule_for_load_collection(
                    collection_id=collection_id,
                    properties_criteria=properties_criteria,
                    constraints=constraints,
                    job_id=job_id,
                    job_options=job_options,
                    sentinel_hub_client_alias=sentinel_hub_client_alias,
                    logger_adapter=logger_adapter,
                    jvm=self._jvm,
                    vault=self._vault,
                    default_sentinel_hub_client_id=self._default_sentinel_hub_client_id,
                    default_sentinel_hub_client_secret=self._default_sentinel_hub_client_secret,
                    get_vault_token=get_vault_token,
                    catalog=self._catalog,
                    batch_request_cache=batch_request_cache,
                )
            elif source_id.process_id == "load_stac":
                dependency = PartialJobResults.get_partial_results_from_load_stac_arguments(
                    arguments=source_id.arguments,
                    extract_own_job_info=lambda url: extract_own_job_info(url, user_id=user_id, batch_jobs=self),
                    logger_adapter=logger_adapter,
                    requests_session=self._requests_session,
                )
            if dependency:
                job_dependencies.append(dependency)

        return job_dependencies

    @lru_cache(maxsize=20)
    def get_result_metadata(self, job_id: str, user_id: str) -> BatchJobResultMetadata:
        with self._double_job_registry as registry:
            job_dict = registry.get_job(job_id, user_id=user_id)

        if job_dict["status"] not in [JOB_STATUS.FINISHED, JOB_STATUS.ERROR]:
            raise JobNotFinishedException

        results_metadata = self.load_results_metadata(job_id, user_id, job_dict)
        return BatchJobResultMetadata(
            assets=self._results_metadata_to_assets(results_metadata, job_id),
            items=self._result_metadata_to_item_assets(results_metadata, job_id),
            links=results_metadata.get("links", []),
            providers=self._get_providers(job_id=job_id, user_id=user_id),
        )

    @deprecated("call get_result_metadata instead")
    @lru_cache(maxsize=20)
    def get_result_assets(self, job_id: str, user_id: str) -> Dict[str, dict]:
        """
        Reads the metadata json file from the job directory
        and returns information about the output files.

        DEPRECATED: usages of this method have to be replaced with retrieving the items directly

        :param job_id: The id of the job to get the results for.
        :param user_id: The id of the user that started the job.

        :return: A mapping between a filename and a dict containing information about that file.
        """
        with self._double_job_registry as registry:
            job_dict = registry.get_job(job_id=job_id, user_id=user_id)

        if job_dict["status"] != JOB_STATUS.FINISHED:
            raise JobNotFinishedException

        results_metadata = self.load_results_metadata(job_id, user_id, job_dict)
        return self._results_metadata_to_assets(results_metadata, job_id)

    def _results_metadata_to_assets(self, results_metadata, job_id):
        out_assets = results_metadata.get("assets", {})
        out_metadata = out_assets.get("out", {})
        bands = [Band(*properties) for properties in out_metadata.get("bands", [])]
        nodata = out_metadata.get("nodata", None)
        media_type = out_metadata.get("type", out_metadata.get("media_type", "application/octet-stream"))

        results_dict = {}

        # ml_model_metadata is added to the metadata when a batch job is completed.
        ml_model_metadata = results_metadata.get("ml_model_metadata", None)
        if ml_model_metadata is not None:
            ml_model_metadata[ASSET_PROPERTY.ML_MODEL_METADATA] = True
            ml_model_metadata[ASSET_PROPERTY.ASSET] = False
            results_dict['ml_model_metadata.json'] = ml_model_metadata

        # If we are retrieving the result files from object storage (S3) then the job directory
        # might not exist inside this container.
        # Normally we would use object storage with a Kubernetes deployment and the original
        # container that ran the job can already be gone.
        # We only want to apply the cases below when we effectively have a job directory:
        # it should exists and should be a directory.
        job_dir = self.get_job_output_dir(job_id=job_id)

        if job_dir.is_dir():
            if os.path.isfile(job_dir / 'out'):
                results_dict['out'] = {
                    # TODO: give meaningful filename and extension
                    ASSET_PROPERTY.ASSET: True,
                    ASSET_PROPERTY.OUTPUT_DIR: str(job_dir),
                    BatchJobs.ASSET_LOCAL_PATH: "out",
                    "type": media_type,
                    "bands": bands,
                    "nodata": nodata
                }

            if os.path.isfile(job_dir / 'profile_dumps.tar.gz'):
                results_dict['profile_dumps.tar.gz'] = {
                    ASSET_PROPERTY.ASSET: True,
                    ASSET_PROPERTY.OUTPUT_DIR: str(job_dir),
                    BatchJobs.ASSET_LOCAL_PATH: "profile_dumps.tar.gz",
                    "type": "application/gzip"
                }

            for file_name in os.listdir(job_dir):
                if file_name.endswith("_metadata.json") and file_name != JOB_METADATA_FILENAME:
                    results_dict[file_name] = {
                        ASSET_PROPERTY.ASSET: True,
                        ASSET_PROPERTY.OUTPUT_DIR: str(job_dir),
                        BatchJobs.ASSET_LOCAL_PATH: file_name,
                        "type": "application/json"
                    }
                elif file_name.endswith("_MULTIBAND.tif"):
                    results_dict[file_name] = {
                        ASSET_PROPERTY.ASSET: True,
                        ASSET_PROPERTY.OUTPUT_DIR: str(job_dir),
                        BatchJobs.ASSET_LOCAL_PATH: file_name,
                        "type": "image/tiff; application=geotiff"
                    }

        #TODO: this is a more generic approach, we should be able to avoid and reduce the guesswork being done above
        #Batch jobs should construct the full metadata, which can be passed on, and only augmented if needed
        for asset_key, asset in out_assets.items():
            if asset_key not in results_dict:
                asset[ASSET_PROPERTY.ASSET] = True

                # When we have retrieved the job metadata from S3 then output_dir will already be filled in,
                # and the value will point to the S3 storage. In that case we don't want to overwrite it here.
                if not ConfigParams().use_object_storage:
                    asset[ASSET_PROPERTY.OUTPUT_DIR] = str(job_dir)

                if "bands" in asset:
                    asset["bands"] = [Band.from_dict(b) for b in asset["bands"]]

                asset.setdefault(
                    # older jobs don't specify "file:local_path" explicitly
                    BatchJobs.ASSET_LOCAL_PATH,
                    relative_asset_path(asset["href"], base_dir=asset.get(ASSET_PROPERTY.OUTPUT_DIR) or job_dir),
                )
                results_dict[asset_key] = asset

        return results_dict

    def _result_metadata_to_item_assets(self, results_metadata: dict, job_id: str) -> dict:
        job_dir = self.get_job_output_dir(job_id=job_id)
        logger.info(f"item_assets has job_dir {job_dir}")
        items = deepcopy(results_metadata.get("items", []))
        for item in items:
            for asset in item["assets"].values():
                if ASSET_PROPERTY.OUTPUT_DIR not in asset and not asset["href"].startswith("s3://"):
                    asset[ASSET_PROPERTY.OUTPUT_DIR] = str(job_dir)

                asset.setdefault(
                    # older jobs don't specify "file:local_path" explicitly
                    BatchJobs.ASSET_LOCAL_PATH,
                    relative_asset_path(asset["href"], base_dir=asset.get(ASSET_PROPERTY.OUTPUT_DIR) or job_dir),
                )
        return {item["id"]: item for item in items}


    def get_results_metadata_path(self, job_id: str) -> Path:
        return self.get_job_output_dir(job_id) / JOB_METADATA_FILENAME

    def load_results_metadata(self, job_id: str, user_id: str, job_dict: dict = None) -> dict:
        if job_dict is None:
            with self._double_job_registry as registry:
                job_dict = registry.get_job(job_id=job_id, user_id=user_id)

        job_storage = get_job_storage(job_dict=job_dict)
        key = get_results_metadata_key(job_dict, default=str(self.get_results_metadata_path(job_id=job_id)))
        results_metadata = self._read_results_metadata(job_id, job_storage, key)
        if results_metadata and (registry_usage := job_dict.get("usage")) is not None:
            # Some fields in results metadata file can be outdated. Update those directly from the job registry.
            results_metadata["usage"] = registry_usage

        if (not results_metadata  or len(results_metadata) == 0 ) and "results_metadata" in job_dict:
            logger.debug("Loading results metadata from job registry", extra={"job_id": job_id})
            results_metadata = job_dict["results_metadata"]

        return convert_legacy_properties(results_metadata)

    def _read_results_metadata(self, job_id: str, job_storage: JobStorage, key: str) -> dict:
        """Read results metadata JSON file from given job storage, defaulting to {} when not available."""
        logger.debug(f"Loading results metadata from {job_storage.uri(key)}", extra={"job_id": job_id})
        try:
            results_metadata = json.loads(job_storage.download_bytes(key))
        except Exception:
            logger.warning(
                f"Could not retrieve results metadata from {job_storage.uri(key)}, defaulting to {{}}",
                exc_info=True,
                stack_info=True,
                extra={"job_id": job_id},
            )
            return {}
        logger.debug(f"results_metadata in {key} is {results_metadata if not results_metadata else 'not empty'}")
        return results_metadata

    def _get_providers(self, job_id: str, user_id: str) -> List[dict]:
        results_metadata = self.load_results_metadata(job_id, user_id)
        return results_metadata.get("providers", [])

    def get_log_entries(
        self,
        job_id: str,
        *,
        user_id: str,
        offset: Union[str, None] = None,
        limit: Union[str, None] = None,
        level: str = DEFAULT_LOG_LEVEL_RETRIEVAL,
        audience: Optional[str] = None,
    ) -> Iterable[dict]:
        supported_audiences = [AUDIENCE_USER, AUDIENCE_DEVELOPER, "all"]
        if audience and audience not in supported_audiences:
            raise OpenEOApiException(
                status_code=400,
                code="InvalidAudience",
                message=f"Invalid audience {audience!r}, should be one of {supported_audiences}.",
            )
        # will throw if job doesn't match user
        job_info = self.get_job_info(job_id=job_id, user_id=user_id)
        if job_info.status in [JOB_STATUS.CREATED, JOB_STATUS.QUEUED]:
            return iter(())

        return elasticsearch_logs(
            job_id=job_id,
            create_time=job_info.created,
            offset=offset,
            level=level,
            # "developer" already disables audience filtering, so "all" is an alias for it.
            audience=AUDIENCE_DEVELOPER if audience == "all" else (audience or AUDIENCE_USER),
        )

    def cancel_job(self, job_id: str, user_id: str):
        with self._double_job_registry as registry:
            job_info = registry.get_job(job_id=job_id, user_id=user_id)

        if job_info["status"] in [
            JOB_STATUS.CREATED,
            JOB_STATUS.FINISHED,
            JOB_STATUS.ERROR,
            JOB_STATUS.CANCELED,
        ]:
            return

        application_id = job_info['application_id']
        logger.debug(f"Cancelling job with application_id: {application_id}")

        if application_id:  # can be empty if awaiting SHub dependencies (OpenEO status 'queued')
            if ConfigParams().is_kube_deploy:
                import kubernetes.client.exceptions
                api_instance_custom_object = kube_client("CustomObject")
                api_instance_core = kube_client("Core")
                group = "sparkoperator.k8s.io"
                version = "v1beta2"
                namespace = ConfigParams().pod_namespace
                plural = "sparkapplications"
                name = application_id
                logger.debug(f"Sending API call to kubernetes to delete job: {name}")
                try:
                    delete_response_sparkapplication = api_instance_custom_object.delete_namespaced_custom_object(group, version, namespace, plural, name)
                    logger.debug(
                        f"Killed corresponding Spark job {application_id} with kubernetes API call "
                        f"DELETE /apis/{group}/{version}/namespaces/{namespace}/{plural}/{name}",
                        extra = {'job_id': job_id, 'API response': delete_response_sparkapplication}
                    )
                except kubernetes.client.exceptions.ApiException as e:
                    if e.status == 404:
                        # TODO: more precise checking that it was indeed the app that was not found (instead of k8s api itself).
                        logger.info(
                            f"Sparkapplication {application_id} could not be found."
                        )

                # Note: a shared results PVC is managed externally and outlives individual jobs,
                # so there is nothing to delete per job in that case.
                if get_backend_config().fuse_mount_batchjob_s3_bucket and not get_backend_config().shared_results_pvc:
                    try:
                        delete_response_pv = api_instance_core.delete_persistent_volume(application_id, pretty=True)
                        logger.debug(
                            f"Removed PV {application_id} with kubernetes API call",
                            extra = {'job_id': job_id, 'API response': delete_response_pv}
                        )
                        delete_response_pvc = api_instance_core.delete_namespaced_persistent_volume_claim(application_id, namespace, pretty=True)
                        logger.debug(
                            f"Removed PVC {application_id} with kubernetes API call",
                            extra = {'job_id': job_id, 'API response': delete_response_pvc}
                        )
                    except kubernetes.client.exceptions.ApiException as e:
                        if e.status == 404:
                            # TODO: more precise checking that it was indeed the app that was not found (instead of k8s api itself).
                            logger.info(
                                f"The storage resources for {application_id} could not be found."
                            )

                if get_backend_config().provide_s3_profiles_and_tokens:
                    batch_job_cfg_secret_name = k8s_get_batch_job_cfg_secret_name(application_id)
                    try:
                        delete_response_secret = api_instance_core.delete_namespaced_secret(
                            name=batch_job_cfg_secret_name,
                            namespace=namespace,
                            pretty=True
                        )
                        logger.debug(
                            f"Removed secret {batch_job_cfg_secret_name} with kubernetes API call",
                            extra={'job_id': job_id, 'API response': delete_response_secret}
                        )
                    except kubernetes.client.exceptions.ApiException as e:
                        if e.status == 404:
                            logger.info(
                                f"The secret {batch_job_cfg_secret_name} could not be found."
                            )
                        else:
                            logger.warning(
                                f"Got exception {e} when deleting secret {batch_job_cfg_secret_name}"
                            )

                with self._double_job_registry:
                    registry.set_status(job_id=job_id, user_id=user_id, status=JOB_STATUS.CANCELED)
            else:
                # TODO: extract this logic and move YARNBatchJobRunner or related?
                #       and get rid of hardcoded VITO references
                try:
                    # TODO: is it necessary to do this with curl subprocess instead of requests?
                    yarn_api_base_url = get_backend_config().yarn_rest_api_base_url
                    kill_spark_job = subprocess.run(
                        ["curl", "--location-trusted", "--fail", "--negotiate", "-u", ":", "--insecure", "-X", "PUT",
                         "-H", "Content-Type: application/json", "-d", '{"state": "KILLED"}',
                         f"{yarn_api_base_url}/ws/v1/cluster/apps/{application_id}/state"],
                        timeout=20,
                        check=True,
                        universal_newlines=True,
                        stdout=subprocess.PIPE, stderr=subprocess.STDOUT  # combine both output streams into one
                    )

                    logger.debug(f"Killed corresponding Spark job {application_id} with command {kill_spark_job.args!r}",
                                 extra={'job_id': job_id})
                except CalledProcessError as e:
                    logger.warning(f"Could not kill corresponding Spark job {application_id}, output was: {e.stdout}",
                                   exc_info=True, extra={'job_id': job_id})
                finally:
                    with self._double_job_registry as registry:
                        registry.set_status(job_id=job_id, user_id=user_id, status=JOB_STATUS.CANCELED)
        else:
            with self._double_job_registry as registry:
                registry.remove_dependencies(job_id=job_id, user_id=user_id)
                registry.set_status(job_id=job_id, user_id=user_id, status=JOB_STATUS.CANCELED)

    def delete_job(self, job_id: str, user_id: str):
        self._delete_job(job_id, user_id, propagate_errors=False)

    def _delete_job(self, job_id: str, user_id: str, propagate_errors: bool, verify_deletion: bool = True):
        # Cancel the job first if it is still running.
        try:
            self.cancel_job(job_id, user_id)
        except InternalException:  # job never started, not an error
            pass
        except CalledProcessError as e:
            if e.returncode == 255 and "doesn't exist in RM" in e.stdout:  # already finished and gone, not an error
                pass
            elif propagate_errors:
                raise
            else:
                logger.warning("Unable to kill corresponding Spark job for job {j}: {a!r}\n{o}".format(j=job_id, a=e.cmd,
                                                                                                       o=e.stdout),
                               exc_info=e, extra={'job_id': job_id})
        self.cleanup_job_resources(job_id, user_id, propagate_errors)

        # Finally, delete from the job registry.
        with self._double_job_registry as registry:
            registry.delete_job(job_id=job_id, user_id=user_id, verify_deletion=verify_deletion)

        logger.info("Deleted job {u}/{j}".format(u=user_id, j=job_id), extra={'job_id': job_id})

    def cleanup_job_resources(self, job_id: str, user_id: str, propagate_errors: bool = True, delete_dependency_sources: bool = True):
        """
        Delete all storage artifacts associated with a batch job.

        This includes:
        - The job output directory on disk
        - Sentinel Hub batch process dependency sources (S3 and disk)
        - S3 object storage (for Kubernetes deployments)
        """
        self.delete_job_output_dir(job_id, propagate_errors)

        # Delete possible sentinelhub batch process dependency sources.
        if delete_dependency_sources:
            self.delete_batch_process_dependency_sources_for_job(job_id, user_id, propagate_errors)

        # Delete from s3 object storage if applicable.
        config_params = ConfigParams()
        if config_params.is_kube_deploy:
            # Kubernetes batch jobs are stored using s3 object storage.
            logger.info(f"Kube_deploy: Deleting directory from s3 object storage.")
            prefix = str(self.get_job_output_dir(job_id))[1:]
            self._jvm.org.openeo.geotrellis.creo.CreoS3Utils.deleteCreoSubFolder(
                get_backend_config().s3_bucket_name, prefix
            )

    def delete_job_output_dir(self, job_id: str, propagate_errors: bool = True):
        """Delete the output directory for a batch job."""
        job_dir = self.get_job_output_dir(job_id)

        try:
            shutil.rmtree(job_dir)
            logger.info("Deleted job output directory {p}".format(p=job_dir), extra={'job_id': job_id})
        except FileNotFoundError:
            logger.info("Job output directory {p} does not exist, nothing to delete".format(p=job_dir),)
            pass  # nothing to delete, not an error
        except Exception as e:
            # always log because the exception doesn't show the job directory
            logger.warning("Could not recursively delete {p}".format(p=job_dir), exc_info=e, extra={'job_id': job_id})
            if propagate_errors:
                raise

    def delete_batch_process_dependency_sources_for_job(
        self, job_id: str, user_id: str, propagate_errors: bool = True
    ):
        """
        Delete batch process dependency sources for a job, fetching the sources from the registry.
        """
        with self._double_job_registry as registry:
            job_info = registry.get_job(job_id=job_id, user_id=user_id)
        dependency_sources = get_deletable_dependency_sources(job_info)

        if dependency_sources:
            self.delete_batch_process_dependency_sources(job_id, dependency_sources, propagate_errors)

    @deprecated("call delete_batch_process_dependency_sources instead")
    def delete_batch_process_results(self, job_id: str, subfolders: List[str], propagate_errors: bool):
        dependency_sources = [f"s3://{sentinel_hub.OG_BATCH_RESULTS_BUCKET}/{subfolder}" for subfolder in subfolders]
        self.delete_batch_process_dependency_sources(job_id, dependency_sources, propagate_errors)

    def delete_batch_process_dependency_sources(self, job_id: str, dependency_sources: List[str],
                                                propagate_errors: bool):
        def is_disk_source(dependency_source: str) -> bool:
            return dependency_source.startswith("file:")

        def is_s3_source(dependency_source: str) -> bool:
            return not is_disk_source(dependency_source)

        results_locations = [source for source in dependency_sources if is_s3_source(source)]
        assembled_folders = [urlparse(source).path for source in dependency_sources if is_disk_source(source)]

        s3_service = self._jvm.org.openeo.geotrellissentinelhub.S3Service()

        for results_location in results_locations:
            uri_parts = urlparse(results_location)
            bucket_name = uri_parts.hostname
            subfolder = uri_parts.path[1:]

            try:
                s3_service.delete_batch_process_results(bucket_name, subfolder)
            except Py4JJavaError as e:
                java_exception = e.java_exception

                if (java_exception.getClass().getName() ==
                        'org.openeo.geotrellissentinelhub.S3Service$UnknownFolderException'):
                    logger.warning("Could not delete unknown Sentinel Hub result folder s3://{b}/{f}"
                                   .format(b=bucket_name, f=subfolder), extra={'job_id': job_id})
                elif propagate_errors:
                    raise
                else:
                    logger.warning("Could not delete Sentinel Hub result folder s3://{b}/{f}"
                                   .format(b=bucket_name, f=subfolder), exc_info=e, extra={'job_id': job_id})

        if results_locations:
            logger.info("Deleted Sentinel Hub result folder(s) {fs} for batch job {j}".format(fs=results_locations,
                                                                                              j=job_id),
                        extra={'job_id': job_id})

        for assembled_folder in assembled_folders:
            try:
                shutil.rmtree(assembled_folder)
            except Exception as e:
                logger.warning("Could not recursively delete {p}".format(p=assembled_folder), exc_info=e,
                               extra={'job_id': job_id})
                if propagate_errors:
                    raise

        if assembled_folders:
            logger.info("Deleted Sentinel Hub assembled folder(s) {fs} for batch job {j}"
                        .format(fs=assembled_folders, j=job_id), extra={'job_id': job_id})


class GpsUdfRuntimes(backend.UdfRuntimes):
    def __init__(self):
        super().__init__()
        self.udf_runtime_image_repository = UdfRuntimeImageRepository.from_config()

    def get_udf_runtimes(self) -> dict:
        runtimes = self.udf_runtime_image_repository.get_udf_runtimes_response()
        if ConfigParams().is_kube_deploy or smart_bool(os.environ.get("OPENEO_LOCAL_DEBUGGING", "false")):
            runtimes["EOAP-CWL"] = {
                "default": "1",
                "title": "EOAP-CWL",
                "type": "language",
                "versions": {"1": {"libraries": {}}},
            }
        return runtimes
