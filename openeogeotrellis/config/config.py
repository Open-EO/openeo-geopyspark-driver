from __future__ import annotations

import abc
import logging
import os
from pathlib import Path
from typing import List, Optional, Union, Dict

import attrs
from openeo_driver.config import OpenEoBackendConfig, from_env_as_list
from openeo_driver.config.base import openeo_backend_config_class
from openeo_driver.constants import JOB_STATUS
from openeo_driver.users import User
from openeo_driver.users.oidc import OidcProvider
from openeo_driver.util.auth import ClientCredentials
from openeo_driver.utils import smart_bool

from openeogeotrellis import get_backend_version
from openeogeotrellis.config.job_option_tuning import JobOptionTuner, validate_disjoint_tuners
from openeogeotrellis.config.constants import UDF_DEPENDENCIES_INSTALL_MODE
from openeogeotrellis.config.integrations.calrissian_config import CalrissianConfig

from openeogeotrellis.integrations.credit_check import CreditCheck, AlwaysAllowCreditCheck

from openeogeotrellis.deploy import (
    build_gps_backend_deploy_metadata,
    find_geotrellis_jars,
)

_log = logging.getLogger(__name__)


def _default_capabilities_deploy_metadata() -> dict:
    metadata = build_gps_backend_deploy_metadata(
        packages=[
            "openeo",
            "openeo_driver",
            "openeo-geopyspark",
            "geopyspark-openeo",
        ],
        jar_paths=find_geotrellis_jars(),
    )
    return metadata


# TODO: avoid KUBE env var and just default to False in general
_is_kube_deploy = smart_bool(os.environ.get("KUBE", False))


class EtlApiConfig(metaclass=abc.ABCMeta):
    """
    Interface for configuration of ETL API access (possibly dynamic based on user, ...).

    The basic design idea of this interface is to use the ETL API root URL as full identifier of an ETL API.
    Being a simple string, instead of a complex object (e.g. an `EtlApi` instance), it does not raise
    serialization challenges when there is need to pass it from the web app context to the batch job tracker context.

    The ETL API selection strategy is to be implemented in `get_root_url()`,
    which can use the provided user object or job options to pick the appropriate ETL API root URL.
    Note that there is no guarantee that either of these inputs is available.
    Typically, the job options will be provided in a job tracker context
    and the user object will be provided in a synchronous processing request context.

    Additional dependencies to (re)construct an operational `EtlApi` instance can be obtained with dedicated methods
    using the ETL API root URL identifier, e.g. client credentials with `get_client_credentials(root_url)`.
    """

    @abc.abstractmethod
    def get_root_url(self, *, user: Optional[User] = None, job_options: Optional[dict] = None) -> str:
        """Get root URL of the ETL API"""
        ...

    def get_client_credentials(self, root_url: str) -> Union[ClientCredentials, None]:
        """Get client credentials corresponding to root URL."""
        return None


@openeo_backend_config_class
class GpsBackendConfig(OpenEoBackendConfig):
    """
    Configuration for GeoPySpark backend.

    Meant to gradually replace ConfigParams (Open-EO/openeo-geopyspark-driver#285)
    """

    # identifier for this config
    id: Optional[str] = None

    capabilities_backend_version: str = get_backend_version()
    capabilities_deploy_metadata: dict = attrs.Factory(_default_capabilities_deploy_metadata)
    capabilities_extras: Optional[dict] = None
    processing_software = f"openeo-geopyspark-driver-{get_backend_version()}"

    oidc_providers: List[OidcProvider] = attrs.Factory(list)

    layer_catalog_files: List[str] = os.environ.get("OPENEO_CATALOG_FILES", "layercatalog.json").split(",")

    # Temporary feature flag for preventing to run UDFs in driver process (https://github.com/Open-EO/openeo-geopyspark-driver/issues/404)
    # TODO: remove this temporary feature flag
    allow_run_udf_in_driver: bool = False

    # Intermediate file format of `aggregate_spatial` results: "csv" (default) or "parquet".
    aggregate_spatial_output_format: str = "csv"

    # Where the JVM writes the intermediate `aggregate_spatial` output:
    # "file" (default): a directory on the local/shared volume,
    # "distributed": a directory below `aggregate_spatial_distributed_output_root` on the Spark filesystem
    # (no shared volume needed), which is fetched through Spark (using its `fs.s3a.*` configuration) and cleaned up.
    # The driver-local directories with the result are removed when the result is no longer used.
    aggregate_spatial_output_filesystem: str = "file"

    # Root (URI) for "distributed" `aggregate_spatial` output, e.g. "s3a://openeo-tmp/aggregate_spatial".
    aggregate_spatial_distributed_output_root: Optional[str] = None

    # `aggregate_spatial` with at most this number of polygons collects the result in memory
    # instead of writing files (0 disables).
    aggregate_spatial_in_memory_max_polygons: int = 0

    # TODO: eliminate hardcoded VITO/Terrascope specific defaults?
    shared_temp_parent_candidates: List[str] = attrs.Factory(
        lambda: ["/data/projects/OpenEO/timeseries", "/shared_pod_volume"]
    )

    setup_kerberos_auth: bool = not _is_kube_deploy

    # TODO: possible to disable enrichment by default?
    # TODO: bad config name: enrichment is not only about opensearch anymore (it's even being phased out completely)
    opensearch_enrich: bool = True
    # TODO: eliminate hardcoded VITO/Terrascope resources
    default_opensearch_endpoint: str = "https://services.terrascope.be/catalogue"

    # TODO: eliminate hardcoded VITO-specific defaults?
    logging_es_hosts: List[str] = os.environ.get("LOGGING_ES_HOSTS", "https://es-infra.vgt.vito.be").split(",")
    # TODO: this index pattern is specifically used for fetching batch job logs, which is not obvious from the name (and env var)
    logging_es_index_pattern: str = os.environ.get("LOGGING_ES_INDEX_PATTERN", "openeo-*-index-1m*")

    # TODO eliminate hardcoded VITO reference
    vault_addr: Optional[str] = os.environ.get("VAULT_ADDR", "https://vault.vgt.vito.be")

    zookeeper_hosts: List[str] = attrs.Factory(
        from_env_as_list(
            "ZOOKEEPERNODES",
            # TODO: eliminate hardcoded default once config is set where necessary
            default="epod-master1.vgt.vito.be:2181,epod-master2.vgt.vito.be:2181,epod-master3.vgt.vito.be:2181",
        )
    )
    zookeeper_root_path: str = attrs.field(
        default="/openeo", validator=attrs.validators.matches_re("^/.+"), converter=lambda s: s.rstrip("/")
    )
    # SASL options for ZK connection auth (GSSAPI/Kerberos on rscluster)
    zookeeper_sasl_options: Optional[dict] = None
    # Digest ACL credentials for ZK znode-level auth.
    zookeeper_auth_username: Optional[str] = attrs.Factory(lambda: os.environ.get("ZOOKEEPER_USERNAME"))
    zookeeper_auth_password: Optional[str] = attrs.Factory(lambda: os.environ.get("ZOOKEEPER_PASSWORD"))

    udp_registry_zookeeper_client_reuse: bool = False

    ejr_api: Optional[str] = os.environ.get("OPENEO_EJR_API")
    ejr_backend_id: str = os.environ.get("OPENEO_EJR_BACKEND_ID", "unknown")
    ejr_credentials_vault_path: Optional[str] = "UNUSED_AND_TO_BE_REMOVED"
    ejr_preserialize_process: bool = False

    # TODO #531 eliminate this config favor of etl_api_config strategy below
    etl_api: Optional[str] = os.environ.get("OPENEO_ETL_API")
    etl_source_id: str = "TerraScope/MEP"
    use_etl_api_on_sync_processing: bool = False
    etl_api_report_added_value_on_sync_processing: bool = False
    etl_dynamic_api_flag: Optional[str] = None  # TODO #531 eliminate this temporary feature flag? Unused now

    # TODO #531 this config is meant to replace `etl_api` from above
    etl_api_config: Optional[EtlApiConfig] = None

    prometheus_api: Optional[str] = os.environ.get("OPENEO_PROMETHEUS_API")
    otel_prometheus_metrics_port: int = int(os.environ.get("OPENEO_OTEL_PROMETHEUS_METRICS_PORT", "9464"))

    max_executor_or_driver_memory: str = "64G"  # Executors and drivers have the same amount of memory

    # TODO #734: these "usage" defaults are a hack in absence of more accurate credit attribution
    #   for synchronous processing. Can they be eliminated?
    default_usage_cpu_seconds: float = 1.5 * 3600
    default_usage_byte_seconds: float = 3 * 1024 * 1024 * 1024 * 3600
    # Usage charged by the job tracker for a finished batch job when Prometheus has no CPU or memory usage for it
    # (e.g. very short-lived pods).
    job_tracker_fallback_usage_cpu_seconds: float = 0.5 * 3600
    job_tracker_fallback_usage_byte_seconds: float = 1.5 * 1024 * 1024 * 1024 * 3600
    report_usage_sentinelhub_pus: bool = True
    batch_job_base_fee_credits: Optional[float] = None
    use_new_billing_system: bool = False

    default_soft_errors: float = 0.1

    s1backscatter_elev_geoid: Optional[str] = os.environ.get("OPENEO_S1BACKSCATTER_ELEV_GEOID")

    """
    Object storage bucket for batch job files.
    """
    # TODO: generically named config for a single bucket: not future/feature-proof (support for multiple buckets)
    s3_bucket_name: str = os.environ.get("SWIFT_BUCKET", "OpenEO-data")

    """
    Object storage type to exchange batch job files (currently: the job specification)
    between web app driver and batch job driver (see `openeogeotrellis.integrations.job_storage`):

    - "unspecified" (default, deprecated): legacy fallback to S3 bucket `s3_bucket_name`.
      Will become invalid in the future: set an explicit type instead.
    - "aws_s3": S3 bucket `job_aws_s3_bucket_name`.
    - "azure_blob": Azure Blob Storage container `job_azure_storage_container_name`
      in storage account `job_azure_storage_account_name`.
    """
    job_storage_type: str = attrs.field(
        default="unspecified",
        validator=attrs.validators.in_(["unspecified", "aws_s3", "azure_blob"]),
    )
    job_aws_s3_bucket_name: Optional[str] = None
    job_azure_storage_account_name: Optional[str] = None
    job_azure_storage_container_name: Optional[str] = None

    """
    S3 bucket to temporarily store ML models (e.g. random forest) in, so they can be loaded by executors
    through the s3a connector. Only used on Kubernetes deployments.
    """
    ml_models_s3_bucket: str = "openeo-ml-models-dev"

    fuse_mount_batchjob_s3_bucket: bool = smart_bool(os.environ.get("FUSE_MOUNT_BATCHJOB_S3_BUCKET", False))
    fuse_mount_batchjob_s3_mounter: str = os.environ.get("FUSE_MOUNT_BATCHJOB_S3_MOUNTER", "s3fs")
    fuse_mount_batchjob_s3_mount_options: str = os.environ.get("FUSE_MOUNT_BATCHJOB_S3_MOUNT_OPTIONS", "-o uid=18585 -o gid=18585 -o compat_dir")
    fuse_mount_batchjob_s3_storage_class: str = os.environ.get("FUSE_MOUNT_BATCHJOB_S3_STORAGE_CLASS", "csi-s3")

    """
    Name of a pre-existing, shared PersistentVolumeClaim (ReadWriteMany, bound to a PV
    rooted at `<bucket>/batch_jobs`) to mount batch job results from. Each batch job mounts it under
    its own `subPath` (the job id), so no per-job PersistentVolume/PersistentVolumeClaim is created.
    When not set, a PersistentVolume and PersistentVolumeClaim are created per batch job.
    The shared volume and claim are expected to be provisioned outside of this application.
    Only has effect when `fuse_mount_batchjob_s3_bucket` is enabled.
    """
    shared_results_pvc: Optional[str] = attrs.field(factory=lambda: os.environ.get("SHARED_RESULTS_PVC"))

    batch_scheduler: str = "default-scheduler"
    yunikorn_queue: str = os.environ.get("YUNIKORN_QUEUE", "root.default")
    yunikorn_scheduling_timeout: str = os.environ.get("YUNIKORN_SCHEDULING_TIMEOUT", "10800")
    yunikorn_user_specific_queues: bool = smart_bool(os.environ.get("YUNIKORN_USER_SPECIFIC_QUEUES", False))

    """
    OpenEO job statuses for which the job tracker immediately deletes the Kubernetes
    SparkApplication, after the job status and resource usage have been successfully persisted in the
    job registry. Deleting the SparkApplication also frees up the resources owned by it
    (driver/executor pods, operator-managed config maps, ...) instead of waiting for the
    `timeToLiveSeconds` of the Spark operator to kick in.
    Use an empty list to disable this cleanup. Only has effect on Kubernetes deployments.
    """
    job_tracker_cleanup_openeo_statuses: List[str] = attrs.field(
        factory=lambda: [JOB_STATUS.FINISHED],
    )

    """
    Reading strategy for load_collection and load_stac processes:
    load_by_target_partition: first apply a partitioner, then simply read data for each partition
    This avoids moving data around after reading, allowing the reading step to be followed immediately by next processes.
    load_per_product: group by source product filename, then perform reads, then regroup data according to optimal partitioner for subsequent processes.
    This strategy is faster when there is a high overhead/latency of opening products, for instance observed when reading jpeg2000 on S3. It does require
    the data to be moved around in the cluster for subsequent processing.

    The default can be overridden by feature_flags.
    """
    default_reading_strategy: str = "load_by_target_partition"

    """
    Controls the default number of threads for the batch job executors Java Virtual Machine.
    These threads are used for additional parallelism, for instance when reading data, but may cause threading issues if
    used in combination with not thread-safe libraries.
    When reading with GDAL, a lower number of threads may be beneficial, as GDAL also performs its own threading.
    """
    default_executor_threads_jvm: int = 10

    """
    The default number of datasets that will be cached in batch jobs. A large cache will increase memory usage.
    """
    default_gdal_dataset_cache_size: int = 16

    """
    The default cache size in megabytes, which is used by GDAL. This setting applies to batch jobs.
    """
    default_gdal_cachemax: int = 150

    """
    The default maximum number of executors for batch jobs. A high number of executors can cause high costs, as allocated
    executors may be idle for a relatively high amount of time.
    We set this to 20 in kubernetes environments.
    """
    default_max_executors: int = 100

    """
    The default minimum number of executors for batch jobs (Spark dynamic allocation).
    """
    default_min_executors: int = 2

    """
    Automatic tuning of performance related job options (see `openeogeotrellis.job_option_tuning`).
    Only the listed tuners are enabled (empty list: no tuning), each configured through its own settings
    (see `openeogeotrellis.config.job_option_tuning`). Tuners must own disjoint job options.
    Example: `tests/backend_config.py`.
    """
    job_option_tuners: List[JobOptionTuner] = attrs.field(factory=list, validator=validate_disjoint_tuners)

    # Deprecated and ignored, replaced by `job_option_tuners`.
    small_job_options: Optional[dict] = None
    small_job_max_nodes: Optional[int] = None
    small_job_max_estimated_input_pixel: Optional[float] = None
    small_job_included_collections: Optional[List[str]] = None

    """
    STAC based estimation of the dimension sizes of `load_collection` data cubes
    (see `openeogeotrellis.stac.size_estimation` and issue #1104):
    - "off": disabled
    - "shadow": estimate at batch job start and only log the result (next to the legacy estimate),
      without affecting the job
    - "on": like "shadow", and also use the STAC based estimate (where available) for the estimated input pixels
      of automatic job option tuning (`job_option_tuners`). The extent check is not affected.
    """
    stac_size_estimation: str = attrs.field(default="off", validator=attrs.validators.in_(["off", "shadow", "on"]))
    """Overall time budget (in seconds) for the STAC requests of a single STAC based size estimation."""
    stac_size_estimation_time_budget: float = 5.0
    """
    Input pixel estimation used by job option tuning (e.g. small job detection):
    - "legacy": heuristic estimate (`GpsProcessing.calculate_estimated_input_pixel`)
    - "stac": STAC based estimate (`GpsProcessing.estimate_input_pixel_from_stac`)
    """
    job_option_tuning_input_pixel_estimation: str = attrs.field(
        default="legacy", validator=attrs.validators.in_(["legacy", "stac"])
    )
    """
    Timeout (in seconds) for determining automatic job options (dry run and input pixel estimation)
    during the (synchronous) start job request. On timeout, no job options are tuned.
    """
    job_option_tuning_timeout: float = 30.0

    default_driver_memory: str = "8G"

    default_driver_memoryOverhead: str = "2G"

    default_executor_memory: str = "2G"

    default_executor_memoryOverhead: str = "3G"

    default_python_memory: str = None

    default_executor_cores: int = 2

    """
    The default JVM thread stack size for batch job executors. The default JVM stack size (512KB) may be insufficient
    for deeply recursive call stacks (e.g. during object deserialization), leading to StackOverflowErrors.
    """
    default_executor_stack_size: str = "4m"

    """
    The default tile size to use for processing. By default, it is not set and the backend tries to determine a value.
    To minimize memory use, a small default size like 128 can be set. For cases with more memory per cpu, larger sizes are relevant.
    """
    default_tile_size:Optional[int] = None

    """
    Default for the maximum partition size to target when repartitioning data cubes.
    This default is not necessarily used everywhere, but can be used by the backend in locations where an optimal partition
    size is needed.
    The size is provided in megabytes.
    """
    default_max_partition_size: Optional[int] = None

    """
    Default for retaining tiles that contain only NODATA when loading data (`load_collection`/`load_stac`).
    Can be overridden by the "retain_nodata_tiles" feature flag.
    """
    default_retain_nodata_tiles: bool = False

    """
    Default width and height (in pixels) of the parts in which a large output is computed when
    the "sharding" job option is enabled. Matches Zarr v3 default spatial shard size.
    Can be overridden per `save_result` with the "shard_size" format option.
    It has to be a multiple of the tile size (and Zarr inner chunk size) of the output.
    """
    default_shard_size: int = 4096

    """
    Default number of parts of an output (see "sharding") that are computed at the same time.
    Can be overridden with the "shard-parallelism" job option, up to `max_shard_parallelism`.
    """
    default_shard_parallelism: int = 2
    max_shard_parallelism: int = 8

    job_dependencies_poll_interval_seconds: float = 60  # poll every x seconds
    job_dependencies_max_poll_delay_seconds: float = 60 * 60 * 24 * 7  # for a maximum delay of y seconds

    udf_dependencies_pypi_index: Optional[str] = attrs.field(
        default=None, metadata={"description": "Custom PyPI index to use to install UDF dependencies"}
    )
    udf_dependencies_sleep_after_install: Optional[float] = None
    udf_dependencies_install_mode: str = attrs.field(
        # TODO: before being configurable, "direct" was original install mode, so it's the default for now.
        #       Make "disabled" the default however?
        default=UDF_DEPENDENCIES_INSTALL_MODE.DIRECT,
        validator=attrs.validators.in_(
            [
                UDF_DEPENDENCIES_INSTALL_MODE.DISABLED,
                UDF_DEPENDENCIES_INSTALL_MODE.DIRECT,
                UDF_DEPENDENCIES_INSTALL_MODE.ZIP,
            ]
        ),
    )

    # TODO #1387 deprecate this processing_container_image in favor of container_images_and_udf_runtimes?
    processing_container_image: Optional[str] = attrs.field(
        default=None,
        metadata={
            "description": "Docker image to use for batch/synchronous processing jobs when started from web app. If not specified, the same image the web app is running in will be used."
        },
    )

    """
    Maps the name of a UDF runtime to the image to use for the batch job.
    Also used to map image-name job option to batch job image.
    """
    # TODO #1387 deprecate this in favor of container_images_and_udf_runtimes?
    batch_runtime_to_image: dict = {
        # TODO: eliminate this hardcoded VITO default?
        "python311" : "vito-docker.artifactory.vgt.vito.be/openeo-geotrellis-kube-python311:latest"
    }

    batch_image_regex: str = "^vito-docker.artifactory.vgt.vito.be/openeo-.+$"

    container_images_and_udf_runtimes: List[dict] = attrs.field(
        factory=list,
        metadata={
            "doc": """List of container image information, including corresponding UDF runtimes.
                See `ContainerImageRecord.from_dict()` for expected/optional fields"""
        },
    )

    yarn_rest_api_base_url: Optional[str] = os.environ.get(
        "YARN_REST_API_BASE_URL",
        # TODO: remove this hardcoded fallback (will be defunct anyway after hdp2 migration)
        "https://epod-master1.vgt.vito.be:8090",
    )

    # Root folder to put per-job work dir under
    batch_job_work_dir_root: str = os.environ.get(
        "OPENEO_BATCH_JOB_OUTPUT_ROOT",
        # TODO: eliminate these hardcoded paths (and _is_kube_deploy conditional)
        "/batch_jobs" if _is_kube_deploy else "/data/projects/OpenEO/",
    )

    """
    Only used by YARN, allows to specify paths to mount in batch job docker containers.
    """
    batch_docker_mounts: str = (
        # TODO: move this to terrascope config
        "/var/lib/sss/pubconf/krb5.include.d:/var/lib/sss/pubconf/krb5.include.d:ro,"
        "/var/lib/sss/pipes:/var/lib/sss/pipes:rw,"
        "/usr/hdp/current/:/usr/hdp/current/:ro,"
        "/etc/hadoop/conf/:/etc/hadoop/conf/:ro,"
        "/etc/krb5.conf:/etc/krb5.conf:ro,"
        "/data/MTDA:/data/MTDA:ro,"
        "/data/projects/OpenEO:/data/projects/OpenEO:rw,"
        "/data/MEP:/data/MEP:ro,"
        "/data/users:/data/users:rw,"
        "/tmp_epod:/tmp_epod:rw,"
    )
    batch_user_docker_mounts: dict[str, List[str]] = {}
    batch_spark_eventlog_dir: str = ""
    batch_spark_history_fs_logdirectory: str = ""
    batch_spark_yarn_historyserver_address: str = ""
    batch_yarn_container_runtime_docker_client_config: str = ""
    gdalinfo_from_file: bool = True
    gdalinfo_use_subprocess: bool = False

    # TODO #1009 make None by default, when appropriate configs are set.
    calrissian_config: Optional[CalrissianConfig] = CalrissianConfig()

    """
    Inject S3 profiles and tokens that allow S3 access scoped to the Job execution.
    """
    provide_s3_profiles_and_tokens: bool = False

    """
    Config file to generate identity information from this Openeo Instance
    """
    openeo_idp_details_file: Path = Path("/opt/.idp/idp_details.json")

    """
    Directory where config specific to job execution will be mounted for batch jobs.
    """
    batch_job_config_dir: Path = Path("/opt/job_config")

    """
    The ID identifying the infrastructure on which execution happens
    """
    infra_id: str = attrs.Factory(lambda: os.environ.get("ETL_INFRA_ID", ""))

    """
    A mapping of region names to proxy endpoints
    """
    s3_region_proxy_endpoints: Dict[str, str] = attrs.Factory(dict)

    """
    Expiration time in seconds for presigned URLs used for internal UDF dependency access.
    Effectively capped by the lifetime of the STS credentials the URLs are signed with (12 hours).
    """
    udf_dependency_presigned_url_expiration: int = 12 * 3600

    """
    Allow job option `openeo-geopyspark-driver-code-ref` to run batch jobs with the `openeogeotrellis` code
    of a pull request, branch or commit of https://github.com/Open-EO/openeo-geopyspark-driver.
    Intended for development/staging deployments only.
    """
    allow_openeo_geopyspark_driver_code_ref: bool = False

    # FreeIPA server to use (for user lookup/creation)
    freeipa_server: Optional[str] = os.environ.get("OPENEO_FREEIPA_SERVER", None)
    freeipa_default_credentials_info: Optional[dict] = None

    read_results_metadata_file_retry_settings: dict = attrs.Factory(lambda: dict(tries=1))  # fail immediately

    load_stac_deduplicate_items_default: Union[bool, dict] = False

    """
    Access token handling of requests to certain STAC APIs (e.g. for throttling purposes):
    list of rules (dicts), see `openeogeotrellis.integrations.stac_auth.UrlBasedAccessTokenResolver.from_config` for the format.
    """
    stac_api_access_tokens: List[dict] = attrs.Factory(list)

    # Default sar_backscatter `implementation_version` option: "1", "2" or "3"
    sar_backscatter_default_implementation_version: str = attrs.field(
        default="2", validator=attrs.validators.in_(["1", "2", "3"])
    )

    credit_check: CreditCheck = AlwaysAllowCreditCheck()

    credit_check_name: str = "AlwaysAllowCreditCheck"


def get_zookeeper_auth_data(config: GpsBackendConfig) -> list:
    """Return Kazoo auth_data list for ZK digest ACL, or empty list if not configured."""
    if config.zookeeper_auth_username and config.zookeeper_auth_password:
        return [("digest", f"{config.zookeeper_auth_username}:{config.zookeeper_auth_password}")]
    return []
