class EVAL_ENV_KEY:
    VAULT_TOKEN = "vault_token"
    SENTINEL_HUB_CLIENT_ALIAS = "sentinel_hub_client_alias"
    MAX_SOFT_ERRORS_RATIO = "max_soft_errors_ratio"
    DEPENDENCIES = "dependencies"
    PYRAMID_LEVELS = "pyramid_levels"
    REQUIRE_BOUNDS = "require_bounds"
    CORRELATION_ID = "correlation_id"
    USER = "user"
    ALLOW_EMPTY_CUBES = "allow_empty_cubes"
    DO_EXTENT_CHECK = "do_extent_check"
    PARAMETERS = "parameters"
    OPENEO_API_VERSION = "openeo_api_version"
    GLOBAL_EXTENT = "global_extent"
    JOB_DIR = "job_dir"
    STAC_API_FILTER_BY_GEOMETRY = "stac_api_filter_by_geometry"
    SHARD = "shard"
    FORCE_S3PROXY = "force_s3proxy"
    AGGREGATE_SPATIAL_FILTER_BBOX = "aggregate_spatial_filter_bbox"


JOB_OPTION_LOG_LEVEL = "log_level"
JOB_OPTION_LOGGING_THRESHOLD = "logging-threshold"  # Deprecated in favor of JOB_OPTION_LOG_LEVEL


STAC_API_FILTER_BY_GEOMETRY_DEFAULT = True

# ".invalid" is a reserved TLD, so it can't collide with a real STAC URL.
DUMMY_STAC_URL = "https://dummy.invalid/"
