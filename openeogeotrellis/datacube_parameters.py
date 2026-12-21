import logging

from openeo_driver.backend import LoadParameters
from openeo_driver.dry_run import ProcessType
from openeo_driver.utils import EvalEnv
from py4j.java_gateway import JVMView

from openeogeotrellis._backend import post_dry_run
from openeogeotrellis.config import get_backend_config
from openeogeotrellis.constants import EVAL_ENV_KEY
from openeogeotrellis.geopysparkdatacube import GeopysparkDataCube
from openeogeotrellis.sharding import ShardingNotPossible

logger = logging.getLogger(__name__)


def create(load_params: LoadParameters, env: EvalEnv, jvm: JVMView):
    feature_flags = load_params.get("featureflags", {})
    tilesize = feature_flags.get("tilesize", 256)

    load_per_product = feature_flags.get("load_per_product", None)
    effective_load_per_product = (
        bool(load_per_product)
        if load_per_product is not None
        else get_backend_config().default_reading_strategy == "load_per_product"
    )

    default_temporal_resolution = "ByDay"
    if (
        effective_load_per_product
        and not load_params.custom_mask
        and load_params.process_types == {ProcessType.GLOBAL_TIME}
    ):
        # With load_per_product, reading is grouped by input product and decoupled from the output partitioner,
        # so partitioning spatially upfront avoids a redundant full-cube shuffle before temporal processing.
        default_temporal_resolution = "None"

    temporalResolution = feature_flags.get("temporalresolution", default_temporal_resolution)
    datacubeParams = jvm.org.openeo.geotrelliscommon.DataCubeParameters()
    # WTF simple assignment to a var in a scala class doesn't work??
    getattr(datacubeParams, "tileSize_$eq")(tilesize)
    getattr(datacubeParams, "maskingStrategyParameters_$eq")(load_params.custom_mask)
    logger.debug(f"Using load_params.data_mask {load_params.data_mask!r}")
    if isinstance(load_params.data_mask, GeopysparkDataCube):
        datacubeParams.setMaskingCube(load_params.data_mask.get_max_level().srdd.rdd())

    if "indexreduction" in feature_flags:
        datacubeParams.setPartitionerIndexReduction(feature_flags["indexreduction"])
    datacubeParams.setPartitionerTemporalResolution(temporalResolution)

    datacubeParams.setAllowEmptyCube(
        feature_flags.get("allow_empty_cube", env.get(EVAL_ENV_KEY.ALLOW_EMPTY_CUBES, False))
    )

    # TODO: undocumented feature flag "global_bounds"
    global_extent = None
    if feature_flags.get("global_bounds", True):
        if global_extent := post_dry_run.get_global_extent(load_params=load_params, env=env):
            logger.debug(
                f"Setting global extent {global_extent} on DataCubeParameters for load with "
                f"spatial_extent={load_params.spatial_extent}, temporal_extent={load_params.temporal_extent}, "
                f"bands={load_params.bands}"
            )
            datacubeParams.setGlobalExtent(
                float(global_extent.west),
                float(global_extent.south),
                float(global_extent.east),
                float(global_extent.north),
                str(global_extent.crs),
            )

    if env.get(EVAL_ENV_KEY.SHARD):
        # All shards of an output have to be tiled on the same grid: it can not depend on the shard.
        if not global_extent:
            raise ShardingNotPossible("no global extent to base a common tile grid on")
        datacubeParams.setFixedLayout(True)

    single_level = env.get(EVAL_ENV_KEY.PYRAMID_LEVELS, "all") != "all"
    if single_level:
        getattr(datacubeParams, "layoutScheme_$eq")("FloatingLayoutScheme")

    if load_params.pixel_buffer is not None:
        datacubeParams.setPixelBuffer(load_params.pixel_buffer[0], load_params.pixel_buffer[1])

    datacubeParams.setResolveTileOverlap(load_params.resolve_tile_overlap)

    if load_per_product is not None:
        datacubeParams.setLoadPerProduct(load_per_product)
    elif effective_load_per_product:
        datacubeParams.setLoadPerProduct(True)

    if get_backend_config().default_tile_size is not None:
        if "tilesize" not in feature_flags:
            getattr(datacubeParams, "tileSize_$eq")(get_backend_config().default_tile_size)

    if "max_partition_size" in feature_flags:
        datacubeParams.setMaxPartitionSize(int(feature_flags["max_partition_size"]))
    elif get_backend_config().default_max_partition_size is not None:
        datacubeParams.setMaxPartitionSize(get_backend_config().default_max_partition_size)

    datacubeParams.setResampleMethod(GeopysparkDataCube._get_resample_method(load_params.resample_method))

    if load_params.filter_temporal_labels is not None:
        from openeogeotrellis.backend import GeoPySparkBackendImplementation

        labels_filter = GeoPySparkBackendImplementation.accept_process_graph(
            load_params.filter_temporal_labels["process_graph"]
        )
        datacubeParams.setTimeDimensionFilter(labels_filter.builder)

    datacubeParams.setRetainNoDataTiles(
        feature_flags.get("retain_nodata_tiles", get_backend_config().default_retain_nodata_tiles)
    )

    use_raster_source_providers = feature_flags.get("use_raster_source_providers", False)
    datacubeParams.setUseRasterSourceProviders(use_raster_source_providers)

    synthetic_data_override_celltype = feature_flags.get("synthetic_data_override_celltype", None)
    if synthetic_data_override_celltype:
        synthetic_data_override_udf = feature_flags.get("synthetic_data_override_udf", None)
        option = jvm.scala.Option
        option_synthetic_udf = option.apply(synthetic_data_override_udf) if synthetic_data_override_udf else option.empty()
        # UdfLanguage is a scala Enumeration defined in the `geotrelliscommon` package object
        # An object nested in a package object compiles to the class `package$UdfLanguage$`.
        udf_language_enum = getattr(getattr(jvm.org.openeo.geotrelliscommon, "package$UdfLanguage$"), "MODULE$")
        udf_language = udf_language_enum.Python()
        syntheticDataOverride =  jvm.org.openeo.geotrelliscommon.SyntheticDataOverride(
            synthetic_data_override_celltype, option_synthetic_udf, udf_language
        )
        datacubeParams.setSyntheticDataOverride(syntheticDataOverride)

    if load_params.sar_backscatter is not None:
        params = jvm.org.openeo.sar.SarBackscatterParameters.fromMap(load_params.sar_backscatter._asdict())
        datacubeParams.setExtraProcessingParameters(params)

    return datacubeParams, single_level
