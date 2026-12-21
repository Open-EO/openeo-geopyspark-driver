import pytest
from openeo_driver.backend import LoadParameters
from openeo_driver.dry_run import ProcessType
from openeo_driver.utils import EvalEnv

from openeogeotrellis import datacube_parameters
from openeogeotrellis.constants import EVAL_ENV_KEY
from openeogeotrellis.sharding import Shard, ShardingNotPossible
from openeogeotrellis.testing import gps_config_overrides
from openeogeotrellis.utils import get_jvm


def test_data_cube_params():
    load_params = LoadParameters(
        bands=["TOC-B03_10M"],
        resample_method="average",
        target_crs="EPSG:4326",
        global_extent={"east": 2.0, "west": 1.0, "south": 2.0, "north": 3.0, "crs": "EPSG:4326"},
        featureflags={"tilesize": 128},
    )
    env = EvalEnv({EVAL_ENV_KEY.REQUIRE_BOUNDS: True})

    cube_params, level = datacube_parameters.create(load_params, env, get_jvm())
    assert str(cube_params) == ("DataCubeParameters(128, {}, ZoomedLayoutScheme, ByDay, None, None, "
                                "Average, 0.0, 0.0, false, true, true, None)")
    assert "Average" == str(cube_params.resampleMethod())


@pytest.mark.parametrize(
    ["config_default", "feature_flags", "expected"],
    [
        (None, {}, False),
        (True, {}, True),
        (False, {"retain_nodata_tiles": True}, True),
        (True, {"retain_nodata_tiles": False}, False),
    ],
)
def test_data_cube_params_retain_nodata_tiles(config_default, feature_flags, expected):
    load_params = LoadParameters(featureflags=feature_flags)
    env = EvalEnv({EVAL_ENV_KEY.REQUIRE_BOUNDS: True})

    overrides = {} if config_default is None else {"default_retain_nodata_tiles": config_default}
    with gps_config_overrides(**overrides):
        cube_params, _ = datacube_parameters.create(load_params, env, get_jvm())

    assert cube_params.retainNoDataTiles() == expected


def test_data_cube_params_shard_uses_fixed_layout():
    load_params = LoadParameters(
        global_extent={"east": 2.0, "west": 1.0, "south": 2.0, "north": 3.0, "crs": "EPSG:4326"},
    )

    cube_params, _ = datacube_parameters.create(load_params, EvalEnv({EVAL_ENV_KEY.REQUIRE_BOUNDS: True}), get_jvm())
    assert cube_params.fixedLayout() is False

    env = EvalEnv({EVAL_ENV_KEY.REQUIRE_BOUNDS: True, EVAL_ENV_KEY.SHARD: Shard.whole_output()})
    cube_params, _ = datacube_parameters.create(load_params, env, get_jvm())
    assert cube_params.fixedLayout() is True


def test_data_cube_params_shard_needs_a_global_extent():
    env = EvalEnv({EVAL_ENV_KEY.REQUIRE_BOUNDS: True, EVAL_ENV_KEY.SHARD: Shard.whole_output()})
    with pytest.raises(ShardingNotPossible):
        datacube_parameters.create(LoadParameters(), env, get_jvm())


@pytest.mark.parametrize(
    ["reading_strategy", "feature_flags", "process_types", "custom_mask", "expected"],
    [
        ("load_per_product", {}, {ProcessType.GLOBAL_TIME}, {}, "None"),
        (None, {"load_per_product": True}, {ProcessType.GLOBAL_TIME}, {}, "None"),
        ("load_per_product", {"load_per_product": False}, {ProcessType.GLOBAL_TIME}, {}, "ByDay"),
        (None, {}, {ProcessType.GLOBAL_TIME}, {}, "ByDay"),
        ("load_per_product", {}, set(), {}, "ByDay"),
        ("load_per_product", {}, {ProcessType.GLOBAL_TIME, ProcessType.FOCAL_SPACE}, {}, "ByDay"),
        ("load_per_product", {}, {ProcessType.GLOBAL_TIME}, {"method": "mask_scl_dilation"}, "ByDay"),
        ("load_per_product", {"temporalresolution": "ByDay"}, {ProcessType.GLOBAL_TIME}, {}, "ByDay"),
        ("load_per_product", {"temporalresolution": "ByMonth"}, {ProcessType.GLOBAL_TIME}, {}, "ByMonth"),
    ],
)
def test_data_cube_params_spatial_only_partitioning_for_global_time(
    reading_strategy, feature_flags, process_types, custom_mask, expected
):
    load_params = LoadParameters(
        featureflags=feature_flags,
        process_types=process_types,
        custom_mask=custom_mask,
    )
    env = EvalEnv({EVAL_ENV_KEY.REQUIRE_BOUNDS: True})
    overrides = {} if reading_strategy is None else {"default_reading_strategy": reading_strategy}
    with gps_config_overrides(**overrides):
        cube_params, _ = datacube_parameters.create(load_params, env, get_jvm())

    assert cube_params.partitionerTemporalResolution() == expected
