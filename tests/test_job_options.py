import json
import typing
from dataclasses import fields

import pytest

from openeo.util import dict_no_none
from openeo_driver.errors import OpenEOApiException
from openeogeotrellis.constants import JOB_OPTION_LOGGING_THRESHOLD
from openeogeotrellis.integrations.credit_check import JOB_OPTION_CREDIT_PLANS
from openeogeotrellis.job_options import JobOptions, K8SOptions
from openeogeotrellis.config import get_backend_config
from openeogeotrellis.testing import gps_config_overrides


def test_initialization_with_defaults():
    job_options = JobOptions()
    backend_config = get_backend_config()
    assert job_options.driver_memory == backend_config.default_driver_memory
    assert job_options.executor_memory == backend_config.default_executor_memory
    assert job_options.executor_cores == backend_config.default_executor_cores
    assert job_options.udf_dependency_archives == []


def test_from_dict():
    data = {
        "driver-memory": "16G",
        "executor-memory": "8G",
        "executor-cores": "4",
        "udf-dependency-archives": ["http://example.com/archive1.zip"],
        "log_level": "warning",
    }
    job_options = JobOptions.from_dict(data)
    assert job_options.driver_memory == "16G"
    assert job_options.executor_memory == "8G"
    assert job_options.executor_cores == "4"
    assert job_options.log_level == "WARN"
    assert job_options.udf_dependency_archives == ["http://example.com/archive1.zip"]


def test_detailed_metrics_job_option():
    assert K8SOptions().detailed_metrics is False
    assert K8SOptions.from_dict({"detailed-metrics": True}).detailed_metrics is True


@pytest.mark.parametrize(
    "in_python, in_overhead, expected_python, expected_overhead",
    [
        (None, None, None, "3G"),  # on yarn, no python-memory set => stick to using memoryOverhead?
        ("2G", None, "2147483648b", "128m"),  # Custom Python memory
        (None, "1G", None, "1G"), #respect overhead on yarn
        ("2G", "1G", "2147483648b", "1G"),      # Custom both
        ("disable", "1G", "disable", "1G")      # disable
    ])
def test_from_dict_python_memory(in_python, in_overhead, expected_python, expected_overhead):
    data = {
        "python-memory": in_python,
        "executor-memoryOverhead": in_overhead,
    }
    job_options = JobOptions.from_dict(dict_no_none(**data))
    assert job_options.python_memory == expected_python
    assert job_options.executor_memory_overhead == expected_overhead

@pytest.mark.parametrize(
    "in_python, in_overhead, expected_python, expected_overhead",
    [
        (None, None, None, "3G"),  # on yarn, no python-memory set => stick to using memoryOverhead?
        ("2G", None, "2147483648b", "128m"),  # Custom Python memory
        (None, "1G", "939524096b", "1G"), # automatically convert memOverhead to python memory on kubernetes
        ("2G", "1G", "2147483648b", "1G")      # Custom both
    ])
def test_from_dict_python_memory_kube(in_python, in_overhead, expected_python, expected_overhead):
    data = {
        "python-memory": in_python,
        "executor-memoryOverhead": in_overhead,

    }
    job_options = K8SOptions.from_dict(dict_no_none(**data))
    assert job_options.python_memory == expected_python
    assert job_options.executor_memory_overhead == expected_overhead


def test_from_dict_with_missing_values():
    data = {
        "driver-memory": "16G",
        JOB_OPTION_LOGGING_THRESHOLD: "DEBUG"
    }
    backend_config = get_backend_config()
    job_options = JobOptions.from_dict(data)
    assert job_options.driver_memory == "16G"
    assert job_options.log_level == "DEBUG"
    assert job_options.executor_memory == backend_config.default_executor_memory
    assert job_options.executor_cores == backend_config.default_executor_cores

def test_from_dict_invalid_image():
    data = {
        "image-name": "myrepo/openeo-geotrellis-kube:latest",
    }

    job_options = JobOptions.from_dict(data)
    #with pytest.raises(OpenEOApiException) as excinfo:
    job_options.validate()

def test_from_dict_valid_image():
    data = {
        "image-name": "vito-docker.artifactory.vgt.vito.be/openeo-geotrellis-kube:1208848",
    }

    job_options = JobOptions.from_dict(data)
    job_options.validate()


@pytest.mark.parametrize("options_class", [JobOptions, K8SOptions])
@pytest.mark.parametrize(
    "jar_path",
    [
        None,
        "https://artifactory.vgt.vito.be/artifactory/libs-release-public/org/openeo/geotrellis-extensions/1.0/test.jar",
        "https://artifactory.vgt.vito.be/artifactory/libs-snapshot-public/org/openeo/geotrellis-extensions/1.0/test.jar",
        "https://repo.vito.be/artifactory/libs-release-public/org/openeo/geotrellis-extensions/1.0/test.jar",
        "https://github.com/Open-EO/openeo-geotrellis-extensions/releases/download/v1.0/test.jar",
    ],
)
def test_valid_openeo_jar_path(options_class, jar_path):
    options_class.from_dict({"openeo-jar-path": jar_path}).validate()


@pytest.mark.parametrize("options_class", [JobOptions, K8SOptions])
@pytest.mark.parametrize(
    "jar_path",
    [
        "https://example.org/test.jar",
        "http://repo.vito.be/test.jar",
        "https://repo.vito.be.example.org/test.jar",
        "https://repo.vito.be@example.org/test.jar",
        "https://github.com/Open-EO/other/releases/download/v1.0/test.jar",
        "https://github.com/Open-EO/openeo-geotrellis-extensions/releases-other/test.jar",
        "https://github.com/Open-EO/openeo-geotrellis-extensions/main/test.jar",
    ],
)
def test_invalid_openeo_jar_path(options_class, jar_path):
    with pytest.raises(OpenEOApiException, match="Requested invalid openeo jar path") as exc:
        options_class.from_dict({"openeo-jar-path": jar_path}).validate()
    assert exc.value.status_code == 400


class TestOpeneoGeopysparkDriverCodeRef:
    REF = "https://github.com/Open-EO/openeo-geopyspark-driver/pull/2043"

    @pytest.mark.parametrize("options_class", [JobOptions, K8SOptions])
    def test_disabled_by_default(self, options_class):
        options = options_class.from_dict({"openeo-geopyspark-driver-code-ref": self.REF})
        assert options.openeo_geopyspark_driver_code_ref == self.REF
        with pytest.raises(OpenEOApiException, match="openeo-geopyspark-driver-code-ref is not enabled") as exc:
            options.validate()
        assert exc.value.status_code == 400

    @pytest.mark.parametrize("options_class", [JobOptions, K8SOptions])
    def test_enabled(self, options_class):
        with gps_config_overrides(allow_openeo_geopyspark_driver_code_ref=True):
            options_class.from_dict({"openeo-geopyspark-driver-code-ref": self.REF}).validate()

    @pytest.mark.parametrize("options_class", [JobOptions, K8SOptions])
    def test_enabled_invalid(self, options_class):
        with gps_config_overrides(allow_openeo_geopyspark_driver_code_ref=True):
            with pytest.raises(OpenEOApiException, match="Invalid openeo-geopyspark-driver-code-ref") as exc:
                options_class.from_dict(
                    {"openeo-geopyspark-driver-code-ref": "https://github.com/someone/fork/pull/1"}
                ).validate()
        assert exc.value.status_code == 400

    def test_not_set(self):
        options = JobOptions.from_dict({})
        assert options.openeo_geopyspark_driver_code_ref is None
        options.validate()


def test_list_options():
    options = JobOptions.list_options(public_only=False)
    assert_listing_shared_options(options)


def assert_listing_shared_options(options):
    #has to be json serializable
    json.dumps(options)

    assert isinstance(options, list)
    assert any(option["name"] == "driver-memory" for option in options)
    assert any(option["name"] == "executor-memory" for option in options)
    assert any(option["name"] == "udf-dependency-archives" for option in options)
    print(options)
    for opt in options:
        assert "name" in opt
        assert "schema" in opt
        assert "description" in opt
        assert "default" in opt
        if "udf-dependency-archives" == opt["name"]:
            assert opt["schema"] == {"type": "array", "items": {"type": "string"}}


def test_soft_errors_schema():
    option = next(option for option in JobOptions.list_options() if option["name"] == "soft-errors")
    assert option["default"] == 0.1
    assert option["schema"] == {"type": "number", "minimum": 0, "maximum": 1}


@pytest.mark.parametrize(
    "value, expected",
    [
        (0.4, "0.4"),
        (True, "1.0"),
        (False, "0.0"),
        ("true", "1.0"),
        ("false", "0.0"),
    ],
)
def test_soft_errors_arg(value, expected):
    assert JobOptions.from_dict({"soft-errors": value}).soft_errors_arg() == expected


@pytest.mark.parametrize("value", [-0.1, 1.1])
def test_soft_errors_arg_out_of_range(value):
    with pytest.raises(OpenEOApiException):
        JobOptions.from_dict({"soft-errors": value}).soft_errors_arg()


@pytest.mark.parametrize("min_executors", [-1, 11])
def test_invalid_min_executors(min_executors):
    with pytest.raises(OpenEOApiException, match="Invalid min-executors") as exc:
        JobOptions.from_dict({"min-executors": min_executors, "max-executors": 10}).validate()
    assert exc.value.status_code == 400


def test_list_options_k8s():
    options = K8SOptions.list_options(public_only=False)
    assert_listing_shared_options(options)
    assert any(option["name"] == "executor-request-cores" for option in options)
    assert any(option["name"] == "driver-request-cores" for option in options)



def test_list_options_with_public_only():
    options = JobOptions.list_options(public_only=True)
    assert isinstance(options, list)
    # Ensure no private options are included
    assert all(option.get("public", True) for option in options)


def test_mutable_job_options_do_not_have_none_as_default():
    """
    The webeditor looks at JSON schemas for options and will provide
    an empty list/dict if the schema is list or dict rather than the default None
    specified in the option. This is a safeguard against bugs due to unexpected values.
    """

    def is_list_type(t) -> bool:
        return typing.get_origin(t) is list or t is list

    def is_dict_type(t) -> bool:
        return typing.get_origin(t) is dict or t is dict

    for field in fields(JobOptions):
        if is_list_type(field.type) or is_dict_type(field.type):
            assert field.default is not None, f"{field.name} should not have default of None"


class TestCreditPlansJobOption:
    @staticmethod
    def assert_is_emtpy_list(item):
        assert len(item) == 0
        assert isinstance(item, list)

    def test_credit_plans_parsed(self):
        job_options = JobOptions.from_dict({JOB_OPTION_CREDIT_PLANS: ["plan-a"]})
        assert job_options.credit_plans == ["plan-a"]

    def test_credit_plans_absent_is_empty_list(self):
        job_options = JobOptions.from_dict({})
        self.assert_is_emtpy_list(job_options.credit_plans)

    def test_credit_plans_empty_list_does_not_raises(self):
        """
        The webeditor does not really respect the default None but instead
        sets the value to the empty list so we mustn't fail on that input.
        """
        options = JobOptions.from_dict({JOB_OPTION_CREDIT_PLANS: []})
        options.validate()
        self.assert_is_emtpy_list(options.credit_plans)

    def test_credit_plans_multiple_plans_accepted(self):
        job_options = JobOptions.from_dict({JOB_OPTION_CREDIT_PLANS: ["plan-a", "plan-b"]})
        assert job_options.credit_plans == ["plan-a", "plan-b"]


def test_performance_options():
    assert "max-executors" in JobOptions.performance_options()
    assert "executor-request-cores" in K8SOptions.performance_options()


class TestZarrShardingJobOptions:
    def test_defaults(self):
        job_options = JobOptions.from_dict({})
        assert job_options.zarr_sharding is False
        assert job_options.zarr_shard_parallelism == get_backend_config().default_zarr_shard_parallelism
        job_options.validate()

    def test_from_dict(self):
        job_options = JobOptions.from_dict({"zarr-sharding": True, "zarr-shard-parallelism": 4})
        assert job_options.zarr_sharding is True
        assert job_options.zarr_shard_parallelism == 4
        job_options.validate()

    def test_shard_size_is_not_a_job_option(self):
        assert "zarr-shard-size" not in {option["name"] for option in JobOptions.list_options(public_only=False)}

    @pytest.mark.parametrize("parallelism", [0, -1, 9])
    def test_invalid_shard_parallelism(self, parallelism):
        with pytest.raises(OpenEOApiException, match="zarr-shard-parallelism"):
            JobOptions.from_dict({"zarr-shard-parallelism": parallelism}).validate()

    def test_max_shard_parallelism_from_backend_config(self):
        with gps_config_overrides(max_zarr_shard_parallelism=16):
            JobOptions.from_dict({"zarr-shard-parallelism": 16}).validate()
            with pytest.raises(OpenEOApiException, match="zarr-shard-parallelism"):
                JobOptions.from_dict({"zarr-shard-parallelism": 17}).validate()
