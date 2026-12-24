import contextlib
import importlib
import json
import math
import os
import shutil
import sys
import time
import typing
import urllib.parse
from datetime import datetime
from glob import glob
from pathlib import Path
from typing import Optional
from unittest import mock

import boto3
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.hazmat.primitives import serialization
import flask
import moto
import moto.server
import openeo_driver
from openeo_driver.config import OpenEoBackendConfig
from openeo.testing.io import TestDataLoader
from openeogeotrellis.integrations.identity import IDPTokenIssuer
from openeogeotrellis.integrations.stac import _stac_response_cache

from openeogeotrellis.config.s3_config import AWSConfig
from openeo_driver.integrations.s3.client import S3ClientBuilder as PythonDriverS3ClientBuilder
from openeogeotrellis.utils import S3ClientBuilder

import openeogeotrellis
import pytest
import time_machine
from _pytest.terminal import TerminalReporter
from openeo_driver.backend import OpenEoBackendImplementation, UserDefinedProcesses
from openeo_driver.testing import ApiTester, ephemeral_fileserver, ephemeral_flask_server, UrllibMocker
from openeo_driver.utils import smart_bool, get_package_versions, read_json
from openeo_driver.views import build_app

from openeogeotrellis.integrations.s3proxy.sts import _STSClient
from openeogeotrellis.config import get_backend_config, GpsBackendConfig
from openeogeotrellis.job_registry import InMemoryJobRegistry
import openeogeotrellis.stac.size_estimation
from openeogeotrellis.stac.size_estimation import DimensionSizeEstimate
from openeogeotrellis.testing import gps_config_overrides, YarnMocker, DummyStacApiServer
from openeogeotrellis.vault import Vault

from .data import TEST_DATA_ROOT, get_test_data_file

# TODO: Explicitly import these fixtures where there are needed.
from .datacube_fixtures import (
    imagecollection_with_two_bands_and_one_date,
    imagecollection_with_two_bands_and_one_date_multiple_values,
    imagecollection_with_two_bands_and_three_dates,
    imagecollection_with_two_bands_and_three_dates_webmerc,
    imagecollection_with_two_bands_spatial_only,
)

_BACKEND_CONFIG_PATH = Path(__file__).parent / "backend_config.py"

# Directory where the Spark driver JVM writes `hs_err_pid*.log` crash logs (e.g. on segfault).
_JVM_CRASH_DIR = os.environ.get("OPENEO_TEST_JVM_CRASH_DIR", "/tmp/jvm-crash-logs")


pytest_plugins = "pytester"


NO_SKIP_OPTION: typing.Final[str] = "--no-skip"

def pytest_addoption(parser):
    parser.addoption(NO_SKIP_OPTION, action="store_true", default=False, help="also run skipped tests")

def pytest_collection_modifyitems(config,
                                  items: typing.List[typing.Any]):
    if config.getoption(NO_SKIP_OPTION):
        for test in items:
            test.own_markers = [marker for marker in test.own_markers if marker.name not in ('skip', 'skipif')]


@pytest.fixture(scope="session", autouse=True)
def fast_test_server_shutdown():
    """Avoid waiting up to 0.5 s per Flask or Moto server for Werkzeug to notice shutdown."""
    from werkzeug.serving import BaseWSGIServer

    serve_forever = BaseWSGIServer.serve_forever

    def serve(self, poll_interval=0.01):
        return serve_forever(self, poll_interval=poll_interval)

    with mock.patch.object(BaseWSGIServer, "serve_forever", serve):
        yield


@pytest.fixture(autouse=True)
def clear_stac_cache():
    """Clear the module-level STAC response cache between tests."""
    _stac_response_cache.clear()
    yield
    _stac_response_cache.clear()


@pytest.fixture(scope="session")
def backend_config_path() -> Path:
    return _BACKEND_CONFIG_PATH


@pytest.hookimpl(trylast=True)
def pytest_configure(config):
    """Pytest configuration hook"""
    os.environ["PYTEST_CONFIGURE"] = (os.environ.get("PYTEST_CONFIGURE", "") + ":" + __file__).lstrip(":")

    # Load test GpsBackendConfig by default
    os.environ["OPENEO_BACKEND_CONFIG"] = str(_BACKEND_CONFIG_PATH)

    # TODO #285 we need a better config system, e.g. to avoid monkeypatching `os.environ` here
    os.environ["BATCH_JOBS_ZOOKEEPER_ROOT_PATH"] = "/openeo.test/jobs"
    os.environ["VAULT_ADDR"] = "https://vault.test"

    if sys.platform.startswith("linux"):
        # Python 3.14 switched the default multiprocessing start method on Linux from "fork" to "forkserver",
        # which requires picklable process targets. `openeo_driver.testing.ephemeral_fileserver` uses a local
        # closure as target, which fails with "Can't pickle local object".
        # TODO: remove this workaround once fixed upstream in openeo_driver.testing.ephemeral_fileserver
        import multiprocessing

        multiprocessing.set_start_method("fork", force=True)

    terminal_reporter = config.pluginmanager.get_plugin("terminalreporter")
    _ensure_geopyspark(terminal_reporter)
    if smart_bool(os.environ.get("OPENEO_TESTING_SETUP_SPARK", "yes")):
        _setup_local_spark(terminal_reporter, verbosity=config.getoption("verbose"))


def _ensure_geopyspark(out: TerminalReporter):
    """Make sure GeoPySpark knows where to find Spark (SPARK_HOME) and py4j"""
    try:
        import geopyspark

        out.write_line(f"[conftest.py] Succeeded to import automatically: {geopyspark=}")
    except KeyError as e:
        # Geopyspark failed to detect Spark home and py4j, let's fix that.
        import pyspark.find_spark_home

        pyspark_home = Path(pyspark.find_spark_home._find_spark_home())
        out.write_line(
            f"[conftest.py] Failed to import geopyspark automatically. Will set up py4j path using {pyspark_home=}"
        )
        py4j_zip = next((pyspark_home / "python" / "lib").glob("py4j-*-src.zip"))
        out.write_line(f"[conftest.py] {py4j_zip=}")
        sys.path.append(str(py4j_zip))


def is_port_free(port: int) -> bool:
    import socket

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.settimeout(10)  # seconds
        return s.connect_ex(("localhost", port)) != 0


def force_stop_spark_context():
    # Restart SparkContext will make sure that the new environment variables are available inside the JVM
    # This is a hacky way to allow debugging in the same process.
    from pyspark import SparkContext

    with SparkContext._lock:
        # Need to shut down before creating a new SparkConf (Before SparkContext is not enough)
        # Like this, the new environment variables are available inside the JVM
        if SparkContext._active_spark_context:
            SparkContext._active_spark_context.stop()
            SparkContext._gateway.shutdown()
            SparkContext._gateway = None
            SparkContext._jvm = None


def _setup_local_spark(out: TerminalReporter, verbosity=0):
    # TODO make a "spark_context" fixture instead of doing this through pytest_configure
    out.write_line("[conftest.py] Setting up local Spark")
    master_str = "local[2]"

    if "PYSPARK_PYTHON" not in os.environ:
        os.environ["PYSPARK_PYTHON"] = sys.executable

    version_info = get_package_versions(["pyspark", "geopyspark", "geopyspark_openeo"])
    out.write_line(f"[conftest.py] {version_info=}")
    import pyspark
    import geopyspark

    # Make sure geopyspark can find the custom jars (e.g. geotrellis-extension)
    # even if test suite is not run from project root (e.g. "run this test" functionality in an IDE like PyCharm)
    additional_jar_dirs = [
        Path(__file__).parent / "../jars",
    ]

    conf = geopyspark.geopyspark_conf(
        master=master_str,
        appName="OpenEO-GeoPySpark-Driver-Tests",
        additional_jar_dirs=additional_jar_dirs,
    )

    spark_jars = conf.get("spark.jars").split(",")
    # geotrellis-extensions needs to be loaded first to avoid "java.lang.NoClassDefFoundError: shapeless/lazily$"
    spark_jars.sort(key=lambda x: "geotrellis-extensions" not in x and "geotrellis-dependencies" not in x)
    conf.set(key="spark.jars", value=",".join(spark_jars))

    # Use UTC timezone by default when formatting/parsing dates (e.g. CSV export of timeseries)
    conf.set("spark.sql.session.timeZone", "UTC")

    conf.set("spark.kryoserializer.buffer.max", value="1G")
    conf.set("spark.kryo.registrator", "geotrellis.spark.store.kryo.KryoRegistrator")
    conf.set(
        key="spark.kryo.classesToRegister",
        value="ar.com.hjg.pngj.ImageInfo,ar.com.hjg.pngj.ImageLineInt,geotrellis.raster.RasterRegion$GridBoundsRasterRegion",
    )
    # Only show spark progress bars for high verbosity levels
    conf.set("spark.ui.showConsoleProgress", verbosity >= 3)

    conf.set(key="spark.executor.pyspark.memory", value="3G")
    conf.set(key="spark.driver.memory", value="2G")
    conf.set(key="spark.executor.memory", value="2G")
    OPENEO_LOCAL_DEBUGGING = smart_bool(os.environ.get("OPENEO_LOCAL_DEBUGGING", "false"))
    conf.set("spark.ui.enabled", OPENEO_LOCAL_DEBUGGING)
    # Test if this causes issues on CI. Should be disabled in next commit.
    if OPENEO_LOCAL_DEBUGGING:
        events_dir = "/tmp/spark-events"  # manually create this folder if you want to keep history
        if os.path.exists(events_dir):
            conf.set("spark.eventLog.enabled", "true")
            out.write_line(
                f"Start spark history server with $SPARK_HOME/sbin/start-history-server.sh and open http://localhost:18080/"
            )
            files = glob(os.path.join(events_dir, "*"))
            for f in files:
                # remove event logs older than 7 days:
                if os.path.getmtime(f) < datetime.now().timestamp() - 7 * 24 * 3600:
                    try:
                        os.remove(f)
                    except Exception as e:
                        out.write_line(f"Failed to remove old spark event log {f}: {e}")

    jars = []
    for jar_dir in additional_jar_dirs:
        for jar_path in Path(jar_dir).iterdir():
            if jar_path.match("openeo-logging-*.jar") or jar_path.match("geotrellis-dependencies-*.jar"):
                jars.append(str(jar_path))
    extraClassPath = ":".join(jars)
    conf.set("spark.driver.extraClassPath", extraClassPath)
    conf.set("spark.executor.extraClassPath", extraClassPath)

    sparkSubmitLog4jConfigurationFile = Path(__file__).parent.parent / "scripts/batch_job_log4j2.xml"
    with open(sparkSubmitLog4jConfigurationFile, "r") as read_file:
        content = read_file.read()
        sparkSubmitLog4jConfigurationFile = Path("/tmp/sparkSubmitLog4jConfigurationFile.xml")
        with open(sparkSubmitLog4jConfigurationFile, "w") as write_file:
            # There could be a more elegant way to fill in this variable during testing:
            write_file.write(
                content.replace("${sys:spark.yarn.app.container.log.dir}/", "").replace(
                    "${sys:openeo.logging.threshold}", "DEBUG"
                )
            )
    # got some options from 'sparkDriverJavaOptions'
    os.makedirs(_JVM_CRASH_DIR, exist_ok=True)
    sparkDriverJavaOptions = f"-Dlog4j2.configurationFile=file:{sparkSubmitLog4jConfigurationFile}\
    -Dscala.concurrent.context.numThreads=6 \
    -Dsoftware.amazon.awssdk.http.service.impl=software.amazon.awssdk.http.urlconnection.UrlConnectionSdkHttpService\
    -Dtsservice.layersConfigClass=ProdLayersConfiguration -Dtsservice.sparktasktimeout=600\
    --add-opens=java.base/sun.net.util=ALL-UNNAMED\
    -XX:ErrorFile={_JVM_CRASH_DIR}/hs_err_pid%p.log"
    if OPENEO_LOCAL_DEBUGGING:
        for port in range(5005, 5009):
            if is_port_free(port):
                # 'agentlib' to allow attaching a Java debugger to running Spark driver
                # IntelliJ IDEA: Run -> Edit Configurations -> Remote JVM Debug uses 5005 by default
                sparkDriverJavaOptions += f" -agentlib:jdwp=transport=dt_socket,server=y,suspend=n,address=*:{port}"
                break
    conf.set("spark.driver.extraJavaOptions", sparkDriverJavaOptions)

    sparkExecutorJavaOptions = f"-Dlog4j2.configurationFile=file:{sparkSubmitLog4jConfigurationFile}\
     -Dsoftware.amazon.awssdk.http.service.impl=software.amazon.awssdk.http.urlconnection.UrlConnectionSdkHttpService\
     -Dscala.concurrent.context.numThreads=8"
    conf.set("spark.executor.extraJavaOptions", sparkExecutorJavaOptions)

    out.write_line(f"[conftest.py] SparkContext.getOrCreate with {conf.getAll()=}")
    context = pyspark.SparkContext.getOrCreate(conf)
    context.setLogLevel("DEBUG")
    out.write_line(
        "[conftest.py] JVM info: {d!r}".format(
            d={
                f: context._jvm.System.getProperty(f)
                for f in [
                    "java.version",
                    "java.vendor",
                    "java.home",
                    "java.class.version",
                    # "java.class.path",
                ]
            }
        )
    )

    out.write_line("[conftest.py] Scala version: " + context._jvm.scala.util.Properties.versionNumberString())

    if OPENEO_LOCAL_DEBUGGING:
        # TODO: Activate default logging for this message
        print("Spark UI: " + str(context.uiWebUrl))

    out.write_line("[conftest.py] Validating the Spark context")
    dummy = context._jvm.org.openeo.geotrellis.OpenEOProcesses()
    answer = context.parallelize([9, 10, 11, 12]).sum()
    out.write_line("[conftest.py] " + repr((answer, dummy)))

    return context


def _spark_jvm_is_dead() -> Optional[str]:
    """
    Check whether the py4j gateway JVM (Spark driver) is still alive.
    Returns a description of the problem if dead, None otherwise.
    """
    if "pyspark" not in sys.modules:
        return None
    from pyspark import SparkContext

    gateway = SparkContext._gateway
    if gateway is None:
        return None
    proc = getattr(gateway, "proc", None)
    if proc is not None and proc.poll() is not None:
        return f"JVM gateway process {proc.pid} exited with code {proc.returncode}"
    try:
        gateway.jvm.java.lang.System.currentTimeMillis()
    except Exception as e:
        return f"JVM gateway unresponsive: {e!r}"
    return None


def _dump_jvm_crash_logs(max_lines: int = 80):
    for path in sorted(Path(_JVM_CRASH_DIR).glob("hs_err_pid*.log")):
        sys.stderr.write(f"\n[conftest.py] ===== JVM crash log {path} =====\n")
        with path.open(errors="replace") as f:
            for i, line in enumerate(f):
                if i >= max_lines:
                    sys.stderr.write("[conftest.py] ... (truncated)\n")
                    break
                sys.stderr.write(line)
    sys.stderr.flush()


@pytest.hookimpl(hookwrapper=True, trylast=True)
def pytest_runtest_teardown(item, nextitem):
    """
    Detect a dead Spark/py4j JVM (e.g. segfault in native code like Jep) right after the test that caused it.
    Under pytest-xdist: hard-exit the worker so xdist reports it as crashed (on this test)
    and starts a replacement worker with a fresh JVM for the remaining tests.
    Without xdist: abort the session, as all subsequent JVM-based tests would fail anyway.
    """
    yield
    problem = _spark_jvm_is_dead()
    if problem:
        message = f"[conftest.py] Spark JVM died during/after {item.nodeid}: {problem}"
        sys.stderr.write("\n" + message + "\n")
        _dump_jvm_crash_logs()
        if os.environ.get("PYTEST_XDIST_WORKER"):
            os._exit(1)
        else:
            pytest.exit(message, returncode=3)


@pytest.fixture(params=["1.0.0"])
def api_version(request):
    return request.param


class _Sleeper:
    # TODO: Deduplicate with openeo-python-client v0.49.0 (openeo.testing.util.Sleeper)

    def __init__(self):
        self.history = []

    @contextlib.contextmanager
    def patch(self, time_machine: time_machine.TimeMachineFixture) -> typing.Iterator["_Sleeper"]:
        orig_sleep = time.sleep

        def sleep(seconds):
            # Note: this requires that `time_machine.move_to()` has been called before
            # also see https://github.com/adamchainz/time-machine/issues/247
            time_machine.coordinates.shift(seconds)
            self.history.append(seconds)
            # Do some minimal sleeping to avoid messing up Python internals that depend on actual sleeping
            orig_sleep(min(seconds, 0.1))

        with mock.patch("time.sleep", new=sleep):
            yield self

    def did_sleep(self) -> bool:
        return len(self.history) > 0


@pytest.fixture
def test_data() -> TestDataLoader:
    return TestDataLoader(root=TEST_DATA_ROOT)


@pytest.fixture
def fast_sleep(time_machine) -> typing.Iterator[_Sleeper]:
    """
    Fixture using `time_machine` to make `sleep` instant and update the current time.
    """
    now = datetime.now().isoformat()
    time_machine.move_to(now)
    with _Sleeper().patch(time_machine=time_machine) as sleeper:
        yield sleeper


@pytest.fixture
def udf_noop():
    file_name = get_test_data_file("udf_noop.py")
    with open(file_name, "r")  as f:
        udf_code = f.read()

    noop_udf_callback = {
        "udf_process": {
            "arguments": {"data": {"from_parameter": "data"}, "udf": udf_code},
            "process_id": "run_udf",
            "result": True,
        },
    }
    return noop_udf_callback


@pytest.fixture
def udf_noop_jep(udf_noop):
    udf_noop["udf_process"]["arguments"]["runtime"] = "Python-Jep"
    return udf_noop


@pytest.fixture
def batch_job_output_root(tmp_path) -> Path:
    # TODO: can we avoid using/initializing tmp_path when we won't need it (or is it low overhead anyway?)
    batch_job_output_root = tmp_path / "jobs"
    batch_job_output_root.mkdir(parents=True)
    return batch_job_output_root


@pytest.fixture
def job_registry() -> InMemoryJobRegistry:
    return InMemoryJobRegistry()


@pytest.fixture
def _dynamic_overrides(idp_config_file) -> typing.Generator[dict, None, None]:
    """
    Some overrides are generated files and need to be in config. Those will require handling in here
    """
    overrides = {}
    if idp_config_file is not None:
        overrides["openeo_idp_details_file"] = idp_config_file
    if moto_server_address is not None:
        overrides["s3_region_proxy_endpoints"] = {
            "eu-central-1": moto_server_address
        }
    yield overrides


@pytest.fixture
def config_overrides() -> dict:
    # Default implementation does not have overrides
    return {}


@pytest.fixture
def _set_config_overrides(config_overrides, _dynamic_overrides) -> typing.Iterator[GpsBackendConfig]:
    all_config_overrides = {**_dynamic_overrides, **config_overrides}
    openeo_driver_overrides = {}
    for config_key, config_override_value in all_config_overrides.items():
        if hasattr(OpenEoBackendConfig, config_key):
            openeo_driver_overrides[config_key] = config_override_value

    geopyspark_driver_overrides = {}
    for config_key, config_override_value in all_config_overrides.items():
        if hasattr(OpenEoBackendConfig, config_key):
            openeo_driver_overrides[config_key] = config_override_value
        elif hasattr(openeogeotrellis.config.GpsBackendConfig, config_key):
            geopyspark_driver_overrides[config_key] = config_override_value
        else:
            raise ValueError(f"config value {config_key} cannot be attributed to a config")
    with openeo_driver.testing.config_overrides(**openeo_driver_overrides):
        with openeogeotrellis.testing.gps_config_overrides(**geopyspark_driver_overrides, **openeo_driver_overrides):
            yield get_backend_config()


@pytest.fixture
def backend_implementation(
    batch_job_output_root, job_registry, _set_config_overrides
) -> "GeoPySparkBackendImplementation":
    from openeogeotrellis.backend import GeoPySparkBackendImplementation

    backend = GeoPySparkBackendImplementation(
        batch_job_output_root=batch_job_output_root,
        elastic_job_registry=job_registry,
    )
    yield backend


@pytest.fixture
def flask_app(backend_implementation) -> flask.Flask:
    app = build_app(
        backend_implementation=backend_implementation,
        # error_handling=False,
    )
    app.config["TESTING"] = True
    app.config["SERVER_NAME"] = "oeo.net"
    return app


@pytest.fixture
def client(flask_app):
    return flask_app.test_client()


@pytest.fixture
def user_defined_process_registry(backend_implementation: OpenEoBackendImplementation) -> UserDefinedProcesses:
    return backend_implementation.user_defined_processes


@pytest.fixture
def api(api_version, client) -> ApiTester:
    return ApiTester(api_version=api_version, client=client, data_root=TEST_DATA_ROOT)


@pytest.fixture
def api100(client) -> ApiTester:
    return ApiTester(api_version="1.0.0", client=client, data_root=TEST_DATA_ROOT)


@pytest.fixture
def api110(client) -> ApiTester:
    return ApiTester(api_version="1.1.0", client=client, data_root=TEST_DATA_ROOT)


@pytest.fixture
def vault() -> Vault:
    return Vault("http://example.org")


@pytest.fixture
def urllib_mock() -> UrllibMocker:
    with UrllibMocker().patch() as mocker:
        yield mocker


class UrllibAndRequestMocker:
    def __init__(self, urllib_mock, requests_mock):
        self.urllib_mock = urllib_mock
        self.requests_mock = requests_mock
        self._flexible_responses: dict[str, dict[tuple, bytes]] = {}
        self._flexible_ignore: dict[str, frozenset] = {}

    def get(self, href, data):
        code = 200
        self.urllib_mock.get(href, data, code)
        if isinstance(data, str):
            data = data.encode("utf-8")
        self.requests_mock.get(href, content=data)

    @staticmethod
    def _normalize_params(url: str, ignore_params: frozenset) -> tuple:
        """Parse URL query string, remove ignored params, return hashable normalized form."""
        parsed = urllib.parse.urlparse(url)
        params = urllib.parse.parse_qs(parsed.query, keep_blank_values=True)
        for p in ignore_params:
            params.pop(p, None)
        return tuple(sorted((k, tuple(sorted(vs))) for k, vs in params.items()))

    def get_flexible(self, href: str, data, ignore_params=()):
        """Register a GET mock that matches URLs ignoring specified query parameters.
        Example usage:
            mock.get_flexible(
                "https://stac.test/search?limit=100&bbox=1,2,3,4&collections=foo",
                data=my_response,
                ignore_params=("limit",),
            )

        All registrations for the same base URL path share a single dispatcher
        callback, so call get_flexible() for **all** URLs under a given path
        (don't mix with get() for the same base path).
        """
        ignore = frozenset(ignore_params)
        parsed = urllib.parse.urlparse(href)
        base_url = urllib.parse.urlunparse((parsed.scheme, parsed.netloc, parsed.path, "", "", ""))
        norm_key = self._normalize_params(href, ignore)

        if isinstance(data, str):
            data_bytes = data.encode("utf-8")
        else:
            data_bytes = data

        if base_url not in self._flexible_responses:
            self._flexible_responses[base_url] = {}
            self._flexible_ignore[base_url] = ignore

        self._flexible_responses[base_url][norm_key] = data_bytes
        self._install_flexible_handler(base_url)

    def _install_flexible_handler(self, base_url: str):
        responses = self._flexible_responses[base_url]
        ignore = self._flexible_ignore[base_url]
        normalize = self._normalize_params

        def lookup(url: str) -> typing.Optional[bytes]:
            key = normalize(url, ignore)
            return responses.get(key)

        def urllib_handler(req):
            data = lookup(req.full_url)
            if data is not None:
                return UrllibMocker.Response(data=data)
            return UrllibMocker.Response(code=404, msg=f"No flexible match for {req.full_url}")

        self.urllib_mock.register(method="GET", url=base_url, response=urllib_handler)

        def requests_handler(request, context):
            data = lookup(request.url)
            if data is not None:
                return data
            context.status_code = 404
            return b"Not Found"

        self.requests_mock.get(base_url, content=requests_handler)


@pytest.fixture
def urllib_and_request_mock(urllib_mock, requests_mock) -> UrllibAndRequestMocker:
    yield UrllibAndRequestMocker(urllib_mock, requests_mock)


TEST_AWS_REGION_NAME = "eu-central-1"


@pytest.fixture(autouse=True)
def aws_dummy_s3_endpoint(monkeypatch):
    """
    Client creation logic for direct clients expect a SWIFT_URL to be defined
    """
    monkeypatch.setenv("SWIFT_URL", "http://s3.testdummy.localhost")


@pytest.fixture()
def moto_custom_endpoints(aws_dummy_s3_endpoint, monkeypatch):
    """
    In order for moto mocking to work properly the MOTO_S3_CUSTOM_ENDPOINTS environment variable needs to be
    configured with the endpoints prior to creating the mock. This fixture sets custom endpoints and yields the
    endpoints so runtime client creations can verify it is safe to create the client.
    https://docs.getmoto.org/en/4.1.13/docs/services/s3.html
    """
    mocked_endpoints = [
        os.getenv("SWIFT_URL"),
        "https://s3.waw3-1.cloudferro.com",
        "https://obs.eu-nl.otc.t-systems.com",
    ]
    monkeypatch.setenv("MOTO_S3_CUSTOM_ENDPOINTS", ",".join(mocked_endpoints))
    yield mocked_endpoints


@pytest.fixture(scope="function")
def aws_credentials(monkeypatch):
    """Mocked AWS Credentials for moto."""
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("AWS_SECURITY_TOKEN", "testing")
    monkeypatch.setenv("AWS_SESSION_TOKEN", "testing")
    monkeypatch.setenv("AWS_DEFAULT_REGION", TEST_AWS_REGION_NAME)
    monkeypatch.setenv("AWS_REGION", TEST_AWS_REGION_NAME)


@pytest.fixture(scope="function")
def mock_s3_resource(aws_credentials, mock_s3_client):
    if moto_server_address is None:
        yield boto3.resource("s3", region_name=TEST_AWS_REGION_NAME)
    else:
        yield boto3.resource("s3", region_name=TEST_AWS_REGION_NAME, endpoint_url=moto_server_address)


@pytest.fixture(scope="function")
def mocked_s3_client_builder(aws_credentials, monkeypatch, moto_custom_endpoints):
    """
    A fixture that will give you a builder to create s3 clients which can be used where one wants to do a
    boto3.client("s3", ...) call that should result in a client against moto.
    """
    if moto_server_address is None:
        with moto.mock_aws():

            def _mocked_client_builder_inline_mock(*args, **kwargs):
                assert len(args) == 0 or args[0] != "s3", "s3_client_builder should not get the s3 arg"
                if "region_name" not in kwargs:
                    kwargs["region_name"] = TEST_AWS_REGION_NAME
                if "endpoint_url" in kwargs:
                    # Moto must be made aware to intercept the custom endpoint used otherwise it fails to mock
                    # https://docs.getmoto.org/en/4.1.13/docs/services/s3.html
                    assert kwargs["endpoint_url"] in moto_custom_endpoints, "S3Client with unsafe custom endpoint"
                return boto3.client("s3", *args, **kwargs)

            yield _mocked_client_builder_inline_mock
    else:

        def _mocked_client_builder_standalone_server_mock(*args, **kwargs):
            assert len(args) == 0 or args[0] != "s3", "s3_client_builder should not get the s3 arg"
            if "region_name" not in kwargs:
                kwargs["region_name"] = TEST_AWS_REGION_NAME
            # Always override endpoint because we MUST go via the server
            kwargs["endpoint_url"] = moto_server_address
            return boto3.client("s3", *args, **kwargs)

        yield _mocked_client_builder_standalone_server_mock


@pytest.fixture(scope="function")
def mock_s3_client(mocked_s3_client_builder, monkeypatch):
    # monkeypatch in case motoserver runs standalone
    monkeypatch.setattr(PythonDriverS3ClientBuilder, "_s3_client", mocked_s3_client_builder)
    yield mocked_s3_client_builder()


@pytest.fixture(scope="function")
def mock_sts_client(monkeypatch):
    # Because moto does not support custom endpoints for sts we need to monkeypatch
    if moto_server_address is None:
        with moto.mock_aws():
            sts_client = boto3.client("sts")

            def getter(*_, **_2):
                return sts_client

            monkeypatch.setattr(_STSClient, "get", getter)
            yield sts_client
    else:
        sts_client = boto3.client("sts", endpoint_url=moto_server_address)

        def getter(*args, **kwargs):
            return sts_client

        monkeypatch.setattr(_STSClient, "get", getter)
        yield sts_client


@pytest.fixture(scope="function")
def mock_s3_bucket(mock_s3_resource, monkeypatch):
    bucket_name = "openeo-fake-bucketname"
    monkeypatch.setenv("SWIFT_BUCKET", bucket_name)

    with gps_config_overrides(s3_bucket_name=bucket_name):
        assert get_backend_config().s3_bucket_name == bucket_name

        bucket = mock_s3_resource.Bucket(bucket_name)
        bucket.create(CreateBucketConfiguration={"LocationConstraint": TEST_AWS_REGION_NAME})
        yield bucket

# TODO: find a better solution for sharing moto server address between fixtures
moto_server_address: Optional[str] = None


@pytest.fixture
def clean_s3_client_cache():
    """
    Client caching is good for production environment but for test environments where mock servers are spawned
    this caching leads to problem if the mock server changes between tests.
    """
    S3ClientBuilder._s3_client_cache.flush()
    yield
    S3ClientBuilder._s3_client_cache.flush()


@pytest.fixture(scope="function")
def moto_server(monkeypatch, clean_s3_client_cache) -> typing.Generator[str, None, None]:
    """
    Fixture to run Moto in server mode,
    so that subprocesses also can access mocked services
    (when pointed to the correct endpoint URL).
    Always make sure this is the leftmost fixture in test function arguments!
    """
    server = moto.server.ThreadedMotoServer(
        # Automatically find an open port
        port=0,
    )
    server.start()
    global moto_server_address
    old_moto_server_address = moto_server_address
    endpoint_url = f"http://{server._server.server_address[0]}:{server._server.server_port}"
    monkeypatch.setenv("SWIFT_URL", endpoint_url)
    moto_server_address = endpoint_url.replace("0.0.0.0", "127.0.0.1")
    yield endpoint_url
    # moto_server cleanup is not reliable if in single process
    _destroy_all_s3_resources(moto_server_address)
    moto_server_address = old_moto_server_address
    server.stop()


def _destroy_all_s3_resources(endpoint):
    assert "http://127.0.0.1:" in endpoint, "We are not going S3 resource not on localhost"
    c = boto3.client("s3", region_name=TEST_AWS_REGION_NAME, endpoint_url=endpoint)
    try:
        for bucket in c.list_buckets()["Buckets"]:
            b = boto3.resource("s3", region_name=TEST_AWS_REGION_NAME, endpoint_url=endpoint).Bucket(bucket["Name"])
            b.objects.all().delete()
            b.delete()
    except KeyError:
        print("Nothing to cleanup")


@pytest.fixture
def dummy_pypi(tmp_path):
    """
    Fixture for fake PyPI index for testing package installation (without using real PyPI).

    Based on 'PEP 503 – Simple Repository API'

    Also see `unload_dummy_packages` fixture
    (to automatically unload on-the-fly installed dummy packages at the end of a test)
    """
    root = tmp_path / ".package-index"
    root.mkdir(parents=True)
    (root / "index.html").write_text(
        """
        <!DOCTYPE html><html><body>
            <a href="/mehh/">mehh</a>
        </body></html>
        """
    )
    mehh_folder = root / "mehh"
    mehh_folder.mkdir(parents=True)
    shutil.copy(src=get_test_data_file("pip/mehh/dist/mehh-1.2.3-py3-none-any.whl"), dst=mehh_folder)
    (mehh_folder / "index.html").write_text(
        """
        <!DOCTYPE html><html><body>
            <a href="/mehh/mehh-1.2.3-py3-none-any.whl#md5=33c211631375b944c7cb9452074ee3e1">meh-1.2.3-py3-none-any.whl</a>
        </body></html>
        """
    )
    with ephemeral_fileserver(root) as pypi_url:
        yield pypi_url


@pytest.fixture
def unload_dummy_packages():
    """
    Fixture to automatically unload dummy packages at the end of a test,
    to avoid leakage between tests due to import caching mechanisms.

    This fixture should be added to tests that do
    on-the-fly package installation and import of dummy packages like `mehh`

    also see `dummy_pypi` fixture
    """
    packages = ["mehh"]
    yield
    for package in packages:
        if package in sys.modules:
            del sys.modules[package]
    importlib.invalidate_caches()


@pytest.fixture
def sts_endpoint_on_driver(monkeypatch) -> typing.Generator[str, None, None]:
    """Make sure the driver is configured for using proxy STS endpoint"""
    sts_endpoint = "https://sts.oeo.net"
    monkeypatch.setenv(AWSConfig.S3PROXY_STS_ENDPOINT_URL, sts_endpoint)
    yield sts_endpoint


@pytest.fixture
def idp_enabled() -> bool:
    """By default we do not have IDP config available"""
    return False


def create_test_idp_config() -> typing.Dict[str, str]:
    private_key = rsa.generate_private_key(
        public_exponent=65537,
        key_size=2048
    )

    pem_private_key = private_key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.TraditionalOpenSSL,
        encryption_algorithm=serialization.NoEncryption()
    )

    pem_public_key = private_key.public_key().public_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PublicFormat.PKCS1
    )

    return {
        "issuer": "ipd.oeo.net",
        "private_key": pem_private_key.decode("utf-8"),
        "public_key": pem_public_key.decode("utf-8")
    }


@pytest.fixture
def idp_config_file(idp_enabled, tmp_path) -> typing.Generator[Optional[Path], None, None]:
    """
    This fixture is called automatically and if idp_enabled is set to true then it will create a IDP config file
    and make sure the backend_config finds the config file.
    """
    if not idp_enabled:
        # The default does not have config anyway
        IDPTokenIssuer.instance()._hard_reset()
        yield None
    else:
        idp_file = tmp_path / "idp_details.json"
        with open(idp_file, "w") as outf:
            outf.write(json.dumps(create_test_idp_config()))
        IDPTokenIssuer.instance()._hard_reset()
        yield idp_file


@pytest.fixture
def identity_udf_rename_bands():
    udf_code = """
from openeo.metadata import CollectionMetadata
from xarray import DataArray

def apply_metadata(metadata: CollectionMetadata, context: dict) -> CollectionMetadata:
     return metadata.rename_labels(
         dimension="bands",
         target=["computed_band_1", "computed_band_2"]
     )

def apply_datacube(cube: DataArray, context: dict) -> DataArray:
    return cube
"""
    udf_process = {
        "udf_process": {
            "process_id": "run_udf",
            "arguments": {
                "data": {
                    "from_parameter": "data"
                },
                "udf": udf_code
            },
            "result": True
        },
    }
    return udf_process


@pytest.fixture
def mock_yarn_backend_config():
    """
    Backend config that provides mock values for properties that are required in the yarn_jobrunner
    while preserving all other backend config functionality.
    """
    with mock.patch("openeogeotrellis.integrations.yarn_jobrunner.get_backend_config") as mock_config:
        real_backend_config = get_backend_config()
        mock_backend_config = mock.MagicMock(spec=real_backend_config)
        # Copy all attributes from real config
        for attr in dir(real_backend_config):
            if not attr.startswith('_'):
                setattr(mock_backend_config, attr, getattr(real_backend_config, attr))
        # Override only the specific yarn properties we need to mock
        mock_backend_config.batch_spark_eventlog_dir = "mockvalue"
        mock_backend_config.batch_spark_history_fs_logdirectory = "mockvalue"
        mock_backend_config.batch_spark_yarn_historyserver_address = "mockvalue"
        mock_config.return_value = mock_backend_config
        yield mock_backend_config


@pytest.fixture
def yarn_mocker() -> YarnMocker:
    return YarnMocker()


@pytest.fixture
def metadata_tracker():
    # TODO: local import, otherwise subsequent import of openeogeotrellis.job_options.JobOptions will call
    #  get_backend_config() eagerly, bypassing the setup of OPENEO_BACKEND_CONFIG in pytest_configure()
    from openeogeotrellis.deploy.batch_job_metadata import _get_tracker

    # TODO: this is quite messy, involving internal implementation details from another project
    bootstrap_tracker = _get_tracker()
    bootstrap_tracker.setGlobalTracking(True)
    bootstrap_tracker.clearGlobalTracker()
    # tracker reset, so get it again
    tracker = _get_tracker()
    yield tracker
    tracker.setGlobalTracking(False)


@pytest.fixture
def oscars_server():
    """Local OSCARS product search, with mutable features and captured query parameters."""
    app = flask.Flask(__name__)
    features = []
    queries = []

    @app.get("/products")
    def products():
        queries.append(dict(flask.request.args))
        start = flask.request.args.get("start", "")
        end = flask.request.args.get("end", "")
        matching = [feature for feature in features if start <= feature["properties"]["date"] < end]
        if int(flask.request.args.get("startIndex", 1)) > 1:
            matching = []
        return {"type": "FeatureCollection", "features": matching, "totalResults": len(matching)}

    with ephemeral_flask_server(app) as endpoint:
        with gps_config_overrides(default_opensearch_endpoint=endpoint):
            yield features, queries


@pytest.fixture
def dummy_stac_api_server() -> DummyStacApiServer:
    return DummyStacApiServer()


@pytest.fixture
def dummy_stac_api(dummy_stac_api_server) -> typing.Iterator[str]:
    """
    Fixture for the root URL of a basic dummy STAC API
    (running as ephemeral server in side-thread).

    By default: provides a dummy collection "collection-123"
    with items "item-1", "item-2", "item-3".

    To further customize: also request the `dummy_stac_api_server` fixture
    and define collections/items there.

    Yields the root URL of the dummy STAC API server.

    Usage example:

        def test_something(dummy_stac_api):
            url = f"{dummy_stac_api}/collections/collection-123"
            # Get/query/walk these STAC API URLs
    """
    with dummy_stac_api_server.serve() as root_url:
        yield root_url


@pytest.fixture
def define_extra_collection(tmp_path):
    """
    Fixture to inject extra collections in the layer catalog at run-time.
    Returns function that takes extra layercatalog dict entry to append
    """
    extra_layer_catalog_path = tmp_path / "extra_layer_catalog.json"
    layer_catalog_files = get_backend_config().layer_catalog_files + [extra_layer_catalog_path]

    def define(metadata: dict):
        if extra_layer_catalog_path.exists():
            catalog = read_json(extra_layer_catalog_path)
        else:
            catalog = []
        catalog.append(metadata)
        with extra_layer_catalog_path.open("w", encoding="utf8") as f:
            json.dump(catalog, fp=f, indent=2)

    with gps_config_overrides(layer_catalog_files=layer_catalog_files):
        yield define


def _fake_dimension_sizes(*, metadata, spatial_extent, temporal_extent, time_budget=5.0, properties=None) -> DimensionSizeEstimate:
    """Fake STAC based estimate: 1 arcsecond grid (like COPERNICUS_30), single observation."""
    assert spatial_extent.get("crs", "EPSG:4326") in ("EPSG:4326", 4326)
    resolution = 1 / 3600
    return DimensionSizeEstimate(
        x=math.ceil((spatial_extent["east"] - spatial_extent["west"]) / resolution),
        y=math.ceil((spatial_extent["north"] - spatial_extent["south"]) / resolution),
        t=1,
    )


@pytest.fixture
def fake_stac_dimension_sizes():
    with mock.patch.object(
        openeogeotrellis.stac.size_estimation,
        "estimate_load_collection_dimension_sizes",
        side_effect=_fake_dimension_sizes,
    ) as m:
        yield m
