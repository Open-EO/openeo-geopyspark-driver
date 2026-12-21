import contextlib
import logging
import re
import sys
import tarfile
import textwrap
import traceback
import zipfile
from datetime import datetime
from pathlib import Path

import dirty_equals
import openeo.udf
import pyspark
import pytest
import requests
from openeo.udf import StructuredData, UdfData
from openeo_driver.ProcessGraphDeserializer import custom_process_from_process_graph
from openeo_driver.processes import ProcessRegistry
from openeo_driver.util.logging import LOG_HANDLER_FILE_JSON, get_logging_config

from openeogeotrellis.backend import JOB_METADATA_FILENAME
from openeogeotrellis.config.constants import UDF_DEPENDENCIES_INSTALL_MODE
from openeogeotrellis.deploy.batch_job import run_job
from openeogeotrellis.testing import gps_config_overrides
import openeogeotrellis.udf as udf_module
from openeo_driver.util.logging import AudienceLoggingFilter
from openeogeotrellis.udf import (
    UdfDependencyHandlingFailure,
    UdfRuntimeSpecified,
    UdfSpecified,
    assert_running_in_executor,
    build_python_udf_dependencies_archive,
    collect_udfs,
    collect_python_udf_dependencies,
    install_python_udf_dependencies,
    python_udf_dependency_context_from_archive,
    run_udf_code,
)


def test_assert_running_in_executor_in_driver():
    """In driver: should raise exception"""
    with pytest.raises(RuntimeError, match="Not running in PySpark executor context."):
        assert_running_in_executor()


@pytest.fixture(scope="module")
def spark_context() -> pyspark.SparkContext:
    return pyspark.SparkContext.getOrCreate()


def test_assert_running_in_executor_in_executor(spark_context):
    """In executor: no exception (just return None)"""
    data = spark_context.parallelize([1, 2, 3])
    result = data.map(lambda x: [assert_running_in_executor()] * x).collect()
    assert result == [[None], [None, None], [None, None, None]]


UDF_SQUARES = textwrap.dedent(
    """
    from openeo.udf import UdfData, StructuredData
    def apply_udf_data(data: UdfData):
        xs = data.get_structured_data_list()[0].data
        data.set_structured_data_list([
            StructuredData([x * x for x in xs]),
        ])
    """
)


def test_run_udf_code_in_driver():
    data = UdfData(structured_data_list=[StructuredData([1, 2, 3, 4, 5])])
    with pytest.raises(RuntimeError, match="Not running in PySpark executor context."):
        _ = run_udf_code(code=UDF_SQUARES, data=data)


def test_run_udf_code_marks_udf_logs_as_user_facing(caplog):
    caplog.set_level(logging.WARNING)
    audience_filter = AudienceLoggingFilter()
    caplog.handler.addFilter(audience_filter)
    try:
        run_udf_code(
            code=(
                "import logging\nfrom openeo.udf import UdfData\n"
                "logging.warning('user-authored UDF log')\ndef apply_udf_data(data: UdfData): return data"
            ),
            data=UdfData(structured_data_list=[StructuredData([1])]),
            require_executor_context=False,
        )
    finally:
        caplog.handler.removeFilter(audience_filter)

    record = next(record for record in caplog.records if record.getMessage() == "user-authored UDF log")
    assert record.audience == "user"


def test_apply_metadata_udf_logs_and_failure_are_user_facing(caplog):
    from openeo.metadata import CollectionMetadata

    from openeogeotrellis.geopysparkdatacube import _run_apply_metadata_udf

    caplog.set_level(logging.DEBUG)
    audience_filter = AudienceLoggingFilter()
    caplog.handler.addFilter(audience_filter)
    metadata = CollectionMetadata({"cube:dimensions": {"bands": {"type": "bands", "values": ["B01"]}}})
    udf_code = (
        "import logging\n"
        "def apply_metadata(metadata, context):\n"
        "    logging.warning('user-authored UDF log')\n"
        "    import no_such_module_for_udf_test\n"
    )
    try:
        with pytest.raises(ModuleNotFoundError):
            _run_apply_metadata_udf(udf_code, metadata, {})
    finally:
        caplog.handler.removeFilter(audience_filter)

    audiences = {record.getMessage(): record.audience for record in caplog.records}
    assert audiences["user-authored UDF log"] == "user"
    assert audiences["run_udf: apply_metadata failed"] == "user"
    failure = next(r for r in caplog.records if r.getMessage() == "run_udf: apply_metadata failed")
    assert "No module named 'no_such_module_for_udf_test'" in "".join(traceback.format_exception(*failure.exc_info))


def test_run_udf_code_logs_failure_as_user_facing(caplog):
    caplog.set_level(logging.DEBUG)
    audience_filter = AudienceLoggingFilter()
    caplog.handler.addFilter(audience_filter)
    try:
        with pytest.raises(ModuleNotFoundError):
            run_udf_code(
                code=(
                    "from openeo.udf import UdfData\n"
                    "def apply_udf_data(data: UdfData):\n"
                    "    import no_such_module_for_udf_test\n"
                ),
                data=UdfData(structured_data_list=[StructuredData([1])]),
                require_executor_context=False,
            )
    finally:
        caplog.handler.removeFilter(audience_filter)

    failure = next(r for r in caplog.records if r.getMessage() == "run_udf: UDF failed")
    assert failure.audience == "user"
    assert "No module named 'no_such_module_for_udf_test'" in "".join(traceback.format_exception(*failure.exc_info))


def test_run_udf_code_in_executor_per_item(spark_context):
    def mapper(x: int):
        data = UdfData(structured_data_list=[StructuredData([x])])
        run_udf_code(code=UDF_SQUARES, data=data)
        return data.get_structured_data_list()[0].data[0]

    rdd = spark_context.parallelize([1, 2, 3, 4, 5])
    result = rdd.map(mapper).collect()
    assert result == [1, 4, 9, 16, 25]


def test_dependency_cache_in_spark_workers(spark_context, tmp_path):
    archive_path = tmp_path / "dependencies.zip"
    with zipfile.ZipFile(archive_path, "w") as archive:
        archive.writestr("cached_package.py", "value = 42")

    def mapper(_):
        import sys
        from pathlib import Path
        from pyspark import SparkFiles
        from openeogeotrellis.udf import python_udf_dependency_context_from_archive

        with python_udf_dependency_context_from_archive(str(archive_path)) as dependencies:
            assert (dependencies / "cached_package.py").read_text() == "value = 42"
            assert str(dependencies) in sys.path
        assert str(dependencies) not in sys.path
        return str(dependencies), str(Path(SparkFiles.getRootDirectory()))

    results = spark_context.parallelize(range(4), 2).map(mapper).collect()
    assert len({path for path, _ in results}) == 1
    assert all(Path(path).is_relative_to(root) for path, root in results)


def test_run_udf_code_in_executor_single_udf_data(spark_context):
    data = UdfData(structured_data_list=[StructuredData([1, 2, 3, 4, 5])])
    rdd = spark_context.parallelize([data])
    result = rdd.map(lambda x: run_udf_code(code=UDF_SQUARES, data=x)).collect()
    result = [[l.data for l in r.get_structured_data_list()] for r in result]
    assert result == [[[1, 4, 9, 16, 25]]]


def test_metrics_are_initialized_lazily(monkeypatch):
    started_ports = []

    class DummyGauge:
        def __init__(self, *args, **kwargs):
            pass

    monkeypatch.setattr(udf_module, "Gauge", DummyGauge)
    monkeypatch.setattr(udf_module, "Counter", DummyGauge)
    monkeypatch.setattr(udf_module, "start_http_server", lambda port: started_ports.append(port))
    monkeypatch.setattr(udf_module, "_metrics_initialized", False)
    monkeypatch.setattr(udf_module, "_udf_execution_time_ms", udf_module._NoOpMetric())
    monkeypatch.setattr(udf_module, "_udf_execution_count", udf_module._NoOpMetric())
    monkeypatch.setattr(udf_module, "_PROMETHEUS_METRICS_PORT", 9465)
    monkeypatch.setattr(udf_module, "_PROMETHEUS_METRICS_ENABLED", True)

    assert started_ports == []
    udf_module._initialize_prometheus_metrics()
    assert started_ports == [9465]


@pytest.mark.parametrize("node_id", [None, "runudf1"])
@pytest.mark.parametrize("fails", [False, True])
def test_run_udf_code_records_execution_gauge_metrics(monkeypatch, node_id, fails):
    data = UdfData(structured_data_list=[StructuredData([1])])
    captured_duration_measurements = []
    captured_counts = []
    captured_labels = []

    class DummyGauge:
        def labels(self, **kwargs):
            captured_labels.append(("duration", kwargs))
            return self

        def set(self, value, **kwargs):
            captured_duration_measurements.append((value, kwargs))

    gauge = DummyGauge()

    class DummyCounter:
        def labels(self, **kwargs):
            captured_labels.append(("count", kwargs))
            return self

        def inc(self, amount=1, **kwargs):
            captured_counts.append((amount, kwargs))

    @contextlib.contextmanager
    def fake_gauge():
        yield gauge

    tracker_calls = []

    class DummyTracker:
        def add(self, name, value, **kwargs):
            tracker_calls.append((name, value, kwargs))

    monkeypatch.setattr(udf_module, "_start_udf_execution_gauge", fake_gauge)
    monkeypatch.setattr(udf_module, "_udf_execution_count", DummyCounter())

    def execute(code, data):
        if fails:
            raise ValueError("UDF failed")
        return data

    monkeypatch.setattr(openeo.udf, "run_udf_code", execute)
    monkeypatch.setattr(
        "openeogeotrellis.deploy.batch_job_metadata._get_tracker",
        lambda: DummyTracker(),
    )
    # `_record_udf_execution_gauge_metrics` also calls `_initialize_prometheus_metrics()` directly
    # (on top of `_start_udf_execution_gauge`, which is mocked away above with `fake_gauge`).
    # Mark metrics as already initialized so that this direct call doesn't run the real
    # initialization logic and clobber the mocked `_udf_execution_count` with a real Counter.
    monkeypatch.setattr(udf_module, "_metrics_initialized", True)

    def run():
        return run_udf_code(
            code="def apply_udf_data(data): return data",
            data=data,
            require_executor_context=False,
            node_id=node_id,
        )

    if fails:
        with pytest.raises(ValueError, match="UDF failed"):
            run()
    else:
        assert run() is data
    assert captured_duration_measurements
    assert captured_duration_measurements[0][0] >= 0
    assert captured_counts == [(1, {})]
    assert captured_labels == [
        ("duration", {"node_id": node_id or ""}),
        ("count", {"node_id": node_id or ""}),
    ]


def test_run_udf_code_exposes_prometheus_metrics_endpoint(monkeypatch):
    """
    Running a UDF (without mocking the metrics machinery) should lazily start a real
    Prometheus HTTP server, and the recorded execution metrics should be readable from
    its `/metrics` endpoint.
    """
    if udf_module.Gauge is None:
        pytest.skip("prometheus_client is not installed")
    if udf_module._PROMETHEUS_METRICS_PORT <= 0:
        pytest.skip("Prometheus metrics are disabled (_PROMETHEUS_METRICS_PORT <= 0)")

    # Metrics are only started when explicitly enabled (e.g. via `OPENEO_OTEL_ENABLED`).
    monkeypatch.setattr(udf_module, "_PROMETHEUS_METRICS_ENABLED", True)
    monkeypatch.setattr(udf_module, "_metrics_initialized", False)

    data = UdfData(structured_data_list=[StructuredData([1, 2, 3])])
    run_udf_code(code=UDF_SQUARES, data=data, require_executor_context=False, node_id="runudf1")

    response = requests.get(f"http://localhost:{udf_module._PROMETHEUS_METRICS_PORT}/metrics", timeout=5)

    assert response.status_code == 200
    assert 'openeo_udf_execution_time_ms{node_id="runudf1"}' in response.text
    assert 'openeo_udf_execution_total{node_id="runudf1"}' in response.text


def test_udf_metrics_keep_nodes_separate(monkeypatch):
    from prometheus_client import CollectorRegistry, Counter, Gauge

    registry = CollectorRegistry()
    duration = Gauge("test_udf_duration", "Duration", ["node_id"], registry=registry)
    count = Counter("test_udf_count", "Count", ["node_id"], registry=registry)
    monkeypatch.setattr(udf_module, "_metrics_initialized", True)
    monkeypatch.setattr(udf_module, "_udf_execution_count", count)
    for node_id, value in [("runudf1", 10), ("runudf2", 20), ("runudf1", 30)]:
        udf_module._record_udf_execution_gauge_metrics(duration, duration_ms=value, node_id=node_id)
    for node_id, value, calls in [("runudf1", 30, 2), ("runudf2", 20, 1)]:
        assert registry.get_sample_value("test_udf_duration", {"node_id": node_id}) == value
        assert registry.get_sample_value("test_udf_count_total", {"node_id": node_id}) == calls


def test_udf_visitor_preserves_node_id():
    from openeogeotrellis.processgraphvisiting import SingleNodeUDFProcessGraphVisitor

    visitor = SingleNodeUDFProcessGraphVisitor().accept_process_graph(
        {"my_udf": {"process_id": "run_udf", "arguments": {"udf": UDF_SQUARES}, "result": True}}
    )
    assert visitor.node_id == "my_udf"
    assert visitor.udf_args["udf"] == UDF_SQUARES


@pytest.mark.parametrize("operation", ["apply", "apply_dimension", "reduce_dimension"])
@pytest.mark.parametrize("dimension", ["bands", "t"])
def test_raster_udf_passes_node_id(imagecollection_with_two_bands_and_three_dates, monkeypatch, operation, dimension):
    from unittest.mock import Mock

    from openeo_driver.utils import EvalEnv

    from openeogeotrellis.geopysparkdatacube import GeopysparkDataCube

    cube = imagecollection_with_two_bands_and_three_dates
    callback = {
        "my_udf": {
            "process_id": "run_udf",
            "arguments": {"udf": UDF_SQUARES, "runtime": "Python", "data": {"from_parameter": "data"}},
            "result": True,
        }
    }
    spatial = Mock(return_value=cube)
    temporal = Mock(return_value=cube)
    monkeypatch.setattr(GeopysparkDataCube, "apply_tiles", spatial)
    monkeypatch.setattr(GeopysparkDataCube, "apply_tiles_spatiotemporal", temporal)
    if operation == "apply":
        cube.apply(process=callback, env=EvalEnv())
    elif operation == "apply_dimension":
        cube.apply_dimension(process=callback, dimension=dimension, env=EvalEnv())
    else:
        cube.reduce_dimension(reducer=callback, dimension=dimension, env=EvalEnv())
    called = temporal if operation != "apply" and dimension == "t" else spatial
    called.assert_called_once()
    assert called.call_args.kwargs["node_id"] == "my_udf"


def test_noop_udf_metrics_accept_node_id(monkeypatch):
    monkeypatch.setattr(udf_module, "_metrics_initialized", True)
    monkeypatch.setattr(udf_module, "_udf_execution_count", udf_module._NoOpMetric())
    udf_module._record_udf_execution_gauge_metrics(udf_module._NoOpMetric(), duration_ms=10, node_id="my_udf")


class TestUdfCollection:
    def test_collect_udfs_no_udfs(self):
        pg = {
            "loadcollection1": {
                "process_id": "load_collection",
                "arguments": {"id": "SENTINEL123"},
            },
            "saveresult1": {
                "process_id": "save_result",
                "arguments": {"data": {"from_node": "loadcollection1"}, "format": "GTiff", "options": {}},
                "result": True,
            },
        }
        assert list(collect_udfs(pg)) == []

    def test_collect_udfs_single_udf(self):
        pg = {
            "loadcollection1": {
                "process_id": "load_collection",
                "arguments": {"id": "SENTINEL123"},
            },
            "apply1": {
                "process_id": "apply",
                "arguments": {
                    "data": {"from_node": "loadcollection1"},
                    "process": {
                        "process_graph": {
                            "runudf1": {
                                "process_id": "run_udf",
                                "arguments": {
                                    "data": {"from_parameter": "x"},
                                    "runtime": "Python",
                                    "udf": "print('hello world')\n",
                                },
                                "result": True,
                            }
                        }
                    },
                },
            },
            "saveresult1": {
                "process_id": "save_result",
                "arguments": {"data": {"from_node": "apply1"}, "format": "GTiff", "options": {}},
                "result": True,
            },
        }
        assert list(collect_udfs(pg)) == [
            UdfSpecified(code="print('hello world')\n", runtime=UdfRuntimeSpecified(name="Python", version=None)),
        ]

    def test_collect_udfs_direct_and_remote_udp(self, requests_mock):
        udp_url = "https://udphub.test/apply_foo.udp.json"

        udp = {
            "id": "apply_foo",
            "process_graph": {
                "apply1": {
                    "process_id": "apply",
                    "arguments": {
                        "data": {"from_parameter": "data"},
                        "process": {
                            "process_graph": {
                                "runudf1": {
                                    "process_id": "run_udf",
                                    "arguments": {
                                        "data": {"from_parameter": "x"},
                                        "udf": "print('Hello 1')",
                                        "runtime": "Python",
                                    },
                                    "result": True,
                                }
                            }
                        },
                    },
                    "result": True,
                }
            },
            "parameters": [
                {"name": "data", "schema": {"type": "object", "subtype": "datacube"}},
            ],
            "returns": {"schema": {"type": "object", "subtype": "datacube"}},
        }
        requests_mock.get(udp_url, json=udp)

        pg = {
            "loadcollection1": {
                "process_id": "load_collection",
                "arguments": {"id": "SENTINEL123"},
            },
            "applyfoo1": {
                "process_id": "apply_foo",
                "namespace": udp_url,
                "arguments": {"data": {"from_node": "loadcollection1"}},
            },
            "apply2": {
                "process_id": "apply",
                "arguments": {
                    "data": {"from_node": "applyfoo1"},
                    "process": {
                        "process_graph": {
                            "runudf1": {
                                "process_id": "run_udf",
                                "arguments": {
                                    "data": {"from_parameter": "x"},
                                    "udf": "print('Hello 2')",
                                    "runtime": "Python",
                                },
                                "result": True,
                            }
                        }
                    },
                },
            },
            "saveresult1": {
                "process_id": "save_result",
                "arguments": {"data": {"from_node": "apply2"}, "format": "GTiff", "options": {}},
                "result": True,
            },
        }
        assert sorted(collect_udfs(pg)) == [
            UdfSpecified(code="print('Hello 1')", runtime=UdfRuntimeSpecified(name="Python", version=None)),
            UdfSpecified(code="print('Hello 2')", runtime=UdfRuntimeSpecified(name="Python", version=None)),
        ]

    def test_collect_udfs_from_custom_process(self):
        process_registry = ProcessRegistry()
        process_spec = {
            "id": "custom123",
            "parameters": [
                {"name": "zecube", "schema": {"type": "object", "subtype": "datacube"}},
            ],
            "process_graph": {
                "apply1": {
                    "process_id": "apply",
                    "arguments": {
                        "data": {"from_parameter": "zecube"},
                        "process": {
                            "process_graph": {
                                "runudf1": {
                                    "process_id": "run_udf",
                                    "arguments": {
                                        "data": {"from_parameter": "x"},
                                        "udf": "print('Hello 123')",
                                        "runtime": "Python",
                                    },
                                    "result": True,
                                }
                            }
                        },
                    },
                    "result": True,
                }
            },
        }
        custom_process_from_process_graph(
            process_spec=process_spec, process_registries=[process_registry], namespace="ns123"
        )

        pg = {
            "loadcollection1": {
                "process_id": "load_collection",
                "arguments": {"id": "SENTINEL123"},
            },
            "custom123": {
                "process_id": "custom123",
                "namespace": "ns123",
                "arguments": {"data": {"from_node": "loadcollection1"}},
            },
            "saveresult1": {
                "process_id": "save_result",
                "arguments": {"data": {"from_node": "custom123"}, "format": "GTiff", "options": {}},
                "result": True,
            },
        }
        assert sorted(collect_udfs(pg, process_registry=process_registry)) == [
            UdfSpecified(code="print('Hello 123')", runtime=UdfRuntimeSpecified(name="Python", version=None)),
        ]

    def test_collect_python_udf_dependencies_no_udfs(self):
        pg = {
            "loadcollection1": {
                "process_id": "load_collection",
                "arguments": {"id": "SENTINEL123"},
            },
            "saveresult1": {
                "process_id": "save_result",
                "arguments": {"data": {"from_node": "loadcollection1"}, "format": "GTiff", "options": {}},
                "result": True,
            },
        }
        assert collect_python_udf_dependencies(pg) == {}

    def test_collect_python_udf_dependencies_no_deps(self):
        udf = textwrap.dedent(
            """
            def foo(x):
            return x + 1
            """
        )
        pg = {
            "loadcollection1": {
                "process_id": "load_collection",
                "arguments": {"id": "SENTINEL123"},
            },
            "apply1": {
                "process_id": "apply",
                "arguments": {
                    "data": {"from_node": "loadcollection1"},
                    "process": {
                        "process_graph": {
                            "runudf1": {
                                "process_id": "run_udf",
                                "arguments": {
                                    "data": {"from_parameter": "x"},
                                    "runtime": "Python",
                                    "udf": udf,
                                },
                                "result": True,
                            }
                        }
                    },
                },
            },
            "saveresult1": {
                "process_id": "save_result",
                "arguments": {"data": {"from_node": "apply1"}, "format": "GTiff", "options": {}},
                "result": True,
            },
        }
        assert collect_python_udf_dependencies(pg) == {UdfRuntimeSpecified(name="Python", version=None): set()}

    @pytest.mark.parametrize(
        ["run_udf_args", "expected"],
        [
            (
                {
                    "udf": textwrap.dedent(
                        """
                        # /// script
                        # dependencies = [
                        #     "numpy",
                        #     'pandas',
                        # ]
                        # ///
                        def foo(x):
                            return x + 1
                        """
                    ),
                    "runtime": "Python",
                },
                {UdfRuntimeSpecified(name="Python", version=None): {"numpy", "pandas"}},
            ),
            (
                {
                    "udf": textwrap.dedent(
                        """
                        # /// script
                        # dependencies = ["numpy", 'pandas>=1.2.3']
                        # ///
                        def foo(x):
                            return x + 1
                        """
                    ),
                    "runtime": "Python3",
                    "version": "3.1415",
                },
                {UdfRuntimeSpecified(name="Python3", version="3.1415"): {"numpy", "pandas>=1.2.3"}},
            ),
        ],
    )
    def test_collect_python_udf_dependencies_basic(self, run_udf_args, expected):
        pg = {
            "loadcollection1": {
                "process_id": "load_collection",
                "arguments": {"id": "SENTINEL123"},
            },
            "apply1": {
                "process_id": "apply",
                "arguments": {
                    "data": {"from_node": "loadcollection1"},
                    "process": {
                        "process_graph": {
                            "runudf1": {
                                "process_id": "run_udf",
                                "arguments": {"data": {"from_parameter": "x"}, **run_udf_args},
                                "result": True,
                            }
                        }
                    },
                },
            },
            "saveresult1": {
                "process_id": "save_result",
                "arguments": {"data": {"from_node": "apply1"}, "format": "GTiff", "options": {}},
                "result": True,
            },
        }
        assert collect_python_udf_dependencies(pg) == expected

    def test_collect_python_udf_dependencies_multiple_udfs(self):
        udf1 = textwrap.dedent(
            """
            # /// script
            # dependencies = [
            #     "numpy",
            #     'pandas',
            # ]
            # ///
            def foo(x):
                return x + 1
            """
        )
        udf2 = textwrap.dedent(
            """
            # /// script
            # dependencies = [
            #     "scipy",
            #     'pandas',
            # ]
            # ///
            def foo(x):
                return x + 1
            """
        )
        pg = {
            "loadcollection1": {
                "process_id": "load_collection",
                "arguments": {"id": "SENTINEL123"},
            },
            "apply1": {
                "process_id": "apply",
                "arguments": {
                    "data": {"from_node": "loadcollection1"},
                    "process": {
                        "process_graph": {
                            "runudf1": {
                                "process_id": "run_udf",
                                "arguments": {"data": {"from_parameter": "x"}, "udf": udf1, "runtime": "Python"},
                                "result": True,
                            }
                        }
                    },
                },
            },
            "apply2": {
                "process_id": "apply",
                "arguments": {
                    "data": {"from_node": "apply1"},
                    "process": {
                        "process_graph": {
                            "runudf1": {
                                "process_id": "run_udf",
                                "arguments": {"data": {"from_parameter": "x"}, "udf": udf2, "runtime": "Python"},
                                "result": True,
                            }
                        }
                    },
                },
            },
            "saveresult1": {
                "process_id": "save_result",
                "arguments": {"data": {"from_node": "apply2"}, "format": "GTiff", "options": {}},
                "result": True,
            },
        }
        assert collect_python_udf_dependencies(pg) == {
            UdfRuntimeSpecified(name="Python", version=None): {"numpy", "pandas", "scipy"}
        }

    def test_collect_python_udf_dependencies_from_remote_udp(self, requests_mock):
        udp_url = "https://udphub.test/apply_foo.udp.json"
        udf = textwrap.dedent(
            """
            # /// script
            # dependencies = [
            #     "numpy",
            #     'pandas',
            # ]
            # ///
            def foo(x):
                return x + 1
            """
        )
        udp = {
            "id": "apply_foo",
            "process_graph": {
                "apply1": {
                    "process_id": "apply",
                    "arguments": {
                        "data": {"from_parameter": "data"},
                        "process": {
                            "process_graph": {
                                "runudf1": {
                                    "process_id": "run_udf",
                                    "arguments": {"data": {"from_parameter": "x"}, "udf": udf, "runtime": "Python"},
                                    "result": True,
                                }
                            }
                        },
                    },
                    "result": True,
                }
            },
            "parameters": [
                {"name": "data", "schema": {"type": "object", "subtype": "datacube"}},
            ],
            "returns": {"schema": {"type": "object", "subtype": "datacube"}},
        }
        requests_mock.get(udp_url, json=udp)

        pg = {
            "loadcollection1": {
                "process_id": "load_collection",
                "arguments": {"id": "SENTINEL123"},
            },
            "applyfoo1": {
                "process_id": "apply_foo",
                "namespace": udp_url,
                "arguments": {"data": {"from_node": "loadcollection1"}},
            },
            "saveresult1": {
                "process_id": "save_result",
                "arguments": {"data": {"from_node": "applyfoo1"}, "format": "GTiff", "options": {}},
                "result": True,
            },
        }
        assert collect_python_udf_dependencies(pg) == {
            UdfRuntimeSpecified(name="Python", version=None): {"numpy", "pandas"}
        }

    def test_collect_python_udf_dependencies_direct_and_remote_udp(self, requests_mock):
        udp_url = "https://udphub.test/apply_foo.udp.json"
        udf1 = textwrap.dedent(
            """
            # /// script
            # dependencies = ["numpy", 'pandas']
            # ///
            def foo(x):
                return x + 1
            """
        )
        udf2 = textwrap.dedent(
            """
            # /// script
            # dependencies = ["scipy"]
            # ///
            def bar(x):
                return x * 42
            """
        )
        udp = {
            "id": "apply_foo",
            "process_graph": {
                "apply1": {
                    "process_id": "apply",
                    "arguments": {
                        "data": {"from_parameter": "data"},
                        "process": {
                            "process_graph": {
                                "runudf1": {
                                    "process_id": "run_udf",
                                    "arguments": {"data": {"from_parameter": "x"}, "udf": udf1, "runtime": "Python"},
                                    "result": True,
                                }
                            }
                        },
                    },
                    "result": True,
                }
            },
            "parameters": [
                {"name": "data", "schema": {"type": "object", "subtype": "datacube"}},
            ],
            "returns": {"schema": {"type": "object", "subtype": "datacube"}},
        }
        requests_mock.get(udp_url, json=udp)

        pg = {
            "loadcollection1": {
                "process_id": "load_collection",
                "arguments": {"id": "SENTINEL123"},
            },
            "applyfoo1": {
                "process_id": "apply_foo",
                "namespace": udp_url,
                "arguments": {"data": {"from_node": "loadcollection1"}},
            },
            "apply2": {
                "process_id": "apply",
                "arguments": {
                    "data": {"from_node": "applyfoo1"},
                    "process": {
                        "process_graph": {
                            "runudf1": {
                                "process_id": "run_udf",
                                "arguments": {"data": {"from_parameter": "x"}, "udf": udf2, "runtime": "Python"},
                                "result": True,
                            }
                        }
                    },
                },
            },
            "saveresult1": {
                "process_id": "save_result",
                "arguments": {"data": {"from_node": "apply2"}, "format": "GTiff", "options": {}},
                "result": True,
            },
        }
        assert collect_python_udf_dependencies(pg) == {
            UdfRuntimeSpecified(name="Python", version=None): {"numpy", "pandas", "scipy"}
        }

    def test_collect_python_udf_dependencies_from_remote_udp_resilience(self, requests_mock, caplog):
        caplog.set_level(logging.WARNING)
        udp_url = "https://udphub.test/apply_foo.udp.json"
        requests_mock.get(udp_url, status_code=404, text="nope nope")

        udf2 = textwrap.dedent(
            """
            # /// script
            # dependencies = ["scipy"]
            # ///
            def bar(x):
                return x * 42
            """
        )

        pg = {
            "loadcollection1": {
                "process_id": "load_collection",
                "arguments": {"id": "SENTINEL123"},
            },
            "applyfoo1": {
                "process_id": "apply_foo",
                "namespace": udp_url,
                "arguments": {"data": {"from_node": "loadcollection1"}},
            },
            "apply2": {
                "process_id": "apply",
                "arguments": {
                    "data": {"from_node": "applyfoo1"},
                    "process": {
                        "process_graph": {
                            "runudf1": {
                                "process_id": "run_udf",
                                "arguments": {"data": {"from_parameter": "x"}, "udf": udf2, "runtime": "Python"},
                                "result": True,
                            }
                        }
                    },
                },
            },
            "saveresult1": {
                "process_id": "save_result",
                "arguments": {"data": {"from_node": "apply2"}, "format": "GTiff", "options": {}},
                "result": True,
            },
        }
        assert collect_python_udf_dependencies(pg) == {UdfRuntimeSpecified(name="Python", version=None): {"scipy"}}

        assert caplog.text == dirty_equals.IsStr(
            regex=r".*collect_udf: skipping failure.*https://udphub.test/apply_foo.udp.json.*ProcessNamespaceInvalid.*",
            regex_flags=re.DOTALL,
        )


class TestInstallPythonUdfDependencies:

    def test_install_python_udf_dependencies_basic(self, tmp_path, dummy_pypi, caplog):
        caplog.set_level("DEBUG")
        install_target = tmp_path / "target"
        assert not install_target.exists()
        install_python_udf_dependencies(["mehh"], target=install_target, index=dummy_pypi)
        assert (install_target / "mehh.py").exists()
        assert "Successfully installed mehh-1.2.3" in caplog.text
        timing_records = [r for r in caplog.records if "Installing Python UDF dependencies" in r.message]
        pip_records = [r for r in caplog.records if "pip output:" in r.message]
        assert timing_records and all(r.audience == "developer" for r in timing_records)
        assert pip_records and all(r.audience == "user" for r in pip_records)
        exit_record = next(r for r in caplog.records if "pip install exited with exit code" in r.message)
        assert exit_record.audience == "user"

    @pytest.mark.parametrize("dependency", ["mehh==1.2.3", "mehh>=1.2.3"])
    def test_install_python_udf_dependencies_with_version(self, tmp_path, dummy_pypi, caplog, dependency):
        caplog.set_level("DEBUG")
        install_target = tmp_path / "target"
        assert not install_target.exists()
        install_python_udf_dependencies([dependency], target=install_target, index=dummy_pypi)
        assert (install_target / "mehh.py").exists()
        assert "Successfully installed mehh-1.2.3" in caplog.text

    def test_install_python_udf_dependencies_fail(self, tmp_path, dummy_pypi, caplog):
        caplog.set_level("ERROR")
        install_target = tmp_path / "target"
        with pytest.raises(
            UdfDependencyHandlingFailure, match="pip install of UDF dependencies failed with exit_code=1"
        ):
            install_python_udf_dependencies(["nope-nope"], target=install_target, index=dummy_pypi)
        assert "ERROR: Could not find a version that satisfies the requirement nope-nope" in caplog.text
        diagnostic = next(r for r in caplog.records if "Could not find a version that satisfies" in r.message)
        assert diagnostic.audience == "user"

    @pytest.mark.parametrize(
        "message, expected_level",
        [
            ("ERROR: Invalid requirement: 'bad!'", logging.ERROR),
            ("ERROR: No matching distribution found for missing-package", logging.ERROR),
            ("ERROR: Cannot install a and b because these package versions have conflicting dependencies.", logging.ERROR),
            ("ERROR: ResolutionImpossible: for help visit https://pip.pypa.io/", logging.ERROR),
            ("ERROR: Could not install packages due to an OSError: Permission denied", logging.ERROR),
            ("WARNING: Retrying due to a connection timeout", logging.DEBUG),
        ],
    )
    def test_pip_output_audience(self, tmp_path, monkeypatch, caplog, message, expected_level):
        import io
        from unittest.mock import Mock

        process = Mock(stdin=io.StringIO(), stdout=io.StringIO(message + "\n"))
        process.wait.return_value = 1
        monkeypatch.setattr(udf_module.subprocess, "Popen", lambda **kwargs: process)
        caplog.set_level(logging.DEBUG)
        with pytest.raises(UdfDependencyHandlingFailure):
            install_python_udf_dependencies(["package"], target=tmp_path)
        record = next(r for r in caplog.records if "pip output:" in r.message)
        assert record.audience == "user"
        assert record.levelno == expected_level

    def test_invalid_udf_dependency_metadata_is_user_facing(self, caplog):
        udf = "# /// script\n# dependencies = [\n# ///\n"
        graph = {
            "udf": {
                "process_id": "run_udf",
                "arguments": {"udf": udf, "runtime": "Python"},
                "result": True,
            }
        }
        with pytest.raises(ValueError):
            collect_python_udf_dependencies(graph)
        record = next(r for r in caplog.records if "Invalid Python UDF dependency metadata" in r.message)
        assert record.audience == "user"

    def test_runtime_dependency_metadata_is_user_facing(self, caplog):
        udf = "# /// script\n# dependencies = [\n# ///\n"
        with pytest.raises(ValueError):
            run_udf_code(code=udf, data=UdfData(), require_executor_context=False)
        record = next(r for r in caplog.records if "Invalid Python UDF dependency metadata" in r.message)
        assert record.audience == "user"

    def test_package_python_udf_dependencies_zip_basic(self, tmp_path, dummy_pypi, caplog):
        target = tmp_path / "udf-deps.zip"

        assert not target.exists()
        actual = build_python_udf_dependencies_archive(dependencies=["mehh"], target=target, index=dummy_pypi)
        assert actual == target
        assert target.exists()

        with zipfile.ZipFile(target, "r") as zf:
            assert "mehh.py" in zf.namelist()

        assert re.search(r"Copying .*/archive\.zip \(\d+ bytes\) to .*/udf-deps\.zip", caplog.text)
        records = [
            r
            for r in caplog.records
            if "Archiving Python UDF dependencies" in r.message or "Copying UDF dep archive" in r.message
        ]
        assert records
        assert all(r.audience == "developer" for r in records)

    @pytest.mark.parametrize("format", ["tar", "gztar"])
    def test_package_python_udf_dependencies_tar_basic(self, tmp_path, dummy_pypi, caplog, format):
        target = tmp_path / "udf-deps.tar"

        assert not target.exists()
        actual = build_python_udf_dependencies_archive(
            dependencies=["mehh"], target=target, format=format, index=dummy_pypi
        )
        assert actual == target
        assert target.exists()

        with tarfile.open(target, "r") as tf:
            assert "./mehh.py" in tf.getnames()

        assert re.search(r"Copying .*/archive\.[.a-z]+ \(\d+ bytes\) to .*/udf-deps\.tar", caplog.text)

    def test_python_udf_dependency_context_from_archive(
        self, tmp_path, dummy_pypi, caplog, unload_dummy_packages, monkeypatch
    ):
        monkeypatch.chdir(tmp_path)
        archive_path = tmp_path / "udf-deps.zip"

        build_python_udf_dependencies_archive(dependencies=["mehh"], target=archive_path, index=dummy_pypi)

        with pytest.raises(ImportError, match="No module named 'mehh'"):
            import mehh

        original_path = sys.path[:]
        with python_udf_dependency_context_from_archive(archive=archive_path) as deps:
            import mehh

            mehh_path = Path(mehh.__file__)
            assert mehh_path.exists()
            assert str(deps) in sys.path

        assert mehh_path.exists()
        assert sys.path == original_path
        with python_udf_dependency_context_from_archive(archive=archive_path) as reused:
            assert reused == deps
        assert sys.path == original_path

    def test_run_udf_code_with_deps_from_archive(
        self, tmp_path, dummy_pypi, monkeypatch, caplog, unload_dummy_packages
    ):
        """Test automatic unpacking of UDF deps from archive, when using `run_udf_code`."""
        monkeypatch.chdir(tmp_path)
        udf_code = textwrap.dedent(
            """
            # /// script
            # dependencies = [
            #     "mehh",
            # ]
            # ///

            from openeo.udf import UdfData, StructuredData
            import mehh

            def apply_udf_data(data: UdfData):
                xs = data.get_structured_data_list()[0].data
                data.set_structured_data_list([
                    StructuredData({
                        "x squared": [x*x for x in xs],
                        "mehh.__file__": mehh.__file__,
                    }),
                ])
            """
        )

        # Create dependency archive
        udf_archive = tmp_path / "udf-depz.zip"
        build_python_udf_dependencies_archive(dependencies=["mehh"], target=udf_archive, format="zip", index=dummy_pypi)

        # Note that we just test with `run_udf_code` in driver (with require_executor_context=False),
        # as monkeypatching of os.environ in the executors would be challenging,
        # and quite a bit of overkill for testing this feature.
        with gps_config_overrides(udf_dependencies_install_mode=UDF_DEPENDENCIES_INSTALL_MODE.ZIP):
            monkeypatch.setenv("UDF_PYTHON_DEPENDENCIES_ARCHIVE_PATH", str(udf_archive))
            caplog.set_level(logging.INFO, logger="openeogeotrellis.udf.dependency_cache")
            data = UdfData(structured_data_list=[StructuredData([1, 2, 3, 4, 5])])
            result = run_udf_code(code=udf_code, data=data, require_executor_context=False)
            data2 = UdfData(structured_data_list=[StructuredData([1, 2, 3, 4, 5])])
            result2 = run_udf_code(code=udf_code, data=data2, require_executor_context=False)

        data = result.get_structured_data_list()[0].data
        assert data["x squared"] == [1, 4, 9, 16, 25]

        # The cached files remain available, but are no longer on the Python path.
        mehh_path = Path(data["mehh.__file__"])
        assert mehh_path.exists()
        assert str(mehh_path.parent) not in sys.path
        assert result2.get_structured_data_list()[0].data["mehh.__file__"] == str(mehh_path)
        operational = [
            record
            for record in caplog.records
            if "Extracting Python UDF dependencies" in record.message or "run_udf with " in record.message
        ]
        assert operational
        assert all(record.audience == "developer" for record in operational)
        assert (
            sum(
                "Extracting Python UDF dependencies" in record.message and ": start " in record.message
                for record in caplog.records
            )
            == 1
        )

    def test_run_udf_on_vector_data_cube_with_logging(self, tmp_path):
        custom_message = "custom_message" + str(datetime.now())
        udf = f"""
from openeo.udf import UdfData
import logging
def apply_udf_data(data: UdfData):
    logging.warn({custom_message!r})
    return data
"""

        run_job(
            {
                "process_graph": {
                    "runudf1": {
                        "process_id": "run_udf",
                        "arguments": {"data": [1, 2, 3], "runtime": "Python", "udf": udf},
                        "result": True,
                    }
                }
            },
            output_file=tmp_path / "out",
            metadata_file=tmp_path / JOB_METADATA_FILENAME,
            api_version="2.0.0",
            job_dir=tmp_path,
            dependencies=[],
        )
        log_file = get_logging_config()["handlers"][LOG_HANDLER_FILE_JSON]["filename"]
        assert custom_message in log_file.read_text()
