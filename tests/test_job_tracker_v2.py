import contextlib
import datetime as dt
import json
import logging
import re
import sys
import textwrap
import time
from dataclasses import dataclass
from typing import Dict, List, Optional, Union
from unittest import mock

import kubernetes
import pytest
import requests_mock
from openeo.util import rfc3339
from openeo_driver.testing import DictSubSet
from openeo_driver.utils import generate_unique_id

from openeogeotrellis.config import get_backend_config
from openeogeotrellis.integrations.kubernetes import K8S_SPARK_APP_STATE, k8s_job_name
from openeogeotrellis.integrations.prometheus import Prometheus
from openeogeotrellis.integrations.yarn import YARN_FINAL_STATUS, YARN_STATE
from openeogeotrellis.job_costs_calculator import CostsDetails
from openeogeotrellis.job_registry import InMemoryJobRegistry
from openeogeotrellis.job_tracker_v2 import (
    AppNotFound,
    CliApp,
    JobCostsCalculator,
    JobTracker,
    K8sStatusGetter,
    YarnAppReportParseException,
    YarnStatusGetter,
)
from openeogeotrellis.testing import gps_config_overrides
from openeogeotrellis.utils import json_write

# TODO: move YARN related mocks to openeogeotrellis.testing


@dataclass
class YarnAppInfo:
    """Dummy YARN app metadata."""

    app_id: str
    user_id: str = "johndoe"
    queue: str = "default"
    start_time: int = 0
    finish_time: int = 0
    progress: int = 0
    state: str = YARN_STATE.SUBMITTED
    final_state: str = YARN_FINAL_STATUS.UNDEFINED
    memory_seconds: int = 1234
    vcore_seconds: int = 32
    diagnostics: str = ""

    def set_state(self, state: str, final_state: str) -> "YarnAppInfo":
        self.state = state
        self.final_state = final_state
        return self

    def set_submitted(self):
        return self.set_state(YARN_STATE.SUBMITTED, YARN_FINAL_STATUS.UNDEFINED)

    def set_accepted(self):
        return self.set_state(YARN_STATE.ACCEPTED, YARN_FINAL_STATUS.UNDEFINED)

    def set_running(self):
        if not self.start_time:
            self.start_time = int(1000 * time.time())
        return self.set_state(YARN_STATE.RUNNING, YARN_FINAL_STATUS.UNDEFINED)

    def set_finished(self, final_state: str = YARN_FINAL_STATUS.SUCCEEDED):
        assert final_state in {YARN_FINAL_STATUS.SUCCEEDED, YARN_FINAL_STATUS.FAILED}
        self.set_finish_time()
        # TODO: what is the meaning actually of state=FINISHED + final-state=FAILED?
        return self.set_state(YARN_STATE.FINISHED, final_state)

    def set_finish_time(self, force: bool = False):
        if not self.finish_time or force:
            self.finish_time = int(1000 * time.time())

    def set_failed(self):
        self.set_finish_time()
        return self.set_state(YARN_STATE.FAILED, YARN_FINAL_STATUS.FAILED)

    def set_killed(self):
        self.set_finish_time()
        return self.set_state(YARN_STATE.KILLED, YARN_FINAL_STATUS.KILLED)

    def set_launch_failed(self):
        """Simulate that yarn launch failed to launch the application.

        Often the cause is that the container could not be launched / could not be found.
        The 'diagnostics' field in the response should contain more information about what went wrong.
        """
        self.diagnostics = textwrap.dedent(
            f"""
            Application {self.app_id} failed 1 times (global limit =2; local limit is =1) due to AM Container for appattempt_1670152552564_21143_000001 exited with  exitCode: 7
            Failing this attempt.Diagnostics: [2022-12-14 10:27:49.976]Exception from container-launch.
            Container id: container_e5070_1670152552564_21143_01_000001
            Exit code: 7
            Exception message: Launch container failed
            Shell error output: Unable to find image 'test-repository/test-image:1234' locally
            docker: Error response from daemon: <some error response here, left it out>
            See 'docker run --help'.
            """
        )
        return self.set_failed()

    def status_rest_response(self) -> dict:
        return fake_yarn_rest_response_json(
            app_id=self.app_id,
            user=self.user_id,
            state=self.state,
            final_status=self.final_state,
            queue=self.queue,
            progress=self.progress,
            started_time=self.start_time,
            finished_time=self.finish_time,
            memory_seconds=self.memory_seconds,
            vcore_seconds=self.vcore_seconds,
            diagnostics=self.diagnostics,
        )


def fake_yarn_rest_response_json(
    app_id: str,
    user: str = "jenkins",
    state: str = "FINISHED",
    final_status: str = "SUCCEEDED",
    queue: str = "default",
    progress: int = 0.0,
    started_time: int = 0,
    finished_time: int = 0,
    memory_seconds: int = 0,
    vcore_seconds: int = 0,
    diagnostics: str = "",
):
    """Helper function to create JSON for YARN REST responses in mocks."""
    return {
        "app": {
            "id": app_id,
            "user": user,
            "name": "openEO batch_None_j-a697fe72ef44449e9c5b7e11f0c2b89a_user a1a40dc638599c56313417ac216e814b8ff5eb124b896569360abe95b8b9cb28@egi.eu",
            "queue": queue,
            "state": state,
            "finalStatus": final_status,
            "progress": progress,
            "trackingUI": "History",
            "trackingUrl": "https://openeo.test",
            "diagnostics": diagnostics,
            "clusterId": 1674538064532,
            "applicationType": "SPARK",
            "applicationTags": "openeo",
            "priority": 0,
            "startedTime": started_time,
            "finishedTime": finished_time,
            "elapsedTime": 299033,
            "amContainerLogs": "https://openeo.test/somewhere",
            "amHostHttpAddress": "fake.test:11111",
            "amRPCAddress": "fake.test:22222",
            "masterNodeId": "fake.test:33333",
            "allocatedMB": -1,
            "allocatedVCores": -1,
            "reservedMB": -1,
            "reservedVCores": -1,
            "runningContainers": -1,
            "memorySeconds": memory_seconds,
            "vcoreSeconds": vcore_seconds,
            "queueUsagePercentage": 0.0,
            "clusterUsagePercentage": 0.0,
            "resourceSecondsMap": {
                "entry": {
                    "key": "memory-mb",
                    "value": f'"{memory_seconds}"',  # In the yarn response this is a string, not an int.
                },
                "entry": {
                    "key": "vcores",
                    "value": f'"{vcore_seconds}"',  # In the yarn response this is a string, not an int.
                },
            },
            "preemptedResourceMB": 0,
            "preemptedResourceVCores": 0,
            "numNonAMContainerPreempted": 0,
            "numAMContainerPreempted": 0,
            "preemptedMemorySeconds": 0,
            "preemptedVcoreSeconds": 0,
            "preemptedResourceSecondsMap": {},
            "logAggregationStatus": "TIME_OUT",
            "unmanagedApplication": False,
            "amNodeLabelExpression": "",
            "timeouts": {
                "timeout": [
                    {
                        "type": "LIFETIME",
                        "expiryTime": "UNLIMITED",
                        "remainingTimeInSeconds": -1,
                    }
                ]
            },
        }
    }

class YarnMock:
    """YARN cluster mock"""

    def __init__(self):
        self.apps: Dict[str, YarnAppInfo] = {}
        self.corrupt_app_ids = set()

        # Simulates app IDs for which yarn could not launch a container.
        self.failed_yarn_launch_app_ids = set()

    def submit(self, app_id: Optional[str] = None, **kwargs) -> YarnAppInfo:
        """Create a new (dummy) YARN app"""
        if app_id is None:
            app_id = generate_unique_id(prefix="app")
        self.apps[app_id] = app = YarnAppInfo(app_id=app_id, **kwargs)
        return app

    @contextlib.contextmanager
    def patch(self):
        with requests_mock.Mocker() as requests_mocker:
            # Mock the requests to the REST API of YARN. The configuration tells us what the base URL is.
            # To direct the request to a fake URL, mock the environment variable YARN_REST_API_BASE_URL.
            base_url = get_backend_config().yarn_rest_api_base_url
            url_matcher = re.compile(f"{base_url}/ws/v1/cluster/apps/")

            def response_call_back(request, context):
                context.status_code = 200
                app_id = str(request.url).split("/")[-1]
                if app_id in self.corrupt_app_ids:
                    return f'"C0rRup7! {app_id}"'
                elif app_id in self.apps:
                    return json.dumps(self.apps[app_id].status_rest_response())
                elif app_id in self.failed_yarn_launch_app_ids:
                    return json.dumps(self.apps[app_id].status_rest_response())
                else:
                    context.status_code = 404
                    return json.dumps(
                        {
                            "RemoteException": {
                                "exception": "BadRequestException",
                                "message": f"java.lang.IllegalArgumentException: Invalid ApplicationId: {app_id}",
                                "javaClassName": "org.apache.hadoop.yarn.webapp.BadRequestException",
                            }
                        }
                    )

            requests_mocker.get(
                url_matcher,
                text=response_call_back,
            )

            yield

@dataclass
class KubernetesAppInfo:
    """Dummy Kubernetes app metadata."""

    app_id: str
    state: str = K8S_SPARK_APP_STATE.NEW
    start_time: Union[str, None] = None
    finish_time: Union[str, None] = None
    etl_source_id_override: Optional[str] = None

    def set_state(self, state: str):
        self.state = state

    def set_submitted(self):
        if not self.start_time:
            self.start_time = rfc3339.now_utc()
        self.state = K8S_SPARK_APP_STATE.SUBMITTED

    def set_running(self):
        self.state = K8S_SPARK_APP_STATE.RUNNING

    def set_completed(self):
        self.set_finish_time()
        self.state = K8S_SPARK_APP_STATE.COMPLETED

    def set_failed(self):
        self.set_finish_time()
        self.state = K8S_SPARK_APP_STATE.FAILED

    def set_finish_time(self, force: bool = False):
        if not self.finish_time or force:
            self.finish_time = rfc3339.now_utc()


class KubernetesMock:
    """Kubernetes cluster mock."""

    def __init__(self):
        self.apps: Dict[str, KubernetesAppInfo] = {}
        self.corrupt_app_ids = set()

    def get_namespaced_custom_object(self, name: str, **kwargs) -> dict:
        if name in self.corrupt_app_ids:
            raise kubernetes.client.exceptions.ApiException(
                status=500, reason="Internal Server Error"
            )
        if name not in self.apps:
            raise kubernetes.client.exceptions.ApiException(
                status=404, reason="Not Found"
            )
        app = self.apps[name]
        if app.state == K8S_SPARK_APP_STATE.NEW:
            # TODO: is this the actual behavior for "new" apps: no "status" in response?
            return {}
        return {
            "status": {
                "applicationState": {"state": app.state},
                "lastSubmissionAttemptTime": app.start_time,
                "terminationTime": app.finish_time,
            },
            "metadata": {
                "labels": {"etl_source_id_override": app.etl_source_id_override} if app.etl_source_id_override else {},
            }
        }

    def submit(
        self, app_id: str, state: str = K8S_SPARK_APP_STATE.SUBMITTED, **kwargs
    ) -> KubernetesAppInfo:
        """Create a new (dummy) Kubernetes app"""
        assert app_id not in self.apps
        self.apps[app_id] = app = KubernetesAppInfo(
            app_id=app_id, state=state, **kwargs
        )
        return app

    def delete_namespaced_custom_object(self, name: str, **kwargs) -> dict:
        if name in self.corrupt_app_ids:
            raise kubernetes.client.exceptions.ApiException(status=500, reason="Internal Server Error")
        if name not in self.apps:
            raise kubernetes.client.exceptions.ApiException(status=404, reason="Not Found")
        del self.apps[name]
        return {"status": "Success"}


@pytest.fixture
def yarn_mock() -> YarnMock:
    yarn = YarnMock()
    with yarn.patch():
        yield yarn



@pytest.fixture
def elastic_job_registry() -> InMemoryJobRegistry:
    # TODO: stop calling this fixture *elastic* job registry?
    return InMemoryJobRegistry()


@pytest.fixture
def job_costs_calculator() -> JobCostsCalculator:
    calculator_mock = mock.Mock(JobCostsCalculator)
    calculator_mock.calculate_costs.return_value = 129.95
    return calculator_mock


DUMMY_PG_1 = {
    "add": {"process_id": "add", "arguments": {"x": 3, "y": 5}, "result": True}
}
DUMMY_PROCESS_1 = {"process_graph": DUMMY_PG_1}
DUMMY_JOB_OPTIONS = {"speed": "fast"}


def _extract_update_statuses_stats(caplog) -> List[dict]:
    return [
        json.loads(msg.split(":", 1)[1])
        for msg in caplog.messages
        if msg.startswith("JobTracker.update_statuses stats:")
    ]


class TestYarnJobTracker:
    @pytest.fixture
    def job_tracker(
        self, elastic_job_registry, batch_job_output_root, job_costs_calculator
    ) -> JobTracker:
        job_tracker = JobTracker(
            app_state_getter=YarnStatusGetter(get_backend_config().yarn_rest_api_base_url),
            principal="john@EXAMPLE.TEST",
            keytab="test/openeo.keytab",
            job_costs_calculator=job_costs_calculator,
            output_root_dir=batch_job_output_root,
            elastic_job_registry=elastic_job_registry,
        )
        return job_tracker

    @pytest.mark.parametrize("job_options", [None, DUMMY_JOB_OPTIONS])
    def test_yarn_zookeeper_basic(
        self,
        yarn_mock,
        job_tracker,
        elastic_job_registry,
        caplog,
        time_machine,
        job_costs_calculator,
        job_options,
    ):
        caplog.set_level(logging.WARNING)
        time_machine.move_to("2022-12-14T12:00:00Z", tick=False)

        # Create openeo batch job (not started yet)
        user_id = "john"
        job_id = "job-123"
        elastic_job_registry.create_job(
            job_id=job_id, user_id=user_id, process=DUMMY_PROCESS_1, job_options=job_options
        )

        # Check initial status in registry
        assert elastic_job_registry.db == {
            "job-123": DictSubSet(
                {
                    "job_id": "job-123",
                    "user_id": "john",
                    "status": "created",
                    "process": DUMMY_PROCESS_1,
                    "created": "2022-12-14T12:00:00Z",
                    "updated": "2022-12-14T12:00:00Z",
                }
            )
        }

        # Start job: submit app to yarn
        time_machine.coordinates.shift(70)
        yarn_app = yarn_mock.submit(app_id="app-123")
        yarn_app.set_submitted()
        elastic_job_registry.set_application_id(job_id=job_id, application_id=yarn_app.app_id)

        # Trigger `update_statuses`
        job_tracker.update_statuses()
        assert elastic_job_registry.db[job_id] == DictSubSet(
            {
                "status": "queued",
                "created": "2022-12-14T12:00:00Z",
                "updated": "2022-12-14T12:01:10Z",
            }
        )

        # Set ACCEPTED in Yarn
        time_machine.coordinates.shift(70)
        yarn_app.set_accepted()
        job_tracker.update_statuses()
        assert elastic_job_registry.db[job_id] == DictSubSet(
            {
                "status": "queued",
                "created": "2022-12-14T12:00:00Z",
                "updated": "2022-12-14T12:02:20Z",
            }
        )

        # Set RUNNING in Yarn
        time_machine.coordinates.shift(70)
        yarn_app.set_running()
        job_tracker.update_statuses()
        assert elastic_job_registry.db[job_id] == DictSubSet(
            {
                "status": "running",
                "created": "2022-12-14T12:00:00Z",
                "updated": "2022-12-14T12:03:30Z",
                "started": "2022-12-14T12:03:30Z",
            }
        )

        # Set FINISHED in Yarn
        time_machine.coordinates.shift(70)
        yarn_app.set_finished()
        json_write(
            path=job_tracker._batch_jobs.get_results_metadata_path(job_id=job_id),
            data={
                "foo": "bar",
                "usage": {"input_pixel": {"unit": "mega-pixel", "value": 1.125}}
            },
        )
        job_tracker.update_statuses()
        assert elastic_job_registry.db[job_id] == DictSubSet(
            {
                "status": "finished",
                "created": "2022-12-14T12:00:00Z",
                "updated": "2022-12-14T12:04:40Z",
                "started": "2022-12-14T12:03:30Z",
                "finished": "2022-12-14T12:04:40Z",
                "usage": {
                    "input_pixel": {"unit": "mega-pixel", "value": 1.125},
                    "cpu": {"unit": "cpu-seconds", "value": 32},
                    "memory": {"unit": "mb-seconds", "value": 1234},
                },
                "input_pixel": 1.125,
                "costs": 129.95
            }
        )

        calculate_costs_calls = job_costs_calculator.calculate_costs.call_args_list
        assert len(calculate_costs_calls) == 1
        (costs_details,), _ = calculate_costs_calls[0]

        assert costs_details == CostsDetails(
            job_id=job_id,
            user_id=user_id,
            execution_id=yarn_app.app_id,
            app_state_etl_api_deprecated="FINISHED",
            job_status="finished",
            area_square_meters=None,
            job_title=None,
            start_time=dt.datetime(2022, 12, 14, 12, 3, 30),
            finish_time=dt.datetime(2022, 12, 14, 12, 4, 40),
            cpu_seconds=32,
            mb_seconds=1234,
            sentinelhub_processing_units=None,
            unique_process_ids=[],
            job_options=job_options,
            additional_credits_cost=None,
        )

        assert caplog.record_tuples == []

    def test_yarn_zookeeper_lost_yarn_app(
        self,
        yarn_mock,
        job_tracker,
        elastic_job_registry,
        caplog,
    ):
        """
        Check that JobTracker.update_statuses() keeps working if there is no YARN app for a given job
        """
        caplog.set_level(logging.WARNING)
        for j in [1, 2, 3]:
            job_id = f"job-{j}"
            user_id = f"user{j}"
            app_id = f"app-{j}"
            elastic_job_registry.create_job(
                job_id=job_id, user_id=user_id, process=DUMMY_PROCESS_1, job_options=DUMMY_JOB_OPTIONS
            )
            elastic_job_registry.set_application_id(job_id=job_id, application_id=app_id)
            # YARN apps 1 and 3 are running but app 2 is lost/missing
            if j != 2:
                yarn_mock.submit(app_id=app_id, state=YARN_STATE.RUNNING)

        # Let job tracker do status updates
        job_tracker.update_statuses()

        assert elastic_job_registry.db == {
            "job-1": DictSubSet(status="running"),
            "job-2": DictSubSet(status="created"),
            "job-3": DictSubSet(status="running"),
        }

        assert caplog.record_tuples == [
            (
                "openeogeotrellis.job_tracker_v2",
                logging.WARNING,
                "App not found: job_id='job-2' application_id='app-2'; "
                "this is not necessarily a problem (https://github.com/eu-cdse/openeo-cdse-infra/issues/147)",
            )
        ]

    def test_yarn_zookeeper_unexpected_yarn_error(
        self,
        yarn_mock,
        job_tracker,
        elastic_job_registry,
        caplog,
    ):
        """
        Check that JobTracker.update_statuses() keeps working if there is unexpected error while checking YARN state.
        """
        caplog.set_level(logging.WARNING)
        for j in [1, 2, 3]:
            elastic_job_registry.create_job(
                job_id=f"job-{j}", user_id=f"user{j}", process=DUMMY_PROCESS_1, job_options=DUMMY_JOB_OPTIONS
            )
            elastic_job_registry.set_application_id(job_id=f"job-{j}", application_id=f"app-{j}")
            # YARN apps 1 and 3 are running but app 2 is corrupt
            if j != 2:
                yarn_mock.submit(app_id=f"app-{j}", state=YARN_STATE.RUNNING)
            else:
                yarn_mock.corrupt_app_ids.add(f"app-{j}")

        # Let job tracker do status updates
        job_tracker.update_statuses()

        assert elastic_job_registry.db == {
            "job-1": DictSubSet(status="running"),
            # job-2 is currently stuck in state "created"
            "job-2": DictSubSet(status="created"),
            "job-3": DictSubSet(status="running"),
        }
        assert caplog.record_tuples == [
            (
                "openeogeotrellis.job_tracker_v2",
                logging.ERROR,
                (
                    "Failed status sync for job_id='job-2': "
                    + "unexpected YarnAppReportParseException: "
                    + "Cannot parse response body: expecting a JSON dict but body contains "
                    + "a value of type <class 'str'>, value='C0rRup7! app-2' Response body='\"C0rRup7! app-2\"'"
                ),
            )
        ]

    def test_yarn_zookeeper_yarn_failed_to_launch_container(
        self,
        yarn_mock,
        job_tracker,
        elastic_job_registry,
        caplog,
        time_machine,
    ):
        caplog.set_level(logging.WARNING)
        time_machine.move_to("2022-12-14T12:00:00Z", tick=False)

        # Create openeo batch job (not started yet)
        user_id = "john"
        job_id = "job-123"
        elastic_job_registry.create_job(
            job_id=job_id, user_id=user_id, process=DUMMY_PROCESS_1, job_options=DUMMY_JOB_OPTIONS
        )

        # Check initial status in registry
        assert elastic_job_registry.db == {
            "job-123": DictSubSet(
                {
                    "job_id": "job-123",
                    "user_id": "john",
                    "status": "created",
                    "process": DUMMY_PROCESS_1,
                    "created": "2022-12-14T12:00:00Z",
                    "updated": "2022-12-14T12:00:00Z",
                }
            )
        }

        # Start job: submit app to yarn
        time_machine.coordinates.shift(70)
        yarn_app = yarn_mock.submit(app_id="app-123")
        # Simulate that the yarn launch failed.
        yarn_app.set_launch_failed()
        elastic_job_registry.set_application_id(job_id=job_id, application_id=yarn_app.app_id)

        # Trigger `update_statuses`
        job_tracker.update_statuses()
        assert elastic_job_registry.db[job_id] == DictSubSet(
            {
                "status": "error",
                "created": "2022-12-14T12:00:00Z",
                "updated": "2022-12-14T12:01:10Z",
                # "application_id": yarn_app.app_id,  # TODO: get this working?
            }
        )

        # When yarn could not launch the application, then we want to see the diagnostics in the logs.
        assert yarn_app.diagnostics in caplog.text

        diagnostics_log_records = [record for record in caplog.records if yarn_app.diagnostics in record.msg]
        assert len(diagnostics_log_records) > 0
        assert all(r.levelname == "ERROR" and r.job_id == "job-123" and r.user_id == "john"
                   for r in diagnostics_log_records)

    def test_yarn_zookeeper_stats(
        self,
        elastic_job_registry,
        yarn_mock,
        job_tracker,
        caplog,
    ):
        """
        Check stats reporting functionality
        """
        caplog.set_level(logging.INFO)
        for j in [1, 2, 3]:
            job_id = f"job-{j}"
            user_id = f"user{j}"
            app_id = f"app-{j}"
            elastic_job_registry.create_job(
                job_id=job_id, user_id=user_id, process=DUMMY_PROCESS_1, job_options=DUMMY_JOB_OPTIONS
            )
            elastic_job_registry.set_application_id(job_id=job_id, application_id=app_id)
            # YARN apps 1 and 3 are running but app 2 is lost/missing
            if j != 2:
                yarn_mock.submit(app_id=app_id, state=YARN_STATE.RUNNING)

        # Let job tracker do status updates
        job_tracker.update_statuses()
        [stats] = _extract_update_statuses_stats(caplog)
        assert stats == {
            "collected jobs": 3,
            "job with previous_status='created'": 3,
            "skip: app not found": 1,
            "get metadata attempt": 3,
            "new metadata": 2,
            "status change": 2,
            "status change 'created' -> 'running'": 2,
        }

        # Do it again
        caplog.clear()
        job_tracker.update_statuses()
        [stats] = _extract_update_statuses_stats(caplog)
        assert stats == {
            "collected jobs": 3,
            "job with previous_status='created'": 1,
            "job with previous_status='running'": 2,
            "skip: app not found": 1,
            "get metadata attempt": 3,
            "new metadata": 2,
            "status same": 2,
            "status same 'running'": 2,
        }

    def test_yarn_app_not_found_with_infra_id(
        self,
        elastic_job_registry,
        yarn_mock,
        job_tracker,
        caplog,
    ):
        """With `infra_id`: only list own jobs, and set status to error (with error log) when app is not found."""
        caplog.set_level(logging.INFO)
        for job_id, infra_id in [("job-1", "infra-a"), ("job-2", "infra-b")]:
            elastic_job_registry.create_job(
                job_id=job_id, user_id="john", process=DUMMY_PROCESS_1, job_options=DUMMY_JOB_OPTIONS
            )
            elastic_job_registry.set_application_id(job_id=job_id, application_id=f"app-{job_id}")
            elastic_job_registry.set_status(job_id=job_id, status="running", infra_id=infra_id)

        with gps_config_overrides(infra_id="infra-a"):
            job_tracker.update_statuses()

        assert elastic_job_registry.db["job-1"]["status"] == "error"
        assert elastic_job_registry.db["job-1"]["finished"]
        # Other infra's job is untouched
        assert elastic_job_registry.db["job-2"]["status"] == "running"
        [stats] = _extract_update_statuses_stats(caplog)
        assert stats["collected jobs"] == 1
        assert stats["app not found: set error"] == 1
        assert any(r.levelname == "ERROR" and "App not found" in r.getMessage() for r in caplog.records)
        assert not any(r.levelname == "WARNING" and "App not found" in r.getMessage() for r in caplog.records)

    @pytest.mark.parametrize(["remembered", "expected_status"], [(True, "running"), (False, "error")])
    def test_app_not_found_recently_transitioned(self, elastic_job_registry, job_tracker, remembered, expected_status):
        """Stale EJR (job still 'running') and app gone: don't set error if job recently transitioned."""
        elastic_job_registry.create_job(
            job_id="job-1", user_id="john", process=DUMMY_PROCESS_1, job_options=DUMMY_JOB_OPTIONS
        )
        elastic_job_registry.set_application_id(job_id="job-1", application_id="app-job-1")
        elastic_job_registry.set_status(job_id="job-1", status="running", infra_id="infra-a")
        job_tracker._app_state_getter = mock.Mock()
        job_tracker._app_state_getter.get_job_metadata.side_effect = AppNotFound()
        if remembered:
            job_tracker._remember_transition("job-1")

        with gps_config_overrides(infra_id="infra-a"):
            job_tracker.update_statuses()

        assert elastic_job_registry.db["job-1"]["status"] == expected_status

    def test_recently_transitioned_expires(self, job_tracker):
        job_tracker._final_status_grace_period = 0
        job_tracker._remember_transition("job-1")
        assert not job_tracker._is_recently_transitioned("job-1")

    @pytest.mark.parametrize("job_options", [None, DUMMY_JOB_OPTIONS])
    @pytest.mark.parametrize(
        ["yarn_state", "yarn_final_state", "expected_etl_state", "expected_job_status"],
        [
            (YARN_STATE.FINISHED, YARN_FINAL_STATUS.SUCCEEDED, "FINISHED", "finished"),
            (
                YARN_STATE.FINISHED,
                YARN_FINAL_STATUS.FAILED,
                "FINISHED",  # TODO #565 should be "etl state" "FAILED"
                "error",
            ),
            (
                YARN_STATE.FINISHED,
                YARN_FINAL_STATUS.KILLED,
                "FINISHED",  # TODO #565 should be "etl state" "KILLED"?
                "canceled",
            ),
            (YARN_STATE.KILLED, YARN_FINAL_STATUS.KILLED, "KILLED", "canceled"),
            (YARN_STATE.FAILED, YARN_FINAL_STATUS.FAILED, "FAILED", "error"),
        ],
    )
    def test_yarn_zookeeper_job_cost(
        self,
        yarn_mock,
        job_tracker,
        elastic_job_registry,
        caplog,
        time_machine,
        job_costs_calculator,
        job_options,
        yarn_state,
        yarn_final_state,
        expected_etl_state,
        expected_job_status,
    ):
        caplog.set_level(logging.WARNING)
        time_machine.move_to("2022-12-14T12:00:00Z", tick=False)

        # Create openeo batch job (not started yet)
        user_id = "john"
        job_id = "job-123"
        elastic_job_registry.create_job(
            job_id=job_id, user_id=user_id, process=DUMMY_PROCESS_1, job_options=job_options
        )

        # Start job: submit app to YARN and set running
        time_machine.coordinates.shift(70)
        yarn_app = yarn_mock.submit(app_id="app-123")
        elastic_job_registry.set_application_id(job_id=job_id, application_id=yarn_app.app_id)
        yarn_app.set_running()
        job_tracker.update_statuses()

        # Set end state in YARN
        time_machine.coordinates.shift(70)
        yarn_app.set_state(yarn_state, yarn_final_state)
        yarn_app.set_finish_time()
        json_write(
            path=job_tracker._batch_jobs.get_results_metadata_path(job_id=job_id),
            data={"foo": "bar", "usage": {"input_pixel": {"unit": "mega-pixel", "value": 1.125}}},
        )
        job_tracker.update_statuses()

        calculate_costs_calls = job_costs_calculator.calculate_costs.call_args_list
        assert len(calculate_costs_calls) == 1
        (costs_details,), _ = calculate_costs_calls[0]

        assert costs_details == CostsDetails(
            job_id=job_id,
            user_id=user_id,
            execution_id=yarn_app.app_id,
            app_state_etl_api_deprecated=expected_etl_state,
            job_status=expected_job_status,
            area_square_meters=None,
            job_title=None,
            start_time=dt.datetime(2022, 12, 14, 12, 1, 10),
            finish_time=dt.datetime(2022, 12, 14, 12, 2, 20),
            cpu_seconds=32,
            mb_seconds=1234,
            sentinelhub_processing_units=None,
            unique_process_ids=[],
            job_options=job_options,
        )

        assert caplog.record_tuples == []


class TestYarnStatusGetter:
    def test_parse_application_response_basic(self):
        response = fake_yarn_rest_response_json(
            app_id="application_1671092799310_26739",
            state="FINISHED",
            final_status="SUCCEEDED",
            started_time=1673021672793,
            finished_time=1673021943245,
            memory_seconds=5116996,
            vcore_seconds=2265,
        )

        job_metadata = YarnStatusGetter.parse_application_response(data=response, job_id="j-abc123", user_id="johndoe")
        assert job_metadata.status == "finished"
        assert job_metadata.start_time == dt.datetime(2023, 1, 6, 16, 14, 32, 793000)
        assert job_metadata.finish_time == dt.datetime(2023, 1, 6, 16, 19, 3, 245000)
        assert job_metadata.usage.cpu_seconds == 2265
        assert job_metadata.usage.mb_seconds == 5116996

    def test_parse_application_response_running(self):
        response = fake_yarn_rest_response_json(
            app_id="application_1671092799310_26739",
            state="RUNNING",
            final_status="UNDEFINED",
            started_time=1673021672793,
            finished_time=0,
            progress=50.0,
            memory_seconds=96183879,
            vcore_seconds=46964,
            diagnostics="",
        )

        job_metadata = YarnStatusGetter.parse_application_response(data=response, job_id="j-abc123", user_id="johndoe")
        assert job_metadata.status == "running"
        assert job_metadata.start_time == dt.datetime(2023, 1, 6, 16, 14, 32, 793000)
        assert job_metadata.finish_time is None
        assert job_metadata.usage.cpu_seconds == 46964
        assert job_metadata.usage.mb_seconds == 96183879

    def test_parse_application_response_empty(self):
        with pytest.raises(YarnAppReportParseException):
            YarnStatusGetter.parse_application_response(data={}, job_id="j-abc123", user_id="johndoe")

    def test_response_is_not_valid_json(self, requests_mock):
        status_getter = YarnStatusGetter(get_backend_config().yarn_rest_api_base_url)
        app_id = "app_123"
        app_url = status_getter.get_application_url(app_id)
        m_get = requests_mock.get(
            app_url, text="Bad response, not valid JSON without quotes"
        )

        with pytest.raises(json.JSONDecodeError):
            status_getter.get_job_metadata(None, None, app_id=app_id)

        assert m_get.called

    def test_response_is_not_dict(self, requests_mock):
        status_getter = YarnStatusGetter(get_backend_config().yarn_rest_api_base_url)
        app_id = "app_123"
        app_url = status_getter.get_application_url(app_id)
        m_get = requests_mock.get(
            app_url, text='"Bad response: is JSON but not a dict"'
        )

        with pytest.raises(YarnAppReportParseException):
            status_getter.get_job_metadata(None, None, app_id=app_id)

        assert m_get.called


class TestK8sJobTracker:
    @pytest.fixture
    def k8s_mock(self) -> KubernetesMock:
        return KubernetesMock()

    @pytest.fixture
    def prometheus_mock(self):
        prometheus_mock = mock.Mock()
        prometheus_mock.endpoint = "https://prometheus.test/api/v1"
        prometheus_mock.get_cpu_usage.return_value = 2.34 * 3600
        prometheus_mock.get_billable_cpu_requested.return_value = prometheus_mock.get_cpu_usage.return_value
        prometheus_mock.get_network_received_usage.return_value = 370841160371254.75
        prometheus_mock.get_memory_usage.return_value = 5.678 * 1024 * 1024 * 3600
        prometheus_mock.get_billable_memory_requested.return_value = prometheus_mock.get_memory_usage.return_value
        prometheus_mock.get_memory_requested.return_value = 7.0 * 3600
        prometheus_mock.get_max_executor_memory_usage.return_value = 3.5

        return prometheus_mock

    @pytest.fixture
    def job_tracker(
        self,
        elastic_job_registry,
        batch_job_output_root,
        k8s_mock,
        prometheus_mock,
        job_costs_calculator
    ) -> JobTracker:
        job_tracker = JobTracker(
            app_state_getter=K8sStatusGetter(k8s_mock, prometheus_mock),
            principal="john@EXAMPLE.TEST",
            keytab="test/openeo.keytab",
            job_costs_calculator=job_costs_calculator,
            output_root_dir=batch_job_output_root,
            elastic_job_registry=elastic_job_registry,
        )
        return job_tracker

    @pytest.mark.parametrize("job_options", [None, DUMMY_JOB_OPTIONS])
    @pytest.mark.parametrize("etl_source_id_override", [None, "overridden"])
    def test_k8s_zookeeper_basic(
        self,
        job_tracker,
        elastic_job_registry,
        caplog,
        time_machine,
        k8s_mock,
        job_costs_calculator,
        job_options,
        etl_source_id_override,
    ):
        caplog.set_level(logging.WARNING)
        time_machine.move_to("2022-12-14T12:00:00Z", tick=False)

        user_id = "john"
        job_id = "job-123"
        elastic_job_registry.create_job(
            job_id=job_id, user_id=user_id, process=DUMMY_PROCESS_1, job_options=job_options
        )

        # Check initial status in registry
        assert elastic_job_registry.db == {
            "job-123": DictSubSet(
                {
                    "job_id": "job-123",
                    "user_id": "john",
                    "status": "created",
                    "process": DUMMY_PROCESS_1,
                    "created": "2022-12-14T12:00:00Z",
                    "updated": "2022-12-14T12:00:00Z",
                }
            )
        }

        # Submit Kubernetes app
        time_machine.coordinates.shift(70)
        app_id = k8s_job_name()
        kube_app = k8s_mock.submit(app_id=app_id, etl_source_id_override=etl_source_id_override)
        kube_app.set_submitted()
        elastic_job_registry.set_application_id(
            job_id=job_id, application_id=app_id
        )

        # Trigger `update_statuses`
        job_tracker.update_statuses()
        assert elastic_job_registry.db[job_id] == DictSubSet(
            {
                "status": "queued",
                "created": "2022-12-14T12:00:00Z",
                "updated": "2022-12-14T12:01:10Z",
            }
        )

        # Set RUNNING IN Kubernetes
        time_machine.coordinates.shift(70)
        kube_app.set_running()
        job_tracker.update_statuses()
        assert elastic_job_registry.db[job_id] == DictSubSet(
            {
                "status": "running",
                "created": "2022-12-14T12:00:00Z",
                "updated": "2022-12-14T12:02:20Z",
                "started": "2022-12-14T12:01:10Z",
            }
        )

        # Set COMPLETED IN Kubernetes
        time_machine.coordinates.shift(70)
        kube_app.set_completed()
        json_write(
            path=job_tracker._batch_jobs.get_results_metadata_path(job_id=job_id),
            data={
                "foo": "bar",
                "usage": {"input_pixel": {"unit": "mega-pixel", "value": 1.125},
                          "sentinelhub": {"unit": "sentinelhub_processing_unit", "value": 1.25},}
            },
        )
        job_tracker.update_statuses()
        assert elastic_job_registry.db[job_id] == DictSubSet(
            {
                "status": "finished",
                "created": "2022-12-14T12:00:00Z",
                "updated": "2022-12-14T12:03:30Z",
                "started": "2022-12-14T12:01:10Z",
                "finished": "2022-12-14T12:03:30Z",
                "usage": {
                    "input_pixel": {"unit": "mega-pixel", "value": 1.125},
                    "max_executor_memory": {"unit": "gb", "value": 3.5},
                    "cpu": {"unit": "cpu-seconds", "value": pytest.approx(2.34 * 3600, rel=0.001)},
                    "memory": {"unit": "mb-seconds", "value": pytest.approx(5.678 * 3600, rel=0.001)},
                    'memory_requested': {'unit': 'mb-seconds', 'value': pytest.approx(7.0 * 3600, rel=0.001)},
                    "network_received": {"unit": "b", "value": pytest.approx(370841160371254.75, rel=0.001)},
                    "sentinelhub": {"unit": "sentinelhub_processing_unit", "value": 1.25},
                },
                "costs": 129.95
            }
        )

        calculate_costs_calls = job_costs_calculator.calculate_costs.call_args_list
        assert len(calculate_costs_calls) == 1
        (costs_details,), _ = calculate_costs_calls[0]

        assert costs_details == CostsDetails(
            job_id=job_id,
            user_id=user_id,
            execution_id=kube_app.app_id,
            app_state_etl_api_deprecated="FINISHED",
            job_status="finished",
            area_square_meters=None,
            job_title=None,
            start_time=dt.datetime(2022, 12, 14, 12, 1, 10),
            finish_time=dt.datetime(2022, 12, 14, 12, 3, 30),
            cpu_seconds=pytest.approx(2.34 * 3600, rel=0.001),
            mb_seconds=pytest.approx(5.678 * 3600, rel=0.001),
            sentinelhub_processing_units=1.25,
            unique_process_ids=[],
            job_options=job_options,
            etl_source_id=etl_source_id_override,
        )

        assert caplog.record_tuples == []

    def test_k8s_zookeeper_new_app(
        self,
        job_tracker,
        elastic_job_registry,
        caplog,
        time_machine,
        k8s_mock,
    ):
        caplog.set_level(logging.WARNING)
        time_machine.move_to("2022-12-14T12:00:00Z", tick=False)
        # TODO: avoid setting private property
        job_tracker._kube_mode = True

        user_id = "john"
        job_id = "job-123"
        elastic_job_registry.create_job(
            job_id=job_id, user_id=user_id, process=DUMMY_PROCESS_1, job_options=DUMMY_JOB_OPTIONS
        )

        # Submit Kubernetes app
        time_machine.coordinates.shift(70)
        app_id = k8s_job_name()
        kube_app = k8s_mock.submit(app_id=app_id, state=K8S_SPARK_APP_STATE.NEW)
        elastic_job_registry.set_application_id(
            job_id=job_id, application_id=app_id
        )

        # Trigger `update_statuses`
        job_tracker.update_statuses()
        assert elastic_job_registry.db[job_id] == DictSubSet(
            {
                "status": "queued",
                "created": "2022-12-14T12:00:00Z",
                "updated": "2022-12-14T12:01:10Z",
            }
        )
        assert caplog.record_tuples == [
            (
                "openeogeotrellis.job_tracker_v2",
                logging.WARNING,
                "No K8s app status found, assuming new app",
            )
        ]

    def test_k8s_zookeeper_lost_app(
        self,
        job_tracker,
        elastic_job_registry,
        caplog,
        time_machine,
        k8s_mock,
    ):
        """
        Check that JobTracker.update_statuses() keeps working if there is no K8s app for a given job
        """
        caplog.set_level(logging.WARNING)

        app_ids = {}

        for j in [1, 2, 3]:
            job_id = f"job-{j}"
            user_id = f"user{j}"
            app_ids[j] = app_id = k8s_job_name()

            elastic_job_registry.create_job(
                job_id=job_id, user_id=user_id, process=DUMMY_PROCESS_1, job_options=DUMMY_JOB_OPTIONS
            )
            elastic_job_registry.set_application_id(job_id=job_id, application_id=app_id)
            # K8s apps 1 and 3 are running but app 2 is lost/missing
            if j != 2:
                k8s_mock.submit(app_id=app_id, state=YARN_STATE.RUNNING)

        # Let job tracker do status updates
        job_tracker.update_statuses()

        assert elastic_job_registry.db == {
            "job-1": DictSubSet(status="running"),
            "job-2": DictSubSet(status="created"),
            "job-3": DictSubSet(status="running"),
        }

        assert caplog.record_tuples == [
            (
                "openeogeotrellis.job_tracker_v2",
                logging.WARNING,
                f"App not found: job_id='job-2' application_id='{app_ids[2]}'; "
                f"this is not necessarily a problem (https://github.com/eu-cdse/openeo-cdse-infra/issues/147)",
            )
        ]

    def test_k8s_zookeeper_unexpected_k8s_error(
        self,
        job_tracker,
        elastic_job_registry,
        caplog,
        time_machine,
        k8s_mock,
    ):
        """
        Check that JobTracker.update_statuses() keeps working if there is no K8s app for a given job
        """
        caplog.set_level(logging.WARNING)

        for j in [1, 2, 3]:
            job_id = f"job-{j}"
            user_id = f"user{j}"
            app_id = k8s_job_name()

            elastic_job_registry.create_job(
                job_id=job_id, user_id=user_id, process=DUMMY_PROCESS_1, job_options=DUMMY_JOB_OPTIONS
            )
            elastic_job_registry.set_application_id(job_id=job_id, application_id=app_id)
            # K8s apps 1 and 3 are running but app 2 is lost/missing
            if j != 2:
                k8s_mock.submit(app_id=app_id, state=YARN_STATE.RUNNING)
            else:
                k8s_mock.corrupt_app_ids.add(app_id)

        # Let job tracker do status updates
        job_tracker.update_statuses()

        assert elastic_job_registry.db == {
            "job-1": DictSubSet(status="running"),
            # job-2 is currently stuck in state "created"
            "job-2": DictSubSet(status="created"),
            "job-3": DictSubSet(status="running"),
        }

        assert caplog.record_tuples == [
            (
                "openeogeotrellis.job_tracker_v2",
                40,
                "Failed status sync for job_id='job-2': unexpected ApiException: (500)\nReason: Internal Server Error\n",
            )
        ]

    @pytest.mark.parametrize("job_options", [None, DUMMY_JOB_OPTIONS])
    @pytest.mark.parametrize(
        ["k8s_app_state", "expected_etl_state", "expected_job_status"],
        [
            (K8S_SPARK_APP_STATE.COMPLETED, "FINISHED", "finished"),
            (K8S_SPARK_APP_STATE.FAILED, "FAILED", "error"),
            (K8S_SPARK_APP_STATE.SUBMISSION_FAILED, "FAILED", "error"),
            (K8S_SPARK_APP_STATE.FAILING, "FAILED", "error"),
        ],
    )
    @pytest.mark.parametrize("report_usage_sentinelhub_pus", [True, False], ids=["include_shpu", "exclude_shpu"])
    @pytest.mark.parametrize("batch_job_base_fee_credits", [None, 1.23])
    def test_k8s_zookeeper_job_cost(
        self,
        job_tracker,
        elastic_job_registry,
        caplog,
        time_machine,
        k8s_mock,
        job_costs_calculator,
        job_options,
        k8s_app_state,
        expected_etl_state,
        expected_job_status,
        report_usage_sentinelhub_pus,
        batch_job_base_fee_credits,
    ):
        with gps_config_overrides(
            report_usage_sentinelhub_pus=report_usage_sentinelhub_pus,
            batch_job_base_fee_credits=batch_job_base_fee_credits,
        ):
            caplog.set_level(logging.WARNING)
            time_machine.move_to("2022-12-14T12:00:00Z", tick=False)

            user_id = "john"
            job_id = "job-123"
            elastic_job_registry.create_job(
                job_id=job_id, user_id=user_id, process=DUMMY_PROCESS_1, job_options=job_options
            )

            # Submit Kubernetes app and set running
            time_machine.coordinates.shift(70)
            app_id = k8s_job_name()
            kube_app = k8s_mock.submit(app_id=app_id)
            elastic_job_registry.set_application_id(job_id=job_id, application_id=app_id)
            kube_app.set_submitted()
            kube_app.set_running()
            job_tracker.update_statuses()

            # Set COMPLETED IN Kubernetes
            time_machine.coordinates.shift(70)
            kube_app.set_state(k8s_app_state)
            kube_app.set_finish_time()
            json_write(
                path=job_tracker._batch_jobs.get_results_metadata_path(job_id=job_id),
                data={
                    "usage": {
                        "input_pixel": {"unit": "mega-pixel", "value": 1.125},
                        "sentinelhub": {"unit": "sentinelhub_processing_unit", "value": 1.25},
                    }
                },
            )
            job_tracker.update_statuses()

            calculate_costs_calls = job_costs_calculator.calculate_costs.call_args_list
            assert len(calculate_costs_calls) == 1
            (costs_details,), _ = calculate_costs_calls[0]

            assert costs_details == CostsDetails(
                job_id=job_id,
                user_id=user_id,
                execution_id=kube_app.app_id,
                app_state_etl_api_deprecated=expected_etl_state,
                job_status=expected_job_status,
                area_square_meters=None,
                job_title=None,
                start_time=dt.datetime(2022, 12, 14, 12, 1, 10),
                finish_time=dt.datetime(2022, 12, 14, 12, 2, 20),
                cpu_seconds=pytest.approx(2.34 * 3600, rel=0.001),
                mb_seconds=pytest.approx(5.678 * 3600, rel=0.001),
                sentinelhub_processing_units=1.25 if report_usage_sentinelhub_pus else None,
                additional_credits_cost=batch_job_base_fee_credits,
                unique_process_ids=[],
                job_options=job_options,
            )

            assert caplog.record_tuples == []

    @pytest.mark.parametrize(
        "results_metadata_uri_present",
        [False, True],
        ids=[
            "results_metadata_uri missing",  # old web app writer does not write results_metadata_uri yet so patch
            "results_metadata_uri present",  # new web app driver wrote results_metadata_uri so no need to patch
        ],
    )
    def test_k8s_no_zookeeper(
        self,
        k8s_mock,
        prometheus_mock,
        job_costs_calculator,
        batch_job_output_root,
        elastic_job_registry,
        caplog,
        time_machine,
        mock_s3_bucket,
        results_metadata_uri_present,
    ):
        job_tracker = JobTracker(
            app_state_getter=K8sStatusGetter(k8s_mock, prometheus_mock),
            principal="john@EXAMPLE.TEST",
            keytab="test/openeo.keytab",
            job_costs_calculator=job_costs_calculator,
            output_root_dir=batch_job_output_root,
            elastic_job_registry=elastic_job_registry,
        )

        caplog.set_level(logging.WARNING)
        time_machine.move_to("2022-12-14T12:00:00Z", tick=False)

        user_id = "john"
        job_id = "job-123"
        elastic_job_registry.create_job(
            job_id=job_id, user_id=user_id, process=DUMMY_PROCESS_1,
        )

        # Check initial status in registry
        assert elastic_job_registry.db == {
            "job-123": DictSubSet(
                {
                    "job_id": "job-123",
                    "user_id": "john",
                    "status": "created",
                    "process": DUMMY_PROCESS_1,
                    "created": "2022-12-14T12:00:00Z",
                    "updated": "2022-12-14T12:00:00Z",
                }
            )
        }

        # Submit Kubernetes app
        time_machine.coordinates.shift(70)
        app_id = k8s_job_name()
        kube_app = k8s_mock.submit(app_id=app_id)
        kube_app.set_submitted()
        elastic_job_registry.set_application_id(job_id=job_id, application_id=app_id)
        results_metadata_key = "path/to/results_metadata.json"
        if results_metadata_uri_present:
            results_metadata_uri = f"s3://{mock_s3_bucket.name}/{results_metadata_key}"
            # avoid WARNING log about not being able to retrieve results metadata from object storage
            mock_s3_bucket.put_object(Key=results_metadata_key, Body="{}")
            elastic_job_registry.set_results_metadata_uri(
                job_id,
                results_metadata_uri=results_metadata_uri,
            )

        # Trigger `update_statuses`
        job_tracker.update_statuses()
        assert elastic_job_registry.db[job_id] == DictSubSet(
            {
                "status": "queued",
                "created": "2022-12-14T12:00:00Z",
                "updated": "2022-12-14T12:01:10Z",
            }
        )

        # Set RUNNING IN Kubernetes
        time_machine.coordinates.shift(70)
        kube_app.set_running()
        job_tracker.update_statuses()
        assert elastic_job_registry.db[job_id] == DictSubSet(
            {
                "status": "running",
                "created": "2022-12-14T12:00:00Z",
                "updated": "2022-12-14T12:02:20Z",
                "started": "2022-12-14T12:01:10Z",
            }
        )

        # Set COMPLETED IN Kubernetes
        time_machine.coordinates.shift(70)
        kube_app.set_completed()
        metadata_path = job_tracker._batch_jobs.get_results_metadata_path(job_id=job_id)

        new_result_metadata = {
            "foo": "bar",
            "usage": {"input_pixel": {"unit": "mega-pixel", "value": 1.125},
                      "sentinelhub": {"unit": "sentinelhub_processing_unit", "value": 1.25},
                      },
            "b0rked": [24, ["a", {"b": [float('nan'), None]}], {"c": [float('inf'), 1.23]}],
        }
        if results_metadata_uri_present:
            mock_s3_bucket.put_object(Key=results_metadata_key, Body=json.dumps(new_result_metadata))
        else:
            json_write(
                path=metadata_path,
                data=new_result_metadata
            )
        job_tracker.update_statuses()
        assert elastic_job_registry.db[job_id] == DictSubSet(
            {
                "status": "finished",
                "created": "2022-12-14T12:00:00Z",
                "updated": "2022-12-14T12:03:30Z",
                "started": "2022-12-14T12:01:10Z",
                "finished": "2022-12-14T12:03:30Z",
                "usage": {
                    "input_pixel": {"unit": "mega-pixel", "value": 1.125},
                    "cpu": {"unit": "cpu-seconds", "value": pytest.approx(2.34 * 3600, rel=0.001)},
                    "memory": {"unit": "mb-seconds", "value": pytest.approx(5.678 * 3600, rel=0.001)},
                    "memory_requested": {'unit': 'mb-seconds', 'value': pytest.approx(7.0 * 3600, rel=0.001)},
                    "network_received": {"unit": "b", "value": pytest.approx(370841160371254.75, rel=0.001)},
                    "sentinelhub": {"unit": "sentinelhub_processing_unit", "value": 1.25},
                    "max_executor_memory": {"unit": "gb", "value": 3.5},
                },
                "costs": 129.95,
            }
        )

        if results_metadata_uri_present:
            assert not elastic_job_registry.db[job_id].get("results_metadata")
        else:
            assert elastic_job_registry.db[job_id]["results_metadata"] == {
                "foo": "bar",
                "usage": {
                    "input_pixel": {"unit": "mega-pixel", "value": 1.125},
                    "sentinelhub": {"unit": "sentinelhub_processing_unit", "value": 1.25},
                },
                "b0rked": [24, ["a", {"b": ["nan", None]}], {"c": ["inf", 1.23]}],
            }

        json.dumps(elastic_job_registry.db[job_id], allow_nan=False)

        assert caplog.record_tuples == []

    def _run_until_final_status(
        self, job_tracker, elastic_job_registry, k8s_mock, time_machine, *, final_state: str
    ) -> str:
        """Helper: bring a job all the way to a final state and sync statuses. Returns the app id."""
        time_machine.move_to("2022-12-14T12:00:00Z", tick=False)

        job_id = "job-123"
        elastic_job_registry.create_job(job_id=job_id, user_id="john", process=DUMMY_PROCESS_1)

        time_machine.coordinates.shift(70)
        app_id = k8s_job_name()
        kube_app = k8s_mock.submit(app_id=app_id)
        elastic_job_registry.set_application_id(job_id=job_id, application_id=app_id)
        kube_app.set_submitted()
        kube_app.set_running()
        job_tracker.update_statuses()

        time_machine.coordinates.shift(70)
        kube_app.set_state(final_state)
        kube_app.set_finish_time()
        json_write(
            path=job_tracker._batch_jobs.get_results_metadata_path(job_id=job_id),
            data={"usage": {"input_pixel": {"unit": "mega-pixel", "value": 1.125}}},
        )
        job_tracker.update_statuses()
        return app_id

    def test_cleanup_k8s_app_on_finished(self, job_tracker, elastic_job_registry, caplog, time_machine, k8s_mock):
        """By default a successfully finished app is immediately cleaned up from the cluster."""
        caplog.set_level(logging.WARNING)

        app_id = self._run_until_final_status(
            job_tracker,
            elastic_job_registry,
            k8s_mock,
            time_machine,
            final_state=K8S_SPARK_APP_STATE.COMPLETED,
        )

        # App is gone from the cluster ...
        assert app_id not in k8s_mock.apps
        # ... but status and usage were persisted first.
        assert elastic_job_registry.db["job-123"] == DictSubSet(
            {
                "status": "finished",
                "started": "2022-12-14T12:01:10Z",
                "finished": "2022-12-14T12:02:20Z",
                "usage": DictSubSet({"input_pixel": {"unit": "mega-pixel", "value": 1.125}}),
                "costs": 129.95,
            }
        )
        assert caplog.record_tuples == []

    @pytest.mark.parametrize("cleanup_statuses", [[], ["error"]])
    def test_cleanup_k8s_app_skipped_for_other_statuses(
        self, job_tracker, elastic_job_registry, caplog, time_machine, k8s_mock, cleanup_statuses
    ):
        """Cleanup is skipped when the job status is not in `job_tracker_cleanup_openeo_statuses`."""
        caplog.set_level(logging.WARNING)

        with gps_config_overrides(job_tracker_cleanup_openeo_statuses=cleanup_statuses):
            app_id = self._run_until_final_status(
                job_tracker,
                elastic_job_registry,
                k8s_mock,
                time_machine,
                final_state=K8S_SPARK_APP_STATE.COMPLETED,
            )

        assert app_id in k8s_mock.apps
        assert elastic_job_registry.db["job-123"] == DictSubSet(status="finished")
        assert caplog.record_tuples == []

    def test_cleanup_k8s_app_on_error_when_configured(
        self, job_tracker, elastic_job_registry, caplog, time_machine, k8s_mock
    ):
        """Failed apps are retained by default, but can be cleaned up through config."""
        caplog.set_level(logging.WARNING)

        # Default config: failed app is retained (e.g. to allow post-mortem inspection).
        app_id = self._run_until_final_status(
            job_tracker,
            elastic_job_registry,
            k8s_mock,
            time_machine,
            final_state=K8S_SPARK_APP_STATE.FAILED,
        )
        assert app_id in k8s_mock.apps
        assert elastic_job_registry.db["job-123"] == DictSubSet(status="error")

        # Opt in to cleaning up failed apps too.
        elastic_job_registry.db.clear()
        with gps_config_overrides(job_tracker_cleanup_openeo_statuses=["finished", "error"]):
            app_id = self._run_until_final_status(
                job_tracker,
                elastic_job_registry,
                k8s_mock,
                time_machine,
                final_state=K8S_SPARK_APP_STATE.FAILED,
            )
        assert app_id not in k8s_mock.apps
        assert elastic_job_registry.db["job-123"] == DictSubSet(status="error")

    def test_cleanup_k8s_app_failure_does_not_break_status_sync(
        self, job_tracker, elastic_job_registry, caplog, time_machine, k8s_mock
    ):
        """An unexpected failure while cleaning up must not invalidate the successful status update."""
        caplog.set_level(logging.INFO)

        with mock.patch.object(
            k8s_mock,
            "delete_namespaced_custom_object",
            side_effect=kubernetes.client.exceptions.ApiException(status=500, reason="Internal Server Error"),
        ):
            app_id = self._run_until_final_status(
                job_tracker,
                elastic_job_registry,
                k8s_mock,
                time_machine,
                final_state=K8S_SPARK_APP_STATE.COMPLETED,
            )

        # Status and usage are still properly recorded ...
        assert elastic_job_registry.db["job-123"] == DictSubSet(
            {
                "status": "finished",
                "finished": "2022-12-14T12:02:20Z",
                "costs": 129.95,
            }
        )
        # ... the app is just left behind, with a warning.
        assert app_id in k8s_mock.apps
        warnings = [r.message for r in caplog.records if r.levelno >= logging.WARNING]
        assert any(f"Failed to clean up app {app_id}" in m for m in warnings)

        # And it is not counted as a failed sync.
        stats = _extract_update_statuses_stats(caplog)[-1]
        assert stats["app cleanup failed"] == 1
        assert "app cleanup" not in stats
        assert "failed sync" not in stats

    def test_cleanup_k8s_app_already_gone(self, job_tracker, elastic_job_registry, caplog, time_machine, k8s_mock):
        """An app that is already gone (e.g. through the Spark operator TTL) is not an error."""
        caplog.set_level(logging.WARNING)

        def delete_and_forget(name: str, **kwargs):
            k8s_mock.apps.pop(name, None)
            raise kubernetes.client.exceptions.ApiException(status=404, reason="Not Found")

        with mock.patch.object(k8s_mock, "delete_namespaced_custom_object", side_effect=delete_and_forget):
            app_id = self._run_until_final_status(
                job_tracker,
                elastic_job_registry,
                k8s_mock,
                time_machine,
                final_state=K8S_SPARK_APP_STATE.COMPLETED,
            )

        assert app_id not in k8s_mock.apps
        assert elastic_job_registry.db["job-123"] == DictSubSet(status="finished")
        assert caplog.record_tuples == []


class TestK8sStatusGetter:
    @pytest.mark.parametrize(
        ["error_message", "expected_diagnostic"],
        [
            ("driver OOMKilled", "went out of memory"),
            ("Application failed due to invalid input", "Final application error message"),
        ],
    )
    def test_application_failure_diagnostics_are_user_facing(self, caplog, error_message, expected_diagnostic):
        caplog.set_level(logging.ERROR)

        prometheus_mock = mock.Mock(Prometheus)
        prometheus_mock.endpoint = "https://prometheus.test/api/v1"
        k8s_mock = mock.Mock()
        k8s_mock.get_namespaced_custom_object.return_value = {
            "status": {
                "applicationState": {
                    "state": K8S_SPARK_APP_STATE.FAILED,
                    "errorMessage": error_message,
                },
                "lastSubmissionAttemptTime": rfc3339.now_utc(),
                "terminationTime": rfc3339.now_utc(),
            }
        }

        K8sStatusGetter(k8s_mock, prometheus_mock).get_job_metadata(
            job_id="job-123", user_id="john", app_id=k8s_job_name()
        )

        [record] = [r for r in caplog.records if expected_diagnostic in r.getMessage()]
        assert record.audience == "user"

    def test_cpu_and_memory_usage_not_in_prometheus(self, caplog):
        caplog.set_level(logging.WARNING)

        prometheus_mock = mock.Mock(Prometheus)
        prometheus_mock.get_cpu_usage.return_value = None
        prometheus_mock.get_billable_cpu_requested.return_value = None
        prometheus_mock.get_memory_usage.return_value = 0.0
        prometheus_mock.get_billable_memory_requested.return_value = 0.0
        prometheus_mock.endpoint = "https://prometheus.test/api/v1"

        k8s_mock = mock.Mock()
        k8s_mock.get_namespaced_custom_object.return_value = {
            "status": {
                "applicationState": {"state": K8S_SPARK_APP_STATE.COMPLETED},
                "lastSubmissionAttemptTime": rfc3339.now_utc(),
                "terminationTime": rfc3339.now_utc(),
            }
        }

        k8s_status_getter = K8sStatusGetter(k8s_mock, prometheus_mock)

        user_id = "john"
        job_id = "job-123"
        app_id = k8s_job_name()
        job_metadata = k8s_status_getter.get_job_metadata(job_id=job_id, user_id=user_id, app_id=app_id)

        assert (
                   "openeogeotrellis.job_tracker_v2",
                   logging.WARNING,
                   f"App {app_id} took 0.0s but no CPU or memory usage was recorded: "
                   f"cpu_seconds=None and byte_seconds=0.0",
               ) in caplog.record_tuples

        assert job_metadata.usage.cpu_seconds == 1.5 * 3600
        assert job_metadata.usage.mb_seconds == 3 * 3600 * 1024

    @pytest.mark.parametrize(
        ["billable_cpu", "billable_memory", "expected_cpu_seconds", "expected_mb_seconds"],
        [
            # Nothing recorded: both estimated from requested resources:
            # driver: 0.5 cores, 2g + 1g; 2 executors: 1 core, 4g + 512m + 256m (pyspark) each; 40s
            (0.0, 0.0, (0.5 + 2 * 1) * 40, (3 * 1024 + 2 * (4 * 1024 + 512 + 256)) * 40),
            (None, None, (0.5 + 2 * 1) * 40, (3 * 1024 + 2 * (4 * 1024 + 512 + 256)) * 40),
            # Only memory missing: keep recorded CPU
            (12.0, 0.0, 12.0, (3 * 1024 + 2 * (4 * 1024 + 512 + 256)) * 40),
        ],
    )
    def test_usage_not_in_prometheus_estimated_from_requests(
        self, billable_cpu, billable_memory, expected_cpu_seconds, expected_mb_seconds
    ):
        prometheus_mock = mock.Mock(Prometheus)
        prometheus_mock.get_cpu_usage.return_value = billable_cpu
        prometheus_mock.get_billable_cpu_requested.return_value = billable_cpu
        prometheus_mock.get_memory_usage.return_value = billable_memory
        prometheus_mock.get_billable_memory_requested.return_value = billable_memory
        prometheus_mock.endpoint = "https://prometheus.test/api/v1"

        app_id = k8s_job_name()
        k8s_mock = mock.Mock()
        k8s_mock.get_namespaced_custom_object.return_value = {
            "spec": {
                "driver": {"cores": 1, "coreRequest": "500m", "memory": "2g", "memoryOverhead": "1g"},
                "executor": {"cores": 1, "memory": "4096m", "memoryOverhead": "512m"},
                "sparkConf": {"spark.executor.pyspark.memory": f"{256 * 1024 * 1024}b"},
            },
            "status": {
                "applicationState": {"state": K8S_SPARK_APP_STATE.COMPLETED},
                "executorState": {f"{app_id}-exec-1": "COMPLETED", f"{app_id}-exec-2": "COMPLETED"},
                "lastSubmissionAttemptTime": "2026-11-30T12:37:25Z",
                "terminationTime": "2026-11-30T12:38:05Z",
            },
        }

        job_metadata = K8sStatusGetter(k8s_mock, prometheus_mock).get_job_metadata(
            job_id="job-123", user_id="john", app_id=app_id
        )

        assert job_metadata.usage.cpu_seconds == pytest.approx(expected_cpu_seconds)
        assert job_metadata.usage.mb_seconds == pytest.approx(expected_mb_seconds)

    def test_usage_not_in_prometheus_estimated_from_requests_driver_only(self):
        prometheus_mock = mock.Mock(Prometheus)
        prometheus_mock.get_cpu_usage.return_value = 0.0
        prometheus_mock.get_billable_cpu_requested.return_value = 0.0
        prometheus_mock.get_memory_usage.return_value = 0.0
        prometheus_mock.get_billable_memory_requested.return_value = 0.0
        prometheus_mock.endpoint = "https://prometheus.test/api/v1"

        k8s_mock = mock.Mock()
        k8s_mock.get_namespaced_custom_object.return_value = {
            "spec": {
                "driver": {"cores": 2, "memory": "1g", "memoryOverhead": "1g"},
                "executor": {"cores": 4, "memory": "8g"},
            },
            "status": {
                "applicationState": {"state": K8S_SPARK_APP_STATE.COMPLETED},
                "lastSubmissionAttemptTime": "2026-11-30T12:37:25Z",
                "terminationTime": "2026-11-30T12:37:35Z",
            },
        }

        job_metadata = K8sStatusGetter(k8s_mock, prometheus_mock).get_job_metadata(
            job_id="job-123", user_id="john", app_id=k8s_job_name()
        )

        assert job_metadata.usage.cpu_seconds == pytest.approx(2 * 10)
        assert job_metadata.usage.mb_seconds == pytest.approx(2 * 1024 * 10)

    def test_usage_not_in_prometheus_invalid_requests_uses_defaults(self, caplog):
        prometheus_mock = mock.Mock(Prometheus)
        prometheus_mock.get_cpu_usage.return_value = 0.0
        prometheus_mock.get_billable_cpu_requested.return_value = 0.0
        prometheus_mock.get_memory_usage.return_value = 0.0
        prometheus_mock.get_billable_memory_requested.return_value = 0.0
        prometheus_mock.endpoint = "https://prometheus.test/api/v1"

        k8s_mock = mock.Mock()
        k8s_mock.get_namespaced_custom_object.return_value = {
            "spec": {"driver": {"cores": 1, "memory": "lots"}},
            "status": {
                "applicationState": {"state": K8S_SPARK_APP_STATE.COMPLETED},
                "lastSubmissionAttemptTime": "2026-11-30T12:37:25Z",
                "terminationTime": "2026-11-30T12:37:35Z",
            },
        }

        job_metadata = K8sStatusGetter(k8s_mock, prometheus_mock).get_job_metadata(
            job_id="job-123", user_id="john", app_id=k8s_job_name()
        )

        assert job_metadata.usage.cpu_seconds == 1.5 * 3600
        assert job_metadata.usage.mb_seconds == 3 * 3600 * 1024
        assert "Failed to estimate requested resources from SparkApplication" in caplog.text


class TestCliApp:
    def test_run_basic_help(self, pytester):
        command = [sys.executable, "-m", "openeogeotrellis.job_tracker_v2", "-h"]
        run_result = pytester.run(*command)
        assert run_result.ret == 0
        assert "JobTracker" in run_result.stdout.str()
        assert "--app-cluster" in run_result.stdout.str()
        assert "--run-id" in run_result.stdout.str()
        assert "--daemon" in run_result.stdout.str()
        assert run_result.errlines == []

    def test_one_shot_by_default(self):
        with mock.patch("openeogeotrellis.job_tracker_v2.kube_client"), mock.patch(
            "openeogeotrellis.job_tracker_v2.JobTracker"
        ) as JobTrackerMock, mock.patch("openeogeotrellis.job_tracker_daemon.JobTrackerDaemon") as DaemonMock:
            CliApp().main(args=["--app-cluster", "k8s", "--basic-logging"])
        JobTrackerMock.return_value.update_statuses.assert_called_once_with(fail_fast=False)
        DaemonMock.assert_not_called()

    @pytest.mark.parametrize(
        ["extra_args", "expect_watcher"],
        [
            ([], True),
            (["--no-daemon-watch-k8s"], False),
        ],
    )
    def test_daemon_mode(self, extra_args, expect_watcher, tmp_path):
        with mock.patch("openeogeotrellis.job_tracker_v2.kube_client"), mock.patch(
            "openeogeotrellis.job_tracker_v2.JobTracker"
        ) as JobTrackerMock, mock.patch(
            "openeogeotrellis.job_tracker_daemon.JobTrackerDaemon"
        ) as DaemonMock, mock.patch(
            "openeogeotrellis.job_tracker_daemon.SparkApplicationWatcher"
        ) as WatcherMock:
            CliApp().main(
                args=[
                    "--app-cluster",
                    "k8s",
                    "--basic-logging",
                    "--daemon",
                    "--daemon-scan-interval",
                    "30",
                    "--heartbeat-file",
                    str(tmp_path / "hb"),
                    "--metrics-port",
                    "9123",
                ]
                + extra_args
            )
        JobTrackerMock.return_value.update_statuses.assert_not_called()
        DaemonMock.assert_called_once_with(
            job_tracker=JobTrackerMock.return_value,
            watcher=WatcherMock.return_value if expect_watcher else None,
            scan_interval=30,
            heartbeat_file=str(tmp_path / "hb"),
            metrics_port=9123,
            fail_fast=False,
        )
        DaemonMock.return_value.run.assert_called_once_with()

    def test_run_basic_fail(self, pytester):
        command = [sys.executable, "-m", "openeogeotrellis.job_tracker_v2", "--foobar"]
        run_result = pytester.run(*command)
        assert run_result.ret == pytest.ExitCode.INTERRUPTED
        assert run_result.outlines == []
        assert "unrecognized arguments: --foobar" in run_result.stderr.str()

    def test_run_rotating_log(self, pytester, tmp_path):
        rotating_log = tmp_path / "tracker.log"
        assert not rotating_log.exists()
        command = [
            sys.executable,
            "-m",
            "openeogeotrellis.job_tracker_v2",
            "--app-cluster",
            "broken-dummy",
            "--rotating-log",
            str(rotating_log),
            "--run-id",
            "run Forrest run",
        ]
        run_result = pytester.run(*command)
        assert run_result.ret == 1
        assert rotating_log.exists()
        # Some basic checks that we got logs in JSON Lines format
        logs = [n for n in rotating_log.read_text().split("\n") if n.strip()]
        assert len(logs) > 5
        for log in logs:
            log = json.loads(log)
            assert {"levelname", "name", "message", "run_id"}.issubset(log.keys())
            assert log["run_id"] == "run Forrest run"

    @pytest.mark.parametrize("run_id", [None, "run Forrest run"])
    def test_run_id(self, pytester, run_id):
        command = [
            sys.executable,
            "-m",
            "openeogeotrellis.job_tracker_v2",
            "--app-cluster",
            "broken-dummy",
        ]

        if run_id:
            command.extend([
                "--run-id",
                "run Forrest run",
            ])

        run_result = pytester.run(*command)
        assert run_result.ret == 1

        logs = run_result.errlines
        for log in logs:
            log = json.loads(log)
            assert log.get("run_id") == run_id
