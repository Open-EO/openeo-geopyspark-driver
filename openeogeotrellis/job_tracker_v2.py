"""
V2 implementation of JobTracker
"""
# TODO: when stable enough: eliminate original implementation and get rid of "v2"?

import abc
import argparse
import collections
import datetime as dt
import logging
import os
import time
from pathlib import Path
from typing import Any, List, NamedTuple, Optional, Tuple, Union

import requests

from openeo_driver.utils import smart_bool
from openeogeotrellis.config import get_backend_config
from openeogeotrellis.integrations.prometheus import Prometheus

# We only need requests_gssapi for Yarn, which uses Kerberos authentication.
try:
    import requests_gssapi
except ImportError:
    requests_gssapi = None

from openeo.util import TimingLogger, repr_truncate, Rfc3339, url_join, deep_get
from openeo_driver.jobregistry import JOB_STATUS, ElasticJobRegistry, EjrApiResponseError
from openeo_driver.util.date_math import now_utc
from openeo_driver.util.http import requests_with_retry
from openeo_driver.util.logging import (
    setup_logging,
    LOG_HANDLER_STDERR_BASIC,
    LOG_HANDLER_STDERR_JSON,
    GlobalExtraLoggingFilter,
)
from openeogeotrellis.util.audience_logging import AUDIENCE_USER, get_logging_config
import openeo_driver.utils

from openeogeotrellis.backend import GpsBatchJobs, get_elastic_job_registry
from openeogeotrellis.configparams import ConfigParams
from openeogeotrellis.integrations.kubernetes import (
    K8S_SPARK_APP_STATE,
    k8s_state_to_openeo_job_status,
    kube_client,
)
from openeogeotrellis.integrations.etl_api import ETL_API_STATE
from openeogeotrellis.integrations.yarn import yarn_state_to_openeo_job_status, YARN_STATE
from openeogeotrellis.job_costs_calculator import (
    JobCostsCalculator,
    CostsDetails,
    DynamicEtlApiJobCostCalculator,
    NoJobCostsCalculator,
)
from openeogeotrellis.job_registry import DoubleJobRegistry
from openeogeotrellis.job_results.util import to_jsonable
from openeogeotrellis.util.byteunit import ByteUnit, byte_string_as
from openeogeotrellis.utils import StatsReporter, dict_merge_recursive

# Note: hardcoded logger name as this script is executed directly which kills the usefulness of `__name__`.
_log = logging.getLogger("openeogeotrellis.job_tracker_v2")

#: openEO job statuses that are considered final (no further tracking necessary)
FINAL_JOB_STATUSES = frozenset({JOB_STATUS.FINISHED, JOB_STATUS.ERROR, JOB_STATUS.CANCELED})


class _Usage(NamedTuple):
    cpu_seconds: Optional[float] = None
    mb_seconds: Optional[float] = None
    network_receive_bytes: Optional[float] = None
    max_executor_gigabytes: Optional[float] = None
    memory_requested: Optional[float] = None

    def to_dict(self) -> dict:
        result = {}

        if self.cpu_seconds:
            result["cpu"] = {"value": self.cpu_seconds, "unit": "cpu-seconds"}
        if self.mb_seconds:
            result["memory"] = {"value": self.mb_seconds, "unit": "mb-seconds"}
        if self.memory_requested:
            result["memory_requested"] = {"value": self.memory_requested, "unit": "mb-seconds"}
        if self.network_receive_bytes:
            result["network_received"] = {"value": self.network_receive_bytes, "unit": "b"}
        if self.max_executor_gigabytes:
            result["max_executor_memory"] = {"value": self.max_executor_gigabytes, "unit": "gb"}

        return result


class _JobMetadata(NamedTuple):
    """Simple container for openEO batch job oriented metadata"""

    # Job state, implementation-specific
    app_state: str

    # Job status, following the openEO API spec (see `openeo_driver.jobregistry.JOB_STATUS`)
    status: str

    # Resource usage stats
    usage: _Usage

    # UTC datetime (or None if not started yet)
    start_time: Optional[dt.datetime] = None

    # UTC datetime (or None if not finished yet)
    finish_time: Optional[dt.datetime] = None

    # allows overriding the ETL source ID for this job (i.e. when set as a label on the K8s application)
    etl_source_id_override: Optional[str] = None


class JobMetadataGetterInterface(metaclass=abc.ABCMeta):
    """
    Interface for implementations that interact with some kind of
    task/app orchestration/management component
    to get a job's status metadata (state, start/finish times, resource usage stats, ...)
    For example: YARN ("yarn applications -status ..."), Kubernetes, ...
    """

    @abc.abstractmethod
    def get_job_metadata(self, job_id: str, user_id: str, app_id: str) -> _JobMetadata:
        raise NotImplementedError

    def cleanup_app(self, job_id: str, user_id: str, app_id: str) -> None:
        """
        Clean up the app (and the resources it owns) from the orchestration component.

        Only to be called when the job reached a final status and that status
        (and its resource usage) was successfully persisted in the job registry.
        Implementations should not raise: failing cleanup must not break status tracking.
        """
        pass

    @classmethod
    @abc.abstractmethod
    def app_state_to_etl_state(cls, app_state: str) -> str:
        # TODO #610 this is just part of a temporary migration path, to be cleaned up when not necessary anymore
        raise NotImplementedError


class JobTrackerException(Exception):
    pass


class AppNotFound(JobTrackerException):
    """Exception to throw when app can not be found in YARN, Kubernetes, ..."""
    pass


class YarnAppReportParseException(Exception):
    pass


class YarnStatusGetter(JobMetadataGetterInterface):
    """YARN app status getter"""

    def __init__(self, yarn_api_base_url: str, auth: Optional[Any] = None):
        """Constructor for a YarnStatusGetter instance.

        :param yarn_api_base_url:
            The start of the URL for requests to the YARN REST API.
            See also: get_application_url(...)

        :param auth:
            If specified, this is the authentication passed to requests.get(...)
            Defaults to None, and by default no authentication will be used.

            Normally we use Kerberos and then you should pass an instance of
            requests_gssapi.HTTPSPNEGOAuth.

            In general, you could use any authentication that requests.get(auth=auth)
            accepts for its auth parameter, if needed.
            See also: https://requests.readthedocs.io/en/latest/api/#requests.request
        """
        self.yarn_api_base_url = yarn_api_base_url
        self.auth = auth

    def get_application_url(self, application_id: str) -> str:
        """Get the URL to get the application status from the YARN REST API.

        :param application_id: The same app_id expected by get_job_metadata(...)

        :return: The full URL to get the application status from YARN.
        """
        return url_join(
            self.yarn_api_base_url,
            f"/ws/v1/cluster/apps/{application_id}",
        )

    def get_job_metadata(self, job_id: str, user_id: str, app_id: str) -> _JobMetadata:
        url = self.get_application_url(application_id=app_id)
        response = requests.get(url, auth=self.auth)
        if response.status_code == 404:
            raise AppNotFound(response)
        else:
            # Check if there was any other HTTP error status.
            response.raise_for_status()
            # Handle a corrupt response that is not a dict (most likely a string).
            json = response.json()
            if not isinstance(json, dict):
                raise YarnAppReportParseException(
                    "Cannot parse response body: expecting a JSON dict but body contains "
                    + f"a value of type {type(json)}, value={json!r} Response body={response.text!r}"
                )
            return self.parse_application_response(data=json, job_id=job_id, user_id=user_id)

    @staticmethod
    def _ms_epoch_to_date(epoch_millis: int) -> Union[dt.datetime, None]:
        """Parse millisecond timestamp from app report and return as rfc3339 date (or None)"""
        if epoch_millis == 0:
            return None
        return dt.datetime.utcfromtimestamp(epoch_millis / 1000)

    @classmethod
    def parse_application_response(cls, data: dict, job_id: str, user_id: str) -> _JobMetadata:
        """Parse the HTTP response body of the application status request.

        :param data: The data in the HTTP response body, which was in JSON format.
        :param job_id: context for the error log
        :param user_id: context for the error log
        :raises YarnAppReportParseException: When the JSON response can not be parsed properly.
        :return: _JobMetadata containing the info we need about the Job.
        """

        report = data.get("app", {})
        required_keys = ["state", "finalStatus", "startedTime", "finishedTime"]
        missing_keys = [k for k in required_keys if k not in report]
        if missing_keys:
            raise YarnAppReportParseException(
                f"JSON response is missing following required keys: {missing_keys}, json={data}"
            )

        try:
            state = report["state"]
            job_status = yarn_state_to_openeo_job_status(
                state=state, final_state=report["finalStatus"]
            )
            # Log the diagnostics if there was an error.
            # In particular, sometimes YARN can't launch the container and then the
            # field 'diagnostics' provides more info why this failed.
            diagnostics = report.get("diagnostics", None)
            if job_status == JOB_STATUS.ERROR and diagnostics:

                if "timed out" in diagnostics and "Failing the application" in diagnostics:
                    #Example: YARN application status reports error diagnostics: Application application_xxx failed 1 times (global limit =2; local limit is =1) due to ApplicationMaster for attempt appattempt_xxx timed out. Failing the application.
                    _log.error(
                        f"The batch job did not start fast enough and got killed. You may want to simply try again, or contact the openEO service provider to look into your issue.",
                        extra={"job_id": job_id, "user_id": user_id}
                    )
                else:
                    _log.error(
                        f"YARN application status reports error diagnostics: {diagnostics}",
                        extra={"job_id": job_id, "user_id": user_id}
                    )

            start_time = cls._ms_epoch_to_date(report["startedTime"])
            finish_time = cls._ms_epoch_to_date(report["finishedTime"])

            memory_seconds = report.get("memorySeconds")
            vcore_seconds = report.get("vcoreSeconds")
            usage = _Usage(cpu_seconds=vcore_seconds, mb_seconds=memory_seconds)

            return _JobMetadata(
                app_state=state,
                status=job_status,
                start_time=start_time,
                finish_time=finish_time,
                usage=usage,
            )
        except Exception as e:
            raise YarnAppReportParseException() from e

    # TODO #610 this is just part of a temporary migration path, to be cleaned up when not necessary anymore
    _yarn_state_to_etl_api_state = {
        YARN_STATE.ACCEPTED: ETL_API_STATE.ACCEPTED,
        YARN_STATE.RUNNING: ETL_API_STATE.RUNNING,
        YARN_STATE.FINISHED: ETL_API_STATE.FINISHED,
        YARN_STATE.KILLED: ETL_API_STATE.KILLED,
        YARN_STATE.FAILED: ETL_API_STATE.FAILED,
    }

    @classmethod
    def app_state_to_etl_state(cls, app_state: str) -> str:
        # TODO #610 this is just part of a temporary migration path, to be cleaned up when not necessary anymore
        if app_state not in cls._yarn_state_to_etl_api_state:
            _log.warning(f"Unhandled YARN app state mapping: {app_state}")
        return cls._yarn_state_to_etl_api_state.get(app_state, ETL_API_STATE.UNDEFINED)


class K8sException(Exception):
    pass


def _parse_cpu_quantity(value: Union[str, int, float]) -> float:
    """Parse a Kubernetes CPU quantity (e.g. `2`, `"1.5"`, `"500m"`) to a number of cores."""
    if isinstance(value, str) and value.endswith("m"):
        return float(value[:-1]) / 1000
    return float(value)


def _parse_memory_bytes(value: Union[str, int]) -> int:
    """Parse a Spark memory string (e.g. `"4g"`, `"512m"`, bare number = MiB) to bytes."""
    return byte_string_as(str(value), ByteUnit.MiB) * ByteUnit.MiB.multiplier


def _estimate_requested_usage(
    spark_app: Optional[dict], application_duration_s: float
) -> Optional[Tuple[float, float]]:
    """
    Estimate (cpu_seconds, byte_seconds) from the resources requested in a SparkApplication,
    for when no usage was recorded in Prometheus (e.g. very short-lived pods).

    Each pod (driver and every executor in `status.executorState`) is assumed to have requested
    its resources for the whole application duration, which is an upper bound.
    Returns None if the SparkApplication does not contain the necessary resource requests.
    """
    spec = (spark_app or {}).get("spec")
    if not spec:
        return None
    try:

        def pod_requests(role: str) -> Tuple[float, int]:
            pod_spec = spec[role]
            cores = _parse_cpu_quantity(pod_spec.get("coreRequest") or pod_spec.get("cores") or 1)
            memory = _parse_memory_bytes(pod_spec["memory"])
            if pod_spec.get("memoryOverhead"):
                memory += _parse_memory_bytes(pod_spec["memoryOverhead"])
            if role == "executor" and (spec.get("sparkConf") or {}).get("spark.executor.pyspark.memory"):
                memory += _parse_memory_bytes(spec["sparkConf"]["spark.executor.pyspark.memory"])
            return cores, memory

        driver_cores, driver_memory = pod_requests("driver")
        executor_count = len(((spark_app or {}).get("status") or {}).get("executorState") or {})
        executor_cores, executor_memory = pod_requests("executor") if executor_count else (0.0, 0)
    except (KeyError, ValueError, TypeError):
        _log.warning("Failed to estimate requested resources from SparkApplication", exc_info=True)
        return None

    cpu_seconds = (driver_cores + executor_count * executor_cores) * application_duration_s
    byte_seconds = (driver_memory + executor_count * executor_memory) * application_duration_s
    return cpu_seconds, byte_seconds


class K8sStatusGetter(JobMetadataGetterInterface):
    """Kubernetes app status getter"""

    def __init__(self, kubernetes_api, prometheus_api):
        self._kubernetes_api = kubernetes_api
        self._prometheus_api = prometheus_api

    def get_job_metadata(self, job_id: str, user_id: str, app_id: str) -> _JobMetadata:
        # Local import to avoid kubernetes dependency when not necessary
        import kubernetes.client.exceptions
        try:
            metadata = self._kubernetes_api.get_namespaced_custom_object(
                group="sparkoperator.k8s.io",
                version="v1beta2",
                # TODO: this namespace should come from job metadata, not config
                namespace=ConfigParams().pod_namespace,
                plural="sparkapplications",
                name=app_id,
            )
        except kubernetes.client.exceptions.ApiException as e:
            if e.status == 404:
                # TODO: more precise checking that it was indeed the app that was not found (instead of k8s api itself).
                raise AppNotFound() from e
            raise

        # Threshold after which a stuck SUCCEEDING app is treated as COMPLETED
        _SUCCEEDING_STUCK_THRESHOLD = dt.timedelta(hours=1)

        if "status" in metadata:
            app_state = metadata["status"]["applicationState"]["state"]
            if "FAILED" == app_state and "errorMessage" in metadata["status"]["applicationState"]:
                msg = metadata["status"]["applicationState"]["errorMessage"]
                if "driver" in msg and "OOMKilled" in msg:
                    _log.error(
                        "Your batch job main application went out of memory, consider increasing driver-memoryOverhead.",
                        extra={"job_id": job_id, "user_id": user_id, "audience": AUDIENCE_USER}
                    )
                else:
                    _log.error(
                        f"Final application error message: {msg}",
                        extra={"job_id": job_id, "user_id": user_id, "audience": AUDIENCE_USER},
                    )

            datetime_formatter = Rfc3339(propagate_none=True)
            start_time = datetime_formatter.parse_datetime(metadata["status"]["lastSubmissionAttemptTime"])
            finish_time = datetime_formatter.parse_datetime(metadata["status"]["terminationTime"])

            # Detect apps stuck in SUCCEEDING (driver finished but operator never transitioned to COMPLETED).
            # This can happen due to Spark operator bugs.
            now = now_utc().replace(tzinfo=None)
            if (
                app_state == K8S_SPARK_APP_STATE.SUCCEEDING
                and finish_time is None
                and start_time is not None
                and (now - start_time) > _SUCCEEDING_STUCK_THRESHOLD
            ):
                stuck_duration = now - start_time
                _log.warning(
                    f"K8s app {app_id} has been stuck in SUCCEEDING state for {stuck_duration} "
                    f"(threshold={_SUCCEEDING_STUCK_THRESHOLD}).",
                    extra={"job_id": job_id, "user_id": user_id},
                )
        else:
            _log.warning("No K8s app status found, assuming new app", extra={"job_id": job_id, "user_id": user_id})
            app_state = K8S_SPARK_APP_STATE.NEW
            start_time = finish_time = None

        etl_source_id_override = metadata.get("metadata", {}).get("labels", {}).get("etl_source_id_override")

        job_status = k8s_state_to_openeo_job_status(app_state)
        return _JobMetadata(
            app_state=app_state,
            status=job_status,
            usage=self._get_usage(app_id, start_time, finish_time, job_id, user_id, spark_app=metadata),
            start_time=start_time,
            finish_time=finish_time,
            etl_source_id_override=etl_source_id_override,
        )

    def _get_usage(
        self,
        application_id: str,
        start_time: Optional[dt.datetime],
        finish_time: Optional[dt.datetime],
        job_id: str,
        user_id: str,
        spark_app: Optional[dict] = None,
    ) -> _Usage:
        try:
            log_billable_metrics = smart_bool(os.environ.get("LOG_BILLABLE_METRICS", "FALSE"))
            cpu_seconds_new = None
            cpu_seconds_old = None
            if not get_backend_config().use_new_billing_system or log_billable_metrics:
                cpu_seconds_old = self._prometheus_api.get_cpu_usage(application_id)

            if start_time is None or finish_time is None:
                # The job is not finished this point
                application_duration_s = None
                byte_seconds = None
            else:
                application_duration_s = (finish_time - start_time).total_seconds()
                byte_seconds_old = None
                if not get_backend_config().use_new_billing_system or log_billable_metrics:
                    byte_seconds_old = self._prometheus_api.get_memory_usage(application_id, application_duration_s)

                byte_seconds_new = None
                if get_backend_config().use_new_billing_system or log_billable_metrics:
                    byte_seconds_new = self._prometheus_api.get_billable_memory_requested(
                        job_id, start=start_time.timestamp(), end=finish_time.timestamp()
                    )
                    cpu_seconds_new = self._prometheus_api.get_billable_cpu_requested(
                        job_id, start=start_time.timestamp(), end=finish_time.timestamp()
                    )
                byte_seconds = byte_seconds_new if get_backend_config().use_new_billing_system else byte_seconds_old

                if log_billable_metrics:
                    _log.debug(
                        f"Retrieved usage stats for comparison",
                        extra={
                            "job_id": job_id,
                            "user_id": user_id,
                            "cpu_seconds_old": cpu_seconds_old,
                            "byte_seconds_old": byte_seconds_old,
                            "cpu_seconds_new": cpu_seconds_new,
                            "byte_seconds_new": byte_seconds_new,
                        },
                    )
            cpu_seconds = cpu_seconds_new if get_backend_config().use_new_billing_system else cpu_seconds_old

            network_receive_bytes = self._prometheus_api.get_network_received_usage(application_id)

            max_executor_gigabyte = self._prometheus_api.get_max_executor_memory_usage(application_id)
            memory_seconds_requested = self._prometheus_api.get_memory_requested(application_id)


            _log.info(f"Successfully retrieved usage stats from {self._prometheus_api.endpoint}: "
                      f"{cpu_seconds=}, {byte_seconds=}, {network_receive_bytes=}, {max_executor_gigabyte=}",
                      extra={"job_id": job_id, "user_id": user_id})

            if application_duration_s is not None:
                if not cpu_seconds and not byte_seconds:
                    _log.warning(f"App {application_id} took {application_duration_s}s "
                                 f"but no CPU or memory usage was recorded: {cpu_seconds=} and {byte_seconds=}",
                                 extra={"job_id": job_id, "user_id": user_id})
                if not cpu_seconds or not byte_seconds:
                    requested = _estimate_requested_usage(spark_app, application_duration_s)
                    if requested:
                        requested_cpu_seconds, requested_byte_seconds = requested
                        _log.info(
                            f"Estimated usage from requested resources of app {application_id}: "
                            f"{requested_cpu_seconds=}, {requested_byte_seconds=}",
                            extra={
                                "job_id": job_id,
                                "user_id": user_id,
                                "requested_cpu_seconds": requested_cpu_seconds,
                                "requested_byte_seconds": requested_byte_seconds,
                            },
                        )
                    else:
                        requested_cpu_seconds = get_backend_config().default_usage_cpu_seconds
                        requested_byte_seconds = get_backend_config().default_usage_byte_seconds
                    if not cpu_seconds:
                        cpu_seconds = requested_cpu_seconds
                    if not byte_seconds:
                        byte_seconds = requested_byte_seconds

            return _Usage(cpu_seconds=cpu_seconds,
                          mb_seconds=byte_seconds / (1024 * 1024) if byte_seconds is not None else None,
                          network_receive_bytes=network_receive_bytes, max_executor_gigabytes=max_executor_gigabyte,
                          memory_requested=memory_seconds_requested
                          )
        except Exception as e:
            _log.exception(
                f"Failed to retrieve usage stats from {self._prometheus_api.endpoint}: {type(e).__name__}: {e}",
                extra={"job_id": job_id, "user_id": user_id},
            )

        return _Usage()

    def cleanup_app(self, job_id: str, user_id: str, app_id: str) -> None:
        """Delete the SparkApplication, which also frees up the resources it owns (driver/executor pods, ...)"""
        # Local import to avoid kubernetes dependency when not necessary
        import kubernetes.client.exceptions

        try:
            self._kubernetes_api.delete_namespaced_custom_object(
                group="sparkoperator.k8s.io",
                version="v1beta2",
                # TODO: this namespace should come from job metadata, not config
                namespace=ConfigParams().pod_namespace,
                plural="sparkapplications",
                name=app_id,
            )
            _log.info(f"Deleted K8s app {app_id}", extra={"job_id": job_id, "user_id": user_id})
        except kubernetes.client.exceptions.ApiException as e:
            if e.status == 404:
                # Already gone (e.g. cleaned up by the Spark operator's `timeToLiveSeconds`): nothing to do.
                _log.debug(
                    f"K8s app {app_id} not found, nothing to clean up", extra={"job_id": job_id, "user_id": user_id}
                )
            else:
                raise

    # TODO #610 this is just part of a temporary migration path, to be cleaned up when not necessary anymore
    _k8s_state_to_etl_api_state = {
        K8S_SPARK_APP_STATE.NEW: ETL_API_STATE.ACCEPTED,
        K8S_SPARK_APP_STATE.SUBMITTED: ETL_API_STATE.ACCEPTED,
        K8S_SPARK_APP_STATE.RUNNING: ETL_API_STATE.RUNNING,
        K8S_SPARK_APP_STATE.SUCCEEDING: ETL_API_STATE.RUNNING,
        K8S_SPARK_APP_STATE.COMPLETED: ETL_API_STATE.FINISHED,
        K8S_SPARK_APP_STATE.FAILED: ETL_API_STATE.FAILED,
        K8S_SPARK_APP_STATE.SUBMISSION_FAILED: ETL_API_STATE.FAILED,
        K8S_SPARK_APP_STATE.FAILING: ETL_API_STATE.FAILED,
    }

    @classmethod
    def app_state_to_etl_state(cls, app_state: str) -> str:
        # TODO #610 this is just part of a temporary migration path, to be cleaned up when not necessary anymore
        if app_state not in cls._k8s_state_to_etl_api_state:
            _log.warning(f"Unhandled K8s app state mapping: {app_state}")
        return cls._k8s_state_to_etl_api_state.get(app_state, ETL_API_STATE.UNDEFINED)


class JobTracker:
    def __init__(
        self,
        *,
        app_state_getter: JobMetadataGetterInterface,
        principal: str,
        keytab: str,
        job_costs_calculator: Optional[JobCostsCalculator] = None,
        output_root_dir: Optional[Union[str, Path]] = None,
        elastic_job_registry: Optional[ElasticJobRegistry] = None,
        final_status_grace_period: float = 60,
    ):
        # EJR is eventually consistent: after a job transitioned (e.g. running -> finished) it might still be reported
        # as running for a while. Remember such jobs (job_id -> monotonic timestamp) to avoid acting on stale data.
        self._final_status_grace_period = final_status_grace_period
        self._recently_transitioned: Dict[str, float] = {}
        self._app_state_getter = app_state_getter
        self._job_costs_calculator: JobCostsCalculator = job_costs_calculator or NoJobCostsCalculator()
        # TODO: inject GpsBatchJobs (instead of constructing it here and requiring all its constructor args to be present)
        #       Also note that only `load_results_metadata` is actually used, so dragging a complete GpsBatchJobs might actually be overkill in the first place.
        self._batch_jobs = GpsBatchJobs(
            catalog=None,
            jvm=None,
            principal=principal,
            key_tab=keytab,
            vault=None,
            output_root_dir=output_root_dir,
            elastic_job_registry=elastic_job_registry,
        )
        self._double_job_registry = DoubleJobRegistry(
            elastic_job_registry=elastic_job_registry,
        )

    def _remember_transition(self, job_id: str):
        now = time.monotonic()
        self._recently_transitioned = {
            j: t for j, t in self._recently_transitioned.items() if now - t < self._final_status_grace_period
        }
        self._recently_transitioned[job_id] = now

    def _is_recently_transitioned(self, job_id: str) -> bool:
        t = self._recently_transitioned.get(job_id)
        return t is not None and time.monotonic() - t < self._final_status_grace_period

    #: Job registry fields needed to sync a job's status
    JOB_INFO_FIELDS = [
        "job_id",
        "user_id",
        "application_id",
        "status",
        "created",
        "title",
        "job_options",
        "dependencies",
        "dependency_usage",
        "results_metadata_uri",
    ]

    def get_job_info(self, job_id: str, user_id: str) -> dict:
        """Get the current job registry info of a single job."""
        return self._double_job_registry.get_job(job_id=job_id, user_id=user_id)

    def list_jobs_to_track(self) -> List[dict]:
        """List all known (ongoing) jobs that should be tracked."""
        return self._double_job_registry.list_active_jobs(
            fields=self.JOB_INFO_FIELDS,
            max_age=3 * 30,
            max_updated_ago=14,
            require_application_id=True,
            infra_id=get_backend_config().infra_id or None,
        )

    def sync_job(self, job_info: dict, *, stats: Optional[collections.Counter] = None, fail_fast: bool = False) -> bool:
        """
        Sync the status of a single job (given its job registry info).

        :return: True if the sync was attempted and succeeded, False if it was skipped or failed.
        """
        if stats is None:
            stats = collections.Counter()
        stats["collected jobs"] += 1
        if not (isinstance(job_info, dict) and job_info.get("job_id") and job_info.get("user_id")):
            _log.error(f"Invalid job info: {repr_truncate(job_info, width=200)}")
            stats["invalid job_info"] += 1
            return False

        job_id = job_info["job_id"]
        user_id = job_info["user_id"]
        application_id = job_info.get("application_id")

        if not application_id:
            _log.warning(f"Skipping {job_id=}: no application_id", extra={"job_id": job_id, "user_id": user_id})
            stats["skip: no application_id"] += 1
            return False

        if job_info.get("status") in FINAL_JOB_STATUSES:
            # Nothing to do anymore (e.g. already handled by another tracker run).
            # Important to avoid double cost reporting when a job gets queued twice.
            _log.debug(f"Skipping {job_id=}: already final", extra={"job_id": job_id, "user_id": user_id})
            stats["skip: already final"] += 1
            return False

        try:
            self._sync_job_status(
                job_id=job_id,
                user_id=user_id,
                application_id=application_id,
                job_info=job_info,
                double_job_registry=self._double_job_registry,
                stats=stats,
            )
            return True
        except Exception as e:
            _log.exception(
                f"Failed status sync for {job_id=}: unexpected {type(e).__name__}: {e}",
                extra={"job_id": job_id, "user_id": user_id},
            )
            stats["failed sync"] += 1
            if fail_fast:
                raise
            return False

    def update_statuses(self, fail_fast: bool = False) -> None:
        """Iterate through all known (ongoing) jobs and update their status"""
        with self._double_job_registry, StatsReporter(
            name="JobTracker.update_statuses stats", report=_log.info
        ) as stats, TimingLogger("JobTracker.update_statuses", logger=_log.info):
            for job_info in self.list_jobs_to_track():
                self.sync_job(job_info, stats=stats, fail_fast=fail_fast)

    @staticmethod
    def _is_already_final(job_id: str, user_id: str, double_job_registry: DoubleJobRegistry) -> bool:
        """Re-fetch the current job status from the registry and check if it is final already."""
        try:
            current = double_job_registry.get_job(job_id=job_id, user_id=user_id)
        except Exception as e:
            _log.warning(
                f"Failed to refresh job status for {job_id=}: {type(e).__name__}: {e}",
                extra={"job_id": job_id, "user_id": user_id},
            )
            return False
        return current.get("status") in FINAL_JOB_STATUSES

    def _sync_job_status(
        self,
        job_id: str,
        user_id: str,
        application_id: str,
        job_info: dict,
        double_job_registry: DoubleJobRegistry,
        stats: collections.Counter,
    ):
        """Sync job status for a single job"""
        # Local logger with default `extra`
        log = logging.LoggerAdapter(_log, extra={"job_id": job_id, "user_id": user_id})

        assert application_id == job_info.get("application_id")
        previous_status = job_info.get("status")
        log.debug(
            f"About to sync status for {job_id=} {user_id=} {application_id=} {previous_status=}"
        )
        stats[f"job with {previous_status=}"] += 1

        try:
            stats["get metadata attempt"] += 1
            job_metadata: _JobMetadata = self._app_state_getter.get_job_metadata(
                job_id=job_id, user_id=user_id, app_id=application_id
            )
            stats["new metadata"] += 1
        except AppNotFound:
            if self._is_recently_transitioned(job_id):
                # Registry data is probably stale (eventual consistency) and app was already cleaned up.
                log.info(f"App not found: {job_id=} {application_id=}, but job recently transitioned, skipping")
                stats["skip: app not found (recently transitioned)"] += 1
                return
            infra_id = get_backend_config().infra_id
            if infra_id:
                if self._is_already_final(job_id=job_id, user_id=user_id, double_job_registry=double_job_registry):
                    # E.g. another tracker instance finalized (and cleaned up) the job in the meantime.
                    log.info(f"App not found: {job_id=} {application_id=}, but job is already final in registry")
                    stats["skip: already final (refreshed)"] += 1
                    return
                # Jobs are listed per `infra_id`, so this job belongs to this infra: a missing app is a real problem.
                log.error(f"App not found: {job_id=} {application_id=} {infra_id=}; setting job status to error")
                # Deliberately no cost calculation/reporting, usage reporting or cleanup here:
                # infra issues should not trigger user costs.
                double_job_registry.set_status(
                    job_id=job_id,
                    user_id=user_id,
                    status=JOB_STATUS.ERROR,
                    finished=Rfc3339(propagate_none=True).datetime(now_utc()),
                )
                stats["app not found: set error"] += 1
                return

            log.warning(
                f"App not found: {job_id=} {application_id=}; "
                f"this is not necessarily a problem (https://github.com/eu-cdse/openeo-cdse-infra/issues/147)",
                exc_info=False,  # omit noisy stack trace for non-exceptional situation
            )
            # Without `infra_id` we can't tell if the job is ours (distributed context with partial replication),
            # so don't touch anything and skip it.
            stats["skip: app not found"] += 1
            return

        if previous_status != job_metadata.status:
            log.info(
                f"job {job_id}: status change from {previous_status} to {job_metadata.status}",
            )
            stats["status change"] += 1
            if job_metadata.status not in (JOB_STATUS.QUEUED, JOB_STATUS.RUNNING):
                self._remember_transition(job_id)
            stats[f"status change {previous_status!r} -> {job_metadata.status!r}"] += 1
        else:
            stats["status same"] += 1
            stats[f"status same {job_metadata.status!r}"] += 1

        reached_final_status = job_metadata.status in FINAL_JOB_STATUSES
        if reached_final_status:
            if self._is_already_final(job_id=job_id, user_id=user_id, double_job_registry=double_job_registry):
                # `job_info` can be a stale snapshot (e.g. queued for a while, or a concurrent tracker instance):
                # never report costs twice.
                log.info(f"job {job_id} is already final in registry, skipping")
                stats["skip: already final (refreshed)"] += 1
                return
            stats[f"reached final status {job_metadata.status}"] += 1
            result_metadata = self._batch_jobs.load_results_metadata(job_id, user_id)

            double_job_registry.remove_dependencies(job_id=job_id, user_id=user_id)

            area = deep_get(result_metadata, 'area', 'value', default=None)

            if get_backend_config().report_usage_sentinelhub_pus:
                # TODO: make this usage report handling/logging more generic?
                sentinelhub_processing_units = (
                    result_metadata.get("usage", {})
                    .get("sentinelhub", {})
                    .get("value", 0.0)
                )

                sentinelhub_batch_processing_units = float(job_info.get("dependency_usage") or 0.0)

                sentinelhub_processing_units_to_report = (sentinelhub_processing_units +
                                                          sentinelhub_batch_processing_units) or None
            else:
                sentinelhub_processing_units_to_report = None

            costs_details = CostsDetails(
                job_id=job_info["job_id"],
                user_id=job_info["user_id"],
                execution_id=job_info["application_id"],
                # TODO #610 this is just part of a temporary migration path, to be cleaned up when not necessary anymore. Just use `job_status`
                app_state_etl_api_deprecated=self._app_state_getter.app_state_to_etl_state(job_metadata.app_state),
                job_status=job_metadata.status,
                area_square_meters=area,
                job_title=job_info.get("title"),
                start_time=job_metadata.start_time,
                finish_time=job_metadata.finish_time,
                cpu_seconds=job_metadata.usage.cpu_seconds,
                mb_seconds=job_metadata.usage.mb_seconds,
                sentinelhub_processing_units=sentinelhub_processing_units_to_report,
                additional_credits_cost=get_backend_config().batch_job_base_fee_credits,
                unique_process_ids=result_metadata.get("unique_process_ids", []),
                job_options=job_info.get("job_options"),
                etl_source_id=job_metadata.etl_source_id_override,
            )

            try:
                job_costs = self._job_costs_calculator.calculate_costs(costs_details)
                _log.debug(f"job_costs: calculated {job_costs}")
                stats["job_costs: calculated"] += 1
                stats[f"job_costs: nonzero={isinstance(job_costs, float) and job_costs>0}"] += 1
            except Exception as e:
                log.exception(f"Failed to calculate job costs: {e}")
                stats["job_costs: failed"] += 1
                job_costs = None

            total_usage = dict_merge_recursive(job_metadata.usage.to_dict(), result_metadata.get("usage") or {})

            def set_results_metadata(results_metadata: dict):
                include_all_results_metadata = "results_metadata_uri" not in job_info

                double_job_registry.set_results_metadata(
                    job_id=job_id,
                    user_id=user_id,
                    costs=job_costs,
                    usage=to_jsonable(dict(total_usage)),
                    results_metadata=to_jsonable(results_metadata) if include_all_results_metadata else None,
                )

            try:
                set_results_metadata(result_metadata)
            except EjrApiResponseError as e:
                if e.status_code == 413:
                    log.warning(
                        'Results metadata is too large to store in the job registry, removing "derived_from" links.',
                        exc_info=True,
                    )

                    result_metadata["links"] = [
                        link for link in result_metadata.get("links", []) if link.get("rel") != "derived_from"
                    ]
                    if not result_metadata["links"]:
                        del result_metadata["links"]

                    set_results_metadata(result_metadata)
                else:
                    raise

        datetime_formatter = Rfc3339(propagate_none=True)

        double_job_registry.set_status(
            job_id=job_id,
            user_id=user_id,
            status=job_metadata.status,
            started=datetime_formatter.datetime(job_metadata.start_time),
            finished=datetime_formatter.datetime(job_metadata.finish_time),
        )

        # Only clean up the app once the final status and resource usage are safely persisted above:
        # if anything went wrong before this point, an exception was raised, the job is left untouched
        # and will be picked up again in a next run.
        if reached_final_status and job_metadata.status in get_backend_config().job_tracker_cleanup_openeo_statuses:
            try:
                self._app_state_getter.cleanup_app(job_id=job_id, user_id=user_id, app_id=application_id)
                stats["app cleanup"] += 1
            except Exception as e:
                # Cleanup is best effort: never let it invalidate the successful status sync above.
                log.error(f"Failed to clean up app {application_id}: {type(e).__name__}: {e}", exc_info=True)
                stats["app cleanup failed"] += 1


class CliApp:
    def main(self, *, args: Optional[List[str]] = None):

        args = self.parse_cli_args(args=args)

        if args.run_id:
            GlobalExtraLoggingFilter.set("run_id", args.run_id)

        rotating_log = args.rotating_log

        if not rotating_log and not ConfigParams().is_kube_deploy and Path("logs").is_dir():
            # TODO: eliminate this temporary fallback
            rotating_log = f"logs/job_tracker_python.log"

        self.setup_logging(
            basic_logging=args.basic_logging,
            rotating_file=rotating_log,
        )

        _log.info(f"job_tracker_v2 cli {args=}")
        _log.info(f"job_tracker_v2 cli {ConfigParams()=!s}")
        package_versions = openeo_driver.utils.get_package_versions(
            ["openeo", "openeo_driver", "openeo-geopyspark", "kubernetes"]
        )
        _log.info(f"job_tracker_v2 cli {package_versions=}")

        with TimingLogger(logger=_log.info, title=f"job_tracker_v2 cli"):
            try:
                config = get_backend_config()

                requests_session = requests_with_retry(total=3, backoff_factor=2)

                # Elastic Job Registry (EJR)
                elastic_job_registry = get_elastic_job_registry(requests_session) if config.ejr_api else None

                # YARN or Kubernetes?
                app_cluster = args.app_cluster
                if app_cluster == "auto":
                    # TODO: eliminate (need for) auto-detection.
                    app_cluster = "k8s" if ConfigParams().is_kube_deploy else "yarn"
                if app_cluster == "yarn":
                    app_state_getter = YarnStatusGetter(
                        yarn_api_base_url=get_backend_config().yarn_rest_api_base_url,
                        auth=requests_gssapi.HTTPSPNEGOAuth(mutual_authentication=requests_gssapi.REQUIRED),
                    )
                elif app_cluster == "k8s":
                    app_state_getter = K8sStatusGetter(
                        kube_client(api_type="CustomObject"), Prometheus(config.prometheus_api)
                    )
                elif app_cluster == "broken-dummy":
                    raise RuntimeError("Broken dummy")
                else:
                    raise ValueError(app_cluster)

                job_costs_calculator: JobCostsCalculator = DynamicEtlApiJobCostCalculator()

                job_tracker = JobTracker(
                    app_state_getter=app_state_getter,
                    principal=args.principal,
                    keytab=args.keytab,
                    elastic_job_registry=elastic_job_registry,
                    job_costs_calculator=job_costs_calculator,
                    final_status_grace_period=args.final_status_grace_period,
                )
                if args.daemon:
                    # Local import: daemon mode pulls in extra (optional) dependencies
                    from openeogeotrellis.job_tracker_daemon import JobTrackerDaemon, SparkApplicationWatcher

                    watcher = None
                    if app_cluster == "k8s" and args.daemon_watch_k8s:
                        watcher = SparkApplicationWatcher(
                            kubernetes_api=kube_client(api_type="CustomObject"),
                            namespace=ConfigParams().pod_namespace,
                        )
                    daemon = JobTrackerDaemon(
                        job_tracker=job_tracker,
                        watcher=watcher,
                        scan_interval=args.daemon_scan_interval,
                        heartbeat_file=args.heartbeat_file,
                        metrics_port=args.metrics_port,
                        fail_fast=args.fail_fast,
                    )
                    daemon.run()
                else:
                    job_tracker.update_statuses(fail_fast=args.fail_fast)
            except Exception as e:
                _log.exception(f"Failed job tracker run: {type(e).__name__}: {e}")
                raise

    def parse_cli_args(self, args: Optional[List[str]] = None) -> argparse.Namespace:
        parser = argparse.ArgumentParser(
            description="JobTracker from openeo-geopyspark-driver.",
            formatter_class=argparse.ArgumentDefaultsHelpFormatter,
        )
        parser.add_argument(
            "--principal",
            # TODO: eliminate hardcoded (VITO) defaults? Open-EO/openeo-python-driver#275
            default="openeo@VGT.VITO.BE",
            help="Principal to be used to login to KDC",
        )
        parser.add_argument(
            "--keytab",
            default="openeo-deploy/mep/openeo.keytab",
            help="The full path to the file that contains the keytab for the principal",
        )

        parser.add_argument(
            "--fail-fast",
            action="store_true",
            default=False,
            help="Stop immediately on unexpected errors while tracking a certain job, instead of skipping to next job.",
        )
        parser.add_argument(
            "--app-cluster",
            choices=[
                "yarn",
                "k8s",
                "auto",
                "broken-dummy",  # Just for testing purposes
            ],
            default="auto",
            help="Application cluster to get job/app status from.",
        )
        parser.add_argument(
            "--basic-logging",
            action="store_true",
            help="Use basic logging on stderr instead of JSON formatted logs.",
        )
        parser.add_argument(
            "--rotating-log",
            default=None,
            dest="rotating_log",
            help="Rotating log file (path).",
        )
        parser.add_argument(
            "--run-id",
            default=None,
            help='Correlation ID to track logs of a particular run. This appears as "run_id" in log entries.'
        )
        parser.add_argument(
            "--final-status-grace-period",
            type=float,
            default=60,
            help="Seconds to remember jobs that transitioned to a final status, to cope with eventually consistent"
            " job registry data (e.g. don't flag such a job as error when its app is already gone).",
        )
        daemon_group = parser.add_argument_group(
            "daemon mode",
            "Run as long-lived process (e.g. K8s Deployment) instead of one-shot run (e.g. K8s CronJob).",
        )
        daemon_group.add_argument(
            "--daemon",
            action="store_true",
            default=False,
            help="Run as a daemon: keep tracking jobs until SIGTERM/SIGINT.",
        )
        daemon_group.add_argument(
            "--daemon-scan-interval",
            type=float,
            default=60,
            metavar="SECONDS",
            help="Interval (in seconds) to list active jobs from the job registry.",
        )
        daemon_group.add_argument(
            "--daemon-watch-k8s",
            action=argparse.BooleanOptionalAction,
            default=True,
            help="Watch SparkApplication changes to sync finished jobs with high priority (K8s only).",
        )
        daemon_group.add_argument(
            "--heartbeat-file",
            default="/tmp/openeo-job-tracker-heartbeat",
            help="File to touch on each iteration of the daemon loop (for liveness probes).",
        )
        daemon_group.add_argument(
            "--metrics-port",
            type=int,
            default=0,
            help="Port to expose Prometheus metrics on (0 to disable).",
        )
        # TODO: also allow setting zk_root_path through "env" setting (prod, dev, integration tests, ...)?

        return parser.parse_args(args=args)

    def setup_logging(
        self,
        *,
        basic_logging: bool = False,
        rotating_file: Optional[Union[str, Path]] = None,
    ):
        logging_config = get_logging_config(
            root_handlers=[LOG_HANDLER_STDERR_BASIC] if basic_logging else [LOG_HANDLER_STDERR_JSON],
            loggers={
                "openeo": {"level": "DEBUG"},
                "openeo_driver": {"level": "DEBUG"},
                "openeogeotrellis": {"level": "DEBUG"},
                _log.name: {"level": "DEBUG"},
            },
            enable_global_extra_logging=True,
        )

        if rotating_file:
            # TODO: support this appending directly in get_logging_config
            logging_config["handlers"]["rotating_file"] = {
                "class": "logging.handlers.RotatingFileHandler",
                "filename": str(rotating_file),
                "maxBytes": 10 * 1024 * 1024,
                "backupCount": 1,
                "formatter": "json",
            }
            logging_config["root"]["handlers"].append("rotating_file")

        setup_logging(logging_config, force=True)


if __name__ == "__main__":
    CliApp().main()
