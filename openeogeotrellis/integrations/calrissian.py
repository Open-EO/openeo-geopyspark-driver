from __future__ import annotations

import base64
import dataclasses
import datetime
import json
import logging
import os
import textwrap
import time
from copy import deepcopy
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple, Union
import importlib.resources
from urllib.parse import urlsplit, urlunsplit

import boto3
import botocore.config
import dateutil.parser
import kubernetes.client
import pystac
import pystac.extensions.item_assets
import requests
import yaml
from openeo.util import ContextTimer, deep_get, dict_no_none
from openeo_driver.integrations.s3.bucket_details import BucketDetails, is_workspace_bucket
from openeo_driver.integrations.s3.presigned_url import create_presigned_url
from openeo_driver.ProcessGraphDeserializer import ENV_DRY_RUN_TRACER, ENV_SAVE_RESULT
from openeo_driver.backend import ErrorSummary
from openeo_driver.config import ConfigException
from openeo_driver.dry_run import DryRunDataTracer
from openeo_driver.save_result import ImageCollectionResult, to_save_result
from openeo_driver.util.http import requests_with_retry
from openeo_driver.utils import EvalEnv, generate_unique_id, smart_bool

from openeogeotrellis.config import get_backend_config, s3_config
from openeogeotrellis.config.integrations.calrissian_config import (
    DEFAULT_CALRISSIAN_BASE_ARGUMENTS,
    DEFAULT_CALRISSIAN_IMAGE,
    DEFAULT_CALRISSIAN_S3_BUCKET,
    DEFAULT_CALRISSIAN_S3_REGION,
    DEFAULT_INPUT_STAGING_IMAGE,
    DEFAULT_SECURITY_CONTEXT,
    DEFAULT_CALRISSIAN_RUNNER_RESOURCE_REQUIREMENTS,
    CalrissianConfig,
)
from openeogeotrellis.configparams import ConfigParams
from openeogeotrellis.integrations.kubernetes import ensure_kubernetes_config
from openeogeotrellis.integrations.s3proxy import sts
from openeogeotrellis.integrations.s3proxy.exceptions import CredentialsException, S3ProxyDisabled
from openeogeotrellis.integrations.s3proxy.s3_uris import get_bucket_key_from_uri
from openeo_driver.util.logging import AUDIENCE_USER
from openeogeotrellis.util.byteunit import byte_string_as
from openeogeotrellis.util.runtime import get_job_id, get_request_id, in_batch_job_context, ENV_VAR_OPENEO_BATCH_JOB_ID
from openeogeotrellis.utils import S3ClientBuilder


_log = logging.getLogger(__name__)
keep_as_url_prefix = "<keep_as_url>"  # Magix prefix for the moment to allow debugging on staging

class CalrissianLaunchConfigBuilder:
    """
    A helper to create config files that can be staged within a path that is mounted in the container that
    issues the calrissian command. It also helps to provide the calrissian arguments to use these files.
    """

    _BASE_PATH = "/calrissian/config"
    _VOLUME_NAME = "calrissian-launch-config"
    _ENVIRONMENT_FILE = "environment.yaml"
    _POD_LABELS_FILE = "pod-labels.json"

    def __init__(self, *, config: CalrissianConfig, correlation_id: str, env_vars: Optional[Dict[str, str]] = None):
        self.correlation_id = correlation_id
        self._config = config
        self._env_vars = deepcopy(env_vars or {})

    def get_files_dict(self):
        """
        Get a dictionary that maps filenames that are relative to the /calrissian/config directory to their content
        """
        return {
            self._ENVIRONMENT_FILE: yaml.safe_dump(self._env_vars),
            self._POD_LABELS_FILE: json.dumps({"correlation_id": self.correlation_id}),
        }

    def get_k8s_manifest(self, job: str):
        return kubernetes.client.V1Secret(
            metadata=kubernetes.client.V1ObjectMeta(
                name=self.correlation_id, namespace=self._config.namespace, labels={"calrissian-job": job}
            ),
            string_data=self.get_files_dict(),
        )

    def create_secret_for_files(self, job: str):
        kubernetes.client.CoreV1Api().create_namespaced_secret(
            namespace=self._config.namespace, body=self.get_k8s_manifest(job=job)
        )
        _log.debug(f"Secret created for calrissian {self.correlation_id=}")

    def cleanup_secret_for_files(self):
        try:
            kubernetes.client.CoreV1Api().delete_namespaced_secret(
                name=self.correlation_id,
                namespace=self._config.namespace,
            )
        except Exception as e:
            _log.warning(f"Exception when cleaning up calrissian secret {self.correlation_id}", exc_info=e)

    def get_volume_mount(self) -> kubernetes.client.V1VolumeMount:
        return kubernetes.client.V1VolumeMount(name=self._VOLUME_NAME, mount_path=self._BASE_PATH, read_only=True)

    def get_volume(self) -> kubernetes.client.V1Volume:
        return kubernetes.client.V1Volume(
            name=self._VOLUME_NAME,
            secret=kubernetes.client.V1SecretVolumeSource(
                secret_name=self.correlation_id,
                default_mode=0o444,
            ),
        )

    def get_calrissian_args(self) -> list[str]:
        return [
            "--pod-env-vars", f"{self._BASE_PATH}/{self._ENVIRONMENT_FILE}",
            "--pod-labels", f"{self._BASE_PATH}/{self._POD_LABELS_FILE}",

            # Fallback Docker image for CWL tools that don't specify their own `DockerRequirement`.
            f"--default-container={self._config.input_staging_image}",
        ]


@dataclasses.dataclass(frozen=True)
class VolumeInfo:
    name: str
    claim_name: str
    mount_path: str


@dataclasses.dataclass(frozen=True)
class CalrissianS3Result:
    s3_bucket: str
    s3_key: str
    s3_region: Optional[str] = None

    def s3_uri(self) -> str:
        return f"s3://{self.s3_bucket}/{self.s3_key}"

    def read(self, encoding: Union[None, str] = None) -> Union[bytes, str]:
        # mocking might give invalid values. Check for them:
        assert "<" not in self.s3_bucket, self.s3_bucket
        assert "<" not in self.s3_key, self.s3_key

        _log.info(f"Reading from S3: {self.s3_bucket=}, {self.s3_key=}")
        s3_file_object = S3ClientBuilder.from_bucket(self.s3_bucket).get_object(Bucket=self.s3_bucket, Key=self.s3_key)
        body = s3_file_object["Body"]
        content = body.read()
        if encoding:
            content = content.decode(encoding)
        return content

    def generate_presigned_url(self, expiration=3600) -> str:
        return S3ClientBuilder.from_bucket(self.s3_bucket).generate_presigned_url(
            ClientMethod="get_object",
            Params={"Bucket": self.s3_bucket, "Key": self.s3_key},
            ExpiresIn=expiration,
        )

    def generate_public_url(self) -> str:
        """Assuming the object (or its bucket) is public: generate a public URL"""
        # TODO (#1133 related) is there a better way than just chopping off the query string from a pre-signed URL?
        url = self.generate_presigned_url()
        return url.split("?", maxsplit=1)[0]

    def download(self, target: Union[str, Path]) -> Path:
        target = Path(target)
        if target.is_dir():
            target = target / Path(self.s3_key).name
        _log.info(f"Downloading from S3: {self.s3_bucket=} {self.s3_key=} to {target=}")
        with target.open(mode="wb") as f:
            S3ClientBuilder.from_bucket(self.s3_bucket).download_fileobj(
                Bucket=self.s3_bucket, Key=self.s3_key, Fileobj=f
            )
        return target


def _is_string_array_type(type_spec) -> bool:
    """Check whether a CWL type declaration describes an array of strings."""
    if isinstance(type_spec, str):
        return type_spec == "string[]"
    if isinstance(type_spec, dict):
        return type_spec.get("type") == "array" and type_spec.get("items") == "string"
    if isinstance(type_spec, list):
        # E.g. optional types like ["null", "string[]"]
        return any(_is_string_array_type(t) for t in type_spec if t != "null")
    return False


class CwLSource:
    """
    Simple container of CWL source code.

    For now, this is just a wrapper around a string (the CWL content),
    with factories to support multiple sources (local path, URL, ...).
    When necessary, this simple abstraction can be evolved easily in something more sophisticated.
    """

    def __init__(self, content: str, source: Union[None, str, Path] = None):
        self._cwl = content
        self._source = source
        yaml_parsed = list(yaml.safe_load_all(self._cwl))
        assert len(yaml_parsed) >= 1

    def get_content(self) -> str:
        return self._cwl

    def get_source(self) -> Union[None, str, Path]:
        return self._source

    def _get_entrypoint_document(self) -> Optional[dict]:
        """
        Get the (parsed) CWL document that acts as the entrypoint of this CWL source:
        the single document itself, or, in case of a `$graph` with multiple processes,
        the one with id "main" (falling back on the last one, by convention).
        """
        yaml_parsed = list(yaml.safe_load_all(self._cwl))[0]
        if "$graph" in yaml_parsed:
            docs = yaml_parsed["$graph"]
            # Packed CWL (e.g. `cwltool --pack`) uses "#main" as id.
            # TODO: Can this be done with cwltool.load_tool() but that would require 25-55Mb of dependancies.
            return next((d for d in docs if d.get("id") in ("main", "#main")), docs[-1] if docs else None)
        return yaml_parsed

    def get_input_type(self, input_name: str):
        """
        Get the CWL type declaration of a given top-level input of this CWL source's entrypoint document
        (e.g. `"string"`, `"string[]"`, `{"type": "array", "items": "string"}`, ...), if it can be determined.
        """
        entrypoint = self._get_entrypoint_document()
        if not entrypoint:
            return None
        inputs = entrypoint.get("inputs")
        if isinstance(inputs, dict):
            input_spec = inputs.get(input_name)
        elif isinstance(inputs, list):
            # In packed CWL, input ids are prefixed with the process id (e.g. "#main/input_name").
            input_spec = next(
                (
                    i
                    for i in inputs
                    if isinstance(i, dict) and str(i.get("id", "")).lstrip("#").split("/")[-1] == input_name
                ),
                None,
            )
        else:
            return None
        if isinstance(input_spec, dict):
            return input_spec["type"]
        # Shorthand notation: the input spec itself is just the type.
        return input_spec

    def is_string_array_input(self, input_name: str) -> bool:
        """Does the given top-level input of this CWL source's entrypoint document have a string array type?"""
        return _is_string_array_type(self.get_input_type(input_name))

    def estimate_max_memory_usage(self):
        yaml_parsed = list(yaml.safe_load_all(self._cwl))[0]
        max_memory = -1

        def estimate_max_memory_usage_step(step):
            nonlocal max_memory
            if not isinstance(step, dict):
                return
            requirements = step.get("requirements", {})
            ram_max = -1
            # https://www.commonwl.org/v1.0/CommandLineTool.html#ResourceRequirement
            # ramMax: "Maximum reserved RAM in mebibytes (2**20)"
            try:
                if isinstance(requirements, dict):
                    rr = deep_get(requirements, "ResourceRequirement", default={})
                    ram_max = max(
                        float(deep_get(rr, "ramMin", default="-1")),
                        float(deep_get(rr, "ramMax", default="-1")),
                    )
                elif isinstance(requirements, list):
                    for req in requirements:
                        if not isinstance(req, dict):
                            continue
                        if req.get("class") == "ResourceRequirement":
                            rr = req
                            ram_max = max(
                                ram_max,
                                float(deep_get(rr, "ramMin", default="-1")),
                                float(deep_get(rr, "ramMax", default="-1")),
                            )
            except Exception as e:
                # CWL is a complex language, and some things might not work
                # TODO: Find a way to implement this limit in a more formal way.
                _log.warning(f"Failed to parse RAM requirements for step: {e}")
            if max_memory is None or ram_max > max_memory:
                max_memory = ram_max

        if "$graph" in yaml_parsed:
            for s in yaml_parsed["$graph"]:
                estimate_max_memory_usage_step(s)
        else:
            estimate_max_memory_usage_step(yaml_parsed)
        return max_memory

    def estimate_max_cores_usage(self) -> float:
        """
        Highest `coresMin`/`coresMax` of any `ResourceRequirement` (in `requirements` or `hints`)
        anywhere in the CWL document, including nested/inline steps. Returns -1 if none found.
        Non-numeric values (e.g. CWL expressions) are ignored.
        """
        max_cores = -1.0

        def resource_requirements(container) -> list:
            if isinstance(container, dict):
                rr = container.get("ResourceRequirement")
                return [rr] if isinstance(rr, dict) else []
            elif isinstance(container, list):
                return [r for r in container if isinstance(r, dict) and r.get("class") == "ResourceRequirement"]
            return []

        def walk(node):
            nonlocal max_cores
            if isinstance(node, dict):
                for rr in resource_requirements(node.get("requirements")) + resource_requirements(node.get("hints")):
                    for key in ("coresMin", "coresMax"):
                        try:
                            max_cores = max(max_cores, float(rr[key]))
                        except (KeyError, TypeError, ValueError):
                            pass
                for v in node.values():
                    walk(v)
            elif isinstance(node, list):
                for v in node:
                    walk(v)

        for doc in yaml.safe_load_all(self._cwl):
            walk(doc)
        return max_cores

    @classmethod
    def from_any(cls, content: str) -> CwLSource:
        # noinspection HttpUrlsUsage
        if (
            content.lower().startswith("http://")
            or content.lower().startswith("https://")
            or content.lower().startswith(keep_as_url_prefix)
        ):
            return cls.from_url(content)
        elif (
            content.lower().endswith(".cwl")
            or content.lower().endswith(".yaml")
            and not "\n" in content
            and not content.startswith("{")
        ):
            return cls.from_path(content)
        else:
            return cls(content=content)

    @classmethod
    def from_string(cls, content: str, auto_dedent: bool = True) -> CwLSource:
        if auto_dedent:
            content = textwrap.dedent(content)
        return cls(content=content)

    @classmethod
    def from_path(cls, path: Union[str, Path]) -> CwLSource:
        with Path(path).open(mode="r", encoding="utf-8") as f:
            return cls(content=f.read(), source=path)

    @classmethod
    def from_url(cls, url: str) -> CwLSource:
        with requests_with_retry(total=3, backoff_factor=2) as session:
            # Removing keep_as_url_prefix for backwards compatibility.
            resp = session.get(url.replace(keep_as_url_prefix, "", 1), timeout=30)
        resp.raise_for_status()
        return cls(content=resp.text, source=url)

    @classmethod
    def from_resource(cls, anchor: str, path: str) -> CwLSource:
        """
        Read CWL from a packaged resource file in importlib.resources-style.
        """
        content = importlib.resources.files(anchor).joinpath(path).read_text(encoding="utf-8")
        return cls(content=content, source=path)


class CalrissianJobLauncher:
    """
    Helper class to launch a Calrissian job on Kubernetes.
    """

    _POD_ANNOTATIONS = {"cluster-autoscaler.kubernetes.io/safe-to-evict": "false"}
    _STAGE_JOB_ARG_CHUNK_SIZE = 64 * 1024

    # Hard code given the small but predictable requirements
    _HARD_CODED_STAGE_JOB_RESOURCES = {
        "limits": {"memory": "10Mi"},
        "requests": {"cpu": "1m", "memory": "10Mi"},
    }

    def __init__(
        self,
        *,
        namespace: str,
        launch_config: CalrissianLaunchConfigBuilder,
        name_base: Optional[str] = None,
        s3_region: Optional[str] = DEFAULT_CALRISSIAN_S3_REGION,
        s3_bucket: str = DEFAULT_CALRISSIAN_S3_BUCKET,
        calrissian_image: str = DEFAULT_CALRISSIAN_IMAGE,
        input_staging_image: str = DEFAULT_INPUT_STAGING_IMAGE,
        security_context: Optional[dict] = None,
        backoff_limit: int = 1,
        calrissian_base_arguments: Sequence[str] = DEFAULT_CALRISSIAN_BASE_ARGUMENTS,
        runner_resource_requirements: Optional[dict] = None,
    ):
        self._namespace = namespace
        self._name_base = name_base or generate_unique_id(prefix="cal")[:20]
        self._s3_region = s3_region
        self._s3_bucket = s3_bucket
        _log.info(f"CalrissianJobLauncher.__init__: {self._namespace=} {self._name_base=} {self._s3_bucket=}")

        self._calrissian_image = calrissian_image
        self._input_staging_image = input_staging_image
        self._backoff_limit = backoff_limit
        self._calrissian_base_arguments = list(calrissian_base_arguments)
        self._calrissian_launch_config = launch_config

        self._volume_input = VolumeInfo(
            name="calrissian-input-data",
            claim_name="calrissian-input-data",
            mount_path="/calrissian/input-data",
        )
        self._volume_tmp = VolumeInfo(
            name="calrissian-tmpout",
            claim_name="calrissian-tmpout",
            mount_path="/calrissian/tmpout",
        )
        self._volume_output = VolumeInfo(
            name="calrissian-output-data",
            claim_name="calrissian-output-data",
            mount_path="/calrissian/output-data",
        )

        self._security_context = kubernetes.client.V1PodSecurityContext(
            **(security_context or DEFAULT_SECURITY_CONTEXT)
        )

        self._runner_resource_requirements = kubernetes.client.V1ResourceRequirements(
            **(runner_resource_requirements or DEFAULT_CALRISSIAN_RUNNER_RESOURCE_REQUIREMENTS)
        )

    @staticmethod
    def get_s3proxy_access_env_vars(user_id: str, correlation_id: str) -> dict:
        """
        Get environment variables which configure S3 SDKs to allow access to earth observation data provided via an
        S3 proxy/endpoint
        """
        s3_endpoint = s3_config.AWSConfig.get_s3_endpoint_url()
        sts_endpoint = s3_config.AWSConfig.get_sts_endpoint_url()

        credential_session_details = {
            "role_arn": "arn:openeo:iam:::role/eodata",
            "session_name": "calrissian-eodata-access",
        }

        if get_job_id(default=None) is None:
            # Synchronous request so we are on webappdriver
            s3_credentials = sts.get_job_aws_credentials_for_proxy(
                job_id=correlation_id, user_id=user_id, **credential_session_details
            )
        else:
            s3_credentials = sts.get_aws_credentials_for_proxy_for_running_job(**credential_session_details)

        return {
            "AWS_ENDPOINT_URL_S3": s3_endpoint,
            "AWS_ENDPOINT_URL_STS": sts_endpoint,
            "AWS_REGION": "eodata",
            "AWS_DEFAULT_REGION": "eodata",  # For boto3
            "AWS_VIRTUAL_HOSTING": "FALSE",
            **s3_credentials.as_env_vars(),
        }

    @staticmethod
    def from_context(env: Optional[EvalEnv] = None) -> CalrissianJobLauncher:
        """
        Factory for creating a CalrissianJobLauncher from the current context
        (e.g. using job_id/request_id for base name).
        """
        correlation_id = get_job_id(default=None) or get_request_id(default=None)
        name_base = correlation_id[:20] if correlation_id else None

        config: CalrissianConfig = get_backend_config().calrissian_config
        if not config:
            raise ConfigException("No calrissian (sub)config.")

        # To avoid custom logic in every calrissian container the default environment variables for S3 access are set.
        try:
            env_vars = CalrissianJobLauncher.get_s3proxy_access_env_vars(
                user_id=str(env.get("user", "unknown")) if env is not None else "", correlation_id=correlation_id
            )
        except Exception as e:
            detail = f"{e!r}"
            if env:
                error_summary = env.backend_implementation.summarize_exception(e)
                if isinstance(error_summary, ErrorSummary):
                    detail = error_summary.summary
            env_vars = {}
            if (
                "AWS_ENDPOINT_URL_S3" in os.environ
                and "AWS_ACCESS_KEY_ID" in os.environ
                and "AWS_SECRET_ACCESS_KEY" in os.environ
            ):
                env_vars["AWS_ENDPOINT_URL_S3"] = os.environ["AWS_ENDPOINT_URL_S3"]
                env_vars["AWS_ACCESS_KEY_ID"] = os.environ["AWS_ACCESS_KEY_ID"]
                env_vars["AWS_SECRET_ACCESS_KEY"] = os.environ["AWS_SECRET_ACCESS_KEY"]
                _log.info(f"Falling back to local s3 credentials.")  # for local debugging
            else:
                _log.warning(f"Failed to get s3 credentials: {detail}")

        if "OPENEO_USER_ID" in os.environ:
            env_vars["OPENEO_USER_ID"] = os.environ["OPENEO_USER_ID"]


        launch_config = CalrissianLaunchConfigBuilder(
            config=config,
            correlation_id=correlation_id,
            env_vars=env_vars,
        )

        return CalrissianJobLauncher(
            namespace=config.namespace,
            launch_config=launch_config,
            name_base=name_base,
            s3_region=config.s3_region,
            s3_bucket=config.s3_bucket,
            security_context=config.security_context,
            calrissian_image=config.calrissian_image,
            input_staging_image=config.input_staging_image,
            runner_resource_requirements=config.runner_resource_requirements,
        )

    def _build_unique_name(self, infix: str) -> str:
        """Build unique name from base name, an infix and something random, to be used for k8s resources"""
        suffix = generate_unique_id(date_prefix=False)[:8]
        return f"{self._name_base}-{infix}-{suffix}"

    def create_input_staging_job_manifest(self, cwl_source: CwLSource) -> Tuple[kubernetes.client.V1Job, str]:
        """
        Create a k8s manifest for a Calrissian input staging job.

        :param cwl_source: CWL source to be validated and copied to the input volume.
        :return: Tuple of
            - k8s job manifest
            - path to the CWL file in the input volume.
        """
        max_memory_estimate = cwl_source.estimate_max_memory_usage()
        max_executor_or_driver_memory = get_backend_config().max_executor_or_driver_memory
        if max_memory_estimate > 0:
            max_memory_estimate = f"{int(max_memory_estimate)}m"  # mebibytes (m)
            if byte_string_as(max_memory_estimate) > byte_string_as(max_executor_or_driver_memory):
                raise ValueError(
                    f"Estimated max memory usage of CWL workflow is {max_memory_estimate}, which exceeds the configured "
                    f"max_executor_or_driver_memory of {max_executor_or_driver_memory}. This might lead to OOM errors. "
                )

        max_cores_per_step = get_backend_config().calrissian_config.max_cores_per_step
        if max_cores_per_step is not None:
            max_cores_estimate = cwl_source.estimate_max_cores_usage()
            if max_cores_estimate > max_cores_per_step:
                raise ValueError(
                    f"CWL workflow requests {max_cores_estimate:g} cores for a single step, which exceeds the "
                    f"configured max_cores_per_step of {max_cores_per_step}. "
                    f"Lower coresMin/coresMax in the ResourceRequirement of the CWL."
                )

        cwl_content = cwl_source.get_content()

        name = self._build_unique_name(infix="cal-inp")
        _log.info(f"Creating input staging job manifest: {name=}")
        # Serialize CWL content to string that is safe to pass as command line argument
        cwl_serialized = base64.b64encode(cwl_content.encode("utf8")).decode("ascii")
        # TODO #1008 cleanup procedure of these CWL files?
        cwl_path = str(Path(self._volume_input.mount_path) / f"{name}.cwl")
        _log.info(
            f"create_input_staging_job_manifest creating {cwl_path=} from {cwl_content[:32]=} through {cwl_serialized[:32]=}"
        )

        S3ClientBuilder.from_bucket(self._s3_bucket).head_bucket(Bucket=self._s3_bucket)  # check if the bucket exists

        container = kubernetes.client.V1Container(
            name=name,
            image=self._input_staging_image,
            image_pull_policy="IfNotPresent",  # Avoid 'Always' as artifactory might be down.
            security_context=self._security_context,
            command=["/bin/sh"],
            # A single argument can not exceed MAX_ARG_STRLEN (128KiB) on Linux.
            # The max CWL size is already capped by the max process graph size
            args=[
                "-c",
                f'set -euxo pipefail; printf "%s" "$@" | base64 -d > {cwl_path}',
                "sh",
                *(
                    cwl_serialized[i : i + self._STAGE_JOB_ARG_CHUNK_SIZE]
                    for i in range(0, len(cwl_serialized), self._STAGE_JOB_ARG_CHUNK_SIZE)
                ),
            ],
            volume_mounts=[
                kubernetes.client.V1VolumeMount(
                    name=self._volume_input.name, mount_path=self._volume_input.mount_path, read_only=False
                )
            ],
            resources=kubernetes.client.V1ResourceRequirements(**self._HARD_CODED_STAGE_JOB_RESOURCES),
        )
        manifest = kubernetes.client.V1Job(
            metadata=kubernetes.client.V1ObjectMeta(
                name=name,
                namespace=self._namespace,
                labels={"correlation_id": self._calrissian_launch_config.correlation_id},
            ),
            spec=kubernetes.client.V1JobSpec(
                active_deadline_seconds=300,  # could be because target bucket does not exist
                ttl_seconds_after_finished=300,  # can get stuck in "Terminating" state
                template=kubernetes.client.V1PodTemplateSpec(
                    spec=kubernetes.client.V1PodSpec(
                        containers=[container],
                        restart_policy="Never",
                        volumes=[
                            kubernetes.client.V1Volume(
                                name=self._volume_input.name,
                                persistent_volume_claim=kubernetes.client.V1PersistentVolumeClaimVolumeSource(
                                    claim_name=self._volume_input.claim_name,
                                    read_only=False,
                                ),
                            )
                        ],
                    ),
                    metadata=kubernetes.client.V1ObjectMeta(
                        labels={"correlation_id": self._calrissian_launch_config.correlation_id},
                        annotations=self._POD_ANNOTATIONS,
                    ),
                ),
                backoff_limit=self._backoff_limit,
            ),
        )

        return manifest, cwl_path

    def create_cwl_job_manifest(
        self,
        cwl_path: str,
        cwl_arguments: List[str],
        env_vars: Optional[Dict[str, str]] = None,
    ) -> Tuple[kubernetes.client.V1Job, str, str, str]:
        """
        Create a k8s manifest for a Calrissian CWL job.

        :param cwl_path: path to the CWL file to run (inside the input staging volume),
            as produced by `create_input_staging_job_manifest`
        :param cwl_arguments:
        :param env_vars:
        :return: Tuple of
            - k8s job manifest
            - relative output directory (inside the output volume)
            - relative path to the CWL outputs listing (JSON dump inside the output volume)
            - relative path to the CWL stderr/tool log (inside the output volume)
        """
        name = self._build_unique_name(infix="cal-cwl")
        _log.info(f"Creating CWL job manifest: {name=}")

        # Pairs of (volume_info, read_only)
        volumes = [(self._volume_input, True), (self._volume_tmp, False), (self._volume_output, False)]

        # Ensure trailing "/" so that `tmp-outdir-prefix` is handled as a root directory.
        tmp_dir = self._volume_tmp.mount_path.rstrip("/") + "/"
        relative_output_dir = name
        relative_cwl_outputs_listing = f"{name}.cwl-outputs.json"
        relative_stderr_log = f"{name}.cwl-stderr.log"
        output_dir = str(Path(self._volume_output.mount_path) / relative_output_dir)
        cwl_outputs_listing = str(Path(self._volume_output.mount_path) / relative_cwl_outputs_listing)
        stderr_log = str(Path(self._volume_output.mount_path) / relative_stderr_log)

        labels_dict = {"correlation_id": self._calrissian_launch_config.correlation_id}

        calrissian_arguments = (
            self._calrissian_base_arguments
            + self._calrissian_launch_config.get_calrissian_args()
            + [
                "--tmpdir-prefix=" + tmp_dir,
                "--tmp-outdir-prefix",
                tmp_dir,
                "--outdir",
                output_dir,
                "--stdout",
                cwl_outputs_listing,
                "--stderr",
                stderr_log,
                cwl_path,
            ]
            + cwl_arguments
        )

        print(f"create_cwl_job_manifest {calrissian_arguments=}")
        _log.info(f"create_cwl_job_manifest {calrissian_arguments=}")

        container_env_vars = [
            kubernetes.client.V1EnvVar(
                name="CALRISSIAN_POD_NAME",
                value_from=kubernetes.client.V1EnvVarSource(
                    field_ref=kubernetes.client.V1ObjectFieldSelector(field_path="metadata.name")
                ),
            ),
            kubernetes.client.V1EnvVar(
                name="RETRY_ATTEMPTS",  # Otherwise calrissian retry backoff till take 2400sec (40min)
                value="3",
            ),
            kubernetes.client.V1EnvVar(
                name="CALRISSIAN_STREAM_LOGS",  # Otherwise calrissian & logshipper streams logs
                value="NO",
            )
        ]
        if smart_bool(os.environ.get("OPENEO_LOCAL_DEBUGGING", "false")):
            container_env_vars.append(
                kubernetes.client.V1EnvVar(
                    name="CALRISSIAN_DELETE_PODS",  # Debug: keep step pods around so their k8s pod logs can still
                    # be inspected (e.g. via `kubectl logs`) after a failure, since calrissian's own log capturing
                    # (follow_logs) can miss very short-lived step pods
                    value="NO",
                )
            )

        if env_vars:
            container_env_vars.extend(kubernetes.client.V1EnvVar(name=k, value=v) for k, v in env_vars.items())

        container = kubernetes.client.V1Container(
            name=name,
            image=self._calrissian_image,
            image_pull_policy="IfNotPresent",  # Avoid 'Always' as artifactory might be down.
            security_context=self._security_context,
            command=["calrissian"],
            args=calrissian_arguments,
            volume_mounts=[
                kubernetes.client.V1VolumeMount(
                    name=volume_info.name, mount_path=volume_info.mount_path, read_only=read_only
                )
                for volume_info, read_only in volumes
            ]
            + [self._calrissian_launch_config.get_volume_mount()],
            env=container_env_vars,
            resources=self._runner_resource_requirements,
        )
        manifest = kubernetes.client.V1Job(
            metadata=kubernetes.client.V1ObjectMeta(
                name=name,
                namespace=self._namespace,
                labels=labels_dict,
            ),
            spec=kubernetes.client.V1JobSpec(
                template=kubernetes.client.V1PodTemplateSpec(
                    spec=kubernetes.client.V1PodSpec(
                        containers=[container],
                        restart_policy="Never",
                        volumes=[
                            kubernetes.client.V1Volume(
                                name=volume_info.name,
                                persistent_volume_claim=kubernetes.client.V1PersistentVolumeClaimVolumeSource(
                                    claim_name=volume_info.claim_name,
                                    read_only=read_only,
                                ),
                            )
                            for volume_info, read_only in volumes
                        ]
                        + [self._calrissian_launch_config.get_volume()],
                    ),
                    metadata=kubernetes.client.V1ObjectMeta(
                        labels=labels_dict,
                        annotations=self._POD_ANNOTATIONS,
                    ),
                ),
                backoff_limit=self._backoff_limit,
            ),
        )
        return manifest, relative_output_dir, relative_cwl_outputs_listing, relative_stderr_log

    def launch_job_and_wait(
        self,
        manifest: kubernetes.client.V1Job,
        *,
        sleep: float = 5,
        # 12h is also the max timeout for sts tokens. A bit shorter, so the process times out before the sts.
        timeout: float = 60 * 60 * 12 - 120,
    ) -> kubernetes.client.V1Job:
        """
        Launch a k8s job and wait (with active polling) for it to finish.
        """

        k8s_batch = kubernetes.client.BatchV1Api()

        # Launch job.
        job: kubernetes.client.V1Job = k8s_batch.create_namespaced_job(
            namespace=self._namespace,
            body=manifest,
        )
        job_name = job.metadata.name
        _log.info(
            f"Created CWL job {job.metadata.name=} {job.metadata.namespace=} {job.metadata.creation_timestamp=} {job.metadata.uid=}"
        )
        # TODO: add assertions here about successful job creation?

        # Track job status (active polling).
        final_status = None
        try:
            with ContextTimer() as timer:
                while timer.elapsed() < timeout:
                    job = k8s_batch.read_namespaced_job(name=job_name, namespace=self._namespace)
                    debug_print_status = {
                        key: value for key, value in job.status.to_dict().items() if value is not None
                    }
                    if "start_time" in debug_print_status:
                        del debug_print_status["start_time"]
                    _log.info(
                        f"CWL job poll loop: {job_name=} {timer.elapsed()=:.2f}s job.status: {debug_print_status}"
                    )
                    if job.status.failed == 1:
                        final_status = "failed"
                        break
                    if job.status.conditions:
                        if any(c.type == "Failed" and c.status == "True" for c in job.status.conditions):
                            final_status = "failed"
                            break
                        elif any(c.type == "Complete" and c.status == "True" for c in job.status.conditions):
                            final_status = "complete"
                            break
                    time.sleep(sleep)
        except (SystemExit, KeyboardInterrupt):
            _log.info(f"Stopping CWL job: {job_name=}")
            try:
                # Must be sync (no `async_req=True`): the process might exit before an async request is sent.
                k8s_batch.delete_namespaced_job(
                    name=job_name,
                    namespace=self._namespace,
                    propagation_policy="Foreground",  # Make sure the pods in this job get deleted too.
                    _request_timeout=10,
                )
            except Exception as e:
                _log.warning(f"Failed to delete CWL job {job_name=}: {e!r}")
            raise

        _log.info(f"CWL job poll loop done: {job_name=} {timer.elapsed()=:.2f} {final_status=}")
        if final_status == "complete":
            pass
        elif final_status is None:
            raise TimeoutError(f"CWL Job {job_name} did not finish within {timeout}s")
        elif final_status != "complete":
            messages = ""
            if job.status.conditions:
                messages = f" Messages: {set(c.message for c in job.status.conditions)}."
            _log.error(
                f"CWL Job {job_name} failed with {final_status} after {timer.elapsed():.2f}s.{messages}",
                extra={"audience": AUDIENCE_USER},
            )
            raise RuntimeError(
                f"CWL Job {job_name} failed with {final_status=} after {timer.elapsed()=:.2f}s.{messages}"
            )
        else:
            raise ValueError("CWL")

        # TODO #1008 automatic cleanup after success?
        # TODO #1008 automatic cleanup after fail?
        return job

    def get_output_volume_name(self) -> str:
        """Get the actual name of the output volume claim."""
        core_api = kubernetes.client.CoreV1Api()
        pvc = core_api.read_namespaced_persistent_volume_claim(
            name=self._volume_output.claim_name, namespace=self._namespace
        )
        volume_name = pvc.spec.volume_name
        return volume_name

    def _log_cwl_stderr(self, relative_stderr_log: str, cause: Exception) -> None:
        """
        Best-effort attempt to fetch and log the CWL `--stderr` tool log (written to the output volume, see
        `create_cwl_job_manifest`) after a CWL job failure, since the ephemeral step pods (and their
        `kubectl logs`) are typically already gone by the time we notice the failure.
        """
        try:
            output_volume_name = self.get_output_volume_name()
            stderr_result = CalrissianS3Result(
                s3_region=self._s3_region,
                s3_bucket=self._s3_bucket,
                s3_key=f"{output_volume_name}/{relative_stderr_log.strip('/')}",
            )
            stderr_content = stderr_result.read(encoding="utf-8")
            _log.error(f"CWL job failed ({cause}). CWL tool log ({stderr_result.s3_uri()}):\n{stderr_content}")
        except Exception as log_read_exception:
            _log.warning(
                f"CWL job failed ({cause}). Failed to read CWL tool log {relative_stderr_log=}: {log_read_exception}"
            )

    def run_cwl_workflow(
        self,
        cwl_source: CwLSource,
        cwl_arguments: Union[List[str], dict],
        env_vars: Optional[Dict[str, str]] = None,
    ) -> Dict[str, CalrissianS3Result]:
        """
        Run a CWL workflow on Calrissian and return the output as a string.

        :param cwl_source:
        :param cwl_arguments: arguments to pass to the CWL workflow.
        :param env_vars: environment variables set to the pod that runs calrissian these are not passsed to pods spawned
                         by calrissian.
        :return: output of the CWL workflow as a string.
        """
        # Input staging
        source = cwl_source.get_source()
        if source and (
            str(source).lower().startswith(("http://", "https://"))
            or (str(source).lower().startswith(keep_as_url_prefix))
        ):
            # Pass URLs directly to Calrissian (no input staging), so that relative references keep working.
            # Removing keep_as_url_prefix for backwards compatibility.
            cwl_path = str(source).replace(keep_as_url_prefix, "", 1)
        else:
            input_staging_manifest, cwl_path = self.create_input_staging_job_manifest(cwl_source=cwl_source)
            self.launch_job_and_wait(manifest=input_staging_manifest)

        if isinstance(cwl_arguments, dict):
            cwl_source_arguments = CwLSource.from_string(json.dumps(cwl_arguments))

            input_staging_arguments_manifest, cwl_arguments_path = self.create_input_staging_job_manifest(
                cwl_source=cwl_source_arguments
            )
            input_staging_arguments_job = self.launch_job_and_wait(manifest=input_staging_arguments_manifest)
            cwl_arguments = [cwl_arguments_path]

        # CWL job
        cwl_manifest, relative_output_dir, relative_cwl_outputs_listing, relative_stderr_log = (
            self.create_cwl_job_manifest(
                cwl_path=cwl_path,
                cwl_arguments=cwl_arguments,
                env_vars=env_vars,
            )
        )

        # Calrissian secret for launch config file
        self._calrissian_launch_config.create_secret_for_files(job=cwl_manifest.metadata.name)

        try:
            cwl_job = self.launch_job_and_wait(manifest=cwl_manifest)
        except Exception as e:
            if smart_bool(os.environ.get("OPENEO_LOCAL_DEBUGGING", "false")):
                self._log_cwl_stderr(relative_stderr_log=relative_stderr_log, cause=e)
            raise
        self._calrissian_launch_config.cleanup_secret_for_files()

        # Collect results
        _log.info(f"run_cwl_workflow: {relative_cwl_outputs_listing}")
        output_volume_name = self.get_output_volume_name()
        outputs_listing_result = CalrissianS3Result(
            s3_region=self._s3_region,
            s3_bucket=self._s3_bucket,
            s3_key=f"{output_volume_name}/{relative_cwl_outputs_listing.strip('/')}",
        )
        j = json.loads(outputs_listing_result.read())
        outputs_listing_result_paths = parse_cwl_outputs_listing(j)
        prefix = relative_output_dir.strip("/") + "/"
        output_paths = [p[len(prefix) :] if p.startswith(prefix) else p for p in outputs_listing_result_paths]

        results = {
            output_path: CalrissianS3Result(
                s3_region=self._s3_region,
                s3_bucket=self._s3_bucket,
                s3_key=f"{output_volume_name}/{relative_output_dir.strip('/')}/{output_path.strip('/')}",
            )
            for output_path in output_paths
        }
        return results


def parse_cwl_outputs_listing(cwl_outputs_listing: dict) -> List[str]:
    def recurse(obj):
        if isinstance(obj, list):
            list_list = [recurse(item) for item in obj]
            # flatten lists:
            return [item for sublist in list_list for item in sublist]
        if not isinstance(obj, dict):
            # Scalar CWL outputs (e.g. string/int/bool/None) don't reference any files.
            return []
        if obj["class"] == "File":
            return [obj["path"]]
        elif obj["class"] == "Directory":
            list_list = [recurse(item) for item in obj.get("listing", [])]
            # flatten lists:
            return [item for sublist in list_list for item in sublist]
        else:
            raise ValueError(f"Unknown class in CWL output: {obj['class']}")

    results_list = [recurse(cwl_outputs_listing[key]) for key in cwl_outputs_listing.keys()]
    results = [item for sublist in results_list for item in sublist]
    prefix = "/calrissian/output-data/"
    results = [p[len(prefix) :] if p.startswith(prefix) else p for p in results]
    return results


def find_stac_root(paths: set, stac_root_filename: Optional[str] = "catalog.json") -> Optional[str]:
    paths = [Path(p) for p in paths]

    def search(stac_root_filename_local: str):
        matches = [x for x in paths if x.name == stac_root_filename_local]
        if matches:
            if len(matches) > 1:
                _log.warning(f"Multiple STAC root files found: {[str(x) for x in matches]}. Using the first one.")
            return str(matches[0])
        return None

    if stac_root_filename:
        ret = search(stac_root_filename)
        if ret:
            return ret
    ret = search("catalog.json")
    if ret:
        return ret
    ret = search("catalogue.json")
    if ret:
        return ret
    ret = search("collection.json")
    if ret:
        return ret
    return None


def _write_stac_catalog_for_write_assets_result(
    output_dir: Path,
    items: Dict[str, dict],
    collection_id: str,
    presign: Optional[Callable[[List[str]], List[str]]] = None,
) -> Tuple[str, List[str]]:
    """
    Build a minimal but valid STAC collection (collection.json + one Item file per output item)
    from the "items" dict as produced by `SaveResult.write_assets`/`GeopysparkDataCube.write_assets`.

    Without `presign`, all links are relative and the returned hrefs are local paths.

    With `presign` (maps local paths or s3:// URIs to presigned URLs, order preserved),
    every link and asset href is an absolute presigned URL. A relative link resolved against
    a presigned URL would lose the signature, so nothing relative is written in that mode.
    The files are still written to `output_dir`.

    :return: tuple of the catalog href and the item hrefs
    """
    _log.info(f"_write_stac_catalog_for_write_assets_result({output_dir=}, presign={presign is not None}, ...)")
    local_paths = {
        "catalog": output_dir / "catalog.json",
        "collection": output_dir / "collection.json",
        **{f"item:{item_id}": output_dir / f"{item_id}.json" for item_id in items},
    }
    asset_sources = {
        f"asset:{item_id}:{asset_id}": str(asset["href"])
        for item_id, item in items.items()
        for asset_id, asset in item.get("assets", {}).items()
    }
    if presign:
        # Presigning is local and does not need the objects to exist yet,
        # so sign everything up front, including upward (root/parent) link targets.
        # Note: There could be input a delay on when the files behind the signed URL
        # become valid. The mound and the claudferro S3 laulg have some lag.
        sources = {**{k: str(v) for k, v in local_paths.items()}, **asset_sources}
        hrefs = dict(zip(sources.keys(), presign(list(sources.values()))))
    else:
        hrefs = {k: str(v) for k, v in local_paths.items()}
        # All items are stored next to assets in current implementation.
        hrefs.update({k: f"./{Path(v).name}" for k, v in asset_sources.items()})

    stac_items = []
    item_asset_definitions = {}
    bboxes = []

    def _as_datetime(value):
        if value is None or isinstance(value, datetime.datetime):
            return value
        return dateutil.parser.isoparse(value)

    for item_id, item in items.items():
        bbox = item.get("bbox")
        if bbox:
            bboxes.append(bbox)

        # `datetime`/`start_datetime`/`end_datetime` can either be top-level fields or nested
        # under "properties" (as produced by e.g. `GeopysparkDataCube.write_assets`).
        properties = item.get("properties") or {}
        item_datetime = _as_datetime(item.get("datetime") or properties.get("datetime"))
        start_datetime = _as_datetime(item.get("start_datetime") or properties.get("start_datetime"))
        end_datetime = _as_datetime(item.get("end_datetime") or properties.get("end_datetime"))

        extra_properties = {}
        if item_datetime is None:
            if start_datetime is None or end_datetime is None:
                _log.warning(f"No datetime found for STAC item {item_id!r}; falling back to current time.")
                start_datetime = end_datetime = datetime.datetime.now(datetime.timezone.utc)
            extra_properties = {"start_datetime": start_datetime.isoformat(), "end_datetime": end_datetime.isoformat()}

        stac_item = pystac.Item(
            id=item_id,
            geometry=item.get("geometry"),
            bbox=bbox,
            datetime=item_datetime,
            properties=extra_properties,
        )

        for asset_id, asset in item.get("assets", {}).items():
            # STAC 1.1 unifies "eo:bands"/"raster:bands" into a single "bands" field.
            bands = asset.get("bands") or asset.get("raster:bands")
            stac_item.add_asset(
                asset_id,
                pystac.Asset(
                    href=hrefs[f"asset:{item_id}:{asset_id}"],
                    roles=asset.get("roles"),
                    media_type=asset.get("type"),
                    extra_fields=dict_no_none(bands=bands) or None,
                ),
            )
            item_asset_definitions[asset_id] = pystac.extensions.item_assets.AssetDefinition.create(
                title=None,
                description=None,
                media_type=asset.get("type"),
                roles=asset.get("roles"),
            )

        stac_item.set_self_href(hrefs[f"item:{item_id}"])
        stac_items.append(stac_item)

    if bboxes:
        xmins, ymins, xmaxs, ymaxs = zip(*bboxes)
        collection_bbox = [min(xmins), min(ymins), max(xmaxs), max(ymaxs)]
    else:
        collection_bbox = [-180, -90, 180, 90]

    collection = pystac.Collection(
        id=collection_id,
        description=f"STAC metadata for openEO CWL input {collection_id!r}",
        extent=pystac.Extent(
            spatial=pystac.SpatialExtent([collection_bbox]),
            temporal=pystac.TemporalExtent([[None, None]]),
        ),
        license="unknown",
    )
    for stac_item in stac_items:
        collection.add_item(stac_item)
    if item_asset_definitions:
        pystac.extensions.item_assets.ItemAssetsExtension.ext(collection, add_if_missing=True).item_assets = (
            item_asset_definitions
        )
    collection.set_self_href(hrefs["collection"])

    catalog = pystac.Catalog(id="catalog", description=f"STAC metadata for openEO CWL input {collection_id!r}")
    catalog.add_child(collection)
    catalog.set_self_href(hrefs["catalog"])
    if presign:
        # Hierarchical links (root/parent/child/item) become the absolute (presigned) self href of their target.
        catalog.catalog_type = pystac.CatalogType.ABSOLUTE_PUBLISHED
    else:
        # Use relative hierarchical links (root/parent/child/item) instead of absolute paths/URLs.
        catalog.catalog_type = pystac.CatalogType.SELF_CONTAINED

    for stac_item in stac_items:
        stac_item.save_object(include_self_link=False, dest_href=str(local_paths[f"item:{stac_item.id}"]))
    collection.save_object(include_self_link=False, dest_href=str(local_paths["collection"]))
    catalog.save_object(include_self_link=False, dest_href=str(local_paths["catalog"]))

    if ConfigParams().is_ci_context:  # TODO: Move this to unit test
        if presign:
            # validate_all() would follow the presigned links over HTTP.
            for stac_object in [catalog, collection, *stac_items]:
                stac_object.validate()
        else:
            catalog.validate_all()
            collection.validate_all()
    return hrefs["catalog"], [hrefs[f"item:{item_id}"] for item_id in items]


def _cwl_input_presigner(job_id: str) -> Optional[Callable[[List[str]], List[str]]]:
    """
    Build a function that presigns CWL input hrefs (local paths or s3:// URIs of the job bucket)
    against the internal S3 proxy, so that CWL pods can read them without credentials.

    Only for the batch job driver: the S3 proxy credentials are obtained once with the mounted job token
    and the workspace role of the job bucket. Signing itself is local and does not hit the S3 proxy.

    Returns None when the S3 proxy can not be used (e.g. not in a batch job, local development),
    in which case the CWL input is passed as local paths, as before.
    """
    if not in_batch_job_context():
        _log.info("Not presigning CWL input STAC links: not in a batch job context.")
        return None
    bucket = get_backend_config().s3_bucket_name
    bucket_details = BucketDetails.from_name(bucket)
    if not is_workspace_bucket(bucket_details):
        _log.warning(f"Not presigning CWL input STAC links: job bucket {bucket!r} is not a known workspace bucket.")
        return None
    endpoint_url = os.environ.get(s3_config.AWSConfig.S3PROXY_S3_ENDPOINT_URL)
    if not endpoint_url:
        _log.warning("Not presigning CWL input STAC links: no internal S3 proxy endpoint configured.")
        return None

    try:
        creds = sts.get_aws_credentials_for_proxy_for_running_job(
            role_arn=f"arn:openeows:iam:::role/{bucket_details.type_id}",
            session_name="calrissian-cwl-input",
        )
    except S3ProxyDisabled as e:
        _log.warning(f"Not presigning CWL input STAC links: {e!r}")
        return None
    except CredentialsException as e:
        raise RuntimeError(
            "Could not get S3 proxy credentials to presign CWL input links."
            " Is the batch job token missing or older than 48 hours?"
        ) from e

    s3_client = boto3.client(
        "s3",
        endpoint_url=endpoint_url,
        region_name=bucket_details.region,
        config=botocore.config.Config(signature_version="s3v4"),
        **creds.as_client_kwargs(),
    )
    expiration = get_backend_config().calrissian_config.cwl_input_presigned_url_expiration

    def presign_one(href: str) -> str:
        # With the FUSE mounted job bucket, the local job dir is the bucket prefix mounted at the same path.
        s3_uri = href if href.startswith("s3://") else f"s3://{bucket}/{href.lstrip('/')}"
        href_bucket, key = get_bucket_key_from_uri(s3_uri)
        if href_bucket != bucket or not key:
            raise ValueError(f"Can only presign CWL input in job bucket {bucket!r}, got {s3_uri!r}")
        url = create_presigned_url(
            s3_client,
            bucket_name=bucket,
            object_name=key,
            expiration=expiration,
            parameters={"X-Proxy-Head-As-Get": "true"},
        )
        if not url:
            raise RuntimeError(f"Could not presign CWL input {s3_uri!r}")
        return url

    def presign(hrefs: List[str]) -> List[str]:
        return [presign_one(h) for h in hrefs]

    return presign


def _upload_cwl_input_for_local_debugging(output_dir: Path, hrefs: List[str], s3_prefix: str) -> Tuple[str, List[str]]:
    """
    Local debugging (e.g. k3d/minikube with docs/deployment/calrissian-local-minio.yaml):
    CWL pods can't see the local `batch_job_work_dir_root`, so upload the (self-contained) CWL input STAC
    to the public-read Calrissian bucket and return in-cluster URLs for the given local hrefs.
    """
    calrissian_config = get_backend_config().calrissian_config
    bucket = calrissian_config.s3_bucket
    base_url = os.environ.get(
        "CALRISSIAN_LOCAL_S3_URL", f"http://minio-service.{calrissian_config.namespace}.svc:9000"
    ).rstrip("/")
    s3_client = S3ClientBuilder.from_bucket(bucket)
    for path in sorted(p for p in output_dir.rglob("*") if p.is_file()):
        s3_client.upload_file(str(path), bucket, f"{s3_prefix}/{path.relative_to(output_dir).as_posix()}")
    _log.info(f"Uploaded CWL input {output_dir} to s3://{bucket}/{s3_prefix} for local debugging.")

    urls = [f"{base_url}/{bucket}/{s3_prefix}/{Path(h).relative_to(output_dir).as_posix()}" for h in hrefs]
    return urls[0], urls[1:]


def _without_query(url: str) -> str:
    """Strip the query string, e.g. to log a presigned URL without its signature and session token."""
    return urlunsplit(urlsplit(url)._replace(query=""))


def _redact_presigned_urls(value: Any) -> Any:
    if isinstance(value, str) and value.startswith("http"):
        return _without_query(value)
    if isinstance(value, list):
        return [_redact_presigned_urls(v) for v in value]
    if isinstance(value, dict):
        return {k: _redact_presigned_urls(v) for k, v in value.items()}
    return value


def cwl_to_stac(
    cwl_arguments: Union[List[str], dict],
    env: EvalEnv,
    cwl_source: CwLSource,
    direct_s3_mode=False,
) -> str:
    if env and smart_bool(env.get("sync_job", "false")):
        msg = "CWL can only be used for batch jobs."
        if smart_bool(os.environ.get("OPENEO_LOCAL_DEBUGGING", "false")):
            # Running local batch jobs for debugging is hard. So allow debugging with sync jobs.
            _log.warning(msg)
        else:
            raise RuntimeError(msg)
    dry_run_tracer: DryRunDataTracer = env.get(ENV_DRY_RUN_TRACER)
    if dry_run_tracer:
        # TODO: use something else than `dry_run_tracer.load_stac`
        #       to avoid risk on conflict with "regular" load_stac code flows?
        return "dummy"

    presign: Optional[Callable[[List[str]], List[str]]] = None
    presign_resolved = False
    for key in cwl_arguments:
        val = cwl_arguments[key]
        from openeogeotrellis.geopysparkdatacube import GeopysparkDataCube
        if isinstance(val, GeopysparkDataCube):
            save_result = to_save_result(val)  # Is to_save_result needed?
            assert isinstance(save_result, ImageCollectionResult), (
                f"Expected a save_result for CWL argument {key!r}, "
                f"but got a raw {type(val).__name__} that could not be converted to one."
            )

            # `val` was passed in through a `save_result` process node (e.g. to serialize it to disk for
            # this CWL argument), which also registers it in `env[ENV_SAVE_RESULT]` as one of the job's
            # final results. It's only meant as an intermediate input here though, so drop it from there
            # to avoid it leaking into the job's actual output results.
            if env and ENV_SAVE_RESULT in env:
                # [:] makes a shallow copy
                env[ENV_SAVE_RESULT][:] = [r for r in env[ENV_SAVE_RESULT] if getattr(r, "cube", None) is not val]

            correlation_id = get_job_id(default=None) or get_request_id(default=None)
            assert correlation_id

            # TODO: Use more unique key then 'key'
            output_dir = Path(get_backend_config().batch_job_work_dir_root) / correlation_id / "cwl_input" / str(key)
            output_dir.mkdir(parents=True, exist_ok=True)

            if not presign_resolved:
                presign = _cwl_input_presigner(job_id=correlation_id)
                presign_resolved = True

            # Without batch_mode, temporal cubes get stitched into a single spatial GeoTIFF, losing all dates.
            save_result.options = {**save_result.options, "batch_mode": True}
            items = save_result.write_assets(output_dir / "out")
            catalog_href, item_hrefs = _write_stac_catalog_for_write_assets_result(
                output_dir=output_dir,
                items=items,
                collection_id=f"{correlation_id}_{key}",
                presign=presign,
            )

            if presign is None and smart_bool(os.environ.get("OPENEO_LOCAL_DEBUGGING", "false")):
                catalog_href, item_hrefs = _upload_cwl_input_for_local_debugging(
                    output_dir=output_dir,
                    hrefs=[catalog_href, *item_hrefs],
                    s3_prefix=f"cwl_input/{correlation_id}/{key}",
                )

            if cwl_source.is_string_array_input(key):
                # Parameter expects an array of strings: pass the individual STAC item URLs
                # instead of the STAC root/catalog URL.
                cwl_arguments[key] = item_hrefs
            else:
                cwl_arguments[key] = catalog_href
    _log.info("CWL arguments: " + json.dumps(_redact_presigned_urls(cwl_arguments)))
    ensure_kubernetes_config()

    _log.info(f"Loading CWL from {cwl_source=}")

    launcher = CalrissianJobLauncher.from_context(env)
    results = launcher.run_cwl_workflow(
        cwl_source=cwl_source,
        cwl_arguments=cwl_arguments,
    )

    # TODO: provide generic helper to log some info about the results
    for k, v in results.items():
        _log.info(f"result {k!r}: {v.generate_public_url()=} {v.generate_presigned_url()=}")

    stac_root = find_stac_root(set(results.keys()))
    if stac_root is None:
        raise Exception("Could not find stac root.")

    if direct_s3_mode:
        collection_url = results[stac_root].s3_uri()
    else:
        collection_url = results[stac_root].generate_public_url()
    return collection_url
