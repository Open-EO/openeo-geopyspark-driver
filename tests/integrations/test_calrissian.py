import base64
import datetime
import json
import logging
import os
import re
import signal
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, Iterator, List, Optional, Generator
from unittest import mock
from urllib.parse import parse_qs, urlsplit

import dirty_equals
import kubernetes.client
import pystac
import pytest
import yaml

from openeo_driver.utils import EvalEnv
from openeogeotrellis.deploy.batch_job import _raise_system_exit_on_sigterm
from openeogeotrellis.config.integrations.calrissian_config import (
    DEFAULT_CALRISSIAN_IMAGE,
    DEFAULT_CALRISSIAN_RUNNER_RESOURCE_REQUIREMENTS,
    CalrissianConfig,
)
from openeogeotrellis.integrations.calrissian import (
    CalrissianJobLauncher,
    CalrissianLaunchConfigBuilder,
    CalrissianS3Result,
    CwLSource,
    parse_cwl_outputs_listing,
    find_stac_root,
    cwl_to_stac,
    _cwl_input_presigner,
    _redact_presigned_urls,
    _write_stac_catalog_for_write_assets_result,
)
from openeogeotrellis.integrations.s3proxy.sts import STSCredentials
from openeogeotrellis.integrations.s3proxy import sts
from openeogeotrellis.config.s3_config import AWSConfig
from openeogeotrellis.testing import gps_config_overrides
from openeogeotrellis.util.runtime import ENV_VAR_OPENEO_BATCH_JOB_ID
from openeogeotrellis.utils import S3ClientBuilder
from tests.data import get_test_data_file


@pytest.fixture
def generate_unique_id_mock() -> Iterator[str]:
    """Fixture to fix the UUID used in `generate_unique_id`"""
    # TODO: move this mock fixture to a more generic place
    with mock.patch("openeo_driver.utils.uuid") as uuid:
        fake_uuid = "0123456789abcdef0123456789abcdef"
        uuid.uuid4.return_value.hex = fake_uuid
        yield fake_uuid


SIMPLE_CWL_STR = "cwlVersion: v1.0\nclass: CommandLineTool\n"

class TestCalrissianJobLauncher:
    NAMESPACE = "test-calrissian"
    BUCKET = "test-calrissian-bucket"
    AWS_ACCESS_KEY_ID = "akid"
    AWS_SECRET_ACCESS_KEY = "secret"
    AWS_SESSION_TOKEN = "token"
    JOB_NAME = "j-hello123"

    @pytest.fixture
    def s3_calrissian_bucket(self, mock_s3_client) -> Iterator[str]:
        bucket = self.BUCKET
        mock_s3_client.create_bucket(Bucket=bucket, CreateBucketConfiguration={"LocationConstraint": "eu-central-1"})
        yield bucket

    @pytest.fixture
    def mock_sts(self, monkeypatch) -> Iterator[STSCredentials]:
        c = STSCredentials(
            access_key_id=self.AWS_ACCESS_KEY_ID,
            secret_access_key=self.AWS_SECRET_ACCESS_KEY,
            session_token=self.AWS_SESSION_TOKEN,
            expiration=datetime.datetime.now(),
        )

        with mock.patch("openeogeotrellis.integrations.s3proxy.sts._get_aws_credentials_for_proxy") as g:
            g.return_value = c
            yield c

    @pytest.fixture
    def calrissian_launch_config(self):
        yield CalrissianLaunchConfigBuilder(
            config=CalrissianConfig(s3_bucket=self.BUCKET),
            correlation_id="r-12345678",
        )

    def test_create_input_staging_job_manifest(
        self, generate_unique_id_mock, s3_calrissian_bucket, calrissian_launch_config
    ):
        launcher = CalrissianJobLauncher(
            launch_config=calrissian_launch_config,
            namespace=self.NAMESPACE,
            name_base="r-1234",
            s3_bucket=s3_calrissian_bucket,
        )

        manifest, cwl_path = launcher.create_input_staging_job_manifest(
            cwl_source=CwLSource.from_string("class: Dummy")
        )

        assert cwl_path == "/calrissian/input-data/r-1234-cal-inp-01234567.cwl"

        assert isinstance(manifest, kubernetes.client.V1Job)
        manifest_dict = manifest.to_dict()

        assert manifest_dict["metadata"] == dirty_equals.IsPartialDict(
            {
                "name": "r-1234-cal-inp-01234567",
                "namespace": self.NAMESPACE,
            }
        )
        assert manifest_dict["spec"] == dirty_equals.IsPartialDict(
            {
                "backoff_limit": 1,
            }
        )
        assert manifest_dict["spec"]["template"]["spec"] == dirty_equals.IsPartialDict(
            {
                "containers": [
                    dirty_equals.IsPartialDict(
                        {
                            "name": "r-1234-cal-inp-01234567",
                            "image": "alpine:3",
                            "image_pull_policy": "IfNotPresent",
                            "command": ["/bin/sh"],
                            "args": [
                                "-c",
                                'set -euxo pipefail; printf "%s" "$@" | base64 -d > /calrissian/input-data/r-1234-cal-inp-01234567.cwl',
                                "sh",
                                base64.b64encode(b"class: Dummy").decode("ascii"),
                            ],
                            "volume_mounts": [
                                dirty_equals.IsPartialDict(
                                    {
                                        "mount_path": "/calrissian/input-data",
                                        "name": "calrissian-input-data",
                                        "read_only": False,
                                    }
                                ),
                            ],
                            "resources": dirty_equals.IsPartialDict(
                                CalrissianJobLauncher._HARD_CODED_STAGE_JOB_RESOURCES
                            ),
                        }
                    )
                ],
                "volumes": [
                    dirty_equals.IsPartialDict(
                        {
                            "name": "calrissian-input-data",
                            "persistent_volume_claim": {"claim_name": "calrissian-input-data", "read_only": False},
                        }
                    ),
                ],
            }
        )

    def test_create_cwl_job_manifest(self, generate_unique_id_mock, calrissian_launch_config):
        launcher = CalrissianJobLauncher(
            launch_config=calrissian_launch_config, namespace=self.NAMESPACE, name_base="r-123"
        )

        manifest, output_dir, cwl_outputs_listing, stderr_log = launcher.create_cwl_job_manifest(
            cwl_path="/calrissian/input-data/r-1234-cal-inp-01234567.cwl",
            cwl_arguments=["--message", "Howdy Earth!"],
        )

        assert output_dir == "r-123-cal-cwl-01234567"
        assert cwl_outputs_listing == "r-123-cal-cwl-01234567.cwl-outputs.json"
        assert stderr_log == "r-123-cal-cwl-01234567.cwl-stderr.log"

        assert isinstance(manifest, kubernetes.client.V1Job)
        manifest_dict = manifest.to_dict()

        assert manifest_dict["metadata"] == dirty_equals.IsPartialDict(
            {
                "name": "r-123-cal-cwl-01234567",
                "namespace": self.NAMESPACE,
            }
        )
        assert manifest_dict["spec"] == dirty_equals.IsPartialDict(
            {
                "backoff_limit": 1,
            }
        )
        assert manifest_dict["spec"]["template"]["spec"] == dirty_equals.IsPartialDict(
            {
                "containers": [
                    dirty_equals.IsPartialDict(
                        {
                            "name": "r-123-cal-cwl-01234567",
                            "image": DEFAULT_CALRISSIAN_IMAGE,
                            "image_pull_policy": "IfNotPresent",
                            "command": ["calrissian"],
                            "args": dirty_equals.Contains(
                                "--tmp-outdir-prefix",
                                "/calrissian/tmpout/",
                                "--outdir",
                                "/calrissian/output-data/r-123-cal-cwl-01234567",
                                "--stdout",
                                "/calrissian/output-data/r-123-cal-cwl-01234567.cwl-outputs.json",
                                "/calrissian/input-data/r-1234-cal-inp-01234567.cwl",
                                "--message",
                                "Howdy Earth!",
                            ),
                            "volume_mounts": dirty_equals.Contains(
                                dirty_equals.IsPartialDict(
                                    {
                                        "mount_path": "/calrissian/input-data",
                                        "name": "calrissian-input-data",
                                        "read_only": True,
                                    }
                                ),
                                dirty_equals.IsPartialDict(
                                    {
                                        "mount_path": "/calrissian/tmpout",
                                        "name": "calrissian-tmpout",
                                        "read_only": False,
                                    }
                                ),
                                dirty_equals.IsPartialDict(
                                    {
                                        "mount_path": "/calrissian/output-data",
                                        "name": "calrissian-output-data",
                                        "read_only": False,
                                    }
                                ),
                            ),
                        }
                    )
                ],
                "volumes": dirty_equals.Contains(
                    dirty_equals.IsPartialDict(
                        {
                            "name": "calrissian-input-data",
                            "persistent_volume_claim": {"claim_name": "calrissian-input-data", "read_only": True},
                        }
                    ),
                    dirty_equals.IsPartialDict(
                        {
                            "name": "calrissian-tmpout",
                            "persistent_volume_claim": {"claim_name": "calrissian-tmpout", "read_only": False},
                        }
                    ),
                    dirty_equals.IsPartialDict(
                        {
                            "name": "calrissian-output-data",
                            "persistent_volume_claim": {"claim_name": "calrissian-output-data", "read_only": False},
                        }
                    ),
                ),
            }
        )

    def test_create_cwl_job_manifest_base_arguments(self, generate_unique_id_mock, calrissian_launch_config):
        launcher = CalrissianJobLauncher(
            launch_config=calrissian_launch_config,
            namespace=self.NAMESPACE,
            name_base="r-123",
            calrissian_base_arguments=["--max-ram", "64kB", "--max-cores", "42", "--flavor", "chocolate"],
        )

        manifest, output_dir, cwl_outputs_listing, stderr_log = launcher.create_cwl_job_manifest(
            cwl_path="/calrissian/input-data/r-1234-cal-inp-01234567.cwl",
            cwl_arguments=["--message", "Howdy Earth!"],
        )

        assert isinstance(manifest, kubernetes.client.V1Job)
        manifest_dict = manifest.to_dict()

        assert manifest_dict["spec"]["template"]["spec"]["containers"] == [
            dirty_equals.IsPartialDict(
                {
                    "name": "r-123-cal-cwl-01234567",
                    "command": ["calrissian"],
                    "args": dirty_equals.Contains(
                        "--max-ram",
                        "64kB",
                        "--max-cores",
                        "42",
                        "--flavor",
                        "chocolate",
                        "--tmp-outdir-prefix",
                        "/calrissian/tmpout/",
                        "--outdir",
                        "/calrissian/output-data/r-123-cal-cwl-01234567",
                        "--stdout",
                        "/calrissian/output-data/r-123-cal-cwl-01234567.cwl-outputs.json",
                        "/calrissian/input-data/r-1234-cal-inp-01234567.cwl",
                        "--message",
                        "Howdy Earth!",
                    ),
                }
            )
        ]

    @pytest.fixture()
    def k8s_core_v1_api(self):
        """Mock k8s interactions with CoreV1API but don't do special checks"""
        with mock.patch("kubernetes.client.CoreV1Api") as CoreV1Api:
            yield CoreV1Api

    @pytest.fixture()
    def k8s_pvc_api(self, k8s_core_v1_api):
        """Mock for PVC API in kubernetes.client.CoreV1Api"""
        pvc_to_volume_name = {
            "calrissian-output-data": "1234-abcd-5678-efgh",
        }

        def read_namespaced_persistent_volume_claim(name: str, namespace: str):
            assert namespace == self.NAMESPACE
            return kubernetes.client.V1PersistentVolumeClaim(
                spec=kubernetes.client.V1PersistentVolumeClaimSpec(volume_name=pvc_to_volume_name[name])
            )

        k8s_core_v1_api.return_value.read_namespaced_persistent_volume_claim = read_namespaced_persistent_volume_claim

    @pytest.fixture()
    def k8s_secret_api_verify_mocked_sts(self, k8s_core_v1_api, mock_sts):
        def create_namespaced_secret(namespace: str, body: kubernetes.client.V1Secret):
            assert namespace == self.NAMESPACE
            assert CalrissianLaunchConfigBuilder._ENVIRONMENT_FILE in body.string_data
            env = yaml.safe_load(body.string_data[CalrissianLaunchConfigBuilder._ENVIRONMENT_FILE])
            for cred_part in ["AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"]:
                assert cred_part in env
                assert getattr(self, cred_part) == env[cred_part]
            assert env["AWS_REGION"] == "eodata"
            assert env["AWS_DEFAULT_REGION"] == "eodata"

        k8s_core_v1_api.return_value.create_namespaced_secret = create_namespaced_secret
        yield

    def test_get_output_volume_name(self, k8s_pvc_api, calrissian_launch_config):
        launcher = CalrissianJobLauncher(
            launch_config=calrissian_launch_config, namespace=self.NAMESPACE, name_base="r-123"
        )
        assert launcher.get_output_volume_name() == "1234-abcd-5678-efgh"

    @pytest.fixture()
    def k8s_batch_api(self):
        """mock for kubernetes.client.BatchV1Api"""

        class BatchV1Api:
            def __init__(self):
                self.jobs: Dict[str, kubernetes.client.V1Job] = {}

            def create_namespaced_job(self, namespace: str, body: kubernetes.client.V1Job):
                assert body.metadata.namespace == namespace
                job = kubernetes.client.V1Job(metadata=body.metadata)
                self.jobs[job.metadata.name] = job
                return job

            def read_namespaced_job(self, name: str, namespace: str):
                assert name in self.jobs
                assert self.jobs[name].metadata.namespace == namespace
                if "instant-fail" in name:
                    return kubernetes.client.V1Job(
                        metadata=self.jobs[name].metadata,
                        status=kubernetes.client.V1JobStatus(
                            failed=1,
                        ),
                    )
                else:
                    return kubernetes.client.V1Job(
                        metadata=self.jobs[name].metadata,
                        status=kubernetes.client.V1JobStatus(
                            # TODO: way to specify timeline of job conditions?
                            conditions=[kubernetes.client.V1JobCondition(type="Complete", status="True")]
                        ),
                    )

        with mock.patch("kubernetes.client.BatchV1Api", new=BatchV1Api):
            yield

    def test_launch_job_and_wait_basic(self, k8s_batch_api, caplog, calrissian_launch_config):
        launcher = CalrissianJobLauncher(
            launch_config=calrissian_launch_config, namespace=self.NAMESPACE, name_base="r-456"
        )
        job_manifest = kubernetes.client.V1Job(
            metadata=kubernetes.client.V1ObjectMeta(name="cal-123", namespace=self.NAMESPACE)
        )
        result = launcher.launch_job_and_wait(manifest=job_manifest)
        assert isinstance(result, kubernetes.client.V1Job)

        assert caplog.messages[-1] == dirty_equals.IsStr(regex=".*job_name='cal-123'.*final_status='complete'.*")

    def test_launch_job_and_wait_fail(self, k8s_batch_api, caplog, calrissian_launch_config):
        launcher = CalrissianJobLauncher(
            launch_config=calrissian_launch_config, namespace=self.NAMESPACE, name_base="r-456"
        )
        job_manifest = kubernetes.client.V1Job(
            metadata=kubernetes.client.V1ObjectMeta(name="cal-123-instant-fail", namespace=self.NAMESPACE)
        )
        with pytest.raises(RuntimeError, match=re.compile(r"CWL Job.*")) as e_info:
            launcher.launch_job_and_wait(manifest=job_manifest)
        [record] = [r for r in caplog.records if "CWL Job cal-123-instant-fail failed" in r.getMessage()]
        assert record.levelname == "ERROR"
        assert record.audience == "user"

    def test_launch_job_and_wait_sigterm_deletes_job(self, calrissian_launch_config):
        """Driver pod getting SIGTERM (e.g. node eviction) should not leave orphaned CWL jobs."""
        batch_api = mock.Mock()
        batch_api.create_namespaced_job.side_effect = lambda namespace, body: body
        batch_api.read_namespaced_job.side_effect = lambda name, namespace: os.kill(os.getpid(), signal.SIGTERM)

        launcher = CalrissianJobLauncher(
            launch_config=calrissian_launch_config, namespace=self.NAMESPACE, name_base="r-456"
        )
        job_manifest = kubernetes.client.V1Job(
            metadata=kubernetes.client.V1ObjectMeta(name="cal-123", namespace=self.NAMESPACE)
        )
        original_handler = signal.signal(signal.SIGTERM, _raise_system_exit_on_sigterm)
        try:
            with mock.patch("kubernetes.client.BatchV1Api", return_value=batch_api):
                with pytest.raises(SystemExit) as e_info:
                    launcher.launch_job_and_wait(manifest=job_manifest)
        finally:
            signal.signal(signal.SIGTERM, original_handler)

        assert e_info.value.code == 143
        batch_api.delete_namespaced_job.assert_called_once_with(
            name="cal-123", namespace=self.NAMESPACE, propagation_policy="Foreground", _request_timeout=10
        )

    def test_run_cwl_workflow_basic(
        self,
        k8s_pvc_api,
        k8s_batch_api,
        generate_unique_id_mock,
        caplog,
        s3_calrissian_bucket,
        calrissian_launch_config,
    ):
        launcher = CalrissianJobLauncher(
            launch_config=calrissian_launch_config,
            namespace=self.NAMESPACE,
            name_base="r-456",
            s3_region="tatooine-east-1",
            s3_bucket=s3_calrissian_bucket,
        )
        # mock calrissian output listing file in S3
        S3ClientBuilder.from_bucket(s3_calrissian_bucket).put_object(
            Bucket=s3_calrissian_bucket,
            Key="1234-abcd-5678-efgh/r-456-cal-cwl-01234567.cwl-outputs.json",
            Body=get_test_data_file("parse_cwl_outputs_listing/cwl_outputs_listing_txt.json").open(mode="rb"),
        )
        res = launcher.run_cwl_workflow(
            cwl_source=CwLSource.from_string("class: Dummy"),
            cwl_arguments=["--message", "Howdy Earth!"],
        )
        assert res == {
            "output.txt": CalrissianS3Result(
                s3_region="tatooine-east-1",
                s3_bucket=s3_calrissian_bucket,
                s3_key="1234-abcd-5678-efgh/r-456-cal-cwl-01234567/output.txt",
            ),
        }

    def test_run_cwl_workflow_request_too_much(self, calrissian_launch_config):
        launcher = CalrissianJobLauncher(
            launch_config=calrissian_launch_config,
            namespace=self.NAMESPACE,
            name_base="r-456",
            s3_region="tatooine-east-1",
        )
        cwl = CwLSource.from_resource(anchor="openeogeotrellis.integrations", path="cwl/request_too_much_1.cwl")
        with pytest.raises(ValueError):
            launcher.run_cwl_workflow(
                cwl_source=cwl,
                cwl_arguments=[],
            )

    @pytest.fixture()
    def job_context(self, monkeypatch, tmp_path):
        monkeypatch.setenv(ENV_VAR_OPENEO_BATCH_JOB_ID, self.JOB_NAME)
        cfg_dir = tmp_path / "config"
        cfg_dir.mkdir()
        with open(cfg_dir / "token", "w") as token_fh:
            token_fh.write("secretToken134")
        with gps_config_overrides(batch_job_config_dir=cfg_dir):
            yield

    def test_from_context(
        self,
        monkeypatch,
        generate_unique_id_mock,
        s3_calrissian_bucket,
        k8s_core_v1_api,
        calrissian_launch_config,
        mock_sts,
        job_context,
    ):
        calrissian_config = CalrissianConfig(
            namespace="namezpace",
            input_staging_image="albino:3.14",
            s3_bucket=s3_calrissian_bucket,
        )

        with gps_config_overrides(calrissian_config=calrissian_config):
            launcher = CalrissianJobLauncher.from_context()
            manifest, cwl_path = launcher.create_input_staging_job_manifest(
                cwl_source=CwLSource.from_string("class: Dummy")
            )

        assert cwl_path == "/calrissian/input-data/j-hello123-cal-inp-01234567.cwl"

        assert isinstance(manifest, kubernetes.client.V1Job)
        manifest_dict = manifest.to_dict()
        assert manifest_dict["metadata"] == dirty_equals.IsPartialDict(
            {
                "name": "j-hello123-cal-inp-01234567",
                "namespace": "namezpace",
            }
        )
        assert manifest_dict["spec"]["template"]["spec"] == dirty_equals.IsPartialDict(
            {
                "containers": [
                    dirty_equals.IsPartialDict(
                        {
                            "name": "j-hello123-cal-inp-01234567",
                            "image": "albino:3.14",
                        }
                    )
                ]
            }
        )

    def test_from_context_sets_environment_variables(
        self,
        monkeypatch,
        generate_unique_id_mock,
        s3_calrissian_bucket,
        k8s_core_v1_api,
        calrissian_launch_config,
        mock_sts,
        job_context,
    ):
        calrissian_config = CalrissianConfig(
            namespace="namezpace",
            input_staging_image="albino:3.14",
            s3_bucket=s3_calrissian_bucket,
        )

        with gps_config_overrides(calrissian_config=calrissian_config):
            launcher = CalrissianJobLauncher.from_context()
            manifest, output_dir, cwl_outputs_listing, stderr_log = launcher.create_cwl_job_manifest(
                cwl_path="/calrissian/input-data/r-1234-cal-inp-01234567.cwl",
                cwl_arguments=["--message", "Howdy Earth!"],
            )

        assert isinstance(manifest, kubernetes.client.V1Job)
        manifest_dict = manifest.to_dict()

        pod_template_spec = manifest_dict["spec"]["template"]["spec"]

        assert pod_template_spec["containers"] == [
            dirty_equals.IsPartialDict(
                {
                    "name": "j-hello123-cal-cwl-01234567",
                    "command": ["calrissian"],
                    "args": dirty_equals.Contains(
                        "--pod-env-vars",
                        "/calrissian/config/environment.yaml",
                        "--message",
                        "Howdy Earth!",
                    ),
                }
            )
        ]
        assert pod_template_spec["volumes"] == dirty_equals.Contains(
            dirty_equals.IsPartialDict(
                {
                    "name": "calrissian-launch-config",
                    "secret": dirty_equals.IsPartialDict({"secret_name": self.JOB_NAME}),
                }
            )
        )

        assert pod_template_spec["containers"][0]["volume_mounts"] == dirty_equals.Contains(
            dirty_equals.IsPartialDict(
                {
                    "mount_path": "/calrissian/config",
                    "name": "calrissian-launch-config",
                    "read_only": True,
                }
            )
        )

    def test_launch_from_context_passes_sts_values(
        self,
        monkeypatch,
        generate_unique_id_mock,
        s3_calrissian_bucket,
        k8s_batch_api,
        k8s_secret_api_verify_mocked_sts,
        k8s_pvc_api,
        calrissian_launch_config,
        job_context,
    ):
        calrissian_config = CalrissianConfig(
            namespace=self.NAMESPACE,
            input_staging_image="albino:3.14",
            s3_bucket=s3_calrissian_bucket,
        )

        with gps_config_overrides(calrissian_config=calrissian_config):
            launcher = CalrissianJobLauncher.from_context()

            # Mock calrissian output listing file in S3.
            S3ClientBuilder.from_bucket(s3_calrissian_bucket).put_object(
                Bucket=s3_calrissian_bucket,
                Key="1234-abcd-5678-efgh/j-hello123-cal-cwl-01234567.cwl-outputs.json",
                Body=get_test_data_file("parse_cwl_outputs_listing/cwl_outputs_listing_txt.json").open(mode="rb"),
            )

            launcher.run_cwl_workflow(
                cwl_source=CwLSource.from_string("class: Dummy"),
                cwl_arguments=["--message", "Howdy Earth!"],
            )

    def test_from_context_sets_container_resources(
        self,
        monkeypatch,
        generate_unique_id_mock,
        s3_calrissian_bucket,
        k8s_core_v1_api,
        calrissian_launch_config,
        mock_sts,
        job_context,
    ) -> None:
        @dataclass
        class TestCase:
            description: str
            givenConfigRunnerRequirents: Optional[dict]
            expectedResourcesDict: dict

        testcases = [
            TestCase(
                description="ConfigOverrides should be set",
                givenConfigRunnerRequirents=dict(limits={"memory": "10Mi"}, requests={"cpu": "1m", "memory": "10Mi"}),
                expectedResourcesDict={"limits": {"memory": "10Mi"}, "requests": {"memory": "10Mi", "cpu": "1m"}},
            ),
            TestCase(
                description="If no config overrides we expect the defaults to be set",
                givenConfigRunnerRequirents=None,
                expectedResourcesDict=DEFAULT_CALRISSIAN_RUNNER_RESOURCE_REQUIREMENTS,
            ),
        ]

        for testcase in testcases:
            calrissian_config = CalrissianConfig(
                namespace="namezpace",
                input_staging_image="albino:3.14",
                s3_bucket=s3_calrissian_bucket,
                runner_resource_requirements=testcase.givenConfigRunnerRequirents,
            )

            with gps_config_overrides(calrissian_config=calrissian_config):
                launcher = CalrissianJobLauncher.from_context()
                manifest, output_dir, cwl_outputs_listing, stderr_log = launcher.create_cwl_job_manifest(
                    cwl_path="/calrissian/input-data/r-1234-cal-inp-01234567.cwl",
                    cwl_arguments=["--message", "Howdy Earth!"],
                )

            assert isinstance(manifest, kubernetes.client.V1Job)
            manifest_dict = manifest.to_dict()

            pod_template_spec = manifest_dict["spec"]["template"]["spec"]

            assert pod_template_spec["containers"] == [
                dirty_equals.IsPartialDict(
                    {
                        "name": "j-hello123-cal-cwl-01234567",
                        "command": ["calrissian"],
                        "args": dirty_equals.Contains(
                            "--pod-env-vars",
                            "/calrissian/config/environment.yaml",
                            "--message",
                            "Howdy Earth!",
                        ),
                        "resources": dirty_equals.IsPartialDict(testcase.expectedResourcesDict),
                    }
                )
            ]

    def test_no_sync(self):
        env = EvalEnv({"sync_job": "true"})
        # Sync jobs are disabled for CWL, as it has no credit tracking.
        with pytest.raises(RuntimeError):
            cwl_to_stac(
                cwl_arguments=[],
                env=env,
                cwl_source=CwLSource.from_string("class: Dummy"),
            )

    def test_write_stac_catalog_for_write_assets_result(self, tmp_path):
        stac_root, item_hrefs = _write_stac_catalog_for_write_assets_result(
            output_dir=tmp_path,
            items={
                "916537ca-071f-4c2b-8f0f-791a607eb67f": {
                    "id": "916537ca-071f-4c2b-8f0f-791a607eb67f",
                    "geometry": {
                        "type": "Polygon",
                        "coordinates": [
                            [[5.125, 51.1875], [5.125, 51.25], [5.0625, 51.25], [5.0625, 51.1875], [5.125, 51.1875]]
                        ],
                    },
                    "bbox": [5.0625, 51.1875, 5.125, 51.25],
                    "assets": {
                        "openEO": {
                            "href": "/data/projects/OpenEO/r-26072216284543f2afad5bc9aa90936f/cwl_input/datacube_s2/openEO.tif",
                            "type": "image/tiff; application=geotiff",
                            "roles": ["data"],
                            "nodata": "NaN",
                            "proj:bbox": [5.0625, 51.1875, 5.125, 51.25],
                            "proj:shape": [1, 1],
                            "proj:epsg": 4326,
                            "bands": [{"name": "Longitude"}, {"name": "Latitude"}, {"name": "Day"}],
                            "geometry": {
                                "type": "Polygon",
                                "coordinates": [
                                    [
                                        [5.125, 51.1875],
                                        [5.125, 51.25],
                                        [5.0625, 51.25],
                                        [5.0625, 51.1875],
                                        [5.125, 51.1875],
                                    ]
                                ],
                            },
                            "bbox": [5.0625, 51.1875, 5.125, 51.25],
                        }
                    },
                }
            },
            collection_id="test_write_stac_catalog_for_write_assets_result",
        )
        assert stac_root == str(tmp_path / "catalog.json")
        assert item_hrefs == [str(tmp_path / "916537ca-071f-4c2b-8f0f-791a607eb67f.json")]
        pystac.Catalog.from_file(stac_root).validate_all()
        files = [f for f in os.listdir(tmp_path) if os.path.isfile(os.path.join(tmp_path, f))]
        for file in files:
            content = Path(os.path.join(tmp_path, file)).read_text()
            assert "/data/projects/OpenEO/" not in content, "Links should be relative"
            assert '"/' not in content, "Links should not start with slash"

    def test_datacube_to_cwl_argument(self, api110, tmp_path):
        from openeogeotrellis.backend import GpsUdfRuntimes
        from openeogeotrellis.deploy.run_graph_locally import run_graph_locally
        import glob
        import rasterio

        example_collection_json = str(
            Path(__file__).parents[2] / "docker" / "local_batch_job" / "example_stac_catalog" / "collection.json"
        )

        process_graph = {
            "loadcollection1": {
                "process_id": "load_collection",
                "arguments": {
                    "bands": ["Longitude", "Latitude", "Day"],
                    "id": "TestCollection-LonLat16x16",
                    "spatial_extent": {"east": 5.08, "north": 51.22, "south": 51.215, "west": 5.07},
                    "temporal_extent": ["2023-06-01", "2023-06-20"],
                },
            },
            "saveresult1": {
                "process_id": "save_result",
                "arguments": {"data": {"from_node": "loadcollection1"}, "format": "GTiff", "options": {}},
            },
            "runudf1": {
                "process_id": "run_udf",
                "arguments": {
                    "context": {"datacube_s2": {"from_node": "saveresult1"}},
                    "data": None,
                    "runtime": "EOAP-CWL",
                    "udf": SIMPLE_CWL_STR,
                },
                "result": True,
            },
        }

        fake_result = mock.Mock()
        fake_result.generate_public_url.return_value = example_collection_json
        fake_result.generate_presigned_url.return_value = example_collection_json

        # Ensure "EOAP-CWL" is a recognized UDF runtime regardless of `is_kube_deploy`/`OPENEO_LOCAL_DEBUGGING`
        # config in the test environment.
        fake_udf_runtimes = {
            "EOAP-CWL": {
                "default": "1",
                "title": "EOAP-CWL",
                "type": "language",
                "versions": {"1": {"libraries": {}}},
            }
        }

        fake_launcher = mock.Mock()
        fake_launcher.run_cwl_workflow.return_value = {example_collection_json: fake_result}

        with mock.patch.object(CalrissianJobLauncher, "from_context", return_value=fake_launcher), mock.patch.object(
            GpsUdfRuntimes, "get_udf_runtimes", return_value=fake_udf_runtimes
        ), mock.patch("openeogeotrellis.integrations.calrissian.ensure_kubernetes_config"), gps_config_overrides(
            batch_job_work_dir_root=str(tmp_path)
        ):
            run_graph_locally(process_graph=process_graph, output_dir=tmp_path)

        # The CWL job should have received the "datacube_s2" context argument
        # as a string (path/URL to the STAC catalog written for it), not the raw datacube object.
        fake_launcher.run_cwl_workflow.assert_called_once()
        cwl_arguments = fake_launcher.run_cwl_workflow.call_args.kwargs["cwl_arguments"]
        assert isinstance(cwl_arguments["datacube_s2"], str)

        # The temporal input cube should be passed as one STAC item per date, not stitched into a single one.
        [cwl_input_collection] = glob.glob(str(tmp_path / "*" / "cwl_input" / "datacube_s2" / "collection.json"))
        cwl_input_item_links = [
            l for l in json.loads(Path(cwl_input_collection).read_text())["links"] if l["rel"] == "item"
        ]
        assert len(cwl_input_item_links) > 1

        files = list(glob.glob(str(tmp_path / "*.tif")))
        print(files)
        output_file = files[0]

        with rasterio.open(output_file) as ds:
            # dummy_stac.cwl should return a catalog with B04, B03, B02 bands, ignoring the input argument.
            print(ds.descriptions)
            assert ds.descriptions == ("B04", "B03", "B02")


class TestCalrissianS3Result:
    @pytest.fixture
    def s3_output(self, mock_s3_client):
        bucket = "the-bucket"
        mock_s3_client.create_bucket(Bucket=bucket, CreateBucketConfiguration={"LocationConstraint": "eu-central-1"})
        key = "path/to/output.txt"
        mock_s3_client.put_object(Bucket=bucket, Key=key, Body="Howdy, Earth!")
        yield bucket, key

    def test_s3_uri(self):
        result = CalrissianS3Result(s3_bucket="bucky", s3_key="path/to/collection.json")
        assert result.s3_uri() == "s3://bucky/path/to/collection.json"

    def test_read(self, s3_output):
        bucket, key = s3_output
        result = CalrissianS3Result(s3_bucket=bucket, s3_key=key)
        assert result.read() == b"Howdy, Earth!"

    def test_read_encoding(self, s3_output):
        bucket, key = s3_output
        result = CalrissianS3Result(s3_bucket=bucket, s3_key=key)
        assert result.read(encoding="utf-8") == "Howdy, Earth!"

    def test_generate_presigned_url(self, s3_output, monkeypatch):
        url_start = os.environ["SWIFT_URL"]
        bucket, key = s3_output
        result = CalrissianS3Result(s3_bucket=bucket, s3_key=key)
        assert result.generate_presigned_url() == dirty_equals.IsStr(
            regex=url_start + r"/the-bucket/path/to/output.txt\?AWSAccessKeyId=.*"
        ) or result.generate_presigned_url() == dirty_equals.IsStr(
            regex=url_start + r"/the-bucket/path/to/output.txt\?X-Amz-Algorithm=.*"
        )

    def test_generate_public_url(self, s3_output, monkeypatch):
        s3_endpoint = os.getenv("SWIFT_URL")
        bucket, key = s3_output
        result = CalrissianS3Result(s3_bucket=bucket, s3_key=key)
        assert result.generate_public_url() == f"{s3_endpoint}/the-bucket/path/to/output.txt"

    def test_download(self, s3_output, tmp_path):
        bucket, key = s3_output
        result = CalrissianS3Result(s3_bucket=bucket, s3_key=key)
        path = tmp_path / "result.data"
        result.download(path)
        assert path.read_bytes() == b"Howdy, Earth!"

    def test_download_to_dir(self, s3_output, tmp_path):
        bucket, key = s3_output
        result = CalrissianS3Result(s3_bucket=bucket, s3_key=key)
        folder = tmp_path / "data"
        folder.mkdir(parents=True)
        path = result.download(target=folder)
        assert path.relative_to(folder) == Path("output.txt")
        assert path.read_bytes() == b"Howdy, Earth!"


class TestCwlSource:
    def test_from_string(self):
        content = SIMPLE_CWL_STR
        cwl = CwLSource.from_string(content=content)
        assert cwl.get_content() == SIMPLE_CWL_STR

    def test_from_string_auto_dedent(self):
        content = """
            cwlVersion: v1.0
            class: CommandLineTool
            inputs:
                message:
                    type: string
        """
        cwl = CwLSource.from_string(content=content)
        expected = "\ncwlVersion: v1.0\nclass: CommandLineTool\ninputs:\n    message:\n        type: string\n"
        assert cwl.get_content() == expected

    def test_from_path(self, tmp_path):
        path = tmp_path / "dummy.cwl"
        path.write_text(SIMPLE_CWL_STR)
        cwl = CwLSource.from_path(path=path)
        assert cwl.get_content() == SIMPLE_CWL_STR

    def test_from_url(self, requests_mock):
        url = "https://example.com/dummy.cwl"
        requests_mock.get(url, text=SIMPLE_CWL_STR)
        cwl = CwLSource.from_url(url=url)
        assert cwl.get_content() == SIMPLE_CWL_STR

    def test_from_resource(self):
        cwl = CwLSource.from_resource(anchor="openeogeotrellis.integrations", path="cwl/hello.cwl")
        assert "Hello World" in cwl.get_content()

    @pytest.mark.parametrize(
        ["cwl_yaml", "input_name", "expected"],
        [
            ("inputs:\n  message:\n    type: string\n", "message", False),
            ("inputs:\n  message: string\n", "message", False),
            ("inputs:\n  items:\n    type: string[]\n", "items", True),
            ("inputs:\n  items: string[]\n", "items", True),
            (
                "inputs:\n  items:\n    type:\n      type: array\n      items: string\n",
                "items",
                True,
            ),
            ('inputs:\n  items:\n    type: ["null", "string[]"]\n', "items", True),
            ('inputs:\n  items:\n    type: ["null", "string"]\n', "items", False),
            ("inputs:\n  message:\n    type: string\n", "does-not-exist", False),
        ],
    )
    def test_is_string_array_input(self, cwl_yaml, input_name, expected):
        cwl = CwLSource.from_string("class: CommandLineTool\n" + cwl_yaml)
        assert cwl.is_string_array_input(input_name) is expected

    @pytest.mark.parametrize(
        ["cwl_path", "expected_memory"],
        [
            ("cwl/request_too_much_1.cwl", 999000),
            ("cwl/request_too_much_2.cwl", 999000),
            ("cwl/request_too_much_3.cwl", 999000),
            ("cwl/hello.cwl", -1),
            ("cwl/multistep.cwl", 7000),
        ],
    )
    def test_request_too_much(self, cwl_path, expected_memory):
        cwl = CwLSource.from_resource(anchor="openeogeotrellis.integrations", path=cwl_path)
        max_memory = cwl.estimate_max_memory_usage()
        print(f"{max_memory=}")
        print(f"{expected_memory=}")
        assert max_memory == expected_memory


class TestCalrissianUtils:
    def test_parse_cwl_outputs_listing_directory(self):
        results = parse_cwl_outputs_listing(
            json.load(get_test_data_file("parse_cwl_outputs_listing/cwl_outputs_listing_directory.json").open())
        )
        print(results)
        assert len(results) == 7
        assert results[0].startswith("r-")

    def test_parse_cwl_outputs_listing_directory_force(self):
        # JSON trimmed for brevity. Got json from cwltool without calrissian.
        results = parse_cwl_outputs_listing(
            json.load(get_test_data_file("parse_cwl_outputs_listing/cwl_outputs_listing_directory_force.json").open())
        )
        print(results)
        assert len(results) == 5
        assert results[0].startswith("/home/emile/openeo/apex-force-openeo/l2-ard")

    def test_parse_cwl_outputs_listing_file_array(self):
        results = parse_cwl_outputs_listing(
            json.load(get_test_data_file("parse_cwl_outputs_listing/cwl_outputs_listing_file_array.json").open())
        )
        print(results)
        assert len(results) == 7
        assert results[0].startswith("r-")

    def test_parse_cwl_outputs_listing_scalars(self):
        # CWL outputs can also be scalars (str/int/bool/None), not just File/Directory objects.
        # These don't reference any files and should be silently skipped instead of raising.
        results = parse_cwl_outputs_listing(
            json.load(get_test_data_file("parse_cwl_outputs_listing/cwl_outputs_listing_scalars.json").open())
        )
        print(results)
        assert sorted(results) == ["logs.txt", "output.json"]

    def test_parse_cwl_outputs_listing_txt(self):
        results = parse_cwl_outputs_listing(
            json.load(get_test_data_file("parse_cwl_outputs_listing/cwl_outputs_listing_txt.json").open())
        )
        print(results)
        assert len(results) == 1


def _fake_presign(hrefs: List[str]) -> List[str]:
    return [f"https://s3proxy.test/{h.lstrip('/')}?X-Amz-Expires=86400&X-Amz-Signature=abc" for h in hrefs]


def _write_assets_items(asset_href: str) -> dict:
    return {
        "item1": {
            "id": "item1",
            "geometry": {"type": "Polygon", "coordinates": [[[5, 51], [6, 51], [6, 52], [5, 52], [5, 51]]]},
            "bbox": [5, 51, 6, 52],
            "properties": {"datetime": "2023-06-01T00:00:00Z"},
            "assets": {"openEO": {"href": asset_href, "type": "image/tiff; application=geotiff", "roles": ["data"]}},
        }
    }


class TestCwlInputPresigning:
    @pytest.mark.parametrize("asset_href", ["/batch_jobs/j-1/cwl_input/cube/out/openEO.tif", "s3://openeo-fake-bucketname/k/openEO.tif"])
    def test_write_stac_catalog_presigned(self, tmp_path, asset_href):
        catalog_href, item_hrefs = _write_stac_catalog_for_write_assets_result(
            output_dir=tmp_path, items=_write_assets_items(asset_href), collection_id="c", presign=_fake_presign
        )
        assert catalog_href == _fake_presign([str(tmp_path / "catalog.json")])[0]
        assert item_hrefs == _fake_presign([str(tmp_path / "item1.json")])

        docs = {name: json.loads((tmp_path / name).read_text()) for name in ["catalog.json", "collection.json", "item1.json"]}
        hrefs = [link["href"] for doc in docs.values() for link in doc["links"]]
        hrefs += [asset["href"] for asset in docs["item1.json"]["assets"].values()]
        assert {link["rel"] for doc in docs.values() for link in doc["links"]} >= {"root", "parent", "child", "item"}
        for href in hrefs:
            assert href.startswith("https://s3proxy.test/"), href
            assert href.endswith("?X-Amz-Expires=86400&X-Amz-Signature=abc"), href
        assert docs["item1.json"]["assets"]["openEO"]["href"] == _fake_presign([asset_href])[0]


    def test_presigner_bucket_not_a_workspace(self, monkeypatch):
        monkeypatch.setenv(ENV_VAR_OPENEO_BATCH_JOB_ID, "j-1")
        monkeypatch.setenv(AWSConfig.S3PROXY_S3_ENDPOINT_URL, "https://s3proxy.test")
        with gps_config_overrides(s3_bucket_name="some-unknown-bucket"):
            assert _cwl_input_presigner(job_id="j-1") is None

    def test_presigner_missing_job_token_fails(self, monkeypatch, tmp_path):
        monkeypatch.setenv(AWSConfig.S3PROXY_S3_ENDPOINT_URL, "https://s3proxy.test")
        monkeypatch.setenv(ENV_VAR_OPENEO_BATCH_JOB_ID, "j-1")
        with gps_config_overrides(
            s3_bucket_name="openeo-fake-bucketname",
            batch_job_config_dir=tmp_path,
        ):
            with pytest.raises(RuntimeError, match="job token missing or older than 48 hours"):
                _cwl_input_presigner(job_id="j-1")

    def test_presigner_urls(self, monkeypatch, tmp_path):
        monkeypatch.setenv(ENV_VAR_OPENEO_BATCH_JOB_ID, "j-1")
        monkeypatch.setenv(AWSConfig.S3PROXY_S3_ENDPOINT_URL, "https://s3proxy.test")
        (tmp_path / "token").write_text("the-job-token")
        creds = STSCredentials(
            access_key_id="testing",
            secret_access_key="testing",
            session_token="testing",
            expiration=datetime.datetime(2099, 1, 1, tzinfo=datetime.timezone.utc),
        )
        # No IDP key needed: a batch job driver exchanges its mounted job token, once.
        with gps_config_overrides(
            s3_bucket_name="openeo-fake-bucketname",
            batch_job_config_dir=tmp_path,
            openeo_idp_details_file=tmp_path / "missing_idp_details.json",
        ), mock.patch.object(sts, "_get_aws_credentials_for_proxy", return_value=creds) as exchange:
            presign = _cwl_input_presigner(job_id="j-1")
            [local, s3] = presign(["/batch_jobs/j-1/cwl_input/cube/catalog.json", "s3://openeo-fake-bucketname/k/openEO.tif"])
            with pytest.raises(ValueError, match="job bucket"):
                presign(["s3://other-bucket/k.tif"])

        exchange.assert_called_once_with(
            token="the-job-token", role_arn="arn:openeows:iam:::role/s3_workspace", session_name="calrissian-cwl-input"
        )

        for url, key in [(local, "batch_jobs/j-1/cwl_input/cube/catalog.json"), (s3, "k/openEO.tif")]:
            parts = urlsplit(url)
            assert parts.netloc.endswith("s3proxy.test")
            assert parts.path.endswith(key)
            query = parse_qs(parts.query)
            # Valid for 24h after signing, independent of the 12h lifetime of the signing credentials.
            assert query["X-Amz-Expires"] == ["86400"]
            assert query["X-Proxy-Head-As-Get"] == ["true"]

    def test_redact_presigned_urls(self):
        args = {
            "cube": "https://s3proxy.test/b/catalog.json?X-Amz-Signature=abc&X-Amz-Security-Token=t",
            "items": ["https://s3proxy.test/b/i.json?X-Amz-Signature=abc"],
            "n": 3,
            "path": "/data/x.json",
        }
        assert _redact_presigned_urls(args) == {
            "cube": "https://s3proxy.test/b/catalog.json",
            "items": ["https://s3proxy.test/b/i.json"],
            "n": 3,
            "path": "/data/x.json",
        }

    def test_cwl_to_stac_passes_presigned_catalog(self, tmp_path, monkeypatch, caplog):
        from openeo_driver.users import User
        from openeo_driver.save_result import ImageCollectionResult
        from openeogeotrellis.geopysparkdatacube import GeopysparkDataCube

        caplog.set_level(logging.DEBUG)
        monkeypatch.setenv(ENV_VAR_OPENEO_BATCH_JOB_ID, "j-1")
        output_dir = tmp_path / "j-1" / "cwl_input" / "cube"
        save_result = mock.Mock(spec=ImageCollectionResult)
        save_result.options = {}
        save_result.write_assets.return_value = _write_assets_items(str(output_dir / "out" / "openEO.tif"))

        fake_result = mock.Mock()
        fake_result.generate_public_url.return_value = "https://example.test/result/catalog.json"
        fake_launcher = mock.Mock()
        fake_launcher.run_cwl_workflow.return_value = {"out/catalog.json": fake_result}

        with gps_config_overrides(batch_job_work_dir_root=str(tmp_path)), mock.patch(
            "openeogeotrellis.integrations.calrissian.to_save_result", return_value=save_result
        ), mock.patch(
            "openeogeotrellis.integrations.calrissian._cwl_input_presigner", return_value=_fake_presign
        ) as presigner, mock.patch.object(
            CalrissianJobLauncher, "from_context", return_value=fake_launcher
        ), mock.patch(
            "openeogeotrellis.integrations.calrissian.ensure_kubernetes_config"
        ):
            result = cwl_to_stac(
                cwl_arguments={"cube": mock.Mock(spec=GeopysparkDataCube)},
                env=EvalEnv({"user": User("alice")}),
                cwl_source=CwLSource.from_string(SIMPLE_CWL_STR),
            )

        assert result == "https://example.test/result/catalog.json"
        presigner.assert_called_once_with(job_id="j-1")
        cwl_arguments = fake_launcher.run_cwl_workflow.call_args.kwargs["cwl_arguments"]
        assert cwl_arguments["cube"] == _fake_presign([str(output_dir / "catalog.json")])[0]
        assert "X-Amz-Signature" not in caplog.text
