import io
import os
import re
import subprocess
import sys
import zipfile
from unittest import mock

import pytest
import requests
from openeo_driver.config.load import ConfigGetter
from openeo_driver.errors import OpenEOApiException
from openeo_driver.users import User

from openeogeotrellis.backend import GeoPySparkBackendImplementation
from openeogeotrellis.integrations.job_storage import LocalFileJobStorage, S3JobStorage
from openeogeotrellis.integrations.kubernetes import K8S_SPARK_APP_STATE, k8s_render_manifest_template
from openeogeotrellis.integrations.openeo_geopyspark_driver_code_ref import (
    RefSpec,
    k8s_py_files,
    parse_ref,
    repack_package,
    resolve_package,
    resolve_sha,
    yarn_py_files,
)
from openeogeotrellis.integrations.yarn_jobrunner import YARNBatchJobRunner
from openeogeotrellis.job_options import JobOptions, K8SOptions
from openeogeotrellis.testing import gps_config_overrides

REPO_URL = "https://github.com/Open-EO/openeo-geopyspark-driver"
API = "https://api.github.com/repos/Open-EO/openeo-geopyspark-driver"
SHA = "0123456789abcdef0123456789abcdef01234567"


def github_archive(files: dict, top: str = f"openeo-geopyspark-driver-{SHA}") -> bytes:
    """Build a zip like GitHub's source archives: everything under a single top-level folder."""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr(f"{top}/", "")
        for path, content in files.items():
            z.writestr(f"{top}/{path}", content)
    return buf.getvalue()


@pytest.fixture
def github_mock(requests_mock):
    """Mock GitHub for pull request 2043 and branch "feature/x" (both at commit `SHA`)."""
    requests_mock.get(
        f"{API}/pulls/2043", json={"head": {"sha": SHA, "repo": {"full_name": "Open-EO/openeo-geopyspark-driver"}}}
    )
    requests_mock.get(f"{API}/branches/feature%2Fx", json={"commit": {"sha": SHA}})
    requests_mock.get(
        f"https://codeload.github.com/Open-EO/openeo-geopyspark-driver/zip/{SHA}",
        content=github_archive({"setup.py": "", "openeogeotrellis/__init__.py": ""}),
    )
    return requests_mock


def zip_names(data: bytes) -> list:
    with zipfile.ZipFile(io.BytesIO(data)) as z:
        return z.namelist()


@pytest.mark.parametrize(
    ["ref", "expected"],
    [
        (f"{REPO_URL}/pull/2043", RefSpec("pull", "2043")),
        (f"{REPO_URL}/pull/2043/", RefSpec("pull", "2043")),
        (f"{REPO_URL}/commit/9776db0a", RefSpec("commit", "9776db0a")),
        (f"{REPO_URL}/commit/{SHA}", RefSpec("commit", SHA)),
        (f"{REPO_URL}/tree/master", RefSpec("branch", "master")),
        (f"{REPO_URL}/tree/issue2051-python_code.override", RefSpec("branch", "issue2051-python_code.override")),
        (f"{REPO_URL}/tree/copilot/some-feature", RefSpec("branch", "copilot/some-feature")),
    ],
)
def test_parse_ref(ref, expected):
    assert parse_ref(ref) == expected


@pytest.mark.parametrize(
    "ref",
    [
        None,
        "",
        "2043",
        "http://github.com/Open-EO/openeo-geopyspark-driver/pull/2043",
        "https://github.com/someone/openeo-geopyspark-driver/pull/2043",
        "https://github.com/Open-EO/openeo-python-driver/pull/2043",
        "https://github.com/Open-EO/openeo-geopyspark-driver.example.org/pull/2043",
        f"{REPO_URL}/pull/2043/files",
        f"{REPO_URL}/pull/abc",
        f"{REPO_URL}/commit/123",
        f"{REPO_URL}/commit/XYZ0123",
        f"{REPO_URL}/tree/../../evil",
        f"{REPO_URL}/tree/a?b",
        f"{REPO_URL}/tree/master#x",
        f"{REPO_URL}/releases/tag/v1",
    ],
)
def test_parse_ref_invalid(ref):
    with pytest.raises(OpenEOApiException, match="Invalid openeo-geopyspark-driver-code-ref") as exc:
        parse_ref(ref)
    assert exc.value.status_code == 400
    assert exc.value.code == "InvalidOpeneoGeopysparkDriverCodeRef"


class TestResolveSha:
    def test_pull(self, requests_mock):
        requests_mock.get(
            f"{API}/pulls/2043",
            json={"head": {"sha": SHA, "repo": {"full_name": "Open-EO/openeo-geopyspark-driver"}}},
        )
        assert resolve_sha(f"{REPO_URL}/pull/2043", session=requests.Session()) == SHA

    @pytest.mark.parametrize("head_repo", [{"full_name": "someone/openeo-geopyspark-driver"}, None])
    def test_pull_from_fork(self, requests_mock, head_repo):
        requests_mock.get(f"{API}/pulls/2043", json={"head": {"sha": SHA, "repo": head_repo}})
        with pytest.raises(OpenEOApiException, match="pull requests from forks .* are not supported") as exc:
            resolve_sha(f"{REPO_URL}/pull/2043", session=requests.Session())
        assert exc.value.status_code == 400

    def test_branch(self, requests_mock):
        requests_mock.get(f"{API}/branches/copilot%2Fsome-feature", json={"commit": {"sha": SHA}})
        assert resolve_sha(f"{REPO_URL}/tree/copilot/some-feature", session=requests.Session()) == SHA

    @pytest.mark.parametrize(
        ["compare", "expected"],
        [
            ({"status": "identical", "base_commit": {"sha": SHA}, "merge_base_commit": {"sha": SHA}}, SHA),
            ({"status": "behind", "base_commit": {"sha": "f" * 40}, "merge_base_commit": {"sha": SHA}}, SHA),
        ],
    )
    def test_commit_on_default_branch(self, requests_mock, compare, expected):
        requests_mock.get(f"{API}/compare/master...0123456", json=compare)
        assert resolve_sha(f"{REPO_URL}/commit/0123456", session=requests.Session()) == expected

    @pytest.mark.parametrize("status", ["ahead", "diverged"])
    def test_commit_not_on_default_branch(self, requests_mock, status):
        requests_mock.get(
            f"{API}/compare/master...0123456",
            json={"status": status, "base_commit": {"sha": "f" * 40}, "merge_base_commit": {"sha": "e" * 40}},
        )
        with pytest.raises(OpenEOApiException, match="commit is not part of 'master'") as exc:
            resolve_sha(f"{REPO_URL}/commit/0123456", session=requests.Session())
        assert exc.value.status_code == 400

    def test_not_found(self, requests_mock):
        requests_mock.get(f"{API}/pulls/999999", status_code=404, json={"message": "Not Found"})
        with pytest.raises(OpenEOApiException, match="Not found on GitHub") as exc:
            resolve_sha(f"{REPO_URL}/pull/999999", session=requests.Session())
        assert exc.value.status_code == 400


def test_repack_package():
    archive = github_archive(
        {
            "setup.py": "",
            "openeogeotrellis/__init__.py": "",
            "openeogeotrellis/deploy/__init__.py": "",
            "openeogeotrellis/deploy/sparkapplication.yaml.j2": "kind: SparkApplication",
            "tests/test_foo.py": "",
            "docs/openeogeotrellis/readme.md": "",
        }
    )
    with zipfile.ZipFile(io.BytesIO(repack_package(archive))) as z:
        assert sorted(z.namelist()) == [
            "openeogeotrellis/__init__.py",
            "openeogeotrellis/deploy/__init__.py",
            "openeogeotrellis/deploy/sparkapplication.yaml.j2",
        ]
        assert z.read("openeogeotrellis/deploy/sparkapplication.yaml.j2") == b"kind: SparkApplication"


def test_repack_package_without_package():
    archive = github_archive({"setup.py": "", "openeogeotrellis_other/__init__.py": ""})
    with pytest.raises(OpenEOApiException, match="No 'openeogeotrellis' package found") as exc:
        repack_package(archive)
    assert exc.value.status_code == 400


class TestResolvePackage:
    def test_basic(self, requests_mock, tmp_path):
        requests_mock.get(
            f"{API}/pulls/2043",
            json={"head": {"sha": SHA, "repo": {"full_name": "Open-EO/openeo-geopyspark-driver"}}},
        )
        requests_mock.get(
            f"https://codeload.github.com/Open-EO/openeo-geopyspark-driver/zip/{SHA}",
            content=github_archive(
                {
                    "openeogeotrellis/__init__.py": "",
                    "openeogeotrellis/_version.py": "__version__ = '0.0.0+pr2043'\n",
                    "openeogeotrellis/deploy/__init__.py": "",
                    "openeogeotrellis/deploy/batch_job.py": "MARKER = 'from-pr-2043'\n",
                }
            ),
        )
        package = resolve_package(f"{REPO_URL}/pull/2043")
        assert package.sha == SHA
        assert package.filename == f"openeogeotrellis-{SHA}.zip"

        # The zip, put in front on the Python path (like Spark does with py-files), takes precedence
        # over the installed openeogeotrellis package.
        path = tmp_path / package.filename
        path.write_bytes(package.package_zip)
        out = subprocess.check_output(
            [
                sys.executable,
                "-c",
                "import sys; sys.path.insert(0, sys.argv[1]);"
                "import openeogeotrellis.deploy.batch_job as b, openeogeotrellis._version as v;"
                "print(b.MARKER, v.__version__, b.__file__)",
                str(path),
            ],
            text=True,
        )
        assert out.split() == ["from-pr-2043", "0.0.0+pr2043", str(path / "openeogeotrellis/deploy/batch_job.py")]

    def test_github_failure(self, requests_mock):
        requests_mock.get(f"{API}/pulls/2043", status_code=403, json={"message": "API rate limit exceeded"})
        with pytest.raises(OpenEOApiException, match="Failed to resolve openeo-geopyspark-driver-code-ref.*403") as exc:
            resolve_package(f"{REPO_URL}/pull/2043")
        assert exc.value.status_code == 500


class TestValidate:
    REF = f"{REPO_URL}/pull/2043"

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
        options = options_class.from_dict({"openeo-geopyspark-driver-code-ref": "https://github.com/x/y/pull/1"})
        with gps_config_overrides(allow_openeo_geopyspark_driver_code_ref=True):
            with pytest.raises(OpenEOApiException, match="Invalid openeo-geopyspark-driver-code-ref") as exc:
                options.validate()
        assert exc.value.status_code == 400

    def test_not_set(self):
        options = JobOptions.from_dict({})
        assert options.openeo_geopyspark_driver_code_ref is None
        options.validate()


class TestK8sPyFiles:
    def test_not_set(self):
        assert k8s_py_files(None, job_storage=S3JobStorage(bucket="b"), job_work_dir="/batch_jobs/j-123") == []

    def test_basic(self, github_mock, mock_s3_bucket):
        job_storage = S3JobStorage(bucket=mock_s3_bucket.name)
        [url] = k8s_py_files(f"{REPO_URL}/pull/2043", job_storage=job_storage, job_work_dir="/batch_jobs/j-123")
        key = f"batch_jobs/j-123/openeogeotrellis-{SHA}.zip"
        assert re.fullmatch(rf"https?://[^/]+/{mock_s3_bucket.name}/{key}\?.*X-Amz-Signature=\w+.*", url)
        assert zip_names(mock_s3_bucket.Object(key).get()["Body"].read()) == ["openeogeotrellis/__init__.py"]

    def test_unsupported_job_storage(self, tmp_path):
        with pytest.raises(OpenEOApiException, match="not supported with job storage") as exc:
            k8s_py_files(f"{REPO_URL}/pull/2043", job_storage=LocalFileJobStorage(), job_work_dir=tmp_path)
        assert exc.value.status_code == 400


class TestYarnPyFiles:
    @pytest.mark.parametrize("py_files", ["", "lib.zip"])
    def test_not_set(self, tmp_path, py_files):
        assert yarn_py_files(None, py_files=py_files, job_work_dir=tmp_path) == py_files

    @pytest.mark.parametrize(
        ["py_files", "expected_suffix"],
        [("", ""), ("lib.zip,https://example.com/a.py", ",lib.zip,https://example.com/a.py")],
    )
    def test_basic(self, github_mock, tmp_path, py_files, expected_suffix):
        result = yarn_py_files(f"{REPO_URL}/tree/feature/x", py_files=py_files, job_work_dir=tmp_path)
        path = tmp_path / f"openeogeotrellis-{SHA}.zip"
        assert result == f"{path}{expected_suffix}"
        assert zip_names(path.read_bytes()) == ["openeogeotrellis/__init__.py"]


@pytest.mark.parametrize("template", ["sparkapplication.yaml.j2", "sparkapplication_podtemplate_base.yaml.j2"])
def test_k8s_sparkapplication_deps_py_files(backend_config_path, template):
    presigned = "https://s3.test/b/batch_jobs/j-123/openeogeotrellis-abc.zip?X-Amz-Signature=a%2Fb&X-Amz-Expires=43200"
    kwargs = dict(
        py_files=["https://example.com/helper.py"],
        openeo_backend_config=os.environ.get(ConfigGetter.OPENEO_BACKEND_CONFIG, ""),
        propagatable_web_app_driver_envars={},
    )
    app_dict = k8s_render_manifest_template(template, **kwargs)
    assert "pyFiles" not in app_dict["spec"]["deps"]

    app_dict = k8s_render_manifest_template(template, deps_py_files=[presigned], **kwargs)
    assert app_dict["spec"]["deps"]["pyFiles"] == [presigned]
    assert app_dict["spec"]["deps"]["files"][-1] == "https://example.com/helper.py"


class TestStartJob:
    """End-to-end: start a batch job with the job option."""

    @pytest.fixture
    def backend_implementation(self, job_registry) -> GeoPySparkBackendImplementation:
        return GeoPySparkBackendImplementation(use_zookeeper=False, elastic_job_registry=job_registry)

    @pytest.fixture
    def kube_no_zk(self, monkeypatch):
        with gps_config_overrides(
            setup_kerberos_auth=False,
            yunikorn_user_specific_queues=True,  # avoid another call to ZK
            batch_job_work_dir_root="/batch_jobs/",
        ):
            monkeypatch.setenv("KUBE", "TRUE")
            yield

    @mock.patch("kubernetes.config.load_kube_config", return_value=mock.MagicMock())
    @mock.patch("kubernetes.config.load_incluster_config", return_value=mock.MagicMock())
    @mock.patch("kubernetes.client.CoreV1Api.read_namespaced_pod", return_value=mock.MagicMock())
    @mock.patch("kubernetes.client.CustomObjectsApi.create_namespaced_custom_object", return_value=mock.MagicMock())
    @mock.patch(
        "kubernetes.client.CustomObjectsApi.get_namespaced_custom_object",
        return_value={"status": {"applicationState": {"state": K8S_SPARK_APP_STATE.SUBMITTED}}},
    )
    def test_k8s(
        self,
        mock_get_spark_pod_status,
        mock_create_spark_pod,
        mock_get_pod_image,
        mock_k8s_config_incluster_config,
        mock_k8s_config_load_kube_config,
        kube_no_zk,
        backend_implementation,
        job_registry,
        mock_s3_bucket,
        fast_sleep,
        github_mock,
    ):
        user = User(user_id="test_user", internal_auth_data={"access_token": "4cc3ss_t0k3n"})
        with gps_config_overrides(allow_openeo_geopyspark_driver_code_ref=True):
            backend_implementation.batch_jobs.create_job(
                user=user,
                process={"process_graph": {"pi1": {"process_id": "pi", "result": True}}},
                api_version="1.2",
                metadata={},
                job_options={"openeo-geopyspark-driver-code-ref": f"{REPO_URL}/pull/2043"},
            )
            job_id, job = next(iter(job_registry.db.items()))
            backend_implementation.batch_jobs.start_job(job_id, user)

        mock_create_spark_pod.assert_called_once()
        sparkapplication_dict = mock_create_spark_pod.call_args.args[4]
        key = f"batch_jobs/{job_id}/openeogeotrellis-{SHA}.zip"
        [py_file] = sparkapplication_dict["spec"]["deps"]["pyFiles"]
        assert re.fullmatch(rf"https?://[^/]+/{mock_s3_bucket.name}/{key}\?.*X-Amz-Signature=\w+.*", py_file)
        assert zip_names(mock_s3_bucket.Object(key).get()["Body"].read()) == ["openeogeotrellis/__init__.py"]

    @pytest.mark.usefixtures("mock_yarn_backend_config")
    def test_yarn(self, tmp_path, yarn_mocker, github_mock):
        job_info = {
            "title": "Minimal 3+5",
            "process": {
                "process_graph": {"add35": {"process_id": "add", "arguments": {"x": 3, "y": 5}, "result": True}}
            },
            "job_options": {
                "openeo-geopyspark-driver-code-ref": f"{REPO_URL}/tree/feature/x",
                "udf-dependency-files": ["https://example.com/a.py"],
            },
        }
        with yarn_mocker.mock_yarn_submit_job() as yarn_submit_call:
            YARNBatchJobRunner().run_job(job_info=job_info, job_id="j-123", job_work_dir=tmp_path, user_id="alice")

        package_path = tmp_path / f"openeogeotrellis-{SHA}.zip"
        assert yarn_submit_call.command[19] == f"{package_path},https://example.com/a.py"
        assert zip_names(package_path.read_bytes()) == ["openeogeotrellis/__init__.py"]
