import io
import subprocess
import sys
import zipfile

import pytest
import requests
from openeo_driver.errors import OpenEOApiException

from openeogeotrellis.integrations.openeo_geopyspark_driver_code_ref import (
    RefSpec,
    parse_ref,
    repack_package,
    resolve_package,
    resolve_sha,
)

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
