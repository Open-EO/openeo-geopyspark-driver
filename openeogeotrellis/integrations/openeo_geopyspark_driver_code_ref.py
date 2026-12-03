"""
Support for job option `openeo-geopyspark-driver-code-ref`: run a batch job with the `openeogeotrellis` code
of a pull request, branch or commit of the openeo-geopyspark-driver GitHub repository,
e.g. to try out a pull request on a dev/staging cluster without building a container image
(the Python counterpart of job option `openeo-jar-path`).

The reference is resolved to a commit SHA when the batch job is started,
and the `openeogeotrellis` package of that commit is shipped to the batch job as a Spark "py-file" (a zip file),
which takes precedence over the installed `openeogeotrellis` package on the driver and the executors.
"""

import io
import logging
import re
import urllib.parse
import zipfile
from typing import NamedTuple

import requests
from openeo_driver.errors import OpenEOApiException

_log = logging.getLogger(__name__)

GITHUB_REPO = "Open-EO/openeo-geopyspark-driver"
GITHUB_DEFAULT_BRANCH = "master"
PACKAGE = "openeogeotrellis"

_GITHUB_API = "https://api.github.com"
_GITHUB_CODELOAD = "https://codeload.github.com"

_REF_URL_REGEX = re.compile(
    r"https://github\.com/" + re.escape(GITHUB_REPO) + r"/"
    r"(?:pull/(?P<pull>\d+)"
    r"|commit/(?P<commit>[0-9a-f]{7,40})"
    r"|tree/(?P<branch>(?!.*\.\.)[\w\-][\w.\-]*(?:/[\w\-][\w.\-]*)*))/?"
)

_TIMEOUT = 30


class RefSpec(NamedTuple):
    kind: str  # "pull", "commit" or "branch"
    value: str


class ResolvedPackage(NamedTuple):
    ref: str
    sha: str
    package_zip: bytes

    @property
    def filename(self) -> str:
        return f"{PACKAGE}-{self.sha}.zip"


class InvalidOpeneoGeopysparkDriverCodeRef(OpenEOApiException):
    status_code = 400
    code = "InvalidOpeneoGeopysparkDriverCodeRef"


def parse_ref(ref: str) -> RefSpec:
    """Parse a GitHub URL of a pull request, commit or branch of the openeo-geopyspark-driver repository."""
    match = _REF_URL_REGEX.fullmatch(ref or "")
    if not match:
        raise InvalidOpeneoGeopysparkDriverCodeRef(
            message=f"Invalid openeo-geopyspark-driver-code-ref {ref!r}: expected a URL like"
            f" 'https://github.com/{GITHUB_REPO}/pull/<number>',"
            f" 'https://github.com/{GITHUB_REPO}/tree/<branch>'"
            f" or 'https://github.com/{GITHUB_REPO}/commit/<sha>'."
        )
    [(kind, value)] = [(k, v) for k, v in match.groupdict().items() if v is not None]
    return RefSpec(kind=kind, value=value)


def _github_get_json(session: requests.Session, path: str) -> dict:
    url = f"{_GITHUB_API}/repos/{GITHUB_REPO}/{path}"
    resp = session.get(url, headers={"Accept": "application/vnd.github+json"}, timeout=_TIMEOUT)
    if resp.status_code in (404, 422):
        raise InvalidOpeneoGeopysparkDriverCodeRef(message=f"Not found on GitHub: {url}")
    resp.raise_for_status()
    return resp.json()


def resolve_sha(ref: str, *, session: requests.Session) -> str:
    """
    Resolve the reference to a full commit SHA.

    Only code from the official repository is accepted:
    pull requests from forks are rejected and commits must be part of the default branch
    (use the pull request or branch URL for commits that are not merged yet).
    """
    spec = parse_ref(ref)
    if spec.kind == "pull":
        pull = _github_get_json(session, f"pulls/{spec.value}")
        head_repo = (pull["head"].get("repo") or {}).get("full_name")
        if head_repo != GITHUB_REPO:
            raise InvalidOpeneoGeopysparkDriverCodeRef(
                message=f"Invalid openeo-geopyspark-driver-code-ref {ref!r}:"
                f" pull requests from forks ({head_repo}) are not supported."
            )
        return pull["head"]["sha"]
    elif spec.kind == "branch":
        branch = _github_get_json(session, f"branches/{urllib.parse.quote(spec.value, safe='')}")
        return branch["commit"]["sha"]
    elif spec.kind == "commit":
        compare = _github_get_json(session, f"compare/{GITHUB_DEFAULT_BRANCH}...{spec.value}")
        if compare["status"] not in ("identical", "behind"):
            raise InvalidOpeneoGeopysparkDriverCodeRef(
                message=f"Invalid openeo-geopyspark-driver-code-ref {ref!r}:"
                f" commit is not part of {GITHUB_DEFAULT_BRANCH!r}, use the URL of its pull request or branch instead."
            )
        return compare["merge_base_commit"]["sha"] if compare["status"] == "behind" else compare["base_commit"]["sha"]
    raise ValueError(spec)


def repack_package(archive: bytes) -> bytes:
    """
    Extract the `openeogeotrellis` package from a GitHub source archive (zip with a single top-level folder)
    into a new zip with the package at its root, as required for Python's zipimport (and Spark's py-files).
    """
    out = io.BytesIO()
    with zipfile.ZipFile(io.BytesIO(archive)) as src, zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as dst:
        for info in src.infolist():
            _, _, path = info.filename.partition("/")
            if path.startswith(PACKAGE + "/") and not info.is_dir():
                dst.writestr(zipfile.ZipInfo(path, date_time=info.date_time), src.read(info))
        if f"{PACKAGE}/__init__.py" not in dst.namelist():
            raise InvalidOpeneoGeopysparkDriverCodeRef(message=f"No {PACKAGE!r} package found in source archive.")
    return out.getvalue()


def resolve_package(ref: str, *, session: requests.Session = None) -> ResolvedPackage:
    """Resolve the reference to a commit and build a zip file of its `openeogeotrellis` package."""
    session = session or requests.Session()
    try:
        sha = resolve_sha(ref, session=session)
        resp = session.get(f"{_GITHUB_CODELOAD}/{GITHUB_REPO}/zip/{sha}", timeout=_TIMEOUT)
        resp.raise_for_status()
    except requests.RequestException as e:
        # E.g. GitHub API rate limiting (60 requests per hour for unauthenticated requests).
        raise OpenEOApiException(
            status_code=500, message=f"Failed to resolve openeo-geopyspark-driver-code-ref {ref!r}: {e!r}"
        )
    package_zip = repack_package(resp.content)
    _log.info(
        f"Resolved openeo-geopyspark-driver-code-ref {ref!r} to commit {sha} ({len(package_zip)} bytes package zip)"
    )
    return ResolvedPackage(ref=ref, sha=sha, package_zip=package_zip)
