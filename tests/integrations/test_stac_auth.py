import base64
import json
import logging

import pystac.stac_io
import pystac_client.stac_api_io
import pytest
import requests
import responses

import openeogeotrellis.integrations.stac_auth
from openeogeotrellis.config.integrations.stac_api_service_account import StacApiServiceAccountConfig
from openeogeotrellis.integrations.stac import LoggingStacApiIO, ResilientStacIO
from openeogeotrellis.integrations.stac_auth import (
    BearerTokenHeaders,
    ClientCredentialsAccessTokenProvider,
    StaticAccessTokenProvider,
    get_batch_job_access_tokens_snapshot,
    get_stac_api_auth_headers,
    set_stac_api_auth_headers,
    setup_batch_job_stac_api_auth,
)
from openeogeotrellis.testing import gps_config_overrides
from openeogeotrellis.util.url import UrlPrefixMatcher

OIDC_ISSUER = "https://oidc.test"
TOKEN_URL = "https://oidc.test/token"


@pytest.fixture(autouse=True)
def reset_process_auth_headers(monkeypatch):
    monkeypatch.setattr(openeogeotrellis.integrations.stac_auth, "_process_auth_headers", None)
    monkeypatch.setattr(openeogeotrellis.integrations.stac_auth, "_process_auth_headers_initialized", False)


@pytest.fixture
def oidc_mock(monkeypatch) -> list:
    """Mock OIDC provider (with `responses`): returns list of issued tokens."""
    monkeypatch.setenv("STAC_SA_SECRET", "s3cr3t")
    issued = []

    def token_callback(request):
        token = f"t0k3n{len(issued)}"
        issued.append(token)
        return 200, {}, json.dumps({"access_token": token, "token_type": "Bearer", "expires_in": 2 * 60 * 60})

    responses.get(
        f"{OIDC_ISSUER}/.well-known/openid-configuration",
        json={"issuer": OIDC_ISSUER, "token_endpoint": TOKEN_URL, "scopes_supported": ["openid"]},
    )
    responses.add_callback(responses.POST, TOKEN_URL, callback=token_callback)
    return issued


def _service_account(id="sa1", url_prefixes=("https://stac.test/",), **kwargs) -> StacApiServiceAccountConfig:
    return StacApiServiceAccountConfig(
        id=id,
        url_prefixes=list(url_prefixes),
        oidc_issuer=OIDC_ISSUER,
        client_id="client123",
        client_secret_env_var="STAC_SA_SECRET",
        **kwargs,
    )


class FakeClock:
    def __init__(self, now: float = 1000):
        self.now = now

    def __call__(self) -> float:
        return self.now


class TestStacApiServiceAccountConfig:
    def test_invalid_url_prefix(self):
        with pytest.raises(ValueError, match="must include protocol and host"):
            _service_account(url_prefixes=["stac.test/"])

    @pytest.mark.parametrize(
        "secret_kwargs",
        [{}, {"client_secret_env_var": "STAC_SA_SECRET", "client_secret_file": "/path/to/secret"}],
    )
    def test_exactly_one_secret_source(self, secret_kwargs):
        with pytest.raises(ValueError, match="exactly one of"):
            StacApiServiceAccountConfig(
                id="sa1", url_prefixes=["https://stac.test/"], oidc_issuer=OIDC_ISSUER, client_id="c", **secret_kwargs
            )

    def test_client_secret_from_file(self, tmp_path):
        path = tmp_path / "secret.txt"
        path.write_text("s3cr3t\n")
        sa = StacApiServiceAccountConfig(
            id="sa1",
            url_prefixes=["https://stac.test/"],
            oidc_issuer=OIDC_ISSUER,
            client_id="c",
            client_secret_file=path,
        )
        assert sa.get_client_secret() == "s3cr3t"

    def test_duplicate_ids(self):
        with pytest.raises(ValueError, match="Duplicate STAC API service account ids"):
            with gps_config_overrides(stac_api_service_accounts=[_service_account(), _service_account()]):
                pass


class TestClientCredentialsAccessTokenProvider:
    @responses.activate
    def test_caching_and_refresh(self, oidc_mock):
        clock = FakeClock()
        provider = ClientCredentialsAccessTokenProvider(_service_account(min_remaining_lifetime=3600), clock=clock)
        assert provider.get_access_token() == "t0k3n0"
        clock.now += 3599
        assert provider.get_access_token() == "t0k3n0"
        clock.now += 2
        assert provider.get_access_token() == "t0k3n1"
        token_request = [c.request for c in responses.calls if c.request.url == TOKEN_URL][0]
        assert "grant_type=client_credentials" in token_request.body
        assert "s3cr3t" in token_request.body + token_request.headers.get("Authorization", "")

    @responses.activate
    def test_refresh_not_more_often_than_half_lifetime(self, oidc_mock):
        clock = FakeClock()
        # Minimum remaining lifetime larger than actual token lifetime (2 hours)
        provider = ClientCredentialsAccessTokenProvider(_service_account(min_remaining_lifetime=3 * 3600), clock=clock)
        assert provider.get_access_token() == "t0k3n0"
        clock.now += 3599
        assert provider.get_access_token() == "t0k3n0"
        clock.now += 2
        assert provider.get_access_token() == "t0k3n1"

    @responses.activate
    def test_fail_open_with_backoff(self, caplog):
        responses.get(f"{OIDC_ISSUER}/.well-known/openid-configuration", status=500)
        clock = FakeClock()
        provider = ClientCredentialsAccessTokenProvider(_service_account(failure_backoff=60), clock=clock)
        assert provider.get_access_token() is None
        assert "Failed to get access token for STAC API service account 'sa1'" in caplog.text
        assert len(responses.calls) == 1
        clock.now += 59
        assert provider.get_access_token() is None
        assert len(responses.calls) == 1
        clock.now += 2
        assert provider.get_access_token() is None
        assert len(responses.calls) == 2

    @responses.activate
    def test_report_rejected(self, oidc_mock):
        clock = FakeClock()
        provider = ClientCredentialsAccessTokenProvider(_service_account(failure_backoff=60), clock=clock)
        assert provider.get_access_token() == "t0k3n0"
        # Rejection of an older token is ignored
        provider.report_rejected("old-t0k3n")
        assert provider.get_access_token() == "t0k3n0"
        provider.report_rejected("t0k3n0")
        assert provider.get_access_token() is None
        clock.now += 61
        assert provider.get_access_token() == "t0k3n1"


class TestStaticAccessTokenProvider:
    def test_report_rejected(self):
        provider = StaticAccessTokenProvider("t0k3n")
        assert provider.get_access_token() == "t0k3n"
        provider.report_rejected("other")
        assert provider.get_access_token() == "t0k3n"
        provider.report_rejected("t0k3n")
        assert provider.get_access_token() is None


class TestBearerTokenHeaders:
    def test_get_headers(self):
        headers = BearerTokenHeaders(
            {
                "sa1": (UrlPrefixMatcher(["https://stac.test/"]), StaticAccessTokenProvider("t0k3n1")),
                "sa2": (UrlPrefixMatcher(["https://stac2.test/v1/"]), StaticAccessTokenProvider("t0k3n2")),
            }
        )
        assert headers.get_headers("https://stac.test/collections") == {"Authorization": "Bearer t0k3n1"}
        assert headers.get_headers("https://stac2.test/v1/search") == {"Authorization": "Bearer t0k3n2"}
        assert headers.get_headers("https://stac2.test/v2/search") == {}
        assert headers.get_headers("https://stac.test.evil.test/") == {}
        assert headers.get_access_tokens() == {"sa1": "t0k3n1", "sa2": "t0k3n2"}


class TestRequestsBearerTokenAuth:
    @pytest.fixture(autouse=True)
    def auth_headers(self):
        set_stac_api_auth_headers(
            BearerTokenHeaders({"sa1": (UrlPrefixMatcher(["https://stac.test/"]), StaticAccessTokenProvider("t0k3n"))})
        )

    @responses.activate
    def test_resilient_stac_io(self):
        responses.get("https://stac.test/collections/c1", json={"id": "c1"})
        responses.get("https://other.test/collections/c1", json={"id": "c1"})
        stac_io = ResilientStacIO()
        stac_io.read_text("https://stac.test/collections/c1")
        stac_io.read_text("https://other.test/collections/c1")
        assert [c.request.headers.get("Authorization") for c in responses.calls] == ["Bearer t0k3n", None]

    @responses.activate
    def test_logging_stac_api_io(self):
        responses.get("https://stac.test/search", json={"features": []})
        responses.get("https://other.test/search", json={"features": []})
        stac_io = LoggingStacApiIO()
        stac_io.request("https://stac.test/search")
        stac_io.request("https://other.test/search")
        assert [c.request.headers.get("Authorization") for c in responses.calls] == ["Bearer t0k3n", None]

    @pytest.mark.parametrize("status", [401, 403])
    @pytest.mark.parametrize(
        ["stac_io_factory", "read"],
        [
            (ResilientStacIO, lambda stac_io, url: stac_io.read_text(url)),
            (LoggingStacApiIO, lambda stac_io, url: stac_io.request(url)),
        ],
    )
    @responses.activate
    def test_rejected_token_retry_without_token(self, stac_io_factory, read, status, caplog):
        def callback(request):
            if "Authorization" in request.headers:
                return status, {}, json.dumps({"message": "Nope"})
            return 200, {}, json.dumps({"id": request.url})

        responses.add_callback(responses.GET, "https://stac.test/c1", callback=callback)
        responses.add_callback(responses.GET, "https://stac.test/c2", callback=callback)

        stac_io = stac_io_factory()
        assert json.loads(read(stac_io, "https://stac.test/c1")) == {"id": "https://stac.test/c1"}
        assert json.loads(read(stac_io, "https://stac.test/c2")) == {"id": "https://stac.test/c2"}
        # Rejected token is not sent anymore after first rejection
        assert [c.request.headers.get("Authorization") for c in responses.calls] == ["Bearer t0k3n", None, None]
        assert f"Access token rejected for 'https://stac.test/c1' (status {status})" in caplog.text

    @responses.activate
    def test_no_infinite_retry(self):
        responses.get("https://stac.test/c1", status=403)
        stac_io = ResilientStacIO()
        with pytest.raises(Exception, match="Could not read uri"):
            stac_io.read_text("https://stac.test/c1")
        assert [c.request.headers.get("Authorization") for c in responses.calls] == ["Bearer t0k3n", None]

    @responses.activate
    def test_existing_session_auth_and_headers_untouched(self):
        responses.get("https://stac.test/c1", json={"id": "c1"})
        responses.post("https://stac.test/c1", status=403)
        session = requests.Session()
        stac_io = ResilientStacIO(session=session)
        # Explicit authorization header (e.g. from StacApiWorkspace) is left as is, also on rejection.
        resp = session.post("https://stac.test/c1", headers={"Authorization": "Bearer w0rkspac3"})
        assert resp.status_code == 403
        stac_io.read_text("https://stac.test/c1")
        assert [c.request.headers.get("Authorization") for c in responses.calls] == [
            "Bearer w0rkspac3",
            "Bearer t0k3n",
        ]

        session = requests.Session()
        session.auth = ("john", "j0hn")
        ResilientStacIO(session=session)
        assert session.auth == ("john", "j0hn")


class TestProcessWideAuthHeaders:
    def test_default_none(self):
        assert get_stac_api_auth_headers() is None
        assert get_batch_job_access_tokens_snapshot() == "{}"

    @responses.activate
    def test_from_config(self, oidc_mock):
        with gps_config_overrides(stac_api_service_accounts=[_service_account()]):
            headers = get_stac_api_auth_headers()
            assert headers.get_headers("https://stac.test/search") == {"Authorization": "Bearer t0k3n0"}
            assert get_stac_api_auth_headers() is headers

    @responses.activate
    def test_batch_job_relay(self, oidc_mock, monkeypatch):
        service_accounts = [
            _service_account(id="sa1", url_prefixes=["https://stac.test/"]),
            _service_account(id="sa2", url_prefixes=["https://stac2.test/"]),
        ]
        with gps_config_overrides(stac_api_service_accounts=service_accounts):
            # Web app side
            snapshot = get_batch_job_access_tokens_snapshot()
            assert json.loads(snapshot) == {"sa1": "t0k3n0", "sa2": "t0k3n1"}

            # Batch job side: no access to client secret
            monkeypatch.delenv("STAC_SA_SECRET")
            monkeypatch.setattr(openeogeotrellis.integrations.stac_auth, "_process_auth_headers_initialized", False)
            setup_batch_job_stac_api_auth(base64.b64encode(snapshot.encode("utf8")).decode("ascii"))
            headers = get_stac_api_auth_headers()
            assert headers.get_headers("https://stac.test/search") == {"Authorization": "Bearer t0k3n0"}
            assert headers.get_headers("https://stac2.test/search") == {"Authorization": "Bearer t0k3n1"}
            assert len(oidc_mock) == 2

    @pytest.mark.parametrize("encoded", [None, "", "e30=", "nonsense"])
    def test_batch_job_relay_missing(self, encoded):
        with gps_config_overrides(stac_api_service_accounts=[_service_account()]):
            setup_batch_job_stac_api_auth(encoded)
            # Explicitly set up as "no auth" (no attempt to use client credentials in batch job)
            assert get_stac_api_auth_headers() is None


class TestRedactAuthorizationLogFilter:
    def test_pystac_default_stac_io(self, caplog):
        caplog.set_level(logging.DEBUG)
        stac_io = pystac.stac_io.DefaultStacIO(headers={"Authorization": "Bearer t0k3n"})
        # pystac logs the headers before doing the request (to an unresolvable host here, so it fails).
        with pytest.raises(Exception):
            stac_io.read_text("https://stac.invalid/collections/c1")

        assert "'Authorization': '<redacted>'" in caplog.text
        assert "t0k3n" not in caplog.text

    @pytest.mark.parametrize(
        "stac_io_factory",
        [
            # Vanilla pystac-client's StacApiIO: auth headers through constructor
            lambda: pystac_client.stac_api_io.StacApiIO(headers={"Authorization": "Bearer t0k3n"}),
            # Our custom LoggingStacApiIO: auth headers through process-wide auth headers
            lambda: LoggingStacApiIO(),
        ],
        ids=["StacApiIO", "LoggingStacApiIO"],
    )
    @responses.activate
    def test_pystac_client_stac_api_io(self, caplog, stac_io_factory):
        set_stac_api_auth_headers(
            BearerTokenHeaders({"sa1": (UrlPrefixMatcher(["https://stac.test/"]), StaticAccessTokenProvider("t0k3n"))})
        )
        caplog.set_level(logging.DEBUG)
        responses.get("https://stac.test/collections/c1/items", json={"features": []})

        stac_io = stac_io_factory()
        stac_io.request("https://stac.test/collections/c1/items")

        assert responses.calls[0].request.headers["Authorization"] == "Bearer t0k3n"
        assert "'Authorization': '<redacted>'" in caplog.text
        assert "t0k3n" not in caplog.text
