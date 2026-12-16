import base64
import json
import logging

import pystac.stac_io
import pystac_client.stac_api_io
import pytest
import requests
import responses
import time_machine

from openeogeotrellis.integrations.stac import LoggingStacApiIO, ResilientStacIO
from openeogeotrellis.integrations.stac_auth import (
    BearerTokenHeaders,
    ClientCredentialsAccessTokenProvider,
    StaticAccessTokenProvider,
    stac_api_auth,
)
from openeogeotrellis.testing import gps_config_overrides
from openeogeotrellis.util.url import UrlPrefixMatcher

OIDC_ISSUER = "https://oidc.test"
TOKEN_URL = "https://oidc.test/token"


@pytest.fixture(autouse=True)
def reset_stac_api_auth():
    stac_api_auth.reset()
    yield
    stac_api_auth.reset()


@pytest.fixture
def oidc_mock(monkeypatch) -> list:
    """Mock OIDC provider (with `responses`): returns list of issued tokens."""
    monkeypatch.setenv("STAC_TEST_SECRET", "s3cr3t")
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


def _client_credentials_source(client_id="client123", **kwargs) -> dict:
    return {
        "type": "oidc_client_credentials",
        "oidc_issuer": OIDC_ISSUER,
        "client_id": client_id,
        "client_secret_env_var": "STAC_TEST_SECRET",
        **kwargs,
    }


def _client_credentials_provider(**kwargs) -> ClientCredentialsAccessTokenProvider:
    source = _client_credentials_source(**kwargs)
    del source["type"]
    return ClientCredentialsAccessTokenProvider(**source)


class TestClientCredentialsAccessTokenProvider:
    @responses.activate
    def test_caching_and_refresh(self, oidc_mock):
        provider = _client_credentials_provider(min_remaining_lifetime=3600)
        with time_machine.travel(1000, tick=False) as traveller:
            assert provider.get_access_token() == "t0k3n0"
            traveller.shift(3599)
            assert provider.get_access_token() == "t0k3n0"
            traveller.shift(2)
            assert provider.get_access_token() == "t0k3n1"
        token_request = [c.request for c in responses.calls if c.request.url == TOKEN_URL][0]
        assert "grant_type=client_credentials" in token_request.body
        assert "s3cr3t" in token_request.body + token_request.headers.get("Authorization", "")

    @responses.activate
    def test_fail_open_with_cooldown(self, caplog, monkeypatch):
        monkeypatch.setenv("STAC_TEST_SECRET", "s3cr3t")
        responses.get(f"{OIDC_ISSUER}/.well-known/openid-configuration", status=500)
        provider = _client_credentials_provider(refresh_cooldown=60)
        with time_machine.travel(1000, tick=False) as traveller:
            assert provider.get_access_token() is None
            assert (
                "Failed to get access token with ClientCredentialsAccessTokenProvider('client123'@'https://oidc.test')"
                in caplog.text
            )
            assert len(responses.calls) == 1
            traveller.shift(59)
            assert provider.get_access_token() is None
            assert len(responses.calls) == 1
            traveller.shift(2)
            assert provider.get_access_token() is None
            assert len(responses.calls) == 2

    def test_missing_secret_env_var(self, caplog):
        provider = _client_credentials_provider(client_secret_env_var="STAC_TEST_SECRET_NOPE")
        assert provider.get_access_token() is None
        assert "Env var 'STAC_TEST_SECRET_NOPE' not set" in caplog.text

    @responses.activate
    def test_handle_rejected_token(self, oidc_mock):
        provider = _client_credentials_provider(refresh_cooldown=60)
        with time_machine.travel(1000, tick=False) as traveller:
            assert provider.get_access_token() == "t0k3n0"
            # Rejection of an unknown token is ignored
            provider.handle_rejected_token("old-t0k3n")
            assert provider.get_access_token() == "t0k3n0"
            provider.handle_rejected_token("t0k3n0")
            assert provider.get_access_token() is None
            traveller.shift(61)
            assert provider.get_access_token() == "t0k3n1"


class TestStaticAccessTokenProvider:
    def test_handle_rejected_token(self):
        provider = StaticAccessTokenProvider("t0k3n")
        assert provider.get_access_token() == "t0k3n"
        provider.handle_rejected_token("other")
        assert provider.get_access_token() == "t0k3n"
        provider.handle_rejected_token("t0k3n")
        assert provider.get_access_token() is None


class TestBearerTokenHeaders:
    def test_get_headers(self):
        headers = BearerTokenHeaders(
            [
                (UrlPrefixMatcher(["https://stac.test/"]), [StaticAccessTokenProvider("t0k3n1")]),
                (UrlPrefixMatcher(["https://stac2.test/v1/"]), [StaticAccessTokenProvider("t0k3n2")]),
            ]
        )
        assert headers.get_headers("https://stac.test/collections") == {"Authorization": "Bearer t0k3n1"}
        assert headers.get_headers("https://stac2.test/v1/search") == {"Authorization": "Bearer t0k3n2"}
        assert headers.get_headers("https://stac2.test/v2/search") == {}
        assert headers.get_headers("https://stac.test.evil.test/") == {}

    def test_fallback_chain(self):
        first = StaticAccessTokenProvider("t0k3n1")
        second = StaticAccessTokenProvider("t0k3n2")
        headers = BearerTokenHeaders([(UrlPrefixMatcher(["https://stac.test/"]), [first, second])])
        assert headers.get_headers("https://stac.test/") == {"Authorization": "Bearer t0k3n1"}
        headers.handle_rejected_token("https://stac.test/", "t0k3n1")
        assert headers.get_headers("https://stac.test/") == {"Authorization": "Bearer t0k3n2"}
        headers.handle_rejected_token("https://stac.test/", "t0k3n2")
        assert headers.get_headers("https://stac.test/") == {}

    @responses.activate
    def test_from_config(self, oidc_mock):
        headers = BearerTokenHeaders.from_config(
            [
                {"url_prefixes": ["https://stac.test/"], "access_token_sources": [_client_credentials_source()]},
                {"url_prefixes": ["https://stac2.test/"], "access_token_sources": [_client_credentials_source()]},
                {
                    "url_prefixes": ["https://stac3.test/"],
                    "access_token_sources": [_client_credentials_source(client_id="other")],
                },
            ]
        )
        assert headers.get_headers("https://stac.test/search") == {"Authorization": "Bearer t0k3n0"}
        # Separate provider (token cache) per source, even for the same client
        assert headers.get_headers("https://stac2.test/search") == {"Authorization": "Bearer t0k3n1"}
        assert headers.get_headers("https://stac3.test/search") == {"Authorization": "Bearer t0k3n2"}
        assert headers.get_headers("https://other.test/search") == {}

    def test_access_tokens_snapshot(self):
        headers = BearerTokenHeaders(
            [
                (UrlPrefixMatcher(["https://stac.test/special/"]), []),
                (UrlPrefixMatcher(["https://stac.test/", "https://stac2.test/"]), [StaticAccessTokenProvider("t0k3n")]),
            ]
        )
        snapshot = headers.get_access_tokens_snapshot()
        assert snapshot == [
            {"url_prefixes": ["https://stac.test/special/"], "access_token": None},
            {"url_prefixes": ["https://stac.test/", "https://stac2.test/"], "access_token": "t0k3n"},
        ]
        restored = BearerTokenHeaders.from_access_tokens_snapshot(json.loads(json.dumps(snapshot)))
        # Rule order is preserved
        assert restored.get_headers("https://stac.test/special/search") == {}
        assert restored.get_headers("https://stac.test/search") == {"Authorization": "Bearer t0k3n"}
        assert restored.get_headers("https://stac2.test/search") == {"Authorization": "Bearer t0k3n"}

    def test_from_config_invalid(self, caplog):
        headers = BearerTokenHeaders.from_config(
            [
                {"url_prefixes": ["stac.test/"], "access_token_sources": []},
                {"access_token_sources": []},
                {
                    "url_prefixes": ["https://stac.test/"],
                    "access_token_sources": [
                        {"type": "user_access_token"},
                        {"type": "oidc_client_credentials", "client_id": "client123"},
                        _client_credentials_source(),
                    ],
                },
            ]
        )
        assert "Skipping invalid `stac_request_auth_handling` rule 0: ValueError(" in caplog.text
        assert "Skipping invalid `stac_request_auth_handling` rule 1: KeyError('url_prefixes')" in caplog.text
        assert (
            "Skipping invalid `stac_request_auth_handling` rule 2 source 0: ValueError(\"Unsupported type 'user_access_token'\")"
            in caplog.text
        )
        assert "Skipping invalid `stac_request_auth_handling` rule 2 source 1: TypeError(" in caplog.text
        assert "source 2" not in caplog.text
        [(_, providers)] = headers._rules
        assert [type(p) for p in providers] == [ClientCredentialsAccessTokenProvider]


class TestRequestsBearerTokenAuth:
    @pytest.fixture(autouse=True)
    def auth_headers(self):
        stac_api_auth.set_headers(
            BearerTokenHeaders([(UrlPrefixMatcher(["https://stac.test/"]), [StaticAccessTokenProvider("t0k3n")])])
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
    def test_rejection_after_cross_host_redirect(self):
        # `requests` strips the "Authorization" header on cross-host redirect: no retry without it.
        responses.get("https://stac.test/c1", status=302, headers={"Location": "https://other.test/c1"})
        responses.get("https://other.test/c1", status=403)
        resp = requests.get("https://stac.test/c1", auth=stac_api_auth.get_requests_auth())
        assert resp.status_code == 403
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


class TestStacApiAuth:
    def test_default_none(self):
        assert stac_api_auth.get_headers() is None
        assert stac_api_auth.get_requests_auth() is None
        assert base64.b64decode(stac_api_auth.get_batch_job_access_tokens_snapshot()) == b"[]"

    @responses.activate
    def test_from_config(self, oidc_mock):
        config = [{"url_prefixes": ["https://stac.test/"], "access_token_sources": [_client_credentials_source()]}]
        with gps_config_overrides(stac_request_auth_handling=config):
            headers = stac_api_auth.get_headers()
            assert headers.get_headers("https://stac.test/search") == {"Authorization": "Bearer t0k3n0"}
            assert stac_api_auth.get_headers() is headers

    @responses.activate
    def test_batch_job_relay(self, oidc_mock, monkeypatch):
        config = [
            {"url_prefixes": ["https://stac.test/"], "access_token_sources": [_client_credentials_source()]},
            {
                "url_prefixes": ["https://stac2.test/"],
                "access_token_sources": [_client_credentials_source(client_id="other")],
            },
        ]
        with gps_config_overrides(stac_request_auth_handling=config):
            # Web app side
            snapshot = stac_api_auth.get_batch_job_access_tokens_snapshot()
            assert json.loads(base64.b64decode(snapshot)) == [
                {"url_prefixes": ["https://stac.test/"], "access_token": "t0k3n0"},
                {"url_prefixes": ["https://stac2.test/"], "access_token": "t0k3n1"},
            ]

        # Batch job side: no access to client secret or `stac_request_auth_handling` config
        monkeypatch.delenv("STAC_TEST_SECRET")
        stac_api_auth.reset()
        stac_api_auth.setup_batch_job(snapshot)
        headers = stac_api_auth.get_headers()
        assert headers.get_headers("https://stac.test/search") == {"Authorization": "Bearer t0k3n0"}
        assert headers.get_headers("https://stac2.test/search") == {"Authorization": "Bearer t0k3n1"}
        assert len(oidc_mock) == 2

    @pytest.mark.parametrize("encoded", [None, "", "W10=", "e30=", "nonsense"])
    def test_batch_job_relay_missing(self, encoded):
        config = [{"url_prefixes": ["https://stac.test/"], "access_token_sources": [_client_credentials_source()]}]
        with gps_config_overrides(stac_request_auth_handling=config):
            stac_api_auth.setup_batch_job(encoded)
            # Explicitly set up without tokens (no attempt to use client credentials in batch job)
            headers = stac_api_auth.get_headers()
            assert headers is None or headers.get_headers("https://stac.test/search") == {}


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
        stac_api_auth.set_headers(
            BearerTokenHeaders([(UrlPrefixMatcher(["https://stac.test/"]), [StaticAccessTokenProvider("t0k3n")])])
        )
        caplog.set_level(logging.DEBUG)
        responses.get("https://stac.test/collections/c1/items", json={"features": []})

        stac_io = stac_io_factory()
        stac_io.request("https://stac.test/collections/c1/items")

        assert responses.calls[0].request.headers["Authorization"] == "Bearer t0k3n"
        assert "'Authorization': '<redacted>'" in caplog.text
        assert "t0k3n" not in caplog.text
