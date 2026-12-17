import base64
import json
import logging

import pystac.stac_io
import pystac_client.stac_api_io
import pytest
import requests
import responses
import time_machine

from openeo_driver.util.auth import ClientCredentials

from openeogeotrellis.integrations.stac import LoggingStacApiIO, ResilientStacIO
from openeogeotrellis.integrations.stac_auth import (
    UrlBasedAccessTokenResolver,
    ClientCredentialsAccessTokenProvider,
    StaticAccessTokenProvider,
    stac_api_auth_state,
)
from openeogeotrellis.testing import gps_config_overrides
from openeogeotrellis.util.url import UrlPrefixMatcher

OIDC_ISSUER = "https://oidc.test"
TOKEN_URL = "https://oidc.test/token"


@pytest.fixture(autouse=True)
def reset_stac_api_auth_state():
    stac_api_auth_state.reset()
    yield
    stac_api_auth_state.reset()


@pytest.fixture
def oidc_mock(monkeypatch) -> list:
    """Mock OIDC provider (with `responses`): returns list of issued tokens."""
    monkeypatch.setenv("STAC_TEST_CREDENTIALS", f"client123:s3cr3t@{OIDC_ISSUER}")
    monkeypatch.setenv("STAC_TEST_CREDENTIALS_OTHER", f"other:s3cr3t@{OIDC_ISSUER}")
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


def _client_credentials_source(env_var="STAC_TEST_CREDENTIALS") -> dict:
    return {"type": "oidc_client_credentials", "client_credentials_env_var": env_var}


def _client_credentials_provider(**kwargs) -> ClientCredentialsAccessTokenProvider:
    credentials = ClientCredentials(oidc_issuer=OIDC_ISSUER, client_id="client123", client_secret="s3cr3t")
    return ClientCredentialsAccessTokenProvider(credentials=credentials, **kwargs)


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
    def test_fail_open_with_cooldown(self, caplog):
        responses.get(f"{OIDC_ISSUER}/.well-known/openid-configuration", status=500)
        provider = _client_credentials_provider(refresh_cooldown=60)
        with time_machine.travel(1000, tick=False) as traveller:
            assert provider.get_access_token() is None
            assert (
                "Failed to get access token with ClientCredentialsAccessTokenProvider("
                "ClientCredentials(oidc_issuer='https://oidc.test', client_id='client123'))" in caplog.text
            )
            assert "s3cr3t" not in caplog.text
            assert len(responses.calls) == 1
            traveller.shift(59)
            assert provider.get_access_token() is None
            assert len(responses.calls) == 1
            traveller.shift(2)
            assert provider.get_access_token() is None
            assert len(responses.calls) == 2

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


class TestUrlBasedAccessTokenResolver:
    def test_resolve_access_token(self):
        resolver = UrlBasedAccessTokenResolver(
            [
                (UrlPrefixMatcher(["https://stac.test/"]), [StaticAccessTokenProvider("t0k3n1")]),
                (UrlPrefixMatcher(["https://stac2.test/v1/"]), [StaticAccessTokenProvider("t0k3n2")]),
            ]
        )
        assert resolver.resolve_access_token("https://stac.test/collections") == "t0k3n1"
        assert resolver.resolve_access_token("https://stac2.test/v1/search") == "t0k3n2"
        assert resolver.resolve_access_token("https://stac2.test/v2/search") is None
        assert resolver.resolve_access_token("https://stac.test.evil.test/") is None

    def test_fallback_chain(self):
        first = StaticAccessTokenProvider("t0k3n1")
        second = StaticAccessTokenProvider("t0k3n2")
        resolver = UrlBasedAccessTokenResolver([(UrlPrefixMatcher(["https://stac.test/"]), [first, second])])
        assert resolver.resolve_access_token("https://stac.test/") == "t0k3n1"
        resolver.handle_rejected_token("https://stac.test/", "t0k3n1")
        assert resolver.resolve_access_token("https://stac.test/") == "t0k3n2"
        resolver.handle_rejected_token("https://stac.test/", "t0k3n2")
        assert resolver.resolve_access_token("https://stac.test/") is None

    @responses.activate
    def test_from_config(self, oidc_mock):
        resolver = UrlBasedAccessTokenResolver.from_config(
            [
                {"url_prefixes": ["https://stac.test/"], "access_token_sources": [_client_credentials_source()]},
                {"url_prefixes": ["https://stac2.test/"], "access_token_sources": [_client_credentials_source()]},
                {
                    "url_prefixes": ["https://stac3.test/"],
                    "access_token_sources": [_client_credentials_source(env_var="STAC_TEST_CREDENTIALS_OTHER")],
                },
            ]
        )
        assert resolver.resolve_access_token("https://stac.test/search") == "t0k3n0"
        # Separate provider (token cache) per source, even for the same client
        assert resolver.resolve_access_token("https://stac2.test/search") == "t0k3n1"
        assert resolver.resolve_access_token("https://stac3.test/search") == "t0k3n2"
        assert resolver.resolve_access_token("https://other.test/search") is None

    def test_access_tokens_snapshot(self):
        resolver = UrlBasedAccessTokenResolver(
            [
                (UrlPrefixMatcher(["https://stac.test/special/"]), []),
                (UrlPrefixMatcher(["https://stac.test/", "https://stac2.test/"]), [StaticAccessTokenProvider("t0k3n")]),
            ]
        )
        snapshot = resolver.build_access_tokens_snapshot()
        assert snapshot == [
            {"url_prefixes": ["https://stac.test/special/"], "access_token": None},
            {"url_prefixes": ["https://stac.test/", "https://stac2.test/"], "access_token": "t0k3n"},
        ]
        restored = UrlBasedAccessTokenResolver.from_access_tokens_snapshot(json.loads(json.dumps(snapshot)))
        # Rule order is preserved
        assert restored.resolve_access_token("https://stac.test/special/search") is None
        assert restored.resolve_access_token("https://stac.test/search") == "t0k3n"
        assert restored.resolve_access_token("https://stac2.test/search") == "t0k3n"

    def test_from_config_invalid(self, caplog, monkeypatch):
        monkeypatch.setenv("STAC_TEST_CREDENTIALS", f"client123:s3cr3t@{OIDC_ISSUER}")
        monkeypatch.setenv("STAC_TEST_CREDENTIALS_MALFORMED", "client123/s3cr3t")
        resolver = UrlBasedAccessTokenResolver.from_config(
            [
                {"url_prefixes": ["stac.test/"], "access_token_sources": []},
                {"access_token_sources": []},
                {
                    "url_prefixes": ["https://stac.test/"],
                    "access_token_sources": [
                        {"type": "user_access_token"},
                        {"type": "oidc_client_credentials", "client_id": "client123"},
                        _client_credentials_source(env_var="STAC_TEST_CREDENTIALS_NOPE"),
                        _client_credentials_source(env_var="STAC_TEST_CREDENTIALS_MALFORMED"),
                        _client_credentials_source(),
                    ],
                },
            ]
        )
        assert "Skipping invalid `stac_api_access_tokens` rule 0: ValueError(" in caplog.text
        assert "Skipping invalid `stac_api_access_tokens` rule 1: KeyError('url_prefixes')" in caplog.text
        assert (
            "Skipping invalid `stac_api_access_tokens` rule 2 source 0: ValueError(\"Unsupported type 'user_access_token'\")"
            in caplog.text
        )
        assert "Skipping invalid `stac_api_access_tokens` rule 2 source 1: TypeError(" in caplog.text
        assert (
            "Skipping invalid `stac_api_access_tokens` rule 2 source 2: ValueError(\"Env var 'STAC_TEST_CREDENTIALS_NOPE' not set.\")"
            in caplog.text
        )
        assert (
            "Skipping invalid `stac_api_access_tokens` rule 2 source 3: ValueError('Failed parsing ClientCredentials"
            in caplog.text
        )
        assert "source 4" not in caplog.text
        assert "s3cr3t" not in caplog.text
        [(_, providers)] = resolver._rules
        assert [type(p) for p in providers] == [ClientCredentialsAccessTokenProvider]


class TestRequestsBearerTokenAuth:
    @pytest.fixture(autouse=True)
    def access_token_resolver(self):
        stac_api_auth_state.set_access_token_resolver(
            UrlBasedAccessTokenResolver(
                [(UrlPrefixMatcher(["https://stac.test/"]), [StaticAccessTokenProvider("t0k3n")])]
            )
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
        resp = requests.get("https://stac.test/c1", auth=stac_api_auth_state.build_requests_auth_handler())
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


class TestStacApiAuthState:
    def test_default_none(self):
        assert stac_api_auth_state.get_access_token_resolver() is None
        assert stac_api_auth_state.build_requests_auth_handler() is None
        assert base64.b64decode(stac_api_auth_state.build_batch_job_access_tokens_snapshot()) == b"[]"

    @responses.activate
    def test_from_config(self, oidc_mock):
        config = [{"url_prefixes": ["https://stac.test/"], "access_token_sources": [_client_credentials_source()]}]
        with gps_config_overrides(stac_api_access_tokens=config):
            resolver = stac_api_auth_state.get_access_token_resolver()
            assert resolver.resolve_access_token("https://stac.test/search") == "t0k3n0"
            assert stac_api_auth_state.get_access_token_resolver() is resolver

    @responses.activate
    def test_batch_job_relay(self, oidc_mock, monkeypatch):
        config = [
            {"url_prefixes": ["https://stac.test/"], "access_token_sources": [_client_credentials_source()]},
            {
                "url_prefixes": ["https://stac2.test/"],
                "access_token_sources": [_client_credentials_source(env_var="STAC_TEST_CREDENTIALS_OTHER")],
            },
        ]
        with gps_config_overrides(stac_api_access_tokens=config):
            # Web app side
            snapshot = stac_api_auth_state.build_batch_job_access_tokens_snapshot()
            assert json.loads(base64.b64decode(snapshot)) == [
                {"url_prefixes": ["https://stac.test/"], "access_token": "t0k3n0"},
                {"url_prefixes": ["https://stac2.test/"], "access_token": "t0k3n1"},
            ]

        # Batch job side: no access to client secret or `stac_api_access_tokens` config
        monkeypatch.delenv("STAC_TEST_CREDENTIALS")
        monkeypatch.delenv("STAC_TEST_CREDENTIALS_OTHER")
        stac_api_auth_state.reset()
        stac_api_auth_state.setup_batch_job(snapshot)
        resolver = stac_api_auth_state.get_access_token_resolver()
        assert resolver.resolve_access_token("https://stac.test/search") == "t0k3n0"
        assert resolver.resolve_access_token("https://stac2.test/search") == "t0k3n1"
        assert len(oidc_mock) == 2

    @pytest.mark.parametrize("encoded", [None, "", "W10=", "e30=", "nonsense"])
    def test_batch_job_relay_missing(self, encoded):
        config = [{"url_prefixes": ["https://stac.test/"], "access_token_sources": [_client_credentials_source()]}]
        with gps_config_overrides(stac_api_access_tokens=config):
            stac_api_auth_state.setup_batch_job(encoded)
            # Explicitly set up without tokens (no attempt to use client credentials in batch job)
            resolver = stac_api_auth_state.get_access_token_resolver()
            assert resolver is None or resolver.resolve_access_token("https://stac.test/search") is None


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
            # Our custom LoggingStacApiIO: auth through process-wide access token resolver
            lambda: LoggingStacApiIO(),
        ],
        ids=["StacApiIO", "LoggingStacApiIO"],
    )
    @responses.activate
    def test_pystac_client_stac_api_io(self, caplog, stac_io_factory):
        stac_api_auth_state.set_access_token_resolver(
            UrlBasedAccessTokenResolver(
                [(UrlPrefixMatcher(["https://stac.test/"]), [StaticAccessTokenProvider("t0k3n")])]
            )
        )
        caplog.set_level(logging.DEBUG)
        responses.get("https://stac.test/collections/c1/items", json={"features": []})

        stac_io = stac_io_factory()
        stac_io.request("https://stac.test/collections/c1/items")

        assert responses.calls[0].request.headers["Authorization"] == "Bearer t0k3n"
        assert "'Authorization': '<redacted>'" in caplog.text
        assert "t0k3n" not in caplog.text
