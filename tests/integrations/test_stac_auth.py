import re

import base64
import dirty_equals
import json
import logging
import os
import urllib.parse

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


@pytest.fixture(autouse=True)
def reset_stac_api_auth_state():
    stac_api_auth_state.reset()
    yield
    stac_api_auth_state.reset()


class OidcMock:
    """
    Stand-in OIDC provider (with the default `responses` mock) for the client credentials flow.
    Inspired by `openeo.rest.auth.testing.OidcMock` (which is `requests_mock` based).
    Issues predictable access tokens: "{client_id}:token-0", "{client_id}:token-1", ...
    """

    def __init__(
        self,
        *,
        oidc_issuer: str = "https://oidc.test",
        access_token_expires_in: int = 2 * 60 * 60,
    ):
        self.oidc_issuer = oidc_issuer
        self.token_endpoint = f"{oidc_issuer}/token"
        self.access_token_expires_in = access_token_expires_in
        self.clients: dict[str, str] = {}
        self.token_requests: list[requests.PreparedRequest] = []
        self.issued_tokens: list[str] = []

        responses.get(
            f"{oidc_issuer}/.well-known/openid-configuration",
            json={"issuer": oidc_issuer, "token_endpoint": self.token_endpoint, "scopes_supported": ["openid"]},
        )
        responses.add_callback(responses.POST, self.token_endpoint, callback=self.token_callback)

    def register_client(self, client: ClientCredentials):
        assert client.oidc_issuer == self.oidc_issuer
        self.clients[client.client_id] = client.client_secret

    def token_callback(self, request: requests.PreparedRequest) -> tuple[int, dict, str]:
        # Note: don't `assert` here: the fail-open token provider would swallow the AssertionError.
        self.token_requests.append(request)
        params = {k: v[0] for k, v in urllib.parse.parse_qs(request.body).items()}
        if params.get("grant_type") != "client_credentials":
            return 400, {}, json.dumps({"error": "unsupported_grant_type"})
        if (params.get("client_id"), params.get("client_secret")) not in self.clients.items():
            return 401, {}, json.dumps({"error": "invalid_client"})
        access_token = f"{params['client_id']}:token-{len(self.issued_tokens)}"
        self.issued_tokens.append(access_token)
        body = {"access_token": access_token, "token_type": "Bearer", "expires_in": self.access_token_expires_in}
        return (200, {}, json.dumps(body))


@pytest.fixture
def oidc_mock() -> OidcMock:
    # Activate the default `responses` mock (no need for `@responses.activate`).
    with responses.mock:
        yield OidcMock()


class TestStaticAccessTokenProvider:
    def test_basic(self):
        provider = StaticAccessTokenProvider(access_token="t0k3n")
        assert provider.get_access_token() == "t0k3n"

    def test_handle_rejected_token(self):
        provider = StaticAccessTokenProvider(access_token="t0k3n")
        assert provider.get_access_token() == "t0k3n"
        provider.handle_rejected_token("other")
        assert provider.get_access_token() == "t0k3n"
        provider.handle_rejected_token("t0k3n")
        assert provider.get_access_token() is None


@pytest.fixture
def client_credentials(oidc_mock) -> ClientCredentials:
    """A default client credentials fixture for testing, registered with the OIDC mock."""
    client_credentials = ClientCredentials(
        oidc_issuer=oidc_mock.oidc_issuer,
        client_id="client-123",
        client_secret="$up3rr-s3cr3t!",
    )
    oidc_mock.register_client(client_credentials)
    return client_credentials


class TestClientCredentialsAccessTokenProvider:
    def test_basic(self, oidc_mock, client_credentials):
        provider = ClientCredentialsAccessTokenProvider(credentials=client_credentials)
        assert provider.get_access_token() == "client-123:token-0"
        # check basic caching
        assert provider.get_access_token() == "client-123:token-0"

        assert len(oidc_mock.token_requests) == 1

    @pytest.mark.parametrize(
        ["expires_in", "min_remaining_lifetime", "expected_token_timeline"],
        [
            (
                3600,
                1800,
                [
                    (0, "client-123:token-0"),
                    (1000, "client-123:token-0"),
                    (1799, "client-123:token-0"),
                    (1801, "client-123:token-1"),
                    (3599, "client-123:token-1"),
                    (3610, "client-123:token-2"),
                ],
            ),
            (
                3600,
                60,
                [
                    (0, "client-123:token-0"),
                    (3500, "client-123:token-0"),
                    (3590, "client-123:token-1"),
                    (7000, "client-123:token-1"),
                    (7300, "client-123:token-2"),
                ],
            ),
            (
                300,
                60,
                [
                    (0, "client-123:token-0"),
                    (200, "client-123:token-0"),
                    (250, "client-123:token-1"),
                    (1000, "client-123:token-2"),
                    (2000, "client-123:token-3"),
                ],
            ),
        ],
    )
    def test_caching_and_refresh(
        self, oidc_mock, client_credentials, expires_in, min_remaining_lifetime, expected_token_timeline
    ):
        oidc_mock.access_token_expires_in = expires_in
        provider = ClientCredentialsAccessTokenProvider(
            credentials=client_credentials,
            min_remaining_lifetime=min_remaining_lifetime,
        )
        start = 1000
        actual_token_lifetime = []
        with time_machine.travel(start, tick=False) as traveller:
            for shift, expected_token in expected_token_timeline:
                traveller.move_to(start + shift)
                actual_token_lifetime.append((shift, provider.get_access_token()))
        assert actual_token_lifetime == expected_token_timeline

    def test_fail_open_with_cooldown(self, oidc_mock, caplog, client_credentials):
        """
        Don't spam the OIDC provider with repeated token requests
        if there is something wrong with the client credentials.
        """
        caplog.set_level(logging.WARNING)
        other_client_credentials = ClientCredentials(
            oidc_issuer=oidc_mock.oidc_issuer, client_id="client-666", client_secret="0th3r-53cr3t"
        )
        provider = ClientCredentialsAccessTokenProvider(credentials=other_client_credentials, refresh_cooldown=60)
        with time_machine.travel(1000, tick=False) as traveller:
            # First try: fails, but returns None
            assert provider.get_access_token() is None
            assert len(oidc_mock.token_requests) == 1
            assert caplog.messages == [dirty_equals.IsStr(regex=".*Failed to get access token with.*client-666.*")]
            caplog.clear()

            # Second try within cooldown: no new request, still returns None
            traveller.shift(10)
            assert provider.get_access_token() is None
            assert len(oidc_mock.token_requests) == 1
            assert caplog.messages == []

            # Third try after cooldown: new request, still fails, returns None
            traveller.shift(100)
            assert provider.get_access_token() is None
            assert len(oidc_mock.token_requests) == 2
            assert caplog.messages == [dirty_equals.IsStr(regex=".*Failed to get access token with.*client-666.*")]
            caplog.clear()

            # Make the credentials valid in meantime
            oidc_mock.register_client(other_client_credentials)

            # Try again, but still within cooldown: no new request, still returns None
            traveller.shift(10)
            assert provider.get_access_token() is None
            assert len(oidc_mock.token_requests) == 2

            # Wait long enough for an actual retry
            traveller.shift(100)
            assert provider.get_access_token() == "client-666:token-0"
            assert len(oidc_mock.token_requests) == 3

    def test_handle_rejected_token(self, oidc_mock, client_credentials):
        provider = ClientCredentialsAccessTokenProvider(credentials=client_credentials, refresh_cooldown=60)
        with time_machine.travel(1000, tick=False) as traveller:
            assert provider.get_access_token() == "client-123:token-0"
            assert len(oidc_mock.token_requests) == 1

            # Rejection of an unknown token does nothing
            traveller.shift(10)
            provider.handle_rejected_token("old-t0k3n")
            assert provider.get_access_token() == "client-123:token-0"
            assert len(oidc_mock.token_requests) == 1

            # Rejection of a known token: invalidates token and triggers a refresh cooldown
            traveller.shift(10)
            provider.handle_rejected_token("client-123:token-0")
            assert provider.get_access_token() is None
            assert len(oidc_mock.token_requests) == 1

            traveller.shift(10)
            assert provider.get_access_token() is None
            assert len(oidc_mock.token_requests) == 1

            # Try again after cooldown
            traveller.shift(70)
            assert provider.get_access_token() == "client-123:token-1"
            assert len(oidc_mock.token_requests) == 2


class TestUrlBasedAccessTokenResolver:
    def test_resolve_access_token(self):
        resolver = UrlBasedAccessTokenResolver(
            rules=[
                (UrlPrefixMatcher(["https://stac.test/"]), [StaticAccessTokenProvider("t0k3n-1")]),
                (UrlPrefixMatcher(["https://stac2.test/v1/"]), [StaticAccessTokenProvider("t0k3n-2")]),
            ]
        )
        assert resolver.resolve_access_token("https://stac.test/collections") == "t0k3n-1"
        assert resolver.resolve_access_token("https://stac.test/v2/collections") == "t0k3n-1"
        assert resolver.resolve_access_token("https://stac2.test/v1/search") == "t0k3n-2"
        assert resolver.resolve_access_token("https://stac2.test/v2/search") is None
        assert resolver.resolve_access_token("https://stac.test.evil.test/") is None

    def test_fallback_chain(self):
        first = StaticAccessTokenProvider("t0k3n-1")
        second = StaticAccessTokenProvider("t0k3n-2")
        resolver = UrlBasedAccessTokenResolver(rules=[(UrlPrefixMatcher(["https://stac.test/"]), [first, second])])
        assert resolver.resolve_access_token("https://stac.test/") == "t0k3n-1"
        resolver.handle_rejected_token("https://stac.test/", "t0k3n-1")
        assert resolver.resolve_access_token("https://stac.test/") == "t0k3n-2"
        resolver.handle_rejected_token("https://stac.test/", "t0k3n-2")
        assert resolver.resolve_access_token("https://stac.test/") is None

    def test_from_config(self, oidc_mock, monkeypatch):
        monkeypatch.setenv("STAC_TEST_CREDENTIALS", f"client123:s3cr3t@{oidc_mock.oidc_issuer}")
        monkeypatch.setenv("STAC_TEST_CREDENTIALS_OTHER", f"other:s3cr3t@{oidc_mock.oidc_issuer}")
        oidc_mock.register_client(ClientCredentials.from_credentials_string(os.environ["STAC_TEST_CREDENTIALS"]))
        oidc_mock.register_client(ClientCredentials.from_credentials_string(os.environ["STAC_TEST_CREDENTIALS_OTHER"]))

        resolver = UrlBasedAccessTokenResolver.from_config(
            [
                {
                    "url_prefixes": ["https://stac.test/"],
                    "access_token_sources": [
                        {"type": "oidc_client_credentials", "client_credentials_env_var": "STAC_TEST_CREDENTIALS"}
                    ],
                },
                {
                    "url_prefixes": ["https://stac2.test/"],
                    "access_token_sources": [
                        {"type": "oidc_client_credentials", "client_credentials_env_var": "STAC_TEST_CREDENTIALS"}
                    ],
                },
                {
                    "url_prefixes": ["https://stac3.test/"],
                    "access_token_sources": [
                        {"type": "oidc_client_credentials", "client_credentials_env_var": "STAC_TEST_CREDENTIALS_OTHER"}
                    ],
                },
            ]
        )
        assert resolver.resolve_access_token("https://stac.test/search") == "client123:token-0"
        # Separate provider (token cache) per source, even for the same client
        assert resolver.resolve_access_token("https://stac2.test/search") == "client123:token-1"
        assert resolver.resolve_access_token("https://stac3.test/search") == "other:token-2"
        assert resolver.resolve_access_token("https://other.test/search") is None

    def test_access_tokens_snapshot(self):
        resolver = UrlBasedAccessTokenResolver(
            rules=[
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
        monkeypatch.setenv("STAC_TEST_CREDENTIALS", "client123:s3cr3t@https://oidc.test")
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
                        {"type": "oidc_client_credentials", "client_credentials_env_var": "STAC_TEST_CREDENTIALS_NOPE"},
                        {
                            "type": "oidc_client_credentials",
                            "client_credentials_env_var": "STAC_TEST_CREDENTIALS_MALFORMED",
                        },
                        {"type": "oidc_client_credentials", "client_credentials_env_var": "STAC_TEST_CREDENTIALS"},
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
                rules=[(UrlPrefixMatcher(["https://stac.test/"]), [StaticAccessTokenProvider("t0k3n")])]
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

    def test_from_config(self, oidc_mock, monkeypatch):
        monkeypatch.setenv("STAC_TEST_CREDENTIALS", f"client123:s3cr3t@{oidc_mock.oidc_issuer}")
        oidc_mock.register_client(ClientCredentials.from_credentials_string(os.environ["STAC_TEST_CREDENTIALS"]))
        config = [
            {
                "url_prefixes": ["https://stac.test/"],
                "access_token_sources": [
                    {"type": "oidc_client_credentials", "client_credentials_env_var": "STAC_TEST_CREDENTIALS"}
                ],
            }
        ]
        with gps_config_overrides(stac_api_access_tokens=config):
            resolver = stac_api_auth_state.get_access_token_resolver()
            assert resolver.resolve_access_token("https://stac.test/search") == "client123:token-0"
            assert stac_api_auth_state.get_access_token_resolver() is resolver

    def test_batch_job_relay(self, oidc_mock, monkeypatch):
        monkeypatch.setenv("STAC_TEST_CREDENTIALS", f"client123:s3cr3t@{oidc_mock.oidc_issuer}")
        oidc_mock.register_client(ClientCredentials.from_credentials_string(os.environ["STAC_TEST_CREDENTIALS"]))
        monkeypatch.setenv("STAC_TEST_CREDENTIALS_OTHER", f"other:s3cr3t@{oidc_mock.oidc_issuer}")
        oidc_mock.register_client(ClientCredentials.from_credentials_string(os.environ["STAC_TEST_CREDENTIALS_OTHER"]))
        config = [
            {
                "url_prefixes": ["https://stac.test/"],
                "access_token_sources": [
                    {"type": "oidc_client_credentials", "client_credentials_env_var": "STAC_TEST_CREDENTIALS"}
                ],
            },
            {
                "url_prefixes": ["https://stac2.test/"],
                "access_token_sources": [
                    {"type": "oidc_client_credentials", "client_credentials_env_var": "STAC_TEST_CREDENTIALS_OTHER"}
                ],
            },
        ]
        with gps_config_overrides(stac_api_access_tokens=config):
            # Web app side
            snapshot = stac_api_auth_state.build_batch_job_access_tokens_snapshot()
            assert json.loads(base64.b64decode(snapshot)) == [
                {"url_prefixes": ["https://stac.test/"], "access_token": "client123:token-0"},
                {"url_prefixes": ["https://stac2.test/"], "access_token": "other:token-1"},
            ]

        # Batch job side: no access to client secret or `stac_api_access_tokens` config
        monkeypatch.delenv("STAC_TEST_CREDENTIALS")
        monkeypatch.delenv("STAC_TEST_CREDENTIALS_OTHER")
        stac_api_auth_state.reset()
        stac_api_auth_state.setup_batch_job(snapshot)
        resolver = stac_api_auth_state.get_access_token_resolver()
        assert resolver.resolve_access_token("https://stac.test/search") == "client123:token-0"
        assert resolver.resolve_access_token("https://stac2.test/search") == "other:token-1"
        assert len(oidc_mock.issued_tokens) == 2

    @pytest.mark.parametrize("encoded", [None, "", "W10=", "e30=", "nonsense"])
    def test_batch_job_relay_missing(self, encoded):
        config = [
            {
                "url_prefixes": ["https://stac.test/"],
                "access_token_sources": [
                    {"type": "oidc_client_credentials", "client_credentials_env_var": "STAC_TEST_CREDENTIALS"}
                ],
            }
        ]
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
                rules=[(UrlPrefixMatcher(["https://stac.test/"]), [StaticAccessTokenProvider("t0k3n")])]
            )
        )
        caplog.set_level(logging.DEBUG)
        responses.get("https://stac.test/collections/c1/items", json={"features": []})

        stac_io = stac_io_factory()
        stac_io.request("https://stac.test/collections/c1/items")

        assert responses.calls[0].request.headers["Authorization"] == "Bearer t0k3n"
        assert "'Authorization': '<redacted>'" in caplog.text
        assert "t0k3n" not in caplog.text
