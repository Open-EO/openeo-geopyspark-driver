import re

import base64
import dirty_equals
import json
import logging
import os
import urllib.parse

import pystac.stac_io
import pystac_client.stac_api_io
import pystac_client.exceptions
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
    RequestsBearerTokenAuth,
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


def _env_var_encode_client_credentials(client_credentials: ClientCredentials) -> str:
    return f"{client_credentials.client_id}:{client_credentials.client_secret}@{client_credentials.oidc_issuer}"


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
    def test_empty(self):
        resolver = UrlBasedAccessTokenResolver(rules=[])
        assert resolver.resolve_access_token("https://stac.test/") is None
        assert resolver.resolve_access_token("https://other.stac.test/") is None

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

    def test_reject_and_fallback_chain(self):
        first = StaticAccessTokenProvider("t0k3n-1")
        second = StaticAccessTokenProvider("t0k3n-2")
        resolver = UrlBasedAccessTokenResolver(
            rules=[
                (UrlPrefixMatcher(["https://stac.test/"]), [first, second]),
            ]
        )
        assert resolver.resolve_access_token("https://stac.test/") == "t0k3n-1"
        resolver.handle_rejected_token("https://stac.test/", "t0k3n-1")
        assert resolver.resolve_access_token("https://stac.test/") == "t0k3n-2"
        resolver.handle_rejected_token("https://stac.test/", "t0k3n-2")
        assert resolver.resolve_access_token("https://stac.test/") is None

    def test_from_config(self, oidc_mock, monkeypatch):
        monkeypatch.setenv("STAC_TEST_CREDENTIALS1", f"client1:s3cr3t@{oidc_mock.oidc_issuer}")
        monkeypatch.setenv("STAC_TEST_CREDENTIALS2", f"client2:s3cr3t@{oidc_mock.oidc_issuer}")
        oidc_mock.register_client(ClientCredentials.from_credentials_string(os.environ["STAC_TEST_CREDENTIALS1"]))
        oidc_mock.register_client(ClientCredentials.from_credentials_string(os.environ["STAC_TEST_CREDENTIALS2"]))

        resolver = UrlBasedAccessTokenResolver.from_config(
            [
                {
                    "url_prefixes": ["https://stac.test/"],
                    "access_token_sources": [
                        {"type": "oidc_client_credentials", "client_credentials_env_var": "STAC_TEST_CREDENTIALS1"}
                    ],
                },
                {
                    "url_prefixes": ["https://stac2.test/"],
                    "access_token_sources": [
                        {"type": "oidc_client_credentials", "client_credentials_env_var": "STAC_TEST_CREDENTIALS1"}
                    ],
                },
                {
                    "url_prefixes": ["https://stac3.test/"],
                    "access_token_sources": [
                        {"type": "oidc_client_credentials", "client_credentials_env_var": "STAC_TEST_CREDENTIALS2"}
                    ],
                },
            ]
        )
        assert resolver.resolve_access_token("https://stac.test/search") == "client1:token-0"
        # Separate provider (token cache) per source, even for the same client
        assert resolver.resolve_access_token("https://stac2.test/search") == "client1:token-1"
        assert resolver.resolve_access_token("https://stac3.test/search") == "client2:token-2"
        assert resolver.resolve_access_token("https://other.test/search") is None

    def test_from_config_invalid(self, oidc_mock, client_credentials, caplog, monkeypatch):
        monkeypatch.setenv("STAC_TEST_CREDENTIALS", _env_var_encode_client_credentials(client_credentials))
        monkeypatch.setenv("STAC_TEST_CREDENTIALS_MALFORMED", "client123/s3cr3t")
        resolver = UrlBasedAccessTokenResolver.from_config(
            [
                # Invalid url prefix (no protocol)
                {"url_prefixes": ["stac.test/"], "access_token_sources": []},
                # Missing `url_prefixes`
                {"access_token_sources": []},
                {
                    "url_prefixes": ["https://stac.test/"],
                    "access_token_sources": [
                        # Wrong type (not supported)
                        {"type": "user_access_token"},
                        # No client_credentials_env_var
                        {"type": "oidc_client_credentials", "client_id": "client123"},
                        # Env var not set
                        {"type": "oidc_client_credentials", "client_credentials_env_var": "STAC_TEST_CREDENTIALS_NOPE"},
                        # Malformed client credentials string
                        {
                            "type": "oidc_client_credentials",
                            "client_credentials_env_var": "STAC_TEST_CREDENTIALS_MALFORMED",
                        },
                        # This one is valid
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
        assert "s3cr3t" not in caplog.text

        assert resolver.build_access_tokens_snapshot() == [
            {
                "url_prefixes": ["https://stac.test/"],
                "access_token": "client-123:token-0",
            }
        ]

    def test_access_tokens_build_snapshot_and_restore(self):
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


class TestRequestsBearerTokenAuth:
    @pytest.fixture
    def url_based_access_token_resolver(self) -> UrlBasedAccessTokenResolver:
        return UrlBasedAccessTokenResolver(
            rules=[
                (UrlPrefixMatcher(["https://stac.test/"]), [StaticAccessTokenProvider("t0k3n")]),
            ]
        )

    @pytest.fixture
    def setup_stac_api_auth_state(self, url_based_access_token_resolver):
        stac_api_auth_state.set_access_token_resolver(url_based_access_token_resolver)

    def test_basic(self, url_based_access_token_resolver):
        auth = RequestsBearerTokenAuth(resolver=url_based_access_token_resolver)
        request = requests.Request("GET", "https://stac.test/search", auth=auth).prepare()
        assert request.headers.get("Authorization") == "Bearer t0k3n"

        request = requests.Request("POST", "https://stac.test/search", auth=auth).prepare()
        assert request.headers.get("Authorization") == "Bearer t0k3n"

        request = requests.Request("GET", "https://other.stac.test/search", auth=auth).prepare()
        assert "Authorization" not in request.headers

    @pytest.mark.parametrize(["stac_io_factory"], [(ResilientStacIO,), (LoggingStacApiIO,)])
    @responses.activate
    def test_stac_io_basic(self, setup_stac_api_auth_state, stac_io_factory):
        def callback(request):
            auth = request.headers.get("Authorization")
            return 200, {}, json.dumps({"msg": f"got {auth=}"})

        responses.add_callback(responses.GET, "https://stac.test/c1", callback=callback)
        responses.add_callback(responses.GET, "https://other.test/c1", callback=callback)

        stac_io = stac_io_factory()
        assert stac_io.read_json("https://stac.test/c1") == {"msg": "got auth='Bearer t0k3n'"}
        assert stac_io.read_text("https://other.test/c1") == '{"msg": "got auth=None"}'

    @pytest.mark.parametrize(
        ["status_on_auth", "expected_msg", "expected_calls"],
        [
            (
                200,
                "got auth='Bearer t0k3n'",
                [
                    (200, "https://stac.test/c1", "Bearer t0k3n"),
                    (200, "https://stac.test/c2", "Bearer t0k3n"),
                    (200, "https://other.stac.test/c3", None),
                ],
            ),
            (
                401,
                "got auth=None",
                [
                    (401, "https://stac.test/c1", "Bearer t0k3n"),
                    (200, "https://stac.test/c1", None),
                    (200, "https://stac.test/c2", None),
                    (200, "https://other.stac.test/c3", None),
                ],
            ),
            (
                403,
                "got auth=None",
                [
                    (403, "https://stac.test/c1", "Bearer t0k3n"),
                    (200, "https://stac.test/c1", None),
                    (200, "https://stac.test/c2", None),
                    (200, "https://other.stac.test/c3", None),
                ],
            ),
        ],
    )
    @pytest.mark.parametrize(["stac_io_factory"], [(ResilientStacIO,), (LoggingStacApiIO,)])
    @responses.activate
    def test_stac_io_rejected_token_retry_without_token(
        self, setup_stac_api_auth_state, stac_io_factory, status_on_auth, expected_msg, expected_calls, caplog
    ):
        def callback(request):
            # Reject request with "invalid" token, but allow anonymous
            auth = request.headers.get("Authorization")
            status = status_on_auth if auth else 200
            return status, {}, json.dumps({"msg": f"got {auth=}"})

        responses.add_callback(responses.GET, "https://stac.test/c1", callback=callback)
        responses.add_callback(responses.GET, "https://stac.test/c2", callback=callback)
        responses.add_callback(responses.GET, "https://other.stac.test/c3", callback=callback)

        stac_io = stac_io_factory()

        assert stac_io.read_json("https://stac.test/c1") == {"msg": expected_msg}
        assert stac_io.read_json("https://stac.test/c2") == {"msg": expected_msg}
        assert stac_io.read_json("https://other.stac.test/c3") == {"msg": "got auth=None"}

        # Rejected token is not sent anymore after first rejection
        assert [
            (c.response.status_code, c.request.url, c.request.headers.get("Authorization")) for c in responses.calls
        ] == expected_calls

        if status_on_auth >= 400:
            assert f"Access token rejected for 'https://stac.test/c1' (status {status_on_auth})" in caplog.text

    @responses.activate
    def test_retry_keeps_other_response_hooks(self, url_based_access_token_resolver):
        responses.add_callback(
            responses.GET,
            "https://stac.test/c1",
            callback=lambda request: (403 if "Authorization" in request.headers else 200, {}, "{}"),
        )
        seen = []
        session = requests.Session()
        session.auth = RequestsBearerTokenAuth(resolver=url_based_access_token_resolver)
        session.hooks["response"].append(lambda response, **kwargs: seen.append(response.status_code))

        resp = session.get("https://stac.test/c1")
        assert resp.status_code == 200
        assert seen == [200]

    @pytest.mark.parametrize("status_on_auth", [200, 403])
    @pytest.mark.parametrize(
        ["method", "expected_url", "expected_body"],
        [
            ("GET", "https://stac.test/search?collections=c1", None),
            ("POST", "https://stac.test/search", {"collections": ["c1"]}),
        ],
    )
    @responses.activate
    def test_stac_api_io_search_retry_with_parameters(
        self, setup_stac_api_auth_state, method, expected_url, expected_body, status_on_auth
    ):
        """Retry without token should replay the original request (method, query params, JSON body)."""

        def callback(request):
            auth = request.headers.get("Authorization")
            status = status_on_auth if auth else 200
            body = json.loads(request.body) if request.body else None
            return status, {}, json.dumps({"method": request.method, "url": request.url, "auth": auth, "body": body})

        responses.add_callback(responses.GET, "https://stac.test/search", callback=callback)
        responses.add_callback(responses.POST, "https://stac.test/search", callback=callback)

        stac_io = LoggingStacApiIO()
        response = stac_io.request("https://stac.test/search", method=method, parameters={"collections": ["c1"]})

        assert json.loads(response) == {
            "method": method,
            "url": expected_url,
            "auth": "Bearer t0k3n" if status_on_auth == 200 else None,
            "body": expected_body,
        }
        assert [c.request.headers.get("Authorization") for c in responses.calls] == (
            ["Bearer t0k3n"] if status_on_auth == 200 else ["Bearer t0k3n", None]
        )

    @pytest.mark.parametrize(
        ["stac_io_factory", "raises"],
        [
            (ResilientStacIO, pytest.raises(Exception, match="Could not read uri")),
            (LoggingStacApiIO, pytest.raises(pystac_client.exceptions.APIError, match="nope")),
        ],
    )
    @responses.activate
    def test_no_infinite_retry(self, setup_stac_api_auth_state, stac_io_factory, raises):
        responses.get("https://stac.test/c1", status=403, body="nope")
        stac_io = stac_io_factory()
        with raises:
            stac_io.read_text("https://stac.test/c1")
        assert [c.request.headers.get("Authorization") for c in responses.calls] == ["Bearer t0k3n", None]

    @pytest.mark.parametrize("status_on_other", [200, 403])
    @responses.activate
    def test_rejection_after_cross_host_redirect(self, url_based_access_token_resolver, status_on_other):
        # `requests` strips the "Authorization" header on cross-host redirect, also no retry without it.

        def callback(request):
            auth = request.headers.get("Authorization")
            return status_on_other, {}, json.dumps({"msg": f"got {auth=} at {request.url}"})

        responses.get("https://stac.test/c1", status=302, headers={"Location": "https://other.stac.test/c1"})
        responses.add_callback(responses.GET, "https://other.stac.test/c1", callback=callback)

        auth = RequestsBearerTokenAuth(resolver=url_based_access_token_resolver)
        resp = requests.get("https://stac.test/c1", auth=auth)
        assert (resp.status_code, resp.json()) == (
            status_on_other,
            {"msg": "got auth=None at https://other.stac.test/c1"},
        )

        assert [
            (c.response.status_code, c.request.url, c.request.headers.get("Authorization")) for c in responses.calls
        ] == [
            (302, "https://stac.test/c1", "Bearer t0k3n"),
            (status_on_other, "https://other.stac.test/c1", None),
        ]

    @pytest.mark.parametrize(
        ["headers", "expected_msg", "expected_calls"],
        [
            (
                # Explicit authorization header in request: should be left as is, no rejection/retry logic applied.
                {"Authorization": "Bearer CustomT0k3n"},
                "got auth='Bearer CustomT0k3n'",
                [
                    (403, "https://stac.test/c1", "Bearer CustomT0k3n"),
                ],
            ),
            (
                # No explicit auth header: one should be added automatically
                # by RequestsBearerTokenAuth, with a retry on rejection.
                {},
                "got auth=None",
                [
                    (403, "https://stac.test/c1", "Bearer t0k3n"),
                    (403, "https://stac.test/c1", None),
                ],
            ),
        ],
    )
    @responses.activate
    def test_explicit_headers_untouched(self, url_based_access_token_resolver, headers, expected_msg, expected_calls):
        def callback(request):
            auth = request.headers.get("Authorization")
            return 403, {}, json.dumps({"msg": f"got {auth=}"})

        responses.add_callback(responses.GET, "https://stac.test/c1", callback=callback)

        session = requests.Session()
        session.auth = RequestsBearerTokenAuth(resolver=url_based_access_token_resolver)

        resp = session.get("https://stac.test/c1", headers=headers)
        assert (resp.status_code, resp.json()) == (403, {"msg": expected_msg})
        assert [
            (c.response.status_code, c.request.url, c.request.headers.get("Authorization")) for c in responses.calls
        ] == expected_calls

    @pytest.mark.parametrize(
        ["orig_auth", "expected"],
        [
            # stac_api_auth_state overwrites auth
            (None, dirty_equals.IsInstance(RequestsBearerTokenAuth)),
            # orig auth is preserved if already set
            (("john", "j0hn"), ("john", "j0hn")),
        ],
    )
    def test_existing_session_auth(self, setup_stac_api_auth_state, orig_auth, expected):
        session = requests.Session()
        session.auth = orig_auth
        ResilientStacIO(session=session)
        assert session.auth == expected


class TestStacApiAuthState:
    def test_empty(self):
        assert stac_api_auth_state.get_access_token_resolver() is None
        assert stac_api_auth_state.build_requests_auth_handler() is None
        assert base64.b64decode(stac_api_auth_state.build_batch_job_access_tokens_snapshot()) == b"null"

    def test_from_config(self, oidc_mock, monkeypatch, client_credentials):
        monkeypatch.setenv("STAC_TEST_CREDENTIALS", _env_var_encode_client_credentials(client_credentials))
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
            assert resolver.resolve_access_token("https://stac.test/search") == "client-123:token-0"

            # get_access_token_resolver does lazy init and returns same resolver on subsequent calls
            assert stac_api_auth_state.get_access_token_resolver() is resolver

    def test_batch_job_relay(self, oidc_mock, monkeypatch, client_credentials):
        monkeypatch.setenv("STAC_TEST_CREDENTIALS", _env_var_encode_client_credentials(client_credentials))
        other_client_credentials = ClientCredentials(
            oidc_issuer=oidc_mock.oidc_issuer,
            client_id="client-456",
            client_secret="0th3r-s3cr3t",
        )
        oidc_mock.register_client(other_client_credentials)
        monkeypatch.setenv("STAC_TEST_CREDENTIALS_OTHER", _env_var_encode_client_credentials(other_client_credentials))
        config = [
            {
                "url_prefixes": ["https://stac.test/"],
                "access_token_sources": [
                    {"type": "oidc_client_credentials", "client_credentials_env_var": "STAC_TEST_CREDENTIALS"}
                ],
            },
            {
                "url_prefixes": ["https://other.stac.test/"],
                "access_token_sources": [
                    {"type": "oidc_client_credentials", "client_credentials_env_var": "STAC_TEST_CREDENTIALS_OTHER"}
                ],
            },
        ]
        with gps_config_overrides(stac_api_access_tokens=config):
            # Build snapshot (web app side)
            snapshot = stac_api_auth_state.build_batch_job_access_tokens_snapshot()
            assert json.loads(base64.b64decode(snapshot)) == [
                {"url_prefixes": ["https://stac.test/"], "access_token": "client-123:token-0"},
                {"url_prefixes": ["https://other.stac.test/"], "access_token": "client-456:token-1"},
            ]

        # Load snapshot (batch job side): no access to client secret or `stac_api_access_tokens` config
        monkeypatch.delenv("STAC_TEST_CREDENTIALS")
        monkeypatch.delenv("STAC_TEST_CREDENTIALS_OTHER")
        stac_api_auth_state.reset()
        stac_api_auth_state.setup_batch_job(snapshot)
        resolver = stac_api_auth_state.get_access_token_resolver()
        assert resolver.resolve_access_token("https://stac.test/search") == "client-123:token-0"
        assert resolver.resolve_access_token("https://other.stac.test/search") == "client-456:token-1"
        assert len(oidc_mock.issued_tokens) == 2

    @pytest.mark.parametrize(
        "encoded_snapshot",
        [
            None,
            "",
            "garbage!",
            base64.b64encode(b"null").decode("utf-8"),
            base64.b64encode(b"[]").decode("utf-8"),
            base64.b64encode(b"{}").decode("utf-8"),
        ],
    )
    def test_batch_job_relay_missing(self, encoded_snapshot):
        """Web app oriented config does not leak into batch job side of the setup, even if the snapshot is missing or invalid."""
        config = [
            {
                "url_prefixes": ["https://stac.test/"],
                "access_token_sources": [
                    {"type": "oidc_client_credentials", "client_credentials_env_var": "STAC_TEST_CREDENTIALS"}
                ],
            }
        ]
        with gps_config_overrides(stac_api_access_tokens=config):
            # Baseline
            resolver = stac_api_auth_state.get_access_token_resolver()
            assert resolver.build_access_tokens_snapshot() == [
                {"url_prefixes": ["https://stac.test/"], "access_token": None}
            ]

            # Batch job style setup
            stac_api_auth_state.setup_batch_job(encoded_snapshot)
            resolver = stac_api_auth_state.get_access_token_resolver()
            # No resolver at all: new auth code is fully bypassed
            assert resolver is None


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
