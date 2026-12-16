"""
Authentication of STAC API requests:
send an access token along with requests to allow-listed STAC APIs (e.g. for throttling purposes).

Overview:
- `AccessTokenProvider` implementations provide the access token:
  `ClientCredentialsAccessTokenProvider` (web app: OIDC client credentials flow, with caching and refresh)
  or `StaticAccessTokenProvider` (batch job: token snapshot passed from the web app, no refresh).
- `BearerTokenHeaders` (HTTP library agnostic) maps URLs to a chain of access token providers
  (first one providing a token wins) and builds the "Authorization" header.
- `RequestsBearerTokenAuth`: adapter to hook `BearerTokenHeaders` into `requests` (as `session.auth`).
- `StacApiAuth`: process-wide state (`stac_api_auth`), built from the `stac_api_auth` backend config.
"""

import abc
import base64
import json
import logging
import os
import re
import threading
import time
from typing import Callable, Dict, Iterable, List, NamedTuple, Optional, Sequence, Tuple

import requests
import requests.auth
from openeo.rest.auth.oidc import OidcClientCredentialsAuthenticator, OidcClientInfo, OidcProviderInfo

from openeogeotrellis.config import get_backend_config
from openeogeotrellis.util.url import UrlPrefixMatcher

_log = logging.getLogger(__name__)


class AccessTokenProvider(metaclass=abc.ABCMeta):
    @abc.abstractmethod
    def get_access_token(self) -> Optional[str]:
        """Get access token, or `None` when not available (fail open: do the request without token)."""
        ...

    def handle_rejected_token(self, access_token: str) -> None:
        """
        Handle the rejection of an access token (e.g. 401/403 response),
        for example by no longer providing it.

        Note: the rejected token is not necessarily one of this provider's tokens
        (e.g. all providers of a fallback chain are informed about each rejection),
        so implementations should ignore tokens they don't know.
        """
        pass


class StaticAccessTokenProvider(AccessTokenProvider):
    """
    Fixed access token (e.g. snapshot passed to a batch job): no refresh attempts.
    Once rejected, it is not provided anymore.
    """

    def __init__(self, access_token: str):
        self._access_token: Optional[str] = access_token

    def get_access_token(self) -> Optional[str]:
        return self._access_token

    def handle_rejected_token(self, access_token: str) -> None:
        if access_token == self._access_token:
            self._access_token = None


class _CachedAccessToken(NamedTuple):
    access_token: str
    expires_at: float


class ClientCredentialsAccessTokenProvider(AccessTokenProvider):
    """
    Get access token with the OIDC client credentials flow (e.g. of a service account), with caching and refresh.
    Fails open: failures are logged (no exception),
    followed by a cooldown period without new refresh attempts.
    """

    # Cache time to live of access tokens without known lifetime.
    _DEFAULT_TTL = 5 * 60

    def __init__(
        self,
        *,
        oidc_issuer: str,
        client_id: str,
        client_secret_env_var: str,
        scopes: Optional[List[str]] = None,
        min_remaining_lifetime: float = 60 * 60,
        refresh_cooldown: float = 5 * 60,
        clock: Callable[[], float] = time.time,
    ):
        """
        :param client_secret_env_var: name of the environment variable holding the client secret
        :param min_remaining_lifetime: minimum remaining lifetime (in seconds) of the (cached) access token:
            it is refreshed when it would expire sooner than that
            (but not more often than at half of its lifetime).
            This also is the lifetime guarantee of the token snapshot passed to batch jobs.
        :param refresh_cooldown: time (in seconds) after failing to get an access token
            (or getting it rejected) during which no new attempts are made.
        """
        self._oidc_issuer = oidc_issuer
        self._client_id = client_id
        self._client_secret_env_var = client_secret_env_var
        self._scopes = scopes
        self._min_remaining_lifetime = min_remaining_lifetime
        self._refresh_cooldown = refresh_cooldown
        self._clock = clock
        self._lock = threading.Lock()
        self._authenticator: Optional[OidcClientCredentialsAuthenticator] = None
        self._cached: Optional[_CachedAccessToken] = None
        # Time to proactively get a new token, well before the cached one expires.
        self._refresh_at: float = 0
        # No refresh attempts before this time (after a failure or rejection).
        self._refresh_cooldown_until: float = 0

    @staticmethod
    def get_key(*, oidc_issuer: str, client_id: str, scopes: Optional[List[str]] = None, **kwargs) -> str:
        """
        Identifier of the client (service account), e.g. to share a single provider (token cache)
        between multiple URL prefix rules, or to pass tokens to a batch job.
        """
        key = f"{client_id}@{oidc_issuer}"
        if scopes:
            key += "#" + " ".join(sorted(scopes))
        return key

    @property
    def key(self) -> str:
        return self.get_key(oidc_issuer=self._oidc_issuer, client_id=self._client_id, scopes=self._scopes)

    def _get_authenticator(self) -> OidcClientCredentialsAuthenticator:
        if self._authenticator is None:
            # Note: lazy, because this involves env access and an OIDC discovery request.
            client_secret = os.environ.get(self._client_secret_env_var)
            if not client_secret:
                raise ValueError(f"Env var {self._client_secret_env_var!r} not set.")
            provider = OidcProviderInfo(issuer=self._oidc_issuer, scopes=self._scopes)
            client_info = OidcClientInfo(client_id=self._client_id, provider=provider, client_secret=client_secret)
            self._authenticator = OidcClientCredentialsAuthenticator(client_info=client_info)
        return self._authenticator

    def _get_unexpired_cached_token(self, now: float) -> Optional[str]:
        return self._cached.access_token if self._cached and now < self._cached.expires_at else None

    def get_access_token(self) -> Optional[str]:
        with self._lock:
            now = self._clock()
            # Cached token, and not yet time to refresh: use as is.
            if self._cached and now < self._refresh_at:
                return self._cached.access_token
            # Time to refresh, but in cooldown: no attempt, use cached token as long as it's not expired.
            if now < self._refresh_cooldown_until:
                return self._get_unexpired_cached_token(now)
            try:
                _log.debug(f"Getting access token for {self.key!r}")
                result = self._get_authenticator().get_tokens()
            except Exception as e:
                # Fail open: start cooldown, and use cached token as long as it's not expired.
                _log.warning(f"Failed to get access token for {self.key!r}: {e!r}")
                self._refresh_cooldown_until = now + self._refresh_cooldown
                return self._get_unexpired_cached_token(now)

            if result.expires_in:
                self._cached = _CachedAccessToken(access_token=result.access_token, expires_at=now + result.expires_in)
                # Refresh in time to guarantee a minimum remaining lifetime (e.g. for batch job snapshots),
                # but not more often than at half of the lifetime.
                self._refresh_at = now + max(result.expires_in - self._min_remaining_lifetime, result.expires_in / 2)
            else:
                # Unknown lifetime: assume a short one.
                self._cached = _CachedAccessToken(access_token=result.access_token, expires_at=now + self._DEFAULT_TTL)
                self._refresh_at = self._cached.expires_at
            return self._cached.access_token

    def handle_rejected_token(self, access_token: str) -> None:
        with self._lock:
            if self._cached and access_token == self._cached.access_token:
                # Drop the token, and avoid immediate refresh (rejection might be systematic).
                self._cached = None
                self._refresh_at = 0
                self._refresh_cooldown_until = self._clock() + self._refresh_cooldown


# Supported `type`s of access token sources in the `stac_api_auth` config.
# TODO: "user_access_token" (access token of the user, as first entry in a fallback chain)
ACCESS_TOKEN_SOURCE_OIDC_CLIENT_CREDENTIALS = "oidc_client_credentials"


class BearerTokenHeaders:
    """
    HTTP library agnostic provider of "Authorization: Bearer ..." headers,
    only for URLs matching URL prefixes of a rule.
    Each rule has a chain of access token providers: the first one providing a token is used.
    """

    def __init__(self, rules: Sequence[Tuple[UrlPrefixMatcher, Sequence[AccessTokenProvider]]]):
        self._rules = [(matcher, list(providers)) for matcher, providers in rules]

    @classmethod
    def from_config(
        cls,
        config: Sequence[dict],
        *,
        oidc_client_credentials_factory: Optional[Callable[..., Optional[AccessTokenProvider]]] = None,
    ) -> "BearerTokenHeaders":
        """
        Build from `stac_api_auth` backend config (list of dicts), e.g.:

            [
                {
                    "url_prefixes": ["https://stac.test/", ...],
                    # Access token sources to try in order
                    # (first one providing a token wins, without token: request without auth)
                    "access_token_sources": [
                        {
                            "type": "oidc_client_credentials",
                            "oidc_issuer": "https://oidc.test",
                            "client_id": "openeo-stac",
                            "client_secret_env_var": "STAC_TEST_CLIENT_SECRET",
                            # Optional: see `ClientCredentialsAccessTokenProvider` for details
                            "scopes": ["openid"],
                            "min_remaining_lifetime": 3600,
                            "refresh_cooldown": 300,
                        },
                    ],
                },
                ...
            ]

        The first rule with a matching URL prefix applies.
        Invalid rules or access token sources are logged and skipped (fail open).

        :param oidc_client_credentials_factory: factory to build a provider
            from the "oidc_client_credentials" source config fields
            (e.g. to use static tokens in a batch job instead).
            Default: `ClientCredentialsAccessTokenProvider` (a single instance per client).
        """
        providers_cache: Dict[str, Optional[AccessTokenProvider]] = {}

        def default_oidc_client_credentials_factory(**kwargs) -> AccessTokenProvider:
            return ClientCredentialsAccessTokenProvider(**kwargs)

        factory = oidc_client_credentials_factory or default_oidc_client_credentials_factory

        rules = []
        for rule_index, rule in enumerate(config):
            try:
                matcher = UrlPrefixMatcher(rule["url_prefixes"])
                sources = list(rule.get("access_token_sources", []))
            except Exception as e:
                _log.error(f"Skipping invalid `stac_api_auth` rule {rule_index}: {e!r}")
                continue
            providers = []
            for source_index, source in enumerate(sources):
                try:
                    source = dict(source)
                    source_type = source.pop("type", None)
                    if source_type == ACCESS_TOKEN_SOURCE_OIDC_CLIENT_CREDENTIALS:
                        key = ClientCredentialsAccessTokenProvider.get_key(**source)
                        if key not in providers_cache:
                            providers_cache[key] = factory(**source)
                        provider = providers_cache[key]
                    else:
                        raise ValueError(f"Unsupported type {source_type!r}")
                except Exception as e:
                    _log.error(f"Skipping invalid `stac_api_auth` rule {rule_index} source {source_index}: {e!r}")
                    continue
                if provider:
                    providers.append(provider)
            rules.append((matcher, providers))
        return cls(rules)

    def _find_providers(self, url: str) -> List[AccessTokenProvider]:
        for matcher, providers in self._rules:
            if matcher.match(url):
                return providers
        return []

    def get_headers(self, url: str) -> Dict[str, str]:
        for provider in self._find_providers(url):
            access_token = provider.get_access_token()
            if access_token:
                return {"Authorization": f"Bearer {access_token}"}
        return {}

    def handle_rejected_token(self, url: str, access_token: str) -> None:
        """
        Handle the rejection of an access token for the given URL:
        pass it on to all providers of the matching rule (each provider ignores tokens it doesn't know).
        """
        for provider in self._find_providers(url):
            provider.handle_rejected_token(access_token=access_token)

    def get_client_credentials_access_tokens(self) -> Dict[str, str]:
        """
        Snapshot of currently available client credentials based access tokens
        (e.g. to pass to a batch job), per client key.
        """
        tokens = {}
        for _, providers in self._rules:
            for provider in providers:
                if isinstance(provider, ClientCredentialsAccessTokenProvider) and provider.key not in tokens:
                    access_token = provider.get_access_token()
                    if access_token:
                        tokens[provider.key] = access_token
        return tokens


class RequestsBearerTokenAuth(requests.auth.AuthBase):
    """
    Adapter to use `BearerTokenHeaders` as `requests` auth (e.g. as `session.auth`).

    When the access token is rejected (401/403 response):
    retry once without access token (fail open: default throttling is better than a hard failure).
    """

    _REJECTED_STATUS_CODES = (401, 403)

    def __init__(self, headers: BearerTokenHeaders):
        self._headers = headers

    def __call__(self, request: requests.PreparedRequest) -> requests.PreparedRequest:
        # Don't interfere with requests that already have explicit authorization.
        if request.url and "Authorization" not in request.headers:
            headers = self._headers.get_headers(url=request.url)
            if headers:
                request.headers.update(headers)
                request.register_hook("response", self._retry_without_token_if_rejected)
        return request

    def _retry_without_token_if_rejected(self, response: requests.Response, **kwargs) -> requests.Response:
        # Same approach as `requests.auth.HTTPDigestAuth.handle_401`.
        if response.status_code not in self._REJECTED_STATUS_CODES:
            return response

        url = response.request.url
        authorization = response.request.headers.get("Authorization", "")
        _log.warning(f"Access token rejected for {url!r} (status {response.status_code}): retrying without token.")
        self._headers.handle_rejected_token(url=url, access_token=authorization.removeprefix("Bearer "))

        # Consume content and release the original connection to allow the new request to reuse it.
        response.content
        response.close()
        retry = response.request.copy()
        del retry.headers["Authorization"]
        # Avoid handling the response of the retry again.
        retry.deregister_hook("response", self._retry_without_token_if_rejected)

        retry_response = response.connection.send(retry, **kwargs)
        retry_response.history.append(response)
        retry_response.request = retry
        return retry_response


class StacApiAuth:
    """
    Process-wide STAC API auth state:
    `BearerTokenHeaders` lazily built from the `stac_api_auth` backend config
    (or explicitly set up, e.g. in a batch job).
    """

    def __init__(self):
        self._lock = threading.Lock()
        self._initialized = False
        self._headers: Optional[BearerTokenHeaders] = None

    def reset(self) -> None:
        """Reset to (lazy) initialization from config."""
        with self._lock:
            self._initialized = False
            self._headers = None

    def set_headers(self, headers: Optional[BearerTokenHeaders]) -> None:
        with self._lock:
            self._headers = headers
            self._initialized = True

    def get_headers(self) -> Optional[BearerTokenHeaders]:
        with self._lock:
            if not self._initialized:
                config = get_backend_config().stac_api_auth
                self._headers = BearerTokenHeaders.from_config(config) if config else None
                self._initialized = True
            return self._headers

    def get_requests_auth(self) -> Optional[RequestsBearerTokenAuth]:
        """Get as `requests` auth (e.g. for `session.auth`), if any."""
        headers = self.get_headers()
        return RequestsBearerTokenAuth(headers) if headers else None

    def get_batch_job_access_tokens_snapshot(self) -> str:
        """
        Snapshot of the client credentials based access tokens (in the web app)
        to pass to a batch job (as JSON string).
        """
        try:
            headers = self.get_headers()
            tokens = headers.get_client_credentials_access_tokens() if headers else {}
        except Exception as e:
            _log.warning(f"Failed to get STAC API access tokens for batch job: {e!r}")
            tokens = {}
        return json.dumps(tokens)

    def setup_batch_job(self, encoded_tokens: Optional[str]) -> None:
        """
        Set up in a batch job, from the (base64 encoded JSON) access token snapshot passed by the web app.
        Note: the batch job does not have the client credentials, so no refresh attempts.
        """
        headers = None
        try:
            tokens: Dict[str, str] = json.loads(base64.b64decode(encoded_tokens)) if encoded_tokens else {}
        except Exception as e:
            _log.warning(f"Failed to decode STAC API access tokens in batch job: {e!r}")
            tokens = {}
        try:

            def oidc_client_credentials_factory(**kwargs) -> Optional[AccessTokenProvider]:
                key = ClientCredentialsAccessTokenProvider.get_key(**kwargs)
                if tokens.get(key):
                    return StaticAccessTokenProvider(tokens[key])
                _log.warning(f"No STAC API access token for {key!r} in batch job.")
                return None

            config = get_backend_config().stac_api_auth
            if config:
                headers = BearerTokenHeaders.from_config(
                    config, oidc_client_credentials_factory=oidc_client_credentials_factory
                )
        except Exception as e:
            _log.warning(f"Failed to set up STAC API auth in batch job: {e!r}")
        # Always explicitly set up (also without headers): no attempts to use client credentials in batch job.
        self.set_headers(headers)


stac_api_auth = StacApiAuth()


class _RedactAuthorizationLogFilter(logging.Filter):
    """
    Redact "Authorization" header values from log messages that dump request headers, e.g.
        "GET https://... Headers: {'User-Agent': ..., 'Authorization': 'Bearer xxx'}"

    in pystac (https://github.com/stac-utils/pystac/issues/1878)
    and pystac-client (https://github.com/stac-utils/pystac-client/issues/965)
    """

    # TODO remove this workaround/helper when properly fixed upstream

    _PATTERN = re.compile(r"""(['"]Authorization['"]\s*:\s*['"])[^'"]*""", flags=re.IGNORECASE)

    def filter(self, record: logging.LogRecord) -> bool:
        redacted, count = self._PATTERN.subn(r"\1<redacted>", record.getMessage())
        if count:
            record.msg = redacted
            # `getMessage()` already interpolated `args` into the message:
            # drop them to avoid a second (broken) interpolation when the record is formatted.
            record.args = ()
        return True

    @classmethod
    def install(cls, logger_names: Iterable[str] = ("pystac.stac_io", "pystac_client.stac_api_io")):
        """Install this filter (idempotently) on the given (upstream) loggers that dump request headers."""
        for name in logger_names:
            upstream_logger = logging.getLogger(name)
            if not any(isinstance(f, cls) for f in upstream_logger.filters):
                upstream_logger.addFilter(cls())


_RedactAuthorizationLogFilter.install()
