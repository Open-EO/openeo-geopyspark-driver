"""
Authentication of STAC API requests:
send a service account access token along with requests to allow-listed STAC APIs (for throttling purposes).

Overview:
- `AccessTokenProvider` implementations provide the access token:
  `ClientCredentialsAccessTokenProvider` (web app: OIDC client credentials flow, with caching and refresh)
  or `StaticAccessTokenProvider` (batch job: token snapshot passed from the web app, no refresh).
- `BearerTokenHeaders` (HTTP library agnostic) maps URLs to the appropriate access token provider
  and builds the "Authorization" header.
- `RequestsBearerTokenAuth`: adapter to hook `BearerTokenHeaders` into `requests` (as `session.auth`).
- A process-wide `BearerTokenHeaders` instance: `get_stac_api_auth_headers()`.
"""

import abc
import base64
import json
import logging
import re
import threading
import time
from typing import Callable, Dict, Iterable, Mapping, Optional, Tuple

import requests
import requests.auth
from openeo.rest.auth.oidc import OidcClientCredentialsAuthenticator, OidcClientInfo, OidcProviderInfo

from openeogeotrellis.config import get_backend_config
from openeogeotrellis.config.integrations.stac_api_service_account import StacApiServiceAccountConfig
from openeogeotrellis.util.url import UrlPrefixMatcher

_log = logging.getLogger(__name__)


class AccessTokenProvider(metaclass=abc.ABCMeta):
    @abc.abstractmethod
    def get_access_token(self) -> Optional[str]:
        """Get access token, or `None` when not available (fail open: do the request without token)."""
        ...

    def report_rejected(self, access_token: str) -> None:
        """Report that the given access token was rejected (e.g. 401/403 response)."""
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

    def report_rejected(self, access_token: str) -> None:
        if access_token == self._access_token:
            self._access_token = None


class ClientCredentialsAccessTokenProvider(AccessTokenProvider):
    """
    Get access token with the OIDC client credentials flow, with caching and refresh.
    Fails open: failures are logged (no exception), followed by a back-off period without new attempts.
    """

    # Cache time to live of access tokens without known lifetime.
    _DEFAULT_TTL = 5 * 60

    def __init__(self, config: StacApiServiceAccountConfig, *, clock: Callable[[], float] = time.time):
        self._config = config
        self._clock = clock
        self._lock = threading.Lock()
        self._authenticator: Optional[OidcClientCredentialsAuthenticator] = None
        self._access_token: Optional[str] = None
        self._expires_at: float = 0
        self._refresh_at: float = 0
        self._backoff_until: float = 0

    def _get_authenticator(self) -> OidcClientCredentialsAuthenticator:
        if self._authenticator is None:
            # Note: lazy, because this involves file/env access and an OIDC discovery request.
            provider = OidcProviderInfo(issuer=self._config.oidc_issuer, scopes=self._config.scopes)
            client_info = OidcClientInfo(
                client_id=self._config.client_id,
                provider=provider,
                client_secret=self._config.get_client_secret(),
            )
            self._authenticator = OidcClientCredentialsAuthenticator(client_info=client_info)
        return self._authenticator

    def _get_valid_cached_token(self, now: float) -> Optional[str]:
        return self._access_token if now < self._expires_at else None

    def get_access_token(self) -> Optional[str]:
        with self._lock:
            now = self._clock()
            if self._access_token and now < self._refresh_at:
                return self._access_token
            if now < self._backoff_until:
                return self._get_valid_cached_token(now)
            try:
                _log.debug(f"Getting access token for STAC API service account {self._config.id!r}")
                result = self._get_authenticator().get_tokens()
            except Exception as e:
                _log.warning(f"Failed to get access token for STAC API service account {self._config.id!r}: {e!r}")
                self._backoff_until = now + self._config.failure_backoff
                return self._get_valid_cached_token(now)

            self._access_token = result.access_token
            if result.expires_in:
                self._expires_at = now + result.expires_in
                # Refresh in time to guarantee a minimum remaining lifetime (e.g. for batch job snapshots),
                # but not more often than at half of the lifetime.
                self._refresh_at = now + max(
                    result.expires_in - self._config.min_remaining_lifetime, result.expires_in / 2
                )
            else:
                self._expires_at = self._refresh_at = now + self._DEFAULT_TTL
            return self._access_token

    def report_rejected(self, access_token: str) -> None:
        with self._lock:
            if access_token == self._access_token:
                self._access_token = None
                self._expires_at = self._refresh_at = 0
                self._backoff_until = self._clock() + self._config.failure_backoff


class BearerTokenHeaders:
    """
    HTTP library agnostic provider of "Authorization: Bearer ..." headers,
    only for URLs matching the URL prefixes of an access token provider.
    """

    def __init__(self, entries: Mapping[str, Tuple[UrlPrefixMatcher, AccessTokenProvider]]):
        """
        :param entries: mapping of identifier (e.g. service account id) to URL prefix matcher and access token provider
        """
        self._entries = dict(entries)

    @classmethod
    def from_service_accounts(cls, service_accounts: Iterable[StacApiServiceAccountConfig]) -> "BearerTokenHeaders":
        return cls(
            {
                sa.id: (UrlPrefixMatcher(sa.url_prefixes), ClientCredentialsAccessTokenProvider(config=sa))
                for sa in service_accounts
            }
        )

    def _find_provider(self, url: str) -> Optional[AccessTokenProvider]:
        for matcher, provider in self._entries.values():
            if matcher.match(url):
                return provider
        return None

    def get_headers(self, url: str) -> Dict[str, str]:
        provider = self._find_provider(url)
        access_token = provider.get_access_token() if provider else None
        return {"Authorization": f"Bearer {access_token}"} if access_token else {}

    def report_rejected(self, url: str, access_token: str) -> None:
        provider = self._find_provider(url)
        if provider:
            provider.report_rejected(access_token=access_token)

    def get_access_tokens(self) -> Dict[str, str]:
        """Snapshot of currently available access tokens (e.g. to pass to a batch job), per identifier."""
        tokens = {id: provider.get_access_token() for id, (_, provider) in self._entries.items()}
        return {id: token for id, token in tokens.items() if token}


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
                request.register_hook("response", self._handle_rejected)
        return request

    def _handle_rejected(self, response: requests.Response, **kwargs) -> requests.Response:
        # Same approach as `requests.auth.HTTPDigestAuth.handle_401`.
        if response.status_code not in self._REJECTED_STATUS_CODES:
            return response

        url = response.request.url
        authorization = response.request.headers.get("Authorization", "")
        _log.warning(f"Access token rejected for {url!r} (status {response.status_code}): retrying without token.")
        self._headers.report_rejected(url=url, access_token=authorization.removeprefix("Bearer "))

        # Consume content and release the original connection to allow the new request to reuse it.
        response.content
        response.close()
        retry = response.request.copy()
        del retry.headers["Authorization"]
        # Avoid handling the response of the retry again.
        retry.deregister_hook("response", self._handle_rejected)

        retry_response = response.connection.send(retry, **kwargs)
        retry_response.history.append(response)
        retry_response.request = retry
        return retry_response


_process_auth_headers_lock = threading.Lock()
_process_auth_headers_initialized = False
_process_auth_headers: Optional[BearerTokenHeaders] = None


def get_stac_api_auth_headers() -> Optional[BearerTokenHeaders]:
    """
    Get the process-wide `BearerTokenHeaders` for STAC API requests
    (lazily built from config, unless explicitly set with `set_stac_api_auth_headers`).
    """
    global _process_auth_headers, _process_auth_headers_initialized
    with _process_auth_headers_lock:
        if not _process_auth_headers_initialized:
            service_accounts = get_backend_config().stac_api_service_accounts
            _process_auth_headers = (
                BearerTokenHeaders.from_service_accounts(service_accounts) if service_accounts else None
            )
            _process_auth_headers_initialized = True
        return _process_auth_headers


def set_stac_api_auth_headers(headers: Optional[BearerTokenHeaders]) -> None:
    """Explicitly set the process-wide `BearerTokenHeaders` for STAC API requests (e.g. in a batch job)."""
    global _process_auth_headers, _process_auth_headers_initialized
    with _process_auth_headers_lock:
        _process_auth_headers = headers
        _process_auth_headers_initialized = True


def get_stac_api_requests_auth() -> Optional[RequestsBearerTokenAuth]:
    """Get the process-wide STAC API auth as `requests` auth (if any)."""
    headers = get_stac_api_auth_headers()
    return RequestsBearerTokenAuth(headers) if headers else None


def get_batch_job_access_tokens_snapshot() -> str:
    """
    Snapshot of the STAC API service account access tokens (in the web app)
    to pass to a batch job (as a JSON string).
    """
    try:
        headers = get_stac_api_auth_headers()
        tokens = headers.get_access_tokens() if headers else {}
    except Exception as e:
        _log.warning(f"Failed to get STAC API service account access tokens for batch job: {e!r}")
        tokens = {}
    return json.dumps(tokens)


def setup_batch_job_stac_api_auth(encoded_tokens: Optional[str]) -> None:
    """
    Set up the process-wide STAC API auth in a batch job,
    from the (base64 encoded JSON) access token snapshot passed by the web app.
    Note: the batch job does not have the service account credentials, so there is no refresh.
    """
    entries = {}
    try:
        tokens = json.loads(base64.b64decode(encoded_tokens)) if encoded_tokens else {}
        for sa in get_backend_config().stac_api_service_accounts:
            if tokens.get(sa.id):
                entries[sa.id] = (UrlPrefixMatcher(sa.url_prefixes), StaticAccessTokenProvider(tokens[sa.id]))
            else:
                _log.warning(f"No access token for STAC API service account {sa.id!r} in batch job.")
    except Exception as e:
        _log.warning(f"Failed to set up STAC API auth in batch job: {e!r}")
    set_stac_api_auth_headers(BearerTokenHeaders(entries) if entries else None)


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
