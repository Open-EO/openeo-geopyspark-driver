"""
Authentication of STAC API requests:
send an access token along with requests to allow-listed STAC APIs (e.g. for throttling purposes).

Overview:
- `AccessTokenProvider` implementations provide the access token:
  `ClientCredentialsAccessTokenProvider` (web app: OIDC client credentials flow, with caching and refresh)
  or `StaticAccessTokenProvider` (batch job: per URL prefix token snapshot passed from the web app, no refresh).
- `UrlBasedAccessTokenResolver` (HTTP library agnostic) resolves the access token to use with a URL
  (through a chain of access token providers: first one providing a token wins).
- `RequestsBearerTokenAuth`: adapter to hook `UrlBasedAccessTokenResolver` into `requests` (as `session.auth`),
  building the "Authorization" header.
- `StacApiAuth`: process-wide state (`stac_api_auth`), built from the `stac_request_auth_handling` backend config.
"""

from __future__ import annotations

import abc
import base64
import json
import logging
import os
import re
import threading
import time
from typing import Iterable, List, Optional, Sequence, Tuple

import requests
import requests.auth
from openeo_driver.util.auth import ClientCredentials, ClientCredentialsAccessTokenHelper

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


class ClientCredentialsAccessTokenProvider(AccessTokenProvider):
    """
    Get access token with the OIDC client credentials flow (e.g. of a service account),
    with caching and refresh (by openeo_driver's `ClientCredentialsAccessTokenHelper`).
    Fails open: failures are logged (no exception),
    followed by a cooldown period without access token and new attempts.
    """

    def __init__(
        self,
        *,
        credentials: ClientCredentials,
        min_remaining_lifetime: float = 60 * 60,
        refresh_cooldown: float = 5 * 60,
    ):
        """
        :param min_remaining_lifetime: minimum remaining lifetime (in seconds) of the (cached) access token:
            it is refreshed when it would expire sooner than that.
            This also is the lifetime guarantee of the token snapshot passed to batch jobs.
            Must be (well) below the actual token lifetime, otherwise a new token is fetched for each request.
        :param refresh_cooldown: time (in seconds) after failing to get an access token
            (or getting it rejected) during which no access token is provided and no new attempts are made.
        """
        self._credentials = credentials
        self._min_remaining_lifetime = min_remaining_lifetime
        self._refresh_cooldown = refresh_cooldown
        self._helper: Optional[ClientCredentialsAccessTokenHelper] = None
        # Last provided access token (to recognize rejections).
        self._access_token: Optional[str] = None
        self._refresh_cooldown_until: float = 0

    def __repr__(self) -> str:
        # Note: `ClientCredentials.__repr__` does not include the secret.
        return f"{self.__class__.__name__}({self._credentials!r})"

    def _get_helper(self) -> ClientCredentialsAccessTokenHelper:
        if self._helper is None:
            # Note: lazy, because this involves an OIDC discovery request.
            self._helper = ClientCredentialsAccessTokenHelper(
                credentials=self._credentials, expiration_buffer=self._min_remaining_lifetime
            )
        return self._helper

    def _start_refresh_cooldown(self) -> None:
        self._access_token = None
        self._refresh_cooldown_until = time.time() + self._refresh_cooldown

    def get_access_token(self) -> Optional[str]:
        if time.time() < self._refresh_cooldown_until:
            return None
        try:
            self._access_token = self._get_helper().get_access_token()
        except Exception as e:
            _log.warning(f"Failed to get access token with {self!r}: {e!r}")
            self._start_refresh_cooldown()
        return self._access_token

    def handle_rejected_token(self, access_token: str) -> None:
        if self._access_token and access_token == self._access_token:
            # Drop the token, and avoid immediate refresh (rejection might be systematic).
            self._helper.invalidate_cache()
            self._start_refresh_cooldown()


# Supported `type`s of access token sources in the `stac_request_auth_handling` config.
# TODO: "user_access_token" (access token of the user, as first entry in a fallback chain)
ACCESS_TOKEN_SOURCE_OIDC_CLIENT_CREDENTIALS = "oidc_client_credentials"


class UrlBasedAccessTokenResolver:
    """
    HTTP library agnostic resolver of the access token to use with a given URL (if any).

    Implemented with rules of URL prefixes (the first rule with a matching prefix applies),
    each with a chain of access token providers (the first one providing a token is used).
    """

    def __init__(self, rules: Sequence[Tuple[UrlPrefixMatcher, Sequence[AccessTokenProvider]]]):
        self._rules = [(matcher, list(providers)) for matcher, providers in rules]

    @classmethod
    def from_config(cls, config: Sequence[dict]) -> UrlBasedAccessTokenResolver:
        """
        Build from `stac_request_auth_handling` backend config (list of dicts), e.g.:

            [
                {
                    "url_prefixes": ["https://stac.foobar.test/", ...],
                    # Access token sources to try in order
                    # (first one providing a token wins, without token: request without auth)
                    "access_token_sources": [
                        {
                            "type": "oidc_client_credentials",
                            # Env var with client credentials string "{client_id}:{client_secret}@{oidc_issuer}"
                            # (see `ClientCredentials.from_credentials_string`).
                            "client_credentials_env_var": "OPENEO_STAC_API_FOOBAR_CLIENT_CREDENTIALS",
                            # Optional: see `ClientCredentialsAccessTokenProvider` for details
                            "min_remaining_lifetime": 3600,
                            "refresh_cooldown": 300,
                        },
                    ],
                },
                ...
            ]

        The first rule with a matching URL prefix applies.
        Each access token source gets its own provider (and token cache):
        put all URL prefixes using the same service account in a single rule.
        Invalid rules or access token sources are logged and skipped (fail open).
        """
        rules = []
        for rule_index, rule in enumerate(config):
            try:
                matcher = UrlPrefixMatcher(rule["url_prefixes"])
                sources = list(rule.get("access_token_sources", []))
            except Exception as e:
                _log.error(f"Skipping invalid `stac_request_auth_handling` rule {rule_index}: {e!r}")
                continue
            providers = []
            for source_index, source in enumerate(sources):
                try:
                    source = dict(source)
                    source_type = source.pop("type", None)
                    if source_type == ACCESS_TOKEN_SOURCE_OIDC_CLIENT_CREDENTIALS:
                        providers.append(cls._build_client_credentials_provider(**source))
                    else:
                        raise ValueError(f"Unsupported type {source_type!r}")
                except Exception as e:
                    _log.error(
                        f"Skipping invalid `stac_request_auth_handling` rule {rule_index} source {source_index}: {e!r}"
                    )
            rules.append((matcher, providers))
        return cls(rules)

    @staticmethod
    def _build_client_credentials_provider(
        *, client_credentials_env_var: str, **kwargs
    ) -> ClientCredentialsAccessTokenProvider:
        credentials_string = os.environ.get(client_credentials_env_var)
        if not credentials_string:
            raise ValueError(f"Env var {client_credentials_env_var!r} not set.")
        credentials = ClientCredentials.from_credentials_string(credentials_string, strict=True)
        return ClientCredentialsAccessTokenProvider(credentials=credentials, **kwargs)

    @classmethod
    def from_access_tokens_snapshot(cls, snapshot: Sequence[dict]) -> UrlBasedAccessTokenResolver:
        """Build from an access token snapshot (see `build_access_tokens_snapshot`), without refresh capabilities."""
        return cls(
            [
                (
                    UrlPrefixMatcher(rule["url_prefixes"]),
                    [StaticAccessTokenProvider(rule["access_token"])] if rule.get("access_token") else [],
                )
                for rule in snapshot
            ]
        )

    def build_access_tokens_snapshot(self) -> List[dict]:
        """
        Snapshot of the currently provided access token per rule (e.g. to pass to a batch job), e.g.:
            [{"url_prefixes": ["https://stac.test/"], "access_token": "..."}, ...]

        Rules without access token are included too, to preserve the rule order semantics.
        """
        return [
            {"url_prefixes": list(matcher.prefixes), "access_token": self._first_access_token(providers)}
            for matcher, providers in self._rules
        ]

    def _find_providers(self, url: str) -> List[AccessTokenProvider]:
        for matcher, providers in self._rules:
            if matcher.match(url):
                return providers
        return []

    @staticmethod
    def _first_access_token(providers: Sequence[AccessTokenProvider]) -> Optional[str]:
        for provider in providers:
            access_token = provider.get_access_token()
            if access_token:
                return access_token
        return None

    def resolve_access_token(self, url: str) -> Optional[str]:
        """Access token to use with the given URL, or `None` (no access token)."""
        return self._first_access_token(self._find_providers(url))

    def handle_rejected_token(self, url: str, access_token: str) -> None:
        """
        Handle the rejection of an access token for the given URL:
        pass it on to all providers of the matching rule (each provider ignores tokens it doesn't know).
        """
        for provider in self._find_providers(url):
            provider.handle_rejected_token(access_token=access_token)


class RequestsBearerTokenAuth(requests.auth.AuthBase):
    """
    Adapter to use `UrlBasedAccessTokenResolver` as `requests` auth (e.g. as `session.auth`),
    sending the access token as "Authorization: Bearer ..." header.

    When the access token is rejected (401/403 response):
    retry once without access token (fail open: default throttling is better than a hard failure).
    """

    _REJECTED_STATUS_CODES = (401, 403)

    def __init__(self, resolver: UrlBasedAccessTokenResolver):
        self._resolver = resolver

    def __call__(self, request: requests.PreparedRequest) -> requests.PreparedRequest:
        # Don't interfere with requests that already have explicit authorization.
        if request.url and "Authorization" not in request.headers:
            access_token = self._resolver.resolve_access_token(url=request.url)
            if access_token:
                request.headers["Authorization"] = f"Bearer {access_token}"
                request.register_hook("response", self._retry_without_token_if_rejected)
        return request

    def _retry_without_token_if_rejected(self, response: requests.Response, **kwargs) -> requests.Response:
        # Same approach as `requests.auth.HTTPDigestAuth.handle_401`.
        if response.status_code not in self._REJECTED_STATUS_CODES:
            return response
        if "Authorization" not in response.request.headers:
            # E.g. stripped by `requests` on cross-host redirect: nothing to retry without.
            return response

        url = response.request.url
        authorization = response.request.headers.get("Authorization", "")
        _log.warning(f"Access token rejected for {url!r} (status {response.status_code}): retrying without token.")
        self._resolver.handle_rejected_token(url=url, access_token=authorization.removeprefix("Bearer "))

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
    `UrlBasedAccessTokenResolver` lazily built from the `stac_request_auth_handling` backend config
    (or explicitly set up, e.g. in a batch job).
    """

    def __init__(self):
        self._lock = threading.Lock()
        self._initialized = False
        self._resolver: Optional[UrlBasedAccessTokenResolver] = None

    def reset(self) -> None:
        """Reset to (lazy) initialization from config."""
        with self._lock:
            self._initialized = False
            self._resolver = None

    def set_access_token_resolver(self, resolver: Optional[UrlBasedAccessTokenResolver]) -> None:
        with self._lock:
            self._resolver = resolver
            self._initialized = True

    def get_access_token_resolver(self) -> Optional[UrlBasedAccessTokenResolver]:
        with self._lock:
            if not self._initialized:
                config = get_backend_config().stac_request_auth_handling
                self._resolver = UrlBasedAccessTokenResolver.from_config(config) if config else None
                self._initialized = True
            return self._resolver

    def get_requests_auth(self) -> Optional[RequestsBearerTokenAuth]:
        """Get as `requests` auth (e.g. for `session.auth`), if any."""
        resolver = self.get_access_token_resolver()
        return RequestsBearerTokenAuth(resolver) if resolver else None

    def build_batch_job_access_tokens_snapshot(self) -> str:
        """
        Snapshot of the current access tokens (in the web app)
        to pass to a batch job (as base64 encoded JSON, e.g. to safely embed in templates).
        """
        try:
            resolver = self.get_access_token_resolver()
            snapshot = resolver.build_access_tokens_snapshot() if resolver else []
        except Exception as e:
            _log.warning(f"Failed to get STAC API access tokens for batch job: {e!r}")
            snapshot = []
        return base64.b64encode(json.dumps(snapshot).encode("utf8")).decode("ascii")

    def setup_batch_job(self, encoded_snapshot: Optional[str]) -> None:
        """
        Set up in a batch job, from the (base64 encoded JSON) access token snapshot passed by the web app.
        Note: the batch job does not have the client credentials (or `stac_request_auth_handling` config), so no refresh attempts.
        """
        resolver = None
        try:
            snapshot = json.loads(base64.b64decode(encoded_snapshot)) if encoded_snapshot else []
            resolver = UrlBasedAccessTokenResolver.from_access_tokens_snapshot(snapshot)
        except Exception as e:
            _log.warning(f"Failed to set up STAC API auth in batch job: {e!r}")
        # Always explicitly set up (also without resolver): no attempts to use client credentials in batch job.
        self.set_access_token_resolver(resolver)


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
