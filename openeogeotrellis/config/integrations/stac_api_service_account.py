import os
from pathlib import Path
from typing import List, Optional, Union

import attrs

from openeogeotrellis.util.url import UrlPrefixMatcher


def _validate_url_prefixes(instance, attribute, value):
    # Fail early (at config load time) on invalid URL prefixes.
    UrlPrefixMatcher(value)


@attrs.frozen(kw_only=True)
class StacApiServiceAccountConfig:
    """
    Service account (OIDC client credentials) whose access token
    should be sent along with requests to certain STAC APIs (e.g. for throttling purposes).
    """

    """Identifier of this service account (e.g. for logging and for passing tokens to batch jobs)."""
    id: str

    """
    URL prefixes of the STAC API(s) that should receive the access token,
    including protocol and host (e.g. "https://stac.test/" or "https://stac.test/v1/").
    """
    url_prefixes: List[str] = attrs.field(validator=_validate_url_prefixes)

    oidc_issuer: str
    client_id: str

    """
    Where to find the client secret (not in the config itself):
    name of an environment variable or path of a file holding the secret.
    """
    client_secret_env_var: Optional[str] = None
    client_secret_file: Optional[Union[str, Path]] = None

    """Optional OIDC scopes to request."""
    scopes: Optional[List[str]] = None

    """
    Minimum remaining lifetime (in seconds) of the (cached) access token:
    it is refreshed when it would expire sooner than that.
    This also is the lifetime guarantee of the token snapshot passed to batch jobs
    (which do not refresh the token).
    Should be well below the actual token lifetime (e.g. 1 hour for tokens with 2 hours lifetime):
    the token is never refreshed more often than at half of its lifetime.
    """
    min_remaining_lifetime: float = 60 * 60

    """Back-off time (in seconds) after failing to get an access token (or getting it rejected)."""
    failure_backoff: float = 5 * 60

    def __attrs_post_init__(self):
        if (self.client_secret_env_var is None) == (self.client_secret_file is None):
            raise ValueError(
                f"{self.__class__.__name__} {self.id!r}: exactly one of `client_secret_env_var` or `client_secret_file` must be set."
            )

    def get_client_secret(self) -> str:
        if self.client_secret_env_var:
            secret = os.environ.get(self.client_secret_env_var)
            if not secret:
                raise ValueError(f"Service account {self.id!r}: env var {self.client_secret_env_var!r} not set.")
            return secret
        else:
            return Path(self.client_secret_file).read_text().strip()


def validate_unique_service_account_ids(instance, attribute, value: List[StacApiServiceAccountConfig]):
    ids = [sa.id for sa in value]
    duplicates = sorted({i for i in ids if ids.count(i) > 1})
    if duplicates:
        raise ValueError(f"Duplicate STAC API service account ids: {duplicates!r}")
