import urllib.parse
from typing import Iterable, Tuple


class UrlPrefixMatcher:
    """
    Check URLs against an allow list of URL prefixes ("starts with" matching).

    Each prefix must include protocol and host, e.g. "https://stac.test/" or "https://stac.test/v1/".
    Prefixes are normalized: lowercase protocol and host, and at least "/" as path.
    The latter avoids that e.g. "https://stac.test" would also match "https://stac.test.evil.test/".
    URLs are normalized the same way before matching.
    """

    def __init__(self, prefixes: Iterable[str]):
        """
        :raises ValueError: when a prefix lacks protocol or host.
        """
        self._prefixes: Tuple[str, ...] = tuple(self._normalize(p) for p in prefixes)

    @property
    def prefixes(self) -> Tuple[str, ...]:
        return self._prefixes

    @staticmethod
    def _normalize(url: str) -> str:
        parts = urllib.parse.urlsplit(url)
        if not (parts.scheme and parts.netloc):
            raise ValueError(f"Invalid URL prefix {url!r}: must include protocol and host.")
        return urllib.parse.urlunsplit(
            (parts.scheme.lower(), parts.netloc.lower(), parts.path or "/", parts.query, parts.fragment)
        )

    def match(self, url: str) -> bool:
        try:
            url = self._normalize(url)
        except ValueError:
            return False
        return any(url.startswith(p) for p in self._prefixes)
