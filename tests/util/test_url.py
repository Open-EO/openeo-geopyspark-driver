import pytest

from openeogeotrellis.util.url import UrlPrefixMatcher


class TestUrlPrefixMatcher:
    @pytest.mark.parametrize(
        ["prefix", "expected"],
        [
            ("https://stac.test/", "https://stac.test/"),
            ("https://stac.test", "https://stac.test/"),
            ("HTTPS://Stac.Test/V1/", "https://stac.test/V1/"),
            ("https://stac.test:8443", "https://stac.test:8443/"),
        ],
    )
    def test_normalization(self, prefix, expected):
        assert UrlPrefixMatcher([prefix]).prefixes == (expected,)

    @pytest.mark.parametrize("prefix", ["stac.test", "stac.test/v1", "/v1/", "https://", ""])
    def test_invalid_prefix(self, prefix):
        with pytest.raises(ValueError, match="must include protocol and host"):
            UrlPrefixMatcher(["https://stac.test/", prefix])

    @pytest.mark.parametrize(
        ["url", "expected"],
        [
            ("https://stac.test/", True),
            ("https://stac.test", True),
            ("https://stac.test/collections/c1/items?limit=10", True),
            ("HTTPS://STAC.TEST/search", True),
            ("https://other.test/v1/search", True),
            ("https://other.test/v2/search", False),
            ("https://stac.test.evil.test/", False),
            ("https://stac.test:8443/", False),
            ("http://stac.test/", False),
            ("/relative/path", False),
        ],
    )
    def test_match(self, url, expected):
        matcher = UrlPrefixMatcher(["https://stac.test", "https://other.test/v1/"])
        assert matcher.match(url) == expected

    def test_empty(self):
        assert UrlPrefixMatcher([]).match("https://stac.test/") is False
