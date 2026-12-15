import datetime
import logging
from pathlib import Path

import boto3
import pystac
import pystac_client.stac_api_io
import pytest
import responses
from openeo.testing.stac import StacDummyBuilder
from openeo_driver.users import User

from openeogeotrellis.integrations.stac import (
    CompactJsonStacIO,
    ComposableStacIO,
    CompositeStacIO,
    LoggingStacApiIO,
    ResilientStacIO,
    S3StacIO,
    UserAccessTokenHeaders,
    _TieredStacResponseCache,
    ref_as_str,
)
from openeogeotrellis.testing import gps_config_overrides
from openeogeotrellis.util.url import UrlPrefixMatcher


class TestUserAccessTokenHeaders:
    @pytest.mark.parametrize(
        ["url", "expected"],
        [
            ("https://stac.test/collections/c1/items/i1", {"Authorization": "Bearer t0k3n"}),
            ("https://other.test/v1/collections/c1/items/i1", {"Authorization": "Bearer t0k3n"}),
            ("https://other.test/v2/collections/c1/items/i1", {}),
            ("https://stac.test.evil.test/collections/c1/items/i1", {}),
        ],
    )
    def test_get_headers(self, url, expected):
        auth_headers = UserAccessTokenHeaders(
            access_token="t0k3n", url_matcher=UrlPrefixMatcher(["https://stac.test/", "https://other.test/v1/"])
        )
        assert auth_headers.get_headers(url) == expected

    @pytest.mark.parametrize(
        ["user", "url_prefixes", "expected"],
        [
            (User("john", internal_auth_data={"access_token": "t0k3n"}), ["https://stac.test/"], True),
            (User("john", internal_auth_data={"access_token": "t0k3n"}), [], False),
            (User("john", internal_auth_data={"authentication_method": "basic"}), ["https://stac.test/"], False),
            (User("john"), ["https://stac.test/"], False),
            (None, ["https://stac.test/"], False),
        ],
    )
    def test_from_user(self, user, url_prefixes, expected):
        with gps_config_overrides(stac_api_user_access_token_url_prefixes=url_prefixes):
            auth_headers = UserAccessTokenHeaders.from_user(user)
        assert isinstance(auth_headers, UserAccessTokenHeaders) == expected

    def test_from_user_normalization(self):
        with gps_config_overrides(stac_api_user_access_token_url_prefixes=["HTTPS://Stac.Test"]):
            auth_headers = UserAccessTokenHeaders.from_user(User("john", internal_auth_data={"access_token": "t0k3n"}))
        assert auth_headers.get_headers("https://stac.test/search") == {"Authorization": "Bearer t0k3n"}
        assert auth_headers.get_headers("https://stac.test.evil.test/search") == {}

    def test_from_user_invalid_prefix(self):
        with gps_config_overrides(stac_api_user_access_token_url_prefixes=["stac.test"]):
            with pytest.raises(ValueError, match="must include protocol and host"):
                UserAccessTokenHeaders.from_user(User("john", internal_auth_data={"access_token": "t0k3n"}))


class TestResilientStacIO:

    @responses.activate
    def test_basic(self):
        responses.get("https://example.test", json={"hello": "world"})

        stac_api_io = ResilientStacIO()
        assert stac_api_io.read_text_from_href("https://example.test") == '{"hello": "world"}'

    @responses.activate
    def test_user_access_token_headers(self):
        responses.get("https://stac.test/items/i1.json", json={"id": "i1"})
        responses.get("https://other.test/items/i2.json", json={"id": "i2"})

        auth_headers = UserAccessTokenHeaders(
            access_token="t0k3n", url_matcher=UrlPrefixMatcher(["https://stac.test/"])
        )
        stac_io = ResilientStacIO(auth_headers=auth_headers)
        stac_io.read_text_from_href("https://stac.test/items/i1.json")
        stac_io.read_text_from_href("https://other.test/items/i2.json")

        assert [c.request.headers.get("Authorization") for c in responses.calls] == ["Bearer t0k3n", None]

    @responses.activate
    def test_http_error(self):
        responses.get("https://example.test", status=500)

        stac_api_io = ResilientStacIO()
        with pytest.raises(Exception, match="Could not read uri https://example.test"):
            stac_api_io.read_text_from_href("https://example.test")


class TestLoggingStacApiIO:
    @responses.activate
    def test_user_access_token_headers(self):
        responses.get("https://stac.test/collections/c1/items", json={"features": []})
        responses.get("https://other.test/collections/c2/items", json={"features": []})

        auth_headers = UserAccessTokenHeaders(
            access_token="t0k3n", url_matcher=UrlPrefixMatcher(["https://stac.test/"])
        )
        stac_io = LoggingStacApiIO(auth_headers=auth_headers)
        stac_io.request("https://stac.test/collections/c1/items")
        stac_io.request("https://other.test/collections/c2/items")

        assert [c.request.headers.get("Authorization") for c in responses.calls] == ["Bearer t0k3n", None]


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
        ["stac_io_factory"],
        [
            (
                # Vanilla pystac-client's StacApiIO: auth headers through constructor
                lambda: pystac_client.stac_api_io.StacApiIO(headers={"Authorization": "Bearer t0k3n"}),
            ),
            (
                # our custom LoggingStacApiIO: auth headers through UserAccessTokenHeaders
                lambda: LoggingStacApiIO(
                    auth_headers=UserAccessTokenHeaders(
                        access_token="t0k3n", url_matcher=UrlPrefixMatcher(["https://stac.test/"])
                    )
                ),
            ),
        ],
    )
    @responses.activate
    def test_pystac_client_stac_api_io(self, caplog, stac_io_factory):
        caplog.set_level(logging.DEBUG)
        responses.get("https://stac.test/collections/c1/items", json={"features": []})

        stac_io = stac_io_factory()
        stac_io.request("https://stac.test/collections/c1/items")

        assert responses.calls[0].request.headers["Authorization"] == "Bearer t0k3n"
        assert "'Authorization': '<redacted>'" in caplog.text
        assert "t0k3n" not in caplog.text


def test_ref_as_str_simple_str():
    assert ref_as_str("https://stac.test/item.json") == "https://stac.test/item.json"
    assert ref_as_str("s3://bucket/key") == "s3://bucket/key"


def test_ref_as_str_link():
    link = pystac.Link(rel="self", target="s3://bucket/key")
    assert ref_as_str(link) == "s3://bucket/key"


def test_ref_as_str_link_with_owning_collection():
    link = pystac.Link(rel="item", target="item.json")
    collection = pystac.Collection.from_dict(
        StacDummyBuilder.collection(links=[{"rel": "self", "href": "s3://bucket/collection123"}])
    )
    link.set_owner(collection)
    assert ref_as_str(link) == "s3://bucket/item.json"


class _ReverseStacIO(ComposableStacIO):
    """Dummy STAC IO that reverses text content for files ending with .nosj"""

    def supports(self, ref):
        return ref_as_str(ref).endswith(".nosj")

    def read_text(self, source, *args, **kwargs):
        return Path(source).read_text()[::-1]

    def write_text(self, dest, txt, *args, **kwargs):
        txt = txt[::-1]
        return Path(dest).write_text(txt)


class TestCompositeStacIO:
    def test_read_text(self, tmp_path):
        item1_path = tmp_path / "item.json"
        item1_path.write_text("Hello world!")
        item2_path = tmp_path / "item.nosj"
        item2_path.write_text("!dlrow olleH")

        stac_io = CompositeStacIO(stac_ios=[_ReverseStacIO()])

        assert stac_io.read_text(str(item1_path)) == "Hello world!"
        assert stac_io.read_text(str(item2_path)) == "Hello world!"

    def test_write_text(self, tmp_path):
        item1_path = tmp_path / "item.json"
        item2_path = tmp_path / "item.nosj"

        stac_io = CompositeStacIO(stac_ios=[_ReverseStacIO()])

        stac_io.write_text(str(item1_path), "Hello world!")
        stac_io.write_text(str(item2_path), "Hello world!")

        assert item1_path.read_text() == "Hello world!"
        assert item2_path.read_text() == "!dlrow olleH"


class TestS3StacIO:
    @pytest.fixture(autouse=True)
    def s3(self, monkeypatch, moto_server):
        monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
        monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")

        bucket = "thebucket"
        s3_client = boto3.client("s3", endpoint_url=moto_server)
        s3_client.create_bucket(Bucket=bucket)

        return s3_client

    @pytest.mark.parametrize(
        "ref_factory",
        [
            str,
            lambda s: pystac.Link(rel="self", target=s),
        ],
    )
    def test_read_text(self, s3, ref_factory):
        s3.put_object(Bucket="thebucket", Key="path/to/item.json", Body='{"type": "Feature", "id": "item123"}')

        stac_io = S3StacIO()
        source = ref_factory("s3://thebucket/path/to/item.json")
        assert stac_io.read_text(source) == '{"type": "Feature", "id": "item123"}'

    @pytest.mark.parametrize(
        "ref_factory",
        [
            str,
            lambda s: pystac.Link(rel="self", target=s),
        ],
    )
    def test_write_text(self, s3, ref_factory):
        stac_io = S3StacIO()
        dest = ref_factory("s3://thebucket/path/to/item.json")
        stac_io.write_text(dest, txt='{"type": "Feature", "id": "item123"}')

        response = s3.get_object(Bucket="thebucket", Key="path/to/item.json")
        body = response["Body"].read().decode("utf-8")
        assert body == '{"type": "Feature", "id": "item123"}'


class TestTieredStacResponseCache:
    @pytest.mark.parametrize(
        ["url", "expected_tier"],
        [
            # Basic tier: API root (no path)
            ("https://stac.test", "basic"),
            ("https://stac.test/", "basic"),
            ("https://stac.test/v1", "basic"),
            ("https://stac.test/v1/", "basic"),
            ("https://stac.test/?token=abc", "basic"),
            # Basic tier: single collection (various ID formats)
            ("https://stac.test/collections/sentinel-2-l2a", "basic"),
            ("https://stac.test/collections/sentinel-2-l2a/", "basic"),
            ("https://stac.test/v1/collections/my-collection", "basic"),
            ("https://stac.test/collections/cop.dem.glo30", "basic"),
            ("https://stac.test/collections/my_collection", "basic"),
            ("https://stac.test/collections/sentinel_2_l2a", "basic"),
            ("https://stac.test/v2/collections/my-collection", "basic"),
            ("https://stac.test/v10/collections/my-collection", "basic"),
            # Search tier
            ("https://stac.test/search", "search"),
            ("https://stac.test/v1/search", "search"),
            ("https://stac.test/v1/search?query=abc", "search"),
            ("https://stac.test/search?collections=sentinel-1-grd", "search"),
            (
                "https://stac.test/v1/search?collections=s2&bbox=1,2,3,4"
                "&datetime=2021-01-01T00:00:00Z/2021-02-01T00:00:00Z",
                "search",
            ),
            (
                "https://stac.dataspace.copernicus.eu/v1/search"
                "?limit=100&bbox=16.0%2C48.0%2C17.0%2C49.0"
                "&datetime=2021-01-01T00%3A00%3A00Z%2F2021-02-28T23%3A59%3A59.999000Z"
                "&collections=sentinel-2-l2a",
                "search",
            ),
            # Not cached (None): conformance, collections listing, items, queryables, etc.
            ("https://stac.test/conformance", None),
            ("https://stac.test/v1/conformance", None),
            ("https://stac.test/collections", None),
            ("https://stac.test/v1/collections", None),
            ("https://stac.test/collections/sentinel-2-l2a/items", None),
            ("https://stac.test/v1/collections/my-collection/items", None),
            ("https://stac.test/collections/sentinel-2-l2a/items/item-123", None),
            ("https://stac.test/v1/collections/my-collection/items/my-item", None),
            ("https://stac.test/queryables", None),
            ("https://stac.test/collections/sentinel-2-l2a/queryables", None),
            ("https://stac.test/jobs/job-123/results", None),
            ("https://stac.test/any/deep/path", None),
            ("https://stac.test/any", None),
            ("https://stac.test/api", None),
            ("https://stac.test/v1/api", None),
        ],
    )
    def test_select_routing(self, url, expected_tier):
        cache = _TieredStacResponseCache()
        tier = cache._select(url)
        if expected_tier == "basic":
            assert tier is cache._basic
        elif expected_tier == "search":
            assert tier is cache._search
        else:
            assert tier is None

    @pytest.mark.parametrize(
        ["url", "content"],
        [
            ("https://stac.test/collections/s2", "collection-content"),
            ("https://stac.test/search", "search-content"),
        ],
    )
    def test_get_put(self, url, content):
        cache = _TieredStacResponseCache()
        assert cache.get(url) is None
        cache.put(url, content)
        assert cache.get(url) == content

    def test_search_overflow_does_not_evict_basic(self):
        """Evictions in the search tier must not affect the basic tier."""
        cache = _TieredStacResponseCache(maxsize=2, max_bytes=10 * 1024 * 1024)
        cache.put("https://stac.test/collections/s2", "basic-content")
        for i in range(5):
            cache.put(f"https://stac.test/search?page={i}", f"search-result-{i}")
        assert cache.get("https://stac.test/collections/s2") == "basic-content"

    def test_basic_overflow_does_not_evict_search(self):
        """Evictions in the basic tier must not affect the search tier."""
        cache = _TieredStacResponseCache(maxsize=2, max_bytes=10 * 1024 * 1024)
        cache.put("https://stac.test/search?q=initial", "initial-search")
        for i in range(5):
            cache.put(f"https://stac.test/collections/collection-{i}", f"collection-{i}")
        assert cache.get("https://stac.test/search?q=initial") == "initial-search"

    def test_clear(self):
        cache = _TieredStacResponseCache()
        cache.put("https://stac.test/collections/s2", "basic-content")
        cache.put("https://stac.test/search", "search-content")
        cache.clear()
        assert cache.get("https://stac.test/collections/s2") is None
        assert cache.get("https://stac.test/search") is None

    def test_search_query_params_are_part_of_cache_key(self):
        """Different query parameters must produce independent cache entries."""
        cache = _TieredStacResponseCache()
        cache.put("https://stac.test/search?collections=sentinel-2-l2a", "result-s2")
        assert cache.get("https://stac.test/search?collections=sentinel-2-l2a") == "result-s2"
        assert cache.get("https://stac.test/search?collections=sentinel-1-grd") is None

    def test_uncached_url_put_is_noop(self):
        """Putting a non-cacheable URL must be silently ignored."""
        cache = _TieredStacResponseCache()
        cache.put("https://stac.test/collections/s2/items", "items-content")
        assert cache.get("https://stac.test/collections/s2/items") is None

    # --- Oversized-entry protection ---------------------------------------------

    def test_oversized_entry_not_stored_and_preserves_existing(self):
        """An entry larger than max_bytes must be silently dropped without evicting existing entries."""
        cache = _TieredStacResponseCache(maxsize=100, max_bytes=100)
        oversized = "x" * 101

        # Pre-populate both tiers
        cache.put("https://stac.test/search?q=a", "small-a")
        cache.put("https://stac.test/search?q=b", "small-b")
        cache.put("https://stac.test/collections/s2", "collection-s2")

        # Attempt oversized puts in both tiers
        cache.put("https://stac.test/search?q=big", oversized)
        cache.put("https://stac.test/collections/large", oversized)

        # Oversized entries must not be stored
        assert cache.get("https://stac.test/search?q=big") is None
        assert cache.get("https://stac.test/collections/large") is None
        # Existing entries in both tiers must survive
        assert cache.get("https://stac.test/search?q=a") == "small-a"
        assert cache.get("https://stac.test/search?q=b") == "small-b"
        assert cache.get("https://stac.test/collections/s2") == "collection-s2"


class TestCompactJsonStacIO:
    def test_basic(self, tmp_path):
        item = pystac.Item(
            id="item-123", geometry=None, bbox=None, datetime=datetime.datetime(2026, 5, 6), properties={}
        )
        path = tmp_path / "item.json"
        item.save_object(dest_href=str(path), stac_io=CompactJsonStacIO())
        serialized = path.read_text(encoding="utf-8")
        # No (unnecessary) whitespace
        assert len(serialized.split()) == 1
        # But still loadable
        _ = pystac.Item.from_file(path)
