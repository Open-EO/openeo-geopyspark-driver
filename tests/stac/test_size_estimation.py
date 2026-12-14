import pytest

from openeogeotrellis.stac.size_estimation import (
    DimensionSizeEstimate,
    _request_cache,
    _StacRequestCache,
    estimate_load_collection_dimension_sizes,
    get_stac_collection_url,
)
from openeo.metadata._estimates import _RequestFailure

ROOT_URL = "https://stac.test/v1"
COLLECTION_URL = f"{ROOT_URL}/collections/s2"
SEARCH_URL = f"{ROOT_URL}/search"

STAC_COLLECTION = {
    "type": "Collection",
    "stac_version": "1.0.0",
    "id": "s2",
    "description": "S2",
    "license": "proprietary",
    "extent": {"spatial": {"bbox": [[-180, -90, 180, 90]]}, "temporal": {"interval": [[None, None]]}},
    "links": [{"rel": "root", "href": ROOT_URL}],
    "item_assets": {"B03": {"gsd": 10}},
}
STAC_ROOT = {
    "type": "Catalog",
    "stac_version": "1.0.0",
    "id": "root",
    "description": "root",
    "conformsTo": ["https://api.stacspec.org/v1.0.0/item-search"],
    "links": [{"rel": "search", "href": SEARCH_URL, "method": "POST"}],
}


def _item(datetime: str) -> dict:
    return {
        "properties": {"datetime": datetime, "proj:code": "EPSG:32631"},
        "assets": {"B03": {"proj:transform": [10, 0, 499980, 0, -10, 5700000]}},
    }


@pytest.fixture(autouse=True)
def _clear_request_cache():
    _request_cache.clear()


@pytest.fixture
def stac(requests_mock):
    requests_mock.get(COLLECTION_URL, json=STAC_COLLECTION)
    requests_mock.get(ROOT_URL, json=STAC_ROOT)
    requests_mock.post(SEARCH_URL, json={"features": [_item(f"2024-01-{d:02d}T10:30:00Z") for d in range(25, 2, -5)]})
    return requests_mock


def _layer_metadata(data_source: dict, links=(), **kwargs) -> dict:
    return {"id": "S2", "_vito": {"data_source": data_source}, "links": list(links), **kwargs}


DERIVED_FROM = {"rel": "derived_from", "href": COLLECTION_URL}


@pytest.mark.parametrize(
    ["metadata", "expected"],
    [
        (_layer_metadata({"type": "stac", "url": COLLECTION_URL}), COLLECTION_URL),
        (_layer_metadata({"type": "stac", "url": "/data/collection.json"}), None),
        (_layer_metadata({"type": "stac", "url": "/data/collection.json"}, links=[DERIVED_FROM]), COLLECTION_URL),
        (
            _layer_metadata({"type": "file-s2"}, links=[{"rel": "self", "href": "https://x.test"}, DERIVED_FROM]),
            COLLECTION_URL,
        ),
        (_layer_metadata({"type": "sentinel-hub"}), None),
        (_layer_metadata({"type": "merged_by_common_name"}, links=[DERIVED_FROM]), None),
        ({"id": "S2"}, None),
    ],
)
def test_get_stac_collection_url(metadata, expected):
    assert get_stac_collection_url(metadata) == expected


class TestEstimateLoadCollectionDimensionSizes:
    def test_basic(self, stac):
        estimate = estimate_load_collection_dimension_sizes(
            metadata=_layer_metadata({"type": "file-s2"}, links=[DERIVED_FROM]),
            spatial_extent={"west": 5, "south": 51, "east": 5.1, "north": 51.1},
            temporal_extent=("2024-01-01", "2024-02-01"),
        )
        assert estimate == DimensionSizeEstimate(x=732, y=1133, t=5)

    def test_no_stac_collection(self, requests_mock):
        estimate = estimate_load_collection_dimension_sizes(
            metadata=_layer_metadata({"type": "sentinel-hub"}),
            spatial_extent={"west": 5, "south": 51, "east": 5.1, "north": 51.1},
            temporal_extent=("2024-01-01", "2024-02-01"),
        )
        assert estimate is None
        assert requests_mock.call_count == 0

    def test_singular_time_step(self, stac):
        estimate = estimate_load_collection_dimension_sizes(
            metadata=_layer_metadata({"type": "file-s2", "consider_as_singular_time_step": True}, links=[DERIVED_FROM]),
            spatial_extent={"west": 5, "south": 51, "east": 5.1, "north": 51.1},
            temporal_extent=("2024-01-01", "2024-02-01"),
        )
        assert estimate == DimensionSizeEstimate(x=732, y=1133, t=1)

    def test_fallback_grid_from_steps(self, requests_mock):
        requests_mock.get(COLLECTION_URL, json={**STAC_COLLECTION, "item_assets": {}})
        requests_mock.get(ROOT_URL, json=STAC_ROOT)
        requests_mock.post(SEARCH_URL, status_code=500)
        estimate = estimate_load_collection_dimension_sizes(
            metadata=_layer_metadata(
                {"type": "file-s2"},
                links=[DERIVED_FROM],
                **{"cube:dimensions": {"x": {"step": 0.001}, "y": {"step": 0.001, "reference_system": 4326}}},
            ),
            spatial_extent={"west": 5, "south": 51, "east": 5.1, "north": 51.1, "crs": "EPSG:4326"},
            temporal_extent=("2024-01-01", "2024-02-01"),
        )
        assert estimate == DimensionSizeEstimate(x=100, y=100, t=None)

    def test_shared_request_cache(self, stac):
        for _ in range(2):
            estimate_load_collection_dimension_sizes(
                metadata=_layer_metadata({"type": "file-s2"}, links=[DERIVED_FROM]),
                spatial_extent={"west": 5, "south": 51, "east": 5.1, "north": 51.1},
                temporal_extent=("2024-01-01", "2024-02-01"),
            )
        assert [r.url for r in stac.request_history if r.method == "GET"].count(COLLECTION_URL) == 1


class TestStacRequestCache:
    def test_success_and_failure_ttl(self):
        cache = _StacRequestCache(ttl=1000, failure_ttl=0)
        cache.set("a", {"id": "a"})
        cache.set("b", _RequestFailure(error="oops"))
        assert cache.get("a") == {"id": "a"}
        assert cache.get("b") is None
        assert cache.get("c", default="nope") == "nope"
