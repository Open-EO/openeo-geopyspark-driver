import math

import pytest
from openeo_driver.datacube import DriverVectorCube

from openeogeotrellis.stac.size_estimation import (
    DimensionSizeEstimate,
    _request_cache,
    _StacRequestCache,
    cql2_filter_from_properties,
    _geometry_coverage_fraction,
    estimate_load_collection_dimension_sizes,
    get_stac_collection_url,
)
from openeo.metadata._estimates import _RequestFailure

import openeogeotrellis.stac.size_estimation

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
        assert estimate == DimensionSizeEstimate(x=732, y=1133, t=5, crs=32631)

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
        assert estimate == DimensionSizeEstimate(x=732, y=1133, t=1, crs=32631)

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
        assert estimate == DimensionSizeEstimate(x=100, y=100, t=None, crs=4326)

    def test_shared_request_cache(self, stac):
        for _ in range(2):
            estimate_load_collection_dimension_sizes(
                metadata=_layer_metadata({"type": "file-s2"}, links=[DERIVED_FROM]),
                spatial_extent={"west": 5, "south": 51, "east": 5.1, "north": 51.1},
                temporal_extent=("2024-01-01", "2024-02-01"),
            )
        assert [r.url for r in stac.request_history if r.method == "GET"].count(COLLECTION_URL) == 1

    def test_temporal_probe_at_center(self, stac):
        estimate_load_collection_dimension_sizes(
            metadata=_layer_metadata({"type": "file-s2"}, links=[DERIVED_FROM]),
            spatial_extent={"west": 4, "south": 50, "east": 6, "north": 52},
            temporal_extent=("2024-01-01", "2024-02-01"),
        )
        bboxes = [r.json()["bbox"] for r in stac.request_history if r.method == "POST"]
        assert [4, 50, 6, 52] in bboxes
        assert [4.995, 50.995, 5.005, 51.005] in [[round(c, 6) for c in b] for b in bboxes]

    def test_cql2_filter(self, requests_mock):
        requests_mock.get(COLLECTION_URL, json=STAC_COLLECTION)
        conforms_to = STAC_ROOT["conformsTo"] + [
            "https://api.stacspec.org/v1.0.0/item-search#filter",
            "http://www.opengis.net/spec/cql2/1.0/conf/cql2-json",
        ]
        requests_mock.get(ROOT_URL, json={**STAC_ROOT, "conformsTo": conforms_to})

        def search(request, context):
            n = 2 if "filter" in request.json() else 5
            return {"features": [_item(f"2024-01-{d:02d}T10:30:00Z") for d in range(25, 25 - 5 * n, -5)]}

        requests_mock.post(SEARCH_URL, json=search)
        cql2_filter = {"op": "<=", "args": [{"property": "eo:cloud_cover"}, 20]}
        estimate = estimate_load_collection_dimension_sizes(
            metadata=_layer_metadata({"type": "file-s2"}, links=[DERIVED_FROM]),
            spatial_extent={"west": 5, "south": 51, "east": 5.1, "north": 51.1},
            temporal_extent=("2024-01-01", "2024-02-01"),
            properties=CLOUD_COVER_PROPERTIES,
        )
        assert estimate.t == 2
        filtered = [r.json() for r in requests_mock.request_history if r.method == "POST" and "filter" in r.json()]
        assert filtered and all(b["filter"] == cql2_filter and b["filter-lang"] == "cql2-json" for b in filtered)

    def test_full_probe_page_single_day(self, requests_mock):
        requests_mock.get(COLLECTION_URL, json=STAC_COLLECTION)
        requests_mock.get(ROOT_URL, json=STAC_ROOT)
        requests_mock.post(SEARCH_URL, json={"features": [_item("2024-01-25T10:30:00Z")] * 25})
        estimate = estimate_load_collection_dimension_sizes(
            metadata=_layer_metadata({"type": "file-s2"}, links=[DERIVED_FROM]),
            spatial_extent={"west": 5, "south": 51, "east": 5.1, "north": 51.1},
            temporal_extent=("2024-01-01", "2024-02-01"),
        )
        assert estimate.t is None


def test_cql2_filter_from_properties():
    properties = CLOUD_COVER_PROPERTIES
    assert cql2_filter_from_properties({}, properties) == {
        "op": "<=",
        "args": [{"property": "eo:cloud_cover"}, 20],
    }
    metadata = _layer_metadata(
        {"type": "stac", "load_stac_feature_flags": {"property_filter_adaptations": {"eo:cloud_cover": "drop"}}}
    )
    assert cql2_filter_from_properties(metadata, properties) is None
    assert cql2_filter_from_properties({}, None) is None


CLOUD_COVER_PROPERTIES = {
    "eo:cloud_cover": {
        "process_graph": {
            "lte": {"process_id": "lte", "arguments": {"x": {"from_parameter": "value"}, "y": 20}, "result": True}
        }
    }
}


class TestStacRequestCache:
    def test_success_and_failure_ttl(self):
        cache = _StacRequestCache(ttl=1000, failure_ttl=0)
        cache.set("a", {"id": "a"})
        cache.set("b", _RequestFailure(error="oops"))
        assert cache.get("a") == {"id": "a"}
        assert cache.get("b") is None
        assert cache.get("c", default="nope") == "nope"


class TestGeometryCoverageFraction:
    EXTENT = {"west": 0, "south": 0, "east": 10, "north": 10, "crs": "EPSG:4326"}

    def test_sparse_polygons(self):
        from shapely.geometry import box, mapping

        cube = DriverVectorCube.from_geojson(
            {
                "type": "FeatureCollection",
                "features": [
                    {"type": "Feature", "properties": {}, "geometry": mapping(box(0, 0, 1, 1))},
                    {"type": "Feature", "properties": {}, "geometry": mapping(box(9, 9, 10, 10))},
                ],
            }
        )
        fraction = _geometry_coverage_fraction(cube, self.EXTENT, (1000, 1000), chunk_pixels=0)
        assert fraction == pytest.approx(0.02, rel=0.1)

    def test_single_polygon_uses_extent(self):
        from shapely.geometry import box

        assert _geometry_coverage_fraction(box(0, 0, 1, 1), self.EXTENT, (1000, 1000)) is None

    def test_no_geometries(self):
        assert _geometry_coverage_fraction(None, self.EXTENT, (1000, 1000)) is None

    def test_padding_of_tiny_polygons(self):
        from shapely.geometry import box

        # Polygons much smaller than the simplification tolerance still get padded (not collapsed to empty)
        cube = DriverVectorCube.from_geometry([box(1, 1, 1.0001, 1.0001), box(8, 8, 8.0001, 8.0001)])
        # 1000 pixels on 10 degrees: 0.01 degree cells, padding of 0.5 * 100 cells: 0.5 degree
        fraction = _geometry_coverage_fraction(cube, self.EXTENT, (1000, 1000), chunk_pixels=100)
        # Buffer with 2 segments per quarter circle: octagon with area 2 * sqrt(2) * r^2
        assert fraction == pytest.approx(2 * 2 * math.sqrt(2) * 0.5**2 / 100, rel=0.05)

    def test_too_many_geometries(self, monkeypatch):
        from shapely.geometry import box

        cube = DriverVectorCube.from_geometry([box(i, 0, i + 0.5, 0.5) for i in range(5)])
        assert _geometry_coverage_fraction(cube, self.EXTENT, (1000, 1000)) is not None
        monkeypatch.setattr(openeogeotrellis.stac.size_estimation, "_MAX_GEOMETRIES", 4)
        assert _geometry_coverage_fraction(cube, self.EXTENT, (1000, 1000)) is None

    def test_too_many_coordinates(self, monkeypatch):
        from shapely.geometry import box

        cube = DriverVectorCube.from_geometry([box(i, 0, i + 0.5, 0.5) for i in range(5)])
        monkeypatch.setattr(openeogeotrellis.stac.size_estimation, "_MAX_GEOMETRY_COORDINATES", 24)
        assert _geometry_coverage_fraction(cube, self.EXTENT, (1000, 1000)) is None


def test_round_up_to_chunk():
    from openeogeotrellis.stac.size_estimation import _round_up_to_chunk

    assert _round_up_to_chunk(3) == 128
    assert _round_up_to_chunk(128) == 128
    assert _round_up_to_chunk(129) == 256
    assert _round_up_to_chunk(500) == 512
    assert _round_up_to_chunk(513) == 513
    assert _round_up_to_chunk(10000) == 10000
