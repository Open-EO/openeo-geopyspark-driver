import gzip
import json
import logging
import unittest.mock as mock
import zipfile
from pathlib import Path
from typing import List, Tuple, Union
from unittest import skip

import dirty_equals
import pytest
import schema
import shapely.geometry
from openeo.util import deep_get
from openeo.utils.version import ComparableVersion
from openeo_driver.backend import LoadParameters
from openeo_driver.datastructs import SarBackscatterArgs
from openeo_driver.processes import ProcessRegistry
from openeo_driver.specs import read_spec
from openeo_driver.util.geometry import BoundingBox
from openeo_driver.utils import EvalEnv, read_json
from openeo_driver.views import OPENEO_API_VERSION_DEFAULT

from openeogeotrellis.backend import GpsProcessing
from openeogeotrellis.config import get_backend_config
from openeogeotrellis.geopysparkdatacube import GeopysparkCubeMetadata
from openeogeotrellis.layercatalog import (
    _get_sar_backscatter_arguments,
    _merge_layers_with_common_name,
    get_layer_catalog,
    _read_catalog_file,
    estimate_datacube_pixels,
)
from openeogeotrellis.stac.size_estimation import DimensionSizeEstimate
from openeogeotrellis.testing import gps_config_overrides
from openeogeotrellis.vault import Vault
from tests.data import get_test_data_file


def _get_layers() -> List[Tuple[str, dict]]:
    vault = Vault("http://example.org")
    catalog = get_layer_catalog(vault)
    layers = catalog.get_all_metadata()
    return [(layer["id"], layer) for layer in layers]


def test_opensearch_enrich_default():
    assert get_backend_config().opensearch_enrich is False


@pytest.mark.parametrize(["id", "layer"], _get_layers())
def test_layer_metadata(id, layer):
    # TODO: move/copy to openeo-deploy project?
    assert "bands" not in layer
    assert deep_get(layer, "properties", "cube:dimensions", default=None) is None
    assert deep_get(layer, "properties", "eo:bands", default=None) is None
    eo_bands = [b["name"] for b in deep_get(layer, "summaries", 'eo:bands', default=[])]
    cube_dimension_bands = []
    for cube_dim in layer.get("cube:dimensions", {}).values():
        if cube_dim["type"] == "bands":
            cube_dimension_bands = cube_dim["values"]
    if eo_bands:
        assert eo_bands == cube_dimension_bands

    def valid_bbox(bbox):
        return len(bbox) == 4 and bbox[0] <= bbox[2] and bbox[1] <= bbox[3]

    assert schema.Schema({
        "spatial": {
            "bbox": [
                schema.And([schema.Or(int, float)], valid_bbox)
            ]
        },
        "temporal": {"interval": [[schema.Or(str, None)]]}
    }).validate(layer["extent"])

    gps_metadata = GeopysparkCubeMetadata(layer)
    gps_metadata = gps_metadata.filter_bands([ cube_dimension_bands[0] ])
    titles = gps_metadata.opensearch_link_titles
    if gps_metadata.band_dimension.band_aliases[0] is not None and len(gps_metadata.band_dimension.band_aliases[0])>0:
        assert titles[0] == gps_metadata.band_dimension.band_aliases[0][0]
    else:
        assert titles[0] == cube_dimension_bands[0]




def test_get_layer_catalog_with_updates(vault):
    with gps_config_overrides(
        layer_catalog_files=[
            get_test_data_file("layercatalog01.json"),
            get_test_data_file("layercatalog02.json"),
        ]
    ):
        catalog = get_layer_catalog(vault)
        assert sorted(l["id"] for l in catalog.get_all_metadata()) == ["BAR", "BZZ", "FOO", "QUU"]
        foo = catalog.get_collection_metadata("FOO")
        assert foo["license"] == "apache"
        assert foo["links"] == ["example.com/foo"]
        bar = catalog.get_collection_metadata("BAR")
        assert bar["description"] == "The BAR layer"
        assert bar["links"] == ["example.com/bar"]


# skip because test depends on external config
def skip_sentinelhub_layer(vault):
    catalog = get_layer_catalog(vault)
    viewingParameters = {}
    viewingParameters["from"] = "2018-01-01"
    viewingParameters["to"] = "2018-01-02"

    viewingParameters["left"] = 4
    viewingParameters["right"] = 4.0001
    viewingParameters["top"] = 50.00001
    viewingParameters["bottom"] = 50.0
    viewingParameters["srs"] = "EPSG:4326"
    datacube = catalog.load_collection("SENTINEL1_GAMMA0_SENTINELHUB", viewingParameters)


def test_get_layer_catalog_opensearch_enrich_oscars(requests_mock, vault):
    with gps_config_overrides(
        layer_catalog_files=[
            get_test_data_file("layercatalog01.json"),
            get_test_data_file("layercatalog02.json"),
            get_test_data_file("layercatalog03_oscars.json"),
        ]
    ):
        collections_response = read_json(get_test_data_file("collections_oscars01.json"))
        requests_mock.get("https://services.terrascope.test/catalogue/collections", json=collections_response)

        all_metadata = get_layer_catalog(vault, opensearch_enrich=True).get_all_metadata()

    assert all_metadata == [
        {
            "id": "XIP",
            "_vito": {
                "data_source": {
                    "opensearch_endpoint": "https://services.terrascope.test/catalogue",
                    "opensearch_collection_id": "urn:eop:VITO:CGS_S1_GRD_SIGMA0_L1"
                }
            },
            "title": "Sentinel 1 GRD Sigma0 product, VH, VV and angle.",
            "description": "The Sigma0 product describes how much of the radar signal that was sent out by Sentinel-1 "
                           "is reflected back to the sensor...",
            "extent": {
                "spatial": {"bbox": [[-1.05893, 47.66031, 11.6781, 53.67487]]},
                "temporal": {"interval": [["2014-10-23", None]]}
            },
            'keywords': ['VITO',
                         'C-SAR',
                         'Orthoimagery',
                         'SENTINEL-1A',
                         'SENTINEL-1',
                         'SENTINEL-1B',
                         'RADAR BACKSCATTER',
                         'RADAR'],
            "links": [
                {
                    "rel": "alternate",
                    "href": "https://docs.terrascope.be/#/DataProducts/Sentinel-1/ProductsOverview",
                    "title": "Online User Documentation"
                },
                {
                    "rel": "alternate",
                    "href": "https://www.vito-eodata.be/collections/srv/eng/main.home?uuid=urn:eop:VITO:CGS_S1_GRD_SIGMA0_L1"
                },
                {
                    "rel": "alternate",
                    "href": "https://services.terrascope.be/catalogue/description.geojson?collection=urn:eop:VITO:CGS_S1_GRD_SIGMA0_L1",
                    "title": "OpenSearch entry point"
                }
            ],
            "cube:dimensions": {
                "x": {"type": "spatial", "axis": "x"},
                "y": {"type": "spatial", "axis": "y"},
                "t": {"type": "temporal"},
                "bands": {
                    "type": "bands",
                    "values": ["VH"]
                }
            },
            "summaries": {
                "eo:bands": [
                    {
                        "description": "Calibrated radar backscattering coefficient (unitless), describing the returned radar signal strength in the cross-polarized channel (V transmit, H receive). Values are stored as floats.",
                        "type": "VH",
                        "title": "VH",
                        "resolution": 10,
                        "bitPerValue": 32,
                        "name": "VH"
                    }
                ],
                "platform": [],
                "instruments": ["MSI"]
            },
            "assets":{}
        },
        {
            "id": "FOO",
            "license": "apache",
            "links": [
                "example.com/foo"
            ]
        },
        {
            "id": "BAR",
            "description": "The BAR layer",
            "links": [
                "example.com/bar"
            ]
        },
        {
            "id": "BZZ"
        },
        {
            "id": "QUU"
        }
    ]


def test_get_layer_catalog_opensearch_enrich_creodias(requests_mock, vault):
    with gps_config_overrides(
        layer_catalog_files=[
            get_test_data_file("layercatalog01.json"),
            get_test_data_file("layercatalog04_creodias.json"),
        ]
    ):
        collections_response = read_json(get_test_data_file("collections_creodias01.json"))
        requests_mock.get("https://finder.creodias.test/resto/collections.json", json=collections_response)

        all_metadata = get_layer_catalog(vault, opensearch_enrich=True).get_all_metadata()

    assert all_metadata == [
        {
            "id": "WUQ",
            "title": "Sentinel-1 Collection",
            "description": "Sentinel-1 Collection",
            "keywords": ["esa", "sentinel", "sentinel1", "s1", "radar"],
            "_vito": {
                "data_source": {
                    "opensearch_collection_id": "Sentinel1",
                    "opensearch_endpoint": "https://finder.creodias.test"
                }
            },
            "cube:dimensions": {
                "t": {"type": "temporal"},
                "x": {"axis": "x", "type": "spatial"},
                "y": {"axis": "y", "type": "spatial"}
            },
        },
        {"id": "FOO", "license": "mit"},
        {"id": "BAR", "description": "bar",  "links": ["example.com/bar"]},
        {"id": "BZZ"}
    ]


@skip("Already covered implicitly by test_extra_validation_layer_too_large*")
def test_layer_catalog_step_resolution(vault):
    catalog = get_layer_catalog(vault, opensearch_enrich=True)
    all_metadata = catalog.get_all_metadata()

    warnings = ""
    for layer in all_metadata:
        metadata = GeopysparkCubeMetadata(catalog.get_collection_metadata(collection_id=layer["id"]))
        warn_str = f"\n{layer['id']=}\n"

        gsd_in_meter = metadata.get_GSD_in_meters()
        warn_str += f"{gsd_in_meter=}\n"
        if gsd_in_meter is None:
            continue
        if isinstance(gsd_in_meter, tuple):
            gsd_in_meter = {"general": gsd_in_meter}

        for band, resolution in gsd_in_meter.items():
            # Example layer with low resolution: SEA_ICE_INDEX (25km)
            if (not 0.1 < resolution[0] < 50000) or (not 0.1 < resolution[1] < 50000):
                warn_str += "WARNING: gsd is not in expected range: " + str(resolution[0]) + "m\n"
                warnings += warn_str + "\n"
                break
    assert warnings == ""


@pytest.fixture
def layercatalog_json_gz(tmp_path) -> Path:
    """Fixture for building a layercatalog.json.gz file"""
    layer_catalog_data = [
        {"id": "ZOO", "description": "The ZOO layer"},
        {"id": "ZAZ", "description": "The ZAZ layer"},
    ]
    path = tmp_path / "layercatalog01.json.gz"
    assert not path.exists()

    with gzip.open(path, mode="wt") as f:
        json.dump(obj=layer_catalog_data, fp=f, indent=2)
    # Check GZIP signature
    assert path.read_bytes()[:2] == b"\x1f\x8b"

    return path


def test_get_layer_catalog_from_gzip(layercatalog_json_gz):
    with gps_config_overrides(layer_catalog_files=[str(layercatalog_json_gz)]):
        catalog = get_layer_catalog()

    assert sorted(c["id"] for c in catalog.get_all_metadata()) == ["ZAZ", "ZOO"]


def test_read_catalog_file_json():
    path = get_test_data_file("layercatalog01.json")
    assert _read_catalog_file(path) == {
        "BAR": {"id": "BAR", "description": "bar", "links": ["example.com/bar"]},
        "BZZ": {"id": "BZZ"},
        "FOO": {"id": "FOO", "license": "mit"},
    }


def test_read_catalog_file_json_gz(layercatalog_json_gz):
    assert _read_catalog_file(layercatalog_json_gz) == {
        "ZAZ": {"id": "ZAZ", "description": "The ZAZ layer"},
        "ZOO": {"id": "ZOO", "description": "The ZOO layer"},
    }


def test_read_catalog_file_zip(tmp_path):
    layercatalog_zip = tmp_path / "layercatalog.zip"
    with zipfile.ZipFile(layercatalog_zip, mode="w") as zf:
        # A file with single, top-level collection (no list)
        zf.writestr(
            "one-collection.json",
            json.dumps({"id": "THE_ONE"}),
        )
        # A file with list of collections
        zf.writestr(
            "multiple.json",
            json.dumps([{"id": "TWO"}, {"id": "THREE"}]),
        )
    # Check ZIP signature
    assert layercatalog_zip.read_bytes()[:2] == b"\x50\x4b"

    assert _read_catalog_file(layercatalog_zip) == {
        "THE_ONE": {"id": "THE_ONE"},
        "TWO": {"id": "TWO"},
        "THREE": {"id": "THREE"},
    }


def test_merge_layers_with_common_name_nothing():
    metadata = {"FOO": {"id": "FOO"}, "BAR": {"id": "BAR"}}
    _merge_layers_with_common_name(metadata)
    assert metadata == {"FOO": {"id": "FOO"}, "BAR": {"id": "BAR"}}


def test_merge_layers_with_common_name_simple():
    metadata = {
        "FOO": {"id": "FOO", "common_name": "S2"},
        "BAR": {"id": "BAR", "common_name": "S2"},
    }
    _merge_layers_with_common_name(metadata)
    assert metadata == {
        "BAR": {"common_name": "S2", "id": "BAR"},
        "FOO": {"common_name": "S2", "id": "FOO"},
        "S2": {
            "id": "S2",
            "_vito": {
                "data_source": {
                    "common_name": "S2",
                    "merged_collections": ["FOO", "BAR"],
                    "type": "merged_by_common_name",
                }
            },
            "extent": {"spatial": {"bbox": []}, "temporal": {"interval": []}},
            "links": [],
            "providers": [],
        },
    }


def test_merge_layers_with_common_name_band_order():
    metadata = {
        "FOO": {
            "id": "FOO",
            "common_name": "S2",
            "cube:dimensions": {"bands": {"type": "bands", "values": ["B01", "B02", "B03", "B04"]}},
            "summaries": {"eo:bands": [{"name": "B01"}, {"name": "B02"}, {"name": "B03"}, {"name": "B04"}]},
        },
        "BAR": {
            "id": "BAR",
            "common_name": "S2",
            "cube:dimensions": {"bands": {"type": "bands", "values": ["B03", "B02", "B01", "B06"]}},
            "summaries": {"eo:bands": [{"name": "B03"}, {"name": "B02"}, {"name": "B01"}, {"name": "B06"}]},
        },
    }
    _merge_layers_with_common_name(metadata)
    assert metadata == {
        "BAR": {
            "id": "BAR",
            "common_name": "S2",
            "cube:dimensions": {"bands": {"type": "bands", "values": ["B03", "B02", "B01", "B06"]}},
            "summaries": {"eo:bands": [{"name": "B03"}, {"name": "B02"}, {"name": "B01"}, {"name": "B06"}]},
        },
        "FOO": {
            "id": "FOO",
            "common_name": "S2",
            "cube:dimensions": {"bands": {"type": "bands", "values": ["B01", "B02", "B03", "B04"]}},
            "summaries": {"eo:bands": [{"name": "B01"}, {"name": "B02"}, {"name": "B03"}, {"name": "B04"}]},
        },
        "S2": {
            "_vito": {
                "data_source": {
                    "common_name": "S2",
                    "merged_collections": ["FOO", "BAR"],
                    "type": "merged_by_common_name",
                }
            },
            "cube:dimensions": {"bands": {"type": "bands", "values": ["B01", "B02", "B03", "B04", "B06"]}},
            "extent": {"spatial": {"bbox": []}, "temporal": {"interval": []}},
            "id": "S2",
            "links": [],
            "providers": [],
            "summaries": {
                "eo:bands": [{"name": "B01"}, {"name": "B02"}, {"name": "B03"}, {"name": "B04"}, {"name": "B06"}]
            },
        },
    }


def test_merge_layers_with_common_name_band_order_override():
    metadata = {
        "FOO": {
            "id": "FOO",
            "common_name": "S2",
            "cube:dimensions": {"bands": {"type": "bands", "values": ["B01", "B02", "B03", "B04"]}},
            "summaries": {"eo:bands": [{"name": "B01"}, {"name": "B02"}, {"name": "B03"}, {"name": "B04"}]},
        },
        "BAR": {
            "id": "BAR",
            "common_name": "S2",
            "cube:dimensions": {"bands": {"type": "bands", "values": ["B03", "B02", "B01", "B06"]}},
            "summaries": {"eo:bands": [{"name": "B03"}, {"name": "B02"}, {"name": "B01"}, {"name": "B06"}]},
        },
        "S2": {
            "id": "S2",
            "common_name": "S2",
            "cube:dimensions": {"bands": {"type": "bands", "values": ["B02", "B04", "B06", "B01", "B03"]}},
            "_vito": {"data_source": {"type": "virtual:merge-by-common-name"}},
        },
    }
    _merge_layers_with_common_name(metadata)
    assert metadata == {
        "BAR": {
            "common_name": "S2",
            "cube:dimensions": {"bands": {"type": "bands", "values": ["B03", "B02", "B01", "B06"]}},
            "id": "BAR",
            "summaries": {"eo:bands": [{"name": "B03"}, {"name": "B02"}, {"name": "B01"}, {"name": "B06"}]},
        },
        "FOO": {
            "common_name": "S2",
            "cube:dimensions": {"bands": {"type": "bands", "values": ["B01", "B02", "B03", "B04"]}},
            "id": "FOO",
            "summaries": {"eo:bands": [{"name": "B01"}, {"name": "B02"}, {"name": "B03"}, {"name": "B04"}]},
        },
        "S2": {
            "_vito": {
                "data_source": {
                    "common_name": "S2",
                    "merged_collections": ["FOO", "BAR"],
                    "type": "merged_by_common_name",
                }
            },
            "cube:dimensions": {"bands": {"type": "bands", "values": ["B02", "B04", "B06", "B01", "B03"]}},
            "extent": {"spatial": {"bbox": []}, "temporal": {"interval": []}},
            "id": "S2",
            "links": [],
            "providers": [],
            "summaries": {
                "eo:bands": [{"name": "B02"}, {"name": "B04"}, {"name": "B06"}, {"name": "B01"}, {"name": "B03"}]
            },
        },
    }


def test_merge_layers_with_common_name_cube_dimensions_merging():
    metadata = {
        "FOO": {
            "id": "FOO",
            "common_name": "S2",
            "cube:dimensions": {"bands": {"type": "bands", "values": ["B01", "B02", "B03", "B04"]}},
            "summaries": {"eo:bands": [{"name": "B01"}, {"name": "B02"}, {"name": "B03"}, {"name": "B04"}]},
        },
        "BAR": {
            "id": "BAR",
            "common_name": "S2",
            "cube:dimensions": {"bands": {"type": "bands", "values": ["B03", "B02", "B01", "B06"]}},
            "summaries": {"eo:bands": [{"name": "B03"}, {"name": "B02"}, {"name": "B01"}, {"name": "B06"}]},
        },
        "S2": {
            "id": "S2",
            "common_name": "S2",
            "cube:dimensions": {"bands": {"type": "bands", "values": ["B02", "B04", "B06", "B01", "B03"]}},
            "_vito": {"data_source": {"type": "virtual:merge-by-common-name"}},
        },
    }
    _merge_layers_with_common_name(metadata)
    assert metadata == {
        "BAR": {
            "common_name": "S2",
            "cube:dimensions": {"bands": {"type": "bands", "values": ["B03", "B02", "B01", "B06"]}},
            "id": "BAR",
            "summaries": {"eo:bands": [{"name": "B03"}, {"name": "B02"}, {"name": "B01"}, {"name": "B06"}]},
        },
        "FOO": {
            "common_name": "S2",
            "cube:dimensions": {"bands": {"type": "bands", "values": ["B01", "B02", "B03", "B04"]}},
            "id": "FOO",
            "summaries": {"eo:bands": [{"name": "B01"}, {"name": "B02"}, {"name": "B03"}, {"name": "B04"}]},
        },
        "S2": {
            "_vito": {
                "data_source": {
                    "common_name": "S2",
                    "merged_collections": ["FOO", "BAR"],
                    "type": "merged_by_common_name",
                }
            },
            "cube:dimensions": {"bands": {"type": "bands", "values": ["B02", "B04", "B06", "B01", "B03"]}},
            "extent": {"spatial": {"bbox": []}, "temporal": {"interval": []}},
            "id": "S2",
            "links": [],
            "providers": [],
            "summaries": {
                "eo:bands": [{"name": "B02"}, {"name": "B04"}, {"name": "B06"}, {"name": "B01"}, {"name": "B03"}]
            },
        },
    }


@pytest.mark.parametrize(
    ["load_params", "sar_backscatter_spec", "expected"],
    [
        (
            # No user-specified sar_backscatter, no backend sar_backscatter spec override
            LoadParameters(),
            None,
            {"coefficient": "gamma0-terrain"},
        ),
        (
            # No user-specified sar_backscatter, no backend sar_backscatter spec override
            LoadParameters(),
            read_spec("openeo-processes/2.x/proposals/sar_backscatter.json"),
            {"coefficient": "gamma0-terrain"},
        ),
        (
            # User specified sar_backscatter arguments, no backend sar_backscatter spec override
            LoadParameters(sar_backscatter=SarBackscatterArgs(coefficient="omega3")),
            None,
            {"coefficient": "omega3"},
        ),
        (
            # Backend-defined default coefficient, no user specified coefficient
            LoadParameters(),
            {"id": "sar_backscatter", "parameters": [{"name": "coefficient", "default": "omega666"}]},
            {"coefficient": "omega666"},
        ),
        (
            # Backend-defined default coefficient and user specified coefficient
            LoadParameters(sar_backscatter=SarBackscatterArgs(coefficient="omega3")),
            {"id": "sar_backscatter", "parameters": [{"name": "coefficient", "default": "omega666"}]},
            {"coefficient": "omega3"},
        ),
    ],
)
def test_get_sar_backscatter_arguments(load_params: LoadParameters, sar_backscatter_spec: dict, expected, caplog):
    caplog.set_level(level=logging.WARNING)

    class MyProcessing(GpsProcessing):
        def __init__(self):
            self.process_registry = ProcessRegistry()

        def get_process_registry(self, api_version: Union[str, ComparableVersion]) -> ProcessRegistry:
            return self.process_registry

    processing_impl = MyProcessing()
    if sar_backscatter_spec:
        processing_impl.process_registry.add_spec(sar_backscatter_spec)
    env = EvalEnv({"openeo_api_version": OPENEO_API_VERSION_DEFAULT})

    # TODO: unfortunately we have to use mocking here because proper injection
    #       through env.backend_implementation is ruined by WhiteListEvalEnv caching business.
    with mock.patch("openeogeotrellis.backend.GpsProcessing", return_value=processing_impl):
        sar_backscatter_arguments = _get_sar_backscatter_arguments(load_params=load_params, env=env)
    assert isinstance(sar_backscatter_arguments, SarBackscatterArgs)
    assert sar_backscatter_arguments._asdict() == dirty_equals.IsPartialDict(expected)
    assert caplog.text == ""


@pytest.mark.parametrize(
    ["native_dimension_sizes", "target_resolution", "expected"],
    [
        (None, None, 100 * 100 * 3 * 2),
        (DimensionSizeEstimate(x=50, y=40, t=7), None, 50 * 40 * 7 * 2),
        (DimensionSizeEstimate(x=50, y=40, t=None), None, 50 * 40 * 3 * 2),
        (DimensionSizeEstimate(x=None, y=None, t=7), None, 100 * 100 * 7 * 2),
        # Resampling overrides the native x/y size, but not the temporal one
        (DimensionSizeEstimate(x=50, y=40, t=7), (20, 20), 50 * 50 * 7 * 2),
    ],
)
def test_estimate_datacube_pixels_native_dimension_sizes(native_dimension_sizes, target_resolution, expected):
    load_params = LoadParameters(
        spatial_extent={"west": 500000, "south": 5600000, "east": 501000, "north": 5601000, "crs": "EPSG:32631"},
        target_resolution=target_resolution,
    )
    estimated, message = estimate_datacube_pixels(
        load_params,
        number_of_temporal_observations=3,
        nr_bands=2,
        cell_width=10,
        cell_height=10,
        native_crs="EPSG:32631",
        native_dimension_sizes=native_dimension_sizes,
    )
    assert message is None
    assert estimated == pytest.approx(expected)


class TestEstimateDatacubePixelsTileBasedGeometries:
    # 1 degree bbox, 0.001 degree cells: 1000 x 1000 pixels, tiles of 128 x 128 pixels (0.128 degree)
    def _estimate(self, geometries, tile_based_geometries=True) -> float:
        load_params = LoadParameters(
            spatial_extent={"west": 0, "south": 0, "east": 1, "north": 1, "crs": "EPSG:4326"},
            aggregate_spatial_geometries=geometries,
        )
        estimated, message = estimate_datacube_pixels(
            load_params,
            number_of_temporal_observations=3,
            nr_bands=2,
            cell_width=0.001,
            cell_height=0.001,
            native_crs="EPSG:4326",
            tile_based_geometries=tile_based_geometries,
        )
        assert message is None
        return estimated

    def test_without_flag_bbox_below_threshold(self):
        assert self._estimate(shapely.geometry.box(0.01, 0.01, 0.02, 0.02), tile_based_geometries=False) == (
            pytest.approx(1000 * 1000 * 3 * 2)
        )

    def test_small_polygon_single_tile(self):
        assert self._estimate(shapely.geometry.box(0.01, 0.01, 0.02, 0.02)) == 128 * 128 * 3 * 2

    def test_polygon_crossing_tile_borders(self):
        assert self._estimate(shapely.geometry.box(0.1, 0.1, 0.2, 0.2)) == 4 * 128 * 128 * 3 * 2

    def test_point(self):
        assert self._estimate(shapely.geometry.Point(0.5, 0.5)) == 128 * 128 * 3 * 2

    def test_nearby_geometries_share_tiles(self):
        geometries = shapely.geometry.MultiPoint([(0.01, 0.01), (0.02, 0.02), (0.5, 0.5)])
        assert self._estimate(geometries) == 2 * 128 * 128 * 3 * 2

    def test_capped_by_bbox(self):
        assert self._estimate(shapely.geometry.box(0, 0, 1, 1)) == pytest.approx(1000 * 1000 * 3 * 2)
