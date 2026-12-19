"""
Focused unit tests for `openeogeotrellis.stac.target_grid`, exercised
through its own public surface (no JVM/GeoPySpark dependency), independent of
`test_load_stac.py`'s end-to-end JVM-backed checks.
"""

import math
from types import SimpleNamespace

import pytest
from openeo_driver.util.geometry import BoundingBox

from openeogeotrellis.stac.asset_table import ResolutionTracker
from openeogeotrellis.stac.target_grid import (
    TargetGrid,
    _apply_load_params_overrides,
    _determine_cell_size,
    _determine_target_epsg,
    select_target_grid,
)

BBOX = BoundingBox(west=3, south=51, east=4, north=52, crs=4326)


def _tracker(*, epsg: int, res=(10.0, 10.0), key="band1") -> ResolutionTracker:
    tracker = ResolutionTracker()
    tracker.track(key=key, epsg=epsg, res=res)
    return tracker


class TestDetermineTargetEpsg:
    def test_single_epsg_from_tracker(self):
        tracker = _tracker(epsg=32631)
        epsg = _determine_target_epsg(
            resolution_tracker=tracker, observed_epsgs=set(), source_band_names=["band1"], target_bbox=BBOX
        )
        assert epsg == 32631

    def test_single_epsg_from_observed_when_no_resolution_info(self):
        epsg = _determine_target_epsg(
            resolution_tracker=ResolutionTracker(),
            observed_epsgs={4326},
            source_band_names=["band1"],
            target_bbox=BBOX,
        )
        assert epsg == 4326

    def test_fallback_to_best_utm(self):
        epsg = _determine_target_epsg(
            resolution_tracker=ResolutionTracker(), observed_epsgs=set(), source_band_names=["band1"], target_bbox=BBOX
        )
        assert epsg == BBOX.best_utm()


class TestDetermineCellSize:
    def test_finest_resolution_from_tracker(self):
        tracker = _tracker(epsg=32631, res=(20.0, 20.0))
        cell_width, cell_height = _determine_cell_size(
            resolution_tracker=tracker,
            observed_epsgs=set(),
            source_band_names=["band1"],
            target_epsg=32631,
            target_bbox=BBOX,
            feature_flags={},
        )
        assert (cell_width, cell_height) == (20.0, 20.0)

    def test_cellsize_override_feature_flag(self):
        tracker = _tracker(epsg=32631, res=(20.0, 20.0))
        cell_width, cell_height = _determine_cell_size(
            resolution_tracker=tracker,
            observed_epsgs=set(),
            source_band_names=["band1"],
            target_epsg=32631,
            target_bbox=BBOX,
            feature_flags={"cellsize_override": (5.0, 5.0)},
        )
        assert (cell_width, cell_height) == (5.0, 5.0)

    def test_hardcoded_10m_fallback_for_utm(self):
        cell_width, cell_height = _determine_cell_size(
            resolution_tracker=ResolutionTracker(),
            observed_epsgs={32631},
            source_band_names=["band1"],
            target_epsg=32631,
            target_bbox=BBOX,
            feature_flags={},
        )
        assert (cell_width, cell_height) == (10.0, 10.0)

    @pytest.mark.parametrize(
        "target_bbox",
        [
            BoundingBox(west=339960.0, south=6159960.0, east=360030.0, north=6180030.0, crs=32734),
            BoundingBox(
                west=19.252831864490275,
                south=-34.692807464034416,
                east=19.475174871670575,
                north=-34.508955786249906,
                crs=4326,
            ),
        ],
    )
    def test_hardcoded_10m_fallback_for_lonlat_converted_at_bbox_location(self, target_bbox):
        # https://github.com/Open-EO/openeo-geopyspark-driver/issues/1952
        cell_width, cell_height = _determine_cell_size(
            resolution_tracker=ResolutionTracker(),
            observed_epsgs={4326},
            source_band_names=["band1"],
            target_epsg=4326,
            target_bbox=target_bbox,
            feature_flags={},
        )
        # 10m in degrees of longitude at latitude ~-34.6
        one_degree_lon_in_meters_at_equator = 111_320
        expected_degrees = 10.0 / (one_degree_lon_in_meters_at_equator * math.cos(math.radians(34.6)))
        assert cell_width == pytest.approx(expected_degrees, rel=0.01)
        assert cell_height == pytest.approx(expected_degrees, rel=0.01)


class TestApplyLoadParamsOverrides:
    def test_no_overrides(self):
        load_params = SimpleNamespace(target_resolution=None, target_crs=None)
        result = _apply_load_params_overrides(
            cell_width=10.0, cell_height=10.0, target_epsg=32631, target_bbox=BBOX, load_params=load_params
        )
        assert result == (10.0, 10.0, 32631)

    def test_target_resolution_override(self):
        load_params = SimpleNamespace(target_resolution=(20.0, 20.0), target_crs=None)
        result = _apply_load_params_overrides(
            cell_width=10.0, cell_height=10.0, target_epsg=32631, target_bbox=BBOX, load_params=load_params
        )
        assert result == (20.0, 20.0, 32631)

    def test_target_crs_override_requires_target_resolution(self):
        # target_crs alone (without a non-zero target_resolution) is not applied.
        load_params = SimpleNamespace(target_resolution=None, target_crs=4326)
        result = _apply_load_params_overrides(
            cell_width=10.0, cell_height=10.0, target_epsg=32631, target_bbox=BBOX, load_params=load_params
        )
        assert result == (10.0, 10.0, 32631)

    def test_target_crs_and_resolution_override(self):
        load_params = SimpleNamespace(target_resolution=(0.01, 0.01), target_crs=4326)
        result = _apply_load_params_overrides(
            cell_width=10.0, cell_height=10.0, target_epsg=32631, target_bbox=BBOX, load_params=load_params
        )
        assert result == (0.01, 0.01, 4326)


class TestSelectTargetGrid:
    def test_no_overrides(self):
        tracker = _tracker(epsg=32631, res=(20.0, 20.0))
        load_params = SimpleNamespace(target_resolution=None, target_crs=None)
        result = select_target_grid(
            resolution_tracker=tracker,
            observed_epsgs=set(),
            source_band_names=["band1"],
            target_bbox=BBOX,
            feature_flags={},
            load_params=load_params,
        )
        assert result == TargetGrid(epsg=32631, cell_width=20.0, cell_height=20.0)

    def test_target_resolution_override_only(self):
        tracker = _tracker(epsg=32631, res=(20.0, 20.0))
        load_params = SimpleNamespace(target_resolution=(5.0, 5.0), target_crs=None)
        result = select_target_grid(
            resolution_tracker=tracker,
            observed_epsgs=set(),
            source_band_names=["band1"],
            target_bbox=BBOX,
            feature_flags={},
            load_params=load_params,
        )
        assert result == TargetGrid(epsg=32631, cell_width=5.0, cell_height=5.0)

    def test_target_crs_without_target_resolution_is_ignored(self):
        tracker = _tracker(epsg=32631, res=(20.0, 20.0))
        load_params = SimpleNamespace(target_resolution=None, target_crs=4326)
        result = select_target_grid(
            resolution_tracker=tracker,
            observed_epsgs=set(),
            source_band_names=["band1"],
            target_bbox=BBOX,
            feature_flags={},
            load_params=load_params,
        )
        assert result == TargetGrid(epsg=32631, cell_width=20.0, cell_height=20.0)

    def test_target_crs_and_resolution_override(self):
        tracker = _tracker(epsg=32631, res=(20.0, 20.0))
        load_params = SimpleNamespace(target_resolution=(0.01, 0.01), target_crs=4326)
        result = select_target_grid(
            resolution_tracker=tracker,
            observed_epsgs=set(),
            source_band_names=["band1"],
            target_bbox=BBOX,
            feature_flags={},
            load_params=load_params,
        )
        assert result == TargetGrid(epsg=4326, cell_width=0.01, cell_height=0.01)

    def test_shard_epsg_pins_adjacent_utm_zone(self):
        # Eastern Belgium shard only intersects UTM 32N assets, but the planned shard output is UTM 31N
        east_belgium_shard = BoundingBox(
            west=713760.0, south=5667080.0, east=740040.0, north=5708040.0, crs="EPSG:32631"
        )
        tracker = _tracker(epsg=32632, res=(10.0, 10.0))
        load_params = SimpleNamespace(target_resolution=None, target_crs=None)
        result = select_target_grid(
            resolution_tracker=tracker,
            observed_epsgs={32632},
            source_band_names=["band1"],
            target_bbox=east_belgium_shard,
            feature_flags={},
            load_params=load_params,
            shard_epsg=32631,
        )
        assert result == TargetGrid(epsg=32631, cell_width=10.0, cell_height=10.0)

    def test_shard_epsg_does_not_override_non_utm_collection(self):
        tracker = _tracker(epsg=4326, res=(0.001, 0.001))
        load_params = SimpleNamespace(target_resolution=None, target_crs=None)
        result = select_target_grid(
            resolution_tracker=tracker,
            observed_epsgs={4326},
            source_band_names=["band1"],
            target_bbox=BBOX,
            feature_flags={},
            load_params=load_params,
            shard_epsg=32631,
        )
        assert result == TargetGrid(epsg=4326, cell_width=0.001, cell_height=0.001)

    def test_shard_epsg_pins_auto42001_override(self):
        east_belgium_shard = BoundingBox(
            west=713760.0, south=5667080.0, east=740040.0, north=5708040.0, crs="EPSG:32631"
        )
        tracker = _tracker(epsg=32632, res=(10.0, 10.0))
        load_params = SimpleNamespace(target_resolution=(10.0, 10.0), target_crs={"id": {"code": "Auto42001"}})
        result = select_target_grid(
            resolution_tracker=tracker,
            observed_epsgs={32632},
            source_band_names=["band1"],
            target_bbox=east_belgium_shard,
            feature_flags={},
            load_params=load_params,
            shard_epsg=32631,
        )
        assert result == TargetGrid(epsg=32631, cell_width=10.0, cell_height=10.0)
