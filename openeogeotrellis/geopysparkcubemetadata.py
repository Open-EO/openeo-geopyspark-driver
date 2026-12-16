import datetime
import logging
from typing import List, Union, Optional, Tuple, NamedTuple

from openeo.metadata import (
    CollectionMetadata,
    Dimension,
    TemporalDimension,
    BandDimension,
    DimensionAlreadyExistsException,
    SpatialDimension,
)
from openeo_driver.util.geometry import BoundingBox
from openeogeotrellis.util.datetime import to_datetime_naive
from openeogeotrellis.utils import reproject_cellsize

_log = logging.getLogger(__name__)


def clean_number_pair(tuple_to_clean):
    """
    Convert input an (x,y) tuple if possible.
    """
    if not tuple_to_clean:
        return None
    if isinstance(tuple_to_clean, float) or isinstance(tuple_to_clean, int):
        return tuple_to_clean, tuple_to_clean
    if (tuple_to_clean[0] is None) or (tuple_to_clean[1] is None):
        return None
    if isinstance(tuple_to_clean, (tuple, list)) and len(tuple_to_clean) == 2:
        # in case of list, this will make a simple copy
        return tuple_to_clean[0], tuple_to_clean[1]
    # Not able to parse:
    return None


class GeopysparkCubeMetadata(CollectionMetadata):
    """
    GeoPySpark Cube metadata (additional tracking of spatial and temporal extent
    """

    # TODO move to python driver?

    def __init__(
        self,
        metadata: dict,
        dimensions: Optional[List[Dimension]] = None,
        spatial_extent: Optional[dict] = None,
        temporal_extent: Optional[Tuple[str, str]] = None,
    ):
        super().__init__(metadata=metadata, dimensions=dimensions)
        # TODO: why do we need these in addition to those in dimensions?
        # TODO: normalize extents or user proper types altogether
        self._spatial_extent = spatial_extent
        self._temporal_extent = temporal_extent
        if self.has_temporal_dimension() and temporal_extent is not None:
            self.temporal_dimension.extent = temporal_extent

    def to_dict(self) -> dict:
        return {
            "_orig_metadata": self._orig_metadata,
            "dimensions": [str(d) for d in self._dimensions],
            "spatial_extent": self._spatial_extent,
            "temporal_extent": self._temporal_extent,
        }

    def _clone_and_update(
            self, metadata: dict = None, dimensions: List[Dimension] = None,
            spatial_extent: dict = None, temporal_extent: tuple = None, **kwargs
    ) -> 'GeopysparkCubeMetadata':
        # noinspection PyTypeChecker
        return super()._clone_and_update(
            metadata=metadata, dimensions=dimensions,
            spatial_extent=spatial_extent or self._spatial_extent,
            temporal_extent=temporal_extent or self._temporal_extent,
            **kwargs
        )

    def filter_bbox(self, west, south, east, north, crs) -> 'GeopysparkCubeMetadata':
        """Create new metadata instance with spatial extent"""
        # TODO take intersection with existing extent
        return self._clone_and_update(
            spatial_extent={"west": west, "south": south, "east": east, "north": north, "crs": crs}
        )

    @property
    def spatial_extent(self) -> Union[dict, None]:
        return self._spatial_extent

    def filter_temporal(self, start: Union[str, None], end: Union[str, None]) -> "GeopysparkCubeMetadata":
        """Create new metadata instance with temporal extent"""
        # TODO: support time zones other than UTC
        # TODO: support date/datetime objects too
        # TODO: move this implementation up the class hierarchy?
        this_start, this_end = self._temporal_extent or (None, None)

        filtered_extent = (
            this_start if (start is None or (this_start and start and start < this_start)) else start,
            this_end if (end is None or (this_end and end and this_end < end)) else end,
        )
        if all(filtered_extent) and filtered_extent[1] < filtered_extent[0]:
            raise ValueError(f"Empty temporal extent after filtering {self._temporal_extent} with {(start, end)}.")

        return self._clone_and_update(temporal_extent=filtered_extent)

    @property
    def temporal_extent(self) -> tuple:
        return self._temporal_extent

    def with_temporal_extent(self, temporal_extent: Tuple[str, str], allow_adding_dimension: bool = False):
        if self.has_temporal_dimension():
            dimensions = [
                TemporalDimension(name=d.name, extent=temporal_extent) if isinstance(d, TemporalDimension) else d
                for d in self._dimensions
            ]
        else:
            if not allow_adding_dimension:
                raise ValueError("Temporal dimension should already be in metadata")
            dimensions = self._dimensions + [TemporalDimension(name="t", extent=temporal_extent)]

        return self._clone_and_update(
            dimensions=dimensions,
            temporal_extent=temporal_extent,
        )

    def with_extended_temporal_extent_start(self, start: datetime.datetime) -> "GeopysparkCubeMetadata":
        """Make sure the temporal extent starts at or before `start` (naive UTC); no-op without temporal extent."""
        extent = self.temporal_dimension.extent if self.has_temporal_dimension() else None
        if not (extent and extent[0]):
            return self
        if start >= to_datetime_naive(extent[0]):
            return self
        if isinstance(extent[0], datetime.datetime):
            if extent[0].tzinfo is not None:
                new_start = start.replace(tzinfo=datetime.timezone.utc).astimezone(extent[0].tzinfo)
            else:
                new_start = start
        elif isinstance(extent[0], datetime.date):
            new_start = start.date()
        elif "T" in extent[0]:
            new_start = start.strftime("%Y-%m-%dT%H:%M:%SZ")
        else:
            new_start = start.strftime("%Y-%m-%d")
        return self.with_temporal_extent((new_start, extent[1]))

    def with_new_band_names(self, override_band_names: List[str]):
        if self.has_band_dimension():
            dimensions = [
                (
                    BandDimension(name=d.name, bands=[Band(band_name) for band_name in override_band_names])
                    if isinstance(d, BandDimension)
                    else d
                )
                for d in self._dimensions
            ]
        else:
            dimensions = self._dimensions + [
                BandDimension(name="bands", bands=[Band(band_name) for band_name in override_band_names])
            ]

        return self._clone_and_update(
            dimensions=dimensions,
        )

    def add_spatial_dimension(self, name: str, extent: Union[Tuple[float, float], List[float]]):
        if any(d.name == name for d in self._dimensions):
            raise DimensionAlreadyExistsException(f"Dimension with name {name!r} already exists")

        return self._clone_and_update(dimensions=self._dimensions + [SpatialDimension(name, extent=extent)])
        return self._clone_and_update(dimensions=self._dimensions + [SpatialDimension(name=name, extent=extent)])

    @property
    def opensearch_link_titles(self) -> List[str]:
        """Get opensearch_link_titles from band dimension"""
        names_with_aliases = zip(self.band_dimension.band_names, self.band_dimension.band_aliases)
        return [n[1][0] if n[1] else n[0] for n in names_with_aliases]

    def provider_backend(self) -> Union[str, None]:
        return self.get("_vito", "data_source", "provider:backend", default=None)

    def auto_polarization(self) -> bool:
        return self.get("_vito", "data_source", "auto_polarization", default=False)

    def parallel_query(self) -> bool:
        return self.get("_vito", "data_source", "parallel_query", default=False)

    def select_one_orbit_per_day(self) -> bool:
        return self.get("_vito", "data_source", "select_one_orbit_per_day", default=False)

    def common_name_priority(self) -> int:
        priority = self.get("_vito", "data_source", "common_name_priority", default=None)
        if priority is not None:
            return priority
        # fallback based on provider:backend property (if any)
        return {
            None: 0,
            "terrascope": 10,
            "sentinelhub": 5,
        }.get(self.provider_backend(), 0)

    def get_nodata_value(self, requested_bands, default_value) -> float:
        # TODO #1109 upgrade this implementation to "common" bands metadata
        #      instead of (soon to be) outdated STAC extension patterns like "eo:bands" and "raster:bands"
        bands_metadata = self.get("summaries", "eo:bands",
                                  default=self.get("summaries", "raster:bands", default=[]))
        no_data_value = "undefined"
        for band_metadata in bands_metadata:
            if requested_bands is not None and band_metadata["name"] not in requested_bands:
                continue
            if "nodata" not in band_metadata:
                continue
            nodata = band_metadata["nodata"]
            if no_data_value == "undefined":
                no_data_value = nodata
            if no_data_value != nodata:
                # TODO: Support different nodata values per band in a layer.
                raise Exception(f"Requested bands have different nodata values: {no_data_value} and {nodata}")
        if no_data_value == "undefined":
            no_data_value = default_value
        return float(no_data_value)

    def get_layer_crs(self) -> str:
        # TODO: improve naming: in openEO there are "collections", "bands" and "cubes",
        #       it's unclear what "layer" means here: it seems to refer to the source "collection",
        #       while were here in the context of "cube" metadata
        #       (which already might have a different CRS than the source collection)
        crs = self.get("cube:dimensions", "x", "reference_system", default="EPSG:4326")
        if isinstance(crs, int):
            crs = "EPSG:%s" % str(crs)
        elif isinstance(crs, dict):
            if crs.get("name") == "AUTO 42001 (Universal Transverse Mercator)":
                crs = "Auto42001"
        return crs

    def get_overall_spatial_extent(self) -> dict:
        whole_world = {"west": -180.0, "south": -90, "east": 180, "north": 90, "crs": "EPSG:4326"}
        bboxes = self.get("extent", "spatial", "bbox")
        if not bboxes:
            return whole_world
        # https://github.com/radiantearth/stac-spec/blob/master/collection-spec/collection-spec.md#spatial-extent-object
        # "The first bounding box always describes the overall spatial extent of the data"
        bbox = bboxes[0]
        overall_extent = dict(zip(["west", "south", "east", "north"], bbox))

        # TODO: this is wonky:  extent>spatial>bbox is *per definition* in lonlat, regardless of "layer CRS"
        likely_latlon = abs(overall_extent["west"] + 180) < 0.01 and abs(overall_extent["east"] - 180) < 0.01
        if self.get_layer_crs() != "EPSG:4326" and not likely_latlon:
            # We can only trust bbox values in LatLon
            return whole_world

        return overall_extent

    def get_GSD_in_meters(self) -> Union[tuple, dict, None]:
        # TODO #1109 upgrade this implementation to "common" bands metadata
        #      instead of (soon to be) outdated STAC extension patterns like "eo:bands" and "raster:bands"
        bands_metadata = self.get("summaries", "eo:bands",
                                  default=self.get("summaries", "raster:bands", default=[]))
        band_to_gsd = {}
        for band_metadata in bands_metadata:
            band_name = band_metadata.get("name")
            band_gsd = band_metadata.get("gsd") or band_metadata.get("resolution")
            if not band_gsd and "openeo:gsd" in band_metadata:
                unit = band_metadata["openeo:gsd"]["unit"]
                if unit and unit != "m":
                    # Often degrees. Probably LatLon, but no need to figure that out now
                    continue
                band_gsd = band_metadata["openeo:gsd"]["value"]
            band_gsd = clean_number_pair(band_gsd)
            if band_gsd:
                band_to_gsd[band_name] = band_gsd
                for alias in band_metadata.get("aliases") or []:
                    band_to_gsd.setdefault(alias, band_gsd)

        if band_to_gsd and self.has_band_dimension():
            # Band names (and their aliases) in the band dimension can differ from the ones in the summaries.
            bands = self.band_dimension.bands
            for band in bands:
                names = [band.name, *(band.aliases or [])]
                known = next((n for n in names if n in band_to_gsd), None)
                if known is not None:
                    for n in names:
                        band_to_gsd.setdefault(n, band_to_gsd[known])

        if len(band_to_gsd) > 0:
            return band_to_gsd

        gsd_layer_wide = clean_number_pair(self.get("item_assets", "classification", "gsd", default=None))
        if gsd_layer_wide:
            return gsd_layer_wide

        crs = self.get_layer_crs()
        if crs == "EPSG:4326":
            # step could be expressed in LatLon or layer native crs.
            # Only when the layer native CRS is LatLon, we can trust it
            # https://github.com/stac-extensions/datacube#dimension-object

            bboxes = self.get("extent", "spatial", "bbox")
            if bboxes and len(bboxes) > 0:
                bbox = bboxes[0]
                # All spatial extends seem to be in LatLon:
                spatial_extent = {'west': bbox[0], 'east': bbox[2], 'south': bbox[1], 'north': bbox[3],
                                  'crs': "EPSG:4326"}

                dimensions_step = clean_number_pair((
                    self.get("cube:dimensions", "x", "step", default=None),
                    self.get("cube:dimensions", "y", "step", default=None)
                ))

                if dimensions_step:
                    resolution_meters = reproject_cellsize(spatial_extent, dimensions_step, crs, "Auto42001")
                    return resolution_meters
        return None

    def get_max_GSD_in_meters(self) -> Optional[float]:
        gsd = self.get_GSD_in_meters()
        if isinstance(gsd, dict):
            return max([max(v) for v in gsd.values()])
        elif isinstance(gsd, tuple):
            return max(gsd)
        else:
            return gsd


class Band(NamedTuple):
    """
    Simple container class for band metadata.
    Based on https://github.com/stac-extensions/eo#band-object
    """

    name: str
    common_name: Optional[str] = None
    # wavelength in micrometer
    wavelength_um: Optional[float] = None
    aliases: Optional[List[str]] = None
    # "openeo:gsd" field (https://github.com/Open-EO/openeo-stac-extensions#GSD-Object)
    gsd: Optional[dict] = None
    statistics:Optional[dict] = None

    @classmethod
    def from_dict(cls, data:dict):
        return cls(
            name=data.get("name"),
            common_name=data.get("common_name"),
            wavelength_um=data.get("wavelength_um"),
            aliases=data.get("aliases"),
            gsd=data.get("gsd"),
            statistics=data.get("statistics")
        )
