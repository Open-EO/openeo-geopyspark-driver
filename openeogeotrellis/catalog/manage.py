"""
Library to simplify management of the layercatalog.json file,
reducing cumbersome and error-prone handling of boilerplate code
e.g. repeating band aspects in multiple places, auto42001 CRS constructs,
...

The main building blocks are:
- `BandMetadata`: describes a single band (name, wavelength, scale, unit, aliases, ...),
  consolidating fields from multiple STAC extensions (eo, raster) in one place
- `build_stac_collection_metadata`: builds a full openEO collection metadata dict
  from a list of `BandMetadata` objects and an upstream STAC URL
- `LayerCatalog`: reads and writes the layercatalog.json file and keeps its entries up to date

Note: this is just some initial attempt at easing the management of
the layercatalog.json file. There is still a lot of room for improvement.
Also see https://github.com/Open-EO/openeo-geopyspark-driver/issues/1175
"""

from __future__ import annotations

import argparse
import collections
import copy
import dataclasses
import datetime
import difflib
import functools
import json
import logging
import pystac
import re
from pathlib import Path

from openeo.utils.datetime import to_datetime_utc
from openeo_driver.util.utm import is_utm_epsg_code
from openeogeotrellis.stac.assets import is_band_asset
from openeogeotrellis.stac.projection import ProjectionMetadata
from typing import Callable, Dict, FrozenSet, Iterable, Iterator, List, Optional, Set, Tuple, Union, Literal

from openeo.util import TimingLogger, dict_no_none
from openeo.utils.version import ComparableVersion
from openeo_driver.util.compat import function_has_argument
from openeo_driver.util.http import requests_with_retry

from openeogeotrellis.catalog import DATA_SOURCE_PROPERTIES, CollectionId, CollectionMetadataDict, LinksFilter
from openeogeotrellis.catalog.enrich import enrich_catalog_metadata
from openeogeotrellis.util.compat import function_supports_kwargs

_log = logging.getLogger(__name__)


class MetadataException(Exception):
    pass


CRS_AUTO_42001 = {
    "$schema": "https://proj.org/schemas/v0.2/projjson.schema.json",
    "type": "GeodeticCRS",
    "name": "AUTO 42001 (Universal Transverse Mercator)",
    "datum": {
        "type": "GeodeticReferenceFrame",
        "name": "World Geodetic System 1984",
        "ellipsoid": {"name": "WGS 84", "semi_major_axis": 6378137, "inverse_flattening": 298.257223563},
    },
    "coordinate_system": {
        "subtype": "ellipsoidal",
        "axis": [
            {"name": "Geodetic latitude", "abbreviation": "Lat", "direction": "north", "unit": "degree"},
            {"name": "Geodetic longitude", "abbreviation": "Lon", "direction": "east", "unit": "degree"},
        ],
    },
    "area": "World",
    "bbox": {"south_latitude": -90, "west_longitude": -180, "north_latitude": 90, "east_longitude": 180},
    "id": {"authority": "OGC", "version": "1.3", "code": "Auto42001"},
}

DIMENSION_X_AUTO42001_STEP10 = {"type": "spatial", "axis": "x", "reference_system": CRS_AUTO_42001, "step": 10}
DIMENSION_Y_AUTO42001_STEP10 = {"type": "spatial", "axis": "y", "reference_system": CRS_AUTO_42001, "step": 10}


GUESS_BANDS_FROM_UPSTREAM = "guess_bands_from_upstream"


RECENT_TEMPORAL_EXTENT_MAX_AGE_DEFAULT = datetime.timedelta(days=7)


class LayerCatalog:
    """
    List of collection metadata entries.
    """

    def __init__(self, collections: Iterable[CollectionMetadataDict] = ()):
        self._collections: List[CollectionMetadataDict] = list(collections)
        self._original_collection_ids = frozenset(c["id"] for c in self._collections)
        self._managed_collection_ids = set()

    @classmethod
    def from_json_file(cls, path: Union[str, Path, None], allow_empty: bool = True) -> "LayerCatalog":
        if isinstance(path, (str, Path)):
            path = Path(path)
            if path.exists():
                _log.info(f"Loading layer catalog from {path=}")
                with open(path, mode="r", encoding="utf-8") as f:
                    collections = json.load(f)
                _log.info(f"Loaded {len(collections)=}")
            elif allow_empty:
                collections = []
            else:
                raise FileNotFoundError(path)
        elif path is None and allow_empty:
            collections = []
        else:
            raise ValueError(path)

        return cls(collections=collections)

    def iter_metadata(self) -> Iterator[CollectionMetadataDict]:
        return iter(self._collections)

    def write_json_file(
        self,
        path: Union[str, Path],
        *,
        indent: Union[int, None] = 2,
        separators: Union[Tuple[str, str], None] = None,
        sort_keys: bool = False,
    ) -> None:
        _log.info(f"Writing layer catalog to {path=} ({len(self._collections)=})")
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        with open(path, mode="w", encoding="utf-8") as f:
            json.dump(
                self._collections, f, indent=indent, separators=separators, ensure_ascii=False, sort_keys=sort_keys
            )
            f.write("\n")

    def index_of(self, id: str) -> Union[int, None]:
        for i, collection in enumerate(self._collections):
            if collection.get("id") == id:
                return i
        return None

    def set_collection_metadata(self, metadata: dict):
        collection_id = metadata["id"]
        self._managed_collection_ids.add(collection_id)
        _log.info(f"Setting collection metadata for {collection_id=}")
        index = self.index_of(collection_id)
        if index is not None:
            # Overwrite metadata, but try to preserve original key order to mimimize diff noise.
            self._collections[index] = sort_dict_like_other(metadata, other=self._collections[index])
        else:
            self._collections.append(metadata)

    def get_unmanaged_collection_ids(self) -> Set[str]:
        return self._original_collection_ids.difference(self._managed_collection_ids)

    def drop_unmanaged_collections(self) -> None:
        unmanaged_collection_ids = self.get_unmanaged_collection_ids()
        _log.info(f"Dropping {len(unmanaged_collection_ids)} unmanaged collections: {sorted(unmanaged_collection_ids)}")
        if unmanaged_collection_ids:
            self._collections = [c for c in self._collections if c["id"] not in unmanaged_collection_ids]

    def get_stats(self) -> dict:
        enrich_flag_stats = collections.Counter(
            c.get("_vito", {}).get("data_source", {}).get(DATA_SOURCE_PROPERTIES.ENRICH) for c in self._collections
        )
        enrichment_mode_stats = collections.Counter(
            c.get("_vito", {}).get("management_info", {}).get("enrichment_mode") for c in self._collections
        )

        return {
            "enrich_flag_stats": enrich_flag_stats,
            "enrichment_mode_stats": enrichment_mode_stats,
        }



def sort_dict_like_other(d: dict, other: Union[dict, list]) -> dict:
    """
    Sort the items in a dictionary (by forcing the insertion order)
    based on an exiting dictionary or list of keys.
    Useful to minimize diff noise in JSON.
    """
    # TODO: move to more generic utility package
    # Weight map: start with order of other
    weights = {k: i for i, k in enumerate(other)}
    # Append remaining keys in original order
    weights.update({k: len(weights) + i for i, k in enumerate(d) if k not in weights})
    return dict(sorted(d.items(), key=lambda item: weights.get(item[0])))


@dataclasses.dataclass(frozen=True, kw_only=True)
class BandMetadata:
    """
    Container for various kinds of band metadata,
    spanning various STAC extensions: eo, raster
    and ad-hoc/custom properties.
    """

    name: str
    description: Optional[str] = None

    # eo:common_name
    eo_common_name: Optional[str] = None

    # eo:center_wavelength:  The center wavelength of the band, in micrometers (μm).
    eo_center_wavelength: Optional[float] = None

    # raster:scale
    raster_scale: Optional[float] = None

    # raster:offset
    raster_offset: Optional[float] = None

    aliases: Optional[List[str]] = None

    # originally raster:bands>unit, but moved to STAC core
    unit: Optional[str] = None

    # TODO how does gsd at band level work in STAC?
    gsd: Optional[float] = None

    # eo:full_width_half_max: bandwidth in micrometers (μm)
    eo_full_width_half_max: Optional[float] = None

    # data type, e.g. "int16"
    data_type: Optional[str] = None

    # From common STAC metadata (https://github.com/radiantearth/stac-spec/blob/master/commons/common-metadata.md#data-values)
    # or legacy raster extension
    nodata: Union[int, str, None] = None

    # openeo:gsd — structured GSD as {"value": [x, y], "unit": "m"} for eo:bands summaries
    openeo_gsd: Optional[dict] = None

    classification_classes: Optional[List[dict]] = None

    def to_common_bands(self) -> dict:
        """Common bands metadata (e.g. at collection top-level)"""
        return dict_no_none(
            name=self.name,
            description=self.description,
        )

    def to_summaries_raster_bands(self) -> dict:
        """summaries > raster:bands entry"""
        return dict_no_none(
            name=self.name,
            scale=self.raster_scale,
            offset=self.raster_offset,
            data_type=self.data_type,
            nodata=self.nodata,
            unit=self.unit,
            **{"classification:classes": self.classification_classes} if self.classification_classes else {},
        )

    def to_summaries_eo_bands(self) -> dict:
        """summaries > eo:bands entry"""
        return dict_no_none(
            name=self.name,
            description=self.description,
            **{"common_name": self.eo_common_name} if self.eo_common_name is not None else {},
            center_wavelength=self.eo_center_wavelength,
            full_width_half_max=self.eo_full_width_half_max,
            aliases=self.aliases,
            gsd=self.gsd,
            data_type=self.data_type,
            nodata=self.nodata,
            unit=self.unit,
            **{"openeo:gsd": self.openeo_gsd} if self.openeo_gsd is not None else {},
        )

    def to_summaries_bands(self) -> dict:
        """summaries > bands entry"""
        return dict_no_none(
            {
                "name": self.name,
                "description": self.description,
                "aliases": self.aliases,
                "raster:scale": self.raster_scale,
                "raster:offset": self.raster_offset,
                "data_type": self.data_type,
                "nodata": self.nodata,
                "unit": self.unit,
                "eo:common_name": self.eo_common_name,
                "eo:center_wavelength": self.eo_center_wavelength,
                "eo:full_width_half_max": self.eo_full_width_half_max,
                "gsd": self.gsd,
            }
        )


class BandMetadataList:
    """
    Container for a list of BandMetadata objects, with some convenience methods

    Note that it's called a "list" to not overcomplicate the naming,
    but design-wise it's more centered around an immutable, ordered collection of band metadata,
    so it behaves more like a tuple than a list.
    """

    __slot__ = ("_bands",)

    def __init__(self, bands: Iterable[BandMetadata]):
        self._bands = tuple(bands)

    def __iter__(self) -> Iterator[BandMetadata]:
        return iter(self._bands)

    def __len__(self) -> int:
        return len(self._bands)

    def as_list(self) -> List[BandMetadata]:
        return list(self._bands)

    def apply_raster_scale_and_offset_to_band_metadata(self) -> BandMetadataList:
        """
        Convert list of band metadata to reflect the automatic application
        of `raster:scale` and `raster:offset` to the raster data at data load time,
        (remove original `raster:scale`, `raster:offset`, update data_type, nodata, ...)
        """
        # TODO: how to make sure this is aligned with the actual implementation in openeo-geotrellis-extension?
        has_scaling = any(b.raster_scale not in {1, None} for b in self)
        has_fractional_offset = any(
            isinstance(b.raster_offset, float) and not b.raster_offset.is_integer() for b in self
        )
        to_float = has_scaling or has_fractional_offset

        def convert(band: BandMetadata) -> BandMetadata:
            data = dataclasses.asdict(band)
            # Remove `raster:scale` and `raster:offset` fields
            data["raster_scale"] = None
            data["raster_offset"] = None
            if to_float:
                data["data_type"] = "float32"
                # TODO: possible to set `nodata`? e.g. "nan"?
                data["nodata"] = None

            if (
                band.raster_scale not in {1, None} or band.raster_offset not in {0.0, None}
            ) and band.classification_classes:
                # TODO: how to combine auto-scaling and classification classes?
                _log.warning(
                    f"Band {band.name!r} with both scaling (scale {band.raster_scale}, offset {band.raster_offset}) and classification classes {band.classification_classes}."
                )
                data["classification_classes"] = None

            return BandMetadata(**data)

        return BandMetadataList(convert(b) for b in self)

    def add_band_name_aliases_add_prefix(self, prefix: str) -> BandMetadataList:
        """Add band name aliases using the given prefix."""

        def convert(band: BandMetadata) -> BandMetadata:
            aliases = list(band.aliases or []) + [f"{prefix}{band.name}"]
            return dataclasses.replace(band, aliases=aliases)

        return BandMetadataList(convert(b) for b in self)

    def add_band_name_aliases_drop_prefix(self, prefix: str) -> BandMetadataList:
        """Add band name aliases by dropping the given prefix from the band names."""

        def convert(band: BandMetadata) -> BandMetadata:
            alias = band.name.removeprefix(prefix)
            aliases = list(band.aliases or [])
            if alias and alias not in ([band.name] + aliases):
                return dataclasses.replace(band, aliases=aliases + [alias])
            return band

        return BandMetadataList(convert(b) for b in self)

    def add_band_name_aliases_drop_common_prefix(self) -> BandMetadataList:
        """Add band name aliases by dropping the common prefix from the band names."""
        if common_prefix := _find_common_prefix(b.name for b in self):
            return self.add_band_name_aliases_drop_prefix(common_prefix)
        return self


def _find_common_prefix(strings: Iterable[str]) -> Union[str, None]:
    """Find common prefix of a list of strings."""
    prefix = None
    for s in strings:
        if prefix is None:
            prefix = s
        else:
            while prefix and not s.startswith(prefix):
                prefix = prefix[:-1]
    return prefix


@functools.lru_cache
def get_upstream_stac_metadata(stac_url: str) -> dict:
    _log.info(f"Fetching upstream STAC metadata from {stac_url=}")
    response = requests_with_retry().get(stac_url)
    response.raise_for_status()
    metadata = response.json()
    assert metadata["type"] == "Collection"
    assert metadata["stac_version"] in {"1.0.0", "1.1.0"}
    assert "stac_extensions" in metadata
    return metadata


def _open_up_recent_temporal_extent(
    temporal_extent: dict,
    *,
    max_age: datetime.timedelta | int | float | None = RECENT_TEMPORAL_EXTENT_MAX_AGE_DEFAULT,
    now: datetime.datetime | None = None,
) -> dict:
    """
    Normalize recent temporal extents:
    convert closed temporal extents with a recent enough end instant
    to a half-open temporal interval.
    Useful for handling regularly updated upstream STAC collections
    that use concrete recent end times (instead of explicitly being open-ended),
    which we don't want to burn into a pre-compiled layer catalog.

    :param temporal_extent: STAC collection's temporal extent object
    :param max_age: maximum age to consider the end time to be "recent"
        expressed as int/float (number of days), an explicit timedelta object,
        or None (to not normalize)
    :param now: reference time (defaults to current UTC time)
    :return: possibly updated temporal extent
    """
    if max_age is not None:
        now = to_datetime_utc(now) if now else datetime.datetime.now(tz=datetime.timezone.utc)
        if isinstance(max_age, (int, float)):
            max_age = datetime.timedelta(days=max_age)
        temporal_extent = copy.deepcopy(temporal_extent)

        try:
            first_interval = temporal_extent["interval"][0]
            start, end = first_interval
            if end:
                age = now - to_datetime_utc(end)
                if age <= max_age:
                    _log.info(f"Opening up recent temporal interval {first_interval}")
                    first_interval[1] = None
        except (KeyError, IndexError, TypeError, ValueError, OverflowError) as e:
            _log.warning(f"Failed: _open_up_recent_temporal_extent {temporal_extent=}: {e=}")

    return temporal_extent


class ENRICHMENT_MODE:
    NONE = "none"
    LEGACY_AT_RUNTIME = "legacy_at_runtime"
    LEGACY_AT_BUILD_TIME = "legacy_at_build_time"


def build_stac_collection_metadata(
    id: str,
    *,
    stac_url: str,
    data_source: dict | None = None,
    description: Optional[str] = None,
    description_prefix: Optional[str] = None,
    bands: Union[List[BandMetadata], BandMetadataList, str],
    load_stac_feature_flags: Optional[dict] = None,
    x_dim: Optional[dict] = None,
    y_dim: Optional[dict] = None,
    name: Optional[str] = None,
    common_name: Optional[str] = None,
    provider_backend: Optional[str] = None,
    deprecated: Optional[bool] = None,
    experimental: Optional[bool] = None,
    keywords: Optional[List[str]] = None,
    is_utm: Optional[bool] = None,
    realign: Optional[bool] = None,
    consider_as_singular_time_step: Optional[bool] = None,
    title: Optional[str] = None,
    properties: Optional[dict] = None,
    license: Optional[str] = None,
    include_eo_bands: bool = True,
    links: Optional[List[dict]] = None,
    sci_doi: Optional[str] = None,
    sci_citation: Optional[str] = None,
    mission: Optional[str] = None,
    contacts: Optional[List[dict]] = None,
    extra_summaries: Optional[dict] = None,
    enrichment_mode: str = ENRICHMENT_MODE.LEGACY_AT_RUNTIME,
    upstream_links_filter: Optional[LinksFilter] = None,
    debug_enrichment: bool = False,
    stac_version: str = "1.0.0",
    stac_extensions: Union[None, List[str], Callable[[List[str]], List[str]]] = None,
    management_info: dict | None = None,
    temporal_extent_open_up_max_age: datetime.timedelta | int | float | None = RECENT_TEMPORAL_EXTENT_MAX_AGE_DEFAULT,
) -> dict:
    """
    Generic openEO collection metadata generator,
    for collections that are STAC based,
    either directly with `data_source "type": "stac"`
    or indirectly (but still with most metadata extractable from an upstream STAC collection).

    :param upstream_links_filter: optional filter function for upstream links,
        before merging with local links. Only used in `LEGACY_AT_BUILD_TIME` mode.
        This is a pretty awkward API, caused by ad-hoc link handling in legacy enrichment approach.
    :param temporal_extent_open_up_max_age: maximum age of the end of the (upstream) temporal extent
        to consider it "recent" and replace it with `None` (open-ended interval),
        to avoid burning in the build time for regularly updated upstream collections.
        Expressed as int/float (number of days) or `datetime.timedelta`.
        Use `None` to keep the upstream temporal extent as-is.
    """
    if data_source:
        data_source = dict(data_source)
    else:
        data_source = {
            "type": "stac",
            "url": stac_url,
        }
    if provider_backend:
        data_source["provider:backend"] = provider_backend
    if is_utm:
        data_source["is_utm"] = is_utm
    if realign is not None:
        data_source["realign"] = realign
    if consider_as_singular_time_step is not None:
        data_source["consider_as_singular_time_step"] = consider_as_singular_time_step
    if load_stac_feature_flags:
        data_source["load_stac_feature_flags"] = load_stac_feature_flags

    if not x_dim:
        x_dim = {"type": "spatial", "axis": "x"}
    if not y_dim:
        y_dim = {"type": "spatial", "axis": "y"}

    upstream_metadata = get_upstream_stac_metadata(stac_url)

    stac_version = upstream_metadata.get("stac_version", stac_version)

    if callable(stac_extensions):
        # Allow manipulation (or direct pass-through) of upstream extensions
        upstream_stac_extensions = upstream_metadata.get("stac_extensions", [])
        stac_extensions = stac_extensions(upstream_stac_extensions)

    if not description:
        description = (description_prefix or "") + upstream_metadata.get("description", "")

    if bands == GUESS_BANDS_FROM_UPSTREAM:
        bands = extract_band_metadata_list(upstream_metadata)
    if not (isinstance(bands, (list, BandMetadataList)) and len(bands) > 0):
        raise ValueError(f"Empty {bands=} with {id=} {stac_url=}")

    if ComparableVersion("1.1.0").or_higher(stac_version):
        # Per https://github.com/radiantearth/stac-spec/issues/1346
        toplevel_bands = [b.to_common_bands() for b in bands]
    else:
        toplevel_bands = None

    summaries = upstream_metadata.get("summaries", {})
    summaries["raster:bands"] = [b.to_summaries_raster_bands() for b in bands]
    if include_eo_bands and bands:
        summaries["eo:bands"] = [b.to_summaries_eo_bands() for b in bands]
    elif "eo:bands" in summaries:
        del summaries["eo:bands"]
    summaries["bands"] = [b.to_summaries_bands() for b in bands]
    if extra_summaries:
        summaries.update(extra_summaries)

    cube_dimensions_bands_values = [b.name for b in bands]
    vito = {
        "data_source": data_source,
        "management_info": {
            **{"enrichment_mode": enrichment_mode},
            **(management_info or {}),
        },
    }
    if properties:
        vito["properties"] = properties

    if extent := upstream_metadata.get("extent", None):
        extent = copy.deepcopy(extent)
        if temporal_extent := extent.get("temporal"):
            extent["temporal"] = _open_up_recent_temporal_extent(
                temporal_extent=temporal_extent, max_age=temporal_extent_open_up_max_age
            )

    metadata = dict_no_none(
        {
            "stac_version": stac_version,
            "stac_extensions": stac_extensions,
            "type": "Collection",
            "id": id,
            "name": name,
            "common_name": common_name,
            "mission": mission,
            "title": title or upstream_metadata.get("title", id),
            "description": description,
            "experimental": experimental,
            "keywords": keywords or upstream_metadata.get("keywords") or None,
            "license": license or upstream_metadata.get("license", "other"),
            "deprecated": deprecated,
            "providers": upstream_metadata.get("providers", []),
            "extent": extent,
            "links": links,
            "sci:doi": sci_doi or upstream_metadata.get("sci:doi") or None,
            "sci:citation": sci_citation or upstream_metadata.get("sci:citation") or None,
            "_vito": vito,
            "summaries": summaries,
            "cube:dimensions": {
                "x": x_dim,
                "y": y_dim,
                "t": {"type": "temporal"},
                "bands": {"type": "bands", "values": cube_dimensions_bands_values},
            },
            "bands": toplevel_bands,
            "contacts": contacts,
        }
    )

    if enrichment_mode == ENRICHMENT_MODE.LEGACY_AT_RUNTIME:
        metadata["_vito"]["data_source"][DATA_SOURCE_PROPERTIES.ENRICH] = True
    elif enrichment_mode == ENRICHMENT_MODE.LEGACY_AT_BUILD_TIME:
        orig_metadata = copy.deepcopy(metadata)
        metadata = _legacy_enrich_collection_metadata(metadata, upstream_links_filter=upstream_links_filter)
        if debug_enrichment:
            diff_lines = dict_compare(orig_metadata, metadata, name1="original", name2="enriched")
            _log.debug(f"Line-by-line diff of metadata enrichment ({len(diff_lines)=}):\n" + "\n".join(diff_lines))
        metadata["_vito"]["data_source"][DATA_SOURCE_PROPERTIES.ENRICH] = False
    elif enrichment_mode == ENRICHMENT_MODE.NONE:
        metadata["_vito"]["data_source"][DATA_SOURCE_PROPERTIES.ENRICH] = False
    else:
        raise ValueError(f"Unknown {enrichment_mode=}")

    return metadata


# Deprecated legacy alias
build_terrascope_stac_collection_metadata = build_stac_collection_metadata


def _legacy_enrich_collection_metadata(
    collection_metadata: dict, *, upstream_links_filter: Optional[LinksFilter] = None
) -> dict:
    """Legacy metadata enrichment"""
    # Wrap (and unwrap) collection metadata in catalog structure expected by legacy enrichment logic
    cid = collection_metadata["id"]
    catalog = {cid: copy.deepcopy(collection_metadata)}
    enriched_catalog = enrich_catalog_metadata(catalog, upstream_links_filter=upstream_links_filter)
    enriched_collection_metadata = enriched_catalog[cid]

    # Remove some fields from the metadata
    # TODO: really necessary to exclude these?
    # TODO: Better work with allow-list than cat-and-mouse ignore-list?
    # TODO: larger scope? Configurable?
    for key in {"assets", "item_assets", "auth:schemes", "storage:schemes"}:
        if key in enriched_collection_metadata:
            del enriched_collection_metadata[key]

    return enriched_collection_metadata


class _BandMetadataCollector:
    def __init__(self):
        self._collected_band_metadata: List[dict] = []

    def register(self, name: str, **kwargs):
        """Register band metadata by name (add to existing, or create new entry)"""
        metadata = self.get_by_name(name=name, auto_create=True)
        # TODO: check for overwrites?
        metadata.update({k: v for k, v in kwargs.items() if v is not None})

    def get_band_names(self) -> List[str]:
        return [b["name"] for b in self._collected_band_metadata]

    def get_by_name(self, name: str, auto_create: bool = True) -> dict:
        matches = [b for b in self._collected_band_metadata if b["name"] == name]
        if matches:
            assert len(matches) == 1
            return matches[0]
        elif auto_create:
            data = {"name": name}
            self._collected_band_metadata.append(data)
            return data
        else:
            raise LookupError(f"Band {name} not found")

    def collect_from_stac_collection_metadata(self, metadata: dict):
        """
        Extract/guess band metadata from raw STAC collection metadata,
        Based on and trying consolidation of information from:
        - toplevel "bands"
        - "summaries" > "bands"
        - "summaries" > "eo:bands"
        - "item_assets" > ... > "bands"
        - "cube:dimensions" > "bands" dimension
        """

        if "bands" in metadata:
            for band in metadata["bands"]:
                self.register(
                    name=band["name"],
                    description=band.get("description"),
                    # Plain "common_name" is non-standard under top-level "bands",
                    # but CDSE MODIS STAC collections (e.g. modis-aqua-myd09a1) emit it.
                    eo_common_name=band.get("eo:common_name") or band.get("common_name"),
                    eo_center_wavelength=band.get("eo:center_wavelength"),
                    eo_full_width_half_max=band.get("eo:full_width_half_max"),
                    gsd=band.get("gsd"),
                    raster_offset=band.get("raster:offset"),
                    raster_scale=band.get("raster:scale"),
                    data_type=band.get("data_type"),
                    nodata=band.get("nodata"),
                    unit=band.get("unit"),
                    classification_classes=band.get("classification:classes"),
                )

        if "summaries" in metadata:
            if "bands" in metadata["summaries"]:
                for band in metadata["summaries"]["bands"]:
                    self.register(
                        name=band["name"],
                        eo_common_name=band.get("eo:common_name"),
                        description=band.get("description"),
                        gsd=band.get("gsd"),
                        raster_offset=band.get("raster:offset"),
                        raster_scale=band.get("raster:scale"),
                        data_type=band.get("data_type"),
                        nodata=band.get("nodata"),
                        unit=band.get("unit"),
                    )
            elif "eo:bands" in metadata["summaries"]:
                for band in metadata["summaries"]["eo:bands"]:
                    self.register(
                        name=band["name"],
                        eo_common_name=band.get("common_name"),
                        description=band.get("description"),
                        gsd=band.get("gsd"),
                        data_type=band.get("data_type"),
                        nodata=band.get("nodata"),
                        unit=band.get("unit"),
                    )

        if "item_assets" in metadata:
            for asset_key, asset in metadata["item_assets"].items():
                if "bands" in asset:
                    for band in asset["bands"]:
                        self.register(
                            name=band["name"],
                            description=band.get("description"),
                            raster_scale=band.get("raster:scale") or asset.get("raster:scale"),
                            raster_offset=band.get("raster:offset") or asset.get("raster:offset"),
                            data_type=band.get("data_type") or asset.get("data_type"),
                            nodata=band.get("nodata") or asset.get("nodata"),
                            classification_classes=band.get("classification:classes"),
                        )

        if "cube:dimensions" in metadata:
            for _, dim in metadata["cube:dimensions"].items():
                if dim.get("type") == "bands":
                    for b in dim.get("values"):
                        self.register(name=b)

        # Set GSD from summaries (if not set already)
        if "summaries" in metadata and "gsd" in metadata["summaries"] and len(set(metadata["summaries"]["gsd"])) == 1:
            gsd = metadata["summaries"]["gsd"][0]
            for name in self.get_band_names():
                if self.get_by_name(name=name, auto_create=False).get("gsd") is None:
                    self.register(name=name, gsd=gsd)

        return self

    def get_band_metadata_list(self) -> BandMetadataList:
        return BandMetadataList(BandMetadata(**b) for b in self._collected_band_metadata)


def extract_band_metadata_list(metadata: dict) -> BandMetadataList:
    """Extract/guess band metadata from raw STAC collection metadata"""
    collector = _BandMetadataCollector()
    return collector.collect_from_stac_collection_metadata(metadata).get_band_metadata_list()


def apply_raster_scale_and_offset_to_band_metadata(bands: List[BandMetadata]) -> List[BandMetadata]:
    # adapter for legacy usage.
    return BandMetadataList(bands).apply_raster_scale_and_offset_to_band_metadata().as_list()


def dict_compare(d1: dict, d2: dict, name1: str = "left", name2: str = "right") -> List[str]:
    """
    Compare two dictionaries by serializing as JSON and doing a line-by-line diff
    """
    # TODO: move to more generic utility package
    s1 = json.dumps(d1, indent=2, sort_keys=True).splitlines()
    s2 = json.dumps(d2, indent=2, sort_keys=True).splitlines()

    diff = difflib.unified_diff(s1, s2, fromfile=name1, tofile=name2, lineterm="")
    return list(diff)


@dataclasses.dataclass(frozen=True)
class _BuildItem:
    collection_id: str
    build: Callable
    kwargs: dict
    labels: FrozenSet[str]

    def call(self):
        # Pass extra args if `build()` accepts them
        kwargs = copy.deepcopy(self.kwargs)
        for arg, value in {
            "collection_id": self.collection_id,
            "labels": self.labels,
        }.items():
            if function_has_argument(self.build, arg) or function_supports_kwargs(self.build):
                assert arg not in self.kwargs, f"{arg=} should not be in {kwargs=}"
                kwargs.update({arg: value})

        # Call the builder now
        metadata = self.build(**kwargs)
        if self.collection_id != metadata.get("id"):
            raise MetadataException(f"Generated {metadata.get('id')=} does not match {self.collection_id=}")

        return metadata



class CollectionMetadataBuilderRegistry:
    """
    Registry for "builder functions" that produce openEO collection metadata.

    Building metadata for a single collection can take a bit of time
    because of HTTP requests to external resources,
    which easily adds up for large catalogs of collections.
    This registry utility separates the definition of these builders from executing them,
    which allows for more flexibily:
    dry-run listings, building the metadata for just a subset of collections by label,
    parallelization, splitting the layercatalog in mulitple parts, customized builds per deploy target, ...
    """

    def __init__(self):
        self._builders: List[_BuildItem] = []
        self._stats = collections.defaultdict(int)

    def register(
        self,
        collection_id: CollectionId,
        builder: Callable,
        *,
        kwargs: Optional[dict] = None,
        label: Optional[str] = None,
        labels: Iterable[str] = (),
    ):
        """
        Register a metadata builder for given collection id,
        with optional kwargs to call it with
        """
        kwargs = kwargs or {}
        labels = frozenset([label] if label else []) | frozenset(labels)
        _log.debug(f"Registering {collection_id=} {builder=} with {kwargs=} and {labels=}")
        if forbidden_kwargs := {"collection_id", "labels"}.intersection(kwargs):
            raise MetadataException(f"Forbidden {forbidden_kwargs} in {kwargs=}")
        self._builders.append(_BuildItem(collection_id=collection_id, build=builder, kwargs=kwargs, labels=labels))
        self._stats["register"] += 1

    def register_multiple(self, builder: Callable, *, cases: List[tuple]):
        """
        Register multiple collection cases on the same builder.

        Usage example:

            registry.register_multiple(
                builder,
                cases=[
                    # At least a collection id should be specified:
                    ("COLLECTION123", ),
                    # Custom kwargs can be specified as second element
                    ("COLLECTION_FOO", {"biopar": "FOO"}),
                    # Labels are optional third element
                    ("COLLECTION_BAR", {"biopar": "BAR"}, ["dev"]),
                ]
            )
        """
        for case in cases:
            if not 1 <= len(case) <= 3:
                raise MetadataException(f"Case should have 1,2 or 3 elements, got {case=}")
            collection_id = case[0]
            kwargs = case[1] if len(case) >= 2 else {}
            labels = case[2] if len(case) >= 3 else []
            self.register(collection_id=collection_id, builder=builder, kwargs=kwargs, labels=labels)

    def decorator(
        self,
        collection_id: CollectionId,
        *,
        label: Optional[str] = None,
        labels: Iterable[str] = (),
        **kwargs,
    ):
        """
        Decorator to compactly register a builder function
        optionally with kwargs to use at build time.

        Suggested usage:

            openeo_collection = registry.decorator

            @openeo_collection("SENTINEL_FOO")
            def build_sentinel_foo() -> dict:
                ...

        """

        def wrapper(build: Callable):
            self.register(collection_id=collection_id, builder=build, label=label, labels=labels, kwargs=kwargs)
            self._stats["decorated"] += 1
            return build

        return wrapper

    def decorator_multiple(self, cases: Union[Dict[str, dict], List[tuple]]):
        """
        Decorator to compactly register a builder function
        for multiple cases

        Suggested usage:

            openeo_collections = registry.decorator_multiple

            @openeo_collections(
                [
                    ("SENTINEL_FOO", {"biopar": "FOO"}),
                    ("SENTINEL_BAR", {"biopar": "BAR"}),
                ]
            )
            def build_biopar(collection_id: str, biopar: str) -> dict:
                ....
        """
        def wrapper(build: Callable):
            nonlocal cases
            if isinstance(cases, dict):
                _log.warning("Deprecated dict usage in decorator_multiple")
                cases = list(cases.items())
            self.register_multiple(builder=build, cases=cases)
            return build

        return wrapper

    def get_builders(
        self,
        *,
        collection_id_filter: Optional[Callable[[CollectionId], bool]] = None,
        label_filter: Optional[Callable[[FrozenSet[str]], bool]] = None,
        check_duplicates: bool = True,
    ) -> List[_BuildItem]:
        """
        Get builders with optional filtering based on collection id or labels
        """
        builders: List[_BuildItem] = self._builders
        if collection_id_filter:
            builders = [b for b in builders if collection_id_filter(b.collection_id)]
        if label_filter:
            builders = [b for b in builders if label_filter(b.labels)]
        _log.info(f"Selected subset of {len(builders)} from {len(self._builders)} builders")

        if check_duplicates:
            cid_histogram = collections.Counter(b.collection_id for b in builders)
            duplicated = sorted(f"{cid} ({count})" for cid, count in cid_histogram.items() if count > 1)
            if duplicated:
                raise MetadataException("Selection with duplicate collections: " + ", ".join(duplicated))
        return builders

    def call_builders(
        self,
        *,
        collection_id_filter: Optional[Callable[[CollectionId], bool]] = None,
        label_filter: Optional[Callable[[FrozenSet[str]], bool]] = None,
        include_build_item: bool = False,
    ) -> Iterator[Union[CollectionMetadataDict, Tuple[CollectionMetadataDict, _BuildItem]]]:
        """
        Iterate through all or a subset of the builders and call them with their associated args/kwargs
        to produce metadata

        :param collection_id_filter: optional filter to select a subset based on collection id
        :param include_build_item: whether to include build item in return
        :return:
        """
        build_items = self.get_builders(collection_id_filter=collection_id_filter, label_filter=label_filter)
        for i, build_item in enumerate(build_items):
            _log.info(f"[{i+1}/{len(build_items)}] Building metadata for collection_id={build_item.collection_id!r}")
            metadata = build_item.call()
            self._stats["build call"] += 1

            if include_build_item:
                yield metadata, build_item
            else:
                yield metadata

    def get_stats(self) -> dict:
        return self._stats


class LayerCatalogManagerCliApp:
    """
    Generic command line app for layer catalog management
    """

    def __init__(
        self,
        *,
        registry: CollectionMetadataBuilderRegistry | None = None,
        on_unmanaged_collections: Literal["ignore", "report", "drop"] = "report",
    ):
        # TODO: eliminate deprecated usage of passing the registry at `__init__` time
        if registry:
            _log.warning(
                "Passing registry at LayerCatalogManagerCliApp.__init__() time is deprecated, pass to main() instead"
            )

        self._collection_metadata_builder_registry = registry
        self._on_unmanaged_collections = on_unmanaged_collections

    def main(
        self,
        argv: Optional[Iterable[str]] = None,
        registry: CollectionMetadataBuilderRegistry | None = None,
        do_logging_setup: bool = True,
    ) -> None:
        argument_parser = self.build_argument_parser()
        args = argument_parser.parse_args(argv)
        if do_logging_setup:
            self.setup_logging(args=args)

        with TimingLogger(title=f"LayerCatalogManagerCliApp.main: {args.subcommand}", logger=_log):
            registry = registry or self._collection_metadata_builder_registry
            assert registry is not None
            args.handler(args=args, registry=registry)

    def build_argument_parser(self) -> argparse.ArgumentParser:
        cli = argparse.ArgumentParser()
        # Generic cli args
        cli.add_argument("-v", "--verbose", action="store_true")
        # Subcommands
        subparsers = cli.add_subparsers(dest="subcommand", required=True)

        # Subcommand: generate
        parser_generate = subparsers.add_parser("generate", help="Generate layer catalog")
        parser_generate.set_defaults(handler=self.handle_generate)
        parser_generate.add_argument(
            "catalog_path",
            help="Layer catalog JSON file to load (if available) and to overwrite (unless a different output path is specified)",
        )
        parser_generate.add_argument(
            "--output",
            dest="output_catalog_path",
            default=None,
            help="Output layer catalog JSON file (to specify when to write to a different file than input)",
        )
        parser_generate.add_argument(
            "-k",
            dest="cid_substring",
            help="Only update collections with id matching this given substring.",
        )
        parser_generate.add_argument(
            "--label-partition",
            metavar="LABEL:PATH",
            action="append",
            default=[],
            help="Enable label based layer catalog partitioning: store collection metadata from builder with specified label in a different JSON file. Can be specified multiple times.",
        )

        # Subcommand: list
        parser_list = subparsers.add_parser("list", help="List managed openEO collection ids")
        parser_list.set_defaults(handler=self.handle_list)
        parser_list.add_argument(
            "-l", dest="show_extended", action="store_true", help="Show additional build info per collection"
        )

        # TODO other possible subcommands:
        #       health check (e.g. check for unmanaged collections, check for run-time enrichment, ...)

        return cli

    def setup_logging(self, args: argparse.Namespace) -> None:
        # TODO: option to disable/force rich logging?
        try:
            # Use fancy logging if `rich` is available in environment.
            import rich.console
            import rich.logging

            console = rich.console.Console(stderr=True)
            # Only do rich logging to an interactive terminal (not when piping to a file/grep/...)
            if console.is_terminal:
                log_handlers = [rich.logging.RichHandler(console=rich.console.Console(stderr=True))]
            else:
                log_handlers = None
        except ImportError:
            log_handlers = None
        logging.basicConfig(
            level=logging.DEBUG if args.verbose else logging.INFO,
            handlers=log_handlers,
        )

    def handle_generate(self, args: argparse.Namespace, *, registry: CollectionMetadataBuilderRegistry) -> List[Path]:

        partitions: Dict[Optional[str], Tuple[LayerCatalog, Path]] = {}
        # Base/default layer catalog partition (at key `None`)
        DEFAULT_KEY = None
        partitions[DEFAULT_KEY] = (
            LayerCatalog.from_json_file(path=args.catalog_path, allow_empty=True),
            Path(args.output_catalog_path or args.catalog_path),
        )

        # Optional label based partitions
        search_labels = []
        for label_partition in args.label_partition:
            label, output_path = label_partition.split(":")
            search_labels.append(label)
            partitions[label] = (
                LayerCatalog.from_json_file(path=output_path, allow_empty=True),
                Path(output_path),
            )

        # Build collection_id filter
        if cid_substring := args.cid_substring:
            collection_id_filter = lambda cid: cid_substring in cid
        else:
            collection_id_filter = None

        for metadata, build_item in registry.call_builders(
            collection_id_filter=collection_id_filter,
            include_build_item=True,
        ):
            # Find layer catalog partition by label: pick first match, and fallback to `None`
            partition_key = ([l for l in search_labels if l in build_item.labels] + [DEFAULT_KEY])[0]
            layer_catalog = partitions.get(partition_key)[0]
            layer_catalog.set_collection_metadata(metadata=metadata)

        _log.info(f"{registry.get_stats()=}")

        for layer_catalog, output_path in partitions.values():
            self.handle_unmanaged_collections(
                layer_catalog=layer_catalog,
                prevent_drop=f"active collection filter: {cid_substring=}" if cid_substring else None,
            )

            layer_catalog.write_json_file(output_path)
            self.postprocess_generated_layer_catalog(layer_catalog=layer_catalog, output_path=output_path)

        return [p for _, p in partitions.values()]

    def handle_unmanaged_collections(self, layer_catalog: LayerCatalog, *, prevent_drop: None | str):
        """
        Handle "unmanaged" collections (collections that were originally in the loaded catalog file, but not regenerated by the builders)
        Possibly manipulates layer catalog in-place.
        """
        if self._on_unmanaged_collections == "ignore":
            pass
        elif self._on_unmanaged_collections == "report":
            unmanaged_collection_ids = layer_catalog.get_unmanaged_collection_ids()
            _log.log(
                level=logging.WARNING if unmanaged_collection_ids else logging.INFO,
                msg=f"{len(unmanaged_collection_ids)} Unmanaged collections: {sorted(unmanaged_collection_ids)}",
            )
        elif self._on_unmanaged_collections == "drop":
            unmanaged_collection_ids = layer_catalog.get_unmanaged_collection_ids()
            if unmanaged_collection_ids:
                if prevent_drop:
                    _log.warning(
                        f"Not dropping {len(unmanaged_collection_ids)} unmanaged collections because: {prevent_drop}"
                    )
                else:
                    layer_catalog.drop_unmanaged_collections()
        else:
            raise ValueError(f"Unknown {self._on_unmanaged_collections=}")

    def postprocess_generated_layer_catalog(self, layer_catalog: LayerCatalog, *, output_path: Path) -> None:
        # Some basic stats
        _log.info(f"{layer_catalog.get_stats()=}")

    def handle_list(self, args: argparse.Namespace, *, registry: CollectionMetadataBuilderRegistry) -> None:
        # TODO: add collection counter
        # TODO: (option to) render in Markdown format
        for item in sorted(
            registry.get_builders(),
            key=lambda item: item.collection_id,
        ):
            if args.show_extended:
                print(item.collection_id, f"labels={sorted(item.labels)}", f"kwargs={item.kwargs}")
            else:
                print(item.collection_id)


def normalize_openeo_collection_id(collection_id: str) -> str:
    """
    Normalize a generic name or id (e.g. STAC collection id)
    to the openEO collection id format settled on in openeo-geopyspark-driver deployments
    (uppercase with underscores).
    """
    normalized = collection_id.strip().upper().replace("-", "_")
    normalized = re.sub(r"[^A-Z0-9_]+", "_", normalized)
    return normalized


def guess_x_and_y_dimensions_from_items(collection_url: str) -> Tuple[dict, dict]:
    """
    Guess x and y cube:dimension snippet from given STAC url
    (by inspecting a naive batch of items at '{collection_url}/items'
    """
    try:
        resp = requests_with_retry().get(f"{collection_url}/items")
        resp.raise_for_status()
        items = resp.json().get("features", [])

        projection_metadata = [
            ProjectionMetadata.from_asset(asset=a, item=item)
            for item in (pystac.Item.from_dict(i) for i in items)
            for a in item.assets.values()
            if is_band_asset(a)
        ]
        proj_codes = set(m.code for m in projection_metadata if m.code)
        assert len(proj_codes) > 0, "Expecting at least one proj:code in the STAC items"

        if proj_codes == {"EPSG:4326"}:
            # TODO: get extent from collection metadata?
            # TODO: get step/resolution too?
            x_dim = {"type": "spatial", "axis": "x", "reference_system": 4326}
            y_dim = {"type": "spatial", "axis": "y", "reference_system": 4326}
            if resolutions := set(m.resolution() for m in projection_metadata if m.resolution()):
                # For simplicity, just take the finest resolution.
                # TODO need for more advanced logic, e.g. most common, or smallest common divisor?
                x_dim["step"], y_dim["step"] = min(resolutions)
            return x_dim, y_dim
        elif all(is_utm_epsg_code(m.epsg) for m in projection_metadata):
            x_dim = {"type": "spatial", "axis": "x", "reference_system": CRS_AUTO_42001}
            y_dim = {"type": "spatial", "axis": "y", "reference_system": CRS_AUTO_42001}
            if resolutions := set(m.resolution() for m in projection_metadata if m.resolution()):
                # For simplicity, just take the finest resolution.
                # TODO need for more advanced logic, e.g. most common, or smallest common divisor?
                x_dim["step"], y_dim["step"] = min(resolutions)
            else:
                _log.warning(f"Unhandled case of multiple asset resolutions: {resolutions=}")
            return x_dim, y_dim
        else:
            _log.warning(f"Unhandled case of projection combinations: {proj_codes=}")
    except Exception as e:
        _log.warning(f"Failed to guess x/y-dimensions from {collection_url=}: {e=}")

    return (
        # Basic (but valid) fallback
        {"type": "spatial", "axis": "x"},
        {"type": "spatial", "axis": "y"},
    )
