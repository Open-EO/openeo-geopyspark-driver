import math

from openeo_driver.util.geometry import BoundingBox


def is_utm_epsg_code(epsg: int) -> bool:
    """Is given EPSG code a UTM CRS?"""
    return isinstance(epsg, int) and ((32601 <= epsg <= 32660) or (32701 <= epsg <= 32760))


def spans_multiple_utm_zones(bbox: BoundingBox) -> bool:
    """Does the given bounding box cross a 6-degree UTM zone boundary or the equator?"""
    wgs84 = bbox.reproject("EPSG:4326")
    west_zone = math.floor((wgs84.west + 180.0) / 6.0)
    east_zone = math.floor((wgs84.east + 180.0) / 6.0)
    crosses_equator = wgs84.south < 0.0 < wgs84.north
    return west_zone != east_zone or crosses_equator
