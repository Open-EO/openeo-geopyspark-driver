import dataclasses
from typing import List, Optional, Tuple

from openeo_driver.backend import LoadParameters
from openeo_driver.errors import OpenEOApiException

from openeogeotrellis.utils import get_jvm


class ShardingNotPossible(OpenEOApiException):
    """The job can not be computed shard by shard; it has to be computed the normal way."""

    status_code = 400
    code = "ShardingNotPossible"

    def __init__(self, reason: str):
        super().__init__(message=f"Computing the output shard by shard is not possible: {reason}")
        self.reason = reason


@dataclasses.dataclass(frozen=True)
class Shard:
    """
    The part of the output that a process graph evaluation (see ``EVAL_ENV_KEY.SHARD``) is restricted to.
    Without a bounding box, the evaluation is not restricted, but it does use the tile grid that all shards share.
    """

    index: int = 0
    count: int = 1
    bbox: Optional[Tuple[float, float, float, float]] = None  # west, south, east, north
    epsg: Optional[int] = None  # CRS of the bounding box

    @classmethod
    def whole_output(cls) -> "Shard":
        return cls()

    def restrict_load_params(self, load_params: LoadParameters) -> LoadParameters:
        if self.bbox is None:
            return load_params
        west, south, east, north = self.bbox
        restricted = load_params.copy()
        restricted.spatial_extent = {
            "west": west,
            "south": south,
            "east": east,
            "north": north,
            "crs": f"EPSG:{self.epsg}",
        }
        return restricted


def plan_shards(cube, *, shard_size: int, grid_requirement: int = 1, strict_cropping: bool = True):
    """
    Divide the output of a save of this ``GeopysparkDataCube`` in square shards, see ``ShardPlanner.plan``.
    This does not compute any data.

    :param shard_size: the size of a shard in pixels, which is rounded up to a multiple of the tile size and of
        ``grid_requirement``
    :return: the JVM ``ShardPlan``
    """
    layer = cube.get_max_level()
    _, crop_extent = cube._crop_bounds_and_extent(layer, strict_cropping)
    return get_jvm().org.openeo.geotrellis.sharding.ShardPlanner.plan(
        layer.srdd.rdd().metadata(), crop_extent, shard_size, grid_requirement
    )


def shards_of(plan) -> List[Tuple[Shard, object]]:
    """The shards of a JVM ``ShardPlan``, both as a ``Shard`` and as the JVM ``Shard``."""
    count = plan.shardCount()
    shards = []
    for i in range(count):
        java_shard = plan.shards().get(i)
        shard = Shard(
            index=java_shard.index(),
            count=count,
            bbox=(java_shard.xmin(), java_shard.ymin(), java_shard.xmax(), java_shard.ymax()),
            epsg=plan.epsg(),
        )
        shards.append((shard, java_shard))
    return shards
