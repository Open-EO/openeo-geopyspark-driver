"""
Writing a single Zarr output shard by shard, see ``openeogeotrellis.sharding``.
"""

import logging
import time
import uuid
from pathlib import Path
from typing import Dict, Union

from openeo_driver.errors import OpenEOApiException

from openeogeotrellis.geopysparkdatacube import GeopysparkDataCube
from openeogeotrellis.job_results.items import SaveResultFormatOptions
from openeogeotrellis.sharding import ShardedSaveResult
from openeogeotrellis.utils import get_jvm

_log = logging.getLogger(__name__)


class ShardedZarrSaveResult(ShardedSaveResult):
    """
    A single Zarr output, computed shard by shard.

    The first shard with data creates the structure of the store. The others only add chunks to it, in parallel.
    """

    def _write_shards(self, directory: Union[str, Path], format_opts: SaveResultFormatOptions, plan) -> Dict[str, dict]:
        cube: GeopysparkDataCube = self.cube
        zarr_file = cube.zarr_path(str(directory), format_opts.filename_prefix)
        shards = [plan.shards().get(i) for i in range(plan.shardCount())]
        start = time.time()

        def write(reference):
            return lambda shard_cube, shard_info: shard_cube.save_zarr_shard(
                zarr_file, plan, shard_info, reference=reference
            )

        leader = None
        position = 0
        while leader is None and position < len(shards):
            shard_result = self._compute_shards(plan, [shards[position]], write(None), parallelism=1)[0]
            position += 1
            if shard_result.metadataWritten():
                leader = shard_result
        if leader is None:
            raise OpenEOApiException(
                status_code=400, code="NoDataAvailable", message="save_result zarr: the output has no data"
            )

        followers = self._compute_shards(plan, shards[position:], write(leader), parallelism=self._parallelism)
        chunks = leader.chunksWritten() + sum(f.chunksWritten() for f in followers)

        get_jvm().org.openeo.geotrellis.zarr.ZarrWriter.finalizeZarr(zarr_file, leader)
        _log.info(f"save_result zarr: {len(shards)} shards, {chunks} chunks written in {time.time() - start:.1f}s")

        # TODO: add the bbox and temporal extent that the item of an unsharded write has
        #   (needs the JVM to describe the whole output)
        assets = cube.zarr_assets(str(directory), zarr_file, to_zip=format_opts.to_zip)
        item_id = str(uuid.uuid4())
        return {item_id: {"id": item_id, "assets": assets}}
