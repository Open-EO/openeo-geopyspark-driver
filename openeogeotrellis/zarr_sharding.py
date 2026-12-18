"""
Writing a single Zarr output shard by shard, see ``openeogeotrellis.sharding``.
"""

import uuid
from pathlib import Path
from typing import Dict, Union

from openeogeotrellis.geopysparkdatacube import GeopysparkDataCube
from openeogeotrellis.job_results.items import SaveResultFormatOptions
from openeogeotrellis.sharding import ShardedSaveResult
from openeogeotrellis.utils import get_jvm


class ShardedZarrSaveResult(ShardedSaveResult):
    """
    A single Zarr output, computed shard by shard.

    The first shard with data creates the structure of the store. The others only add chunks to it, in parallel.
    """

    def _zarr_file(self, directory: Union[str, Path], format_opts: SaveResultFormatOptions) -> str:
        return GeopysparkDataCube.zarr_path(str(directory), format_opts.filename_prefix)

    def _write_shard(
        self,
        shard_cube: GeopysparkDataCube,
        directory: Union[str, Path],
        format_opts: SaveResultFormatOptions,
        plan,
        shard_info,
        *,
        reference,
    ):
        zarr_file = self._zarr_file(directory, format_opts)
        return shard_cube.save_zarr_shard(zarr_file, plan, shard_info, reference=reference, format_opts=format_opts)

    def _finalize(self, directory: Union[str, Path], format_opts: SaveResultFormatOptions, leader) -> Dict[str, dict]:
        zarr_file = self._zarr_file(directory, format_opts)
        get_jvm().org.openeo.geotrellis.zarr.ZarrWriter.finalizeZarr(zarr_file, leader)

        # TODO: add the bbox and temporal extent that the item of an unsharded write has
        #   (needs the JVM to describe the whole output)
        assets = GeopysparkDataCube.zarr_assets(str(directory), zarr_file, to_zip=format_opts.to_zip)
        item_id = str(uuid.uuid4())
        return {item_id: {"id": item_id, "assets": assets}}
