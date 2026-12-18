"""
Writing a single Zarr output shard by shard, see ``openeogeotrellis.sharding``.
"""

import uuid
from pathlib import Path
from typing import Dict, Sequence, Union

from openeogeotrellis.geopysparkdatacube import GeopysparkDataCube
from openeogeotrellis.job_results.items import SaveResultFormatOptions
from openeogeotrellis.sharding import ShardedSaveResult
from openeogeotrellis.utils import get_jvm


class ShardedZarrSaveResult(ShardedSaveResult):
    """
    A single Zarr v3 output, computed shard by shard.

    Initialised on the driver (direct mode when the global time axis is known up front, or staged mode
    when the global time axis is assembled across shards at ``finalizeZarr``), so all shards run in parallel.
    """

    def _zarr_file(self, directory: Union[str, Path], format_opts: SaveResultFormatOptions) -> str:
        return GeopysparkDataCube.zarr_path(str(directory), format_opts.filename_prefix)

    def _init_output(
        self,
        directory: Union[str, Path],
        format_opts: SaveResultFormatOptions,
        plan,
    ):
        zarr_file = self._zarr_file(directory, format_opts)
        return self.cube.init_zarr_sharded(zarr_file, plan, format_opts=format_opts)

    def _abort_output(
        self,
        directory: Union[str, Path],
        format_opts: SaveResultFormatOptions,
        init_result,
    ) -> None:
        zarr_file = self._zarr_file(directory, format_opts)
        get_jvm().org.openeo.geotrellis.zarr.ZarrWriter.abortZarr(zarr_file)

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

    def _finalize(
        self,
        directory: Union[str, Path],
        format_opts: SaveResultFormatOptions,
        leader,
        shard_results: Sequence = (),
    ) -> Dict[str, dict]:
        zarr_file = self._zarr_file(directory, format_opts)
        jvm = get_jvm()
        java_results = jvm.java.util.ArrayList()
        for r in shard_results:
            java_results.add(r)
        jvm.org.openeo.geotrellis.zarr.ZarrWriter.finalizeZarr(zarr_file, leader, java_results)

        # TODO: add the bbox and temporal extent that the item of an unsharded write has
        #   (needs the JVM to describe the whole output)
        assets = GeopysparkDataCube.zarr_assets(str(directory), zarr_file, to_zip=format_opts.to_zip)
        item_id = str(uuid.uuid4())
        return {item_id: {"id": item_id, "assets": assets}}
