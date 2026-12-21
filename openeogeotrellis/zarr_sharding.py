"""
Writing a single Zarr output shard by shard, see ``openeogeotrellis.sharding``.
"""

from pathlib import Path
from typing import Dict, Union

from openeogeotrellis.config import get_backend_config
from openeogeotrellis.geopysparkdatacube import GeopysparkDataCube, writes_to_job_bucket
from openeogeotrellis.job_results.items import SaveResultFormatOptions
from openeogeotrellis.sharding import ShardedSaveResult
from openeogeotrellis.utils import get_jvm


class ShardedZarrSaveResult(ShardedSaveResult):
    """
    A single Zarr output, computed shard by shard.

    The first shard with data creates the structure of the store. The others only add chunks to it, in parallel.
    """

    def _supports_job_bucket(self, format_opts: SaveResultFormatOptions) -> bool:
        return not format_opts.to_zip

    def _zarr_file(self, directory: Union[str, Path], format_opts: SaveResultFormatOptions) -> str:
        target = str(directory)
        if format_opts.batch_mode and writes_to_job_bucket(self.options) and not format_opts.to_zip:
            bucket = self.options.get("s3_bucket") or str(get_backend_config().s3_bucket_name)
            target = f"s3://{bucket}/{target.lstrip('/')}"
        return GeopysparkDataCube.zarr_path(target, format_opts.filename_prefix)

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
        item_id = format_opts.filename_prefix or Path(zarr_file).name
        return {item_id: {"id": item_id, "assets": assets}}
