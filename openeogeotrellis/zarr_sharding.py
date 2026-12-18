"""
Writing a single Zarr output shard by shard, see ``openeogeotrellis.sharding``.
"""

import shutil
from pathlib import Path
from typing import Dict, Sequence, Union

from openeogeotrellis.geopysparkdatacube import GeopysparkDataCube, s3_job_bucket_path, writes_to_job_bucket
from openeogeotrellis.job_results import items as job_items
from openeogeotrellis.job_results.items import SaveResultFormatOptions
from openeogeotrellis.sharding import ShardedSaveResult
from openeogeotrellis.utils import get_jvm


class ShardedZarrSaveResult(ShardedSaveResult):
    """
    A single Zarr v3 output, computed shard by shard.

    Initialised on the driver (direct mode when the global time axis is known up front, or staged mode
    when the global time axis is assembled across shards at ``finalizeZarr``), so all shards run in parallel.
    """

    def _supports_job_bucket(self, format_opts: SaveResultFormatOptions) -> bool:
        return not format_opts.to_zip

    def _zarr_file(self, directory: Union[str, Path], format_opts: SaveResultFormatOptions) -> str:
        save_filename = str(directory)
        if format_opts.batch_mode and writes_to_job_bucket(self.options):
            save_filename = s3_job_bucket_path(save_filename, self.options)
        filename_prefix = format_opts.filename_prefix
        if filename_prefix is None and format_opts.prefix_filename_with_node_id:
            hints = self.get_save_result_hints()
            if hints and hints.node_id:
                filename_prefix = f"openEO_{hints.node_id}"
        return GeopysparkDataCube.zarr_path(save_filename, filename_prefix)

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
        java_item = jvm.org.openeo.geotrellis.zarr.ZarrWriter.finalizeZarr(zarr_file, leader, java_results)
        items = job_items.items_from_java([java_item])
        if format_opts.to_zip:
            shutil.make_archive(zarr_file, "zip", zarr_file)
            href = zarr_file + ".zip"
            for item in items.values():
                for asset in item["assets"].values():
                    asset.update(href=href, type="application/zip")
        return items
