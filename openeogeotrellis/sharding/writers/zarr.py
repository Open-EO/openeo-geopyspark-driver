from openeo_driver.errors import OpenEOApiException
from openeo_driver.save_result import SaveResult

from openeogeotrellis.geopysparkdatacube import ZARR_STORE_WRITER_OPTION, GeopysparkDataCube, writes_to_job_bucket
from openeogeotrellis.job_results.items import SaveResultFormatOptions
from openeogeotrellis.sharding.plan import ShardingNotPossible
from openeogeotrellis.sharding.writers.base import ShardWriter, register_shard_writer
from openeogeotrellis.utils import get_jvm


@register_shard_writer("zarr")
class ZarrShardWriter(ShardWriter):
    """
    Writes every shard as a region of a single Zarr store (see ``ZarrWriter.writeRegion``).
    The first shard with data creates the store and determines its time axis.
    The normal ``write_assets`` of the result completes the store (see ``ZARR_STORE_WRITER_OPTION``).
    """

    def __init__(self, result: SaveResult, directory: str, format_options: SaveResultFormatOptions):
        super().__init__(result, directory, format_options)
        if not format_options.batch_mode:
            raise ShardingNotPossible("only batch jobs can be computed shard by shard")
        if writes_to_job_bucket(result.options):
            raise ShardingNotPossible("writing to the S3 job bucket is not supported")
        self._plan = None
        self._zarr_file = None
        self._zarr_options = None
        self._reference = None

    def prepare(self, plan) -> None:
        cube: GeopysparkDataCube = self.result.cube
        self._plan = plan
        self._zarr_file = cube.zarr_path(self.directory, self.format_options.filename_prefix)
        self._zarr_options = cube._zarr_options()

    @property
    def needs_initialising_shard(self) -> bool:
        return self._reference is None

    def write_shard(self, cube: GeopysparkDataCube, java_shard) -> int:
        region = cube.write_zarr_region(
            self._zarr_file, self._zarr_options, self._plan.grid(), java_shard.tileBounds(), reference=self._reference
        )
        if self._reference is None and region.initialisedStore():
            self._reference = region
        return region.chunksWritten()

    def finalize(self) -> None:
        self.result.options[ZARR_STORE_WRITER_OPTION] = self._complete_store

    def _complete_store(self, path: str, zarr_options):
        """Called by ``write_assets`` instead of computing the cube: completes the store that the shards wrote."""
        if path != self._zarr_file:
            raise RuntimeError(f"The shards were written to {self._zarr_file}, not to {path}")
        if self._reference is None:
            raise OpenEOApiException(
                status_code=400, code="NoDataAvailable", message="save_result zarr: the output has no data"
            )
        return get_jvm().org.openeo.geotrellis.zarr.ZarrWriter.finalizeZarr(
            path, self._plan.grid(), self._reference, zarr_options
        )
