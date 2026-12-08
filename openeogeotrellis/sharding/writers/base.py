import abc
from typing import Dict, Optional, Type

from openeo_driver.save_result import SaveResult

from openeogeotrellis.job_results.items import SaveResultFormatOptions


class ShardWriter(abc.ABC):
    """
    Writes the output of one ``save_result`` shard by shard, so the output equals the one of a normal (unsharded) save.

    One instance per output and per run. It is used in this order:
    ``grid_requirement`` (to plan), ``prepare`` (once), ``write_shard`` (once per shard: one by one as long as
    ``needs_initialising_shard``, in parallel after that) and ``finalize`` (once, after all shards are written).
    The output is completed by the normal ``write_assets`` of the result, so paths, metadata, STAC items, zipping, ...
    are the same as for an unsharded save.

    Writing a shard again has to be harmless, so a shard can be retried.

    :raises ShardingNotPossible: from the constructor or ``prepare``, if this output can not be written shard by shard;
        the job is computed the normal way then.
    """

    def __init__(self, result: SaveResult, directory: str, format_options: SaveResultFormatOptions):
        self.result = result
        self.directory = directory
        self.format_options = format_options

    @property
    def grid_requirement(self) -> int:
        """
        The width and height in pixels of the unit a shard has to consist of (on top of whole tiles), e.g. a storage block
        that holds more than one tile. Shard sizes are rounded up to a multiple of it.
        """
        return 1

    @abc.abstractmethod
    def prepare(self, plan) -> None:
        """Prepare to write shards of the JVM ``ShardPlan``. Nothing is computed yet."""

    @property
    def needs_initialising_shard(self) -> bool:
        """
        Whether the next shard has to be written on its own, before any other shard, e.g. because the first shard with
        data creates the structure of the output.
        """
        return False

    @abc.abstractmethod
    def write_shard(self, cube, java_shard) -> int:
        """
        Compute and write one shard of the output.

        :param cube: the ``GeopysparkDataCube`` that this output is saved from, evaluated for the shard only
        :param java_shard: the JVM ``Shard`` of the plan
        :return: the number of units (tiles, chunks, ...) that were written, for logging
        """

    @abc.abstractmethod
    def finalize(self) -> None:
        """
        Called once all shards are written: make the ``write_assets`` of ``result`` complete the written output
        instead of computing it again.
        """


_WRITERS: Dict[str, Type[ShardWriter]] = {}


def register_shard_writer(format: str):
    """Class decorator that registers a ``ShardWriter`` for an output format."""

    def register(cls: Type[ShardWriter]) -> Type[ShardWriter]:
        _WRITERS[format.lower()] = cls
        return cls

    return register


def shard_writer_for(format: str) -> Optional[Type[ShardWriter]]:
    return _WRITERS.get(format.lower()) if isinstance(format, str) else None


def shardable_formats():
    return set(_WRITERS)
