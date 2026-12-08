"""
Computing the output of a batch job shard by shard (opt-in, job option ``sharding``).

The process graph is evaluated once per shard, with the loading of the data restricted to the area of that shard,
so every shard is a separate, much smaller Spark job. At most ``shard-parallelism`` of them run at the same time.
All shards use the tile grid of the unsharded output, so a ``ShardWriter`` can write them into the same output.

Whenever a job can not be sharded safely, it is computed the normal way and the reason is logged.
"""
