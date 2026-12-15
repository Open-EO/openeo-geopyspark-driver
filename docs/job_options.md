# Tweak batch jobs with `job_options`

The Geotrellis openEO back-end supports passing additional options at job creation time to tweak batch jobs:

```python
connection.create_job(process_graph, additional={
    "driver-memory": "8G",
    "driver-memoryOverhead": "2G"
})
```

```python
data_cube.create_job(job_options={
    "sentinel-hub": {
        "client-alias": "vito",
        "input": "sync"
    }
})
```

### Log level

To reduce:
* the amount of irrelevant logs for users to wade through,
* the amount of storage for these logs on disk,

the openEO API spec provides a `log_level` to set at job creation time,
for example with `create_job()` or `execute_batch()`:

```python
cube.create_job(
    log_level="warning",
)
```

(Note that, originally, this log level could also be set through a "logging-threshold" job option,
but that usage pattern is deprecated in favor of the standardized way mentioned above)

This log level effectively prevents log entries with a lower level (in this case: "debug" and "info") from being written to the logs.

It accepts the log levels as defined in the OpenEO API: "debug", "info", "warning" and "error" and defaults to "info".

Note: logs originating from ```openeo.udf.debug.inspect``` are unaffected by this threshold; regardless of their log
level, be it "debug", "info", "warning" or "error", they will always be written to the logs.

### Allow empty data cubes

Setting the "allow_empty_cubes" flag (defaults to: `false`) enables working with empty data cubes
where this otherwise would raise an error. It is applied to all collections within this job.

```python
job_options={
    "allow_empty_cubes": True
}
```

### Sharded output (experimental)

With `sharding` (defaults to `false`), a batch job that exports a single data cube (currently only in Zarr format)
is computed in parts ("shards") instead of in one go: every shard (a spatial block of pixels matching a Zarr v3 shard)
is computed and written by its own Spark job, with at most `shard-parallelism` (backend default 2, maximum 8) shards
in flight at the same time (further paced by active Spark task backlog when cluster executor limits are configured).
Failed shard Spark jobs are retried in-driver up to `shard-retries` times (backend default 2, maximum 5) before failing the batch job (no partial results are emitted on permanent failure).
An optional `shard-timeout-seconds` active-execution timeout cancels runaway shard attempts (measured from shard start, not queue time) and retries them up to `shard-retries`.
The result is the same as without sharding, only the work is split up.

The size of a shard uses the `shard_size` format option of Zarr `save_result` (a mapping per dimension, e.g.
`{"t": 1, "x": 4096, "y": 4096}`; backend spatial default 4096 pixels). Spatial shard sizes must be multiples of
the tile size (and of `chunk_size` if specified).

```python
cube.save_result(format="Zarr", options={"shard_size": {"x": 4096, "y": 4096}})
job_options={
    "sharding": True,
    "shard-parallelism": 2,
    "shard-retries": 2,
}
```

Sharding is used when the process graph has exactly one `save_result` with format `zarr`,
only consists of the processes that are known to be safe to compute per spatial block
(`load_collection`, `filter_*`, `apply`, `apply_dimension` and `reduce_dimension` over a non-spatial dimension, `ndvi`, ...)
and has a known spatial extent. In all other cases, and also when the output fits in a single shard,
when the shard size is not a multiple of the chunk size, when the output is not aligned with the chunk grid
(e.g. a `filter_bbox` that does not follow the chunks), or when the Zarr is written to the S3 job bucket,
the job silently falls back to the normal, unsharded path.
The chunk size follows from the size of the extent (usually 256, 512 or 1024 pixels), the default shard size fits all of these.
Processes that need neighbouring pixels (`apply_kernel`, `resample_spatial`, ...) or geometries
(`filter_spatial`, `aggregate_spatial`, ...) are not supported yet.

Limitations:
- Any failing shard fails the whole job, there is no resume.
- The first shard with data is computed alone, because it creates the metadata of the Zarr store
  that the other shards are checked against. The time axis (and the metadata derived from it) is taken from that shard.
- Shards without data are skipped, so no chunks are written for them, just like in the unsharded path.
