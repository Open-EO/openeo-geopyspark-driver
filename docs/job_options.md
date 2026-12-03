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

### Sharded Zarr output (experimental)

With `zarr-sharding` (defaults to `false`), a batch job that exports a single Zarr data cube
is computed in parts ("shards") instead of in one go: every shard (a square block of pixels) is computed and written
by its own Spark job, with at most `zarr-shard-parallelism` (backend default 2, maximum 8) shards in flight at the same time.
The result is the same as without sharding, only the work is split up.

The size of a shard is a format option of `save_result`: `shard_size`, in pixels (backend default 2048).
It has to be a multiple of the chunk size.

```python
cube.save_result(format="Zarr", options={"shard_size": 2048})
job_options={
    "zarr-sharding": True,
    "zarr-shard-parallelism": 2,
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

### Run with `openeogeotrellis` code from GitHub (development)

With `openeo-geopyspark-driver-code-ref`, a batch job runs with the `openeogeotrellis` code of a pull request, branch or commit
of [openeo-geopyspark-driver](https://github.com/Open-EO/openeo-geopyspark-driver)
instead of the code installed in the container image, e.g. to try out a pull request on a development cluster
without building a new image (the Python counterpart of `openeo-jar-path`).

```python
job_options={
    "openeo-geopyspark-driver-code-ref": "https://github.com/Open-EO/openeo-geopyspark-driver/pull/1234",
    # or ".../tree/<branch>" or ".../commit/<sha>"
}
```

This job option is not public and has to be enabled on the back-end with the backend config `allow_openeo_geopyspark_driver_code_ref`
(intended for development/staging deployments only, as it runs code that has not been reviewed).

When the job is started, the reference is resolved to a commit (logged as "Using openeogeotrellis code of ... (commit ...)"):
only pull requests from branches of the repository itself (no forks), branches, and commits of the `master` branch are accepted.
The `openeogeotrellis` package of that commit is passed to Spark as a "py-file" (zip),
which takes precedence over the installed package on the driver and the executors.
On Kubernetes, the zip is stored in the job directory of the (S3) job storage and passed through a presigned URL in `spec.deps.pyFiles`,
on YARN it is stored in the job directory and passed with `--py-files`.

Limitations:
- Only the batch job code is replaced: the web app (which starts the job), including the Kubernetes/YARN submit templates, keeps using the installed code.
- Changes to the dependencies (`setup.py`) and the Scala code are not included. Combine with `openeo-jar-path` for the latter.
- Resolving the reference uses the (unauthenticated) GitHub API, which is rate limited (60 requests per hour).
