# `aggregate_spatial` output options

The JVM computes the `aggregate_spatial` statistics and hands them to the Python driver.
Three backend config options (`GpsBackendConfig`) control how
([openeo-geotrellis-extensions#671](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/671)):

| option                                  | values                           | default | effect                                                                                                                                 |
|-----------------------------------------|----------------------------------|---------|----------------------------------------------------------------------------------------------------------------------------------------|
| `aggregate_spatial_output_format`       | `csv`, `parquet`                 | `csv`   | file format of the intermediate result                                                                                                 |
| `aggregate_spatial_output_filesystem`   | `file`, `distributed`            | `file`  | `file`: directory on a volume shared by driver and executors (PVC), `distributed`: below `aggregate_spatial_distributed_output_root` (e.g. `s3a://...`) on the Spark filesystem, no shared volume needed |
| `aggregate_spatial_in_memory_max_polygons` | integer (0 disables)          | `0`     | up to this number of polygons, the result is collected in the driver memory: no files at all                                           |

## Measurements

Local Spark (`local[2]`, executors share the JVM heap of the driver), 2 bands, 3 dates, 2048x2048 pixel cube,
`mean` reducer, all variants return the same result.
Seconds for the aggregation plus the conversion to the final Python result:

| cube     | polygons | csv/file | parquet/file | csv/distributed | parquet/distributed | in-memory |
|----------|---------:|---------:|-------------:|----------------:|--------------------:|----------:|
| temporal |     1000 |      3.6 |          3.7 |             3.3 |                 3.2 |       3.4 |
| temporal |    10000 |      6.3 |          6.1 |             6.1 |                 6.1 |       8.5 |
| temporal |    50000 |     23.4 |         23.5 |            23.3 |                23.0 |      36.0 |
| spatial  |     1000 |      1.3 |          1.4 |             1.4 |                 1.3 |       1.3 |
| spatial  |    10000 |      7.9 |          7.7 |             7.8 |                 7.8 |       7.6 |
| spatial  |    50000 |     37.1 |         37.6 |            37.1 |                36.7 |      36.8 |

Peak Python allocations while handling the result (temporal, 50000 polygons): 27 MB for CSV, 23 MB for Parquet, 107 MB in memory (with `spark.sql.execution.arrow.pyspark.enabled=false`, the default on Spark 4.0).

With Arrow enabled (`spark.sql.execution.arrow.pyspark.enabled=true`, the default from Spark 4.2 onwards, requires `pyarrow`), the `toPandas` overhead disappears: on the same 50000-polygon temporal benchmark (PySpark 4.2.0), `in-memory` takes 24.1 s and 26.3 MB Python peak (matching CSV at 24.3 s / 26.9 MB and Parquet at 24.4 s / 23.4 MB; at 10000 polygons: 6.9 s / 5.3 MB).

Take-aways:

- Runtime is dominated by the aggregation itself. CSV and Parquet are equally fast, Parquet files are about 4.5x smaller
  (10000 polygons x 3 dates: 0.4 MB instead of 1.9 MB), which helps for `distributed` output on object storage.
- Without Arrow (`spark.sql.execution.arrow.pyspark.enabled=false`), in-memory is as fast as the file variants up to about 1000 polygons;
  beyond that, collecting through `toPandas` is slower (+35% at 10000, +50% at 50000 polygons for a temporal cube) and needs 4x more driver (Python) memory.
  Enabling `spark.sql.execution.arrow.pyspark.enabled=true` removes both the runtime and Python-memory penalty.
- These numbers do not include the cost of the shared volume (PVC mount) or S3 round trips,
  which is what the file-less variants avoid. That has to be measured on the actual deployment.

## Recommendations

- Deployments with a shared volume or where it is a problem to have one (Kubernetes):
  `aggregate_spatial_in_memory_max_polygons` around 1000 (or higher once validated on the cluster), so small requests do not touch the volume.
  On Spark < 4.2, set `spark.sql.execution.arrow.pyspark.enabled=true` so `toPandas` uses Arrow instead of pickle.
- Larger requests (up to the 10000+ polygons the file output was made for):
  `aggregate_spatial_output_format="parquet"`, and `aggregate_spatial_output_filesystem="distributed"` where no shared volume is available.
- Keep the defaults (`csv`, `file`, in-memory disabled) where nothing is known yet: they are the behaviour from before these options.

## Logging

The batch job log4j configuration must not log `org.apache.parquet` at `debug` level (`scripts/batch_job_log4j2.xml` sets it to `warn`):
the Parquet writer logs every column of every row, which made writing Parquet 5x slower
(and the log gigabytes large) when the log level of the job is `debug`.
Other log4j configurations that derive their root level from the job (e.g. for Kubernetes batch jobs) need the same `org.apache.parquet` logger.

## Running the benchmark

`tests/test_aggregate_spatial_benchmark.py` produces the table above (disabled by default):

    OPENEO_BENCHMARK_AGGREGATE_SPATIAL=1 OPENEO_BENCHMARK_POLYGONS=1000,10000,50000 pytest tests/test_aggregate_spatial_benchmark.py -s

It runs in local Spark mode (about 8 minutes for the polygon counts above). Check the Spark and PySpark versions match
(e.g. `PYTHONPATH=$SPARK_HOME/python`): `toPandas` fails when the `pyspark` Python package is newer than the Spark jars.
For the real figures (driver memory, S3 cost), run the same code on a cluster with the deployment's configuration.
