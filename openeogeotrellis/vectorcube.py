import glob
import json
import logging
import os
import shutil
import tempfile
from pathlib import Path
from typing import Optional, Callable, List, Tuple, Union

import numpy as np
import pandas
import pandas as pd
import pyspark.sql
from pyspark.sql import SparkSession
from shapely.geometry import GeometryCollection
from shapely.geometry.base import BaseGeometry

import openeo.udf
import openeo.udf.run_code
from openeo_driver.datacube import DriverVectorCube, SupportsRunUdf
from openeo_driver.errors import OpenEOApiException
from openeo_driver.save_result import AggregatePolygonResultCSV, JSONResult
from openeo_driver.utils import EvalEnv

from openeogeotrellis.util.aggregate_spatial_output import DirectoryCleanup
from openeo_driver.util.logging import user_code_log_context, user_facing_log_context
from openeogeotrellis.utils import ensure_executor_logging

_log = logging.getLogger(__name__)


def _load_udf_module(udf: str) -> dict:
    """Load UDF code (running its top-level statements), with user-facing logging."""
    with user_code_log_context(_log, "run_udf: UDF failed"):
        return openeo.udf.run_code.load_module_from_string(code=udf)


class AggregateSpatialResultCSV(AggregatePolygonResultCSV, SupportsRunUdf):
    """
    `aggregate_spatial` result (with time dimension)
    """
    # TODO #71 #114 EP-3981 port this to proper vector cube support
    # TODO: move AggregatePolygonResultCSV to openeo-geopyspark-driver and merge with AggregateSpatialResultCSV
    # TODO: eliminate/simplify SaveResult class hierarchy instead of adding to it (https://github.com/Open-EO/openeo-python-driver/issues/149)
    # TODO: Move loading from CSV to a factory class method and allow creating an instance from something else too (inline data, netcdf, ...)

    def __init__(self, csv_dir, regions, metadata=None, *, cleanup: bool = False):
        """
        :param cleanup: remove `csv_dir` when this result is no longer referenced (see `DirectoryCleanup`).
            Only for directories created for this result.
        """
        super().__init__(csv_dir, regions=regions, metadata=metadata)
        self._cleanup = DirectoryCleanup(csv_dir) if cleanup else None

    def supports_udf(self, udf: str, runtime:str="Python") -> bool:
        udf_globals = _load_udf_module(udf)
        return any(
            name in udf_globals
            for name in [
                "udf_apply_udf_data",
                "udf_apply_feature_dataframe",
            ]
        )

    def run_udf(self, udf: str, *, runtime: str = "Python", context: Optional[dict] = None, env: EvalEnv):
        # TODO: leverage `runtime` argument?
        udf_globals = _load_udf_module(udf)

        csv_paths = list(Path(self._csv_dir).glob("*.csv"))
        _log.info(
            f"{type(self).__name__} run_udf with {self._csv_dir=} ({len(csv_paths)=})"
        )

        spark = SparkSession.builder.master('local[1]').getOrCreate()
        df = spark.read.csv([f"file://{p}" for p in csv_paths],header=True)

        columns = df.columns

        # TODO: Port this UDF detection to openeo.udf.run_code?
        if "udf_apply_udf_data" in udf_globals:
            udf_function = udf_globals["udf_apply_udf_data"]
            callback = self._get_run_udf_udf_data_callback(
                udf_function=udf_function, context=context,columns = columns
            )
        elif "udf_apply_feature_dataframe" in udf_globals:
            udf_function = udf_globals["udf_apply_feature_dataframe"]
            callback = self._get_run_udf_pandas_callback(
                udf_function=udf_function, context=context, columns=columns
            )
        else:
            raise openeo.udf.OpenEoUdfException("No UDF found")

        id_index = columns.index("feature_index")

        @ensure_executor_logging
        def map_timeseries_rows(id_bands: Tuple[str,List]):

            with user_code_log_context(_log, "run_udf: UDF failed"):
                result = callback(id_bands)
            if isinstance(result,pd.Series):
                result = pd.DataFrame(result).T
            else:
                result.reset_index(inplace=True)
            result["feature_index"] = pd.to_numeric(id_bands[0])
            result.insert(0, 'feature_index', result.pop('feature_index'))
            return result.to_dict(orient='tight')

        csv_as_list = df.rdd.map(list).map(lambda x: (x[id_index],x)).groupByKey().map(map_timeseries_rows)

        output = csv_as_list.collect()

        # TODO: make "feature_index" the real index, instead of generic autoincrement index?
        result_df = pandas.concat([ pd.DataFrame.from_dict(o,orient="tight") for o in output])

        # TODO: return real vector cube instead of adhoc jsonifying the data here
        return JSONResult(data=json.loads(result_df.to_json(orient="split", date_format="iso", force_ascii=False)))

    @staticmethod
    def _get_run_udf_pandas_callback(
        udf_function: Callable, context: Optional[dict] = None, columns: List = None
    ) -> Callable:
        """
        Build `pyspark.pandas.groupby.GroupBy.apply` callback

        :param udf_function: UDF that takes apandas.DataFrame and returns one of:
            - pandas.DataFrame
            - pandas.Series
            - scalar (float, str)
        :param context:
        :return:
        """

        def callback(id_bands):
            # Get current feature index and drop whole column
            #data has a multiindex, as a result of the 'pivot' operation
            # TODO: also pass feature_index to udf?
            bands = id_bands[1]

            bands_df = pd.DataFrame(bands, columns=columns)
            bands_df.set_index("date", inplace=True)
            bands_df.index = pd.to_datetime(bands_df.index)

            if "feature_index" in columns:
                bands_df.drop("feature_index", axis=1, inplace=True)

            values = [v for v in columns if v not in ["index", "feature_index", "date"]]

            for v in values:
                bands_df[v] = pd.to_numeric(bands_df[v], errors="ignore")

            with user_facing_log_context():
                processed = udf_function(bands_df)

            # Post-process UDF output
            if isinstance(processed, (int, float, str)):
                processed = pandas.Series([processed])
            elif isinstance(processed, dict):
                _log.warning(
                    f"Experimental UDF return data support: auto-convert dict to DataFrame "
                )
                processed = pandas.DataFrame.from_dict(processed, orient="index")
            elif isinstance(processed, list):
                _log.warning(
                    f"Experimental UDF return data support: auto-convert list to DataFrame "
                )
                processed = pandas.DataFrame(processed)

            if not isinstance(processed, (pandas.Series, pandas.DataFrame)):
                raise openeo.udf.OpenEoUdfException(
                    f"Failed to convert UDF return type to pandas Series/DataFrame: {type(processed)}"
                )
            return processed

        return callback

    @staticmethod
    def _get_run_udf_udf_data_callback(
        udf_function: Callable, context: Optional[dict] = None, columns:List = None
    ) -> Callable:
        """
        Build `pyspark.pandas.groupby.GroupBy.apply` callback

        :param udf_function: UDF that takes an openeo.udf.UdfData object and returns one of:
            - openeo.udf.UdfData
            - scalar (float, str)
            - dict (to be auto-converted with pandas.DataFrame.from_dict)
            - list (to be auto-converted with pandas.DataFrame()
            - pandas.DataFrame or pandas.Series
        :param context:
        :return:
        """
        import pyspark.pandas
        def callback(id_bands) -> pyspark.pandas.DataFrame:
            # Get current feature index and drop whole column
            # TODO: We assume here that the `date` column already has parsed dates (naive, without timezone info).
            #       At the moment `pyspark.pandas.read_csv` seems to parse dates automatically
            #       (as pandas timestamp) even-though the docs states otherwise
            #       also see https://issues.apache.org/jira/browse/SPARK-40934

            # Convert to legacy AggregatePolygonResult-style construct:
            #       {datetime: [[float for each band] for each polygon]}
            # and wrap in UdfData/StructuredData
            date_index = columns.index("date")
            feature_index = columns.index("feature_index")
            indices = [date_index,feature_index]
            indices.sort(reverse=True)
            rows = id_bands[1]

            def filter_row(r):
                for i in indices:
                    r.pop(i)
                return r

            timeseries = {
                row[date_index]: [filter_row([pd.to_numeric(x,errors="ignore") for x in row])] for row in rows
            }
            structured_data = openeo.udf.StructuredData(
                description=f"Feature data {id_bands[0]}",
                data=timeseries,
                type="dict",
            )
            udf_data = openeo.udf.UdfData(
                structured_data_list=[structured_data], user_context=context
            )
            # Apply UDF function
            with user_facing_log_context():
                processed = udf_function(udf_data)

            # Post-process UDF output
            if isinstance(processed, openeo.udf.UdfData):
                if len(processed.structured_data_list) != 1:
                    raise openeo.udf.OpenEoUdfException(
                        f"Expected single StructuredData result but got {len(processed.structured_data_list)}"
                    )
                processed = processed.structured_data_list[0].data
            if isinstance(processed, (int, float, str)):
                processed = pandas.Series([processed])
            elif isinstance(processed, dict):
                _log.warning(
                    f"Experimental UDF return data support: auto-convert dict to DataFrame "
                )
                processed = pandas.DataFrame.from_dict(processed, orient="index")
            elif isinstance(processed, list):
                _log.warning(
                    f"Experimental UDF return data support: auto-convert list to DataFrame "
                )
                processed = pandas.DataFrame(processed)

            if not isinstance(processed, (pandas.Series, pandas.DataFrame)):
                raise openeo.udf.OpenEoUdfException(
                    f"Failed to convert UDF return type to pandas Series/DataFrame: {type(processed)}"
                )
            return processed

        return callback


def _timeseries_from_dataframe(
    df: pd.DataFrame, regions: Union[GeometryCollection, DriverVectorCube, BaseGeometry]
) -> Tuple[dict, list]:
    """
    Build the `{timestamp: [[band values] for each region]}` timeseries structure (and the `raster:bands` statistics)
    of an `aggregate_spatial` result from a dataframe with `feature_index`, `date` and band columns.
    Same as `AggregatePolygonResultCSV.get_data`, but without reading CSV files.
    """
    # TODO: add a hook for the dataframe to `AggregatePolygonResultCSV` in openeo-python-driver instead of copying this
    features = df.feature_index.unique()
    # Integer indices: int64 when read from CSV, int32 when the JVM wrote them (as `IntegerType`) to Parquet or collected them in memory.
    if pd.api.types.is_integer_dtype(features.dtype):
        if isinstance(regions, DriverVectorCube):
            amount_of_regions = len(regions.get_geometries())
        elif isinstance(regions, str):
            raise ValueError(f"regions as str (path) is no longer supported: {regions!r}")
        elif isinstance(regions, GeometryCollection):
            amount_of_regions = len(regions.geoms)
        else:
            _log.warning("Using polygon with largest index to estimate how many input polygons there where.")
            amount_of_regions = features.max() + 1
        features = np.arange(0, amount_of_regions)
    else:
        features.sort()

    def _flatten_df(df):
        df.index = df.feature_index
        df = df.reindex(features)
        return df.drop(columns="feature_index").values.tolist()

    data = {
        pd.to_datetime(date).tz_convert("UTC").strftime("%Y-%m-%dT%XZ"): _flatten_df(
            df[df.date == date].drop(columns="date")
        )
        for date in df.date.unique()
    }

    def stats(band):
        series = df[band]
        return {
            "statistics": {
                "mean": series.mean(),
                "minimum": series.min(),
                "maximum": series.max(),
                "stddev": series.std(),
                "valid_percent": (100.0 * len(series.dropna()) / len(series)) if len(series) else None,
            }
        }

    # TODO #298 `raster:bands>statistics` has moved to common STAC in raster extension 2.0.0
    return data, [stats(b) for b in df.columns[2:].values]


class _AggregateSpatialResultFromDataFrame(AggregateSpatialResultCSV):
    """
    `aggregate_spatial` result (with time dimension) that is not available as CSV file(s) in the first place
    (written as Parquet by the JVM, or collected in memory).

    The data access (`get_data` and everything built on it: JSON, netCDF, GeoParquet, CovJSON, vector cube)
    uses the dataframe directly, without a CSV round trip.
    A CSV file is only generated (once, in the result directory) for the consumers that need one:
    `to_csv` (CSV output) and `run_udf`.
    """

    def __init__(self, csv_dir, regions, metadata=None, *, cleanup: bool = False):
        super().__init__(csv_dir, regions=regions, metadata=metadata, cleanup=cleanup)
        self._csv_generated = False

    def _stats_dataframe(self) -> pd.DataFrame:
        """The aggregated statistics (`feature_index`, `date` and band columns). Callers must not modify it."""
        raise NotImplementedError

    def _write_csv(self):
        """Write the statistics as CSV file in `self._csv_dir`."""
        raise NotImplementedError

    def _ensure_csv(self):
        if not self._csv_generated:
            self._write_csv()
            self._csv_generated = True

    def get_data(self):
        if self.data is None:
            self.data, self.raster_bands = _timeseries_from_dataframe(self._stats_dataframe(), self._regions)
        if self.is_format("covjson", "coveragejson"):
            return self.to_covjson()
        return self.data

    def to_csv(self, destination=None):
        self._ensure_csv()
        return super().to_csv(destination)

    def run_udf(self, udf: str, *, runtime: str = "Python", context: Optional[dict] = None, env: EvalEnv):
        self._ensure_csv()
        return super().run_udf(udf, runtime=runtime, context=context, env=env)


def _with_utc_dates(df: pd.DataFrame) -> pd.DataFrame:
    if "date" in df.columns:
        df["date"] = pd.to_datetime(df["date"], utc=True)
    return df


class AggregateSpatialResultParquet(_AggregateSpatialResultFromDataFrame):
    """
    `aggregate_spatial` result (with time dimension) written as Parquet by the JVM.

    The Parquet file(s) are read directly. A CSV file is only generated when the result is requested as CSV
    (or for `run_udf`).
    """

    def _parquet_paths(self) -> List[str]:
        return sorted(glob.glob(os.path.join(self._csv_dir, "*.parquet")))

    def _stats_dataframe(self) -> pd.DataFrame:
        parquet_paths = self._parquet_paths()
        if not parquet_paths:
            raise OpenEOApiException(
                status_code=500,
                code="EmptyResult",
                message="aggregate_spatial did not generate any output,"
                f" intermediate output path on the server: {self._csv_dir}",
            )
        _log.info(f"{type(self).__name__}: reading {len(parquet_paths)} parquet file(s) in {self._csv_dir}")
        return _with_utc_dates(pd.concat(map(pd.read_parquet, parquet_paths)))

    def _write_csv(self):
        if self._parquet_paths():
            self._stats_dataframe().to_csv(os.path.join(self._csv_dir, "converted.csv"), index=False)


class AggregateSpatialResultInMemory(_AggregateSpatialResultFromDataFrame):
    """
    `aggregate_spatial` result (with time dimension) collected in memory from a (small) JVM DataFrame.

    The data stays in memory. A CSV file is only written (once, to a driver-local temp directory,
    not on a shared volume) when the result is requested as CSV (or for `run_udf`).
    """

    def __init__(self, jdf, regions, metadata=None):
        # `toPandas` collects the (small) result in the driver.
        self._df = _with_utc_dates(pyspark.sql.DataFrame(jdf, SparkSession.builder.getOrCreate()).toPandas())
        csv_dir = tempfile.mkdtemp(prefix="aggregate_spatial_in_memory_")
        try:
            super().__init__(csv_dir, regions=regions, metadata=metadata, cleanup=True)
        except BaseException:
            shutil.rmtree(csv_dir, ignore_errors=True)
            raise

    def _stats_dataframe(self) -> pd.DataFrame:
        return self._df

    def _write_csv(self):
        self._df.to_csv(os.path.join(self._csv_dir, "in_memory.csv"), index=False)
