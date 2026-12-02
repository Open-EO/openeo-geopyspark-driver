import glob
import logging
import os
import shutil
import tempfile
from typing import List, Optional, Union

import geopandas as gpd
import geopyspark as gps
import pandas as pd
import pyspark.sql
from pyspark.mllib.regression import LabeledPoint
from pyspark.mllib.tree import RandomForest
from shapely.geometry import GeometryCollection
from shapely.geometry.base import BaseGeometry

from openeo_driver.datacube import DriverVectorCube
from openeo_driver.errors import OpenEOApiException, ProcessParameterInvalidException
from openeo_driver.save_result import AggregatePolygonSpatialResult, clean_parquet_column_name, get_temp_file
from openeogeotrellis.util.aggregate_spatial_output import DirectoryCleanup
from openeogeotrellis.ml.geopysparkrandomforestmodel import GeopySparkRandomForestModel
from openeogeotrellis.ml.geopysparkcatboostmodel import GeopySparkCatBoostModel
from openeogeotrellis.ml.catboost_spark import Pool, CatBoostClassifier

from pyspark.sql import Row,SparkSession
from pyspark.ml.linalg import Vectors, VectorUDT
from pyspark.sql.types import *
from pyspark import SparkContext

logger = logging.getLogger(__name__)


class AggregateSpatialVectorCube(AggregatePolygonSpatialResult):
    # TODO: This is a temporary class until vector cubes are fully implemented.
    # TODO: move to openeogeotrellis.vectorcube module

    def __init__(self, csv_dir, regions, metadata=None, *, cleanup: bool = False, **kwargs):
        """
        :param cleanup: remove `csv_dir` when this result is no longer referenced (see `DirectoryCleanup`).
            Only for directories created for this result.
        """
        super().__init__(csv_dir, regions=regions, metadata=metadata, **kwargs)
        self._cleanup = DirectoryCleanup(csv_dir) if cleanup else None

    def _stats_dataframe(self) -> pd.DataFrame:
        """The aggregated statistics: one row per feature, identified by the `feature_index` column."""
        return pd.read_csv(self._csv_path())

    # The three methods below only differ from `AggregatePolygonSpatialResult` in reading the statistics
    # through `_stats_dataframe()` instead of always reading the CSV file,
    # so that Parquet and in-memory results do not need a CSV round trip.
    # TODO: add the `_stats_dataframe` hook to `AggregatePolygonSpatialResult` in openeo-python-driver instead

    def prepare_for_json(self) -> List[List[float]]:
        return self._band_values_by_geometry(self._stats_dataframe())

    def to_geoparquet(self, destination: Optional[str] = None) -> str:
        filename = destination or get_temp_file(suffix=".parquet")

        if not isinstance(self._regions, DriverVectorCube):
            raise NotImplementedError(type(self._regions))

        gdf = self._regions._geometries.copy()
        gdf["feature_index"] = gdf.index
        stats = self._stats_dataframe()

        (
            gdf.join(stats.set_index("feature_index"), on="feature_index")
            .rename(columns=clean_parquet_column_name)
            .to_parquet(filename)
        )
        return filename

    def _get_geodataframe(self) -> gpd.GeoDataFrame:
        if isinstance(self._regions, DriverVectorCube):
            gdf = gpd.GeoDataFrame(geometry=self._regions.get_geometries())
        elif isinstance(self._regions, GeometryCollection):
            gdf = gpd.GeoDataFrame(geometry=list(self._regions.geoms))
        elif isinstance(self._regions, BaseGeometry):
            gdf = gpd.GeoDataFrame(geometry=[self._regions])
        else:
            raise NotImplementedError
        gdf["feature_index"] = gdf.index
        gdf = gdf.join(self._stats_dataframe().set_index("feature_index"), on="feature_index")
        return gdf.drop(columns=["feature_index"])

    @classmethod
    def _check_features_and_labels(cls, features: List[List[float]], labels: List[int]):
        if len(labels) != len(features):
            raise ProcessParameterInvalidException(
                parameter='target', process='fit_class_random_forest',
                reason="Predictor and target vector cubes should contain the same number of geometries.")
        if any(len(feature) == 0 for feature in features):
            raise ProcessParameterInvalidException(
                parameter='predictors', process='fit_class_random_forest',
                reason="One of the rows in the 'predictors' parameter is empty. This could be because there was no "
                       "data available for a geometry (on all bands).")
        if any(len(features[0]) != len(i) for i in features):
            raise ProcessParameterInvalidException(
                parameter='predictors', process='fit_class_random_forest',
                reason="One of the rows in the 'predictors' parameter contains an empty cell. This could be because "
                       "there was no data available for a geometry (on at least one band).")

    def fit_class_random_forest(
            self,
            target: dict,
            num_trees: int = 100,
            max_variables: Optional[Union[int, str]] = None,
            seed: Optional[int] = None,
    ) -> 'GeopySparkRandomForestModel':
        """
        @param self (predictors):
        Vector cube with shape: (1, #geometries, #bands)
        A feature vector will be calculated per geometry. E.g. for geometry i:
        Bands: ["JAN_B01", "JAN_B02", "FEB_B01", "FEB_B02"]
        Values: [4.5, 2.2, 3.1, 4.4]
        Feature vector: [4.5, 2.2, 3.1, 4.4]

        @param target:
        Vector cube with shape: (#geometries)
        A label will be calculated per geometry. Labels are categorical, represented by an int.
        The total number of classes to train on = max label.
        E.g. for geometry i:
        Bands: ["NDVI"]
        Label: 2

        @param num_trees:

        @param max_variables:
        Specifies how many split variables will be used at a node.
        Default value is `null`, which corresponds to the number of predictors divided by 3.

        @param seed:
        Random seed for bootstrapping and choosing feature subsets.
        Set as None to generate seed based on system time. (default: None)
        """
        # TODO: Implement max_variables parameter
        features: List[List[float]] = self.prepare_for_json()
        labels: List[int] = [feature["properties"]["target"] for feature in target["features"]]
        logger.info(f"fit_class_random_forest features: {features}")
        logger.info(f"fit_class_random_forest labels: {labels}")

        # 1. Check if input is correct.
        self._check_features_and_labels(features, labels)

        # 2. Create labeled data.
        labeled_data = [LabeledPoint(label, feature) for label, feature in zip(labels, features)]
        logger.info(f"fit random forest labeled data: {labeled_data} seed: {seed} num_trees: {num_trees} max_variables: {max_variables}")

        # 3. Train the model.
        num_classes = max(labels) + 1
        categorical_features_info = {}
        feature_subset_strategy = "auto"
        impurity = "gini"
        max_depth = 4
        max_bins = 32
        model = RandomForest.trainClassifier(
            gps.get_spark_context().parallelize(labeled_data),
            num_classes, categorical_features_info, num_trees,
            feature_subset_strategy, impurity, max_depth, max_bins, seed
            )
        return GeopySparkRandomForestModel(model)


    def fit_class_catboost(
            self,
            target: dict,
            iterations: int = 5,
            depth=5,
            border_count=254,
            seed=0,
    ) -> 'GeopySparkCatBoostModel':
        features: List[List[float]] = self.prepare_for_json()
        labels: List[int] = [feature["properties"]["target"] for feature in target["features"]]

        # 1. Check if input is correct.
        self._check_features_and_labels(features, labels)

        # 2. Create labeled data.
        sc = SparkContext.getOrCreate()
        spark = SparkSession(sc)
        srcDataSchema = [
            StructField("features", VectorUDT()),
            StructField("label", StringType())
        ]
        trainData = [Row(Vectors.dense(feature), str(label)) for feature, label in zip(features, labels)]
        trainDf = spark.createDataFrame(sc.parallelize(trainData), StructType(srcDataSchema))
        trainPool = Pool(trainDf)

        # 3. Train the model.
        num_classes = max(labels) + 1
        classifier = CatBoostClassifier(
            classesCount=num_classes,
            iterations=iterations,
            depth=depth,
            earlyStoppingRounds=2,
            borderCount=border_count,
            randomSeed=seed,
            lossFunction="MultiClass",
        )

        # train a model
        model = classifier.fit(trainPool)
        return GeopySparkCatBoostModel(model)


class AggregateSpatialVectorCubeParquet(AggregateSpatialVectorCube):
    """
    `aggregate_spatial` result without time dimension, written as Parquet by the JVM.

    The Parquet file(s) are read directly for the JSON, GeoParquet and vector cube conversions.
    A CSV file is only generated (once, in the same directory) when the result is requested as CSV.
    """

    def __init__(self, parquet_dir, regions, metadata=None, **kwargs):
        super().__init__(parquet_dir, regions=regions, metadata=metadata, **kwargs)
        self._converted = False

    def _stats_dataframe(self) -> pd.DataFrame:
        parquet_paths = sorted(glob.glob(os.path.join(self._csv_dir, "*.parquet")))
        if not parquet_paths:
            raise OpenEOApiException(
                status_code=500,
                code="EmptyResult",
                message="aggregate_spatial did not generate any output,"
                f" intermediate output path on the server: {self._csv_dir}",
            )
        logger.info(f"{type(self).__name__}: reading {len(parquet_paths)} parquet file(s) in {self._csv_dir}")
        return pd.concat(map(pd.read_parquet, parquet_paths))

    def _csv_path(self) -> str:
        if not self._converted:
            self._stats_dataframe().to_csv(os.path.join(self._csv_dir, "converted.csv"), index=False)
            self._converted = True
        return super()._csv_path()


class AggregateSpatialVectorCubeInMemory(AggregateSpatialVectorCube):
    """
    `aggregate_spatial` result without time dimension, collected in memory from a (small) JVM DataFrame.

    The data stays in memory for the JSON, GeoParquet and vector cube conversions.
    A CSV file is only written (once, to a driver-local temp directory, not on a shared volume)
    when the result is requested as CSV.
    """

    def __init__(self, jdf, regions, metadata=None, **kwargs):
        # `toPandas` collects the (small) result in the driver.
        self._df = pyspark.sql.DataFrame(jdf, SparkSession.builder.getOrCreate()).toPandas()
        self._csv_written = False
        csv_dir = tempfile.mkdtemp(prefix="aggregate_spatial_in_memory_")
        try:
            super().__init__(csv_dir, regions=regions, metadata=metadata, cleanup=True, **kwargs)
        except BaseException:
            shutil.rmtree(csv_dir, ignore_errors=True)
            raise

    def _stats_dataframe(self) -> pd.DataFrame:
        # A copy, because callers (e.g. `_band_values_by_geometry`) modify the dataframe.
        return self._df.copy()

    def _csv_path(self) -> str:
        csv_path = os.path.join(self._csv_dir, "in_memory.csv")
        if not self._csv_written:
            self._df.to_csv(csv_path, index=False)
            self._csv_written = True
        return csv_path
