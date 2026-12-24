import collections
import collections.abc
import json
import logging
import math
import os
import pathlib
import re
import shutil
import tempfile
import uuid
import datetime
from functools import partial
from typing import Dict, List, Union, Tuple, Iterable, Callable, Optional

import geopyspark as gps
import numpy as np
import pandas as pd
import geopandas as gpd
import pyproj
import pytz
import shapely.geometry
import shapely.validation
import xarray as xr
from dateutil.relativedelta import relativedelta
from geopyspark import TiledRasterLayer, Pyramid, Tile, SpaceTimeKey, SpatialKey, Metadata, zfactor_lat_lng_calculator
from geopyspark.geotrellis import Extent, ResampleMethod, _convert_to_unix_time
from geopyspark.geotrellis.constants import CellType, Unit
from pandas import Series
from pyproj import CRS
from pyspark import TaskContext
from shapely.geometry import Point, Polygon, MultiPolygon, GeometryCollection, box
from shapely.geometry.base import BaseGeometry, BaseMultipartGeometry

from openeo.internal.process_graph_visitor import ProcessGraphVisitor
from openeo.metadata import Band
from openeo.udf import UdfData
from openeo.udf.xarraydatacube import XarrayDataCube, XarrayIO
from openeo.util import dict_no_none, str_truncate
from openeo_driver.datacube import DriverDataCube, DriverVectorCube
from openeo_driver.datastructs import ResolutionMergeArgs, StacAsset, SaveResultHints
from openeo_driver.datastructs import SarBackscatterArgs
from openeo_driver.delayed_vector import DelayedVector
from openeo_driver.errors import FeatureUnsupportedException, OpenEOApiException, \
    ProcessParameterInvalidException
from openeo_driver.ProcessGraphDeserializer import convert_node, _period_to_intervals
from openeo_driver.save_result import AggregatePolygonResult
from openeo_driver.util.geometry import BoundingBox
from openeo_driver.utils import EvalEnv
from openeogeotrellis.collections import convert_scala_metadata
from openeogeotrellis.collections.sentinel3 import _instant_ms_to_minute
from openeogeotrellis.config import get_backend_config
from openeogeotrellis.configparams import ConfigParams
from openeogeotrellis.geopysparkcubemetadata import GeopysparkCubeMetadata
from openeogeotrellis.ml.geopysparkmlmodel import GeopysparkMlModel
from openeogeotrellis.processgraphvisiting import GeotrellisTileProcessGraphVisitor, SingleNodeUDFProcessGraphVisitor
from openeogeotrellis.ml.aggregatespatialvectorcube import (
    AggregateSpatialVectorCube,
    AggregateSpatialVectorCubeInMemory,
    AggregateSpatialVectorCubeParquet,
)
from openeogeotrellis.util.aggregate_spatial_output import AggregateSpatialOutput
from openeogeotrellis.util.datetime import to_datetime_naive, to_datetime_utc
from openeogeotrellis.util.geometry import bbox_to_geojson
from openeogeotrellis.util.temporal_windows import (
    TemporalWindows,
    find_day_with_multiple_instants,
    parse_iso8601_duration,
)
from openeogeotrellis.job_results import items as job_items
from openeogeotrellis.job_results.util import reproject_geometry
from openeogeotrellis.utils import (
    to_projected_polygons,
    log_memory,
    ensure_executor_logging,
    get_jvm,
    map_optional,
    temp_shared_dir,
    reproject_cellsize,
    normalize_temporal_extent,
)
from openeogeotrellis.udf import run_udf_code
from openeo_driver.util.logging import UserFacingLogger, user_code_log_context
from openeogeotrellis._version import __version__ as softwareversion
from openeogeotrellis.vectorcube import (
    AggregateSpatialResultCSV,
    AggregateSpatialResultInMemory,
    AggregateSpatialResultParquet,
)


_log = logging.getLogger(__name__)

SpatialExtent = collections.namedtuple("SpatialExtent", ["top", "bottom", "right", "left", "height", "width"])


def _run_apply_metadata_udf(udf_code: str, metadata: GeopysparkCubeMetadata, context: dict) -> GeopysparkCubeMetadata:
    """Run the `apply_metadata` function of a UDF (in an executor), with user-facing logging."""
    from openeo.udf.run_code import load_module_from_string

    with user_code_log_context(_log, "run_udf: apply_metadata failed"):
        module = load_module_from_string(udf_code)
        functions = [(k, v) for (k, v) in module.items() if callable(v) and k == "apply_metadata"]
        if not functions:
            raise ValueError("run_udf: apply_metadata function not found in the provided code.")
        return functions[0][1](metadata, context)

def callsite(func):
    def try_str(f):
        try:
            if(isinstance(f,DriverDataCube)):
                if( f.metadata.has_band_dimension()):
                    return ",".join(f.metadata.band_names)
                else:
                    return 'datacube'
            if (isinstance(f, DriverVectorCube)):
                return 'vectorcube'
            if (isinstance(f, dict)):
                return str_truncate(", ".join(f.keys()), width=40)
            return str_truncate(str(f),width=32)
        except Exception as e:
            return repr(e)

    def run(*args, **kwargs):
        name = func.__name__
        arg_str = ','.join(map(try_str,args))
        kwargs_str = ','.join(map(try_str, kwargs.values()))
        full = ", ".join([name,arg_str,kwargs_str])
        gps.get_spark_context().setLocalProperty("callSite.short",full)
        try:
            return func(*args, **kwargs)
        finally:
            gps.get_spark_context().setLocalProperty("callSite.short", None)

    return run


def writes_to_job_bucket(format_options: dict) -> bool:
    """Whether a batch job result is written straight to the S3 job bucket instead of to the local/FUSE file system."""
    return bool(
        format_options.get("use_s3proxy")
        or (ConfigParams().is_kube_deploy and not get_backend_config().fuse_mount_batchjob_s3_bucket)
    )


class GeopysparkDataCube(DriverDataCube):

    metadata: GeopysparkCubeMetadata = None

    # Set to True once CubeProcessRegistry methods have been injected (class-level, done once per JVM).
    _registry_extended: bool = False

    def __init__(
            self, pyramid: Pyramid,
            metadata: GeopysparkCubeMetadata = None
    ):
        super().__init__(metadata=metadata or GeopysparkCubeMetadata({}))
        self.pyramid = pyramid
        if not GeopysparkDataCube._registry_extended:
            GeopysparkDataCube._extend_from_cube_process_registry(get_jvm())

    @classmethod
    def _extend_from_cube_process_registry(cls, jvm) -> None:
        """
        Dynamically add methods to this class from the Scala CubeProcessRegistry.

        Each ``@OpenEOProcess``-annotated method that is registered in
        ``CubeProcessRegistry`` gets a matching Python method, provided no method
        with that name already exists on the class.  The generated methods are
        wrapped with the ``@callsite`` decorator so Spark call-site tracking works
        identically to hand-written methods.

        This is a no-op when ``CubeProcessRegistry`` is not present in the JVM
        (e.g. in unit tests that run without a full Scala classpath).
        """
        cls._registry_extended = True  # guard against re-entry even if the block below raises
        try:
            registry = jvm.org.openeo.geotrelliscommon.CubeProcessRegistry
            processes = list(registry.listProcesses())
        except Exception as e:
            _log.debug("CubeProcessRegistry not available, skipping dynamic method generation: %s", e)
            return

        def _cube_args_to_rdds(value, level):
            """
            Replace GeopysparkDataCube arguments with their underlying Scala RDD
            (at the given pyramid level, or max level when ``level`` is None),
            since py4j can not convert Python cube objects.
            """
            if isinstance(value, GeopysparkDataCube):
                if level is None:
                    return value._wrap_with_band_names(value.get_max_level().srdd.rdd())
                return value._wrap_with_band_names(value.pyramid.levels[level].srdd.rdd())
            if isinstance(value, dict):
                return {k: _cube_args_to_rdds(v, level) for k, v in value.items()}
            if isinstance(value, (list, tuple)):
                return [_cube_args_to_rdds(v, level) for v in value]
            return value

        added = []
        for proc in processes:
            process_id: str = proc["id"]
            returns: str = proc.get("returns", "datacube")

            if hasattr(cls, process_id):
                _log.debug("Skipping CubeProcessRegistry process '%s': already defined on %s", process_id, cls.__name__)
                continue

            def _make_method(pid: str, ret: str):
                def _method(self: "GeopysparkDataCube", **kwargs):
                    jvm_ = get_jvm()
                    reg = jvm_.org.openeo.geotrelliscommon.CubeProcessRegistry
                    if ret == "datacube":
                        return self._apply_to_levels_geotrellis_rdd(
                            lambda rdd, level: reg.invoke(rdd, pid, _cube_args_to_rdds(kwargs, level))
                        )
                    else:
                        rdd = self.get_max_level().srdd.rdd()
                        return reg.invoke(rdd, pid, _cube_args_to_rdds(kwargs, None))

                _method.__name__ = pid
                _method.__qualname__ = f"{cls.__name__}.{pid}"
                _method.__doc__ = proc.get("description") or f"openEO process '{pid}' (auto-generated from CubeProcessRegistry)."
                return callsite(_method)

            setattr(cls, process_id, _make_method(process_id, returns))
            added.append(process_id)

        if added:
            _log.info("Added %d dynamic method(s) from CubeProcessRegistry to %s: %s", len(added), cls.__name__, added)

    def _wrap_with_band_names(self, geotrellis_cube):
        """Wrap a Scala ContextRDD with this cube's band names (if any), before passing it to Scala code."""
        if self.metadata.has_band_dimension():
            wrapped = get_jvm().org.openeo.geotrellis.OpenEOProcesses().wrapCube(geotrellis_cube)
            wrapped.openEOMetadata().setBandNames(self.metadata.band_names)
            return wrapped
        return geotrellis_cube

    def _is_spatial(self):
        return self.get_max_level().layer_type == gps.LayerType.SPATIAL

    def apply_to_levels(self, func, metadata: GeopysparkCubeMetadata = None) -> 'GeopysparkDataCube':
        """
        Applies a function to each level of the pyramid. The argument provided to the function is of type TiledRasterLayer

        :param func:
        :return:
        """
        pyramid = Pyramid({k: func(l) for k, l in self.pyramid.levels.items()})
        return GeopysparkDataCube(pyramid=pyramid, metadata=metadata or self.metadata)

    @staticmethod
    def _convert_celltype(layer: TiledRasterLayer, cell_type: CellType):
        tiled_raster_layer = TiledRasterLayer(layer.layer_type, layer.srdd.convertDataType(cell_type))
        tiled_raster_layer = GeopysparkDataCube._transform_metadata(tiled_raster_layer, cellType=cell_type)
        return tiled_raster_layer

    def _create_tilelayer(self,contextrdd, layer_type, zoom_level):
        jvm = get_jvm()
        spatial_tiled_raster_layer = jvm.geopyspark.geotrellis.SpatialTiledRasterLayer
        temporal_tiled_raster_layer = jvm.geopyspark.geotrellis.TemporalTiledRasterLayer

        if layer_type == gps.LayerType.SPATIAL:
            srdd = spatial_tiled_raster_layer.apply(jvm.scala.Option.apply(zoom_level),contextrdd)
        else:
            srdd = temporal_tiled_raster_layer.apply(jvm.scala.Option.apply(zoom_level),contextrdd)

        return gps.TiledRasterLayer(layer_type, srdd)

    def _apply_to_levels_geotrellis_rdd(self, func, metadata: GeopysparkCubeMetadata = None, target_type = None):
        """
        Applies a function to each level of the pyramid. The argument provided to the function is the Geotrellis ContextRDD.

        :param func:
        :return:
        """

        pyramid = Pyramid({
            k: self._create_tilelayer(func(self._wrap_with_band_names(l.srdd.rdd()), k), l.layer_type if target_type==None else target_type , k)
            for k, l in self.pyramid.levels.items()
        })
        return GeopysparkDataCube(pyramid=pyramid, metadata=metadata or self.metadata)


    def _data_source_type(self):
        return self.metadata.get("_vito", "data_source", "type", default="Accumulo")

    @callsite
    def filter_temporal(self, start: str, end: str) -> 'GeopysparkDataCube':
        start, end = normalize_temporal_extent((start, end))
        if start < end:
            time_intervals = [
                to_datetime_utc(start),
                to_datetime_utc(end) - datetime.timedelta(seconds=1),
            ]
        else:
            _log.warning(f"filter_temporal with invalid extent {start=} {end=}")
            time_intervals = [to_datetime_utc(start), to_datetime_utc(end)]
        return self.apply_to_levels(
            lambda rdd: rdd.filter_by_times(time_intervals=time_intervals),
            metadata=self.metadata.filter_temporal(start, end)
        )

    @callsite
    def filter_bbox(self, west, east, north, south, crs=None, base=None, height=None) -> 'GeopysparkDataCube':
        return self.filter_spatial(geometries=box(west,south,east,north),geometry_crs=crs,mask=False)

    @callsite
    def filter_spatial(
        self, geometries: Union[Polygon, MultiPolygon, DriverVectorCube], geometry_crs="EPSG:4326", mask=True
    ) -> "GeopysparkDataCube":
        # TODO: support more geometry types but geopyspark.geotrellis.layer.TiledRasterLayer.mask doesn't seem to work
        #  with e.g. GeometryCollection

        max_level = self.get_max_level()
        layer_crs = max_level.layer_metadata.crs

        if isinstance(geometries, DriverVectorCube):
            geometry_crs = geometries.get_crs()
            geometries = geometries.to_multipolygon()

        reprojected_polygon = reproject_geometry(geometries, src_crs=geometry_crs, dst_crs=layer_crs)

        if mask:
            masked = self.mask_polygon(reprojected_polygon,srs=layer_crs)
        else:
            masked = self
        xmin, ymin, xmax, ymax = reprojected_polygon.bounds

        crop_extent = get_jvm().geotrellis.vector.Extent(xmin, ymin, xmax, ymax)
        crop = gps.get_spark_context()._jvm.org.openeo.geotrellis.OpenEOProcesses().crop_metadata

        return masked._apply_to_levels_geotrellis_rdd(
            lambda rdd, level: crop(rdd,crop_extent),
            metadata=self.metadata.filter_bbox(west=xmin, south=ymin, east=xmax, north=ymax, crs=layer_crs)
        )

    @callsite
    def filter_bands(self, bands) -> 'GeopysparkDataCube':
        band_indices = [self.metadata.get_band_index(b) for b in bands]
        _log.info("filter_bands({b!r}) -> indices {i!r}".format(b=bands, i=band_indices))
        return self.apply_to_levels(lambda rdd: rdd.bands(band_indices), metadata=self.metadata.filter_bands(bands))

    @callsite
    def filter_labels(self, condition: dict, dimension: str, context: Optional[dict] = None,
                      env: EvalEnv = None) -> 'DriverDataCube':
        #TODO this is provided by FileLayerProvider, but also need this here
        return self

    @callsite
    def rename_dimension(self, source: str, target: str) -> 'GeopysparkDataCube':
        return GeopysparkDataCube(pyramid=self.pyramid, metadata=self.metadata.rename_dimension(source, target))

    @callsite
    def apply(self, process: dict, *, context: Optional[dict] = None, env: EvalEnv) -> "GeopysparkDataCube":
        from openeogeotrellis.backend import GeoPySparkBackendImplementation

        if isinstance(process, dict):
            datatype = self.get_max_level().layer_metadata.cell_type
            process = GeoPySparkBackendImplementation.accept_process_graph(process, default_input_parameter="data",
                                                                           default_input_datatype=datatype)

        if isinstance(process, GeotrellisTileProcessGraphVisitor):
            #apply should leave metadata intact, so can do a simple call?
            # Note: It's not obvious from its name, but `reduce_bands` not only supports reduce operations,
            # also `apply` style local unary mapping operations.
            return  self._apply_bands_dimension(process,context = context)
        if isinstance(process, SingleNodeUDFProcessGraphVisitor):
            udf, udf_context = self._extract_udf_code_and_context(process=process, context=context, env=env)
            runtime = process.udf_args.get("runtime", "Python")
            return self.apply_tiles(udf_code=udf, context=udf_context, runtime=runtime, node_id=process.node_id)
        else:
            raise FeatureUnsupportedException(f"Unsupported: apply with {process}")

    def _extract_udf_code_and_context(
        self,
        process: SingleNodeUDFProcessGraphVisitor,
        context: dict,
        env: Optional[EvalEnv] = None,
    ) -> Tuple[str, dict]:
        """Extract UDF code and UDF context from given visitor and parent's context"""
        udf = process.udf_args.get("udf")
        if not isinstance(udf, str):
            raise ValueError(f"The 'run_udf' process requires at least a 'udf' string argument, but got: {udf!r}.")

        udf_context = process.udf_args.get("context", {})
        # Resolve "from_parameter" references
        udf_context = convert_node(udf_context, env=(env or EvalEnv()).push_parameters({"context": context}))

        return udf, udf_context

    @callsite
    def apply_dimension(
        self,
        process: Union[dict, GeotrellisTileProcessGraphVisitor],
        *,
        dimension: str,
        target_dimension: Optional[str] = None,
        context: Optional[dict] = None,
        env: EvalEnv,
    ) -> "DriverDataCube":
        from openeogeotrellis.backend import GeoPySparkBackendImplementation

        apply_bands = self.metadata.has_band_dimension() and dimension == self.metadata.band_dimension.name
        datatype = "float32" if apply_bands else self.get_max_level().layer_metadata.cell_type

        if isinstance(process, dict):
            process = GeoPySparkBackendImplementation.accept_process_graph(process,default_input_parameter="data",default_input_datatype=datatype)
        if isinstance(process, GeotrellisTileProcessGraphVisitor):

            if self.metadata.has_temporal_dimension() and dimension == self.metadata.temporal_dimension.name:
                context = convert_node(context, env=env)
                pysc = gps.get_spark_context()
                if self.metadata.has_band_dimension() and target_dimension == self.metadata.band_dimension.name:
                    #reduce the time dimension into the bands dimension
                    result_collection = self._apply_to_levels_geotrellis_rdd(
                        lambda rdd, level: pysc._jvm.org.openeo.geotrellis.OpenEOProcesses().applyTimeDimensionTargetBands(rdd,
                                                                                                                process.builder,
                                                                                                                context if isinstance(
                                                                                                                    context,
                                                                                                                    dict) else {}), target_type=gps.LayerType.SPATIAL)
                    result_collection.metadata = result_collection.metadata.reduce_dimension(dimension)
                    return result_collection
                else:
                    return self._apply_to_levels_geotrellis_rdd(
                        lambda rdd, level: pysc._jvm.org.openeo.geotrellis.OpenEOProcesses().applyTimeDimension(rdd,process.builder,context if isinstance(context,dict) else {}))
            elif apply_bands:
                return self._apply_bands_dimension(process)
            else:
                raise FeatureUnsupportedException(f"apply_dimension along dimension {dimension} is not supported. These dimensions are available: " + str(self.metadata.dimension_names()))
        if isinstance(process, SingleNodeUDFProcessGraphVisitor):
            udf, udf_context = self._extract_udf_code_and_context(process=process, context=context, env=env)
            runtime = process.udf_args.get("runtime", "Python")
            return self._run_udf_dimension(
                udf=udf, udf_context=udf_context, dimension=dimension, runtime=runtime, node_id=process.node_id
            )

        raise FeatureUnsupportedException(f"Unsupported: apply_dimension with {process}")

    @callsite
    def reduce_bands(self, pgVisitor: GeotrellisTileProcessGraphVisitor) -> 'GeopysparkDataCube':
        """
        TODO Define in super class? API is not yet ready for client side...
        :param pgVisitor:
        :return:
        """
        result = self._apply_bands_dimension(pgVisitor)
        if result.metadata.has_band_dimension():
            result.metadata = result.metadata.reduce_dimension(result.metadata.band_dimension.name)
        return result

    def _apply_bands_dimension(self, pgVisitor: GeotrellisTileProcessGraphVisitor, context=None) -> 'GeopysparkDataCube':
        """
        Apply a process graph to every tile, with tile.bands (List[Tile]) as process input.
        """
        # All processing is done with float32 as cell type.
        float_datacube = self.apply_to_levels(lambda layer: layer.convert_data_type("float32"))

        # Apply process to every tile, with tile.bands (List[Tile]) as process input.
        # This is done for the entire pyramid.
        pysc = gps.get_spark_context()
        if isinstance(context, GeopysparkMlModel):
            context = context.get_java_object()
        if context is None:
            context = {}
        elif not isinstance(context, dict):
            context = {"context": context}

        if self.metadata.has_band_dimension():
            context["array_labels"] = self.metadata.band_names
        else:
            _log.warning(f"Applying callback to the bands, but no band labels available on this datacube.")

        result_cube: GeopysparkDataCube = float_datacube._apply_to_levels_geotrellis_rdd(
            lambda rdd, level:
                pysc._jvm.org.openeo.geotrellis.OpenEOProcesses().mapBands(
                    rdd, pgVisitor.builder, context
                )
        )

        # Convert/Restrict cell type after processing.
        target_cell_type = pgVisitor.builder.getOutputCellType().name()
        return result_cube.apply_to_levels(lambda layer: self._convert_celltype(layer, target_cell_type))

    def _normalize_temporal_reducer(self, dimension: str, reducer: str) -> str:
        if dimension != self.metadata.temporal_dimension.name:
            raise FeatureUnsupportedException('Reduce on dimension {d!r} not supported'.format(d=dimension))
        if reducer.upper() in ["MIN", "MAX", "SUM", "MEAN", "VARIANCE", "MEDIAN", "FIRST", "LAST", "PRODUCT"]:
            reducer = reducer.lower().capitalize()
        elif reducer.upper() == "SD":
            reducer = "StandardDeviation"
        else:
            raise FeatureUnsupportedException('Reducer {r!r} not supported'.format(r=reducer))
        return reducer

    @callsite
    def add_dimension(self, name: str, label: str, type: str = None):
        cube = self
        if type== "temporal":
            if cube.metadata.has_temporal_dimension():
                raise ValueError("Temporal dimension can only be added if temporal dimension does not exist")
            else:
                jvm = get_jvm()
                label_as_zoneddatetime = jvm.java.time.ZonedDateTime.parse(label)
                temporal_key = jvm.geotrellis.layer.TemporalKey.apply(label_as_zoneddatetime)
                cube = cube.apply_to_levels(lambda rdd: gps.TiledRasterLayer(gps.LayerType.SPACETIME, srdd=rdd.srdd.toTemporalLayer(temporal_key)))
        return GeopysparkDataCube(
            pyramid=cube.pyramid,
            metadata=cube.metadata.add_dimension(name=name, label=label, type=type)
        )

    @callsite
    def drop_dimension(self, name: str):
        if name not in self.metadata.dimension_names():
            raise OpenEOApiException(status_code=400, code="DimensionNotAvailable", message=
                """Dimension with name '{}' does not exist""".format(name))

        if self.metadata.has_temporal_dimension() and self.metadata.temporal_dimension.name == name:
            return self.apply_to_levels(lambda l:l.to_spatial_layer(),metadata=self.metadata.drop_dimension(name=name))
        elif self.metadata.has_band_dimension() and self.metadata.band_dimension.name == name:
            if not len(self.metadata.bands) == 1:
                raise OpenEOApiException(status_code=400, code="DimensionLabelCountMismatch", message=
                    """Band dimension can only be dropped if there is only 1 band left in the datacube""")
            else:
                return GeopysparkDataCube(
                    pyramid=self.pyramid,
                    metadata=self.metadata.drop_dimension(name=name)
                )
        else:
            raise OpenEOApiException(status_code=400, code="DimensionNotAvailable", message=
                """'drop_dimension' is only supported for dimension types 'bands' and 'temporal'.""")

    @callsite
    def dimension_labels(self, dimension: str):
        if dimension not in self.metadata.dimension_names():
            raise OpenEOApiException(status_code=400, code="DimensionNotAvailable", message=
                """Dimension with name '{}' does not exist""".format(dimension))

        if self.metadata.has_temporal_dimension() and self.metadata.temporal_dimension.name == dimension:
            return sorted(set(map(lambda k: k.instant, self.pyramid.levels[self.pyramid.max_zoom].collect_keys())))
        elif self.metadata.has_band_dimension() and self.metadata.band_dimension.name == dimension:
            return self.metadata.band_names
        else:
            raise OpenEOApiException(status_code=400, code="DimensionNotAvailable", message=
                """'dimension_labels' is only supported for dimension types 'bands' and 'temporal'.""")

    @callsite
    def rename_labels(self, dimension: str, target: list, source: list=None) -> 'GeopysparkDataCube':
        """ Renames the labels of the specified dimension in the data cube from source to target.

            :param dimension: Dimension name
            :param target: The new names for the labels.
            :param source: The names of the labels as they are currently in the data cube.

            :return: An GeopysparkDataCube instance
        """
        return GeopysparkDataCube(
            pyramid=self.pyramid,
            metadata=self.metadata.rename_labels(dimension,target,source)
        )

    @classmethod
    def _mapTransform(cls, layoutDefinition, spatialKey) -> SpatialExtent:
        ex = layoutDefinition.extent
        x_range = ex.xmax - ex.xmin
        xinc = x_range / layoutDefinition.tileLayout.layoutCols
        yrange = ex.ymax - ex.ymin
        yinc = yrange / layoutDefinition.tileLayout.layoutRows
        return SpatialExtent(
            top=ex.ymax - yinc * spatialKey.row,
            bottom=ex.ymax - yinc * (spatialKey.row + 1),
            right=ex.xmin + xinc * (spatialKey.col + 1),
            left=ex.xmin + xinc * spatialKey.col,
            height=layoutDefinition.tileLayout.tileCols,
            width=layoutDefinition.tileLayout.tileRows
        )

    @classmethod
    def _numpy_to_xarraydatacube(
            cls,
            bands_numpy: np.ndarray, extent: SpatialExtent,
            band_coordinates: List[str],
            time_coordinates: pd.DatetimeIndex = None
    ) -> XarrayDataCube:
        """
        Converts a numpy array representing a tile to an XarrayDataCube by adding coordinates and dimension labels.

        :param bands_numpy:
            The numpy array with shape = (a,b,c,d).
            With,
                a: time     (#dates) (if exists)
                b: bands    (#bands) (if exists)
                c: y-axis   (#cells)
                d: x-axis   (#cells)
            E.g. (5,2,256,256) has tiles of 256x256 cells, each with 2 bands for 5 given dates.
        :param extent:
            The SpatialExtent of the tile in order to calculate the coordinates for the x and y dimensions.
            If None then the resulting xarray will have no x,y coordinates.
            E.g. SpatialExtent(bottom: 140, top: 145, left: 60, right: 65, height: 256, width: 256)
        :param band_coordinates: A list of band names to act as coordinates for the band dimension (if exists).
        :param time_coordinates: A list of dates to act as coordinates for the time dimension (if exists).
        :return: An XarrayDatacube containing the given numpy array with the correct labels and coordinates.
        """

        coords = {}
        dims: tuple = ("bands", "y", "x")

        # time coordinates if exists
        if len(bands_numpy.shape) == 4:
            #we have a temporal dimension
            coords = {'t':time_coordinates}
            dims = ('t' ,'bands','y', 'x')

        # Set the band names as xarray coordinates if exists.
        if band_coordinates:
            # TODO: also use the band dimension name (`band_dimension.name`) instead of hardcoded "bands"?
            coords['bands'] = band_coordinates
            # Make sure the numpy array has the right shape.
            band_count = bands_numpy.shape[dims.index('bands')]
            if band_count != len(band_coordinates):
                raise OpenEOApiException(
                    status_code=400,
                    message="""In run_udf, the data has {b} bands, while the 'bands' dimension has {len_dim} labels.
                These labels were set on the dimension: {labels}. Please investigate if dimensions and labels are correct. The mismatch occured for {extent} and {time}.""".format(
                        b=band_count, len_dim=len(band_coordinates), labels=str(band_coordinates), extent = str(extent), time = time_coordinates
                    ),
                )

        # Set the X and Y coordinates.
        # this is tricky because if apply_neighborhood is used, then extent is the area without overlap
        # in addition the coordinates are computed to cell center.
        #
        # VERY IMPORTANT NOTE: building x,y coordinates assumes that extent and bands_numpy is compatible
        # as if it is concatenating an image:
        #  * spatial dimension order is [y,x] <- row-column order
        #  * origin is upper left corner
        #
        # NOTE.2.: for optimization reasons the y coordinate is computed decreasing instead of flipping the datacube (expensive)
        # NOTE.3.: if extent is None, no coordinates will be generated (UDF's dominantly don't use x&y)
        if extent is not None:
            gridx = (extent.right - extent.left) / extent.width
            gridy = (extent.top - extent.bottom) / extent.height
            xdelta = gridx * 0.5 * (bands_numpy.shape[-1] - extent.width)
            ydelta = gridy * 0.5 * (bands_numpy.shape[-2] - extent.height)
            xmin = extent.left - xdelta
            xmax = extent.right + xdelta
            ymin = extent.bottom - ydelta
            ymax = extent.top + ydelta
            coords["x"] = np.linspace(xmin + 0.5 * gridx, xmax - 0.5 * gridx, bands_numpy.shape[-1], dtype=np.float32)
            coords["y"] = np.linspace(ymax - 0.5 * gridy, ymin + 0.5 * gridy, bands_numpy.shape[-2], dtype=np.float32)

        the_array = xr.DataArray(bands_numpy, coords=coords,dims=dims,name="openEODataChunk")
        return XarrayDataCube(the_array)

    @callsite
    def apply_tiles_spatiotemporal(
        self,
        udf_code: str,
        udf_context: Optional[dict] = None,
        runtime: str = "Python",
        overlap_x: int = 0,
        overlap_y: int = 0,
        node_id: Optional[str] = None,
        temporal_window_size: Optional[relativedelta] = None,
        temporal_window_overlap: Optional[relativedelta] = None,
    ) -> "GeopysparkDataCube":
        """
        Group tiles by SpatialKey, then apply a Python function to every group of tiles.
        :param udf_code: A string containing a Python function that handles groups of tiles, each labeled by date.
        :param temporal_window_size: If set, additionally group tiles in consecutive, calendar-aligned temporal windows
            of this size (see `openeogeotrellis.util.temporal_windows`), instead of the full time dimension.
        :param temporal_window_overlap: Extend each temporal window with this duration on both sides.
            The UDF results are cropped to the window again, and windows without data of their own produce no output.
        :return: The original data cube with its tiles transformed by the function.
        """

        # Early compile to detect syntax errors
        _log.info(f"[apply_tiles_spatiotemporal] Setting up for running UDF {str_truncate(udf_code, width=1000)!r}")
        _ = compile(source=udf_code, filename='UDF.py', mode='exec')

        def temporal_windows(bounds: gps.Bounds) -> Optional[TemporalWindows]:
            """Temporal windows anchored at the start of a pyramid level (None for the full time dimension)."""
            if temporal_window_size is None:
                return None
            start = bounds.minKey.instant
            if self.metadata.has_temporal_dimension() and self.metadata.temporal_dimension.extent:
                extent_start = self.metadata.temporal_dimension.extent[0]
                if extent_start:
                    start = min(start, to_datetime_naive(extent_start))
            try:
                windows = TemporalWindows.covering(
                    start, bounds.maxKey.instant, temporal_window_size, overlap=temporal_window_overlap
                )
            except ValueError as e:
                parameter = "overlap" if "overlap" in str(e) else "size"
                raise ProcessParameterInvalidException(
                    parameter=parameter, process="apply_neighborhood", reason=str(e)
                ) from e
            _log.info(f"[apply_tiles_spatiotemporal] {windows!r} of size {temporal_window_size}")
            return windows

        if runtime == "Python-Jep":
            band_names = []
            if self.metadata.has_band_dimension():
                band_names = self.metadata.band_dimension.band_names
            new_bands: Optional[str] = None

            def rdd_function(rdd, level):
                nonlocal new_bands  # TODO: Get rid of nonlocal usage
                jvm = gps.get_spark_context()._jvm
                udf = jvm.org.openeo.geotrellis.udf.Udf
                bounds = float_cube.pyramid.levels[level].layer_metadata.bounds
                windows = temporal_windows(bounds)
                if windows is not None:
                    first_label = windows.window_start(bounds.minKey.instant)
                    if first_label < bounds.minKey.instant:
                        earliest_window_start.append(first_label)
                if windows is None:
                    tup = udf.runUserCodeSpatioTemporalWithBands(
                        udf_code, rdd, band_names, udf_context, overlap_x, overlap_y
                    )
                else:
                    tup = udf.runUserCodeSpatioTemporalWindowsWithBands(
                        udf_code,
                        rdd,
                        band_names,
                        udf_context,
                        overlap_x,
                        overlap_y,
                        *windows.to_jvm_args(),
                        False,
                    )
                if new_bands:
                    assert new_bands == list(tup._2())
                new_bands = list(tup._2())
                return tup._1()

            earliest_window_start = []
            float_cube = self.apply_to_levels(lambda layer: self._convert_celltype(layer, "float32"))
            ret = float_cube._apply_to_levels_geotrellis_rdd(rdd_function, self.metadata, gps.LayerType.SPACETIME)
            if new_bands:
                self.metadata.band_dimension.bands = [Band(b) for b in new_bands]
            if earliest_window_start and isinstance(ret.metadata, GeopysparkCubeMetadata):
                # A UDF that drops the time dimension labels its result with the window start
                ret.metadata = ret.metadata.with_extended_temporal_extent_start(min(earliest_window_start))
            return ret

        @ensure_executor_logging
        def tile_function(
            metadata: Metadata,
            openeo_metadata: GeopysparkCubeMetadata,
            windows: Optional[TemporalWindows],
            tiles: Tuple[Tuple[gps.SpatialKey, int], List[Tuple[SpaceTimeKey, Tile]]],
        ) -> "List[Tuple[SpaceTimeKey, Tile]]":
            spatial_key, window = tiles[0]
            tile_list = list(tiles[1])
            if windows is not None and not any(windows.contains(window, key.instant) for key, _ in tile_list):
                # Only overlap data, nothing to output for this window
                return []
            # Sort by instant
            tile_list.sort(key=lambda tup: tup[0].instant)
            extent = GeopysparkDataCube._mapTransform(metadata.layout_definition, tile_list[0][0])
            band_coordinates = (
                openeo_metadata.band_dimension.band_names if openeo_metadata.has_band_dimension() else None
            )

            dates = map(lambda t: t[0].instant, tile_list)
            arrays = list(map(lambda t: t[1].cells, tile_list))

            # check if all elements in arrays have the same shape, if not, log a warning and create a new list retaining only elements with most common shape
            shapes = [a.shape for a in arrays]
            most_common_shape = max(set(shapes), key=shapes.count)
            if len(set(shapes)) > 1:
                _log.warning(
                    f"run_udf: Not all tiles have the same shape. Shapes found: {set(shapes)}. Only using tiles with shape {most_common_shape} for further processing."
                )
                arrays = [a for a in arrays if a.shape == most_common_shape]
                dates = [date for i, date in enumerate(dates) if shapes[i] == most_common_shape]
            multidim_array = np.array(arrays)

            datacube: XarrayDataCube = GeopysparkDataCube._numpy_to_xarraydatacube(
                multidim_array,
                extent=extent,
                band_coordinates=band_coordinates,
                time_coordinates=pd.DatetimeIndex(dates),
            )

            data = UdfData(proj={"EPSG": CRS.from_user_input(metadata.crs).to_epsg()}, datacube_list=[datacube], user_context=udf_context)
            _log.debug(f"[apply_tiles_spatiotemporal] running UDF {str_truncate(udf_code, width=1000)!r} on {datacube!r} with context {udf_context}")
            result_data = run_udf_code(code=udf_code, data=data, node_id=node_id)
            cubes = result_data.get_datacube_list()
            if len(cubes) != 1:
                raise ValueError(f"The provided UDF should return one datacube, but got: {result_data}")
            result_array: xr.DataArray = cubes[0].array
            _log.debug(f"[apply_tiles_spatiotemporal] UDF resulted in {result_array}!r")
            if "t" in result_array.dims:
                result_array = result_array.transpose(*("t", "bands", "y", "x"))
                # TODO remove check on shape once we drop support for old xarray
                return [
                    (
                        SpaceTimeKey(col=spatial_key.col, row=spatial_key.row, instant=pd.Timestamp(timestamp)),
                        Tile(
                            array_slice.values[0] if len(array_slice.values.shape) == 4 else array_slice.values,
                            CellType.FLOAT32,
                            tile_list[0][1].no_data_value,
                        ),
                    )
                    for timestamp, array_slice in result_array.groupby("t")
                    # Drop the overlap (also present in the neighbouring windows)
                    if windows is None or windows.overlap is None or windows.contains(window, pd.Timestamp(timestamp))
                ]
            else:
                result_array = result_array.transpose(*("bands", "y", "x"))
                # Time dimension was reduced: label with the window start (or an arbitrary date for the full time dimension)
                instant = (
                    windows.start(window)
                    if windows is not None
                    else datetime.datetime.fromisoformat("2020-01-01T00:00:00")
                )
            return [
                (
                    SpaceTimeKey(col=spatial_key.col, row=spatial_key.row, instant=instant),
                    Tile(result_array.values, CellType.FLOAT32, tile_list[0][1].no_data_value),
                )
            ]

        def rdd_function(openeo_metadata: GeopysparkCubeMetadata, rdd: TiledRasterLayer) -> TiledRasterLayer:
            converted = rdd.convert_data_type(CellType.FLOAT32)
            float_rdd = converted.to_numpy_rdd()

            b = rdd.layer_metadata.bounds
            windows = temporal_windows(b)

            def to_group_keys(tile: Tuple[SpaceTimeKey, Tile]):
                key: SpaceTimeKey = tile[0]
                spatial_key = gps.SpatialKey(key.col, key.row)
                if windows is None:
                    return [((spatial_key, 0), (key, tile[1]))]
                return [((spatial_key, i), (key, tile[1])) for i in windows.indices(key.instant)]

            rows = b.maxKey.row - b.minKey.row + 1
            partitions = (b.maxKey.col - b.minKey.col + 1) * (rows)

            def partitionByKey(group_key):
                """
                Try having one partition per timeseries to bring memory to a minimum
                """
                spatialkey, _ = group_key
                try:
                    return rows * (spatialkey.col-b.minKey.col) + (spatialkey.row-b.minKey.row)
                except Exception as e:
                    import pyspark
                    hashPartitioner = pyspark.rdd.portable_hash
                    return hashPartitioner(tuple)

            # Group all tiles by SpatialKey (and temporal window). Save the SpaceTimeKey in the value with the Tile.
            spatially_grouped = float_rdd.flatMap(to_group_keys).groupByKey(
                numPartitions=partitions, partitionFunc=partitionByKey
            )

            # Apply the tile_function to all tiles with the same spatial key (and temporal window).
            numpy_rdd = spatially_grouped.flatMap(
                log_memory(partial(tile_function, rdd.layer_metadata, openeo_metadata, windows))
            )

            # Convert the result back to a TiledRasterLayer.
            metadata = GeopysparkDataCube._transform_metadata(rdd.layer_metadata, cellType=CellType.FLOAT32)
            if windows is not None:
                # A UDF that drops the time dimension labels its result with the window start,
                # which can be before the first input time step.
                first_label = windows.window_start(b.minKey.instant)
                if first_label < b.minKey.instant:
                    metadata_dict = metadata.to_dict()
                    metadata_dict["bounds"]["minKey"]["instant"] = _convert_to_unix_time(first_label)
                    metadata = Metadata.from_dict(metadata_dict)
                    earliest_window_start.append(first_label)
            _log.info(f"apply_neighborhood created datacube {metadata}")
            return gps.TiledRasterLayer.from_numpy_rdd(gps.LayerType.SPACETIME, numpy_rdd, metadata)

        updated_cube_metadata = self.metadata
        if re.search(r"^def\s+apply_metadata\s*\(", udf_code, re.MULTILINE) and runtime.lower() != "python-jep":
            updated_cube_metadata = self.apply_metadata(udf_code, udf_context)
        earliest_window_start = []
        result = self.apply_to_levels(partial(rdd_function, self.metadata), updated_cube_metadata)
        if earliest_window_start and isinstance(result.metadata, GeopysparkCubeMetadata):
            result.metadata = result.metadata.with_extended_temporal_extent_start(min(earliest_window_start))
        return result

    @callsite
    def chunk_polygon(
        self,
        reducer: Union[ProcessGraphVisitor, Dict],
        # TODO: it's wrong to use MultiPolygon as a collection of polygons. MultiPolygons should be handled as single, atomic "features"
        #       also see https://github.com/Open-EO/openeo-python-driver/issues/288
        chunks: MultiPolygon,
        mask_value: float,
        env: EvalEnv,
        context: Optional[dict] = None,
    ) -> "GeopysparkDataCube":
        # TODO: rename this to `apply_polygon`
        from openeogeotrellis.backend import GeoPySparkBackendImplementation

        if isinstance(reducer, dict):
            reducer = GeoPySparkBackendImplementation.accept_process_graph(reducer)
        if isinstance(chunks, Polygon):
            chunks = [chunks]
        elif isinstance(chunks, MultiPolygon):
            chunks: List[Polygon] = chunks.geoms
        else:
            raise ValueError(f"Invalid type for `chunks`: {type(chunks)}")
        if mask_value is not None:
            mask_value = float(mask_value)

        jvm = get_jvm()

        result_collection = None
        if isinstance(reducer, SingleNodeUDFProcessGraphVisitor):
            udf, udf_context = self._extract_udf_code_and_context(process=reducer, context=context, env=env)
            # Polygons should use the same projection as the rdd.
            # TODO Usage of GeometryCollection should be avoided. It's abused here like a FeatureCollection,
            #       but a GeometryCollections is conceptually just single "feature".
            #       What you want here is proper support for FeatureCollections or at least a list of individual geometries.
            #       also see https://github.com/Open-EO/openeo-python-driver/issues/71, https://github.com/Open-EO/openeo-python-driver/issues/288
            reprojected_polygons: jvm.org.openeo.geotrellis.ProjectedPolygons \
                = to_projected_polygons(jvm, GeometryCollection(chunks))
            band_names = self.metadata.band_dimension.band_names

            def rdd_function(rdd, _zoom):
                return jvm.org.openeo.geotrellis.udf.Udf.runChunkPolygonUserCode(
                    udf, rdd, reprojected_polygons, band_names, udf_context, mask_value
                )

            # All JEP implementation work with float cell types.
            float_cube = self.apply_to_levels(lambda layer: self._convert_celltype(layer, "float32"))
            result_collection = float_cube._apply_to_levels_geotrellis_rdd(
                rdd_function, self.metadata, gps.LayerType.SPACETIME
            )
        else:
            # Use OpenEOProcessScriptBuilder.
            raise NotImplementedError()
        return result_collection

    @callsite
    def reduce_dimension(
        self,
        reducer: Union[ProcessGraphVisitor, Dict],
        *,
        dimension: str,
        context: Optional[dict] = None,
        env: EvalEnv,
        binary=False,
    ) -> "GeopysparkDataCube":
        from openeogeotrellis.backend import GeoPySparkBackendImplementation

        if isinstance(reducer, dict):
            datatype = self.get_max_level().layer_metadata.cell_type
            reducer = GeoPySparkBackendImplementation.accept_process_graph(reducer, default_input_parameter="data",
                                                                           default_input_datatype=datatype)

        if isinstance(reducer, SingleNodeUDFProcessGraphVisitor):
            udf, udf_context = self._extract_udf_code_and_context(process=reducer, context=context, env=env)
            runtime = reducer.udf_args.get("runtime", "Python")
            result_collection = self._run_udf_dimension(
                udf=udf, udf_context=udf_context, dimension=dimension, runtime=runtime, node_id=reducer.node_id
            )
        elif self.metadata.has_band_dimension() and dimension == self.metadata.band_dimension.name:
            result_collection = self._apply_bands_dimension(reducer, context)
        elif self.metadata.has_temporal_dimension() and dimension == self.metadata.temporal_dimension.name:
            pysc = gps.get_spark_context()
            reducer_context = context if isinstance(context, dict) else {}
            if self.pyramid.layer_type != gps.LayerType.SPATIAL and all(
                l.srdd.rdd().metadata().bounds().nonEmpty() for l in self.pyramid.levels.values()
            ):
                result_collection = self._apply_to_levels_geotrellis_rdd(
                    lambda rdd, level: pysc._jvm.org.openeo.geotrellis.OpenEOProcesses().reduceTimeDimension(
                        rdd, reducer.builder, reducer_context
                    ),
                    target_type=gps.LayerType.SPATIAL,
                )
            else:
                result_collection = self._apply_to_levels_geotrellis_rdd(
                    lambda rdd, level: pysc._jvm.org.openeo.geotrellis.OpenEOProcesses().applyTimeDimension(
                        rdd, reducer.builder, reducer_context
                    )
                )
        else:
            raise FeatureUnsupportedException(
                "Unsupported combination of reducer %s and dimension %s." % (reducer, dimension))
        if result_collection is not None:
            result_collection.metadata = result_collection.metadata.reduce_dimension(dimension)
            if self.metadata.has_temporal_dimension() and dimension == self.metadata.temporal_dimension.name and self.pyramid.layer_type != gps.LayerType.SPATIAL:
                result_collection = result_collection.apply_to_levels(lambda rdd:  rdd.to_spatial_layer() if rdd.layer_type != gps.LayerType.SPATIAL else rdd)
        return result_collection

    def _run_udf_dimension(
        self, udf: str, udf_context: dict, dimension: str, runtime: str = "Python", node_id: Optional[str] = None
    ):
        if not isinstance(udf, str):
            raise ValueError("The 'run_udf' process requires at least a 'udf' string argument, but got: '%s'." % udf)
        if self.metadata.has_temporal_dimension() and dimension == self.metadata.temporal_dimension.name:
            # EP-2760 a special case of reduce where only a single udf based callback is provided. The more generic case is not yet supported.
            return self.apply_tiles_spatiotemporal(
                udf_code=udf, udf_context=udf_context, runtime=runtime, node_id=node_id
            )
        elif self.metadata.has_band_dimension() and dimension == self.metadata.band_dimension.name:
            return self.apply_tiles(udf_code=udf, context=udf_context, runtime=runtime, node_id=node_id)
        else:
            raise FeatureUnsupportedException(f"reduce_dimension with UDF along dimension {dimension} is not supported")

    @callsite
    def apply_tiles(
        self,
        udf_code: str,
        context={},
        runtime="python",
        overlap_x: int = 0,
        overlap_y: int = 0,
        node_id: Optional[str] = None,
    ) -> "GeopysparkDataCube":
        """Apply a function to the given set of bands in this image collection."""
        #TODO apply .bands(bands)

        # Early compile to detect syntax errors
        _log.info(f"[apply_tiles] setting up for running UDF {str_truncate(udf_code, width=1000)!r}")
        _ = compile(source=udf_code, filename='UDF.py', mode='exec')

        if runtime == 'Python-Jep':
            band_names = self.metadata.band_dimension.band_names
            new_bands: Optional[str] = None

            def rdd_function(rdd, _zoom):
                nonlocal new_bands  # TODO: Get rid of nonlocal usage
                jvm = gps.get_spark_context()._jvm
                udf = jvm.org.openeo.geotrellis.udf.Udf
                tup = udf.runUserCodeWithBands(udf_code, rdd, band_names, context, overlap_x, overlap_y)
                if new_bands:
                    assert new_bands == list(tup._2())
                new_bands = list(tup._2())
                return tup._1()

            # All JEP implementation work with the float datatype.
            float_cube = self.apply_to_levels(lambda layer: self._convert_celltype(layer, "float32"))
            ret = float_cube._apply_to_levels_geotrellis_rdd(rdd_function, self.metadata, gps.LayerType.SPACETIME)
            if new_bands:
                self.metadata.band_dimension.bands = [Band(b) for b in new_bands]

            return ret
        else:
            def rdd_function(openeo_metadata: GeopysparkCubeMetadata, rdd: TiledRasterLayer):
                """
                Apply a user defined function to every tile in a TiledRasterLayer
                and return the transformed TiledRasterLayer.
                """

                @ensure_executor_logging
                def tile_function(metadata: Metadata,
                                  openeo_metadata: GeopysparkCubeMetadata,
                                  geotrellis_tile: Tuple[SpaceTimeKey, Tile]
                                  ) -> 'Tuple[SpaceTimeKey, Tile]':
                    """
                    Apply a user defined function to a geopyspark.geotrellis.Tile and return the transformed tile.
                    """

                    # Setup the UDF input data.
                    key = geotrellis_tile[0]
                    extent = GeopysparkDataCube._mapTransform(metadata.layout_definition, key)
                    datacube: XarrayDataCube = GeopysparkDataCube._numpy_to_xarraydatacube(
                        geotrellis_tile[1].cells,
                        extent=extent,
                        band_coordinates=openeo_metadata.band_dimension.band_names if openeo_metadata.has_band_dimension() else None,
                    )

                    if isinstance(key,SpaceTimeKey):
                        datacube.array.attrs = dict( t= key.instant )

                    data = UdfData(proj={"EPSG": CRS.from_user_input(metadata.crs).to_epsg()}, datacube_list=[datacube], user_context=context)

                    tc = TaskContext.get()
                    task_id = "" if tc is None else f"{tc.stageId()}-{tc.partitionId()}"
                    # Run UDF.
                    _log.debug(f"run_udf:{task_id} {str_truncate(udf_code, width=1000)!r} on {data}!r")
                    result_data = run_udf_code(code=udf_code, data=data, node_id=node_id)
                    _log.debug(f"run_udf {task_id} output: {result_data}!r")

                    # Handle the resulting xarray datacube.
                    cubes: List[XarrayDataCube] = result_data.get_datacube_list()
                    if len(cubes) != 1:
                        raise ValueError("The provided UDF should return one datacube, but got: " + str(cubes))
                    result_array: xr.DataArray = cubes[0].array
                    _log.debug(f"run_udf: result dimensions: {result_array.dims}")
                    result_tile = Tile(result_array.values,
                                       geotrellis_tile[1].cell_type,
                                       geotrellis_tile[1].no_data_value)
                    return (key, result_tile)

                # Convert TiledRasterLayer to PySpark RDD to access the Scala RDD cell values in Python.
                numpy_rdd = rdd.convert_data_type(CellType.FLOAT32).to_numpy_rdd()

                # Apply the UDF to every tile in the RDD.
                # Note rdd_metadata variable:
                # if rdd.layer_metadata is passed directly in lambda function it will try to serialize the entire rdd!
                rdd_metadata = rdd.layer_metadata
                numpy_rdd = numpy_rdd.map(
                    log_memory(partial(tile_function, rdd_metadata, openeo_metadata)),
                    preservesPartitioning=True
                )

                # Return the result back as a TiledRasterLayer.
                metadata = GeopysparkDataCube._transform_metadata(rdd.layer_metadata, cellType=CellType.FLOAT32)
                return gps.TiledRasterLayer.from_numpy_rdd(rdd.layer_type, numpy_rdd, metadata)

        updated_cube_metadata = self.metadata
        if ("apply_metadata" in udf_code):
            updated_cube_metadata = self.apply_metadata(udf_code, context)
        # Apply the UDF to every tile for every zoom level of the pyramid.
        return self.apply_to_levels(partial(rdd_function, self.metadata),updated_cube_metadata)

    def aggregate_time(self, temporal_window, aggregationfunction) -> Series :
        #group keys
        #reduce
        pass

    @callsite
    def aggregate_temporal(
        self, intervals: List, labels: List, reducer, dimension: str = None, context: Optional[dict] = None, reduce = True
    ) -> "GeopysparkDataCube":
        """Computes a temporal aggregation based on an array of date and/or time intervals.

        Calendar hierarchies such as year, month, week etc. must be transformed into specific intervals by the clients. For each interval, all data along the dimension will be passed through the reducer. The computed values will be projected to the labels, so the number of labels and the number of intervals need to be equal.

        If the dimension is not set, the data cube is expected to only have one temporal dimension.

        :param intervals: Left-closed temporal intervals, which are allowed to overlap. Each temporal interval in the array has exactly two elements:
                            The first element is the start of the temporal interval. The specified instance in time is included in the interval.
                            The second element is the end of the temporal interval. The specified instance in time is excluded from the interval.
        :param labels: Labels for the intervals. The number of labels and the number of groups need to be equal.
        :param reducer: A reducer to be applied on all values along the specified dimension. The reducer must be a callable process (or a set processes) that accepts an array and computes a single return value of the same type as the input values, for example median.
        :param dimension: The temporal dimension for aggregation. All data along the dimension will be passed through the specified reducer. If the dimension is not set, the data cube is expected to only have one temporal dimension.

        :return: A data cube containing  a result for each time window
        """
        reformat_date = lambda d : pd.to_datetime(d).strftime('%Y-%m-%dT%H:%M:%SZ')
        date_list = []
        for interval in intervals:
            if isinstance(interval,str):
                date_list.append(interval)
            else:
                for date in interval:
                    date_list.append(date)
        intervals_iso = [ reformat_date(date) for date in date_list  ]
        if(labels is not None):
            labels_iso = list(map(lambda l:pd.to_datetime(l).strftime('%Y-%m-%dT%H:%M:%SZ'), labels))
        else:
            labels_iso = [ reformat_date(i[0]) for i in intervals]


        pysc = gps.get_spark_context()
        from openeogeotrellis.backend import GeoPySparkBackendImplementation
        if isinstance(reducer, dict):
            datatype = self.get_max_level().layer_metadata.cell_type
            reducer = GeoPySparkBackendImplementation.accept_process_graph(reducer, default_input_parameter="data",
                                                                           default_input_datatype=datatype)

        if isinstance(reducer, str):
            #deprecated codepath: only single process reduces
            pysc = gps.get_spark_context()
            mapped_keys = self._apply_to_levels_geotrellis_rdd(
                lambda rdd,level: pysc._jvm.org.openeo.geotrellis.OpenEOProcesses().mapInstantToInterval(rdd,intervals_iso,labels_iso))
            reducer = self._normalize_temporal_reducer(dimension, reducer)
            return mapped_keys.apply_to_levels(lambda rdd: rdd.aggregate_by_cell(reducer))
        elif isinstance(reducer, GeotrellisTileProcessGraphVisitor):
            def aggregate(rdd,level):
                pr = pysc._jvm.org.openeo.geotrellis.OpenEOProcesses()
                band_names = []
                if self.metadata.has_band_dimension():
                    band_names = self.metadata.band_names
                else:
                    band_names = ["band_unnamed"]
                wrapped = pr.wrapCube(rdd)
                wrapped.openEOMetadata().setBandNames(band_names)
                return pr.aggregateTemporal(wrapped, intervals_iso, labels_iso, reducer.builder, context if isinstance(context, dict) else {}, reduce)

            return self._apply_to_levels_geotrellis_rdd(aggregate)
        else:
            raise FeatureUnsupportedException("Unsupported type of reducer in aggregate_temporal: " + str(reducer))


    @classmethod
    def _transform_metadata(cls, layer_or_metadata, cellType = None):
        layer = None
        if hasattr(layer_or_metadata,'layer_metadata'):
            layer=layer_or_metadata
            metadata=layer_or_metadata.layer_metadata
        else:
            metadata=layer_or_metadata

        output_metadata_dict = metadata.to_dict()
        if cellType != None:
            output_metadata_dict['cellType'] = CellType.FLOAT32
        metadata= Metadata.from_dict(output_metadata_dict)
        if layer is not None:
            layer.layer_metadata = metadata
            return layer
        else:
            return metadata

    def _aggregate_over_time_numpy(self, reducer: Callable[[Iterable[Tile]], Tile]) -> 'GeopysparkDataCube':
        """
        Aggregate over time.
        :param reducer: a function that reduces n Tiles to a single Tile
        :return:
        """
        def aggregate_temporally(layer):
            grouped_numpy_rdd = layer.to_spatial_layer().convert_data_type(CellType.FLOAT32).to_numpy_rdd().groupByKey()
            composite = grouped_numpy_rdd.mapValues(reducer)
            metadata = GeopysparkDataCube._transform_metadata(layer.layer_metadata, cellType=CellType.FLOAT32)
            return TiledRasterLayer.from_numpy_rdd(gps.LayerType.SPATIAL, composite, metadata)

        return self.apply_to_levels(aggregate_temporally)


    @callsite
    def merge_cubes(self, other: 'GeopysparkDataCube', overlaps_resolver:str=None):
        #we may need to align datacubes automatically?
        #other_pyramid_levels = {k: l.tile_to_layout(layout=self.pyramid.levels[k]) for k, l in other.pyramid.levels.items()}
        pysc = gps.get_spark_context()

        leftBandNames = []
        rightBandNames = []
        if self.metadata.has_band_dimension():
            leftBandNames = self.metadata.band_names
        else:
            leftBandNames = [ "left_band_unnamed"]

        if other.metadata.has_band_dimension():
            rightBandNames = other.metadata.band_names
        else:
            rightBandNames = [ "right_band_unnamed"]


        if other.pyramid.levels.keys() != self.pyramid.levels.keys():
            raise OpenEOApiException(message="Trying to merge two cubes with different levels, perhaps you had to use 'resample_cube_spatial'? Levels of this cube: " + str(self.pyramid.levels.keys()) +
                                             " are merged with %s" % str(other.pyramid.levels.keys()))

        if overlaps_resolver is None:
            # TODO: checking for overlap should also consider spatial extent and temporal extent, not only bands #479
            intersection = [value for value in leftBandNames if value in rightBandNames]
            if len(intersection) > 0:
                # Spec: https://github.com/Open-EO/openeo-processes/blob/0dd3ab0d81f67506547136532af39b5c9a16771e/merge_cubes.json#L83-L87
                raise OpenEOApiException(
                    status_code=400,
                    code="OverlapResolverMissing",
                    message=f"merge_cubes: Overlapping data cubes, but no overlap resolver has been specified."
                    + f" Either set an overlaps_resolver or rename the bands."
                    + f" Left names: {leftBandNames}, right names: {rightBandNames}.",
                )

        pr = pysc._jvm.org.openeo.geotrellis.OpenEOProcesses()
        if self._is_spatial() and other._is_spatial():
            def merge(rdd,other,level):
                left = pr.wrapCube(rdd)
                left.openEOMetadata().setBandNames(leftBandNames)
                right = pr.wrapCube(other.pyramid.levels[level].srdd.rdd())
                right.openEOMetadata().setBandNames(rightBandNames)
                return pr.mergeSpatialCubes(
                    left,
                    right,
                    overlaps_resolver
                )
            merged_data = self._apply_to_levels_geotrellis_rdd(
                lambda rdd, level:merge(rdd,other,level)

            )
        elif self._is_spatial():
            def merge(rdd, other, level):
                left = pr.wrapCube(other.pyramid.levels[level].srdd.rdd())
                left.openEOMetadata().setBandNames(rightBandNames)
                right = pr.wrapCube(rdd)
                right.openEOMetadata().setBandNames(leftBandNames)
                return pr.mergeCubes_SpaceTime_Spatial(
                    left,
                    right,
                    overlaps_resolver,
                    True  # swapOperands
                )

            merged_data = self._apply_to_levels_geotrellis_rdd(
                lambda rdd, level: merge(rdd, other, level),
                target_type=gps.LayerType.SPACETIME
            )
        elif other._is_spatial():
            def merge(rdd, other, level):
                left = pr.wrapCube(rdd)
                left.openEOMetadata().setBandNames(leftBandNames)
                right = pr.wrapCube(other.pyramid.levels[level].srdd.rdd())
                right.openEOMetadata().setBandNames(rightBandNames)
                return pr.mergeCubes_SpaceTime_Spatial(
                    left,
                    right,
                    overlaps_resolver,
                    False  # swapOperands
                )

            merged_data = self._apply_to_levels_geotrellis_rdd(
                lambda rdd, level: merge(rdd, other, level),
                target_type=gps.LayerType.SPACETIME,
            )
        else:
            def merge(rdd,other,level):
                left = pr.wrapCube(rdd)
                left.openEOMetadata().setBandNames(leftBandNames)
                right = pr.wrapCube(other.pyramid.levels[level].srdd.rdd())
                right.openEOMetadata().setBandNames(rightBandNames)
                return pr.mergeCubes(
                    left,
                    right,
                    overlaps_resolver
                )

            merged_data=self._apply_to_levels_geotrellis_rdd(
                lambda rdd, level:merge(rdd,other,level)
            )

        if self.metadata.has_band_dimension() and other.metadata.has_band_dimension():
            for iband in other.metadata.bands:
                if iband.name not in merged_data.metadata.band_names:
                    merged_data.metadata = merged_data.metadata.append_band(iband)

        if merged_data.get_max_level().layer_type != gps.LayerType.SPATIAL and (
            self.metadata.has_temporal_dimension() or other.metadata.has_temporal_dimension()
        ):
            if self.metadata.has_temporal_dimension() and other.metadata.has_temporal_dimension():
                self_lower, self_upper = self.metadata.temporal_dimension.extent
                other_lower, other_upper = other.metadata.temporal_dimension.extent
                temporal_extent = (
                    min([self_lower, other_lower]),
                    max([self_upper, other_upper]),
                )  # compared lexicographically
            else:
                temporal_extent = (
                    self.metadata.temporal_dimension.extent
                    if self.metadata.has_temporal_dimension()
                    else other.metadata.temporal_dimension.extent
                )

            merged_data.metadata = merged_data.metadata.with_temporal_extent(
                temporal_extent,
                allow_adding_dimension=True,
            )

        if other.metadata.spatial_extent:
            other_bbox = BoundingBox.from_dict(other.metadata.spatial_extent)
            if self.metadata.spatial_extent:
                merged_bbox = BoundingBox.from_dict(self.metadata.spatial_extent).union(other_bbox)
            else:
                merged_bbox = other_bbox
            merged_data.metadata = merged_data.metadata.filter_bbox(**merged_bbox.as_dict())

        return merged_data

    # TODO legacy alias to be removed
    merge = merge_cubes

    @callsite
    def mask_polygon(self, mask: BaseGeometry, srs="EPSG:4326", replacement=None, inside=False) -> "GeopysparkDataCube":
        max_level = self.get_max_level()
        layer_crs = max_level.layer_metadata.crs
        mask_crs = CRS.from_user_input(srs)
        layer_extent = max_level.layer_metadata.extent
        raster_footprint_in_mask_crs = reproject_geometry(
            box(layer_extent.xmin, layer_extent.ymin, layer_extent.xmax, layer_extent.ymax),
            src_crs=layer_crs,
            dst_crs=mask_crs,
        )
        footprint_bounds = raster_footprint_in_mask_crs.bounds
        footprint_buffer = max(
            max(
                footprint_bounds[2] - footprint_bounds[0],
                footprint_bounds[3] - footprint_bounds[1],
            ) * 1e-6,
            1e-12,
        )
        clipped_mask = mask.intersection(raster_footprint_in_mask_crs.buffer(footprint_buffer))
        reprojected_polygon = reproject_geometry(clipped_mask, src_crs=mask_crs, dst_crs=layer_crs)
        if not reprojected_polygon.is_valid:
            _log.warning(f"mask_polygon: Will apply make_valid on reprojected polygon {layer_crs}.")
            reprojected_polygon = shapely.constructive.make_valid(reprojected_polygon, method="structure")
        # TODO should we warn when masking generates an empty collection?
        # TODO: use `replacement` and `inside`
        rasterizer_options = gps.RasterizerOptions()
        return self.apply_to_levels(lambda rdd: rdd.mask(
            reprojected_polygon,
            partition_strategy=None,
            options=rasterizer_options
        ))

    @callsite
    def mask(self, mask: 'GeopysparkDataCube',
             replacement=None) -> 'GeopysparkDataCube':

        replacement = float(replacement) if replacement is not None else None

        jvm = gps.get_spark_context()._jvm
        if self._is_spatial():
            if mask._is_spatial():
                # Both data and mask are spatial
                rasterMask = jvm.org.openeo.geotrellis.OpenEOProcesses().rasterMask_spatial_spatial
            else:
                # Data is spatial, but mask is spacetime: dimension mismatch
                raise OpenEOApiException(
                    status_code=400,
                    # TODO: standard error code for this case? https://github.com/Open-EO/openeo-processes/issues/538
                    code="DimensionMismatch",
                    message="A cube without time dimension cannot be masked with a cube that does have time dimension. You can resolve this by reducing the temporal dimension of your mask.",
                )
        else:
            if mask._is_spatial():
                # Data is spacetime, but mask is spatial: broadcast mask along time dimension
                rasterMask = jvm.org.openeo.geotrellis.OpenEOProcesses().rasterMask_spacetime_spatial
            else:
                # Both data and mask are spacetime
                # TODO: to verify: time dimension (and other dimensions) must be fully aligned to the label level according to the spec
                rasterMask = jvm.org.openeo.geotrellis.OpenEOProcesses().rasterMask

        return self._apply_to_levels_geotrellis_rdd(
            lambda rdd, level: rasterMask(rdd, mask.pyramid.levels[level].srdd.rdd(), replacement)
        )

    def to_scl_dilation_mask(
        self,
        erosion_kernel_size: int,
        mask1_values: List[int],
        mask2_values: List[int],
        kernel1_size: int,
        kernel2_size: int,
    ) -> "GeopysparkDataCube":
        toMask = gps.get_spark_context()._jvm.org.openeo.geotrellis.OpenEOProcesses().toSclDilationMask
        return self._apply_to_levels_geotrellis_rdd(
            lambda rdd, level: toMask(
                rdd,
                erosion_kernel_size,
                mask1_values,
                mask2_values,
                kernel1_size,
                kernel2_size,
            )
        )

    @callsite
    def apply_kernel(self, kernel: np.ndarray, factor=1, border=0, replace_invalid=0):
        # TODO: support border options and replace_invalid
        if border != 0:
            raise ProcessParameterInvalidException(
                parameter='border', process='apply_kernel',
                reason=f'This backend only supports border value 0, not {border!r}.'
            )
        if replace_invalid != 0:
            raise ProcessParameterInvalidException(
                parameter='replace_invalid', process='apply_kernel',
                reason=f'This backend only supports replace_invalid value 0 not {replace_invalid!r}.'
            )

        pysc = gps.get_spark_context()

        #converting a numpy array into a geotrellis tile seems non-trivial :-)
        kernel = factor * kernel.astype(np.float64)
        kernel_tile = Tile.from_numpy_array(kernel, no_data_value=None)
        rdd = pysc.parallelize([(gps.SpatialKey(0,0), kernel_tile)])
        metadata = {'cellType': str(kernel.dtype),
                    'extent': {'xmin': 0.0, 'ymin': 0.0, 'xmax': 1.0, 'ymax': 1.0},
                    'crs': '+proj=longlat +datum=WGS84 +no_defs ',
                    'bounds': {
                        'minKey': {'col': 0, 'row': 0},
                        'maxKey': {'col': 0, 'row': 0}},
                    'layoutDefinition': {
                        'extent': {'xmin': 0.0, 'ymin': 0.0, 'xmax': 1.0, 'ymax': 1.0},
                        'tileLayout': {'tileCols': 5, 'tileRows': 5, 'layoutCols': 1, 'layoutRows': 1}}}
        geopyspark_layer = TiledRasterLayer.from_numpy_rdd(gps.LayerType.SPATIAL, rdd, metadata)
        geotrellis_tile = geopyspark_layer.srdd.rdd().collect()[0]._2().band(0)

        if self.pyramid.layer_type == gps.LayerType.SPACETIME:
            result_collection = self._apply_to_levels_geotrellis_rdd(
                lambda rdd, level: pysc._jvm.org.openeo.geotrellis.OpenEOProcesses().apply_kernel_spacetime(rdd, geotrellis_tile))
        else:
            result_collection = self._apply_to_levels_geotrellis_rdd(
                lambda rdd, level: pysc._jvm.org.openeo.geotrellis.OpenEOProcesses().apply_kernel_spatial(rdd,geotrellis_tile))
        return result_collection


    def apply_metadata(self,udf_code,context):

        pysc = gps.get_spark_context()
        metadata = self.metadata
        _log.info(f"run_udf: detected use of apply_metadata to transform: {self.metadata._orig_metadata}")

        @ensure_executor_logging
        def get_metadata(x):
            return _run_apply_metadata_udf(udf_code, metadata, context)
        metadata_list = pysc.parallelize([0]).map(get_metadata).collect()
        result_metadata: GeopysparkCubeMetadata = metadata_list[0]

        _log.info(f"run_udf: apply_metadata resulted in {result_metadata}")
        if metadata.has_band_dimension() and not result_metadata.has_band_dimension():
            raise ValueError(f"run_udf: apply_metadata function should not remove the band dimension, received metadata: {result_metadata}.")
        if not isinstance(result_metadata, GeopysparkCubeMetadata):
            raise ValueError(f"run_udf: apply_metadata function should retain the type of the input metadata object, received: {result_metadata}.")

        return result_metadata


    @callsite
    def apply_neighborhood(
        self,
        process: dict,
        *,
        size: List[dict],
        overlap: Optional[List[dict]] = None,
        context: Optional[dict] = None,
        env: EvalEnv,
    ) -> "GeopysparkDataCube":
        spatial_dims = self.metadata.spatial_dimensions
        if len(spatial_dims) != 2:
            raise OpenEOApiException(message="Unexpected spatial dimensions in apply_neighborhood,"
                                             " expecting exactly 2 spatial dimensions: %s" % str(spatial_dims))
        x = spatial_dims[0]
        y = spatial_dims[1]
        size_dict = {e["dimension"]: e for e in size}
        overlap_dict = {e["dimension"]: e for e in (overlap or [])}
        if size_dict.get(x.name, {}).get("unit", None) != "px" or size_dict.get(y.name, {}).get("unit", None) != "px":
            raise ProcessParameterInvalidException(
                parameter="size",
                process="apply_neighborhood",
                reason=f"only 'px' is currently supported for spatial window size (got {size!r})",
            )
        sizeX = int(size_dict[x.name]['value'])
        sizeY = int(size_dict[y.name]['value'])

        overlap_x_dict = overlap_dict.get(x.name,{'value': 0, 'unit': 'px'})
        overlap_y_dict = overlap_dict.get(y.name,{'value': 0, 'unit': 'px'})
        if overlap_x_dict.get('unit', None) != 'px' or overlap_y_dict.get('unit', None) != 'px':
            raise ProcessParameterInvalidException(
                parameter="overlap",
                process="apply_neighborhood",
                reason=f"only 'px' is currently supported for spatial overlap (got {overlap!r})",
            )
        jvm = get_jvm()
        overlap_x = int(overlap_x_dict['value'])
        overlap_y = int(overlap_y_dict['value'])
        # TODO: Retile only accepts SpaceTimeKeys
        retiled_collection = self._apply_to_levels_geotrellis_rdd(
            lambda rdd, level: jvm.org.openeo.geotrellis.OpenEOProcesses().retile(rdd, sizeX, sizeY, overlap_x, overlap_y))

        if context and "executor-memoryOverhead" in context:
            retiled_collection = self._checkpoint_rdd(retiled_collection, context)

        retiled_metadata: Metadata = retiled_collection.pyramid.levels[retiled_collection.pyramid.max_zoom].layer_metadata
        retiled_tile_layout = retiled_metadata.tile_layout

        from openeogeotrellis.backend import GeoPySparkBackendImplementation

        process = GeoPySparkBackendImplementation.accept_process_graph(process)
        temporal_size = temporal_overlap = None
        has_time_dim = self.metadata.has_temporal_dimension()
        if has_time_dim:
            temporal_size = size_dict.get(self.metadata.temporal_dimension.name,None)
            temporal_overlap = overlap_dict.get(self.metadata.temporal_dimension.name, None)

        result_collection = None
        if isinstance(process, SingleNodeUDFProcessGraphVisitor):
            runtime = process.udf_args.get('runtime', 'Python')
            udf, udf_context = self._extract_udf_code_and_context(process=process, context=context, env=env)

            if sizeX < 4 or sizeY < 4:
                raise ProcessParameterInvalidException(
                    parameter="size",
                    process="apply_neighborhood",
                    reason=f"window sizes smaller then 4 are not yet supported for UDFs (got {size!r}).",
                )

            temporal_size_value = temporal_size.get("value", None) if temporal_size else None

            if not has_time_dim:
                result_collection = retiled_collection.apply_tiles(
                    udf_code=udf,
                    context=udf_context,
                    runtime=runtime,
                    overlap_x=overlap_x,
                    overlap_y=overlap_y,
                    node_id=process.node_id,
                )
            else:
                temporal_window_overlap = None
                # Spec: a `null` overlap value means no overlap
                temporal_overlap_value = temporal_overlap.get("value", None) if temporal_overlap else None
                if temporal_overlap_value is not None:
                    try:
                        temporal_window_overlap = (
                            parse_iso8601_duration(temporal_overlap_value, allow_zero=True) or None
                        )
                    except ValueError as e:
                        raise ProcessParameterInvalidException(
                            parameter="overlap",
                            process="apply_neighborhood",
                            reason=f"for the temporal dimension, expected an ISO 8601 duration (e.g. 'P1D')"
                            f" or null (no overlap), but got {temporal_overlap=}: {e}.",
                        ) from e

                if temporal_size_value is None:
                    # full time dimension has to be provided
                    result_collection = retiled_collection.apply_tiles_spatiotemporal(
                        udf_code=udf,
                        udf_context=udf_context,
                        runtime=runtime,
                        overlap_x=overlap_x,
                        overlap_y=overlap_y,
                        node_id=process.node_id,
                    )
                elif temporal_size_value == "P1D" and temporal_window_overlap is None:
                    multi_sample_day = self._find_day_with_multiple_samples(fallback_cube=retiled_collection)
                    if multi_sample_day is not None:
                        day, (first_dt, second_dt) = multi_sample_day
                        samples = f"{first_dt.isoformat()}Z, {second_dt.isoformat()}Z"
                        reason = (
                            f"temporal size 'P1D' (without overlap) cannot be used when there is more than one "
                            f"observation per UTC day (found multiple observations on {day.isoformat()}: {samples}). "
                            f"The legacy 'P1D' path processes each observation individually without a 't' dimension (3D). "
                            f"Use temporal size 'PT24H' instead to group observations per UTC day with a 't' dimension (4D) "
                            f"(see https://github.com/Open-EO/openeo-geopyspark-driver/issues/2066)."
                        )
                        UserFacingLogger(_log).error(f"apply_neighborhood with a UDF: {reason}")
                        raise ProcessParameterInvalidException(
                            parameter="size",
                            process="apply_neighborhood",
                            reason=reason,
                        )
                    UserFacingLogger(_log).warning(
                        "apply_neighborhood with a UDF and temporal size 'P1D' (without overlap) is deprecated: "
                        "it currently processes each observation individually without a 't' dimension (3D). "
                        "In a future version, 'P1D' will group observations per UTC day and always pass a 't' dimension (4D). "
                        "Use 'PT24H' instead to get per-day 4D chunks now "
                        "(see https://github.com/Open-EO/openeo-geopyspark-driver/issues/2066)."
                    )
                    result_collection = retiled_collection.apply_tiles(
                        udf_code=udf,
                        context=udf_context,
                        runtime=runtime,
                        overlap_x=overlap_x,
                        overlap_y=overlap_y,
                        node_id=process.node_id,
                    )
                else:
                    try:
                        temporal_window_size = parse_iso8601_duration(temporal_size_value)
                    except ValueError as e:
                        raise ProcessParameterInvalidException(
                            parameter="size",
                            process="apply_neighborhood",
                            reason=f"for the temporal dimension, expected an ISO 8601 duration (e.g. 'P1M', 'P10D')"
                            f" or null (full time dimension), but got {temporal_size=}: {e}.",
                        ) from e
                    result_collection = retiled_collection.apply_tiles_spatiotemporal(
                        udf_code=udf,
                        udf_context=udf_context,
                        runtime=runtime,
                        overlap_x=overlap_x,
                        overlap_y=overlap_y,
                        node_id=process.node_id,
                        temporal_window_size=temporal_window_size,
                        temporal_window_overlap=temporal_window_overlap,
                    )
            if overlap_x > 0 or overlap_y > 0:
                # Check if the resolution of result_collection changed (UDF feature).
                result_metadata: Metadata = result_collection.pyramid.levels[
                    result_collection.pyramid.max_zoom].layer_metadata
                result_tile_layout = result_metadata.tile_layout
                # Change size and overlap if #pixels per tile changed.
                if result_tile_layout.tileCols != retiled_tile_layout.tileCols or result_tile_layout.tileRows != retiled_tile_layout.tileRows:
                    ratio_x = result_tile_layout.tileCols / retiled_tile_layout.tileCols
                    ratio_y = result_tile_layout.tileRows / retiled_tile_layout.tileRows
                    sizeX = int(sizeX * ratio_x)
                    sizeY = int(sizeY * ratio_y)
                    overlap_x = int(overlap_x * ratio_x)
                    overlap_y = int(overlap_y * ratio_y)

        elif isinstance(process, GeotrellisTileProcessGraphVisitor):
            if temporal_size is None or temporal_size.get('value', None) is None:
                raise OpenEOApiException(message="apply_neighborhood: only supporting complex callbacks on bands")
            elif temporal_size.get('value', None) == 'P1D' and temporal_overlap is None:
                result_collection = self._apply_bands_dimension(process)
            elif temporal_size.get('value', None) != None and temporal_overlap is None and sizeX==1 and sizeY==1 and overlap_x==0 and overlap_y==0:
                if(not self.metadata.has_temporal_dimension()):
                    raise OpenEOApiException(message=f"apply_neighborhood: no time dimension on cube, cannot chunk on time with value {temporal_size}")
                temporal_extent = self.metadata.temporal_dimension.extent
                start = temporal_extent[0]
                end = temporal_extent[1]
                intervals = _period_to_intervals(start,end,temporal_size.get('value', None))
                result_collection = self.aggregate_temporal(intervals, None, process, None, context,reduce=False)
            else:
                raise OpenEOApiException(message="apply_neighborhood: only supporting complex callbacks on bands")
        else:
            raise OpenEOApiException(message="apply_neighborhood: only supporting callbacks with a single UDF.")

        if overlap_x > 0 or overlap_y > 0:
            result_collection = result_collection._apply_to_levels_geotrellis_rdd(
                lambda rdd, level: jvm.org.openeo.geotrellis.OpenEOProcesses().remove_overlap(rdd, sizeX, sizeY,
                                                                                      overlap_x,
                                                                                      overlap_y))

        return result_collection

    @staticmethod
    def _partitioner_space_time_instants_ms(layer: TiledRasterLayer) -> Optional[Iterable[int]]:
        """
        If `layer` uses a SpacePartitioner whose index already knows all SpaceTimeKeys on the driver
        (`SparseSpaceTimePartitioner` or `SparseSpaceOnlyPartitioner`), return an iterable of their
        epoch-millisecond instants without launching a Spark job.
        """
        partitioner_opt = layer.srdd.rdd().partitioner()
        if not partitioner_opt.isDefined():
            return None
        partitioner = partitioner_opt.get()
        if partitioner.getClass().getSimpleName() != "SpacePartitioner":
            return None
        index = partitioner.index()
        if index.getClass().getSimpleName() not in ("SparseSpaceTimePartitioner", "SparseSpaceOnlyPartitioner"):
            return None
        keys_opt = index.theKeys()
        if not keys_opt.isDefined():
            return None
        return (k.instant() for k in keys_opt.get())

    def _find_day_with_multiple_samples(
        self, fallback_cube: Optional["GeopysparkDataCube"] = None
    ) -> Optional[Tuple[datetime.date, Tuple[datetime.datetime, datetime.datetime]]]:
        """
        Return `(utc_date, (first_instant, second_instant))` if the cube has more than one distinct
        timestamp on the same UTC day, or `None` otherwise.

        Inspects `SparseSpaceTimePartitioner` / `SparseSpaceOnlyPartitioner` keys on `self` first to
        avoid a Spark job when possible; otherwise collects keys from `fallback_cube` (or `self`).
        """
        instants: Optional[Iterable[Union[datetime.datetime, int]]] = self._partitioner_space_time_instants_ms(
            self.pyramid.levels[self.pyramid.max_zoom]
        )
        if instants is None:
            target = fallback_cube if fallback_cube is not None else self
            instants = (k.instant for k in target.pyramid.levels[target.pyramid.max_zoom].collect_keys())
        return find_day_with_multiple_instants(instants)

    def _checkpoint_rdd(self, cube_to_checkpoint, context):
        """
        Checkpoint the RDD to avoid data loss and configure a resource profile based on context settings.
        """
        from pyspark.resource.requests import TaskResourceRequests, ExecutorResourceRequests

        jvm = get_jvm()

        builder = getattr(jvm, "org.apache.spark.resource.ResourceProfileBuilder")()
        ereqs = ExecutorResourceRequests(jvm).memoryOverhead(context.get("executor-memoryOverhead"))
        _log.debug("apply_neighborhood: setting executor memory overhead to %s using resource profiles." % context.get("executor-memoryOverhead"))
        treqs = TaskResourceRequests(jvm).cpus(1)
        builder.require(ereqs._java_executor_resource_requests)
        builder.require(treqs._java_task_resource_requests)
        jrp = builder.build()

        pr = jvm.org.openeo.geotrellis.OpenEOProcesses()

        def checkpoint(geotrellis_cube):
            checkpoint = pr.localCheckpoint(geotrellis_cube) if context.get("checkpoint", False) else geotrellis_cube
            return pr.withResources(checkpoint, jrp)

        return cube_to_checkpoint._apply_to_levels_geotrellis_rdd(lambda rdd, level: checkpoint(rdd))

    @callsite
    def resample_cube_spatial(self, target: 'GeopysparkDataCube', method: str = 'near') -> 'GeopysparkDataCube':
        """
        Resamples the spatial dimensions (x,y) of this data cube to a target data cube and return the results as a new data cube.

        https://processes.openeo.org/#resample_cube_spatial

        :param target: An data cube that specifies the target
        :param method: The resampling method.
        :return: A raster data cube with values warped onto the new projection.

        """
        resample_method = ResampleMethod(self._get_resample_method(method))

        max_level: TiledRasterLayer = self.get_max_level()
        target_max_level: TiledRasterLayer = target.pyramid.levels[target.pyramid.max_zoom]

        if self.pyramid.layer_type == gps.LayerType.SPACETIME and target.pyramid.layer_type == gps.LayerType.SPACETIME:
            level_rdd_tuple = get_jvm().org.openeo.geotrellis.OpenEOProcesses().resampleCubeSpatial(self._wrap_with_band_names(max_level.srdd.rdd()),target_max_level.srdd.rdd(),resample_method)
        elif self.pyramid.layer_type == gps.LayerType.SPATIAL:
            partitioner = target_max_level.srdd.rdd().partitioner()
            if target.pyramid.layer_type == gps.LayerType.SPACETIME or partitioner.isEmpty():
                partitioner = max_level.srdd.rdd().partitioner()
            if(partitioner.isEmpty()):
                partitioner=None
            else:
                partitioner=partitioner.get()
            layout = target_max_level.srdd.rdd().metadata().layout()
            crs = target_max_level.srdd.rdd().metadata().crs()
            level_rdd_tuple = get_jvm().org.openeo.geotrellis.OpenEOProcesses().resampleCubeSpatial_spatial(
                self._wrap_with_band_names(max_level.srdd.rdd()), crs, layout, resample_method, partitioner)
        else:
            layout = target_max_level.srdd.rdd().metadata().layout()
            crs = target_max_level.srdd.rdd().metadata().crs()
            level_rdd_tuple = get_jvm().org.openeo.geotrellis.OpenEOProcesses().resampleCubeSpatial_spacetime(
                self._wrap_with_band_names(max_level.srdd.rdd()), crs, layout, resample_method, None)

        layer = self._create_tilelayer(level_rdd_tuple._2(),max_level.layer_type,target.pyramid.max_zoom)
        pyramid = Pyramid({target.pyramid.max_zoom:layer})
        return GeopysparkDataCube(pyramid=pyramid, metadata=self.metadata)

    @callsite
    def resample_cube_temporal(
        self,
        target: "GeopysparkDataCube",
        dimension: Optional[str] = None,
        valid_within: Optional[float] = None,
    ) -> "GeopysparkDataCube":
        """
        Resamples the temporal dimension of this data cube to the temporal labels of a target data cube
        (nearest neighbor, ties resolved by the earlier timestamp).
        Implemented by `resample_cube_temporal` in openeo-geotrellis-extensions (CubeProcessRegistry).

        https://processes.openeo.org/#resample_cube_temporal

        :param target: data cube that defines the target temporal labels
        :param dimension: name of the temporal dimension (validated by the process implementation of the driver)
        :param valid_within: if set, search nearest *valid* values within this number of days around target timestamps
        """
        for name, cube in (("data", self), ("target", target)):
            if cube._is_spatial():
                raise OpenEOApiException(
                    status_code=400,
                    code="DimensionMismatch",
                    message=f"resample_cube_temporal: {name!r} cube has no temporal dimension.",
                )

        # Temporal labels do not depend on the pyramid level, so always use the highest resolution layer of the target.
        args = {"target": target.get_max_level().srdd.rdd()}
        if dimension is not None:
            args["dimension"] = dimension
        if valid_within is not None:
            args["valid_within"] = valid_within

        registry = get_jvm().org.openeo.geotrelliscommon.CubeProcessRegistry
        return self._apply_to_levels_geotrellis_rdd(
            lambda rdd, level: registry.invoke(rdd, "resample_cube_temporal", args)
        )

    @callsite
    def resample_spatial(
            self,
            resolution: Union[float, Tuple[float, float]],
            projection: Union[int, str] = None,
            method: str = 'near',
            align: str = 'upper-left'
    ):
        """
        https://open-eo.github.io/openeo-api/v/0.4.0/processreference/#resample_spatial
        :param resolution:
        :param projection:
        :param method:
        :param align:
        :return:
        """

        # TODO #910 use align
        if align != "upper-left":
            _log.warning(f"Using resample_spatial with non-default {align=}")

        resample_method = self._get_resample_method(method)
        max_level = self.get_max_level()
        cube_crs = max_level.layer_metadata.crs
        current_crs_proj4 = cube_crs
        _log.info(
            f"Reprojecting datacube with crs {current_crs_proj4} and layout {max_level.layer_metadata.layout_definition} to {projection} and {resolution}"
        )
        if projection is not None and CRS.from_user_input(projection).equals(CRS.from_user_input(current_crs_proj4)):
            projection = None

        if method == "geocode":
            if projection is None:
                raise ProcessParameterInvalidException(
                    parameter="projection", process="resample_spatial",
                    reason="geocode method requires a projection to be set."
                )
            scala_crs = get_jvm().geopyspark.geotrellis.TileLayer.getCRS(projection).get()
            extent = max_level.layer_metadata.layout_definition.extent
            extent_in_target_projection = GeopysparkDataCube._reproject_extent(
                cube_crs, projection, extent.xmin, extent.ymin, extent.xmax, extent.ymax
            )
            scala_target_extent = get_jvm().geotrellis.vector.Extent(float(extent_in_target_projection.xmin), float(extent_in_target_projection.ymin),
                                                                   float(extent_in_target_projection.xmax), float(extent_in_target_projection.ymax))

            def geocode_level(cube):

                jvm = get_jvm()
                target_resolution = None
                if isinstance(resolution, (list, tuple)):
                    target_resolution = jvm.geotrellis.raster.CellSize( float(resolution[0]), float(resolution[1]) )
                else:
                    target_resolution = jvm.geotrellis.raster.CellSize(float(resolution), float(resolution))


                return jvm.org.openeo.geotrellis.geocoding.GeoCodingProcess().geoCode(
                    cube, scala_target_extent, scala_crs, target_resolution
                )

            geoCodedCube = self._apply_to_levels_geotrellis_rdd(lambda rdd, level: geocode_level(rdd))
            new_extent = geoCodedCube.get_max_level().layer_metadata.extent
            return GeopysparkDataCube(geoCodedCube.pyramid,metadata= self.metadata.filter_bbox(new_extent.xmin,new_extent.ymin,new_extent.xmax,new_extent.ymax,geoCodedCube.get_max_level().layer_metadata.crs))

        #IF projection is defined, we need to warp
        if projection is not None and resolution==0.0:
            reprojected = self.apply_to_levels(lambda layer: gps.TiledRasterLayer(
                layer.layer_type, layer.srdd.reproject(str(projection), resample_method, None)
            ))
            return reprojected
        elif resolution != 0.0:

            extent = max_level.layer_metadata.layout_definition.extent
            currentTileLayout: gps.TileLayout = max_level.layer_metadata.tile_layout

            if projection is not None:
                extent = GeopysparkDataCube._reproject_extent(
                    cube_crs, projection, extent.xmin, extent.ymin, extent.xmax, extent.ymax
                )

            newLayout = GeopysparkDataCube._layout_for_resolution(extent,currentTileLayout, projection,resolution)
            if newLayout == None:
                return self

            if not isinstance(resolution, (list, tuple)):
                resolution = (resolution, resolution)

            proposed_partition_count = self._compute_proposed_partition_count(projection, resolution)
            if (  # Only repartition when there would be significantly more
                    max_level.getNumPartitions() * 2 <= proposed_partition_count
                    and max_level.layer_type == gps.LayerType.SPACETIME):
                if proposed_partition_count < 100000:
                    _log.info(
                        f"Repartitioning datacube with {max_level.getNumPartitions()} partitions to {proposed_partition_count} before resample_spatial."
                    )
                    max_level = max_level.repartition(int(proposed_partition_count))
                else:
                    _log.warning(
                        f"resample_spatial proposed new partition count {proposed_partition_count} is too high, not repartitioning."
                    )

            if(projection is not None):
                resampled = max_level.tile_to_layout(newLayout,target_crs=projection, resample_method=resample_method)
            else:
                resampled = max_level.tile_to_layout(newLayout,resample_method=resample_method)

            pyramid = Pyramid({0: resampled})
            return GeopysparkDataCube(pyramid=pyramid, metadata=self.metadata)
            #return self.apply_to_levels(lambda layer: layer.tile_to_layout(projection, resample_method))
        return self

    def _compute_proposed_partition_count(self, target_projection, target_resolution):
        max_level = self.get_max_level()
        currentTileLayout: gps.TileLayout = max_level.layer_metadata.tile_layout
        cellsize_before, max_level = self.cellsize_in_target_crs(target_projection)
        estimated_size_in_pixels_tup = self.calculate_layer_size_in_pixels()
        resolution_factor = (
            cellsize_before[0] / target_resolution[0],
            cellsize_before[1] / target_resolution[1]
        )
        proposed_partition_count_tup = (
            estimated_size_in_pixels_tup[0] * resolution_factor[0] / currentTileLayout.tileCols,
            estimated_size_in_pixels_tup[1] * resolution_factor[1] / currentTileLayout.tileRows
        )
        # Could also use "currentTileLayout.layoutCols * resolution_factor[0]", but that would be less accurate.
        # The repartitioning only considers the resolution change. It considers that the partitioning took
        # already into account band count and the pixel type, sparse/not, ...
        proposed_partition_count = int(proposed_partition_count_tup[0] * proposed_partition_count_tup[1])
        return proposed_partition_count

    def cellsize_in_target_crs(self, target_projection):
        cellsize_before = self.get_cellsize()
        max_level = self.get_max_level()
        cube_crs = max_level.layer_metadata.crs
        if target_projection is not None:
            # reproject to target CRS to make meaningful comparisons
            e = max_level.layer_metadata.layout_definition.extent
            e = GeopysparkDataCube._reproject_extent(
                cube_crs, "EPSG:4326", e.xmin, e.ymin, e.xmax, e.ymax
            )
            extent_dict = {"west": e.xmin, "east": e.xmax,
                           "south": e.ymin, "north": e.ymax,
                           "crs": "EPSG:4326"}

            cellsize_before = reproject_cellsize(extent_dict, cellsize_before, cube_crs, target_projection)
        return cellsize_before, max_level

    def get_cellsize(self):
        max_level = self.get_max_level()
        extent = max_level.layer_metadata.layout_definition.extent
        currentTileLayout: gps.TileLayout = max_level.layer_metadata.tile_layout
        return (
            (extent.xmax - extent.xmin) / (currentTileLayout.tileCols * currentTileLayout.layoutCols),
            (extent.ymax - extent.ymin) / (currentTileLayout.tileRows * currentTileLayout.layoutRows)
        )

    def calculate_layer_size_in_pixels(self) -> Tuple[float, float]:
        """
        The (width,height) of the layer in pixels. Does not take into account bands.
        Just a division, and is not rounded on an integer.
        """
        layout_cellsize = self.get_cellsize()
        max_level = self.get_max_level()
        layer_extent = max_level.layer_metadata.extent
        layer_metadata_size = (
            layer_extent.xmax - layer_extent.xmin,
            layer_extent.ymax - layer_extent.ymin
        )
        layer_size_in_pixels = (
            layer_metadata_size[0] / layout_cellsize[0],
            layer_metadata_size[1] / layout_cellsize[1]
        )
        return layer_size_in_pixels

    @staticmethod
    def _layout_for_resolution(extent, currentTileLayout, projection, target_resolution):
        if isinstance(target_resolution, (list, tuple)):
            targetX,targetY = target_resolution[0], target_resolution[1]
        else:
            targetX, targetY = (target_resolution,target_resolution)

        currentTileCols = currentTileLayout.tileCols
        currentTileRows = currentTileLayout.tileRows

        width = extent.xmax - extent.xmin
        height = extent.ymax - extent.ymin

        currentResolutionX = width / (currentTileCols * currentTileLayout.layoutCols)
        currentResolutionY = height / (currentTileRows * currentTileLayout.layoutRows)
        if projection == None and abs(currentResolutionX - targetX) / targetX < 0.00001:
            _log.info(f"Resampling datacube not necessary, resolution already at {targetX}")
            return None

        newPixelCountX = math.ceil(width / targetX)
        newPixelCountY = math.ceil(height / targetY)

        #keep tile cols constant
        nbTilesX = math.ceil(newPixelCountX / currentTileCols)
        nbTilesY = math.ceil(newPixelCountY / currentTileRows)

        newWidth = nbTilesX * currentTileCols * targetX
        newHeight = nbTilesY * currentTileRows * targetY

        newExtent = Extent(extent.xmin, extent.ymin,extent.xmin+newWidth,extent.ymin+newHeight)

        return gps.LayoutDefinition(extent=newExtent, tileLayout=gps.TileLayout(int(nbTilesX), int(nbTilesY),
                                                                             int(currentTileCols), int(currentTileRows)))
    @staticmethod
    def _get_resample_method(method: str) -> str:
        method_map = {
            "near": gps.ResampleMethod.NEAREST_NEIGHBOR,
            'bilinear': gps.ResampleMethod.BILINEAR,
            'average': gps.ResampleMethod.AVERAGE,
            'cubic': gps.ResampleMethod.CUBIC_CONVOLUTION,
            'cubicspline': gps.ResampleMethod.CUBIC_SPLINE,
            'lanczos': gps.ResampleMethod.LANCZOS,
            'mode': gps.ResampleMethod.MODE,
            'max': gps.ResampleMethod.MAX,
            'min': gps.ResampleMethod.MIN,
            'med': gps.ResampleMethod.MEDIAN,
        }
        if method not in method_map:
            _log.warning(f"Invalid/unsupported resample method {method!r}. Falling back to 'near'.")
            method = "near"
        return method_map[method]

    def linear_scale_range(self, input_min, input_max, output_min, output_max) -> 'GeopysparkDataCube':
        """ Color stretching
            :param input_min: Minimum input value
            :param input_max: Maximum input value
            :param output_min: Minimum output value
            :param output_max: Maximum output value
            :return A data cube
        """
        rescaled = self.apply_to_levels(lambda layer: layer.normalize(output_min, output_max, input_min, input_max))
        output_range = output_max - output_min
        if output_range >1 and type(output_min) == int and type(output_max) == int:
            if 0 <= output_min and output_max <= 254:
                # 8 bit unsigned: 0-254 as user values and 255 as no-data value
                rescaled = rescaled.apply_to_levels(lambda layer: layer.convert_data_type(gps.CellType.UINT8, 255))
            elif 0 <= output_min and output_max <= 65534:
                rescaled = rescaled.apply_to_levels(lambda layer: layer.convert_data_type(gps.CellType.UINT16))
        return rescaled

    def timeseries(self, x, y, srs="EPSG:4326") -> Dict:
        # TODO #421 drop old unsued "point timeseries" feature
        max_level = self.get_max_level()
        proj4_crs = pyproj.CRS.from_string(max_level.layer_metadata.crs).to_proj4()
        transformer = pyproj.Transformer.from_crs(pyproj.crs.CRS(init=srs), proj4_crs)
        (x_layer, y_layer) = transformer.transform(x, y)
        points = [
            Point(x_layer, y_layer),
        ]
        values = max_level.get_point_values(points)
        result = {}
        if isinstance(values[0][1],List):
            values = values[0][1]
        for v in values:
            if isinstance(v,float):
                result["NoDate"]=v
            elif "isoformat" in dir(v[0]):
                result[v[0].isoformat()]=v[1]
            elif v[0] is None:
                #empty timeseries
                pass
            else:
                _log.error("unexpected value {v}")

        return result

    @staticmethod
    def _parse_raster_to_vector_geojson(filename) -> DriverVectorCube:
        with open(filename, "r") as f:
            geojson = json.load(f)
        # Time and bands are OrderedSets via dictionary keys.
        dim_g = DriverVectorCube.DIM_GEOMETRY
        dim_t = DriverVectorCube.DIM_TIME
        dim_b = DriverVectorCube.DIM_BANDS
        coords = {dim_g: [], dim_t: {}, dim_b: {}}
        dims: tuple = (dim_g, dim_t, dim_b)

        def id_to_date_band(id: str):
            split = id.split("_")
            date = None
            if len(split) == 3:
                date = split.pop(0)
                date = pd.to_datetime(date).tz_localize("UTC").tz_convert("UTC").strftime("%Y-%m-%dT%H:%M:%SZ")
            band = split[0]
            return date, band

        features = geojson["features"]
        if len(features) == 0:
            return DriverVectorCube(gpd.GeoDataFrame.from_features([]), None)

        # Calculate the coordinates.
        feature_key_values = []
        for feature in features:
            # feature["id"] is for example: "20171025_band0_0"
            date, band = id_to_date_band(feature["id"])
            if date:
                coords[dim_t][date] = None
            coords[dim_b][band] = None
            value = float(feature["properties"]["value"])
            feature_key_values.append((date, band, value))

        geometries = gpd.GeoDataFrame.from_features(geojson["features"]).drop(columns=["value"])
        epsg = int(geojson["crs"]["properties"]["name"].replace("epsg:", ""))
        geometries.set_crs(epsg=epsg, inplace=True, allow_override=True)
        coords[dim_g] = geometries.geometry.index.to_list()
        coords[dim_t] = list(coords[dim_t].keys())
        coords[dim_b] = list(coords[dim_b].keys())

        if len(coords[dim_t]) == 0:
            del coords[dim_t]
            dims = (dim_g, dim_b)
            values = np.empty((len(geometries), len(coords[dim_b])))
            values.fill(np.nan)
            for geom_index, key_value in enumerate(feature_key_values):
                _, band, value = key_value
                band_index = coords[dim_b].index(band)
                values[geom_index, band_index] = value
        else:
            values = np.empty((len(geometries), len(coords[dim_t]), len(coords[dim_b])))
            values.fill(np.nan)
            for geom_index, key_value in enumerate(feature_key_values):
                date, band, value = key_value
                date_index = coords[dim_t].index(date)
                band_index = coords[dim_b].index(band)
                values[geom_index, date_index, band_index] = value

        # TODO: There is no guarantee that the bands are in the correct order because we load from geojson.
        # TODO: What to do when certain dates in rastercube have no vector results? Number of dates will differ.
        cube = xr.DataArray(values, dims = dims, coords = coords)
        if dim_t in cube.dims:
            cube = cube.sortby(dim_t)
        return DriverVectorCube(geometries, cube)

    def raster_to_vector(self):
        """
        Outputs polygons, where polygons are formed from homogeneous zones of four-connected neighbors
        @return:
        """
        max_level = self.get_max_level()
        with tempfile.NamedTemporaryFile(suffix=".json.tmp",delete=False) as temp_file:
            gps.get_spark_context()._jvm.org.openeo.geotrellis.OpenEOProcesses().vectorize(max_level.srdd.rdd(), temp_file.name)
            return GeopysparkDataCube._parse_raster_to_vector_geojson(temp_file.name)

    def get_max_level(self) -> TiledRasterLayer:
        return self.pyramid.levels[self.pyramid.max_zoom]

    @callsite
    def aggregate_spatial(
        self,
        geometries: Union[str, BaseGeometry, DriverVectorCube],
        reducer,
        target_dimension: Optional[str] = None,
    ) -> Union[AggregatePolygonResult, AggregateSpatialVectorCube]:
        if target_dimension:
            raise FeatureUnsupportedException("Argument `target_dimension` not supported in `aggregate_spatial`")

        if isinstance(reducer, dict) and len(reducer) > 0:
            single_process = next(iter(reducer.values())).get('process_id')
            if len(reducer) == 1 and  single_process == 'histogram':
                #TODO: can be removed when histogram is deprecated?
                return self.zonal_statistics(geometries, single_process)
            else:
                visitor = GeotrellisTileProcessGraphVisitor(_builder=get_jvm().org.openeo.geotrellis.aggregate_polygon.SparkAggregateScriptBuilder()).accept_process_graph(reducer)
                return self.zonal_statistics(geometries, visitor.builder)

        raise OpenEOApiException(
                message=f"Reducer {reducer} is not supported in aggregate_spatial",
                code="ReducerUnsupported", status_code=400
            )

    def zonal_statistics(
        self, regions: Union[BaseGeometry, DriverVectorCube], func
    ) -> Union[
        # TODO simplify these return options https://github.com/Open-EO/openeo-python-driver/issues/149
        AggregatePolygonResult,
        AggregateSpatialVectorCube,
        AggregateSpatialVectorCubeParquet,
        AggregateSpatialVectorCubeInMemory,
        AggregateSpatialResultCSV,
        AggregateSpatialResultParquet,
        AggregateSpatialResultInMemory,
    ]:
        # TODO: rename to aggregate_spatial?
        # TODO eliminate code duplication
        _log.info("zonal_statistics with {f!r}, {r}".format(f=func, r=type(regions)))

        def insert_timezone(instant):
            return instant.replace(tzinfo=pytz.UTC) if instant.tzinfo is None else instant

        if isinstance(regions, (Polygon, MultiPolygon)):
            # TODO: GeometryCollection usage is deprecated
            regions = GeometryCollection([regions])
        projected_polygons = to_projected_polygons(get_jvm(), regions, none_for_points=True)

        def regions_to_wkt(regions: Union[BaseGeometry, DriverVectorCube]) -> List[str]:
            if isinstance(regions, BaseMultipartGeometry):
                return [str(g) for g in regions.geoms]
            elif isinstance(regions, BaseGeometry):
                return [str(regions)]
            elif isinstance(regions, DriverVectorCube):
                return regions.to_wkt()
            else:
                raise ValueError(regions)

        highest_level = self.get_max_level()
        scala_data_cube = highest_level.srdd.rdd()
        layer_metadata = highest_level.layer_metadata

        bandNames = ["band_unnamed"]
        if self.metadata.has_band_dimension():
            bandNames = self.metadata.band_names

        wrapped = get_jvm().org.openeo.geotrellis.OpenEOProcesses().wrapCube(scala_data_cube)
        wrapped.openEOMetadata().setBandNames(bandNames)

        if self._is_spatial():
            geometry_wkts = regions_to_wkt(regions)
            geometries_srs = "EPSG:4326"

            max_in_memory = get_backend_config().aggregate_spatial_in_memory_max_polygons
            if max_in_memory > 0 and len(geometry_wkts) <= max_in_memory:
                jdf = self._compute_stats_geotrellis().compute_generic_timeseries_dataframe_from_spatial_datacube(
                    func, wrapped, geometry_wkts, geometries_srs
                )
                return AggregateSpatialVectorCubeInMemory(jdf, regions=regions, metadata=self.metadata)

            output = AggregateSpatialOutput.from_config(
                message=f"{type(self).__name__}.zonal_statistics (spatial)"
            )
            output_dir = output.write_and_fetch(
                lambda *output_args: self._compute_stats_geotrellis().compute_generic_timeseries_from_spatial_datacube(
                    func, wrapped, geometry_wkts, geometries_srs, *output_args
                )
            )
            if output.format == "csv":
                return AggregateSpatialVectorCube(output_dir, regions=regions, metadata=self.metadata, cleanup=True)
            return AggregateSpatialVectorCubeParquet(
                output_dir, regions=regions, metadata=self.metadata, cleanup=True
            )
        else:
            from_date = insert_timezone(layer_metadata.bounds.minKey.instant)
            to_date = insert_timezone(layer_metadata.bounds.maxKey.instant)

            if projected_polygons:
                # TODO also add dumping results first to temp json file like with "mean"
                if func == 'histogram':
                    # TODO: This code path is likely never used.
                    stats = self._compute_stats_geotrellis().compute_histograms_time_series_from_datacube(
                        scala_data_cube, projected_polygons, from_date.isoformat(), to_date.isoformat(), 0
                    )
                    timeseries = self._as_python(stats)
                else:
                    max_in_memory = get_backend_config().aggregate_spatial_in_memory_max_polygons
                    if max_in_memory > 0 and len(projected_polygons.polygons()) <= max_in_memory:
                        jdf = self._compute_stats_geotrellis().compute_generic_timeseries_dataframe_from_datacube(
                            func, wrapped, projected_polygons
                        )
                        return AggregateSpatialResultInMemory(jdf, regions=regions, metadata=self.metadata)
                    output = AggregateSpatialOutput.from_config(
                        message=f"{type(self).__name__}.zonal_statistics (projected_polygons)"
                    )
                    # TODO: We lose band names while these can be useful in for example "vector_to_raster".
                    output_dir = output.write_and_fetch(
                        lambda *output_args: self._compute_stats_geotrellis().compute_generic_timeseries_from_datacube(
                            func, wrapped, projected_polygons, *output_args
                        )
                    )
                    if output.format == "csv":
                        return AggregateSpatialResultCSV(
                            output_dir, regions=regions, metadata=self.metadata, cleanup=True
                        )
                    return AggregateSpatialResultParquet(
                        output_dir, regions=regions, metadata=self.metadata, cleanup=True
                    )
            else:
                geometry_wkts = regions_to_wkt(regions)
                geometries_srs = "EPSG:4326"

                max_in_memory = get_backend_config().aggregate_spatial_in_memory_max_polygons
                if max_in_memory > 0 and len(geometry_wkts) <= max_in_memory:
                    jdf = self._compute_stats_geotrellis().compute_generic_timeseries_dataframe_from_datacube(
                        func, wrapped, geometry_wkts, geometries_srs
                    )
                    return AggregateSpatialResultInMemory(jdf, regions=regions, metadata=self.metadata)

                output = AggregateSpatialOutput.from_config(
                    message=f"{type(self).__name__}.zonal_statistics (no projected_polygons)"
                )
                output_dir = output.write_and_fetch(
                    lambda *output_args: self._compute_stats_geotrellis().compute_generic_timeseries_from_datacube(
                        func, wrapped, geometry_wkts, geometries_srs, *output_args
                    )
                )
                if output.format == "csv":
                    return AggregateSpatialResultCSV(output_dir, regions=regions, metadata=self.metadata, cleanup=True)
                return AggregateSpatialResultParquet(output_dir, regions=regions, metadata=self.metadata, cleanup=True)

            return AggregatePolygonResult(
                timeseries=timeseries,
                # TODO: regions can also be a string (path to vector file) instead of geometry object
                regions=regions,
                metadata=self.metadata
            )

    def reduce_spatial(self, reducer: dict):
        visitor = GeotrellisTileProcessGraphVisitor(
            _builder=get_jvm().org.openeo.geotrellis.aggregate_polygon.SparkAggregateScriptBuilder()
        ).accept_process_graph(reducer)

        highest_level = self.get_max_level()
        scala_data_cube = highest_level.srdd.rdd()

        bandNames = self.metadata.band_names if self.metadata.has_band_dimension() else ["band_unnamed"]

        wrapped = get_jvm().org.openeo.geotrellis.OpenEOProcesses().wrapCube(scala_data_cube)
        wrapped.openEOMetadata().setBandNames(bandNames)

        temp_dir = temp_csv_dir("reduce_spatial")

        if self._is_spatial():
            self._compute_stats_geotrellis().reduce_spatial_spatial_cube(wrapped, visitor.builder, temp_dir)
        else:
            self._compute_stats_geotrellis().reduce_spatial_spatiotemporal_cube(wrapped, visitor.builder, temp_dir)

        return temp_dir  # TODO: parse

    def _compute_stats_geotrellis(self):
        accumulo_instance_name = 'hdp-accumulo-instance'
        return get_jvm().org.openeo.geotrellis.ComputeStatsGeotrellisAdapter(self._zookeepers(), accumulo_instance_name)

    def _zookeepers(self):
        return ",".join(get_backend_config().zookeeper_hosts)

    # FIXME: define this somewhere else?
    def _as_python(self, java_object):
        """
        Converts Java collection objects retrieved from Py4J to their Python counterparts, recursively.
        :param java_object: a JavaList or JavaMap
        :return: a Python list or dictionary, respectively
        """

        from py4j.java_collections import JavaList, JavaMap

        if isinstance(java_object, JavaList):
            return [self._as_python(elem) for elem in list(java_object)]

        if isinstance(java_object, JavaMap):
            return {self._as_python(key): self._as_python(value) for key, value in dict(java_object).items()}

        return java_object

    def _to_xarray(self):
        spatial_rdd = self.get_max_level()
        return self._collect_as_xarray(spatial_rdd)

    @callsite
    def save_result(self, filename: Union[str, pathlib.Path], format: str, format_options: dict = None) -> str:
        result = self.write_assets(filename=filename, format=format, format_options=format_options)
        assets = [asset for item in result.values() for asset in item["assets"].values()]
        return assets[0]["href"]

    def write_assets(
        self,
        filename: Union[str, pathlib.Path],
        *,
        format: str,
        format_options: Optional[dict] = None,
        save_result_hints: Optional[SaveResultHints] = None,
    ) -> Dict[str, StacAsset]:
        """
        Save cube to disk, returns the resulting items, which can have multiple assets.

        Supported formats:
        * GeoTIFF: raster with the limitation that it only export bands at a single (random) date
        * PNG: 8-bit grayscale or RGB raster with the limitation that it only export bands at a single (random) date
        * NetCDF: raster, currently using h5NetCDF
        * JSON: the json serialization of the underlying xarray, with extra attributes such as value/coord dtypes, crs, nodata value
        * ZARR: chunked, compressed, N-dimensional arrays (experimental)

        :return: STAC items dictionary: https://github.com/radiantearth/stac-spec/blob/master/item-spec/item-spec.md
        """
        format_options = format_options or {}
        bucket = format_options.get("s3_bucket") or str(get_backend_config().s3_bucket_name)
        filename = str(filename)
        directory = str(pathlib.Path(filename).parent)
        s3_filename = "s3://{b}/{f}".format(b=bucket, f=filename.lstrip("/"))
        s3_directory = "s3://{b}/{d}".format(b=bucket, d=directory.lstrip("/"))

        format_opts = job_items.SaveResultFormatOptions.parse(
            format, format_options, has_temporal_dimension=self.metadata.has_temporal_dimension()
        )
        format = format_opts.format
        strict_cropping = format_opts.strict_cropping
        #geotiffs = self.rdd.merge().to_geotiff_rdd(compression=gps.Compression.DEFLATE_COMPRESSION).collect()

        # get the data at highest resolution
        max_level = self.get_max_level()

        req_id_key = get_jvm().org.openeo.logging.JsonLayout.RequestId()
        req_id = gps.get_spark_context().getLocalProperty(req_id_key)
        if req_id is not None:
            gps.get_spark_context().setJobGroup(req_id,f"save_result {req_id}",interruptOnCancel=True)

        def temporal_extent_for_stac() -> Tuple[Optional[str], Optional[str]]:
            """Requested temporal extent (from load_collection/filter_temporal) as ISO strings, used for the STAC item."""
            if not self.metadata.temporal_extent:
                return None, None

            def to_utc_iso(value) -> Optional[str]:
                if value is None:
                    return None
                ts = pd.Timestamp(value)
                ts = ts.tz_localize("UTC") if ts.tzinfo is None else ts.tz_convert("UTC")
                return ts.strftime("%Y-%m-%dT%H:%M:%SZ")

            date_from, date_to = self.metadata.temporal_extent
            return to_utc_iso(date_from), to_utc_iso(date_to)

        def set_temporal_extent(options):
            options.setTemporalExtent(*temporal_extent_for_stac())
            return options

        crop_bounds, crop_extent = self._crop_bounds_and_extent(max_level, strict_cropping)

        loggable_options = {k: v for k, v in format_options.items() if k != "s3_client"}
        _log.info(f"save_result format {format} with bounds {crop_bounds} and options {loggable_options}")
        if self.metadata.temporal_extent:
            date_from, date_to = self.metadata.temporal_extent
            crop_dates = (pd.Timestamp(date_from), pd.Timestamp(date_to))
        else:
            crop_dates = None

        tiled = format_opts.tiled
        stitch = format_opts.stitch
        tile_grid = format_opts.tile_grid
        sample_by_feature = format_opts.sample_by_feature
        feature_id_property = format_opts.feature_id_property
        batch_mode = format_opts.batch_mode
        overviews = format_opts.overviews
        overview_resample = format_opts.overview_resample
        colormap = format_opts.colormap
        description = format_opts.description
        filename_prefix = get_jvm().scala.Option.apply(
            format_opts.filename_prefix
            or (
                map_optional(lambda h: f"openEO_{h.node_id}", save_result_hints)
                if format_opts.prefix_filename_with_node_id
                else None
            )
        )
        separate_asset_per_band = format_opts.separate_asset_per_band
        bands_metadata = format_opts.bands_metadata  # band_name -> (tag -> value)
        file_metadata = format_opts.file_metadata  # tag -> value
        attach_gdalinfo_assets = format_opts.attach_gdalinfo_assets
        retain_nodata_tiles = format_opts.retain_nodata_tiles
        filepath_per_band = format_opts.filepath_per_band

        if format == "GTIFF" and tile_grid and not batch_mode:
            # For sync requests, tile grid assets would collide in the shared /tmp directory.
            raise ProcessParameterInvalidException(
                parameter="options",
                process="save_result",
                reason="tile_grid can only be used for batch jobs.",
            )

        if batch_mode and writes_to_job_bucket(format_options):
            # Write straight to the job bucket via the S3 API (s3proxy) instead of the local/FUSE path.
            save_filename = s3_filename
            save_directory = s3_directory
        else:
            save_filename = filename
            save_directory = directory

        if format in ["GTIFF", "PNG"]:
            def get_color_cmap():
                if (colormap is not None):
                    def color_to_int(color):
                        if isinstance(color, int):
                            return color
                        elif isinstance(color, list):
                            # Convert e.g. [0.5,0.1,0.2,0.5] to 2132358015.
                            # By multiplying each with 255 and interpreting them together
                            # as a 32-bit unsigned long in big-endian.
                            import struct
                            import builtins
                            color_as_int = struct.unpack('>L',
                                                         bytes(map(lambda x: builtins.int(x * 255), color)))[0]
                            return color_as_int

                    converted_colors = {float(k): color_to_int(v) for k, v in colormap.items()}
                    gpsColormap = gps.ColorMap.build(breaks=converted_colors)
                    return gpsColormap.cmap
                return None

            if max_level.layer_type != gps.LayerType.SPATIAL and (not batch_mode or stitch or format=="PNG") :
                max_level = max_level.to_spatial_layer()
            is_temporal_layer = max_level.layer_type != gps.LayerType.SPATIAL

            if format == "GTIFF":
                compression = format_opts.compression
                predictor = format_opts.predictor
                zlevel = format_opts.zlevel
                tile_size = format_opts.tile_size
                bigtiff = format_opts.bigtiff
                add_bands_statistics = format_opts.add_bands_statistics

                def with_gdalinfo(items_by_id: dict) -> dict:
                    for stac_item in items_by_id.values():
                        stac_item["assets"] = job_items.add_gdalinfo_objects(
                            stac_item["assets"],
                            attach_gdalinfo_assets=attach_gdalinfo_assets,
                            save_directory=save_directory,
                        )
                    return items_by_id

                if stitch:
                    gtiff_options = get_jvm().org.openeo.geotrellis.geotiff.GTiffOptions()
                    gtiff_options.setBigTiff(bigtiff)
                    gtiff_options.setCompression(compression, zlevel, predictor)
                    gtiff_options.setRetainNoDataTiles(retain_nodata_tiles)
                    gtiff_options.setAddBandStatistics(add_bands_statistics)
                    set_temporal_extent(gtiff_options)
                    if filename_prefix.isDefined():
                        gtiff_options.setFilenamePrefix(filename_prefix.get())
                    gtiff_options.setResampleMethod(overview_resample)
                    getattr(gtiff_options, "overviews_$eq")(overviews)
                    if tile_size:
                        gtiff_options.setTileSize(tile_size)
                    if tile_grid:
                        _log.info("save_result save_stitched_tile_grid")
                        java_items = self._save_stitched_tile_grid(
                            max_level,
                            save_directory,
                            tile_grid,
                            gtiff_options,
                            crop_bounds,
                            zlevel=zlevel,
                        )

                        return with_gdalinfo(job_items.items_from_java(java_items))
                    else:
                        _log.info("save_result save_stitched")
                        java_item = self._save_stitched(max_level, save_filename, gtiff_options, crop_bounds, zlevel=zlevel)
                        return with_gdalinfo(job_items.items_from_java([java_item]))
                else:
                    _log.info("save_result: saveRDD")
                    gtiff_options = get_jvm().org.openeo.geotrellis.geotiff.GTiffOptions()
                    gtiff_options.setBigTiff(bigtiff)
                    gtiff_options.setCompression(compression, zlevel, predictor)
                    gtiff_options.setAddBandStatistics(add_bands_statistics)
                    set_temporal_extent(gtiff_options)
                    gtiff_options.setSeparateAssetPerBand(separate_asset_per_band)
                    if filepath_per_band:
                        # Validated eagerly in SaveResultFormatOptions.parse(): filepath_per_band
                        # is not supported with a temporal dimension.
                        gtiff_options.setFilepathPerBand(get_jvm().scala.Option.apply(filepath_per_band))
                    elif filename_prefix.isDefined():
                        gtiff_options.setFilenamePrefix(filename_prefix.get())
                    gtiff_options.addHeadTag("PROCESSING_SOFTWARE", softwareversion)
                    if description != "":
                        gtiff_options.addHeadTag("ImageDescription", description)
                    for file_metadata_key, file_metadata_value in file_metadata.items():
                        gtiff_options.addHeadTag(file_metadata_key, str(file_metadata_value))
                    gtiff_options.setResampleMethod(overview_resample)
                    gtiff_options.setRetainNoDataTiles(retain_nodata_tiles)
                    getattr(gtiff_options, "overviews_$eq")(overviews)
                    color_cmap = get_color_cmap()
                    if color_cmap is not None:
                        gtiff_options.setColorMap(color_cmap)
                    if tile_size:
                        gtiff_options.setTileSize(tile_size)
                    band_count = -1
                    if self.metadata.has_band_dimension():
                        band_count = len(self.metadata.band_dimension.band_names)
                        for index, band_name in enumerate(self.metadata.band_dimension.band_names):
                            gtiff_options.addBandTag(index, "DESCRIPTION", str(band_name))

                            for tag_name, tag_value in bands_metadata.get(band_name, {}).items():
                                gtiff_options.addBandTag(index, tag_name.upper(), str(tag_value))

                    bands = []
                    if self.metadata.has_band_dimension():
                        bands = [{k:v for k,v in b._asdict().items() if v is not None} for b in self.metadata.bands]

                    max_level_rdd = max_level.srdd.rdd()

                    adjust_tile_size = (
                        (tile_size and max_level.layer_metadata.layout_definition.tileLayout.tileCols != tile_size)
                        or (tile_size and max_level.layer_metadata.layout_definition.tileLayout.tileRows != tile_size)
                        or max_level.layer_metadata.layout_definition.tileLayout.tileCols % 16 != 0
                        or max_level.layer_metadata.layout_definition.tileLayout.tileRows % 16 != 0
                    )

                    if adjust_tile_size:
                        target_tile_size = (
                            tile_size
                            or get_backend_config().default_tile_size
                            or get_jvm().org.openeo.geotrelliscommon.DataCubeParameters().tileSize()
                        )

                        max_level_rdd = get_jvm().org.openeo.geotrellis.OpenEOProcesses().retile(
                            max_level_rdd,
                            target_tile_size,
                            target_tile_size,
                            0,
                            0,
                        )
                    max_level_rdd = self._wrap_with_band_names(max_level_rdd)

                    if batch_mode and is_temporal_layer:
                        compression = get_jvm().geotrellis.raster.io.geotiff.compression.DeflateCompression(
                            zlevel)

                        if tile_grid:
                            java_items = (get_jvm()
                                .org.openeo.geotrellis.geotiff.package.saveStitchedTileGridTemporal(
                                max_level_rdd, save_directory, tile_grid, compression, gtiff_options))
                        elif sample_by_feature:
                            format_opts.validate_sample_by_feature_with_separate_asset_per_band()
                            # EP-3874 user requests to output data by polygon
                            _log.info("Output one tiff file per feature and timestamp.")
                            geometries = format_options['geometries']
                            if isinstance(geometries, MultiPolygon):
                                geometries = GeometryCollection(geometries.geoms)
                            projected_polygons = to_projected_polygons(get_jvm(), geometries)
                            labels = self.get_labels(geometries,feature_id_property)
                            java_items = get_jvm().org.openeo.geotrellis.geotiff.package.saveSamples(
                                max_level_rdd, save_directory, projected_polygons, labels, compression,
                                gtiff_options)
                        else:
                            java_items = (
                                get_jvm().org.openeo.geotrellis.geotiff.package.saveRDDTemporalAllowAssetPerBand(
                                    max_level_rdd,
                                    save_directory,
                                    zlevel,
                                    get_jvm().scala.Option.apply(crop_extent),
                                    gtiff_options,
                                )
                            )

                        return with_gdalinfo(job_items.items_from_java(java_items))
                    elif batch_mode and not is_temporal_layer and sample_by_feature:
                        format_opts.validate_sample_by_feature_with_separate_asset_per_band()
                        # EP-3874 user requests to output data by polygon
                        _log.info("Output one tiff file per feature.")
                        geometries = format_options['geometries']
                        if isinstance(geometries, MultiPolygon):
                            geometries = GeometryCollection(geometries.geoms)
                        projected_polygons = to_projected_polygons(get_jvm(), geometries)
                        labels = self.get_labels(geometries,feature_id_property)
                        compression = get_jvm().geotrellis.raster.io.geotiff.compression.DeflateCompression(
                            zlevel)
                        java_items = get_jvm().org.openeo.geotrellis.geotiff.package.saveSamplesSpatial(
                            max_level_rdd, save_directory, projected_polygons, labels, compression,
                            gtiff_options)
                        return with_gdalinfo(job_items.items_from_java(java_items))
                    else:
                        if tile_grid:
                            java_items = self._save_stitched_tile_grid(
                                max_level,
                                save_directory,
                                tile_grid,
                                gtiff_options,
                                crop_bounds,
                                zlevel=zlevel,
                            )
                        else:
                            java_items = get_jvm().org.openeo.geotrellis.geotiff.package.saveRDDAllowAssetPerBand(
                                max_level_rdd,
                                band_count,
                                str(save_filename),
                                zlevel,
                                get_jvm().scala.Option.apply(crop_extent),
                                gtiff_options,
                            )

                        return with_gdalinfo(job_items.items_from_java(java_items))
            else:
                if not save_filename.endswith(".png"):
                    save_filename = save_filename + ".png"

                png_options = get_jvm().org.openeo.geotrellis.png.PngOptions()
                set_temporal_extent(png_options)
                color_cmap = get_color_cmap()
                if color_cmap is not None:
                    png_options.setColorMap(color_cmap)
                png_crop_extent = None
                if crop_bounds:
                    png_crop_extent = get_jvm().geotrellis.vector.Extent(
                        crop_bounds.xmin, crop_bounds.ymin, crop_bounds.xmax, crop_bounds.ymax
                    )
                java_item = get_jvm().org.openeo.geotrellis.png.package.saveStitched(
                    self._wrap_with_band_names(max_level.srdd.rdd()), save_filename, png_crop_extent, png_options
                )
                return job_items.items_from_java([java_item])

        elif format == "NETCDF":
            band_names = ["var"]
            bands = None
            dim_names = {}
            if self.metadata.has_band_dimension():
                bands = [dict_no_none(**b._asdict()) for b in self.metadata.bands]
                band_names = self.metadata.band_names
                dim_names['bands'] = self.metadata.band_dimension.name
            if self.metadata.has_temporal_dimension():
                dim_names['t'] = self.metadata.temporal_dimension.name
            global_metadata = format_opts.file_metadata
            zlevel = format_opts.zlevel
            add_bands_statistics = format_opts.add_bands_statistics
            for band_name, band_metadata in bands_metadata.items():
                for tag, value in band_metadata.items():
                    bands_metadata[band_name][tag] = str(value)

            if batch_mode and sample_by_feature:
                _log.info("Output one netCDF file per feature.")
                geometries = format_options['geometries']
                if isinstance(geometries, MultiPolygon):
                    geometries = GeometryCollection(geometries.geoms)
                projected_polygons = to_projected_polygons(get_jvm(), geometries)
                labels = self.get_labels(geometries,feature_id_property)
                netcdf_options = get_jvm().org.openeo.geotrellis.netcdf.NetCDFOptions()
                netcdf_options.setBandNames(band_names)
                netcdf_options.setDimensionNames(dim_names)
                netcdf_options.setAttributes(global_metadata)
                netcdf_options.setBandsMetadata(bands_metadata)
                netcdf_options.setAddBandStatistics(add_bands_statistics)
                netcdf_options.setRetainNoDataTiles(retain_nodata_tiles)
                set_temporal_extent(netcdf_options)
                if max_level.layer_type != gps.LayerType.SPATIAL:
                    _log.debug(f"projected_polygons carries {len(projected_polygons.polygons())} polygons")
                    java_items = get_jvm().org.openeo.geotrellis.netcdf.NetCDFRDDWriter.saveSamples(
                        self._wrap_with_band_names(max_level.srdd.rdd()),
                        save_directory,
                        projected_polygons,
                        labels,
                        netcdf_options,
                        filename_prefix,
                    )
                else:
                    java_items = get_jvm().org.openeo.geotrellis.netcdf.NetCDFRDDWriter.saveSamplesSpatial(
                        self._wrap_with_band_names(max_level.srdd.rdd()),
                        save_directory,
                        projected_polygons,
                        labels,
                        netcdf_options,
                        filename_prefix,
                    )

                return job_items.items_from_java(java_items)
            else:
                originalName = pathlib.Path(filename)
                filename_tmp = (
                    (filename_prefix.get() if filename_prefix.isDefined() else "openEO") + ".nc"
                    if originalName.name == "out"
                    else originalName.name
                )
                if not stitch:
                    filename = save_directory + "/" + filename_tmp
                    netcdf_options = get_jvm().org.openeo.geotrellis.netcdf.NetCDFOptions()
                    netcdf_options.setBandNames(band_names)
                    netcdf_options.setDimensionNames(dim_names)
                    netcdf_options.setAttributes(global_metadata)
                    netcdf_options.setBandsMetadata(bands_metadata)
                    netcdf_options.setZLevel(zlevel)
                    netcdf_options.setAddBandStatistics(add_bands_statistics)
                    netcdf_options.setRetainNoDataTiles(retain_nodata_tiles)
                    set_temporal_extent(netcdf_options)
                    if strict_cropping:
                        netcdf_options.setCropBounds(crop_extent)
                        java_items = get_jvm().org.openeo.geotrellis.netcdf.NetCDFRDDWriter.writeRasters(
                            self._wrap_with_band_names(max_level.srdd.rdd()),
                            filename,netcdf_options
                        )
                    else:
                        if max_level.layer_type != gps.LayerType.SPATIAL:
                            java_items = get_jvm().org.openeo.geotrellis.netcdf.NetCDFRDDWriter.saveSingleNetCDF(
                                self._wrap_with_band_names(max_level.srdd.rdd()),
                                filename,
                                netcdf_options,
                            )
                        else:
                            java_items = get_jvm().org.openeo.geotrellis.netcdf.NetCDFRDDWriter.saveSingleNetCDFSpatial(
                                self._wrap_with_band_names(max_level.srdd.rdd()),
                                filename,
                                netcdf_options,
                            )
                    return job_items.items_from_java(java_items)

                else:
                    if not tiled:
                        result=self._collect_as_xarray(max_level, crop_bounds, crop_dates)
                    else:
                        result=self._collect_as_xarray(max_level)

                    XarrayIO.to_netcdf_file(array=result, path=filename)
                    if batch_mode:
                        asset = {
                            "href": filename,
                            "roles": ["data"],
                            "type": "application/x-netcdf",
                        }
                        if bands is not None:
                            asset["bands"] = bands

                        return job_items.single_asset_item(asset_key="openEO", asset=asset)

        elif format == "JSON":
            # saving to json, this is potentially big in memory
            # get result as xarray
            if not tiled:
                result=self._collect_as_xarray(max_level, crop_bounds, crop_dates)
            else:
                result = self._collect_as_xarray(max_level)

            XarrayIO.to_json_file(array=result, path=filename)

        elif format == "ZARR":
            zarr_options = self._zarr_options(format_opts)
            if crop_extent is not None:
                zarr_options.setCropBounds(crop_extent)
            to_zip = format_opts.to_zip or not batch_mode
            upload_zip_to_s3 = (
                to_zip
                and save_filename.startswith("s3://")
                and ConfigParams().is_kube_deploy
                and not get_backend_config().fuse_mount_batchjob_s3_bucket
            )
            zarr_base = (
                filename if (to_zip and save_filename.startswith("s3://") and not upload_zip_to_s3) else save_filename
            )
            zarr_file = self.zarr_path(zarr_base, filename_prefix.get() if filename_prefix.isDefined() else None)
            if upload_zip_to_s3:
                temp_dir = None
                write_zarr_path = f"{zarr_file[:-5]}_tmp_{uuid.uuid4().hex}.zarr"
            elif batch_mode:
                temp_dir = None
                write_zarr_path = zarr_file
            else:
                # ZARR chunks are written by executors, so stage on storage shared with the driver
                temp_dir = temp_shared_dir(prefix="zarr_", message="sync ZARR output")
                write_zarr_path = os.path.join(temp_dir, os.path.basename(zarr_file))

            set_temporal_extent(zarr_options)
            if upload_zip_to_s3:
                s3_client = format_options.get("s3_client")
                try:
                    java_item = self._save_zarr_executors(max_level, write_zarr_path, zarr_options)
                    items = job_items.items_from_java([java_item])
                    href = zarr_file + ".zip"
                    self._zip_and_upload_s3_zarr(write_zarr_path, href, s3_client=s3_client)
                    for item in items.values():
                        for asset in item["assets"].values():
                            asset.update(href=href, type="application/zip")
                finally:
                    self._delete_s3_prefix(write_zarr_path, s3_client=s3_client)
                return items

            java_item = self._save_zarr_executors(max_level, write_zarr_path, zarr_options)
            items = job_items.items_from_java([java_item])
            if to_zip:
                # TODO: move the zipping to openeo-geotrellis-extensions, so the item is final when it is returned.
                shutil.make_archive(write_zarr_path, "zip", write_zarr_path)
                zip_file = write_zarr_path + ".zip"
                href = zarr_file + ".zip"
                if temp_dir:
                    shutil.move(zip_file, href)
                for item in items.values():
                    for asset in item["assets"].values():
                        asset.update(href=href, type="application/zip")
            return items

        elif format == "DEBUG_GENERAL":
            # Write debug information to a json file without going through spark.
            debug_output = {"layer_metadata": {}, "cube_metadata": {}}
            metadata_sc = max_level.srdd.rdd().metadata()
            layer_metadata_py: gps.Metadata = convert_scala_metadata(
                metadata_sc, epoch_ms_to_datetime=_instant_ms_to_minute, logger=_log
            )
            debug_output["layer_metadata"] = layer_metadata_py.to_dict()
            if self.metadata:
                debug_output["cube_metadata"] = self.metadata.to_dict()
            with open(filename, "w") as f:
                json.dump(debug_output, f, indent=4, default=str)
        # Unsupported formats are rejected eagerly in SaveResultFormatOptions.parse().

        return job_items.single_asset_item(
            asset_key="openEO",
            asset={"href": filename, "roles": ["data"]},
            item_extra={"properties": {"datetime": None}, "geometry": None, "bbox": None},
        )

    def get_labels(self, geometries, feature_id_property=None):
        # TODO: return more descriptive labels/ids than these autoincrement strings (when possible)?
        if isinstance(geometries, DelayedVector):
            return [str(i) for i, _ in enumerate(geometries.geometries)]
        elif isinstance(geometries, DriverVectorCube):
            if feature_id_property is not None:
                values = geometries.get_band_values(feature_id_property)
                if values is not None:
                    return [str(v) for v in values]
                else:
                    _log.warning(f"save_result: a feature_id_property '{feature_id_property}' was specified, but could not find  labels in the vector cube: {geometries}.")

            return [str(i) for i in range(geometries.geometry_count())]
        elif isinstance(geometries, BaseMultipartGeometry):
            return [str(i) for i in range(len(geometries.geoms))]
        elif isinstance(geometries, BaseGeometry):
            return ["0"]
        else:
            _log.warning(f"get_labels: unhandled geometries type {type(geometries)}")
            return ["0"]

    def _collect_as_xarray(self, rdd, crop_bounds=None, crop_dates=None):
        # windows/dims are tuples of (xmin/mincol,ymin/minrow,width/cols,height/rows)
        layout_pix=rdd.layer_metadata.layout_definition.tileLayout
        layout_win=(0, 0, layout_pix.layoutCols*layout_pix.tileCols, layout_pix.layoutRows*layout_pix.tileRows)
        layout_extent=rdd.layer_metadata.layout_definition.extent
        layout_dim=(layout_extent.xmin, layout_extent.ymin, layout_extent.xmax-layout_extent.xmin, layout_extent.ymax-layout_extent.ymin)
        xres=layout_dim[2]/layout_win[2]
        yres=layout_dim[3]/layout_win[3]
        if crop_bounds:
            xmin=math.floor((crop_bounds.xmin-layout_extent.xmin)/xres)
            ymin=math.floor((crop_bounds.ymin-layout_extent.ymin)/yres)
            xmax= math.ceil((crop_bounds.xmax-layout_extent.xmin)/xres)
            ymax= math.ceil((crop_bounds.ymax-layout_extent.ymin)/yres)
            crop_win=(xmin, ymin, xmax-xmin, ymax-ymin)
        else:
            xmin = rdd.layer_metadata.bounds.minKey.col
            xmax = rdd.layer_metadata.bounds.maxKey.col + 1
            ymin = rdd.layer_metadata.bounds.minKey.row
            ymax = rdd.layer_metadata.bounds.maxKey.row + 1
            crop_win = (
                xmin * layout_pix.tileCols,
                ymin * layout_pix.tileRows,
                (xmax - xmin) * layout_pix.tileCols,
                (ymax - ymin) * layout_pix.tileRows,
            )
        crop_dim = (
            layout_dim[0] + crop_win[0] * xres,
            layout_dim[1] + crop_win[1] * yres,
            crop_win[2] * xres,
            crop_win[3] * yres,
        )

        # build metadata for the xarrays
        # coordinates are in the order of t,bands,x,y
        dims=[]
        coords={}
        has_time=self.metadata.has_temporal_dimension()
        if has_time:
            dims.append('t')
        has_bands=self.metadata.has_band_dimension()
        if has_bands:
            dims.append("bands")
            coords["bands"] = self.metadata.band_names
        dims.append("x")
        coords["x"] = np.linspace(crop_dim[0] + 0.5 * xres, crop_dim[0] + crop_dim[2] - 0.5 * xres, crop_win[2])
        dims.append("y")
        coords["y"] = np.linspace(crop_dim[1] + 0.5 * yres, crop_dim[1] + crop_dim[3] - 0.5 * yres, crop_win[3])

        def stitch_at_time(crop_win, layout_win, tiles):
            # value expected to be another tuple with the original spacetime key and the array
            subarrs = list(tiles)

            # get block sizes
            bw, bh = subarrs[0][1].cells.shape[-2:]
            bbands = sum(subarrs[0][1].cells.shape[:-2]) if len(subarrs[0][1].cells.shape) > 2 else 1
            wbind = np.arange(0, bbands)
            dtype = subarrs[0][1].cells.dtype
            nodata = subarrs[0][1].no_data_value

            # allocate collector ndarray
            if nodata:
                window=np.full((bbands,crop_win[2],crop_win[3]), nodata, dtype)
            else:
                window=np.empty((bbands,crop_win[2],crop_win[3]), dtype)
            wxind=np.arange(crop_win[0],crop_win[0]+crop_win[2])
            wyind=np.arange(crop_win[1],crop_win[1]+crop_win[3])

            # override classic bottom-left corner coord system to top-left
            # note that possible key types are SpatialKey and SpaceTimeKey, but since at this level only col/row is used, casting down to SpatialKey
            switch_topleft=True
            tp=(0,1,2)
            if switch_topleft:
                nyblk = int(layout_win[3] / bh) - 1
                subarrs = list(map(lambda t: (SpatialKey(t[0].col, nyblk - t[0].row), t[1]), subarrs))
                tp = (0, 2, 1)

            # loop over blocks and merge into
            for iblk in subarrs:
                iwin=(iblk[0].col*bw, iblk[0].row*bh, bw, bh)
                iarr=iblk[1].cells
                iarr=iarr.reshape((-1,bh,bw)).transpose(tp)
                ixind=np.arange(iwin[0],iwin[0]+iwin[2])
                iyind=np.arange(iwin[1],iwin[1]+iwin[3])
                if switch_topleft:
                    iyind = iyind[::-1]
                xoverlap = np.intersect1d(wxind, ixind, True, True)
                yoverlap = np.intersect1d(wyind, iyind, True, True)
                if len(xoverlap[1]) > 0 and len(yoverlap[1] > 0):
                    window[np.ix_(wbind, xoverlap[1], yoverlap[1])] = iarr[np.ix_(wbind, xoverlap[2], yoverlap[2])]

            # return date (or None) - window tuple
            return window

        # at every date stitch together the layer, still on the workers
        # mapped=list(map(lambda t: (t[0].row,t[0].col),rdd.to_numpy_rdd().collect())); min(mapped); max(mapped)
        collection = (
            rdd.to_numpy_rdd()
            .map(lambda t: (t[0].instant if has_time else None, (t[0], t[1])))
            .groupByKey()
            .mapValues(partial(stitch_at_time, crop_win, layout_win))
            .collect()
        )

        # only for debugging on driver, do not use in production
        #         collection=rdd\
        #             .to_numpy_rdd()\
        #             .filter(lambda t: (t[0].instant>=crop_dates[0] and t[0].instant<=crop_dates[1]) if has_time else True)\
        #             .map(lambda t: (t[0].instant if has_time else None, (t[0], t[1])))\
        #             .groupByKey()\
        #             .collect()
        #         collection=list(map(partial(stitch_at_time, crop_win, layout_win),collection))

        if len(collection) == 0:
            return xr.DataArray(
                np.full([0] * len(dims), 0), dims=dims, coords=dict(map(lambda k: (k[0], []), coords.items()))
            )

        if len(collection) > 1:
            collection.sort(key=lambda i: i[0])

        if not has_bands:
            #no bands defined, so we need to force the data to only have 2 dimensions
            collection=list(map(lambda i: (i[0],i[1][0] if len(i[1].shape)>2 else i[1]), collection))

        # collect to an xarray
        if has_time:
            collection=list(zip(*collection))
            coords['t']=list(map(lambda i: np.datetime64(i),collection[0]))
            npresult=np.stack(collection[1])
            # TODO: this is a workaround if metadata goes out of sync, fix upstream process nodes to update metdata
            if has_bands and len(coords['bands'])!=npresult.shape[-3]:
                coords['bands']=[ 'band_'+str(i) for i in range(npresult.shape[-3])]
            result=xr.DataArray(npresult,dims=dims,coords=coords)
        else:
            # TODO error if len > 1
            result = xr.DataArray(collection[0][1], dims=dims, coords=coords)

        # add some metadata
        projCRS = pyproj.CRS.from_string(rdd.layer_metadata.crs)
        result=result.assign_attrs(dict(
            # TODO: layer_metadata is always 255, regardless of dtype, only correct inside the rdd-s
            nodata=rdd.layer_metadata.no_data_value,
            # TODO: crs seems to be recognized when saving to netcdf and loading with gdalinfo/qgis, but yet projection is incorrect https://github.com/pydata/xarray/issues/2288
            crs=projCRS.to_proj4()
        ))

        # Some things we need to do to make GDAL
        # and other software recognize the CRS
        # cfr: https://github.com/pydata/xarray/issues/2288
        result.coords["spatial_ref"] = 0
        result.coords["spatial_ref"].attrs["spatial_ref"] = projCRS.to_wkt()
        result.coords["spatial_ref"].attrs["crs_wkt"] = projCRS.to_wkt()
        result.attrs["grid_mapping"] = "spatial_ref"

        return result

    @classmethod
    def _reproject_extent(cls, src_crs, dst_crs, xmin, ymin, xmax, ymax):
        src_proj = pyproj.Proj(src_crs)
        dst_proj = pyproj.Proj(dst_crs)

        def reproject_point(x, y):
            transformer = pyproj.Transformer.from_crs(src_crs, dst_crs, always_xy=True)
            return tuple(float(coordinate) for coordinate in transformer.transform(x, y))

        reprojected_xmin1, reprojected_ymin1 = reproject_point(xmin, ymin)
        reprojected_xmax1, reprojected_ymax1 = reproject_point(xmax, ymax)
        reprojected_xmin2, reprojected_ymax2 = reproject_point(xmin, ymax)
        reprojected_xmax2, reprojected_ymin2 = reproject_point(xmax, ymin)
        crop_bounds = \
            Extent(xmin=min(reprojected_xmin1,reprojected_xmin2), ymin=min(reprojected_ymin1,reprojected_ymin2),
                   xmax=max(reprojected_xmax1,reprojected_xmax2), ymax=max(reprojected_ymax1,reprojected_ymax2))
        return crop_bounds


    def _save_stitched(self, spatial_rdd, path, gtiff_options, crop_bounds=None, zlevel=6) -> 'Extent':
        jvm = get_jvm()

        max_compression = jvm.geotrellis.raster.io.geotiff.compression.DeflateCompression(zlevel)

        if crop_bounds:
            return jvm.org.openeo.geotrellis.geotiff.package.saveStitched(spatial_rdd.srdd.rdd(), path, crop_bounds._asdict(),
                                                                          max_compression, gtiff_options)
        else:
            return jvm.org.openeo.geotrellis.geotiff.package.saveStitched(spatial_rdd.srdd.rdd(), path, max_compression, gtiff_options)

    def _save_stitched_tile_grid(
        self, spatial_rdd, save_directory, tile_grid, gtiff_options, crop_bounds=None, zlevel=6
    ):
        jvm = get_jvm()
        max_compression = jvm.geotrellis.raster.io.geotiff.compression.DeflateCompression(zlevel)

        if crop_bounds:
            return jvm.org.openeo.geotrellis.geotiff.package.saveStitchedTileGrid(
                spatial_rdd.srdd.rdd(), save_directory, tile_grid, crop_bounds._asdict(), max_compression, gtiff_options
            )
        else:
            return jvm.org.openeo.geotrellis.geotiff.package.saveStitchedTileGrid(
                spatial_rdd.srdd.rdd(), save_directory, tile_grid, max_compression, gtiff_options
            )

    def _crop_bounds_and_extent(self, layer: TiledRasterLayer, strict_cropping: bool):
        """
        Bounds (in the CRS of the layer) to crop the output to, as a Python bounding box and as a geotrellis Extent;
        both are None if the output should not be cropped.
        """
        if self.metadata.spatial_extent and strict_cropping:
            bbox = self.metadata.spatial_extent
            crs = bbox.get("crs") or "EPSG:4326"
            if isinstance(crs, int):
                crs = "EPSG:%d" % crs
            crop_bounds = self._reproject_extent(
                src_crs=CRS.from_user_input(crs),
                dst_crs=layer.layer_metadata.crs,
                xmin=bbox["west"],
                ymin=bbox["south"],
                xmax=bbox["east"],
                ymax=bbox["north"],
            )
            crop_extent = get_jvm().geotrellis.vector.Extent(
                float(crop_bounds.xmin), float(crop_bounds.ymin), float(crop_bounds.xmax), float(crop_bounds.ymax)
            )
            return crop_bounds, crop_extent
        return None, None

    @staticmethod
    def zarr_path(save_filename: str, filename_prefix: Optional[str] = None) -> str:
        zarr_file = save_filename
        if not zarr_file.endswith(".zarr"):
            zarr_file = zarr_file + ".zarr"
        if filename_prefix is not None:
            if zarr_file.startswith("s3://"):
                prefix_dir, _, name = zarr_file.rpartition("/")
                ext = name[name.index(".") :]
                zarr_file = f"{prefix_dir}/{filename_prefix}{ext}"
            else:
                p = pathlib.Path(zarr_file)
                ext = p.name[p.name.index(".") :]
                zarr_file = str(p.parent / (filename_prefix + ext))
        return zarr_file

    def _zarr_options(self, format_opts: Optional[job_items.SaveResultFormatOptions] = None):
        zarr_options = get_jvm().org.openeo.geotrellis.zarr.ZarrOptions()
        if self.metadata.has_band_dimension():
            band_names = self.metadata.band_names
            number_bands = len(band_names)
            zarr_options.setBands(number_bands, band_names)
        else:
            zarr_options.setBands(1)
        if format_opts is not None:
            if format_opts.shard_size:
                zarr_options.setShardSize(format_opts.shard_size)
            if format_opts.chunk_size:
                zarr_options.setChunkSize(format_opts.chunk_size)
        return zarr_options

    @staticmethod
    def zarr_assets(save_filename: str, zarr_file: str, *, to_zip: bool) -> Dict[str, StacAsset]:
        if to_zip:
            shutil.make_archive(zarr_file, "zip", zarr_file)
            return {
                str(os.path.basename(zarr_file + ".zip")): {
                    "href": zarr_file + ".zip",
                    "roles": ["data"],
                    "type": "application/zip",
                }
            }
        return {
            str(save_filename): {
                "href": zarr_file,
                "roles": ["data"],
                "type": "application/vnd+zarr",
            }
        }

    @staticmethod
    def _split_s3_uri(s3_uri: str) -> Tuple[str, str]:
        without_scheme = s3_uri[len("s3://") :]
        bucket, key = without_scheme.split("/", 1)
        return bucket, key.lstrip("/")

    @classmethod
    def _zip_and_upload_s3_zarr(cls, staging_s3_uri: str, target_zip_s3_uri: str, *, s3_client=None) -> None:
        from openeogeotrellis.integrations.s3_client import S3ClientBuilder

        src_bucket, src_prefix = cls._split_s3_uri(staging_s3_uri)
        dst_bucket, dst_key = cls._split_s3_uri(target_zip_s3_uri)
        client = s3_client or S3ClientBuilder.from_bucket(src_bucket)
        prefix = src_prefix.rstrip("/") + "/"

        with tempfile.TemporaryDirectory(prefix="zarr_zip_") as tmp_dir:
            local_zarr = os.path.join(tmp_dir, "store.zarr")
            os.makedirs(local_zarr, exist_ok=True)
            paginator = client.get_paginator("list_objects_v2")
            for page in paginator.paginate(Bucket=src_bucket, Prefix=prefix):
                for obj in page.get("Contents", []):
                    key = obj["Key"]
                    if key.endswith("/"):
                        continue
                    rel_path = key[len(prefix) :]
                    local_file = os.path.join(local_zarr, rel_path)
                    os.makedirs(os.path.dirname(local_file), exist_ok=True)
                    client.download_file(src_bucket, key, local_file)
            zip_file = shutil.make_archive(local_zarr, "zip", local_zarr)
            upload_client = client if dst_bucket == src_bucket else S3ClientBuilder.from_bucket(dst_bucket)
            upload_client.upload_file(zip_file, dst_bucket, dst_key)

    @classmethod
    def _delete_s3_prefix(cls, s3_uri: str, *, s3_client=None) -> None:
        from openeogeotrellis.integrations.s3_client import S3ClientBuilder

        try:
            bucket, raw_prefix = cls._split_s3_uri(s3_uri)
            client = s3_client or S3ClientBuilder.from_bucket(bucket)
            prefix = raw_prefix.rstrip("/") + "/"
            paginator = client.get_paginator("list_objects_v2")
            for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
                keys = [{"Key": obj["Key"]} for obj in page.get("Contents", [])]
                for i in range(0, len(keys), 1000):
                    client.delete_objects(Bucket=bucket, Delete={"Objects": keys[i : i + 1000]})
        except Exception:
            _log.warning(f"Failed to clean up temporary Zarr staging prefix {s3_uri}", exc_info=True)

    def _save_zarr_executors(self, layer: TiledRasterLayer, path, zarr_options):
        jvm = get_jvm()
        wrapped = self._wrap_with_band_names(layer.srdd.rdd())
        if layer.layer_type != gps.LayerType.SPATIAL:
            return jvm.org.openeo.geotrellis.zarr.ZarrWriter.saveZarr(wrapped, path, zarr_options)
        else:
            return jvm.org.openeo.geotrellis.zarr.ZarrWriter.saveZarrSpatial(wrapped, path, zarr_options)

    def plan_shards(
        self,
        shard_size: int,
        shard_size_x: Optional[int] = None,
        *,
        strict_cropping: bool = True,
    ):
        """
        Divide the output of this cube in shards of ``shard_size`` (height) by ``shard_size_x`` (width) pixels,
        see ``ShardPlanner.planShards``.
        This does not compute any data. Raises a py4j error if the shard size is not a multiple of the tile size.
        """
        layer = self.get_max_level()
        _, crop_extent = self._crop_bounds_and_extent(layer, strict_cropping)
        planner = get_jvm().org.openeo.geotrellis.sharding.ShardPlanner
        if shard_size_x is None or shard_size_x == shard_size:
            return planner.planShards(layer.srdd.rdd().metadata(), crop_extent, shard_size)
        return planner.planShards(layer.srdd.rdd().metadata(), crop_extent, shard_size, shard_size_x)

    def save_zarr_shard(
        self,
        zarr_file: str,
        plan,
        shard,
        *,
        reference=None,
        format_opts: Optional[job_items.SaveResultFormatOptions] = None,
    ):
        """
        Compute and write one shard (see `plan_shards`) of the Zarr output at `zarr_file`.

        :param reference: result of the first shard that contained data; None if this is that shard
        :return: the `ZarrShardResult` (a `ShardResult`), which is empty if the shard has no data
        """
        layer = self.get_max_level()
        zarr_options = self._zarr_options(format_opts)
        zarr_options.setShard(plan, shard)
        if reference is not None:
            zarr_options.setReference(reference)
        wrapped = self._wrap_with_band_names(layer.srdd.rdd())
        writer = get_jvm().org.openeo.geotrellis.zarr.ZarrWriter
        if layer.layer_type != gps.LayerType.SPATIAL:
            return writer.saveZarrShard(wrapped, zarr_file, zarr_options)
        return writer.saveZarrShardSpatial(wrapped, zarr_file, zarr_options)

    @callsite
    def ndvi(self, **kwargs) -> 'GeopysparkDataCube':
        return self._ndvi_v10(**kwargs)

    def _ndvi_v10(self, nir: str = None, red: str = None, target_band: str = None) -> 'GeopysparkDataCube':
        """1.0-style of ndvi process"""
        if not self.metadata.has_band_dimension():
            raise OpenEOApiException(
                status_code=400,
                code="DimensionAmbiguous",
                message="dimension of type `bands` is not available or is ambiguous.",
            )

        if target_band and target_band in self.metadata.band_names:
            raise OpenEOApiException(
                status_code=400,
                code="BandExists",
                message="A band with the specified target name exists.",
            )

        def first_index_if(coll, pred, *fallbacks):
            try:
                return next((i for i, elem in enumerate(coll) if pred(elem)))
            except StopIteration:
                if fallbacks:
                    head, *tail = fallbacks
                    return first_index_if(coll, head, *tail)
                else:
                    return None

        if not red:
            red_index = first_index_if(self.metadata.bands, lambda b: b.common_name == 'red')
        else:
            red_index = first_index_if(self.metadata.bands, lambda b: b.name == red, lambda b: b.common_name == red)

        if not nir:
            nir_index = first_index_if(self.metadata.bands, lambda b: b.common_name == 'nir')
        else:
            nir_index = first_index_if(self.metadata.bands, lambda b: b.name == nir, lambda b: b.common_name == nir)

        if red_index is None:
            raise OpenEOApiException(
                status_code=400,
                code="RedBandAmbiguous",
                message="The red band can't be resolved, please specify a band name.",
            )
        if nir_index is None:
            raise OpenEOApiException(
                status_code=400,
                code="NirBandAmbiguous",
                message="The NIR band can't be resolved, please specify a band name.",
            )

        ndvi_collection = self._ndvi_collection(red_index, nir_index,append=bool(target_band))

        if target_band:  # append a new band named $target_band
            result_metadata = self.metadata.append_band(Band(name=target_band, common_name=target_band, wavelength_um=None))
        else:  # drop all bands
            result_metadata = self.metadata.reduce_dimension("bands")

        return GeopysparkDataCube(pyramid=ndvi_collection.pyramid, metadata=result_metadata)

    def _ndvi_collection(self, red_index: int, nir_index: int, append=False) -> 'GeopysparkDataCube':
        reduce_graph = {
            "red": {
                "process_id": "array_element",
                "arguments": {"data": {"from_parameter": "data"}, "index": red_index}
            },
            "nir": {
                "process_id": "array_element",
                "arguments": {"data": {"from_parameter": "data"}, "index": nir_index}
            },
            "nirminusred": {
                "process_id": "subtract",
                "arguments": {
                    "x": {"from_node": "nir"},
                    "y": {"from_node": "red"},
                }
            },
            "nirplusred": {
                "process_id": "add",
                "arguments": {
                    "x": {"from_node": "nir"},
                    "y": {"from_node": "red"},
                }
            },
            "ndvi": {
                "process_id": "divide",
                "arguments": {
                    "x": {"from_node": "nirminusred"},
                    "y": {"from_node": "nirplusred"},
                },
                "result": not append,
            },
            "array_append": {
                "process_id": "array_append",
                "arguments": {
                    "data": {"from_parameter": "data"},
                    "value": {"from_node": "ndvi"},
                },
                "result": append,
            },
        }

        visitor = GeotrellisTileProcessGraphVisitor()

        return self.reduce_bands(visitor.accept_process_graph(reduce_graph))

    @callsite
    def atmospheric_correction(
        self,
        method: Optional[str] = None,
        elevation_model: Optional[str] = None,
        options: Optional[dict] = None,
    ) -> "GeopysparkDataCube":
        supported_methods = ["ICOR", "SMAC"]
        supported_missons = ["SENTINEL2", "LANDSAT8"]

        method = method or supported_methods[0]
        elevation_model = elevation_model or "DEM"
        options = options or {}
        # TODO: smarter mission_id fallback?
        mission_id = options.get("mission_id") or supported_missons[0]
        append_debug_bands = bool(options.get("append_debug_bands"))

        def get_float(d: dict, key: str, default: float = np.nan) -> float:
            value = d.get(key)
            if value is None:
                value = default
            return value

        sza = get_float(options, "sza")
        vza = get_float(options, "vza")
        raa = get_float(options, "raa")
        gnd = get_float(options, "gnd")
        aot = get_float(options, "aot")
        cwv = get_float(options, "cwv")

        bandIds = self.metadata.band_names
        _log.info(f"atmospheric_correction: {method=} {mission_id=} {bandIds=}")
        if method.upper() not in supported_methods:
            raise ProcessParameterInvalidException(
                parameter="method",
                process="atmospheric_correction",
                reason=f"Unsupported method {method}, should be one of {supported_methods}",
            )
        if mission_id.upper() not in supported_missons:
            raise ProcessParameterInvalidException(
                parameter="missionId",
                process="atmospheric_correction",
                reason=f"Unsupported mission id {mission_id}, should be one of {supported_missons}",
            )
        atmo_corrected = self._apply_to_levels_geotrellis_rdd(
            lambda rdd, level: gps.get_spark_context()._jvm.org.openeo.geotrellis.icor.AtmosphericCorrection().correct(
                # ICOR or SMAC
                method,
                gps.get_spark_context()._jsc,
                rdd,
                bandIds,
                # [29.0, 5.0, 130.0, nodefault, nodefault, nodefault, 0.33],
                [sza, vza, raa, gnd, aot, cwv, 0.33],
                # DEM or SRTM
                elevation_model,
                # SENTINEL2 or LANDSAT8 for now
                mission_id,
                append_debug_bands,
            )
        )
        return atmo_corrected

    @callsite
    def aspect(self):
        new_metadata = self.metadata
        if self.metadata.has_band_dimension():
            band_names = [band_name + '_aspect' for band_name in self.metadata.band_names]
            new_metadata = self.metadata.with_new_band_names(band_names)
        def compute_aspect(rdd, level):
            pr = gps.get_spark_context()._jvm.org.openeo.geotrellis.OpenEOProcesses()
            return pr.aspect(rdd)
        return self._apply_to_levels_geotrellis_rdd(compute_aspect, metadata=new_metadata)

    @callsite
    def slope(self):
        new_metadata = self.metadata
        if self.metadata.has_band_dimension():
            band_names = [band_name + '_slope' for band_name in self.metadata.band_names]
            new_metadata = self.metadata.with_new_band_names(band_names)
        def compute_slope(rdd, level):
            pr = gps.get_spark_context()._jvm.org.openeo.geotrellis.OpenEOProcesses()
            return pr.slope(rdd)
        return self._apply_to_levels_geotrellis_rdd(compute_slope, metadata=new_metadata)

    def sar_backscatter(self, args: SarBackscatterArgs) -> 'GeopysparkDataCube':
        # Nothing to do: the actual SAR backscatter processing already happened in `load_collection`
        return self

    def corsa_compress(self) -> "GeopysparkDataCube":
        def compute_corsa_compress(rdd, level):
            pr = gps.get_spark_context()._jvm.org.openeo.geotrellis.OpenEOProcesses()
            return pr.corsaCompress(rdd)

        return self._apply_to_levels_geotrellis_rdd(
            compute_corsa_compress, metadata=self.metadata.with_new_band_names(["level_0", "level_1"])
        )

    def corsa_decompress(self) -> "GeopysparkDataCube":
        def compute_corsa_decompress(rdd, level):
            pr = gps.get_spark_context()._jvm.org.openeo.geotrellis.OpenEOProcesses()
            return pr.corsaDecompress(rdd)

        return self._apply_to_levels_geotrellis_rdd(
            compute_corsa_decompress,
            metadata=self.metadata.with_new_band_names(
                ["B02", "B03", "B04", "B05", "B06", "B07", "B08", "B8A", "B11", "B12"]
            ),
        )

    def corsa_compress_v2(self, patch_size: int) -> "GeopysparkDataCube":
        def compute_corsa_compress(rdd, level):
            pr = gps.get_spark_context()._jvm.org.openeo.geotrellis.OpenEOProcesses()
            return pr.corsaCompressV2(rdd, patch_size)

        return self._apply_to_levels_geotrellis_rdd(
            compute_corsa_compress, metadata=self.metadata.with_new_band_names(["level_0", "level_1"])
        )

    def corsa_decompress_v2(self, patch_size: int) -> "GeopysparkDataCube":
        def compute_corsa_decompress(rdd, level):
            pr = gps.get_spark_context()._jvm.org.openeo.geotrellis.OpenEOProcesses()
            return pr.corsaDecompressV2(rdd, patch_size)

        return self._apply_to_levels_geotrellis_rdd(
            compute_corsa_decompress,
            metadata=self.metadata.with_new_band_names(
                ["B02", "B03", "B04", "B05", "B06", "B07", "B08", "B8A", "B11", "B12"]
            ),
        )

    @callsite
    def resolution_merge(self, args: ResolutionMergeArgs) -> 'GeopysparkDataCube':
        high_band_indices = [self.metadata.get_band_index(b) for b in args.high_resolution_bands]
        low_band_indices = [self.metadata.get_band_index(b) for b in args.low_resolution_bands]
        #TODO only works for Sentinel-2, throw error otherwise
        merged = self._apply_to_levels_geotrellis_rdd(
            lambda rdd,
                   level: gps.get_spark_context()._jvm.org.openeo.geotrellis.ard.Pansharpening().pansharpen_sentinel2(
                rdd,
                high_band_indices,
                low_band_indices

            )
        )
        return merged

    @callsite
    def convert_data_type(self, data_type: str) -> 'GeopysparkDataCube':
        converted = self._apply_to_levels_geotrellis_rdd(
            lambda rdd,
                   level: gps.get_spark_context()._jvm.org.openeo.geotrellis.OpenEOProcesses().convertDataType(
                rdd,
                data_type
            )
        )
        return converted

    @callsite
    def predict_onnx(self, model: str) -> 'GeopysparkDataCube':
        converted = self._apply_to_levels_geotrellis_rdd(
            lambda rdd,
                   level: gps.get_spark_context()._jvm.org.openeo.geotrellis.OpenEOProcesses().predictONNX(
                rdd,
                model
            )
        )
        return converted


    def __str__(self):
        super_str = super().__str__()
        return f"{super_str} data type: {self.get_max_level().layer_metadata.cell_type}"
