import json
import zipfile
from pathlib import Path
from unittest import skip

import dirty_equals
import geopyspark as gps
import pytest
import zarr
from openeo_driver.errors import ProcessParameterInvalidException
import xarray as xr
from openeo.metadata import Band
from openeo_driver.util.geometry import geojson_to_geometry
from shapely import geometry

from openeogeotrellis.geopysparkdatacube import GeopysparkDataCube
from .data import get_test_data_file
from .datacube_fixtures import layer_with_two_bands_and_one_date


class TestDownload:
    def download_no_bands(self, tmp_path, format):
        input_layer = layer_with_two_bands_and_one_date()
        imagecollection = GeopysparkDataCube(pyramid=gps.Pyramid({0: input_layer}))
        res = imagecollection.save_result(str(tmp_path / "test_download_result.") + format, format=format)
        print(res)

    def download_no_args(self, tmp_path, format, format_options={}):
        input_layer = layer_with_two_bands_and_one_date()
        imagecollection = GeopysparkDataCube(pyramid=gps.Pyramid({0: input_layer}))
        imagecollection.metadata=imagecollection.metadata.add_dimension('band_one', 'band_one', 'bands')
        imagecollection.metadata=imagecollection.metadata.append_band(Band('band_two','',''))

        res = imagecollection.save_result(str(tmp_path / "test_download_result.") + format, format=format, format_options=format_options)
        print(res)
        return res
        #TODO how can we verify downloaded geotiffs, preferably without introducing a dependency on another library.

    def download_no_args_single_byte_band(self, tmp_path, format, format_options={}):
        input_layer = layer_with_two_bands_and_one_date().convert_data_type(gps.CellType.UINT8)
        imagecollection = GeopysparkDataCube(pyramid=gps.Pyramid({0: input_layer}))
        imagecollection.metadata=imagecollection.metadata.add_dimension('band_one', 'band_one', 'bands')
        imagecollection.metadata=imagecollection.metadata.append_band(Band('band_two','',''))
        imagecollection.filter_bands(['band_one'])


        res = imagecollection.save_result(str(tmp_path / "test_download_result_single_band.") + format, format=format, format_options=format_options)
        print(res)
        return res

    def download_masked(self, tmp_path, format):
        input_layer = layer_with_two_bands_and_one_date()
        imagecollection = GeopysparkDataCube(pyramid=gps.Pyramid({0: input_layer}))
        imagecollection.metadata=imagecollection.metadata.add_dimension('band_one', 'band_one', 'bands')
        imagecollection.metadata=imagecollection.metadata.append_band(Band('band_two','',''))

        polygon = geometry.Polygon([[0, 0], [1.9, 0], [1.9, 1.9], [0, 1.9]])
        imagecollection = imagecollection.mask_polygon(mask=polygon)

        filename = str(tmp_path / "test_download_masked_result.") + format
        res = imagecollection.save_result(filename, format=format)
        print(res)
        #TODO how can we verify downloaded geotiffs, preferably without introducing a dependency on another library.

    def download_masked_reproject(self, tmp_path, format):
        input_layer = layer_with_two_bands_and_one_date()
        imagecollection = GeopysparkDataCube(pyramid=gps.Pyramid({0: input_layer}))
        imagecollection.metadata=imagecollection.metadata.add_dimension('band_one', 'band_one', 'bands')
        imagecollection.metadata=imagecollection.metadata.append_band(Band('band_two','',''))

        polygon = geometry.Polygon([[0, 0], [1.9, 0], [1.9, 1.9], [0, 1.9]])
        import pyproj
        from shapely.ops import transform
        from functools import partial
        project = partial(
            pyproj.transform,
            pyproj.Proj(init="EPSG:4326"),  # source coordinate system
            pyproj.Proj(init="EPSG:3857"))  # destination coordinate system
        reprojected = transform(project, polygon)
        imagecollection = imagecollection.mask_polygon(mask=reprojected, srs="EPSG:3857")

        filename = str(tmp_path / "test_download_masked_result.3857.") + format
        res = imagecollection.save_result(filename, format=format)
        print(res)
        #TODO how can we verify downloaded geotiffs, preferably without introducing a dependency on another library.

    def test_download_geotiff_no_args(self, tmp_path):
        self.download_no_args(tmp_path, 'gtiff')

    def test_download_netcdf_no_bands(self, tmp_path):
        self.download_no_bands(tmp_path, 'netcdf')

    def test_download_netcdf_no_args(self, tmp_path):
        self.download_no_args(tmp_path, 'netcdf')

    def test_download_netcdf_no_args_batch(self, tmp_path):
        res = self.download_no_args(tmp_path, 'netcdf', {"batch_mode": True, "multidate": True})
        print(res)

    def test_download_json_no_args(self, tmp_path):
        self.download_no_args(tmp_path, 'json')

    def test_download_geotiff_colormap(self, tmp_path):
        self.download_no_args_single_byte_band(tmp_path, 'gtiff', {'colormap':{"0":0,"1":[0.5,0.1,0.2,0.5],"2":40000}})

    def test_download_png_colormap(self, tmp_path):
        self.download_no_args_single_byte_band(tmp_path, 'png', {'colormap':{"0":0,"1":[0.5,0.1,0.2,0.5],"2":40000}})

    def test_download_masked_geotiff(self, tmp_path):
        self.download_masked(tmp_path, 'gtiff')

    def test_download_masked_netcdf(self, tmp_path):
        self.download_masked(tmp_path, 'netcdf')

    def test_download_masked_json(self, tmp_path):
        self.download_masked(tmp_path, 'json')

    def test_download_masked_geotiff_reproject(self, tmp_path):
        self.download_masked_reproject(tmp_path, 'gtiff')

    def test_download_masked_netcdf_reproject(self, tmp_path):
        self.download_masked_reproject(tmp_path, 'netcdf')

    def test_download_masked_json_reproject(self, tmp_path):
        self.download_masked_reproject(tmp_path, 'json')

    def test_write_assets(self, tmp_path):
        input_layer = layer_with_two_bands_and_one_date()
        imagecollection = GeopysparkDataCube(pyramid=gps.Pyramid({0: input_layer}))
        imagecollection.metadata = imagecollection.metadata.add_dimension('band_one', 'band_one', 'bands')
        imagecollection.metadata = imagecollection.metadata.append_band(Band('band_two', '', ''))
        format = 'GTiff'

        print("tmp_path: " + str(tmp_path))
        res = imagecollection.write_assets(str(tmp_path / "ignored.tiff"), format=format,format_options={
            "multidate": True,
            "batch_mode": True,
            "filename_prefix": "filenamePrefixTest"
        })
        assert 1 == len(res)
        name, asset = next(iter(res.popitem()[1]["assets"].items()))
        assert Path(asset["href"]).parent == tmp_path
        assert asset["nodata"] == -1
        assert asset["roles"] == ["data"]
        assert 2 == len(asset["bands"])
        assert "filenamePrefixTest" in asset["href"]
        assert "image/tiff; application=geotiff; profile=cloud-optimized" == asset["type"]
        assert "openEO" in name

    with get_test_data_file("geometries/polygons02.geojson").open() as f:
        features = json.load(f)

    def test_write_assets_use_s3proxy_writes_to_s3_bucket(self, monkeypatch):
        imagecollection = GeopysparkDataCube(pyramid=gps.Pyramid({0: layer_with_two_bands_and_one_date()}))

        class Captured(Exception):
            pass

        def fake_save_stitched(self, spatial_rdd, path, *args, **kwargs):
            raise Captured(path)

        monkeypatch.setattr(GeopysparkDataCube, "_save_stitched", fake_save_stitched)

        with pytest.raises(Captured) as exc_info:
            imagecollection.write_assets(
                "/batch_jobs/j-123/out.tif",
                format="GTiff",
                format_options={"batch_mode": True, "stitch": True, "use_s3proxy": True, "s3_bucket": "my-bucket"},
            )
        assert exc_info.value.args[0] == "s3://my-bucket/batch_jobs/j-123/out.tif"

    def test_write_assets_samples(self, tmp_path):
        """

        See also:
            tests.test_batch_result.test_spatial_cube_to_netcdf_sample_by_feature
            tests.test_batch_result.test_unified_asset_keys_sample_by_feature
        """
        input_layer = layer_with_two_bands_and_one_date()
        imagecollection = GeopysparkDataCube(pyramid=gps.Pyramid({0: input_layer}))
        imagecollection.metadata = imagecollection.metadata.add_dimension('band_one', 'band_one', 'bands')
        imagecollection.metadata = imagecollection.metadata.append_band(Band('band_two', '', ''))
        format = 'GTiff'

        geometries = geojson_to_geometry(self.features)
        res = imagecollection.write_assets(
            str(tmp_path / "ignored.tiff"),
            format=format,
            format_options={
                "multidate": True,
                "batch_mode": True,
                "geometries": geometries,
                "sample_by_feature": True,
                "feature_id_property": "id",
                "filename_prefix": "filenamePrefixTest",
            },
        )

        assert len(res) == 5 #one item per date

        assets = {asset[1]["href"]: asset[1] for item in res.values() for asset in item['assets'].items()}

        expected = {
            str(tmp_path / name): {
                "bands": [
                    dirty_equals.IsPartialDict(name="band_one"),
                    dirty_equals.IsPartialDict(name="band_two"),
                ],
                "raster:bands": [
                    dirty_equals.IsPartialDict(name="band_one"),
                    dirty_equals.IsPartialDict(name="band_two"),
                ],
                "href": str(tmp_path / name),
                "data_type": "int32",
                "nodata": -1,
                "roles": ["data"],
                "type": "image/tiff; application=geotiff; profile=cloud-optimized",
                "proj:epsg": 4326,
                "proj:shape": dirty_equals.IsListOrTuple(length=2),
                "proj:bbox": dirty_equals.IsListOrTuple(length=4),
            }
            for name in [
                "filenamePrefixTest_2017-09-25Z_0.tif",
                "filenamePrefixTest_2017-09-25Z_1.tif",
                "filenamePrefixTest_2017-09-25Z_2.tif",
                "filenamePrefixTest_2017-09-25Z_3.tif",
                "filenamePrefixTest_2017-09-25Z_4.tif",
            ]
        }
        assert assets == expected

    def test_write_assets_samples_tile_grid_requires_batch_mode(self, tmp_path):
        input_layer = layer_with_two_bands_and_one_date()
        imagecollection = GeopysparkDataCube(pyramid=gps.Pyramid({0: input_layer}))
        imagecollection.metadata = imagecollection.metadata.add_dimension('band_one', 'band_one', 'bands')
        imagecollection.metadata = imagecollection.metadata.append_band(Band('band_two', '', ''))
        format = 'GTiff'

        with pytest.raises(ProcessParameterInvalidException, match="tile_grid can only be used for batch jobs"):
            imagecollection.write_assets(
                str(tmp_path / "test_download_result.tiff"),
                format=format,
                format_options={
                    "multidate": True,  # not used
                    "batch_mode": False,
                    "geometries": geojson_to_geometry(self.features),
                    "sample_by_feature": True,
                    "feature_id_property": "id",
                    "filename_prefix": "filenamePrefixTest",
                    "tile_grid": "100km",
                },
            )
        assert list(tmp_path.iterdir()) == []

    def test_write_assets_samples_tile_grid_batch(self, tmp_path):
        """
        See also this test: tests.test_batch_result.test_unified_asset_keys_tile_grid
        """
        input_layer = layer_with_two_bands_and_one_date()
        imagecollection = GeopysparkDataCube(pyramid=gps.Pyramid({0: input_layer}))
        imagecollection.metadata = imagecollection.metadata.add_dimension('band_one', 'band_one', 'bands')
        imagecollection.metadata = imagecollection.metadata.append_band(Band('band_two', '', ''))
        format = 'GTiff'

        res = imagecollection.write_assets(str(tmp_path / "ignored.tiff"), format=format, format_options={
            "multidate": True,
            "batch_mode": True,
            "geometries": geojson_to_geometry(self.features),
            "sample_by_feature": True,
            "feature_id_property": 'id',
            "filename_prefix": "filenamePrefixTest",
            "tile_grid": "100km",
        })
        assert len(res) == 30
        name, item = next(iter(res.items()))
        asset = next(iter(item["assets"].values()))
        assert Path(asset["href"]).parent == tmp_path
        assert asset["nodata"] == -1
        assert asset["roles"] == ["data"]
        assert 2 == len(asset["bands"])
        assert "filenamePrefixTest" in asset["href"]
        assert "image/tiff; application=geotiff; profile=cloud-optimized" == asset["type"]

    @pytest.mark.parametrize("filename_prefix", [None, "prefixTest"])
    @pytest.mark.parametrize("tile_grid", [None, "100km"])
    @pytest.mark.parametrize("space_type", ["spacetime", "spatial"])
    @pytest.mark.parametrize("stitch", [False, True])
    @pytest.mark.parametrize("catalog", [False, True])
    @pytest.mark.parametrize("format_arg", ["netCDF"])  # "GTIFF" behaves different from "netCDF", so not testing now
    @pytest.mark.parametrize("bands_metadata", [{},"s","so"])
    @pytest.mark.parametrize("add_bands_statistics", [False, True])
    def test_write_assets_parameterize_batch(self, tmp_path, imagecollection_with_two_bands_and_three_dates,
                                             imagecollection_with_two_bands_spatial_only,
                                             format_arg, catalog, stitch, space_type,
                                             tile_grid, filename_prefix,bands_metadata,add_bands_statistics):
        if space_type == "spacetime":
            imagecollection = imagecollection_with_two_bands_and_three_dates
            expected_data_type = "int32"
        else:
            imagecollection = imagecollection_with_two_bands_spatial_only
            expected_data_type = "float64"

        if bands_metadata == "s":
            bands_metadata = {"red":{"SCALE":1.23}}
        elif bands_metadata == "so":
            bands_metadata = {"red": {"SCALE": 1.23,"OFFSET":4.56}}
        geometries = geojson_to_geometry(self.features)
        items = imagecollection.write_assets(
            str(tmp_path / "ignored<\0>.extension"),  # null byte to cause error if filename would be written to fs
            format=format_arg,
            format_options={
                "batch_mode": True,
                "geometries": geometries,
                "sample_by_feature": True,
                "feature_id_property": 'id',
                "filename_prefix": filename_prefix,
                "stitch": stitch,
                "tile_grid": tile_grid,
                "bands_metadata": bands_metadata,
                "add_bands_statistics": add_bands_statistics,
            }
        )

        if format_arg.lower() in {"netcdf"}:
            expected_extension, expected_type = ".nc", "application/x-netcdf"
        elif format_arg.lower() in {"gtiff"}:
            expected_extension, expected_type = ".tif", "image/tiff; application=geotiff"
        else:
            raise ValueError(format_arg)

        expected_filenames = [f"{filename_prefix or 'openEO'}_{i}{expected_extension}" for i in range(5)]

        if space_type == "spacetime":
            temporal_range = {"start_datetime": "2017-09-25T11:37:00Z", "end_datetime": "2017-10-25T11:37:00Z"}
            item_properties = {"properties": {"datetime": None, **temporal_range}}
        else:
            item_properties = {}

        expected = [
            {
                "type": "Feature",
                "stac_version": "1.1.0",
                "id": dirty_equals.IsUUID(),
                "bbox": dirty_equals.IsListOrTuple(length=4),
                "geometry": dirty_equals.IsPartialDict(type="Polygon"),
                "links": [],
                **item_properties,
                "assets": {
                    "openEO": {
                        "bands": [
                            dirty_equals.IsPartialDict(name="red"),
                            dirty_equals.IsPartialDict(name="nir"),
                        ],
                        "href": str(tmp_path / name),
                        "data_type": expected_data_type,
                        "nodata": -1,
                        "proj:epsg" : 4326,
                        "proj:bbox": dirty_equals.IsListOrTuple(length=4),
                        "proj:shape": dirty_equals.IsListOrTuple(length=2),
                        "raster:bands": [
                            dirty_equals.IsPartialDict(name="red"),
                            dirty_equals.IsPartialDict(name="nir"),
                        ],
                        "roles": ["data"],
                        "type": expected_type,
                    }
                }
            }
            for name in expected_filenames
        ]

        assert sorted(items.values(), key=lambda item: item["assets"]["openEO"]["href"]) == expected

    # Parameters found inside 'write_assets'. If all parameters are tested: 768 cases that take 2min to run.
    @pytest.mark.parametrize("tiled", [True])  # Specify [True, False] to run more tests
    @pytest.mark.parametrize("stitch", [True])  # Specify [True, False] to run more tests
    @pytest.mark.parametrize("tile_grid", [None, "100km"])
    @pytest.mark.parametrize("sample_by_feature", [True, False])
    @pytest.mark.parametrize("batch_mode", [True, False])
    @pytest.mark.parametrize("filename_prefix", [None, "prefixTest"])
    @pytest.mark.parametrize("attach_gdalinfo_assets", [True, False])
    @pytest.mark.parametrize("space_type", ["spacetime", "spatial"])
    @pytest.mark.parametrize("format_arg", ["NETCDF", "GTIFF", "PNG"])
    def test_write_assets_parameterize(self, tmp_path, imagecollection_with_two_bands_and_three_dates,
                                       imagecollection_with_two_bands_spatial_only,
                                       tiled,
                                       stitch,
                                       tile_grid,
                                       sample_by_feature,
                                       batch_mode,
                                       filename_prefix,
                                       attach_gdalinfo_assets,
                                       space_type,
                                       format_arg,
                                       ):
        if batch_mode and sample_by_feature:
            # 'sample_by_feature' is only relevant in 'batch_mode'
            return
        if attach_gdalinfo_assets and format_arg != "GTIFF":
            # 'attach_gdalinfo_assets' is only relevant when outputting 'GTIFF'
            return
        if tile_grid and not batch_mode and format_arg == "GTIFF":
            # 'tile_grid' is rejected outside of 'batch_mode' (see test_write_assets_samples_tile_grid_requires_batch_mode)
            return

        if space_type == "spacetime":
            imagecollection = imagecollection_with_two_bands_and_three_dates
        else:
            imagecollection = imagecollection_with_two_bands_spatial_only

        if format_arg == "NETCDF":
            extension = ".nc"
        elif format_arg == "PNG":
            extension = ".png"
        elif format_arg == "GTIFF":
            extension = ".tif"
        else:
            assert False
        filename = "test_download_result" + extension
        geometries = geojson_to_geometry(self.features)
        items_all = imagecollection.write_assets(
            str(tmp_path / filename),
            format=format_arg,
            format_options={
                "tiled": tiled,
                "stitch": stitch,
                "tile_grid": tile_grid,
                "sample_by_feature": sample_by_feature,
                "batch_mode": batch_mode,
                "filename_prefix": filename_prefix,  # no effect when outputting single file
                "attach_gdalinfo_assets": attach_gdalinfo_assets,

                # non parametrized:
                "geometries": geometries,
                # "feature_id_property": 'id',  # not used
                # "multidate": True,  # not used
                "ZLEVEL": 6,
            }
        )

        assets_all = [(asset_key, asset) for item in items_all.values() for asset_key, asset in item["assets"].items()]
        assets_data = [(asset_key, asset) for asset_key, asset in assets_all if "data" in asset["roles"]]
        name, asset = assets_data[0]
        print("href of first asset: " + asset["href"])
        assets_metadata = [(asset_key, asset) for asset_key, asset in assets_all if "data" not in asset["roles"]]
        if format_arg == "GTIFF":
            if attach_gdalinfo_assets:
                assert len(assets_metadata) == len(assets_data)
            else:
                assert len(assets_metadata) == 0

        if len(assets_data) == 1:
            assert assets_data[0][0] == "openEO"
            assert filename in asset['href']
        else:
            if filename_prefix:
                assert filename_prefix in asset['href']
            else:
                assert "/openEO" in asset["href"]
        assert Path(asset["href"]).parent == tmp_path

    #skipped because gdal_merge.py is not available on jenkins
    @skip
    def test_download_as_catalog(self):
        input_layer = layer_with_two_bands_and_one_date()

        imagecollection = GeopysparkDataCube(pyramid=gps.Pyramid({0: input_layer}))
        imagecollection.save_result("catalogresult.tiff", format="GTIFF", format_options={"parameters": {"catalog": True}})

    @pytest.mark.parametrize(
        ["to_zip", "expected_href_suffix", "expected_type"],
        [
            (True, ".zarr.zip", "application/zip"),
            (False, ".zarr", "application/vnd+zarr"),
        ],
    )
    def test_zarr(self, tmp_path, to_zip, expected_href_suffix, expected_type):
        imagecollection = _cube_with_two_bands().filter_temporal("2017-09-01", "2017-10-01")
        file_path = str(tmp_path / "res.zarr")
        items = imagecollection.write_assets(file_path, format="ZARR", format_options={"to_zip": to_zip, "batch_mode": True})
        item_id = _single_item_id(items)
        assert items == {
            item_id: {
                "type": "Feature",
                "stac_version": "1.1.0",
                "id": item_id,
                "geometry": _BOX_0_4_GEOMETRY,
                "bbox": [0.0, 0.0, 4.0, 4.0],
                "properties": {
                    "datetime": '2017-09-25T11:37:00Z',
                },
                "links": [],
                "assets": {
                    "openEO": {
                        "href": str(tmp_path / "res") + expected_href_suffix,
                        "type": expected_type,
                        "roles": ["data"],
                        "data_type": "int32",
                        'nodata': -1,
                        'proj:bbox': [0.0, 0.0,4.0,4.0],
                        'proj:epsg': 4326,
                    }
                },
            }
        }
        assert Path(file_path + ".zip").exists() == to_zip
        ds = zarr.open_group(file_path, mode="r")
        assert ds.metadata.zarr_format == 3
        assert len(list(ds.array_keys())) == 5
        assert "band_one" in ds
        band1 = ds["band_one"]
        assert len(band1.shape) == 3
        assert band1.shards is not None
        assert tuple(band1.metadata.dimension_names) == ("time", "y", "x")
        assert set(band1.attrs.keys()) == {"_CRS", "extent", "_FillValue"}
        assert band1.attrs["_FillValue"] == -1
        assert "_CRS" in band1.attrs
        assert "wkt" in band1.attrs.get("_CRS")
        assert "extent" in band1.attrs
        assert len(band1.attrs["extent"]) == 2
        assert "spatial" in band1.attrs["extent"]
        assert band1.attrs["extent"].get("spatial").get("bbox") == [[0.0,0.0,4.0,4.0]]
        assert "temporal" in band1.attrs["extent"]
        assert band1.attrs["extent"].get("temporal").get("interval") == [['2017-09-25T11:37:00Z', '2017-09-25T11:37:00Z']]

        assert "band_two" in ds
        band2 = ds["band_two"]
        assert len(band2.shape) == 3
        assert tuple(band2.metadata.dimension_names) == ("time", "y", "x")
        assert set(band2.attrs.keys()) == {"_CRS", "extent", "_FillValue"}
        assert band2.attrs["_FillValue"] == -1
        assert "_CRS" in band2.attrs
        assert "wkt" in band2.attrs.get("_CRS")
        assert "extent" in band2.attrs
        assert len(band2.attrs["extent"]) == 2
        assert "spatial" in band2.attrs["extent"]
        assert band2.attrs["extent"].get("spatial").get("bbox") == [[0.0,0.0,4.0,4.0]]
        assert "temporal" in band2.attrs["extent"]
        assert band2.attrs["extent"].get("temporal").get("interval") == [['2017-09-25T11:37:00Z', '2017-09-25T11:37:00Z']]

        assert "x" in ds
        x = ds["x"]
        assert tuple(x.metadata.dimension_names) == ("x",)
        assert "y" in ds
        y = ds["y"]
        assert tuple(y.metadata.dimension_names) == ("y",)
        assert "time" in ds
        time = ds["time"]
        assert tuple(time.metadata.dimension_names) == ("time",)

        file_path_netcdf = str(tmp_path / "res.nc")
        imagecollection.write_assets(file_path_netcdf,format="NETCDF")
        ds_netcdf = xr.open_dataset(file_path_netcdf)
        assert (ds_netcdf.t.data == time[:].astype("datetime64[ms]")).all()  # time is stored as milliseconds since epoch
        assert (ds_netcdf.x.data == x[:]).all()
        assert (ds_netcdf.y.data == y[:]).all()
        assert (ds_netcdf.band_one.data==band1[0]).all()
        assert (ds_netcdf.band_two.data == band2[0]).all()

        if to_zip:
            assert Path(file_path + ".zip").exists()

    def test_zarr_sync(self, tmp_path):
        """Synchronous processing: target is an existing (placeholder) file, result must be a single zip file."""
        input_layer = layer_with_two_bands_and_one_date()
        cube = GeopysparkDataCube(pyramid=gps.Pyramid({0: input_layer}))
        cube.metadata = cube.metadata.add_dimension("band_one", "band_one", "bands")
        cube.metadata = cube.metadata.append_band(Band("band_two", "", ""))
        file_path = tmp_path / "openeo-pydrvr-xyz.save_result.zarr"
        file_path.touch()

        res = cube.save_result(str(file_path), format="ZARR", format_options={"to_zip": False})

        assert res == str(file_path) + ".zip"
        assert zipfile.is_zipfile(res)
        extract_dir = tmp_path / "extracted.zarr"
        with zipfile.ZipFile(res) as zf:
            zf.extractall(extract_dir)
        ds = zarr.open_group(str(extract_dir), mode="r")
        assert "band_one" in ds
        assert "band_two" in ds
        assert tuple(ds["band_one"].metadata.dimension_names) == ("time", "y", "x")

    def test_zarr_shard_and_chunk_options(self, tmp_path):
        imagecollection = _cube_with_two_bands().filter_temporal("2017-09-01", "2017-10-01")

        # Reference unsharded output
        unsharded_path = str(tmp_path / "unsharded.zarr")
        imagecollection.write_assets(
            unsharded_path,
            format="ZARR",
            format_options={"to_zip": False, "batch_mode": True, "shard_size": False},
        )
        ds_unsharded = zarr.open_group(unsharded_path, mode="r")
        assert ds_unsharded["band_one"].shards is None

        # Custom sharded output with explicit shard_size and chunk_size
        sharded_path = str(tmp_path / "sharded.zarr")
        imagecollection.write_assets(
            sharded_path,
            format="ZARR",
            format_options={
                "to_zip": False,
                "batch_mode": True,
                "shard_size": {"t": 1, "x": 4, "y": 4},
                "chunk_size": {"t": 1, "x": 2, "y": 2},
            },
        )
        ds_sharded = zarr.open_group(sharded_path, mode="r")
        band1 = ds_sharded["band_one"]
        assert ds_sharded.metadata.zarr_format == 3
        assert band1.shards == (1, 4, 4)
        assert band1.chunks == (1, 2, 2)
        assert (band1[:] == ds_unsharded["band_one"][:]).all()
        assert (ds_sharded["band_two"][:] == ds_unsharded["band_two"][:]).all()

        # Verify Python zarr can read the sharded Zarr v3 store via consolidated metadata
        ds_consolidated = zarr.open_consolidated(sharded_path, mode="r")
        assert ds_consolidated["band_one"].shards == (1, 4, 4)
        assert ds_consolidated["band_one"].chunks == (1, 2, 2)
        assert (ds_consolidated["band_one"][:] == ds_unsharded["band_one"][:]).all()

    def test_write_assets_png(self, tmp_path):
        imagecollection = _cube_with_two_bands().filter_temporal("2017-09-01", "2017-10-01")
        file_path = str(tmp_path / "res.png")
        items = imagecollection.write_assets(file_path, format="PNG")
        item_id = _single_item_id(items)
        assert items == {
            item_id: {
                "type": "Feature",
                "stac_version": "1.1.0",
                "id": item_id,
                "geometry": _BOX_0_4_GEOMETRY,
                "bbox": [0.0, 0.0, 4.0, 4.0],
                "properties": {
                    "datetime": None,
                    "start_datetime": "2017-09-01T00:00:00Z",
                    "end_datetime": "2017-10-01T00:00:00Z",
                },
                "links": [],
                "assets": {
                    "openEO": {
                        "href": file_path,
                        "type": "image/png",
                        "roles": ["data"],
                        "data_type": "uint8",
                        'proj:bbox': [0.0, 0.0,4.0,4.0],
                        'proj:epsg': 4326,
                    }
                },
            }
        }
        assert Path(file_path).exists()

    @pytest.mark.parametrize(
        "temporal_extent",
        [
            # naive: interpreted as UTC
            ("2017-09-01", "2017-10-01"),
            # timezone aware, non-UTC: converted to UTC
            ("2017-09-01T02:00:00+02:00", "2017-10-01T02:00:00+02:00"),
        ],
    )
    def test_write_assets_gtiff_stitch_temporal_extent(self, tmp_path, temporal_extent):
        imagecollection = _cube_with_two_bands().filter_temporal(*temporal_extent)
        file_path = str(tmp_path / "res.tif")
        items = imagecollection.write_assets(file_path, format="GTIFF", format_options={"stitch": True})
        item_id = _single_item_id(items)
        assert items == {
            item_id: {
                "type": "Feature",
                "stac_version": "1.1.0",
                "id": item_id,
                "geometry": _BOX_0_4_GEOMETRY,
                "bbox": [0.0, 0.0, 4.0, 4.0],
                "properties": {
                    "datetime": None,
                    "start_datetime": "2017-09-01T00:00:00Z",
                    "end_datetime": "2017-10-01T00:00:00Z",
                },
                "links": [],
                "assets": {
                    "openEO": {
                        "href": file_path,
                        "type": "image/tiff; application=geotiff; profile=cloud-optimized",
                        "roles": ["data"],
                        "data_type": "int32",
                        "nodata": -1,
                        "proj:bbox": [0.0, 0.0, 4.0, 4.0],
                        "proj:epsg": 4326,
                        "proj:shape": [16, 16],
                    }
                },
            }
        }

    def test_write_assets_netcdf(self, tmp_path):
        imagecollection = _cube_with_two_bands().filter_temporal("2017-09-01", "2017-10-01")
        file_path = str(tmp_path / "res.nc")
        items = imagecollection.write_assets(file_path, format="NETCDF")
        bands = [
            {
                "name": "band_one",
                "statistics": {"valid_percent": 100.0, "mean": 1.0, "maximum": 1.0, "stddev": 0.0, "minimum": 1.0},
            },
            {
                "name": "band_two",
                "statistics": {"valid_percent": 100.0, "mean": 2.0, "maximum": 2.0, "stddev": 0.0, "minimum": 2.0},
            },
        ]
        item_id = _single_item_id(items)
        assert items == {
            item_id: {
                "type": "Feature",
                "stac_version": "1.1.0",
                "id": item_id,
                "geometry": _BOX_0_4_GEOMETRY,
                "bbox": [0.0, 0.0, 4.0, 4.0],
                "properties": {"datetime": "2017-09-25T11:37:00Z"},
                "links": [],
                "assets": {
                    "openEO": {
                        "href": file_path,
                        "type": "application/x-netcdf",
                        "roles": ["data"],
                        "data_type": "int32",
                        "nodata": -1,
                        "bands": bands,
                        "raster:bands": bands,
                        "proj:bbox": [0.0, 0.0, 4.0, 4.0],
                        "proj:epsg": 4326,
                        "proj:shape": [16, 16],
                    }
                },
            }
        }


_BOX_0_4_GEOMETRY = {
    "type": "Polygon",
    "coordinates": [[[0.0, 0.0], [4.0, 0.0], [4.0, 4.0], [0.0, 4.0], [0.0, 0.0]]],
}


def _single_item_id(items: dict) -> str:
    """The id of the single item returned by write_assets; the writers give items a random UUID."""
    (item_id,) = items.keys()
    assert item_id == dirty_equals.IsUUID()
    return item_id


def _cube_with_two_bands() -> GeopysparkDataCube:
    cube = GeopysparkDataCube(pyramid=gps.Pyramid({0: layer_with_two_bands_and_one_date()}))
    cube.metadata = cube.metadata.add_dimension("band_one", "band_one", "bands")
    cube.metadata = cube.metadata.append_band(Band("band_two", "", ""))
    return cube
