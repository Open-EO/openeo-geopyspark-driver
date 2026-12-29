import numpy as np
import xarray
from openeo.metadata import CollectionMetadata, SpatialDimension
from openeo.udf import XarrayDataCube


def apply_metadata(metadata: CollectionMetadata,
                   context: dict) -> CollectionMetadata:
    """
    Modify metadata according to up-sampling factor
    """
    new_dimensions = metadata._dimensions.copy()
    for index, dim in enumerate(new_dimensions):
        if isinstance(dim, SpatialDimension):
            new_dim = SpatialDimension(name=dim.name,
                                       extent=dim.extent,
                                       crs=dim.crs,
                                       step=dim.step / 2.0)
            new_dimensions[index] = new_dim

    updated_metadata = metadata._clone_and_update(dimensions=new_dimensions)
    return updated_metadata


def fancy_upsample_function(array: np.array, factor: int = 2) -> np.array:
    assert array.ndim == 3
    return array.repeat(factor, axis=-1).repeat(factor, axis=-2)


def apply_datacube(cube: XarrayDataCube, context: dict) -> XarrayDataCube:
    array = cube.get_array()
    data = array.data
    if data.ndim == 4 and data.shape[0] == 1:
        data = data[0]
    predicted_array = fancy_upsample_function(data, 2)

    # Work on the coordinate arrays directly to avoid xarray alignment for scalar arithmetic.
    x = array.coords["x"].values
    y = array.coords["y"].values
    init_pixel_size_x = x[-1] - x[-2]
    init_pixel_size_y = y[-1] - y[-2]
    x_min, x_max = float(x.min()), float(x.max())
    y_min, y_max = float(y.min()), float(y.max())

    coord_x = np.linspace(
        start=x_min,
        stop=x_max + float(init_pixel_size_x),
        num=predicted_array.shape[-1],
        endpoint=False,
    )

    coord_y = np.linspace(
        start=y_min,
        stop=y_max + float(init_pixel_size_y),
        num=predicted_array.shape[-2],
        endpoint=False,
    )

    if array.data.ndim == 4:
        # Add a new dimension for time.
        predicted_array = np.expand_dims(predicted_array, axis = 0)
        coord_t = array.coords["t"]
        predicted_cube = xarray.DataArray(predicted_array, dims=['t', 'bands', 'y', 'x'], coords=dict(t=coord_t, x=coord_x, y=coord_y))
        return XarrayDataCube(predicted_cube)
    predicted_cube = xarray.DataArray(predicted_array, dims = ['bands', 'y', 'x'], coords = dict(x = coord_x, y = coord_y))
    return XarrayDataCube(predicted_cube)
