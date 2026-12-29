import shutil
from pathlib import Path

TEST_DATA_ROOT = Path(__file__).parent


def get_test_data_file(path: str) -> Path:
    """Get path of test data by relative path."""
    return TEST_DATA_ROOT / path


def subset_netcdf_catalog(source: Path, destination: Path, *, time_indices) -> Path:
    """Copy a local STAC catalog with just the time slices needed by a test."""
    import xarray

    destination.mkdir(exist_ok=True)
    for metadata in source.glob("*.json"):
        shutil.copyfile(metadata, destination / metadata.name)
    for asset in source.glob("*.nc"):
        with xarray.open_dataset(asset, decode_cf=False) as ds:
            ds.isel(t=time_indices).to_netcdf(destination / asset.name, unlimited_dims=["t"])
    return destination / "collection.json"
