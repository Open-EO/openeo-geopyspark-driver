import os
from pathlib import Path, PurePath

import attrs

from openeo_driver.users.oidc import OidcProvider
from openeo_driver.workspace import DiskWorkspace

from openeogeotrellis.workspace import StacApiWorkspace
from openeogeotrellis.config import GpsBackendConfig
from openeogeotrellis.config.job_option_tuning import (
    BACKEND_DEFAULT,
    ExecutorTuning,
    FirstApplicableTuner,
    MemoryTuner,
    ResourceHints,
    SmallJobCriteria,
)
from openeogeotrellis.workspace import ObjectStorageWorkspace

oidc_providers = [
    OidcProvider(
        id="testid",
        issuer="https://oidc.test",
        scopes=["openid"],
        title="Test ID",
        default_clients=[
            {
                "id": "badcafef00d",
                "grant_types": [
                    "urn:ietf:params:oauth:grant-type:device_code+pkce",
                    "refresh_token",
                ],
            }
        ],
    ),
]


def _stac_api_workspace() -> StacApiWorkspace:
    import pystac
    from pathlib import Path
    from urllib.parse import urlparse
    from openeogeotrellis.utils import S3ClientBuilder

    target_bucket = "openeo-fake-bucketname"

    def export_asset(asset: pystac.Asset, merge: PurePath, relative_asset_path: PurePath, remove_original: bool) -> str:
        assert isinstance(merge, PurePath)

        if remove_original:
            raise NotImplementedError

        # TODO: relies on assets being downloaded from S3?
        assert not asset.get_absolute_href().startswith("s3://")

        source_path = Path(asset.get_absolute_href())
        target_key = str(merge / relative_asset_path)

        S3ClientBuilder.from_bucket(target_bucket).upload_file(str(source_path), target_bucket, target_key)

        return f"s3://{target_bucket}/{target_key}"

    def export_link(link: pystac.Link, merge: PurePath, remove_original: bool) -> str:
        if remove_original:
            raise NotImplementedError

        uri_parts = urlparse(link.href)
        assert uri_parts.scheme == "file"

        source_path = Path(uri_parts.path)
        S3ClientBuilder.from_bucket(target_bucket).upload_file(
            str(source_path), target_bucket, str(merge / source_path.name)
        )

        return f"s3://{target_bucket}/{merge / source_path.name}"

    return StacApiWorkspace("https://stac.test", export_asset, asset_alternate_id="s3", export_link=export_link)


os.makedirs("/tmp/workspace", exist_ok=True)
workspaces = {
    "tmp_workspace": DiskWorkspace(root_directory=Path("/tmp/workspace")),
    "tmp": DiskWorkspace(root_directory=Path("/tmp")),
    "s3_workspace": ObjectStorageWorkspace(bucket="openeo-fake-bucketname", region="eu-central-1"),
    "s3_workspace_region": ObjectStorageWorkspace(bucket="openeo-fake-eu-nl", region="eu-nl"),
    "stac_api_workspace": _stac_api_workspace(),
}


small_job = SmallJobCriteria(
    included_collections=[
        "SENTINEL2_L2A",
        "SENTINEL2_L1C",
        "COPERNICUS_30",
        "COPERNICUS_90",
    ],
)
# Tests' SMALL_EXTENT (~800 pixels) is small, but not very small.
very_small_job = attrs.evolve(small_job, max_estimated_input_pixel=100)

config = GpsBackendConfig(
    id="gps-test-dummy",
    capabilities_title="Dummy GeoPysSpark Backend",
    capabilities_description="Dummy GeoPysSpark Backend",
    layer_catalog_files=[str(Path(__file__).parent / "layercatalog.json")],
    opensearch_enrich=False,
    # TODO: avoid hardcoded reference to VITO/Terrascope resource
    default_opensearch_endpoint="https://services.terrascope.be/catalogue",
    oidc_providers=oidc_providers,
    zookeeper_hosts=["zk.test"],
    zookeeper_root_path="/openeo-test",
    etl_api="https://etl-api.test",
    etl_source_id="openeo-gps-tests",
    vault_addr="https://vault.test",
    enable_basic_auth=True,
    valid_basic_auth=lambda u, p: p == f"{u}123",
    workspaces=workspaces,
    shared_temp_parent_candidates=[],
    freeipa_server="https://freeipa.test/",
    batch_runtime_to_image={
        "python38": "docker.test/openeo-geopy38:3.5.8",
        "python311": "docker.test/openeo-geopy311:7.9.11",
    },
    container_images_and_udf_runtimes=[
        {
            "image_ref": "docker.test/openeo-geopy38:3.5.8",
            "image_aliases": ["python38"],
            "udf_runtimes": [
                {"name": "Python", "version": "3.8"},
                {"name": "Python-Jep", "version": "3.8"},
            ],
            "udf_runtime_libraries": {"numpy": "1.22.4", "pandas": "1.5.3"},
        },
        {
            "image_ref": "docker.test/openeo-geopy311:7.9.11",
            "image_aliases": ["python311"],
            "preference": 100,
            "udf_runtimes": [
                {"name": "Python", "version": "3.11"},
                {"name": "Python", "version": "3", "preference": 100},
            ],
            "udf_runtime_libraries": {"numpy": "2.3.3", "pandas": "2.3.3"},
        },
    ],
    job_option_tuners=[
        FirstApplicableTuner(
            tuners=[
                ExecutorTuning(small_job=very_small_job, min_executors=1, max_executors=1),
                ExecutorTuning(small_job=small_job, min_executors=1, max_executors=5),
            ]
        ),
        MemoryTuner(
            small_job=small_job,
            executor_memory="1400m",
            min_executor_memory_overhead="600m",
            process_hints={
                "run_udf": ResourceHints(uses_python=True),
                "predict_onnx": ResourceHints(min_executor_memory_overhead=BACKEND_DEFAULT),
            },
            data_source_type_hints={"file-s3": ResourceHints(uses_python=True)},
        ),
    ],
)
