from pathlib import Path
from unittest.mock import patch

import pytest
import requests

from pystac import Collection

from openeogeotrellis.stac_save_result import (
    StacSaveResult,
)

repository_root = Path(__file__).parent.parent
print(repository_root)


def test_stac_save_result(tmp_path):
    stac_root = str(repository_root / "docker/local_batch_job/example_stac_catalog/collection.json")
    sr = StacSaveResult(stac_root)
    ret = sr.write_assets(tmp_path)
    Collection.from_file(sr.stac_root_local).validate_all()

    print(ret)
    for key, item in ret.items():
        for asset in item["assets"].values():
            assert Path(asset["href"]).exists()

    assert len(ret) == 3


def test_stac_save_result_recursive(tmp_path):
    stac_root = str(repository_root / "tests/data/stac/recursive-stac-example/collection.json")
    sr = StacSaveResult(stac_root)
    ret = sr.write_assets(tmp_path)
    Collection.from_file(sr.stac_root_local).validate_all()

    for key, item in ret.items():
        for asset in item["assets"].values():
            assert Path(asset["href"]).is_absolute()
            assert Path(asset["href"]).exists()

    print(ret)
    assert len(ret) == 3


def test_stream_shared_http_asset(tmp_path, requests_mock):
    root = "https://example.org/collection.json"
    asset = "https://example.org/image.tif"
    payload = b"abc" * 500_000
    catalog = requests_mock.get(root, json={})
    image = requests_mock.get(asset, content=payload)
    with (
        patch("openeogeotrellis.stac_save_result.get_files_from_stac_catalog", return_value=[root, asset, asset]),
        patch("openeogeotrellis.stac_save_result.get_items_from_stac_catalog", return_value={}),
    ):
        StacSaveResult(root).write_assets(tmp_path)
    assert catalog.call_count == image.call_count == 1
    assert (tmp_path / "image.tif").read_bytes() == payload


def test_interrupted_download_preserves_destination(tmp_path):
    def interrupted(chunk_size):
        yield b"partial"
        raise requests.ConnectionError("interrupted")

    destination = tmp_path / "collection.json"
    destination.write_bytes(b"original")
    with (
        patch("openeogeotrellis.stac_save_result.get_files_from_stac_catalog", return_value=[]),
        patch("openeogeotrellis.stac_save_result.requests.get") as get,
    ):
        get.return_value.__enter__.return_value.iter_content.side_effect = interrupted
        with pytest.raises(requests.ConnectionError, match="interrupted"):
            StacSaveResult("https://example.org/collection.json").write_assets(tmp_path)
        get.assert_called_once_with("https://example.org/collection.json", stream=True)
    assert destination.read_bytes() == b"original"
    assert list(tmp_path.iterdir()) == [destination]
