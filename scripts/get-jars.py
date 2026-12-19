#!/usr/bin/env python
"""

Script to download necessary JARS for running openeo-geopyspark-driver application (and tests)

To be used instead of `geopyspark install-jar`

"""

# Note that this script only uses stdlib modules,
# to be widely usable without need for pre-existing virtual envs
import argparse
import logging
import json
import os
import shutil
import subprocess
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import List, Sequence

logger = logging.getLogger("get-jars")

ROOT_DIR = Path(__file__).parent.parent.absolute()
DEFAULT_JAR_DIR = ROOT_DIR / "jars"
JARS_SOURCE_FILE = ROOT_DIR / "scripts/jars.json"
DOWNLOAD_TIMEOUT = 15

# Hosts that failed to connect (e.g. VPN-only), to avoid waiting for a timeout again for each JAR.
_unreachable_hosts = set()


def jar_filename(url: str) -> str:
    return url.split("/")[-1]


def _download(url: str, target: Path):
    """
    Download URL to target, through a temporary file,
    so that the target is only replaced after a complete and validated download.
    """
    tmp = target.with_name(f".{target.name}.part")
    try:
        # Timeout (on connect and each read, not the total download) to fail fast
        # when a VPN-only host silently drops connections.
        with urllib.request.urlopen(url, timeout=DOWNLOAD_TIMEOUT) as response, tmp.open("wb") as f:
            expected_size = response.headers.get("Content-Length")
            shutil.copyfileobj(response, f)
        actual_size = tmp.stat().st_size
        if expected_size is not None and actual_size != int(expected_size):
            raise OSError(f"Incomplete download of {url!r}: got {actual_size} bytes, expected {expected_size}")
        os.replace(tmp, target)
    finally:
        if tmp.exists():
            tmp.unlink()


def download_jar(jar_dir: Path, url: str, force: bool = False, fallback_urls: Sequence[str] = ()) -> Path:
    """
    Download JAR at given URL to JAR dir.
    If that fails (e.g. VPN-only repository is unreachable), try the fallback URLs in order.
    """
    target = jar_dir / jar_filename(url)
    if not target.exists() or force:
        urls = [url] + [u for u in fallback_urls if u != url]
        # Try reachable hosts first, but keep unreachable ones as last resort.
        urls = sorted(urls, key=lambda u: urllib.parse.urlparse(u).hostname in _unreachable_hosts)
        for i, u in enumerate(urls):
            logger.info(f"Downloading {u!r} to {target}")
            try:
                _download(u, target)
                break
            except (urllib.error.URLError, OSError) as e:
                if isinstance(e, urllib.error.URLError) and not isinstance(e, urllib.error.HTTPError):
                    _unreachable_hosts.add(urllib.parse.urlparse(u).hostname)
                if i + 1 < len(urls):
                    logger.warning(f"Failed to download {u!r}: {e!r}. Trying fallback {urls[i + 1]!r}")
                else:
                    raise
        assert target.exists()
        logger.info(f"Downloaded: {target} ({target.stat().st_size} bytes).")
    else:
        logger.info(f"Already exists: {target} ({target.stat().st_size} bytes).")
    return target


class JarVariants:
    def __init__(self, jars_json_path: Path):
        logger.info(f"Loading JAR variants from {jars_json_path}")
        with jars_json_path.open(mode="r", encoding="utf8") as f:
            data = json.load(f)
        self._default = data["default"]
        self._variants = data["variants"]
        assert self._default in self._variants
        for variant, jars in self._variants.items():
            assert (
                isinstance(jars, list) and len(jars) > 0 and all(isinstance(j, str) for j in jars)
            ), f"Must be non-empty list of strings: {jars!r}"
        logger.info(f"Loaded variants {self.get_variants()} with default {self._default!r}")

    def default_variant(self) -> str:
        return self._default

    def get_variants(self) -> List[str]:
        return sorted(self._variants.keys())

    def get_jars(self, variant: str) -> List[str]:
        return self._variants[variant]

    def get_alternative_urls(self, url: str) -> List[str]:
        """URLs from other variants for the same JAR file name (e.g. GitHub mirror of VPN-only artifactory)."""
        name = jar_filename(url)
        return [u for jars in self._variants.values() for u in jars if u != url and jar_filename(u) == name]


def main():
    logging.basicConfig(level=logging.INFO)

    jar_variants = JarVariants(JARS_SOURCE_FILE)

    parser = argparse.ArgumentParser()
    parser.add_argument(
        "jar_dir",
        nargs="?",
        default=DEFAULT_JAR_DIR,
        type=Path,
        help="Path to JAR directory.",
    )
    parser.add_argument(
        "-f",
        "--force-download",
        action="store_true",
        help="Force download instead of skipping existing jars.",
    )
    parser.add_argument(
        "--variant",
        choices=jar_variants.get_variants(),
        default=jar_variants.default_variant(),
        help="Variant of JAR set to download (default: %(default)r).",
    )
    # TODO: eliminate this deprecated "python-version" option
    parser.add_argument(
        "-p",
        "--python-version",
        choices=["3.8", "3.11"],
        default=None,
        help="[DEPRECATED] Python version to download jars for.",
    )

    cli_args = parser.parse_args()
    logger.info(f"{cli_args=}")
    jar_dir: Path = cli_args.jar_dir.absolute()
    force_download = cli_args.force_download
    python_version = cli_args.python_version
    variant = cli_args.variant

    logger.info(f"Using target JAR dir: {jar_dir}")
    jar_dir.mkdir(parents=True, exist_ok=True)

    if python_version:
        logger.warning("The --python-version option is deprecated, use --variant instead.")
        variant = f"python{python_version}"

    logger.info(f"Looking up JAR URLs for variant {variant!r}")
    jar_urls = jar_variants.get_jars(variant)
    logger.info(f"Found {len(jar_urls)} JAR URLs for {variant!r} in {JARS_SOURCE_FILE}:")
    for u in jar_urls:
        logger.info(f" - {u}")

    for url in jar_urls:
        download_jar(jar_dir, url=url, force=force_download, fallback_urls=jar_variants.get_alternative_urls(url))

    logger.info(f"Listing of {jar_dir}:")
    for f in jar_dir.iterdir():
        if f.is_symlink():
            # When developing it can be handy to symlink the generated jar.
            logger.info(f"Symlink: {f}")
        else:
            logger.info(f"{f.stat().st_size:16d} {f}")


if __name__ == '__main__':
    main()
