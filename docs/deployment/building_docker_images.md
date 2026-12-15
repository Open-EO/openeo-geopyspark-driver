# Building the openEO Geotrellis container images

The Kubernetes, local web service and local batch job deployments all use the same container image,
`openeo-geotrellis-kube-python311` (or `…-python314`), which is published at
`swr.eu-nl.otc.t-systems.com/openeo/openeo-geotrellis-kube-python311:latest`.
If that image is not available to you, or you need a customized one, you can build it yourself.

All Dockerfiles live in the
[openeo-geotrellis-kubernetes](https://github.com/Open-EO/openeo-geotrellis-kubernetes) repository, under `docker/AlmaLinux/`.
The final image is built in a chain of 3 images, each one based on the previous one:

| # | Image (VITO CI name) | Dockerfile | Contains |
|---|----------------------|------------|----------|
| 1 | `almalinux9-spark4-py<XYZ>-openeo` | `Dockerfile.almalinux9-spark-uv-openeo` | AlmaLinux, GDAL, PROJ, Orfeo Toolbox, Java, Spark, Python (via `uv`) in `/opt/venv` |
| 2 | `openeo-base-python<XYZ>` | `Dockerfile.openeo-base-pyvenv` (or `Dockerfile.openeo-base`) | image 1 + the Python dependencies of this project (`openeo-geopyspark`) in `/opt/venv`, plus the geotrellis-extensions and openeo-logging jars |
| 3 | `openeo-geotrellis-kube-python<XYZ>` | `Dockerfile.openeo-geotrellis-kube-uv` | image 2 + Hadoop/S3 jars, entrypoint scripts, `spark` user, custom processes |

`<XYZ>` is the Python version without dot, e.g. `311` or `314`.

## Prerequisites

- Docker or Podman, and a few tens of GB of disk space. Building image 1 compiles GDAL and Orfeo Toolbox from source,
  which takes a long time (an hour or more), so it is worth reusing a prebuilt image 1 whenever you can.
- A checkout of the Kubernetes repository. All commands below are run from its root, which is the build context:

      git clone https://github.com/Open-EO/openeo-geotrellis-kubernetes.git
      cd openeo-geotrellis-kubernetes

## Image 1: OS, GDAL, OTB, Spark and Python

```bash
docker build -t almalinux9-spark4-py314-openeo:latest \
  -f docker/AlmaLinux/Dockerfile.almalinux9-spark-uv-openeo \
  --build-arg PYTHON_VERSION=3.14 \
  --build-arg BASE_IMAGE=docker.io/library/almalinux:10.2 \
  --build-arg GEOTRELLIS_DEPENDENCIES_STATIC_JAR_URL=<url of geotrellis-dependencies jar> \
  .
```

Other versions (`SPARK_VERSION`, `GDAL_VERSION`, `OTB_VERSION`, `SPARK_DOWNLOAD_URL`, ...) are build arguments with defaults at the top of the Dockerfile.
The values used by the VITO CI are in `docker/AlmaLinux/Jenkinsfile.almalinux9-spark4-py*-openeo`.

## Image 2: the openEO Python environment

This layer installs this project and its dependencies in `/opt/venv` and downloads the geotrellis jars.
The build context is a directory containing a `requirements.txt` (with `openeo-geopyspark` and its pinned dependencies)
and a `requirements-no-deps-py<XYZ>.txt` (packages to install with `--no-deps`; may be empty).

```bash
docker build -t openeo-base-python314:latest \
  -f docker/AlmaLinux/Dockerfile.openeo-base-pyvenv \
  --build-arg OPENEO_IMAGE=almalinux9-spark4-py314-openeo:latest \
  --build-arg PYTHON_VERSION_NO_DOT=314 \
  --build-arg UV_INDEX_URL=https://pypi.org/simple \
  --build-arg GEOTRELLIS_EXTENSIONS_URL=<url of geotrellis-extensions jar> \
  --build-arg GEOTRELLIS_LOGGING_URL=<url of openeo-logging jar> \
  path/to/dir/with/requirements
```

`Dockerfile.openeo-base` is the variant that extracts a pre-built venv zip (`--build-arg OPENEO_ZIP=<zip file in the build context>`) instead.

To use your local checkout of this repository instead of a released version, point `requirements.txt` to it, e.g. `-e /src/openeo-geopyspark-driver`
(and mount or copy it into the build).

The geotrellis jars are built from [openeo-geotrellis-extensions](https://github.com/Open-EO/openeo-geotrellis-extensions)
(see also [scripts/get-jars.py](../../scripts/get-jars.py) in this repository, which downloads them for local development).

## Image 3: the final image

```bash
docker build -t openeo-geotrellis-kube-python314:latest \
  -f docker/AlmaLinux/Dockerfile.openeo-geotrellis-kube-uv \
  --build-arg OPENEO_BASE_IMAGE=openeo-base-python314:latest \
  .
```

Push the resulting image to a registry that your cluster can pull from, or use it directly for the
[local web service](local_web_service.md) (`OPENEO_IMAGE=… sh local_service.sh`) and the
[local batch job](local_batch_job.md) (change the `FROM` of `docker/local_batch_job/Dockerfile`).

## Download locations

Several default download URLs (Maven jars, PyPI mirror) point to `repo.vito.be`, which is not publicly accessible.
Replace them as follows:

- Jars that are build arguments (`GEOTRELLIS_DEPENDENCIES_STATIC_JAR_URL`, `GEOTRELLIS_EXTENSIONS_URL`, `GEOTRELLIS_LOGGING_URL`, `UV_INDEX_URL`):
  pass your own URL, for instance a jar that you built yourself and serve from a local web server or object storage.
- `hadoop-aws`, `hadoop-client-*` and `spark-hadoop-cloud` jars and the JMX Prometheus agent in `Dockerfile.openeo-geotrellis-kube-uv`
  are hardcoded to `repo.vito.be`. The same artifacts are available on Maven Central (`https://repo1.maven.org/maven2/...`),
  so edit the URLs in the Dockerfile accordingly.
