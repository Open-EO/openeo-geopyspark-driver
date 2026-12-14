#!/bin/bash

set -x

# Determine container runtime (override with CONTAINER_CMD=docker|podman)
if [ -n "$CONTAINER_CMD" ]; then
    command -v "$CONTAINER_CMD" || { echo "Error: $CONTAINER_CMD not found."; exit 1; }
elif command -v podman; then
    CONTAINER_CMD="podman"
elif command -v docker; then
    CONTAINER_CMD="docker"
else
    echo "Error: Neither Docker nor Podman is installed."
    exit 1
fi
echo "Using container runtime: $CONTAINER_CMD"

IMAGE="${OPENEO_IMAGE:-swr.eu-nl.otc.t-systems.com/openeo/openeo-geotrellis-kube-python311:latest}"
SITE_PACKAGES=/opt/openeo/lib64/python3.11/site-packages

# start the webservice locally, using host network so all ports are available
$CONTAINER_CMD \
  run \
  --rm \
  --network=host \
  --env-file "$(dirname "$0")/local_service.env" \
  --entrypoint=/bin/bash \
  "$IMAGE" \
  -c "/usr/local/spark/bin/spark-submit --master local[1] \
  --jars /opt/geotrellis-extensions-static.jar,/opt/openeo-logging-static.jar,/opt/geotrellis-dependencies-static.jar \
  --conf spark.driver.extraClassPath=/opt/openeo-logging-static.jar:/opt/geotrellis-dependencies-static.jar:/opt/geotrellis-extensions-static.jar \
  $SITE_PACKAGES/openeogeotrellis/deploy/local.py"
