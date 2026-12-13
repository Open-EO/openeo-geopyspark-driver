
# Public openEO geotrellis image (the same one used for the Kubernetes deployment):
FROM swr.eu-nl.otc.t-systems.com/openeo/openeo-geotrellis-kube-python311:latest
# docker build -t openeo_docker_local . -f docker/local_batch_job/Dockerfile

USER root

# from openeo-deploy/mep/entrypont.sh
ENV PYTHON_EGG_CACHE=./
ENV WMTS_BASE_URL_PATTERN=http://openeo.vgt.vito.be/openeo/services/%s

ENV PYTHONPATH="$SPARK_HOME/python:$SPARK_HOME/python/lib/py4j-0.10.9.9-src.zip"

# test python packages:
RUN $PYSPARK_PYTHON -c "import pyspark;import openeo;import otbApplication"

# COPY files to allow building the image with the latest version stored locally:
# TODO: avoid hard-coding version-dependent paths and other assumptions here
COPY ./openeogeotrellis /opt/venv/lib/python3.11/site-packages/openeogeotrellis

# to find jars:
ENV GEOPYSPARK_JARS_PATH=/opt/

# for logging:
ENV OPENEO_BATCH_JOB_ID="unknown-job"
ENV OPENEO_USER_ID="openeo_docker_local"
# When debugging is enabled, port 4040 and 5009 are exposed:
ENV OPENEO_LOCAL_DEBUGGING="false"
# Avoid GDAL making .aux files
ENV GDAL_PAM_ENABLED=NO

# Write directly to the mount. If an error occurs, there is something to debug with
# openeo.log will be written in the current directory, so change current directory
RUN mkdir /opt/docker_mount
WORKDIR /opt/docker_mount
# Can't use run_graph_locally.py directly, because it refers to a non-existing Python installation
ENTRYPOINT ${PYSPARK_PYTHON} -u /opt/venv/bin/run_graph_locally.py $0 $@
