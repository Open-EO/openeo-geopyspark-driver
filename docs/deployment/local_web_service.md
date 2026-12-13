# Run openEO Geotrellis Web Service on a single machine

## Limitations

1. Data will have to be loaded via `load_stac`, or you configure own collections
2. No batch job support, only synchronous
3. Resources are limited to single machine

## Steps

### Using podman / docker

A shell script runs the service in podman (or docker if podman is not installed),
using the public `openeo-geotrellis-kube-python311` image.
It starts `openeogeotrellis/deploy/local.py` through `spark-submit`.

Environment variables are taken from `local_service.env`, where they can be easily adapted.
Set `OPENEO_IMAGE` to use a different image, or `CONTAINER_CMD=docker` (or `podman`) to force a container runtime.

If the image is not available to you, see [Building the container images](building_docker_images.md) to build your own.

```bash
git clone https://github.com/Open-EO/openeo-geopyspark-driver.git
cd openeo-geopyspark-driver/docker/local_openeo_server
sh local_service.sh
```

The container uses the host network, so the service is available after a minute or so on
`http://localhost:8080/openeo/1.2/`:

```bash
curl http://localhost:8080/openeo/1.2/collections
```

### Using Docker Compose

```shell
docker compose -f ./docker/local_openeo_server/docker-compose.yml -p dkrcmps-openeo-geopyspark-driver up -d web
```

### Running manually in the container

```bash
docker pull swr.eu-nl.otc.t-systems.com/openeo/openeo-geotrellis-kube-python311:latest
docker run -it --network host --entrypoint /bin/bash swr.eu-nl.otc.t-systems.com/openeo/openeo-geotrellis-kube-python311:latest
```

`--network host` is needed because the server only listens on `127.0.0.1` (port 8080) by default.
The `--entrypoint` override gives a shell instead of the Spark entrypoint. In the container:

```bash
export PYTHONPATH=/opt/openeo/lib64/python3.11/site-packages
export GEOPYSPARK_JARS_PATH=/opt
/usr/local/spark/bin/spark-submit --master local[1] \
  --jars /opt/geotrellis-extensions-static.jar,/opt/openeo-logging-static.jar,/opt/geotrellis-dependencies-static.jar \
  --conf spark.driver.extraClassPath=/opt/openeo-logging-static.jar:/opt/geotrellis-dependencies-static.jar:/opt/geotrellis-extensions-static.jar \
  /opt/openeo/lib64/python3.11/site-packages/openeogeotrellis/deploy/local.py
```

### Testing the service

A local service doesn't do much due to lack of data, but you can try a very simple test graph:

```python
import openeo
connection = openeo.connect("http://localhost:8080/")
connection.authenticate_basic("openeo", "openeo")

process_graph = {"add": {"process_id": "add", "arguments": {"x": 3,"y": 5}, "result": True}}
result = connection.execute(process_graph)
print(result)
```
