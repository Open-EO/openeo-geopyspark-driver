from typing import Any, Collection, Iterable, Optional

# Processes that act on every pixel and on every tile of the output independently, or along a non-spatial dimension.
# Left out on purpose, because shards of their result would not (all) share the tile grid of the output:
# - processes that need neighbouring pixels (apply_kernel, apply_neighborhood, resample_spatial, UDFs, ...): the buffer
#   is propagated in LoadParameters.pixel_buffer and the loaders do read it, but it extends the loaded area beyond the
#   global extent, which moves the tile grid of the shards. Resampling changes the grid altogether.
# - processes with geometries (filter_spatial, aggregate_spatial, ...): the loaders load the geometries in
#   LoadParameters.aggregate_spatial_geometries, and not only the (shard) extent.
# filter_bbox is fine: it only intersects the extent of the shard. If its bbox is not aligned with the tiles,
# the output grid is not shared and the job falls back to the unsharded save.
_CUBE_PROCESSES = {
    "load_collection",
    "filter_bbox",
    "filter_temporal",
    "filter_bands",
    "apply",
    "apply_dimension",
    "reduce_dimension",
    "ndvi",
    "rename_labels",
    "add_dimension",
    "drop_dimension",
    "save_result",
}
_DIMENSION_PROCESSES = {"apply_dimension", "reduce_dimension"}
_SPATIAL_DIMENSIONS = {"x", "y"}
_CALLBACK_PROCESSES = {
    "absolute", "add", "and", "array_create", "array_element", "between", "ceil", "clip", "count", "divide", "eq",
    "exp", "first", "floor", "gt", "gte", "if", "int", "is_nan", "is_nodata", "is_valid", "last", "linear_scale_range",
    "ln", "log", "lt", "lte", "max", "mean", "median", "min", "mod", "multiply", "neq", "normalized_difference",
    "not", "or", "power", "product", "round", "sd", "sgn", "sqrt", "subtract", "sum", "variance", "xor",
}  # fmt: skip


def _nested_graphs(value: Any) -> Iterable[dict]:
    """Callbacks in the arguments of a process graph node."""
    if isinstance(value, dict):
        if isinstance(value.get("process_graph"), dict):
            yield value["process_graph"]
        else:
            for v in value.values():
                yield from _nested_graphs(v)
    elif isinstance(value, (list, tuple)):
        for v in value:
            yield from _nested_graphs(v)


def ineligibility_reason(process_graph: dict, *, formats: Collection[str]) -> Optional[str]:
    """
    Why this process graph can not be computed shard by shard, judging by the process graph only; None if it can.

    :param formats: the (lower case) output formats that can be written shard by shard
    """
    save_results = []

    def check(graph: dict, *, nested: bool) -> Optional[str]:
        allowed = _CALLBACK_PROCESSES if nested else _CUBE_PROCESSES
        for node_id, node in graph.items():
            process_id = node.get("process_id")
            arguments = node.get("arguments") or {}
            if process_id not in allowed:
                return f"process {process_id!r} (node {node_id!r}) is not supported"
            if process_id in _DIMENSION_PROCESSES:
                dimension = arguments.get("dimension")
                if not isinstance(dimension, str) or dimension.lower() in _SPATIAL_DIMENSIONS:
                    return f"{process_id} over dimension {dimension!r} (node {node_id!r}) is not supported"
            if process_id == "save_result":
                save_results.append(arguments.get("format"))
            for sub_graph in _nested_graphs(arguments):
                if reason := check(sub_graph, nested=True):
                    return reason
        return None

    if reason := check(process_graph, nested=False):
        return reason
    if not save_results:
        return "there is no save_result"
    for format in save_results:
        if not (isinstance(format, str) and format.lower() in formats):
            return f"the save_result format {format!r} can not be written shard by shard"
    return None
