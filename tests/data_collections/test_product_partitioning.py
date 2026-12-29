import pytest
from pyspark import SparkContext

from openeogeotrellis.collections import group_tiles_by_product


@pytest.mark.parametrize("products, partitions", [(1, 1), (1, 3), (4, 2), (0, 2)])
def test_product_partitions(products, partitions):
    # Include repeated values and split every product across the input partitions.
    pairs = [(f"path-{i}", j) for j in [1, 2, 1] for i in range(products)]
    tiles = SparkContext.getOrCreate().parallelize(pairs, partitions)
    result = group_tiles_by_product(tiles).glom().collect()
    if not products:
        assert result == [[]]
        return

    assert len(result) == products
    assert all(len(partition) == 1 for partition in result)
    groups = dict(partition[0] for partition in result)
    assert {path: sorted(values) for path, values in groups.items()} == {
        f"path-{i}": [1, 1, 2] for i in range(products)
    }
