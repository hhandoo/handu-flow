"""spark_delta QA fixtures.

Delta's VACUUM lists files with spark.sql.sources.parallelPartitionDiscovery.parallelism
tasks (10,000 by default). In local mode on a shared 4-CPU box this makes every load's
VACUUM take tens of seconds, so these tests lower it. It changes no result.
"""

from __future__ import annotations

from collections.abc import Iterator

import pytest
from pyspark.sql import SparkSession

_FAST = {"spark.sql.sources.parallelPartitionDiscovery.parallelism": "4"}


@pytest.fixture(autouse=True)
def fast_vacuum_listing(small_spark: SparkSession) -> Iterator[None]:
    previous = {key: small_spark.conf.get(key, None) for key in _FAST}
    for key, value in _FAST.items():
        small_spark.conf.set(key, value)
    yield
    for key, value in previous.items():
        if value is None:
            small_spark.conf.unset(key)
        else:
            small_spark.conf.set(key, value)
