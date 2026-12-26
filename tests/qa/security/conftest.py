"""Fixtures of the security QA area (tests/qa/security).

``sec_spark`` lowers ``spark.sql.sources.parallelPartitionDiscovery.parallelism`` for the
test (as tests/qa/cdc does): VACUUM lists files with that parallelism, and the default
(10000 tasks) makes every tiny load's maintenance step slow. It only changes the
parallelism of a file listing, not what a load does. Restored afterwards.
"""

from __future__ import annotations

from collections.abc import Iterator

import pytest
from pyspark.sql import SparkSession

_FAST_SETTINGS = {"spark.sql.sources.parallelPartitionDiscovery.parallelism": "2"}


@pytest.fixture(autouse=True)
def sec_spark(small_spark: SparkSession) -> Iterator[SparkSession]:
    previous = {key: small_spark.conf.get(key, None) for key in _FAST_SETTINGS}
    for key, value in _FAST_SETTINGS.items():
        small_spark.conf.set(key, value)
    yield small_spark
    for key, value in previous.items():
        if value is None:
            small_spark.conf.unset(key)
        else:
            small_spark.conf.set(key, value)
