"""Fixtures of the INCREMENTAL_CDC QA area (tests/qa/cdc).

``cdc_spark`` lowers ``spark.sql.sources.parallelPartitionDiscovery.parallelism``
(default 10000) for the test. Delta's VACUUM lists files with that parallelism, so on a
tiny local table every load's maintenance step otherwise runs 10000 tasks and takes
20-30 s. The setting changes only the parallelism of a file listing, not what a load
does. It is restored afterwards.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator

import pytest
from pyspark.sql import SparkSession

_FAST_SETTINGS = {"spark.sql.sources.parallelPartitionDiscovery.parallelism": "2"}


@pytest.fixture(autouse=True)
def cdc_spark(small_spark: SparkSession) -> Iterator[SparkSession]:
    previous = {key: small_spark.conf.get(key, None) for key in _FAST_SETTINGS}
    for key, value in _FAST_SETTINGS.items():
        small_spark.conf.set(key, value)
    yield small_spark
    for key, value in previous.items():
        if value is None:
            small_spark.conf.unset(key)
        else:
            small_spark.conf.set(key, value)


@pytest.fixture
def set_conf(small_spark: SparkSession) -> Iterator[Callable[[str, str], None]]:
    """Set Spark session settings for one test; every one is restored afterwards."""

    previous: dict[str, str | None] = {}

    def setter(key: str, value: str) -> None:
        previous.setdefault(key, small_spark.conf.get(key, None))
        small_spark.conf.set(key, value)

    yield setter
    for key, value in previous.items():
        if value is None:
            small_spark.conf.unset(key)
        else:
            small_spark.conf.set(key, value)
