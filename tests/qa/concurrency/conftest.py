"""Fixtures of the concurrency QA area (tests/qa/concurrency).

``concurrency_spark`` lowers ``spark.sql.sources.parallelPartitionDiscovery.parallelism``
(default 10000) for each test. Delta's VACUUM lists files with that parallelism, so on a
tiny local table every load's maintenance step otherwise runs 10000 tasks and takes
20-30 s. The setting changes only the parallelism of a file listing, not what a load
does. It is restored afterwards.

``restore_loggers`` puts back the root logger's handlers and level after every test, so
a test that lets handu-flow take over the root logger (system_name ``root``) cannot break
pytest's own log capture for later tests.
"""

from __future__ import annotations

import logging
import sys
from collections.abc import Iterator
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).resolve().parent))

_FAST_SETTINGS = {"spark.sql.sources.parallelPartitionDiscovery.parallelism": "2"}


@pytest.fixture(autouse=True)
def concurrency_spark(small_spark: SparkSession) -> Iterator[SparkSession]:
    previous = {key: small_spark.conf.get(key, None) for key in _FAST_SETTINGS}
    for key, value in _FAST_SETTINGS.items():
        small_spark.conf.set(key, value)
    yield small_spark
    for key, value in previous.items():
        if value is None:
            small_spark.conf.unset(key)
        else:
            small_spark.conf.set(key, value)


@pytest.fixture(autouse=True)
def restore_loggers() -> Iterator[None]:
    root = logging.getLogger()
    handlers, level, disabled = list(root.handlers), root.level, root.disabled
    yield
    for handler in list(root.handlers):
        if handler not in handlers:
            root.removeHandler(handler)
    for handler in handlers:
        if handler not in root.handlers:
            root.addHandler(handler)
    root.setLevel(level)
    root.disabled = disabled
