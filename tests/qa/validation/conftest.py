"""Fixtures of the configuration-validation QA area (tests/qa/validation).

- ``val_spark`` (autouse) lowers ``spark.sql.sources.parallelPartitionDiscovery.parallelism``
  as tests/qa/dq does: when a defect lets an invalid project load, the VACUUM of each
  load otherwise lists files with 10000 tasks. Restored after the test.
- ``shared_source_db`` (session): a read-only source database with one Delta table.
  Every test that runs a project over it checks the whole catalog before and after,
  so a run that changed it would fail that test (and not pass silently).
- ``names`` (function): that source plus unique target and staging databases, dropped
  after the test.
- ``root_logger_guard``: restores the root logger after a test whose config.ini has a
  blank system_name (the configurator then configures the root logger).
"""

from __future__ import annotations

from collections.abc import Iterator

import pytest
from hf_qa_validation_support import (
    Names,
    create_shared_source,
    restore_root_logger,
    save_root_logger,
)
from pyspark.sql import SparkSession

_FAST_SETTINGS = {"spark.sql.sources.parallelPartitionDiscovery.parallelism": "2"}


@pytest.fixture(autouse=True)
def val_spark(small_spark: SparkSession) -> Iterator[SparkSession]:
    previous = {key: small_spark.conf.get(key, None) for key in _FAST_SETTINGS}
    for key, value in _FAST_SETTINGS.items():
        small_spark.conf.set(key, value)
    yield small_spark
    for key, value in previous.items():
        if value is None:
            small_spark.conf.unset(key)
        else:
            small_spark.conf.set(key, value)


@pytest.fixture(scope="session")
def shared_source_db(spark: SparkSession) -> Iterator[str]:
    yield from create_shared_source(spark)


@pytest.fixture
def names(val_spark: SparkSession, shared_source_db: str) -> Iterator[Names]:
    n = Names(val_spark, shared_source_db)
    yield n
    n.drop()


@pytest.fixture
def root_logger_guard() -> Iterator[None]:
    state = save_root_logger()
    yield
    restore_root_logger(state)
