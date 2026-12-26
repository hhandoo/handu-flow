"""Fixtures for the enterprise QA suite (tests/qa).

Uses the session ``spark`` fixture of tests/conftest.py (a private warehouse and Derby
metastore under pytest's tmp dir, so parallel pytest processes never share tables).
Every test gets uniquely named databases, dropped afterwards.
"""

from __future__ import annotations

import logging
import sys
from collections.abc import Iterator
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).resolve().parent))

from hf_qa_helpers import LOGGER_PREFIX, World  # noqa: E402


@pytest.fixture
def small_spark(spark: SparkSession) -> Iterator[SparkSession]:
    """The session with few shuffle partitions (tiny tables load faster)."""
    settings = {
        "spark.sql.shuffle.partitions": "2",
        "spark.databricks.delta.snapshotPartitions": "2",
    }
    previous = {key: spark.conf.get(key, None) for key in settings}
    for key, value in settings.items():
        spark.conf.set(key, value)
    yield spark
    for key, value in previous.items():
        if value is None:
            spark.conf.unset(key)
        else:
            spark.conf.set(key, value)


@pytest.fixture
def world(small_spark: SparkSession) -> Iterator[World]:
    w = World(small_spark)
    yield w
    w.drop()


@pytest.fixture(autouse=True)
def isolate_qa_loggers() -> Iterator[None]:
    yield
    manager = logging.Logger.manager
    for name in [n for n in manager.loggerDict if n.startswith(LOGGER_PREFIX)]:
        logger = logging.getLogger(name)
        for handler in list(logger.handlers):
            logger.removeHandler(handler)
            handler.close()
        del manager.loggerDict[name]
