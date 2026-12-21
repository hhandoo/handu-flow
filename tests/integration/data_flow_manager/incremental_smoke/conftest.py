"""Fixtures for the smoke tests of the change-feed load types."""

from __future__ import annotations

import logging
import uuid
from collections.abc import Iterator

import pytest
from hf_incremental_smoke_helpers import LOGGER_PREFIX, Rig
from pyspark.sql import SparkSession


@pytest.fixture
def rig(spark: SparkSession) -> Iterator[Rig]:
    """Fresh source, target and staging databases for one test."""

    # Tiny tables: the default shuffle and Delta snapshot partitions only make each
    # load slow.
    settings = {
        "spark.sql.shuffle.partitions": "2",
        "spark.databricks.delta.snapshotPartitions": "2",
    }
    previous = {key: spark.conf.get(key, None) for key in settings}
    for key, value in settings.items():
        spark.conf.set(key, value)
    tag = uuid.uuid4().hex[:8]
    names = [f"hf_isrc_{tag}", f"hf_itgt_{tag}", f"hf_istg_{tag}"]
    spark.sql(f"CREATE DATABASE {names[0]}")
    logger = logging.getLogger(f"{LOGGER_PREFIX}{tag}")
    yield Rig(spark, *names, logger=logger)
    for name in names:
        spark.sql(f"DROP DATABASE IF EXISTS {name} CASCADE")
    for key, value in previous.items():
        if value is None:
            spark.conf.unset(key)
        else:
            spark.conf.set(key, value)


@pytest.fixture(autouse=True)
def isolate_loggers() -> Iterator[None]:
    yield
    manager = logging.Logger.manager
    for name in [name for name in manager.loggerDict if name.startswith(LOGGER_PREFIX)]:
        logger = logging.getLogger(name)
        for handler in list(logger.handlers):
            logger.removeHandler(handler)
            handler.close()
        del manager.loggerDict[name]
