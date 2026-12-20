"""Fixtures for the stage 7 (full load) contract tests.

These run the real FullLoadStrategy against the session-wide Hive and Delta
``spark`` fixture from tests/conftest.py. Only the ConfigurationContext is a
stand-in, holding the parts a strategy reads.
"""

from __future__ import annotations

import logging
import uuid
from collections.abc import Iterator

import pytest
from hf_full_load_helpers import LOGGER_PREFIX, Rig
from pyspark.sql import SparkSession


@pytest.fixture
def rig(spark: SparkSession) -> Iterator[Rig]:
    """Fresh source, target and staging databases for one test."""

    # Tiny tables: the default 200 shuffle partitions only make each load slow.
    previous = spark.conf.get("spark.sql.shuffle.partitions")
    spark.conf.set("spark.sql.shuffle.partitions", "2")
    tag = uuid.uuid4().hex[:8]
    names = [f"hf_src_{tag}", f"hf_tgt_{tag}", f"hf_stg_{tag}"]
    spark.sql(f"CREATE DATABASE {names[0]}")
    logger = logging.getLogger(f"{LOGGER_PREFIX}{tag}")
    yield Rig(spark, *names, logger=logger)
    for name in names:
        spark.sql(f"DROP DATABASE IF EXISTS {name} CASCADE")
    spark.conf.set("spark.sql.shuffle.partitions", previous)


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
