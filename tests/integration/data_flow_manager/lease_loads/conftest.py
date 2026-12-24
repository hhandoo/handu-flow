"""Fixtures for the load strategies under the run's target lease and run snapshot."""

from __future__ import annotations

import logging
import uuid
from collections.abc import Iterator

import pytest
from hf_lease_load_helpers import LOGGER_PREFIX, LeaseLoadRig
from pyspark.sql import SparkSession


@pytest.fixture
def rig(spark: SparkSession) -> Iterator[LeaseLoadRig]:
    """Fresh source, target and staging databases for one test."""

    settings = {
        "spark.sql.shuffle.partitions": "2",
        "spark.databricks.delta.snapshotPartitions": "2",
    }
    previous: dict[str, str | None] = {key: spark.conf.get(key, None) for key in settings}
    for key, value in settings.items():
        spark.conf.set(key, value)
    tag = uuid.uuid4().hex[:8]
    names = (f"hf_lsrc_{tag}", f"hf_ltgt_{tag}", f"hf_lstg_{tag}")
    spark.sql(f"CREATE DATABASE {names[0]}")
    logger = logging.getLogger(f"{LOGGER_PREFIX}{tag}")
    yield LeaseLoadRig(spark, names[0], names[1], names[2], logger=logger)
    for name in names:
        spark.sql(f"DROP DATABASE IF EXISTS {name} CASCADE")
    for key, old in previous.items():
        if old is None:
            spark.conf.unset(key)
        else:
            spark.conf.set(key, old)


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
