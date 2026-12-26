"""Fixtures for the orchestrator's lease and run snapshot tests (C30, C18).

Reuses the QA project helpers of tests/qa (real Spark, Delta and feed files).
"""

from __future__ import annotations

import logging
import sys
from collections.abc import Iterator
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

_QA = Path(__file__).resolve().parents[3] / "qa"
for _path in (_QA, _QA / "dq"):
    if str(_path) not in sys.path:
        sys.path.insert(0, str(_path))

from hf_qa_dq_support import DQProject  # noqa: E402
from hf_qa_helpers import LOGGER_PREFIX, World  # noqa: E402

_SETTINGS = {
    "spark.sql.shuffle.partitions": "2",
    "spark.databricks.delta.snapshotPartitions": "2",
    "spark.sql.sources.parallelPartitionDiscovery.parallelism": "2",
}


@pytest.fixture
def world(spark: SparkSession) -> Iterator[World]:
    previous: dict[str, str | None] = {key: spark.conf.get(key, None) for key in _SETTINGS}
    for key, value in _SETTINGS.items():
        spark.conf.set(key, value)
    w = World(spark)
    yield w
    w.drop()
    for key, old in previous.items():
        if old is None:
            spark.conf.unset(key)
        else:
            spark.conf.set(key, old)
    manager = logging.Logger.manager
    for name in [n for n in manager.loggerDict if n.startswith(LOGGER_PREFIX)]:
        logger = logging.getLogger(name)
        for handler in list(logger.handlers):
            logger.removeHandler(handler)
            handler.close()
        del manager.loggerDict[name]


@pytest.fixture
def project(world: World, tmp_path: Path) -> DQProject:
    return DQProject(tmp_path / "project", staging_db=world.staging_db)
