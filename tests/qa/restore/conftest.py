"""Fixtures of the restore QA area (tests/qa/restore)."""

from __future__ import annotations

import sys
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).resolve().parent))

from hf_qa_helpers import World, close_logger  # noqa: E402
from hf_qa_restore_support import RestoreProject  # noqa: E402

# VACUUM lists files with 10,000 tasks by default, far too many for these small tables. The
# change feed is on by default, so that the target of one feed can be the source of another.
_SETTINGS = {
    "spark.sql.sources.parallelPartitionDiscovery.parallelism": "2",
    "spark.databricks.delta.properties.defaults.enableChangeDataFeed": "true",
}


@pytest.fixture(autouse=True)
def restore_spark(small_spark: SparkSession) -> Iterator[SparkSession]:
    before = {key: small_spark.conf.get(key, None) for key in _SETTINGS}
    for key, value in _SETTINGS.items():
        small_spark.conf.set(key, value)
    yield small_spark
    for key, value in before.items():
        if value is None:
            small_spark.conf.unset(key)
        else:
            small_spark.conf.set(key, value)


@pytest.fixture
def project(world: World, tmp_path: Path) -> Iterator[Callable[..., RestoreProject]]:
    made: list[RestoreProject] = []

    def make(**kwargs: object) -> RestoreProject:
        made.append(
            RestoreProject(
                tmp_path / f"p{len(made)}", staging_db=world.staging_db, world=world, **kwargs
            )
        )
        return made[-1]

    yield make
    for item in made:
        close_logger(item.system_name)
