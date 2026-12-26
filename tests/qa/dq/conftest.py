"""Fixtures of the data-quality QA area (tests/qa/dq).

``dq_spark`` lowers ``spark.sql.sources.parallelPartitionDiscovery.parallelism`` (default
10000) for each test, as tests/qa/cdc does: Delta's VACUUM lists files with that
parallelism, so on tiny local tables every load's maintenance step otherwise runs 10000
tasks. The setting only changes the parallelism of a file listing. It is restored after
the test.
"""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path

import pytest
from hf_qa_dq_support import DQProject, DQSpy, install_dq_spy
from hf_qa_helpers import World
from pyspark.sql import SparkSession

_FAST_SETTINGS = {"spark.sql.sources.parallelPartitionDiscovery.parallelism": "2"}


@pytest.fixture(autouse=True)
def dq_spark(small_spark: SparkSession) -> Iterator[SparkSession]:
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
def dq_spy(monkeypatch: pytest.MonkeyPatch) -> DQSpy:
    """Record every DataQualityManager.run(run_type) result list of the test."""
    return install_dq_spy(monkeypatch)


@pytest.fixture
def project(world: World, tmp_path: Path) -> DQProject:
    """An empty project directory whose staging namespace is the world's."""
    return DQProject(tmp_path / "project", staging_db=world.staging_db)
