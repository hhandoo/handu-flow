"""Fixtures of the failure-injection QA area (tests/qa/failure).

``failure_spark`` lowers ``spark.sql.sources.parallelPartitionDiscovery.parallelism``
(default 10000) for each test: Delta's VACUUM lists files with that parallelism, so on a
tiny local table every load's maintenance step would otherwise run 10000 tasks. The
setting changes only the parallelism of a file listing, not what a load does. It is
restored afterwards.
"""

from __future__ import annotations

import sys
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).resolve().parent))

from hf_qa_failure_faults import Rig, TaskFault  # noqa: E402
from hf_qa_helpers import World  # noqa: E402

_FAST_SETTINGS = {"spark.sql.sources.parallelPartitionDiscovery.parallelism": "2"}


@pytest.fixture(autouse=True)
def failure_spark(small_spark: SparkSession) -> Iterator[SparkSession]:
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
def task_fault(tmp_path: Path) -> Iterator[TaskFault]:
    fault = TaskFault(tmp_path / "task_fault.marker")
    yield fault
    fault.disarm()


@pytest.fixture
def make_rig(world: World) -> Callable[..., Rig]:
    def factory(load_type: str, **specs: object) -> Rig:
        return Rig(world, load_type, dict(specs))

    return factory
