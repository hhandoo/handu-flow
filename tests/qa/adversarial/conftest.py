"""Fixtures of the QA area ``adversarial`` (tests/qa/adversarial).

``adv_spark`` lowers ``spark.sql.sources.parallelPartitionDiscovery.parallelism`` (default
10000) for every test: Delta's VACUUM lists files with that parallelism, so on a tiny
local table each load's maintenance step otherwise runs 10000 tasks. It changes only the
parallelism of a file listing, not what a load does. ``set_conf`` sets session settings for
one test and restores every one afterwards (also the ones a test changes by hand).
"""

from __future__ import annotations

import sys
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).resolve().parent))

_FAST_SETTINGS = {"spark.sql.sources.parallelPartitionDiscovery.parallelism": "2"}
#: Session settings tests in this area change; restored after every test.
_GUARDED = (
    "spark.sql.session.timeZone",
    "spark.sql.jsonGenerator.ignoreNullFields",
    "spark.sql.ansi.enabled",
    "spark.sql.legacy.timeParserPolicy",
)


def _restore(spark: SparkSession, previous: dict[str, str | None]) -> None:
    for key, value in previous.items():
        if value is None:
            spark.conf.unset(key)
        else:
            spark.conf.set(key, value)


@pytest.fixture(autouse=True)
def adv_spark(small_spark: SparkSession) -> Iterator[SparkSession]:
    previous = {key: small_spark.conf.get(key, None) for key in (*_FAST_SETTINGS, *_GUARDED)}
    for key, value in _FAST_SETTINGS.items():
        small_spark.conf.set(key, value)
    yield small_spark
    _restore(small_spark, previous)


@pytest.fixture
def set_conf(small_spark: SparkSession) -> Iterator[Callable[[str, str | None], None]]:
    """Set (or unset, with None) a Spark session setting for one test."""

    previous: dict[str, str | None] = {}

    def setter(key: str, value: str | None) -> None:
        previous.setdefault(key, small_spark.conf.get(key, None))
        if value is None:
            small_spark.conf.unset(key)
        else:
            small_spark.conf.set(key, value)

    yield setter
    _restore(small_spark, previous)
