"""Fixtures for the target lease tests: a fresh database per test on the shared Spark."""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

import pytest
from pyspark.sql import SparkSession


@dataclass(slots=True)
class LeaseRig:
    spark: SparkSession
    database: str
    scratch: Path

    def table(self, name: str = "t", *, rows: int = 4, properties: str = "") -> str:
        """Create ``<database>.<name>`` (id, v) with ``rows`` rows and return its identifier."""

        identifier = f"{self.database}.{name}"
        tblproperties = f" TBLPROPERTIES ({properties})" if properties else ""
        self.spark.sql(
            f"CREATE TABLE {identifier} (id BIGINT, v BIGINT) USING delta{tblproperties}"
        )
        if rows:
            self.spark.range(rows).selectExpr("id", "id AS v").write.format("delta").mode(
                "append"
            ).saveAsTable(identifier)
        return identifier


@pytest.fixture
def rig(spark: SparkSession, tmp_path: Path) -> Iterator[LeaseRig]:
    previous = spark.conf.get("spark.sql.shuffle.partitions")
    spark.conf.set("spark.sql.shuffle.partitions", "2")
    database = f"hf_lease_{uuid.uuid4().hex[:8]}"
    spark.sql(f"CREATE DATABASE {database}")
    yield LeaseRig(spark, database, tmp_path)
    spark.sql(f"DROP DATABASE IF EXISTS {database} CASCADE")
    spark.conf.set("spark.sql.shuffle.partitions", previous)
