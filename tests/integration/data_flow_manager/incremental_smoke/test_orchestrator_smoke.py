"""Smoke test: an SCD_TYPE_2 feed configured in YAML runs through the Orchestrator."""

from __future__ import annotations

import logging
import uuid
from collections.abc import Iterator
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from handuflow import Orchestrator

FEED = """\
feed_meta:
  unique_identifier: "customers"
  vacuum_hours: 168
load_details:
  type: "SCD_TYPE_2"
source:
  catalog:
  namespace:
    - "{source_db}"
  name: "customers"
  format: "delta"
target:
  catalog:
  namespace:
    - "{target_db}"
  name: "customers_history"
  format: "delta"
feed_specs:
  primary_key: "id"
data_quality_checks:
  - check_group_identifier: "customers_dq"
    description: "ids are present"
    run_type: "PRE_LOAD"
    column: "id"
    checks:
      - name: "null_check"
"""


@pytest.fixture
def hf_dir(spark: SparkSession, tmp_path: Path) -> Iterator[tuple[Path, str, str]]:
    tag = uuid.uuid4().hex[:8]
    source_db, target_db, staging_db = f"ios_src_{tag}", f"ios_tgt_{tag}", f"ios_stg_{tag}"
    system_name = f"HFIncSmokeOrch{tag}"
    settings = {
        "spark.sql.shuffle.partitions": "2",
        "spark.databricks.delta.snapshotPartitions": "2",
    }
    previous = {key: spark.conf.get(key, None) for key in settings}
    for key, value in settings.items():
        spark.conf.set(key, value)
    spark.sql(f"CREATE DATABASE {source_db}")
    spark.sql(
        f"CREATE TABLE {source_db}.customers (id INT, name STRING) USING DELTA "
        "TBLPROPERTIES (delta.enableChangeDataFeed = true)"
    )
    spark.sql(f"INSERT INTO {source_db}.customers VALUES (1, 'ann'), (2, 'bob')")

    root = tmp_path / "handuflow_dir"
    feed_dir = root / "feed_configuration" / "customers"
    feed_dir.mkdir(parents=True)
    (feed_dir / "customers.yml").write_text(
        FEED.format(source_db=source_db, target_db=target_db), encoding="utf-8"
    )
    (root / "config.ini").write_text(
        f"[DEFAULT]\nsystem_name={system_name}\nenvironment=local\n"
        f"[STAGING_LAYER]\ncatalog=spark_catalog\nnamespace_comma_separated={staging_db}\n"
        "table_prefix=t_stg__\ntable_suffix=__s\nformat=delta\n"
        "[LOGGING]\ntype=standard\nlog_format=%(levelname)s|%(message)s\n"
        "log_directory_name=logs\nlog_file_name=hf_log\ndefault_log_level=10\n",
        encoding="utf-8",
    )
    yield root, source_db, target_db

    logger = logging.getLogger(system_name)
    for handler in list(logger.handlers):
        logger.removeHandler(handler)
        handler.close()
    for name in (source_db, target_db, staging_db):
        spark.sql(f"DROP DATABASE IF EXISTS {name} CASCADE")
    for key, value in previous.items():
        if value is None:
            spark.conf.unset(key)
        else:
            spark.conf.set(key, value)


def test_scd_type_2_feed_runs_twice_through_the_orchestrator(
    spark: SparkSession,
    hf_dir: tuple[Path, str, str],
) -> None:
    """
    Validation accepts the feed; the first run loads it, the second applies the
    source's update as a new version.
    """
    root, source_db, target_db = hf_dir
    target = f"{target_db}.customers_history"

    assert Orchestrator(spark, str(root)).run().success
    spark.sql(f"UPDATE {source_db}.customers SET name = 'BOB' WHERE id = 2")
    assert Orchestrator(spark, str(root)).run().success

    rows = spark.table(target).select("id", "name", "__x_is_current").collect()
    assert sorted(tuple(row) for row in rows) == [
        (1, "ann", True),
        (2, "BOB", True),
        (2, "bob", False),
    ]
