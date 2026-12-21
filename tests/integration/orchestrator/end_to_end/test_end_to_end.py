"""A whole handu-flow run, from config.ini to a loaded target table.

The feed has the shape of the shipped sandbox feeds: a namespace list, no
catalog, a FULL_LOAD and a PRE_LOAD null check. It must pass validation and
its data quality check, then load. Each stage once read this shape
differently, so no feed could do all three.
"""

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
  unique_identifier: "employees"
  vacuum_hours: 168
load_details:
  type: "FULL_LOAD"
source:
  catalog:
  namespace:
    - "{source_db}"
  name: "employee"
  format: "delta"
target:
  catalog:
  namespace:
    - "{target_db}"
  name: "employees"
  format: "delta"
feed_specs:
  primary_key: "id"
  custom_selection:
    enabled: false
data_quality_checks:
  - check_group_identifier: "employees_dq"
    description: "ids are present"
    run_type: "PRE_LOAD"
    column: "id"
    checks:
      - name: "null_check"
"""

ROWS = [(1, "ann", 30), (2, "bob", 40)]


@pytest.fixture
def hf_dir(spark: SparkSession, tmp_path: Path) -> Iterator[tuple[Path, str]]:
    tag = uuid.uuid4().hex[:8]
    source_db, target_db, staging_db = f"e2e_src_{tag}", f"e2e_tgt_{tag}", f"e2e_stg_{tag}"
    system_name = f"HFEndToEnd{tag}"
    spark.sql(f"CREATE DATABASE {source_db}")
    spark.createDataFrame(ROWS, "id INT, name STRING, age INT").write.format("delta").saveAsTable(
        f"{source_db}.employee"
    )

    root = tmp_path / "handuflow_dir"
    feed_dir = root / "feed_configuration" / "employees"
    feed_dir.mkdir(parents=True)
    (feed_dir / "employees.yml").write_text(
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
    yield root, target_db

    logger = logging.getLogger(system_name)
    for handler in list(logger.handlers):
        logger.removeHandler(handler)
        handler.close()
    for name in (source_db, target_db, staging_db):
        spark.sql(f"DROP DATABASE IF EXISTS {name} CASCADE")


def test_a_sandbox_shaped_feed_validates_checks_and_loads(
    spark: SparkSession,
    hf_dir: tuple[Path, str],
) -> None:
    """
    Validation passes, the pre-load null check runs on the source, and the
    target holds the source rows.
    """
    root, target_db = hf_dir

    Orchestrator(spark, str(root)).run()

    log = next((root / "logs").rglob("*.log")).read_text(encoding="utf-8")
    assert "System validation completed and no issues have been detected." in log
    assert "Generated [1] results." in log
    loaded = spark.table(f"{target_db}.employees").select("id", "name", "age").collect()
    assert sorted(tuple(row) for row in loaded) == ROWS
