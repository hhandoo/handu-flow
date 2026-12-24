"""INCREMENTAL_CDC preconditions about the source's change feed, and C35.

docs/load-types.md, "Preconditions":
- "Source has delta.enableChangeDataFeed = true ... CHANGE_FEED_NOT_ENABLED"
- "Change data exists for every version L+1 … V (not vacuumed, enabled in time) ...
  CHANGE_FEED_UNAVAILABLE"
- "An existing target without handuflow.loadType is not reused ... TARGET_NOT_MANAGED"
- "No source column starts with __x_ or is named _change_type, _commit_version or
  _commit_timestamp ... RESERVED_COLUMN"
"""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from urllib.parse import urlparse

from hf_qa_cdc_oracle import CdcChecker, expect_error, location, table_exists
from hf_qa_helpers import World
from pyspark.sql import SparkSession

from handuflow.platform.exceptions import LoadErrors

SCHEMA = "id INT, name STRING, qty INT"
ROWS = [(i, f"n{i}", i * 10) for i in range(1, 11)]


def _change_data_files(spark: SparkSession, table: str) -> list[Path]:
    root = Path(urlparse(location(spark, table)).path)
    return sorted(p for p in (root / "_change_data").rglob("*.parquet"))


def test_change_feed_not_enabled(world: World) -> None:
    """docs/load-types.md, "Preconditions": CHANGE_FEED_NOT_ENABLED when the source does
    not have delta.enableChangeDataFeed = true: for an initial load (no target is
    created) and for an existing target whose source had the change feed switched off.
    """

    world.create_source(SCHEMA, ROWS, change_feed=False)
    checker = CdcChecker(world)
    expect_error(checker, LoadErrors.CHANGE_FEED_NOT_ENABLED)
    assert not table_exists(world.spark, checker.tgt)

    world.create_source(SCHEMA, ROWS, name="src2")
    other = CdcChecker(world, source="src2", target="tgt2")
    other.load(expect_mode="INITIAL")
    world.sql(f"ALTER TABLE {other.src} SET TBLPROPERTIES (delta.enableChangeDataFeed = false)")
    world.insert(SCHEMA, [(11, "n11", 110)], name="src2")
    expect_error(other, LoadErrors.CHANGE_FEED_NOT_ENABLED)


def test_change_feed_gap_is_unavailable_and_drop_target_recovers(world: World) -> None:
    """docs/load-types.md, "Preconditions": CHANGE_FEED_UNAVAILABLE when change data does
    not exist for every version L+1 … V ("enabled in time"). The change feed is switched
    off for one commit and on again. "To recover, drop the target, so the next run does
    an initial load."
    """

    world.create_source(SCHEMA, ROWS)
    checker = CdcChecker(world)
    checker.load(expect_mode="INITIAL")
    src = checker.src
    world.sql(f"ALTER TABLE {src} SET TBLPROPERTIES (delta.enableChangeDataFeed = false)")
    world.sql(f"UPDATE {src} SET name = 'not-recorded' WHERE id = 1")
    world.sql(f"ALTER TABLE {src} SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")
    world.insert(SCHEMA, [(11, "n11", 110)])

    expect_error(checker, LoadErrors.CHANGE_FEED_UNAVAILABLE)
    world.sql(f"DROP TABLE {checker.tgt}")
    checker.load(expect_mode="INITIAL")


def test_vacuumed_change_data_is_unavailable(
    world: World, set_conf: Callable[[str, str], None]
) -> None:
    """docs/load-types.md, "Preconditions": change data must exist for every version
    L+1 … V ("not vacuumed"), else CHANGE_FEED_UNAVAILABLE and nothing is written. The
    source is updated, then VACUUM RETAIN 0 HOURS removes the change data files and the
    replaced data files (retention check switched off for this test only).
    """

    world.create_source(SCHEMA, ROWS)
    checker = CdcChecker(world)
    checker.load(expect_mode="INITIAL")
    world.sql(f"UPDATE {checker.src} SET name = 'u' WHERE id <= 3")
    world.sql(f"DELETE FROM {checker.src} WHERE id = 9")
    assert _change_data_files(world.spark, checker.src)
    set_conf("spark.databricks.delta.retentionDurationCheck.enabled", "false")
    world.sql(f"VACUUM {checker.src} RETAIN 0 HOURS")
    assert not _change_data_files(world.spark, checker.src)

    expect_error(checker, LoadErrors.CHANGE_FEED_UNAVAILABLE)


def test_c35_ignore_missing_files_does_not_hide_vacuumed_change_data(
    world: World, set_conf: Callable[[str, str], None]
) -> None:
    """Regression for QA defect C35 (fixed). docs/load-types.md, "Preconditions": "Change data exists
    for every version L+1 … V (not vacuumed, enabled in time)", else
    CHANGE_FEED_UNAVAILABLE; and "After every load, the target's business columns hold
    exactly the source snapshot at V." With spark.sql.files.ignoreMissingFiles=true the
    change data files of an UPDATE are deleted from disk (what VACUUM does). The load
    must not silently skip the update: it fails with CHANGE_FEED_UNAVAILABLE, or (if it
    succeeds) the target equals the source at V.
    """

    world.create_source(SCHEMA, ROWS)
    checker = CdcChecker(world)
    checker.load(expect_mode="INITIAL")
    world.sql(f"UPDATE {checker.src} SET name = 'lost-update' WHERE id <= 4")
    files = _change_data_files(world.spark, checker.src)
    assert files
    for path in files:
        path.unlink()
    set_conf("spark.sql.files.ignoreMissingFiles", "true")

    checker.load_or_refuse([LoadErrors.CHANGE_FEED_UNAVAILABLE], expect_mode="INCREMENTAL")


def test_target_not_managed_and_reserved_columns(world: World) -> None:
    """docs/load-types.md, "Preconditions": "An existing target without handuflow.loadType
    is not reused" (TARGET_NOT_MANAGED), and RESERVED_COLUMN for a source column starting
    with __x_. Nothing is written in either case. (A change-feed source cannot have a
    column named _change_type, _commit_version or _commit_timestamp: Delta itself refuses
    to enable the change feed on such a table, DELTA_TABLE_ALREADY_CONTAINS_CDC_COLUMNS.)
    """

    world.create_source(SCHEMA, ROWS)
    world.sql(f"CREATE DATABASE IF NOT EXISTS {world.target_db}")
    world.sql(f"CREATE TABLE {world.tgt()} ({SCHEMA}) USING DELTA")
    expect_error(CdcChecker(world), LoadErrors.TARGET_NOT_MANAGED)

    world.create_source("id INT, __x_note STRING", [(1, "x")], name="src2")
    reserved = CdcChecker(world, source="src2", target="tgt2")
    expect_error(reserved, LoadErrors.RESERVED_COLUMN)
    assert not table_exists(world.spark, reserved.tgt)
