"""FULL_LOAD maintenance: the VACUUM retention a load applies (feed_meta.vacuum_hours)."""

from __future__ import annotations

import os
import time

from hf_qa_full_helpers import (  # noqa: F401 - hf_qa_full_fast_listing is an autouse fixture
    FULL,
    hf_qa_full_fast_listing,
    history,
    table_location,
)
from hf_qa_helpers import World, assert_same_rows, latest_version, snapshot, table_rows

SCHEMA = "id INT, name STRING, amount INT"
HOUR = 3600.0


def _stray_file(directory, name: str, age_hours: float):
    path = directory / name
    path.write_bytes(b"QA: a data-file-like name that no Delta commit references")
    stamp = time.time() - age_hours * HOUR
    os.utime(path, (stamp, stamp))
    return path


def test_vacuum_applies_the_configured_vacuum_hours(world: World) -> None:
    """Regression for QA defect NEW-full-1 (fixed). docs/CONFIGURATION.md feed_meta.vacuum_hours: "Integer from 168
    (7 days) to 26280 (3 years); VACUUM retention for the target." docs/load-types.md
    step 8: "run vacuum with feed_meta.vacuum_hours". Oracle: VACUUM's retention rule,
    only files older than the retention that no current or retained version references
    are removed. Three unreferenced files are placed in the target directory, 1 hour,
    10 days and 40 days old (back-dated mtime). A FULL_LOAD with vacuum_hours = 720
    (30 days) must remove only the 40-day-old file. With delta-spark 4.5 the RETAIN clause
    is ignored (spark.databricks.delta.vacuum.retentionWindowIgnore.enabled; Delta logs
    "Vacuum with retention threshold other than 0 hours is ignored") and the table's
    delta.deletedFileRetentionDuration (default 7 days) applies instead, so the 10-day-old
    file is removed too. Consequence: with vacuum_hours above 168, target versions older
    than 7 days lose their files although the feed asked to keep them."""
    spark = world.spark
    world.create_source(SCHEMA, [(1, "a", 1), (2, "b", 2)])
    world.load(FULL, vacuum_hours=720)
    location = table_location(spark, world.tgt())
    young = _stray_file(location, "part-00000-qa-stray-1h.snappy.parquet", 1)
    ten_days = _stray_file(location, "part-00000-qa-stray-10d.snappy.parquet", 240)
    forty_days = _stray_file(location, "part-00000-qa-stray-40d.snappy.parquet", 960)
    world.insert(SCHEMA, [(3, "c", 3)])
    vacuums_before = [op for _, op, _ in history(spark, world.tgt())].count("VACUUM END")

    result = world.load(FULL, vacuum_hours=720)

    assert result.load_mode == "RELOAD"
    assert_same_rows(
        snapshot(spark, world.src(), latest_version(spark, world.src())),
        table_rows(spark, world.tgt()),
        ["id", "name", "amount"],
    )
    assert [op for _, op, _ in history(spark, world.tgt())].count(
        "VACUUM END"
    ) == vacuums_before + 1
    assert young.exists(), "a 1-hour-old file was vacuumed"
    assert not forty_days.exists(), "VACUUM did not remove a file older than vacuum_hours"
    assert ten_days.exists(), (
        "a 10-day-old file was vacuumed although feed_meta.vacuum_hours = 720 (30 days)"
    )
