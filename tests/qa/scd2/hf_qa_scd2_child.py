"""Child process for the hard-process-death test of tests/qa/scd2.

Usage: ``python hf_qa_scd2_child.py <phase> <root> <tag>``

- ``crash``: creates the source, runs the initial SCD_TYPE_2 load, commits an update, a
  delete and an insert, then runs a second load whose driver process dies with
  ``os._exit(17)`` right after the target MERGE committed (at the start of progress
  recording). Prints one JSON line (prefix ``HFQA-CHILD``) before dying.
- ``rerun``: re-opens the same warehouse and Derby metastore, reads the target as the
  dead run left it, runs the load again, and prints one JSON line with what it saw.

Each phase runs in its own process with its own JVM; the parent never runs two at once
on the same Derby directory.
"""

from __future__ import annotations

import datetime as dt
import json
import os
import sys
from pathlib import Path
from typing import Any

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[2]
sys.path[:0] = [str(REPO / "src"), str(HERE.parent), str(HERE)]

SCHEMA = "id INT, name STRING"
ROWS = [(1, "a"), (2, "b"), (3, "c"), (4, "d")]
MARK = "HFQA-CHILD "


def _spark(root: Path) -> Any:
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.master("local[2]")
        .appName("hfqa-scd2-child")
        .enableHiveSupport()
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        .config("spark.sql.warehouse.dir", (root / "spark-warehouse").as_uri())
        .config(
            "javax.jdo.option.ConnectionURL",
            f"jdbc:derby:;databaseName={root / 'metastore_db'};create=true",
        )
        .config("derby.system.home", str(root))
        .config("spark.ui.enabled", "false")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    from hf_qa_scd2_oracle import SPEED_SETTINGS

    for key, value in {**SPEED_SETTINGS, "spark.databricks.delta.snapshotPartitions": "1"}.items():
        spark.conf.set(key, value)
    return spark


def _plain(value: Any) -> Any:
    if isinstance(value, dt.datetime):
        return {"__ts__": value.astimezone(dt.UTC).isoformat()}
    return value


def _emit(payload: dict[str, Any]) -> None:
    print(MARK + json.dumps(payload, default=_plain), flush=True)


def _state(spark: Any, world: Any) -> dict[str, Any]:
    from hf_qa_helpers import history_operations, table_property, table_rows

    target = world.tgt()
    return {
        "rows": [{k: _plain(v) for k, v in row.items()} for row in table_rows(spark, target)],
        "history": history_operations(spark, target),
        "source_version_property": table_property(spark, target, "handuflow.sourceVersion"),
    }


def main(phase: str, root: str, tag: str) -> int:
    from hf_qa_helpers import World, latest_version, snapshot

    from handuflow.data_flow_manager.load_strategy.scd_type_2 import SCDType2Strategy

    spark = _spark(Path(root))
    world = World(spark, tag=tag)
    if phase == "crash":
        src = world.create_source(SCHEMA, ROWS)
        first = world.load("SCD_TYPE_2", run_id="run-1")
        v0 = latest_version(spark, src)
        world.sql(f"UPDATE {src} SET name = 'A' WHERE id = 1")
        world.sql(f"DELETE FROM {src} WHERE id = 2")
        world.insert(SCHEMA, [(5, "e")])
        v1 = latest_version(spark, src)

        def die(self: Any, pinned: Any) -> None:
            os._exit(17)

        SCDType2Strategy._record_progress = die  # type: ignore[method-assign]
        _emit(
            {
                "v0": v0,
                "v1": v1,
                "first_source_version": first.source_version,
                "snapshot_v0": snapshot(spark, src, v0),
                "snapshot_v1": snapshot(spark, src, v1),
            }
        )
        world.load("SCD_TYPE_2", run_id="run-2")
        return 3  # not reached: the process dies inside the load
    if phase == "rerun":
        before = _state(spark, world)
        last = int(before["source_version_property"])
        pinned = latest_version(spark, world.src())
        change_rows = spark.sql(
            f"SELECT * FROM table_changes('{world.src()}', {last + 1}, {pinned})"
        ).count()
        result = world.load("SCD_TYPE_2", run_id="run-3")
        after = _state(spark, world)
        _emit(
            {
                "before": before,
                "after": after,
                "result": {
                    "load_mode": result.load_mode,
                    "source_version": result.source_version,
                    "target_version": result.target_version,
                    "counts": [
                        result.records_inserted,
                        result.records_updated,
                        result.records_deleted,
                        result.records_written,
                    ],
                    "records_read": result.records_read,
                },
                "latest_source_version": latest_version(spark, world.src()),
                "change_feed_rows": change_rows,
                "snapshot_v": snapshot(spark, world.src(), pinned),
            }
        )
        world.drop()
        spark.stop()
        return 0
    return 2


if __name__ == "__main__":
    sys.exit(main(*sys.argv[1:4]))
