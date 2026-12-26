"""Child process for the FULL_LOAD hard-process-death test (tests/qa/full).

Usage: python hf_qa_full_child.py <root> <phase>

Each phase starts its own Spark (warehouse and Derby metastore under <root>), so phases
must run one after another, never at the same time. A phase that "dies" kills its own JVM
with SIGKILL and then leaves with os._exit: nothing is flushed, stopped or rolled back.

- phase 1: initial load (v1), source change (v2), then die right after the target's data
  commit, before the progress commit (exit code 17).
- phase 2: inspect, re-run (same V), re-run again (unchanged); exit 0.

Every phase writes what it saw to <root>/phase<N>.json before it dies or exits. The
expected values are computed by the parent test from those plain rows.
"""

from __future__ import annotations

import json
import os
import signal
import sys
from pathlib import Path
from typing import Any

SCHEMA = "id INT, name STRING, amount INT"
BUSINESS = ["id", "name", "amount"]
KEEP = BUSINESS + ["__x_row_hash", "__x_source_version", "__x_run_id"]
ROWS_A = [(i, f"a{i}", i) for i in range(1, 21)]
ROWS_B = [(i, f"b{i}", i * 2) for i in range(21, 31)]


def _spark(root: Path) -> Any:
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.master("local[2]")
        .appName("hfqa-full-child")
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
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.sources.parallelPartitionDiscovery.parallelism", "4")
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()


def _die(spark: Any, code: int) -> None:
    jvm_pid = int(spark.sparkContext._jvm.java.lang.ProcessHandle.current().pid())
    os.kill(jvm_pid, signal.SIGKILL)
    os._exit(code)


def _rows(spark: Any, table: str, columns: list[str], version: int | None = None) -> list[dict]:
    from hf_qa_helpers import snapshot

    return [{c: row.get(c) for c in columns} for row in snapshot(spark, table, version)]


def _props(spark: Any, table: str) -> dict[str, str]:
    return {
        r["key"]: r["value"]
        for r in spark.sql(f"SHOW TBLPROPERTIES {table}").collect()
        if r["key"].startswith("handuflow.")
    }


def _write(root: Path, name: str, payload: dict[str, Any]) -> None:
    (root / name).write_text(json.dumps(payload, indent=1, sort_keys=True), encoding="utf-8")


def main() -> None:
    root = Path(sys.argv[1])
    phase = sys.argv[2]
    spark = _spark(root)

    from hf_qa_helpers import World, history_operations, latest_version

    from handuflow.data_flow_manager.load_strategy.full_load import FullLoadStrategy

    if phase == "1":
        world = World(spark)
        world.create_source(SCHEMA, ROWS_A)
        v1 = latest_version(spark, world.src())
        initial = world.load("FULL_LOAD", run_id="p1-initial")
        world.insert(SCHEMA, ROWS_B)
        v2 = latest_version(spark, world.src())
        _write(
            root,
            "phase1.json",
            {
                "tag": world.tag,
                "v1": v1,
                "v2": v2,
                "initial_mode": initial.load_mode,
                "target_ops_before": history_operations(spark, world.tgt()),
            },
        )

        def die_before_progress(self: Any, table: Any, properties: Any) -> bool:
            _die(spark, 17)
            return False

        FullLoadStrategy._set_table_properties = die_before_progress  # type: ignore[method-assign]
        world.load("FULL_LOAD", run_id="p1-crash")
        os._exit(3)

    if phase == "2":
        state = json.loads((root / "phase1.json").read_text(encoding="utf-8"))
        world = World(spark, tag=state["tag"])
        seen: dict[str, Any] = {
            "target_rows": _rows(spark, world.tgt(), KEEP),
            "snapshot_v2": _rows(spark, world.src(), BUSINESS, state["v2"]),
            "props": _props(spark, world.tgt()),
            "target_ops": history_operations(spark, world.tgt()),
        }
        rerun = world.load("FULL_LOAD", run_id="p2-rerun")
        seen.update(
            rerun_mode=rerun.load_mode,
            rerun_source_version=rerun.source_version,
            rerun_rows=_rows(spark, world.tgt(), KEEP),
            rerun_props=_props(spark, world.tgt()),
            version_after_rerun=latest_version(spark, world.tgt()),
        )
        again = world.load("FULL_LOAD", run_id="p2-again")
        seen.update(
            again_mode=again.load_mode,
            version_after_again=latest_version(spark, world.tgt()),
            rows_after_again=_rows(spark, world.tgt(), KEEP),
        )
        _write(root, "phase2.json", seen)
        spark.stop()
        return

    raise SystemExit(f"unknown phase {phase!r}")


if __name__ == "__main__":
    main()
