"""Child-process side of test_qa_cdc_process_death.py (run with ``python -c``).

Each phase runs in its own Python process with its own Spark JVM, using a warehouse
and a Derby metastore under the test's tmp_path. The parent never runs two of these
at once on one Derby directory.

Phases:
- ``crash``: create the source, do the initial load, change the source, then run a load
  whose ``_record_progress`` kills the Spark JVM (SIGKILL) and the Python process
  (``os._exit``): a hard death right after the MERGE commit, before step 7.
- ``rerun``: re-run the load in a fresh process; check it with the oracle; then commit
  more changes and load again; write a JSON report.
"""

from __future__ import annotations

import json
import os
import signal
import sys
from pathlib import Path
from typing import Any

SCHEMA = "id INT, name STRING, qty INT"
ROWS = [(i, f"n{i}", i * 10) for i in range(1, 13)]
CRASH_EXIT_CODE = 17


def _spark(root: Path) -> Any:
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.master("local[2]")
        .appName("hf-qa-cdc-child")
        .enableHiveSupport()
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        .config("spark.sql.warehouse.dir", (root / "warehouse").as_uri())
        .config(
            "javax.jdo.option.ConnectionURL",
            f"jdbc:derby:;databaseName={root / 'metastore_db'};create=true",
        )
        .config("derby.system.home", str(root))
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.databricks.delta.snapshotPartitions", "2")
        .config("spark.sql.sources.parallelPartitionDiscovery.parallelism", "2")
        .config("spark.ui.enabled", "false")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def _jvm_pid(spark: Any) -> int:
    return int(spark.sparkContext._jvm.java.lang.ProcessHandle.current().pid())


def crash(root: Path, tag: str) -> None:
    from hf_qa_helpers import World

    from handuflow.data_flow_manager.load_strategy.incremental import IncrementalLoadStrategy

    spark = _spark(root)
    jvm_pid = _jvm_pid(spark)
    (root / "jvm_pid_crash").write_text(str(jvm_pid))
    world = World(spark, tag=tag)
    world.create_source(SCHEMA, ROWS)
    world.load("INCREMENTAL_CDC", run_id="child-run-1")
    last = int(spark.sql(f"DESCRIBE HISTORY {world.src()}").selectExpr("max(version)").first()[0])
    src = world.src()
    world.sql(f"UPDATE {src} SET name = 'X' WHERE id IN (1, 2)")
    world.sql(f"DELETE FROM {src} WHERE id = 3")
    world.sql(f"UPDATE {src} SET id = 40 WHERE id = 4")
    world.insert(SCHEMA, [(20, "n20", 200)])
    (root / "crash_state.json").write_text(json.dumps({"last": last}))

    def die(self: Any, pinned: Any) -> None:
        sys.stdout.flush()
        os.kill(jvm_pid, signal.SIGKILL)
        os._exit(CRASH_EXIT_CODE)

    IncrementalLoadStrategy._record_progress = die  # type: ignore[method-assign]
    world.load("INCREMENTAL_CDC", run_id="child-run-2")
    raise SystemExit("the load returned although _record_progress kills the process")


def rerun(root: Path, tag: str) -> None:
    from hf_qa_cdc_oracle import CdcChecker, properties
    from hf_qa_helpers import World

    spark = _spark(root)
    (root / "jvm_pid_rerun").write_text(str(_jvm_pid(spark)))
    world = World(spark, tag=tag)
    checker = CdcChecker(world)
    checker.runs = 2
    report: dict[str, Any] = {
        "property_before": properties(spark, checker.tgt).get("handuflow.sourceVersion"),
        "ops_before": [op for _, op in _history(spark, checker.tgt)],
        "target_before": checker.target_rows(["id", "name", "qty"]),
        "source_at_v": checker.source_rows(columns=["id", "name", "qty"]),
    }
    first = checker.load(expect_mode="INCREMENTAL")
    report["rerun"] = [first.records_inserted, first.records_updated, first.records_deleted]
    src = checker.src
    world.sql(f"UPDATE {src} SET name = 'n1' WHERE id = 1")
    world.insert(SCHEMA, [(3, "n3", 30)])
    world.sql(f"DELETE FROM {src} WHERE id = 20")
    second = checker.load(expect_mode="INCREMENTAL")
    report["second"] = [second.records_inserted, second.records_updated, second.records_deleted]
    report["target_after"] = checker.target_rows(["id", "name", "qty"])
    report["source_after"] = checker.source_rows(columns=["id", "name", "qty"])
    (root / "rerun_report.json").write_text(json.dumps(report, default=str))
    print("RERUN-OK", flush=True)
    spark.stop()


def _history(spark: Any, table: str) -> list[tuple[int, str]]:
    rows = spark.sql(f"DESCRIBE HISTORY {table}").select("version", "operation").collect()
    return sorted((int(r["version"]), str(r["operation"])) for r in rows)


def main() -> None:
    phase, root, tag = sys.argv[1], Path(sys.argv[2]), sys.argv[3]
    {"crash": crash, "rerun": rerun}[phase](root, tag)


if __name__ == "__main__":
    main()
