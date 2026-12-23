"""Child process for the APPEND_LOAD hard process-death test.

Run as ``python -c "import hf_qa_append_child as c; c.main(mode, root, tag)"`` with
PYTHONPATH holding src, tests/qa and tests/qa/append. Each child has its own Spark
warehouse and Derby metastore under ``root``; the parent runs the children one after the
other, never two JVMs on the same Derby directory.

- ``crash``: initial load, two insert commits, then an APPEND_LOAD whose
  ``_record_progress`` ends the process with ``os._exit`` (after the target append
  committed, before handuflow.sourceVersion is recorded).
- ``rerun``: inspects the target, runs the same feed again, and writes what it saw plus
  an independent oracle (time-travel snapshots, plain Python) to ``rerun.json``.
"""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path
from typing import Any

SCHEMA = "id INT, name STRING"
BUSINESS = ["id", "name"]
CRASH_EXIT_CODE = 17


def _spark(root: Path) -> Any:
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.master("local[2]")
        .appName("hfqa-append-process-death")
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
        .config("spark.databricks.delta.snapshotPartitions", "2")
        .config("spark.sql.sources.parallelPartitionDiscovery.parallelism", "4")
        .config("spark.ui.enabled", "false")
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()


def _plain(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [
        {k: (v.isoformat() if hasattr(v, "isoformat") else v) for k, v in r.items()} for r in rows
    ]


def main(mode: str, root: str, tag: str) -> None:
    from hf_qa_append_oracle import history, inserted_by_commit, latest, properties
    from hf_qa_helpers import World, table_rows

    from handuflow.data_flow_manager.load_strategy import AppendLoadStrategy

    base_dir = Path(root)
    spark = _spark(base_dir)
    jvm_pid = spark.sparkContext._jvm.java.lang.ProcessHandle.current().pid()
    (base_dir / f"{mode}.jvm_pid").write_text(str(jvm_pid), encoding="utf-8")
    world = World(spark, tag=tag)

    if mode == "crash":
        world.create_source(SCHEMA, [(1, "a"), (2, "b")])
        world.load("APPEND_LOAD", run_id="run-0")
        base = latest(spark, world.src())
        world.insert(SCHEMA, [(3, "c")])
        world.insert(SCHEMA, [(4, "d"), (4, "d")])
        state = {"base": base, "version": latest(spark, world.src())}
        (base_dir / "crash.json").write_text(json.dumps(state), encoding="utf-8")

        def die(self: Any, pinned: Any) -> None:
            sys.stdout.flush()
            sys.stderr.flush()
            os._exit(CRASH_EXIT_CODE)

        AppendLoadStrategy._record_progress = die  # type: ignore[method-assign]
        world.load("APPEND_LOAD", run_id="run-crash")
        raise SystemExit(3)  # not reached: the load must have called _record_progress

    if mode == "rerun":
        state = json.loads((base_dir / "crash.json").read_text(encoding="utf-8"))
        base, version = state["base"], state["version"]
        before_rows = table_rows(spark, world.tgt())
        before_props = properties(spark, world.tgt())
        before_ops = [e["operation"] for e in history(spark, world.tgt())]
        result = world.load("APPEND_LOAD", run_id="run-rerun")
        after_rows = table_rows(spark, world.tgt())
        expected = [
            {**{c: r[c] for c in BUSINESS}, "__x_source_version": base}
            for r in spark.read.format("delta")
            .option("versionAsOf", base)
            .table(world.src())
            .collect()
        ]
        expected += inserted_by_commit(spark, world.src(), base + 1, version, BUSINESS)
        out = {
            "base": base,
            "version": version,
            "before_rows": _plain(before_rows),
            "before_props": before_props,
            "before_ops": before_ops,
            "after_rows": _plain(after_rows),
            "after_props": properties(spark, world.tgt()),
            "after_ops": [e["operation"] for e in history(spark, world.tgt())],
            "expected": _plain(expected),
            "result": {
                "success": result.success,
                "load_mode": result.load_mode,
                "records_inserted": result.records_inserted,
                "records_written": result.records_written,
                "source_version": result.source_version,
            },
        }
        (base_dir / "rerun.json").write_text(json.dumps(out), encoding="utf-8")
        spark.stop()
        return

    raise SystemExit(f"unknown mode {mode!r}")
