"""Child process of the concurrency hard-process-death test (tests/qa/concurrency).

Usage: python hf_qa_concurrency_child.py <root> <phase>

Each phase starts its own Spark (warehouse and Derby metastore under <root>), so phases
run one after another, never at the same time.

Project (one Orchestrator.run()):
    wave 0 (parallel): A  FULL_LOAD        s1 -> t_a
                       B  INCREMENTAL_CDC  s2 -> t_b
    wave 1:            C  FULL_LOAD        t_a -> t_c   depends_on [A]

- phase "die": initial run (all three feeds load), then source changes on s1 and s2,
  then a second run in which feed B waits, right before its target MERGE
  (_load_target), until feed A's load has returned (A committed data, progress and
  maintenance), and then the driver dies: its JVM is killed with SIGKILL and the Python
  process leaves with os._exit(17). Nothing is flushed, stopped or rolled back.
- phase "inspect": a fresh driver on the same warehouse records what survived, then runs
  the project again (recovery) and records the result.

Every phase writes plain rows and facts to <root>/<phase>.json. The expected values are
computed by the parent test from those rows (source snapshots read by time travel).
"""

from __future__ import annotations

import json
import os
import random
import signal
import sys
import threading
from pathlib import Path
from typing import Any

BUSINESS = ["id", "name", "amount"]
KEEP = [*BUSINESS, "__x_run_id", "__x_source_version"]


def _spark(root: Path) -> Any:
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.master("local[2]")
        .appName("hfqa-concurrency-child")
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
        .config("spark.sql.sources.parallelPartitionDiscovery.parallelism", "2")
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()


def _die(spark: Any, code: int) -> None:
    jvm_pid = int(spark.sparkContext._jvm.java.lang.ProcessHandle.current().pid())
    os.kill(jvm_pid, signal.SIGKILL)
    os._exit(code)


def _write(root: Path, name: str, payload: dict[str, Any]) -> None:
    (root / f"{name}.json").write_text(
        json.dumps(payload, indent=1, sort_keys=True, default=str), encoding="utf-8"
    )


def _rows(spark: Any, table: str, version: int | None = None) -> list[dict[str, Any]]:
    from hf_qa_helpers import snapshot

    return [{c: row.get(c) for c in KEEP if c in row} for row in snapshot(spark, table, version)]


def _facts(spark: Any, tables: dict[str, str]) -> dict[str, Any]:
    from hf_qa_concurrency_harness import history, table_exists
    from hf_qa_helpers import latest_version, table_property

    facts: dict[str, Any] = {}
    for name, table in tables.items():
        if not table_exists(spark, table):
            facts[name] = None
            continue
        facts[name] = {
            "rows": _rows(spark, table),
            "history": history(spark, table),
            "latest": latest_version(spark, table),
            "sourceVersion": table_property(spark, table, "handuflow.sourceVersion"),
        }
    return facts


def _project(world: Any, root: Path) -> Any:
    from hf_qa_concurrency_harness import BUSINESS_SCHEMA
    from hf_qa_helpers import Project, feed_yaml

    s, t = world.source_db, world.target_db
    project = Project(root / "project", staging_db=world.staging_db, system_name="HFQAdeath")
    project.add_feed("a.yml", feed_yaml("A", "FULL_LOAD", (s, "s1"), (t, "t_a")))
    project.add_feed("b.yml", feed_yaml("B", "INCREMENTAL_CDC", (s, "s2"), (t, "t_b")))
    project.add_feed(
        "c.yml",
        feed_yaml(
            "C",
            "FULL_LOAD",
            (t, "t_a"),
            (t, "t_c"),
            depends_on=["A"],
            enforce_schema=BUSINESS_SCHEMA,
        ),
    )
    return project


def _tables(world: Any) -> dict[str, str]:
    return {
        "s1": world.src("s1"),
        "s2": world.src("s2"),
        "t_a": world.tgt("t_a"),
        "t_b": world.tgt("t_b"),
        "t_c": world.tgt("t_c"),
    }


def phase_die(root: Path) -> None:
    from hf_qa_concurrency_harness import Source, run_project
    from hf_qa_helpers import World, latest_data_version, latest_version

    from handuflow.data_flow_manager.load_strategy.full_load import FullLoadStrategy
    from handuflow.data_flow_manager.load_strategy.incremental_cdc import IncrementalCDCStrategy

    spark = _spark(root)
    world = World(spark, tag="death")
    rng = random.Random(1717)
    sources = {"s1": Source(world, "s1", rng).create(), "s2": Source(world, "s2", rng).create()}
    project = _project(world, root)
    first = run_project(spark, project)
    assert first.success, (first.result, repr(first.error))
    after_first = _facts(spark, _tables(world))
    versions_first = {n: s.version() for n, s in sources.items()}
    for source in sources.values():
        source.mutate()
    versions_second = {n: s.version() for n, s in sources.items()}
    payload = {
        "tag": world.tag,
        "versions_first": versions_first,
        "versions_second": versions_second,
        "source_rows": {
            f"{n}@{v}": _rows(spark, world.src(n), v)
            for n in sources
            for v in (versions_first[n], versions_second[n])
        },
        "after_first": after_first,
        "first_run_id": first.result.run_id,
        "t_a_version_after_first": latest_data_version(spark, world.tgt("t_a")),
    }
    _write(root, "die", payload)

    a_done = threading.Event()
    original_execute = FullLoadStrategy.execute
    original_load_target = IncrementalCDCStrategy._load_target

    def execute(self: Any) -> Any:
        result = original_execute(self)
        if self.load_manifest.feed_meta.unique_identifier == "A":
            a_done.set()
        return result

    def load_target(self: Any, staged: Any, context: Any) -> Any:
        if not a_done.wait(300):
            raise TimeoutError("feed A never finished")
        payload["died_in"] = "B._load_target, before the MERGE, after A returned"
        payload["t_a_version_at_death"] = latest_version(spark, world.tgt("t_a"))
        _write(root, "die", payload)
        _die(spark, 17)
        return original_load_target(self, staged, context)

    FullLoadStrategy.execute = execute  # type: ignore[method-assign]
    IncrementalCDCStrategy._load_target = load_target  # type: ignore[method-assign]
    run_project(spark, project)
    payload["died_in"] = "never: the second run finished"
    _write(root, "die", payload)
    os._exit(3)


def phase_inspect(root: Path) -> None:
    from hf_qa_concurrency_harness import run_project
    from hf_qa_helpers import World

    from handuflow import break_target_lease

    spark = _spark(root)
    world = World(spark, tag="death")
    survived = _facts(spark, _tables(world))
    staging = [r["tableName"] for r in spark.sql(f"SHOW TABLES IN {world.staging_db}").collect()]
    project = _project(world, root)
    # The dead run still holds the leases of its targets (15 minutes by default): a new run
    # is refused until they expire or an operator breaks them, as done here.
    refused = run_project(spark, project)
    refused_facts = _facts(spark, _tables(world))
    for name in ("t_a", "t_b", "t_c"):
        break_target_lease(spark, world.tgt(name), "the driver of the QA run was killed")
    recovery = run_project(spark, project)
    _write(
        root,
        "inspect",
        {
            "survived": survived,
            "staging_tables_after_death": staging,
            "refused": {
                "success": getattr(refused.result, "success", None),
                "error_code": getattr(refused.result, "error_code", None),
                "changed": refused_facts != survived,
            },
            "recovery": {
                "success": recovery.success,
                "error": repr(recovery.error),
                "run_id": getattr(recovery.result, "run_id", None),
            },
            "after_recovery": _facts(spark, _tables(world)),
        },
    )
    spark.stop()


if __name__ == "__main__":
    sys.setrecursionlimit(10000)
    root_dir, phase = Path(sys.argv[1]), sys.argv[2]
    {"die": phase_die, "inspect": phase_inspect}[phase](root_dir)
