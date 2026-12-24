"""Reproducible performance benchmark of the four load types (enterprise QA, Phase 7).

Not a pytest module (it is not collected). Run from the repository root:

    python tests/qa/perf/run_benchmark.py --rows 1000 100000 1000000 \
        --out artifacts/enterprise-qa/evidence/performance

Every (tier, load type) runs in a fresh child process with its own JVM, warehouse and
Derby metastore, so memory figures are not polluted by earlier runs. Per child:

1. build a synthetic source of N rows (fixed formulas, no randomness) with the change
   feed on; this setup is not timed;
2. run 1: initial load through Orchestrator.run() (validation, PRE_LOAD, load, POST_LOAD);
3. apply three source commits (1% updates, 0.5% inserts, 0.5% deletes);
4. run 2: incremental load;
5. run 3: no source change (UNCHANGED);
6. after runs 1 and 2, check the target against an independent Spark SQL oracle
   (EXCEPT ALL both ways on the business columns; SCD2 current rows; APPEND multiset).

Measured per run: wall time, rows/s, JVM CPU seconds (/proc), JVM peak RSS (VmHWM),
Python peak RSS, Spark jobs / stages / tasks, shuffle read/write bytes, executor run time
and GC time (Spark REST API of this application), target Delta commits added, and time
inside the handu-flow steps (staging write, target load, progress recording, maintenance,
validation, data quality).
"""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import platform
import resource
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path
from typing import Any

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[2]
LOAD_TYPES = ["FULL_LOAD", "APPEND_LOAD", "INCREMENTAL_CDC", "SCD_TYPE_2"]
BUSINESS = ["id", "region", "name", "amount", "category", "updated_at", "active"]


# ------------------------------------------------------------------------------ parent


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--rows", type=int, nargs="+", default=[1000, 100000, 1000000])
    parser.add_argument("--load-types", nargs="+", default=LOAD_TYPES)
    parser.add_argument("--out", default=str(REPO / "artifacts/enterprise-qa/evidence/performance"))
    parser.add_argument("--master", default="local[4]")
    parser.add_argument("--driver-memory", default="8g")
    parser.add_argument("--shuffle-partitions", type=int, default=16)
    parser.add_argument("--timeout", type=int, default=3600, help="seconds per child")
    parser.add_argument("--child", action="store_true")
    parser.add_argument("--load-type")
    parser.add_argument("--work")
    args = parser.parse_args()
    if args.child:
        args.rows = args.rows[0]
        return child(args)

    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    results_file = out / "benchmark_results.jsonl"
    env_info = environment(args)
    (out / "benchmark_environment.json").write_text(json.dumps(env_info, indent=2))
    failed: list[str] = []
    for rows in args.rows:
        for load_type in args.load_types:
            work = Path(tempfile.mkdtemp(prefix=f"hfbench_{load_type}_{rows}_"))
            started = time.time()
            cmd = [
                sys.executable,
                str(Path(__file__).resolve()),
                "--child",
                "--rows",
                str(rows),
                "--load-type",
                load_type,
                "--work",
                str(work),
                "--master",
                args.master,
                "--driver-memory",
                args.driver_memory,
                "--shuffle-partitions",
                str(args.shuffle_partitions),
            ]
            log_path = out / f"child_{load_type}_{rows}.log"
            with open(log_path, "w") as log:
                try:
                    proc = subprocess.run(
                        cmd, stdout=log, stderr=subprocess.STDOUT, timeout=args.timeout, cwd=REPO
                    )
                    code: int | str = proc.returncode
                except subprocess.TimeoutExpired:
                    code = "timeout"
            result_path = work / "result.json"
            if result_path.exists():
                record = json.loads(result_path.read_text())
            else:
                record = {"rows": rows, "load_type": load_type, "error": f"no result (exit {code})"}
            record["exit_code"] = code
            record["child_wall_s"] = round(time.time() - started, 2)
            record["work_dir_bytes"] = dir_size(work)
            with open(results_file, "a") as handle:
                handle.write(json.dumps(record) + "\n")
            print(json.dumps(summary_line(record)), flush=True)
            if not passed(record):
                failed.append(f"{load_type} {rows}")
            shutil.rmtree(work, ignore_errors=True)
    if failed:
        print(f"FAILED (a run or its data check): {', '.join(failed)}", flush=True)
    return 1 if failed else 0


def passed(record: dict[str, Any]) -> bool:
    """All three runs succeeded and both data checks found no difference."""

    runs = record.get("runs", [])
    checks = [run["oracle"]["ok"] for run in runs if "oracle" in run]
    return (
        record.get("exit_code") == 0
        and len(runs) == 3
        and all(run.get("success") for run in runs)
        and checks == [True, True]
    )


def summary_line(record: dict[str, Any]) -> dict[str, Any]:
    line = {
        "rows": record.get("rows"),
        "load_type": record.get("load_type"),
        "exit": record.get("exit_code"),
    }
    for run in record.get("runs", []):
        line[run["name"]] = {
            "wall_s": run["wall_s"],
            "rows_per_s": run.get("rows_per_s"),
            "success": run.get("success"),
            "oracle": run.get("oracle", {}).get("ok"),
        }
    if "error" in record:
        line["error"] = record["error"][:300]
    return line


def environment(args: argparse.Namespace) -> dict[str, Any]:
    import importlib.metadata as md

    java = subprocess.run(["java", "-version"], capture_output=True, text=True).stderr
    with open("/proc/meminfo") as handle:
        mem = handle.readline().strip()
    return {
        "python": sys.version,
        "platform": platform.platform(),
        "cpus": os.cpu_count(),
        "memory": mem,
        "java": [line for line in java.splitlines() if "JAVA_OPTIONS" not in line],
        "pyspark": md.version("pyspark"),
        "delta-spark": md.version("delta-spark"),
        "git_commit": subprocess.run(
            ["git", "rev-parse", "HEAD"], capture_output=True, text=True, cwd=REPO
        ).stdout.strip(),
        "settings": {
            "master": args.master,
            "driver_memory": args.driver_memory,
            "shuffle_partitions": args.shuffle_partitions,
        },
    }


def dir_size(path: Path) -> int:
    total = 0
    for root, _, files in os.walk(path):
        for name in files:
            with contextlib.suppress(OSError):
                total += os.path.getsize(os.path.join(root, name))
    return total


# ------------------------------------------------------------------------------ child


class StepTimer:
    """Wall time spent inside named handu-flow methods (patched on the classes)."""

    def __init__(self) -> None:
        self.totals: dict[str, float] = {}

    def wrap(self, owner: Any, name: str, label: str) -> None:
        original = getattr(owner, name)
        timer = self

        def timed(*a: Any, **k: Any) -> Any:
            start = time.perf_counter()
            try:
                return original(*a, **k)
            finally:
                timer.totals[label] = timer.totals.get(label, 0.0) + time.perf_counter() - start

        setattr(owner, name, timed)

    def take(self) -> dict[str, float]:
        totals, self.totals = self.totals, {}
        return {k: round(v, 3) for k, v in totals.items()}


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def child(args: argparse.Namespace) -> int:
    sys.path.insert(0, str(REPO / "src"))
    sys.path.insert(0, str(REPO / "tests" / "qa"))
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    work = Path(args.work)
    ui_port = free_port()
    builder = (
        SparkSession.builder.master(args.master)
        .appName(f"hf-bench-{args.load_type}-{args.rows}")
        .enableHiveSupport()
        .config("spark.driver.memory", args.driver_memory)
        .config("spark.sql.shuffle.partitions", str(args.shuffle_partitions))
        .config("spark.ui.port", str(ui_port))
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        .config("spark.sql.warehouse.dir", (work / "warehouse").as_uri())
        .config(
            "javax.jdo.option.ConnectionURL",
            f"jdbc:derby:;databaseName={work / 'metastore_db'};create=true",
        )
        .config("derby.system.home", str(work))
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    record: dict[str, Any] = {"rows": args.rows, "load_type": args.load_type, "runs": []}
    try:
        record.update(bench(spark, args, work))
    except Exception as error:  # noqa: BLE001 - reported in the result file, never hidden
        import traceback

        record["error"] = f"{type(error).__name__}: {error}\n{traceback.format_exc()}"
    finally:
        (work / "result.json").write_text(json.dumps(record, default=str))
        spark.stop()
    return 0


def bench(spark: Any, args: argparse.Namespace, work: Path) -> dict[str, Any]:
    from hf_qa_helpers import Project, feed_yaml

    from handuflow.data_flow_manager.load_strategy.base import LoadStrategy
    from handuflow.data_flow_manager.load_strategy.incremental import IncrementalLoadStrategy
    from handuflow.data_quality import DataQualityManager
    from handuflow.platform.validation import ValidationRunner

    timer = StepTimer()
    timer.wrap(LoadStrategy, "_write_staging", "staging_write")
    timer.wrap(LoadStrategy, "_maintain", "maintenance")
    timer.wrap(LoadStrategy, "_set_table_properties", "progress_properties")
    timer.wrap(IncrementalLoadStrategy, "_create_target", "target_create")
    timer.wrap(ValidationRunner, "run", "validation")
    timer.wrap(DataQualityManager, "run", "data_quality")
    for cls in _strategy_classes():
        if "_load_target" in cls.__dict__:
            timer.wrap(cls, "_load_target", "target_load")

    load_type = args.load_type
    rows = args.rows
    src_db, tgt_db, stg_db = "bench_src", "bench_tgt", "bench_stg"
    for db in (src_db, tgt_db, stg_db):
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {db}")
    source = f"{src_db}.src"
    target = f"{tgt_db}.tgt"

    setup_start = time.perf_counter()
    spark.sql(
        f"CREATE TABLE {source} (id BIGINT, region STRING, name STRING, amount DECIMAL(18,2), "
        "category INT, updated_at TIMESTAMP, active BOOLEAN) USING DELTA "
        "TBLPROPERTIES (delta.enableChangeDataFeed = true)"
    )
    spark.sql(f"INSERT INTO {source} {generator_sql(0, rows, 'v1')}")
    setup_s = time.perf_counter() - setup_start

    project = Project(work / "project", staging_db=stg_db)
    project.add_feed(
        "bench.yml",
        feed_yaml(
            "bench",
            load_type,
            (src_db, "src"),
            (tgt_db, "tgt"),
            checks=[
                {
                    "check_group_identifier": "bench_post",
                    "description": "no NULL keys",
                    "run_type": "POST_LOAD",
                    "column": "id",
                    "checks": [{"name": "null_check"}],
                }
            ],
        ),
    )

    runs: list[dict[str, Any]] = []
    runs.append(measured_run(spark, project, timer, target, "run1_initial", rows))
    runs[-1]["oracle"] = oracle(spark, load_type, source, target, phase="initial", rows=rows)

    change_start = time.perf_counter()
    updates = max(1, rows // 100)
    inserts = max(1, rows // 200)
    deletes = max(1, rows // 200)
    spark.sql(
        f"UPDATE {source} SET amount = amount + 1, name = concat(name, '_u'), "
        f"updated_at = updated_at + INTERVAL 1 DAY WHERE id < {updates}"
    )
    spark.sql(f"INSERT INTO {source} {generator_sql(rows, rows + inserts, 'v2')}")
    spark.sql(f"DELETE FROM {source} WHERE id >= {rows - deletes} AND id < {rows}")
    changes_s = time.perf_counter() - change_start
    changed_rows = updates + inserts + deletes
    runs.append(measured_run(spark, project, timer, target, "run2_incremental", changed_rows))
    runs[-1]["oracle"] = oracle(spark, load_type, source, target, phase="incremental", rows=rows)
    runs.append(measured_run(spark, project, timer, target, "run3_unchanged", 0))

    return {
        "setup_source_s": round(setup_s, 2),
        "apply_changes_s": round(changes_s, 2),
        "changes": {"updates": updates, "inserts": inserts, "deletes": deletes},
        "runs": runs,
        "target_rows_final": spark.table(target).count(),
        "target_history": [
            (int(r["version"]), r["operation"])
            for r in spark.sql(f"DESCRIBE HISTORY {target}")
            .select("version", "operation")
            .collect()
        ],
    }


def _strategy_classes() -> list[Any]:
    from handuflow.data_flow_manager.load_strategy import STRATEGIES

    return list(STRATEGIES.values())


def generator_sql(start: int, end: int, tag: str) -> str:
    # Deterministic columns: low-cardinality region/category, decimal amounts, timestamps.
    return (
        "SELECT id, "
        "element_at(array('emea','amer','apac','latam'), cast(id % 4 as int) + 1) AS region, "
        f"concat('name_', id, '_{tag}') AS name, "
        "cast((id % 100000) * 1.25 as decimal(18,2)) AS amount, "
        "cast(id % 100 as int) AS category, "
        "timestamp_seconds(1700000000 + id) AS updated_at, "
        "(id % 3 = 0) AS active "
        f"FROM range({start}, {end})"
    )


def jvm_pid(spark: Any) -> int:
    return int(spark.sparkContext._jvm.java.lang.ProcessHandle.current().pid())


def jvm_cpu_seconds(pid: int) -> float:
    with open(f"/proc/{pid}/stat") as handle:
        fields = handle.read().rsplit(")", 1)[1].split()
    ticks = os.sysconf("SC_CLK_TCK")
    return (int(fields[11]) + int(fields[12])) / ticks


def jvm_peak_rss_mb(pid: int) -> float:
    with open(f"/proc/{pid}/status") as handle:
        for line in handle:
            if line.startswith("VmHWM:"):
                return int(line.split()[1]) / 1024
    return -1.0


def rest(spark: Any, path: str) -> Any:
    base = spark.sparkContext.uiWebUrl
    app = spark.sparkContext.applicationId
    with urllib.request.urlopen(f"{base}/api/v1/applications/{app}/{path}", timeout=30) as resp:
        return json.loads(resp.read())


def spark_counters(spark: Any) -> dict[str, int]:
    jobs = rest(spark, "jobs")
    stages = rest(spark, "stages?status=complete")
    return {
        "jobs": len(jobs),
        "stages": len(stages),
        "tasks": sum(int(s.get("numCompleteTasks", 0)) for s in stages),
        "shuffle_read_bytes": sum(int(s.get("shuffleReadBytes", 0)) for s in stages),
        "shuffle_write_bytes": sum(int(s.get("shuffleWriteBytes", 0)) for s in stages),
        "executor_run_ms": sum(int(s.get("executorRunTime", 0)) for s in stages),
        "jvm_gc_ms": sum(int(s.get("jvmGcTime", 0)) for s in stages),
        "input_bytes": sum(int(s.get("inputBytes", 0)) for s in stages),
        "output_bytes": sum(int(s.get("outputBytes", 0)) for s in stages),
    }


def delta_commits(spark: Any, table: str) -> int:
    try:
        return int(spark.sql(f"DESCRIBE HISTORY {table}").count())
    except Exception:  # noqa: BLE001 - the target does not exist yet
        return 0


def measured_run(
    spark: Any, project: Any, timer: StepTimer, target: str, name: str, rows: int
) -> dict[str, Any]:
    pid = jvm_pid(spark)
    time.sleep(1)  # let the REST store settle so counters before/after are comparable
    before = spark_counters(spark)
    commits_before = delta_commits(spark, target)
    cpu_before = jvm_cpu_seconds(pid)
    timer.take()
    start = time.perf_counter()
    result = project.run(spark)
    wall = time.perf_counter() - start
    cpu = jvm_cpu_seconds(pid) - cpu_before
    steps = timer.take()
    time.sleep(2)
    after = spark_counters(spark)
    return {
        "name": name,
        "success": bool(result.success),
        "stage": str(result.stage),
        "reason": result.reason,
        "wall_s": round(wall, 2),
        "rows": rows,
        "rows_per_s": round(rows / wall, 1) if rows and wall else None,
        "jvm_cpu_s": round(cpu, 2),
        "cpu_utilisation_of_all_cores": round(cpu / wall / (os.cpu_count() or 1), 3)
        if wall
        else None,
        "jvm_peak_rss_mb_so_far": round(jvm_peak_rss_mb(pid), 1),
        "python_peak_rss_mb_so_far": round(
            resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, 1
        ),
        "spark": {k: after[k] - before[k] for k in after},
        "target_commits_added": delta_commits(spark, target) - commits_before,
        "steps_s": steps,
        "framework_overhead_s": round(
            wall - sum(v for k, v in steps.items() if k != "validation"), 2
        ),
    }


def oracle(
    spark: Any, load_type: str, source: str, target: str, *, phase: str, rows: int
) -> dict[str, Any]:
    """Independent Spark SQL comparison of the target with the source (no handu-flow code)."""
    cols = ", ".join(BUSINESS)
    if load_type in ("FULL_LOAD", "INCREMENTAL_CDC"):
        tgt_sql = f"SELECT {cols} FROM {target}"
    elif load_type == "SCD_TYPE_2":
        tgt_sql = f"SELECT {cols} FROM {target} WHERE __x_is_current"
    else:
        tgt_sql = None
    if tgt_sql is not None:
        src_sql = f"SELECT {cols} FROM {source}"
        missing = spark.sql(f"{src_sql} EXCEPT ALL {tgt_sql}").count()
        extra = spark.sql(f"{tgt_sql} EXCEPT ALL {src_sql}").count()
        result: dict[str, Any] = {
            "missing": missing,
            "unexpected": extra,
            "ok": missing == 0 and extra == 0,
        }
        if load_type == "SCD_TYPE_2":
            dup = spark.sql(
                f"SELECT id FROM {target} WHERE __x_is_current GROUP BY id HAVING count(*) > 1"
            ).count()
            result["duplicate_current_keys"] = dup
            result["ok"] = result["ok"] and dup == 0
        return result
    # APPEND_LOAD: after the initial load the target holds the source rows; after the
    # incremental load it also holds the inserted rows (docs: inserts are appended).
    initial = generator_sql(0, rows, "v1")
    if phase == "initial":
        expected_sql = f"SELECT {cols} FROM ({initial})"
    else:
        inserts = max(1, rows // 200)
        expected_sql = (
            f"SELECT {cols} FROM ({initial}) UNION ALL "
            f"SELECT {cols} FROM ({generator_sql(rows, rows + inserts, 'v2')})"
        )
    actual_sql = f"SELECT {cols} FROM {target}"
    # Brackets: UNION ALL and EXCEPT ALL have the same precedence, read left to right.
    missing = spark.sql(f"({expected_sql}) EXCEPT ALL ({actual_sql})").count()
    extra = spark.sql(f"({actual_sql}) EXCEPT ALL ({expected_sql})").count()
    return {
        "missing": missing,
        "unexpected": extra,
        "ok": missing == 0 and extra == 0,
        "note": "expected = initial rows + inserted rows (updates/deletes per docs checked by tests/qa/append)",
    }


if __name__ == "__main__":
    raise SystemExit(main())
