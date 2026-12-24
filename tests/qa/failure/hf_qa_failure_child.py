"""Child-process side of test_qa_failure_process_death.py (run with ``python -c``).

Each phase runs in its own Python process with its own Spark JVM, warehouse and Derby
metastore under the test's tmp_path; the parent waits for one child's JVM to be gone
before it starts the next (never two JVMs on one Derby directory).

Phases (``python -c "import hf_qa_failure_child as c; c.main()" <phase> <root> [load_type]``):

- ``prepare``: for each load type in ``tags.json`` create a source, do the initial load and commit the
  changes (``Rig.change``). Then (when INCREMENTAL_CDC is one of them) two in-process
  failures of the INCREMENTAL_CDC load:
  its target's ``_delta_log`` folder made read-only (``chattr +i`` as root, write bits removed otherwise) so the MERGE cannot
  commit, and ``SparkSession.stop()`` called from inside the load (step 6 starts on a
  stopped session). Writes ``prepare.json``; the process then exits normally.
- ``kill <load_type>``: run that load with a Spark task of its target write (FULL_LOAD
  overwrite, APPEND_LOAD append, SCD_TYPE_2 MERGE) SIGKILLing the driver process and the
  Spark JVM, then ``os._exit`` of the Python worker: a hard death half way through step 6.
- ``rerun``: in a fresh process, record each target's state as the dead/failed runs left
  it, re-run every load with no fault, check the result with the independent oracle
  (``assert_retry_recovers``) and write ``rerun.json``.
"""

from __future__ import annotations

import json
import os
import sys
import traceback
from pathlib import Path
from typing import Any

KILL_RETURNED_EXIT_CODE = 3
INTERRUPTED_RUN = "qa-interrupted"


def _spark(root: Path) -> Any:
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.master("local[2]")
        .appName("hf-qa-failure-child")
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
    return int(spark.sparkContext._jvm.java.lang.ProcessHandle.current().pid())  # noqa: SLF001


def _tags(root: Path) -> dict[str, str]:
    return json.loads((root / "tags.json").read_text())


def _rig(spark: Any, root: Path, load_type: str, *, hydrate: bool = True) -> Any:
    from hf_qa_failure_faults import Rig
    from hf_qa_helpers import World, snapshot

    rig = Rig(World(spark, tag=_tags(root)[load_type]), load_type)
    if hydrate:
        info = json.loads((root / "prepare.json").read_text())["rigs"][load_type]
        rig.initial_version = info["initial_version"]
        rig.change_versions = {int(k): v for k, v in info["change_versions"].items()}
        rig.initial_rows = snapshot(spark, rig.src, rig.initial_version)
    return rig


def _describe(value: Any) -> dict[str, Any]:
    from hf_qa_failure_faults import chain_text

    from handuflow import HanduflowError

    if not isinstance(value, BaseException):
        return {"raised": False, "returned": repr(value)}
    return {
        "raised": True,
        "type": f"{type(value).__module__}.{type(value).__name__}",
        "is_handuflow_error": isinstance(value, HanduflowError),
        "code": getattr(value, "code", None),
        "chain": chain_text(value)[:3000],
    }


def _state(rig: Any) -> dict[str, Any]:
    state = rig.state()
    return {
        "version": state.version,
        "ops": state.ops,
        "source_version": state.source_version,
        "staging_exists": state.staging_exists,
    }


def prepare(root: Path) -> None:
    from hf_qa_failure_faults import immutable as read_only
    from hf_qa_failure_faults import outcome, table_location

    from handuflow.data_flow_manager.load_strategy.base import LoadStrategy

    spark = _spark(root)
    (root / "jvm_pid_prepare").write_text(str(_jvm_pid(spark)))
    report: dict[str, Any] = {"rigs": {}}
    for load_type in _tags(root):
        rig = _rig(spark, root, load_type, hydrate=False)
        rig.setup()
        version = rig.change()
        report["rigs"][load_type] = {
            "initial_version": rig.initial_version,
            "change_versions": rig.change_versions,
            "version": version,
            "after_initial": _state(rig),
        }
    (root / "prepare.json").write_text(json.dumps(report, default=str))
    if "INCREMENTAL_CDC" not in report["rigs"]:
        print("PREPARE-OK", flush=True)
        spark.stop()
        return

    cdc = _rig(spark, root, "INCREMENTAL_CDC")
    log_dir = table_location(spark, cdc.tgt) / "_delta_log"
    with read_only(log_dir):
        error = outcome(lambda: cdc.load("qa-read-only"))
    report["read_only_log_dir"] = {"error": _describe(error), "after": _state(cdc)}
    (root / "prepare.json").write_text(json.dumps(report, default=str))

    original = LoadStrategy._target_prep

    def stop_then_prep(self: Any) -> Any:
        spark.stop()
        return original(self)

    LoadStrategy._target_prep = stop_then_prep  # type: ignore[method-assign]
    error = outcome(lambda: cdc.load(INTERRUPTED_RUN))
    report["session_stopped"] = {"error": _describe(error)}
    (root / "prepare.json").write_text(json.dumps(report, default=str))
    print("PREPARE-OK", flush=True)


def kill(root: Path, load_type: str) -> None:
    from hf_qa_failure_faults import FAILED_RUN, TaskFault

    from handuflow.data_flow_manager.load_strategy.base import LoadStrategy

    spark = _spark(root)
    jvm_pid = _jvm_pid(spark)
    (root / f"jvm_pid_kill_{load_type}").write_text(str(jvm_pid))
    rig = _rig(spark, root, load_type)
    (root / f"before_kill_{load_type}.json").write_text(json.dumps(_state(rig), default=str))
    fault = TaskFault(root / f"kill_{load_type}.marker")
    original_write = LoadStrategy._write_staging
    original_prep = LoadStrategy._target_prep

    def write(self: Any, frame: Any) -> Any:
        return fault.wrap(original_write(self, frame))

    def prep(self: Any) -> Any:
        fault.arm_kill(jvm_pid, os.getpid())
        sys.stdout.flush()
        return original_prep(self)

    LoadStrategy._write_staging = write  # type: ignore[method-assign]
    LoadStrategy._target_prep = prep  # type: ignore[method-assign]
    result = rig.load(FAILED_RUN)
    print(f"KILL-RETURNED {result!r}", flush=True)
    os._exit(KILL_RETURNED_EXIT_CODE)


def rerun(root: Path) -> None:
    from hf_qa_failure_checks import assert_retry_recovers
    from hf_qa_failure_faults import BUSINESS
    from hf_qa_helpers import assert_same_rows, table_rows

    spark = _spark(root)
    (root / "jvm_pid_rerun").write_text(str(_jvm_pid(spark)))
    prepared = json.loads((root / "prepare.json").read_text())
    report: dict[str, Any] = {}
    for load_type in _tags(root):
        rig = _rig(spark, root, load_type)
        entry: dict[str, Any] = {"before": _state(rig)}
        try:
            rows = table_rows(spark, rig.tgt)
            if load_type == "SCD_TYPE_2":
                rows = [r for r in rows if r["__x_is_current"]]
            assert_same_rows(
                rig.initial_rows, rows, BUSINESS, label="target as the dead run left it"
            )
            entry["target_as_initial"] = "ok"
        except AssertionError as error:
            entry["target_as_initial"] = str(error)
        failed = rig.state()
        try:
            assert_retry_recovers(
                rig, prepared["rigs"][load_type]["version"], failed, f"{load_type} rerun"
            )
            entry["retry"] = "ok"
        except Exception:  # noqa: BLE001 - reported to the parent, which asserts on it
            entry["retry"] = traceback.format_exc()[-4000:]
        entry["after"] = _state(rig)
        report[load_type] = entry
    (root / "rerun.json").write_text(json.dumps(report, default=str))
    print("RERUN-OK", flush=True)
    spark.stop()


def main() -> None:
    phase, root = sys.argv[1], Path(sys.argv[2])
    if phase == "prepare":
        prepare(root)
    elif phase == "kill":
        kill(root, sys.argv[3])
    elif phase == "rerun":
        rerun(root)
    else:
        raise SystemExit(f"unknown phase {phase}")


if __name__ == "__main__":
    main()
