"""Child process of the driver death test of a restore (test_qa_restore_concurrency.py).

Usage: python hf_qa_restore_child.py <root> <phase>

Each phase starts its own Spark on the warehouse under <root>, one after the other.

- phase "die": two feeds are loaded, the source changes, and a second run loads it. Then the
  first restore point is restored, and right after the first of the two tables is back, the
  JVM is killed with SIGKILL and Python leaves with os._exit(17).
- phase "finish": a fresh driver waits until the leases of the dead one expired, runs the
  project (it must be on hold), finishes the restore, undoes it and restores it again.

Every phase writes plain facts to <root>/<phase>.json; the parent test asserts.
"""

from __future__ import annotations

import json
import os
import signal
import sys
import time
from pathlib import Path
from typing import Any

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE), str(HERE.parent), str(HERE.parent / "concurrency")]

from hf_qa_concurrency_child import _spark  # noqa: E402
from hf_qa_helpers import World  # noqa: E402
from hf_qa_restore_support import RestoreProject, change_source  # noqa: E402

LEASE = {"duration_seconds": "60", "skew_allowance_seconds": "0", "poll_seconds": "5"}


def _project(root: Path) -> RestoreProject:
    spark = _spark(root)
    spark.conf.set("spark.databricks.delta.snapshotPartitions", "2")  # small tables
    world = World(spark, tag="restore")
    project = RestoreProject(
        root / "project",
        staging_db=world.staging_db,
        system_name="HFQArestore",
        world=world,
        settings={"LOAD_LEASE": LEASE},
    )
    project.feed("a", "INCREMENTAL_CDC")
    project.feed("b", "SCD_TYPE_2")
    return project


def _write(root: Path, name: str, facts: dict[str, Any]) -> None:
    (root / f"{name}.json").write_text(json.dumps(facts, default=str), encoding="utf-8")


def phase_die(root: Path) -> None:
    from handuflow.restore import manager, table_state

    p = _project(root)
    p.world.create_source("id INT, x STRING", [(1, "a"), (2, "b")])
    facts: dict[str, Any] = {"point": p.loaded(), "first": p.tables()}
    change_source(p.world)
    p.loaded()
    facts["second"] = p.tables()

    def restore_table(*args: Any) -> None:
        table_state.restore_table(*args)
        facts["at_death"] = p.tables()
        _write(root, "die", facts)
        jvm: Any = p.world.spark.sparkContext._jvm
        os.kill(int(jvm.java.lang.ProcessHandle.current().pid()), signal.SIGKILL)
        os._exit(17)

    manager._PARALLEL = 1
    manager.restore_table = restore_table
    p.flow.restore(facts["point"])
    sys.exit(3)


def phase_finish(root: Path) -> None:
    p = _project(root)
    before = json.loads((root / "die.json").read_text(encoding="utf-8"))
    facts: dict[str, Any] = {"found": p.tables()}
    # Refused until the leases of the dead driver expired.
    deadline = time.monotonic() + 240
    while (held := p.flow.run()).error_code == "HF-LOAD-023" and time.monotonic() < deadline:
        time.sleep(5)
    facts["run"] = [held.success, str(held.stage), held.reason]
    facts["after_run"] = p.tables()
    facts["restore"] = p.flow.restore(before["point"]).status
    facts["restored"] = p.tables()
    facts["undo"] = p.flow.undo_restore().status
    facts["undone"] = p.tables()
    facts["events"] = [event.event for event in p.flow.restore_history()]
    p.loaded()
    facts["rows"] = {name: p.rows(name) for name in p.names}
    _write(root, "finish", facts)


if __name__ == "__main__":
    {"die": phase_die, "finish": phase_finish}[sys.argv[2]](Path(sys.argv[1]))
