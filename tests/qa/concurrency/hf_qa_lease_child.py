"""Child process of the lease takeover test (test_qa_overlapping_runs.py).

Usage: python hf_qa_lease_child.py <root> <phase>

Each phase starts its own Spark (warehouse and Derby metastore under <root>), so the
phases run one after another, never at the same time.

- phase "hold": a first APPEND_LOAD run (V0), then the source gains rows (V1), then a
  second run takes the lease and writes its staging table, and the driver dies: the
  JVM is killed with SIGKILL and Python leaves with os._exit(17). Nothing is released.
- phase "takeover": a fresh driver. If the dead holder's lease is still valid for a
  while, one run is attempted at once (it must be refused). Then the child waits until
  the lease expired (by ``lease_status``) and runs the project again.

Every phase writes plain facts to <root>/<phase>.json; the parent test asserts.
"""

from __future__ import annotations

import json
import sys
import time
from pathlib import Path
from typing import Any

from hf_qa_concurrency_child import _die, _spark, _write

LEASE = {"duration_seconds": "60", "skew_allowance_seconds": "0", "poll_seconds": "5"}
KEEP = ["id", "name", "amount", "__x_run_id", "__x_source_version"]


def _project(world: Any, root: Path) -> Any:
    from hf_qa_lease_support import LeaseProject, lease_feed

    project = LeaseProject(
        root / "project", staging_db=world.staging_db, system_name="HFQAlease", lease=LEASE
    )
    project.add_feed("feed.yml", lease_feed(world.source_db, world.target_db, "APPEND_LOAD"))
    return project


def _rows(spark: Any, table: str, version: int | None = None) -> list[dict[str, Any]]:
    from hf_qa_helpers import snapshot

    return [{c: row.get(c) for c in KEEP if c in row} for row in snapshot(spark, table, version)]


def _target(spark: Any, world: Any) -> Any:
    from hf_qa_lease_support import state

    return json.loads(json.dumps(state(spark, world.tgt("t")), default=str))


def phase_hold(root: Path) -> None:
    import random

    from hf_qa_concurrency_harness import Source, run_project
    from hf_qa_helpers import World

    import handuflow
    from handuflow.data_flow_manager.load_strategy.base import LoadStrategy

    spark = _spark(root)
    world = World(spark, tag="lease")
    source = Source(world, "s", random.Random(7), append_only=True).create(rows=6)
    project = _project(world, root)
    first = run_project(spark, project)
    assert first.success, (first.result, repr(first.error))
    v0 = source.version()
    source.insert(5)
    payload: dict[str, Any] = {"tag": world.tag, "v0": v0, "v1": source.version()}
    _write(root, "hold", payload)

    original = LoadStrategy._write_staging

    def write_staging(self: Any, frame: Any) -> Any:
        staged = original(self, frame)
        payload["dead_run_id"] = self.configuration_context.run_id
        payload["status_at_death"] = handuflow.lease_status(spark, world.tgt("t"))
        _write(root, "hold", payload)
        _die(spark, 17)
        return staged

    LoadStrategy._write_staging = write_staging
    outcome = run_project(spark, project)
    payload["dead_run_id"] = None
    payload["never_died"] = repr(outcome.error or outcome.result)
    _write(root, "hold", payload)
    sys.exit(3)


def phase_takeover(root: Path) -> None:
    from hf_qa_concurrency_harness import run_project
    from hf_qa_helpers import World, table_property
    from hf_qa_lease_support import codes, lease_commits

    import handuflow

    spark = _spark(root)
    held = json.loads((root / "hold.json").read_text(encoding="utf-8"))
    world = World(spark, tag="lease")
    target = world.tgt("t")
    project = _project(world, root)
    status = handuflow.lease_status(spark, target)
    early: dict[str, Any] = {"status": status, "attempted": False}
    if status.get("held") and (status.get("expires_in_seconds") or 0) > 20:
        before = _target(spark, world)
        refused = run_project(spark, project)
        early.update(
            attempted=True,
            success=refused.success,
            codes=sorted(codes(refused)),
            text=repr(refused.error or refused.result),
            target_before=before,
            target_after=_target(spark, world),
        )
    deadline = time.monotonic() + 240
    while time.monotonic() < deadline:
        status = handuflow.lease_status(spark, target)
        if (status.get("expires_in_seconds") or 0) < -2:
            break
        time.sleep(3)
    taken = run_project(spark, project)
    _write(
        root,
        "takeover",
        {
            "early": early,
            "status_before_takeover": status,
            "takeover": {
                "success": taken.success,
                "codes": sorted(codes(taken)),
                "text": repr(taken.error or taken.result),
            },
            "lease_records": [c.lease for c in lease_commits(spark, target)],
            "target_rows": _rows(spark, target),
            "source_v1": _rows(spark, world.src("s"), held["v1"]),
            "source_version_property": table_property(spark, target, "handuflow.sourceVersion"),
        },
    )
    spark.stop()


if __name__ == "__main__":
    sys.setrecursionlimit(10000)
    root_dir, phase = Path(sys.argv[1]), sys.argv[2]
    {"hold": phase_hold, "takeover": phase_takeover}[phase](root_dir)
