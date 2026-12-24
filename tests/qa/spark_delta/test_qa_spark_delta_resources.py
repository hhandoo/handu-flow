"""C51: work per load. Measured with Spark job groups (statusTracker), a spy on
DeltaTable.history and an accumulator-counting UDF on the change-feed scan.
Measurements are written to artifacts/enterprise-qa/evidence/spark_delta/.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
from delta.tables import DeltaTable
from hf_qa_helpers import World, assert_same_rows, latest_version, snapshot, table_rows
from hf_qa_spark_delta_helpers import count_jobs
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType

from handuflow.data_flow_manager.load_strategy.incremental import IncrementalLoadStrategy

SCHEMA = "id INT, region STRING, v STRING"
BUSINESS = ["id", "region", "v"]
EVIDENCE = Path(__file__).resolve().parents[3] / "artifacts/enterprise-qa/evidence/spark_delta"


def _record(name: str, payload: dict[str, Any]) -> None:
    EVIDENCE.mkdir(parents=True, exist_ok=True)
    path = EVIDENCE / "c51_measurements.json"
    data = json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}
    data[name] = payload
    path.write_text(json.dumps(data, indent=2, sort_keys=True), encoding="utf-8")


def _source_with_history(world: World, commits: int) -> None:
    world.create_source(SCHEMA, [(0, "a", "seed")])
    for i in range(1, commits):
        world.sql(f"UPDATE {world.src()} SET v = 'seed{i}' WHERE id = 0")


def test_incremental_load_reads_only_the_history_of_its_range(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Invariant, not stated in docs: the work of an incremental load is bounded by its
    change range L+1 ... V (docs/load-types.md step 4), not by the source's whole
    retained history. The load needs the history of L+1 ... V only (to find RESTORE
    commits and missing versions). Measured: history rows the load reads through
    DeltaTable.history, on a source with 12 commits before L and 1 commit in range.

    Regression for QA defect C51 (fixed)
    """

    _source_with_history(world, 12)
    world.load("INCREMENTAL_CDC")
    world.insert(SCHEMA, [(1, "b", "new")])
    v = latest_version(world.spark, world.src())
    calls: list[dict[str, Any]] = []
    original = DeltaTable.history

    def spy(self: DeltaTable, limit: int | None = None) -> Any:
        frame = original(self, limit) if limit is not None else original(self)
        calls.append({"limit": limit, "rows": frame.count()})
        return frame

    monkeypatch.setattr(DeltaTable, "history", spy)
    world.load("INCREMENTAL_CDC", run_id="qa-run-2")
    monkeypatch.undo()
    assert_same_rows(
        snapshot(world.spark, world.src(), v), table_rows(world.spark, world.tgt()), BUSINESS
    )
    unbounded = [c for c in calls if c["limit"] is None]
    _record("history_reads_incremental_cdc", {"source_versions": v + 1, "calls": calls})
    assert unbounded == [], (
        f"history() read without a limit: {unbounded} (source has {v + 1} versions, "
        "the load range is 1 version)"
    )


@pytest.mark.parametrize("load_type", ["INCREMENTAL_CDC"])
def test_spark_jobs_per_incremental_load_do_not_grow_with_source_history(
    world: World, load_type: str
) -> None:
    """Invariant, not stated in docs: the number of Spark jobs of an incremental load with
    the same change does not depend on how many commits the source had before L.
    Measured with a job group per load (SparkContext.statusTracker, after draining the
    listener bus). Delta/AQE show a jitter of one job between identical runs (measured
    44 and 45 jobs for the same 2-commit history), so growth means more than one job.
    """

    counts: dict[int, int] = {}
    for history_length in (2, 15):
        w = World(world.spark)
        try:
            _source_with_history(w, history_length)
            w.load(load_type)
            w.insert(SCHEMA, [(1, "b", "new")])
            with count_jobs(w.spark, f"qa-c51-{w.tag}") as out:
                w.load(load_type, run_id="qa-run-2")
            counts[history_length] = out["jobs"]
        finally:
            w.drop()
    _record(f"jobs_per_incremental_load_{load_type}", {"jobs_by_history_length": counts})
    assert counts[15] <= counts[2] + 1, counts


def test_change_feed_scans_per_incremental_load(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Measurement (C51 "repeated scans"): how many times an INCREMENTAL_CDC load
    evaluates the change-feed rows. An accumulator counts rows passing a UDF placed on
    the change-feed read. Invariant, not stated in docs: the number of scans is a small
    constant (it must not depend on data size); here bounded by 4 (probe, duplicate
    check, staging write, plus one spare).
    """

    world.create_source(SCHEMA, [(1, "a", "x")])
    world.load("INCREMENTAL_CDC")
    world.insert(SCHEMA, [(i, "b", f"n{i}") for i in range(2, 12)])  # 10 change rows
    accumulator = world.spark.sparkContext.accumulator(0)
    original = IncrementalLoadStrategy._read_change_feed

    def counting(self: Any, start: int, end: int) -> Any:
        frame = original(self, start, end)

        def seen(_: Any) -> bool:
            accumulator.add(1)
            return True

        return frame.where(F.udf(seen, BooleanType())(F.col("id")))

    monkeypatch.setattr(IncrementalLoadStrategy, "_read_change_feed", counting)
    with count_jobs(world.spark, f"qa-c51-scan-{world.tag}") as out:
        world.load("INCREMENTAL_CDC", run_id="qa-run-2")
    monkeypatch.undo()
    scans = accumulator.value / 10
    _record(
        "change_feed_scans_incremental_cdc",
        {"row_evaluations": accumulator.value, "scans": scans, "jobs": out["jobs"]},
    )
    assert 1 <= scans <= 4, scans
