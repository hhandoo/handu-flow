"""Concurrent table operations during a load (a second writer in another thread).

The interleaving is exact: a Python UDF placed in the load's own Spark job blocks on a
FileGate; the test thread commits while the load is inside its job, then opens the
gate. Oracle: Delta history, time travel, and the documented consistency rules.
"""

from __future__ import annotations

import threading
from pathlib import Path
from typing import Any

import pytest
from hf_qa_helpers import (
    World,
    assert_same_rows,
    latest_version,
    snapshot,
    table_property,
    table_rows,
)
from hf_qa_spark_delta_helpers import FileGate, commits_after, non_vacuum

from handuflow.data_flow_manager.load_strategy.base import LoadStrategy
from handuflow.data_flow_manager.load_strategy.incremental_cdc import IncrementalCDCStrategy

SCHEMA = "id INT, region STRING, v STRING"
BUSINESS = ["id", "region", "v"]


def _run_in_thread(fn: Any) -> tuple[threading.Thread, dict[str, Any]]:
    box: dict[str, Any] = {}

    def target() -> None:
        try:
            box["result"] = fn()
        except BaseException as error:  # noqa: BLE001 - reported to the test thread
            box["error"] = error

    thread = threading.Thread(target=target, name="qa-load", daemon=True)
    thread.start()
    return thread, box


@pytest.mark.parametrize("load_type", ["INCREMENTAL_CDC"])
def test_source_append_during_staging_write_is_not_loaded_and_is_picked_up_next_run(
    world: World, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, load_type: str
) -> None:
    """docs/load-types.md step 1: "Changes committed while the load runs are picked up by
    the next run." A second writer appends to the source while the load's staging write
    is running (blocked inside its Spark job).
    """

    world.create_source(SCHEMA, [(1, "a", "x"), (2, "b", "y")])
    world.load(load_type)
    world.insert(SCHEMA, [(3, "c", "z")])
    v = latest_version(world.spark, world.src())
    gate = FileGate(tmp_path / "gate")
    original = LoadStrategy._write_staging

    def gated(self: Any, frame: Any) -> Any:
        return original(self, gate.wrap(frame))

    monkeypatch.setattr(LoadStrategy, "_write_staging", gated)
    thread, box = _run_in_thread(lambda: world.load(load_type, run_id="qa-run-2"))
    try:
        gate.wait_ready()
        world.insert(SCHEMA, [(4, "d", "concurrent")])
    finally:
        gate.open()
        thread.join(300)
    monkeypatch.undo()
    assert not thread.is_alive()
    assert "error" not in box, box.get("error")
    assert box["result"].source_version == v
    assert table_property(world.spark, world.tgt(), "handuflow.sourceVersion") == str(v)
    assert_same_rows(
        snapshot(world.spark, world.src(), v), table_rows(world.spark, world.tgt()), BUSINESS
    )
    v2 = latest_version(world.spark, world.src())
    world.load(load_type, run_id="qa-run-3")
    assert_same_rows(
        snapshot(world.spark, world.src(), v2), table_rows(world.spark, world.tgt()), BUSINESS
    )


def test_target_append_during_merge_fails_cleanly_and_rerun_converges(
    world: World, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """docs/ARCHITECTURE.md "Concurrency and consistency": "Each feed's target is written in
    a single Delta commit, so a target is never left half-written"; "Incremental loads
    are safe to re-run". Another writer appends a row to the target while the load's
    MERGE runs. Delta's optimistic concurrency must reject one of them; the target must
    hold either all of the MERGE or none of it, handuflow.sourceVersion must not move
    without the data, and a re-run must converge to the source snapshot at V (plus the
    foreign row, which the source never had).
    """

    world.create_source(SCHEMA, [(1, "a", "x"), (2, "b", "y")])
    world.load("INCREMENTAL_CDC")
    last = table_property(world.spark, world.tgt(), "handuflow.sourceVersion")
    before = latest_version(world.spark, world.tgt())
    world.sql(f"UPDATE {world.src()} SET v = 'x2' WHERE id = 1")
    world.insert(SCHEMA, [(3, "c", "z")])
    v = latest_version(world.spark, world.src())
    gate = FileGate(tmp_path / "gate")
    original = IncrementalCDCStrategy._load_target

    def gated(self: Any, staged: Any, context: Any) -> Any:
        return original(self, gate.wrap(staged), context)

    monkeypatch.setattr(IncrementalCDCStrategy, "_load_target", gated)
    thread, box = _run_in_thread(lambda: world.load("INCREMENTAL_CDC", run_id="qa-run-2"))
    foreign = [r for r in table_rows(world.spark, world.tgt()) if r["id"] == 2][0]
    foreign = {**foreign, "id": 500, "v": "foreign"}
    try:
        gate.wait_ready()
        frame = world.spark.createDataFrame([foreign], world.spark.table(world.tgt()).schema)
        frame.write.format("delta").mode("append").saveAsTable(world.tgt())
    finally:
        gate.open()
        thread.join(300)
    monkeypatch.undo()
    assert not thread.is_alive()

    error = box.get("error")
    entries = non_vacuum(commits_after(world.spark, world.tgt(), before))
    merges = [e for e in entries if e["operation"] == "MERGE"]
    recorded = table_property(world.spark, world.tgt(), "handuflow.sourceVersion")
    expected_v = snapshot(world.spark, world.src(), v)
    rows = table_rows(world.spark, world.tgt())
    if error is None:
        assert len(merges) == 1 and recorded == str(v)
        assert_same_rows(expected_v, [r for r in rows if r["id"] != 500], BUSINESS)
    else:
        assert merges == [], "the MERGE must not commit if the load failed"
        assert recorded == last, "progress must not be recorded without the data"
        assert "Concurrent" in type(error).__name__ or "Concurrent" in str(error), repr(error)
    # The evidence file records which side lost and the exception type.
    out = Path(__file__).resolve().parents[3] / "artifacts/enterprise-qa/evidence/spark_delta"
    out.mkdir(parents=True, exist_ok=True)
    (out / "concurrent_target_append_during_merge.txt").write_text(
        f"load error: {type(error).__name__ if error else None}: {str(error)[:600] if error else ''}\n"
        f"is HanduflowError: {type(error).__mro__ if error else None}\n"
        f"commits after load start: {[(e['version'], e['operation']) for e in entries]}\n",
        encoding="utf-8",
    )
    world.load("INCREMENTAL_CDC", run_id="qa-run-3")
    assert table_property(world.spark, world.tgt(), "handuflow.sourceVersion") == str(v)
    rows = table_rows(world.spark, world.tgt())
    assert_same_rows(expected_v, [r for r in rows if r["id"] != 500], BUSINESS)
    assert [r["v"] for r in rows if r["id"] == 500] == ["foreign"]
