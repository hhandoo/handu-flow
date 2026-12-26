"""Time-travel pinning and snapshot consistency: a source commit that lands while a
load runs must not leak into it, and the LoadResult must describe the target commit.

Commits are injected at exact lifecycle points with monkeypatch (no sleeps).
Oracle: the source snapshot at the pinned version V via Delta time travel.
"""

from __future__ import annotations

from typing import Any

import pytest
from delta.tables import DeltaMergeBuilder
from hf_qa_helpers import (
    World,
    assert_same_rows,
    check_scd2_invariants,
    latest_version,
    snapshot,
    table_property,
    table_rows,
)
from hf_qa_spark_delta_helpers import commits_after, staging_table
from pyspark.sql import DataFrameWriter

from handuflow.data_flow_manager.load_strategy.full_load import FullLoadStrategy
from handuflow.data_flow_manager.load_strategy.incremental import IncrementalLoadStrategy

SCHEMA = "id INT, region STRING, v STRING"
BUSINESS = ["id", "region", "v"]
INCREMENTAL_TYPES = ["APPEND_LOAD", "INCREMENTAL_CDC", "SCD_TYPE_2"]


def _leak(world: World) -> None:
    """A concurrent source writer: one update and one insert (two commits)."""

    world.sql(f"UPDATE {world.src()} SET v = 'LEAK' WHERE id = 1")
    world.insert(SCHEMA, [(99, "z", "LEAK")])


def _assert_target_matches(world: World, load_type: str, rows_by_version: list[list[dict]]):
    """The target as each load type must hold it after loads of these snapshots."""

    actual = table_rows(world.spark, world.tgt())
    final = rows_by_version[-1]
    if load_type in ("FULL_LOAD", "INCREMENTAL_CDC"):
        assert_same_rows(final, actual, BUSINESS, label=load_type)
    elif load_type == "SCD_TYPE_2":
        assert check_scd2_invariants(actual, ["id"]) == []
        assert_same_rows(final, [r for r in actual if r["__x_is_current"]], BUSINESS)
    else:  # APPEND_LOAD with insert-only changes in these tests, plus ignored updates
        seen: dict[Any, dict] = {}
        for rows in rows_by_version:
            for row in rows:
                seen.setdefault(row["id"], row)
        assert_same_rows(list(seen.values()), actual, BUSINESS, label="APPEND")


def test_full_load_is_pinned_to_v_when_the_source_moves_during_the_load(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """docs/load-types.md step 1: "Read the source's latest Delta version V once. Every
    read of the source in this load uses V ... Changes committed while the load runs are
    picked up by the next run." Injection: two source commits right after the source
    DataFrame is built, before staging is written.
    """

    world.create_source(SCHEMA, [(1, "a", "x"), (2, "b", "y")])
    v = latest_version(world.spark, world.src())
    original = FullLoadStrategy._generate_source_data_frame

    def build_then_commit(self: Any, version: int | None = None) -> Any:
        frame = original(self, version)
        _leak(world)
        return frame

    monkeypatch.setattr(FullLoadStrategy, "_generate_source_data_frame", build_then_commit)
    result = world.load("FULL_LOAD")
    monkeypatch.undo()

    assert result.source_version == v
    assert table_property(world.spark, world.tgt(), "handuflow.sourceVersion") == str(v)
    assert_same_rows(
        snapshot(world.spark, world.src(), v), table_rows(world.spark, world.tgt()), BUSINESS
    )
    v2 = latest_version(world.spark, world.src())
    again = world.load("FULL_LOAD", run_id="qa-run-2")
    assert again.load_mode == "RELOAD" and again.source_version == v2
    assert_same_rows(
        snapshot(world.spark, world.src(), v2), table_rows(world.spark, world.tgt()), BUSINESS
    )


@pytest.mark.parametrize("load_type", ["SCD_TYPE_2"])
def test_initial_load_is_pinned_to_v_when_the_source_moves_during_the_load(
    world: World, monkeypatch: pytest.MonkeyPatch, load_type: str
) -> None:
    """docs/load-types.md step 1 (pin V; changes during the load are picked up by the next
    run) and step 4 ("L unset: an initial load, from the source snapshot at V").
    Injection: source commits right after the snapshot DataFrame is built.
    """

    world.create_source(SCHEMA, [(1, "a", "x"), (2, "b", "y")])
    v = latest_version(world.spark, world.src())
    original = IncrementalLoadStrategy._read_snapshot
    fired: list[bool] = []

    def read_then_commit(self: Any, version: int) -> Any:
        frame = original(self, version)
        if not fired:
            fired.append(True)
            _leak(world)
        return frame

    monkeypatch.setattr(IncrementalLoadStrategy, "_read_snapshot", read_then_commit)
    result = world.load(load_type)
    monkeypatch.undo()

    assert fired and result.source_version == v and result.load_mode == "INITIAL"
    assert table_property(world.spark, world.tgt(), "handuflow.sourceVersion") == str(v)
    _assert_target_matches(world, load_type, [snapshot(world.spark, world.src(), v)])
    v2 = latest_version(world.spark, world.src())
    world.load(load_type, run_id="qa-run-2")
    assert table_property(world.spark, world.tgt(), "handuflow.sourceVersion") == str(v2)
    _assert_target_matches(
        world,
        load_type,
        [snapshot(world.spark, world.src(), v), snapshot(world.spark, world.src(), v2)],
    )


@pytest.mark.parametrize("load_type", ["INCREMENTAL_CDC"])
def test_change_feed_range_is_pinned_when_the_source_moves_after_the_probe(
    world: World, monkeypatch: pytest.MonkeyPatch, load_type: str
) -> None:
    """docs/load-types.md step 1 and step 4 ("L < V: an incremental load, from the change
    feed for versions L+1 ... V"). The change feed is read lazily several times (probe,
    duplicate check, staging); a commit landing after the probe must not reach staging
    or the target. Invariant for CDC: "After every load, the target's business columns
    hold exactly the source snapshot at V".
    """

    world.create_source(SCHEMA, [(1, "a", "x"), (2, "b", "y")])
    world.load(load_type)
    world.insert(SCHEMA, [(3, "c", "z")])
    v = latest_version(world.spark, world.src())
    original = IncrementalLoadStrategy._probe_change_feed
    fired: list[bool] = []

    def probe_then_commit(self: Any, start: int, end: int) -> Any:
        out = original(self, start, end)
        if not fired:
            fired.append(True)
            _leak(world)
        return out

    monkeypatch.setattr(IncrementalLoadStrategy, "_probe_change_feed", probe_then_commit)
    result = world.load(load_type, run_id="qa-run-2")
    monkeypatch.undo()

    assert fired and result.source_version == v and result.load_mode == "INCREMENTAL"
    assert result.records_inserted == 1
    staged = table_rows(world.spark, staging_table(world))
    assert sorted(r["id"] for r in staged) == [3]
    assert {r["__x_source_version"] for r in staged} == {v}
    first = latest_version(world.spark, world.src()) - 2  # version before _leak
    assert first == v
    _assert_target_matches(
        world,
        load_type,
        [snapshot(world.spark, world.src(), v - 1), snapshot(world.spark, world.src(), v)],
    )
    v2 = latest_version(world.spark, world.src())
    world.load(load_type, run_id="qa-run-3")
    _assert_target_matches(
        world,
        load_type,
        [
            snapshot(world.spark, world.src(), v - 1),
            snapshot(world.spark, world.src(), v),
            snapshot(world.spark, world.src(), v2),
        ],
    )


def _commit_to_target_after(world: World) -> Any:
    def concurrent_writer() -> None:
        world.sql(f"ALTER TABLE {world.tgt()} SET TBLPROPERTIES ('qa.concurrent' = 'x')")

    return concurrent_writer


@pytest.mark.parametrize("load_type", ["INCREMENTAL_CDC", "APPEND_LOAD"])
def test_load_result_counts_come_from_the_load_commit_not_a_later_commit(
    world: World, monkeypatch: pytest.MonkeyPatch, load_type: str
) -> None:
    """docs/load-types.md LoadResult: "records_inserted, records_updated, records_deleted:
    What the target commit did". Another writer (here a metadata-only ALTER, as a
    table-maintenance job would do) commits to the target right after the load's data
    commit. The counts must still describe the load's own commit.

    Regression for QA defect NEW-spark_delta-1 (fixed): the strategies read the metrics of history(1), the
    latest commit, after their data commit.
    """

    world.create_source(SCHEMA, [(1, "a", "x"), (2, "b", "y")])
    world.load(load_type)
    before = latest_version(world.spark, world.tgt())
    world.insert(SCHEMA, [(3, "c", "z"), (4, "d", "w")])
    writer = _commit_to_target_after(world)
    target_name = world.tgt()

    if load_type == "APPEND_LOAD":
        original_save = DataFrameWriter.saveAsTable

        def save_then_commit(self: Any, name: str, *args: Any, **kwargs: Any) -> Any:
            out = original_save(self, name, *args, **kwargs)
            if name == target_name:
                writer()
            return out

        monkeypatch.setattr(DataFrameWriter, "saveAsTable", save_then_commit)
    else:
        original_execute = DeltaMergeBuilder.execute

        def execute_then_commit(self: Any) -> Any:
            out = original_execute(self)
            writer()
            return out

        monkeypatch.setattr(DeltaMergeBuilder, "execute", execute_then_commit)
    result = world.load(load_type, run_id="qa-run-2")
    monkeypatch.undo()

    data = [
        e
        for e in commits_after(world.spark, world.tgt(), before)
        if e["operation"] in ("MERGE", "WRITE")
    ]
    assert len(data) == 1
    metrics = data[0]["operationMetrics"]
    expected_inserted = int(metrics.get("numTargetRowsInserted", metrics.get("numOutputRows", 0)))
    assert expected_inserted == 2  # oracle sanity: two new keys
    assert result.records_inserted == 2, f"LoadResult {result}"
    assert result.records_written == 2
