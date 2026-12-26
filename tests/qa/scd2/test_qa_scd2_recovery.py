"""SCD_TYPE_2 interrupted executions and re-runs (fault injection by monkeypatch).

docs/load-types.md "Re-runs": "A load can stop after writing the target but before
recording handuflow.sourceVersion. The next run then applies the same change range
again, and none of the load types duplicates or loses data: ... SCD_TYPE_2: upserts
with the same hash as the current row do nothing, and deletes of keys without a current
row do nothing."
"""

from __future__ import annotations

import pytest
from delta.tables import DeltaMergeBuilder
from hf_qa_helpers import World
from hf_qa_scd2_oracle import (
    Scd2Harness,
    SparkConfMapping,
    assert_clean,
    multiset_diff,
    versions_of,
    wrap_once,
)

from handuflow.data_flow_manager.load_strategy.scd_type_2 import SCDType2Strategy

SCHEMA = "id INT, name STRING"
ROWS = [(1, "a"), (2, "b"), (3, "c"), (4, "d")]


def _boom(*_: object, **__: object) -> None:
    raise RuntimeError("QA injected failure")


def test_failures_before_the_merge_commit_change_nothing_and_rerun_loads(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """docs/load-types.md "The standard load sequence", steps 5-6: "Staging is always
    complete before the target is touched" and the target is loaded "in a single Delta
    commit".

    Attempt 1 fails while writing staging, attempt 2 fails inside the MERGE call before
    it commits. Neither changes the target (rows, Delta version, sourceVersion). The
    third attempt loads the whole range once, with the right counts.
    """

    h = Scd2Harness(world, monkeypatch)
    src = world.create_source(SCHEMA, ROWS)
    assert_clean(h.load(expect_mode="INITIAL"), "initial")
    world.sql(f"UPDATE {src} SET name = 'A' WHERE id = 1")
    world.sql(f"DELETE FROM {src} WHERE id = 2")
    world.insert(SCHEMA, [(5, "e")])

    staging_calls = wrap_once(monkeypatch, SCDType2Strategy, "_write_staging", before=_boom)
    first = h.failed_load()
    assert staging_calls and first.operations == [], first.operations
    assert_clean(first, "failure while writing staging")

    merge_calls = wrap_once(monkeypatch, DeltaMergeBuilder, "execute", before=_boom)
    second = h.failed_load()
    assert merge_calls and second.operations == [], second.operations
    assert_clean(second, "failure inside the MERGE before its commit")
    assert h.last_loaded() == h.loads[0].pinned

    third = h.load(expect_mode="INCREMENTAL")
    assert_clean(third, "re-run")
    assert (third.result.records_inserted, third.result.records_updated) == (2, 1)
    assert third.result.records_deleted == 1


def test_rerun_after_crash_between_merge_and_progress_reports_no_changes(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Regression for QA defect C33 (fixed).

    docs/load-types.md "Re-runs" (deletes of keys without a current row do nothing) and
    "LoadResult": "records_inserted, records_updated, records_deleted: What the target
    commit did. For SCD_TYPE_2, records_updated counts versions closed because their key
    changed, and records_deleted versions closed because their key was deleted";
    "records_written: Rows written to the target: inserted plus updated".

    The range holds only DELETE id=3. Attempt 1 commits its MERGE (key 3 closed as
    deleted) and stops in progress recording. The re-run applies the same range: its
    MERGE changes nothing, so the history must stay identical and the LoadResult must
    report 0 inserted, 0 updated, 0 deleted, 0 written.
    """

    h = Scd2Harness(world, monkeypatch)
    src = world.create_source(SCHEMA, ROWS)
    assert_clean(h.load(expect_mode="INITIAL"), "initial")
    world.sql(f"DELETE FROM {src} WHERE id = 3")

    wrap_once(monkeypatch, SCDType2Strategy, "_record_progress", before=_boom)
    crashed = h.failed_load()
    assert crashed.operations == ["MERGE"], crashed.operations
    assert crashed.counts is not None and crashed.counts.deleted == 1
    assert_clean(crashed, "attempt that stopped before recording progress")

    rerun = h.load(expect_mode="INCREMENTAL")
    # The data is right (no new history, progress recorded) ...
    data_problems = [p for p in rerun.problems if not p.startswith("LoadResult")]
    assert not data_problems, data_problems
    assert multiset_diff(crashed.rows, rerun.rows, list(crashed.rows[0])) is None
    # ... but the counts must describe this run's (empty) change, too.
    result = rerun.result
    counts = (
        result.records_inserted,
        result.records_updated,
        result.records_deleted,
        result.records_written,
    )
    assert counts == (0, 0, 0, 0), (
        f"re-run (inserted, updated, deleted, written) = {counts}; its MERGE changed "
        f"nothing (target commits of the re-run: {rerun.operations})"
    )


def test_rerun_after_crash_inside_merge_with_further_source_commits(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """docs/load-types.md "Re-runs" and "SCD_TYPE_2" rules; invariant: no duplicate
    current rows and no lost history after the re-run.

    Attempt 1's MERGE commits and the MERGE call then raises (the driver fails right
    after the commit). More source commits follow before the re-run, which reads
    L+1..V2:
    - key 1 updated in attempt 1's range only: no new version on the re-run;
    - key 2 deleted in attempt 1, re-inserted later: a new version after a gap;
    - key 4 updated in both ranges: one more version;
    - key 5 inserted in attempt 1, deleted later: closed as deleted;
    - key 3 updated later only: one new version.
    """

    h = Scd2Harness(world, monkeypatch)
    src = world.create_source(SCHEMA, ROWS)
    assert_clean(h.load(expect_mode="INITIAL"), "initial")
    world.sql(f"UPDATE {src} SET name = CASE id WHEN 1 THEN 'A' ELSE 'D' END WHERE id IN (1, 4)")
    world.sql(f"DELETE FROM {src} WHERE id = 2")
    world.insert(SCHEMA, [(5, "e")])

    wrap_once(monkeypatch, DeltaMergeBuilder, "execute", after=_boom)
    crashed = h.failed_load()
    assert crashed.operations == ["MERGE"], crashed.operations
    assert_clean(crashed, "attempt whose MERGE committed and then raised")

    world.insert(SCHEMA, [(2, "b")])
    world.sql(f"UPDATE {src} SET name = CASE id WHEN 4 THEN 'DD' ELSE 'C' END WHERE id IN (3, 4)")
    world.sql(f"DELETE FROM {src} WHERE id = 5")

    rerun = h.load(expect_mode="INCREMENTAL")
    assert_clean(rerun, "re-run with further commits")
    rows = rerun.rows
    assert [r["name"] for r in versions_of(rows, id=1)] == ["a", "A"]
    assert [(r["name"], r["__x_is_deleted"]) for r in versions_of(rows, id=2)] == [
        ("b", True),
        ("b", False),
    ]
    assert [r["name"] for r in versions_of(rows, id=4)] == ["d", "D", "DD"]
    assert [r["__x_is_deleted"] for r in versions_of(rows, id=5)] == [True]


def test_counts_are_right_when_delta_auto_compaction_runs(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Regression for QA defect C33 (fixed) (auto-compaction variant).

    docs/load-types.md "LoadResult": the counts are "What the target commit did". Delta
    auto compaction (session setting spark.databricks.delta.autoCompact.enabled) adds
    its own OPTIMIZE commit right after a write that leaves small files. The LoadResult
    must still report the MERGE's effect: key 1 updated, key 2 deleted, keys 5 and 7
    inserted -> inserted 3, updated 1, deleted 1, written 4.

    Precondition (checked): the target history shows an automatic OPTIMIZE right after
    the MERGE. Two shuffle partitions without AQE coalescing make the MERGE write
    several small files.
    """

    conf = SparkConfMapping(world.spark)
    h = Scd2Harness(world, monkeypatch)
    src = world.create_source(SCHEMA, ROWS)
    assert_clean(h.load(expect_mode="INITIAL"), "initial")
    world.sql(f"UPDATE {src} SET name = 'A' WHERE id = 1")
    world.sql(f"DELETE FROM {src} WHERE id = 2")
    world.insert(SCHEMA, [(5, "e"), (7, "g")])

    monkeypatch.setitem(conf, "spark.sql.shuffle.partitions", "2")
    monkeypatch.setitem(conf, "spark.sql.adaptive.coalescePartitions.enabled", "false")
    monkeypatch.setitem(conf, "spark.databricks.delta.autoCompact.enabled", "true")
    monkeypatch.setitem(conf, "spark.databricks.delta.autoCompact.minNumFiles", "2")
    second = h.load(expect_mode="INCREMENTAL")
    data_ops = [op for op in second.operations if not op.startswith("VACUUM")]
    assert data_ops[:2] == ["MERGE", "OPTIMIZE"], f"precondition: {second.operations}"
    result = second.result
    counts = (
        result.records_inserted,
        result.records_updated,
        result.records_deleted,
        result.records_written,
    )
    assert counts == (3, 1, 1, 4), f"counts {counts}; target commits {second.operations}"
    assert_clean(second, "incremental load with auto compaction")
