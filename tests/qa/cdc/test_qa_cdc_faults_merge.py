"""INCREMENTAL_CDC: a MERGE interrupted inside its job, or after its commit, then re-runs.

docs/load-types.md, "The standard load sequence": "Load the target from staging ... in a
single Delta commit"; "If a run stops between steps 6 and 7, the next run reads the same
change range again. Every load type is safe to re-run in that case." and "Re-runs":
"INCREMENTAL_CDC: upserts with the same hash do nothing, and deletes of missing keys do
nothing." Each fault is injected at an exact point with monkeypatch, removed, and the
re-run is checked by the oracle, without and with further source commits.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import pytest
from delta.tables import DeltaMergeBuilder, DeltaTable
from hf_qa_cdc_oracle import CdcChecker, TableSnapshot, properties
from hf_qa_helpers import World
from pyspark.sql import DataFrame

SCHEMA = "id INT, name STRING, qty INT"
ROWS = [(i, f"n{i}", i * 10) for i in range(1, 13)]


def _first_range(world: World, checker: CdcChecker) -> None:
    src = checker.src
    world.sql(f"UPDATE {src} SET name = 'X' WHERE id IN (1, 2)")
    world.sql(f"DELETE FROM {src} WHERE id = 3")
    world.sql(f"UPDATE {src} SET id = 40 WHERE id = 4")
    world.insert(SCHEMA, [(20, "n20", 200)])


def _second_range(world: World, checker: CdcChecker) -> None:
    """Undo part of the first range and change more: reverts, re-inserts, key changes."""

    src = checker.src
    world.sql(f"UPDATE {src} SET name = 'n1' WHERE id = 1")
    world.insert(SCHEMA, [(3, "n3-again", 31)])
    world.sql(f"UPDATE {src} SET id = 4 WHERE id = 40")
    world.sql(f"DELETE FROM {src} WHERE id = 20")
    world.sql(f"UPDATE {src} SET qty = -1 WHERE id = 7")


def _fail_inside_the_merge_job(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """DeltaTable.merge: delete the staged data files on disk, then build the MERGE.

    The MERGE then fails inside its Spark job (reading its source) and never commits.
    """

    original = DeltaTable.merge
    calls: list[str] = []

    def merge(self: DeltaTable, source: DataFrame, condition: Any) -> DeltaMergeBuilder:
        for path in source.inputFiles():
            Path(urlparse(path).path).unlink()
        calls.append("merge")
        return original(self, source, condition)

    monkeypatch.setattr(DeltaTable, "merge", merge)
    return calls


def _fail_after_the_merge_commit(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """DeltaMergeBuilder.execute commits the MERGE, then raises."""

    original = DeltaMergeBuilder.execute
    calls: list[str] = []

    def execute(self: DeltaMergeBuilder) -> DataFrame:
        original(self)
        calls.append("committed")
        raise RuntimeError("QA: the run stops right after the MERGE commit")

    monkeypatch.setattr(DeltaMergeBuilder, "execute", execute)
    return calls


@pytest.mark.parametrize("further_commits", [False, True], ids=["same-range", "more-commits"])
def test_merge_fails_inside_its_job_then_rerun(
    world: World, monkeypatch: pytest.MonkeyPatch, further_commits: bool
) -> None:
    """A MERGE that fails inside its Spark job writes nothing to the target ("in a single
    Delta commit"): target rows, history and properties are unchanged, L is not
    advanced. The re-run (fault removed) loads the range: target == source at V, with
    the normal counts and metadata.
    """

    world.create_source(SCHEMA, ROWS)
    checker = CdcChecker(world)
    checker.load(expect_mode="INITIAL")
    _first_range(world, checker)
    before = TableSnapshot.read(world.spark, checker.tgt)

    calls = _fail_inside_the_merge_job(monkeypatch)
    with pytest.raises(Exception) as failure:  # noqa: PT011 - any Spark failure
        checker.raw_load()
    monkeypatch.undo()
    assert calls == ["merge"], failure.value
    assert TableSnapshot.read(world.spark, checker.tgt) == before

    if further_commits:
        _second_range(world, checker)
    checker.load(expect_mode="INCREMENTAL")


@pytest.mark.parametrize("further_commits", [False, True], ids=["same-range", "more-commits"])
def test_merge_commits_then_the_run_stops_then_rerun(
    world: World, monkeypatch: pytest.MonkeyPatch, further_commits: bool
) -> None:
    """The MERGE commits, and the run stops before step 7, so handuflow.sourceVersion
    still says L. The re-run reads the same change range again. Without further commits
    every upsert has the same hash and every delete is of a missing key: 0 inserted,
    updated and deleted ("Re-runs"), and the rows keep the metadata of the interrupted
    run. With further commits (that revert part of the first range) the target ends up
    equal to the source at the new V.
    """

    world.create_source(SCHEMA, ROWS)
    checker = CdcChecker(world)
    checker.load(expect_mode="INITIAL")
    last = checker.source_version()
    _first_range(world, checker)

    calls = _fail_after_the_merge_commit(monkeypatch)
    with pytest.raises(RuntimeError, match="right after the MERGE commit"):
        checker.raw_load()
    monkeypatch.undo()
    assert calls == ["committed"]
    assert properties(world.spark, checker.tgt)["handuflow.sourceVersion"] == str(last)

    if further_commits:
        _second_range(world, checker)
        checker.load(expect_mode="INCREMENTAL")
    else:
        rerun = checker.load(expect_mode="INCREMENTAL")
        assert (rerun.records_inserted, rerun.records_updated, rerun.records_deleted) == (
            0,
            0,
            0,
        )
