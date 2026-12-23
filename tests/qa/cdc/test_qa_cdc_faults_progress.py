"""INCREMENTAL_CDC: interrupted progress recording and staging, then re-runs.

docs/load-types.md, "Re-runs": "A load can stop after writing the target but before
recording handuflow.sourceVersion. The next run then applies the same change range
again, and none of the load types duplicates or loses data ... INCREMENTAL_CDC: upserts
with the same hash do nothing, and deletes of missing keys do nothing." and "The
standard load sequence" 5: "Staging is always complete before the target is touched."
"""

from __future__ import annotations

import pytest
from hf_qa_cdc_oracle import CdcChecker, TableSnapshot, properties
from hf_qa_helpers import World
from pyspark.sql import DataFrame

from handuflow.data_flow_manager.load_strategy.base import LoadStrategy
from handuflow.data_flow_manager.load_strategy.incremental import IncrementalLoadStrategy

SCHEMA = "id INT, name STRING, qty INT"
ROWS = [(i, f"n{i}", i * 10) for i in range(1, 13)]


def _crash_in_record_progress(monkeypatch: pytest.MonkeyPatch) -> list[int]:
    calls: list[int] = []

    def crash(self: IncrementalLoadStrategy, pinned: object) -> None:
        calls.append(1)
        raise RuntimeError("QA: the run stops between steps 6 and 7")

    monkeypatch.setattr(IncrementalLoadStrategy, "_record_progress", crash)
    return calls


@pytest.mark.parametrize("further_commits", [False, True], ids=["same-range", "more-commits"])
def test_progress_recording_fails_then_rerun(
    world: World, monkeypatch: pytest.MonkeyPatch, further_commits: bool
) -> None:
    """docs/load-types.md, "Re-runs" (quoted in the module docstring). The MERGE commits
    and _record_progress raises, so the target holds the data of V while
    handuflow.sourceVersion still says L. Without further commits the re-run changes no
    row (0 inserted/updated/deleted). With further commits that undo part of the range
    (a value set back, a deleted key inserted again, a key change reverted, an inserted
    key deleted) the target ends up equal to the source at the new V.
    """

    world.create_source(SCHEMA, ROWS)
    checker = CdcChecker(world)
    checker.load(expect_mode="INITIAL")
    last = checker.source_version()
    src = checker.src
    world.sql(f"UPDATE {src} SET name = 'X' WHERE id IN (1, 2)")
    world.sql(f"DELETE FROM {src} WHERE id = 3")
    world.sql(f"UPDATE {src} SET id = 40 WHERE id = 4")
    world.insert(SCHEMA, [(20, "n20", 200)])

    calls = _crash_in_record_progress(monkeypatch)
    with pytest.raises(RuntimeError, match="between steps 6 and 7"):
        checker.raw_load()
    monkeypatch.undo()
    assert calls == [1]
    assert properties(world.spark, checker.tgt)["handuflow.sourceVersion"] == str(last)
    assert checker.target_rows(["id", "name", "qty"]) == checker.source_rows()

    if further_commits:
        world.sql(f"UPDATE {src} SET name = 'n1' WHERE id = 1")
        world.insert(SCHEMA, [(3, "n3", 30)])
        world.sql(f"UPDATE {src} SET id = 4 WHERE id = 40")
        world.sql(f"DELETE FROM {src} WHERE id = 20")
        result = checker.load(expect_mode="INCREMENTAL")
        assert (result.records_inserted, result.records_updated, result.records_deleted) == (
            2,
            1,
            2,
        )
    else:
        rerun = checker.load(expect_mode="INCREMENTAL")
        assert (rerun.records_inserted, rerun.records_updated, rerun.records_deleted) == (
            0,
            0,
            0,
        )


def test_progress_recording_fails_twice_then_rerun(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """docs/load-types.md, "Re-runs": two interrupted runs in a row (each MERGE commits,
    neither records progress; more source commits in between), then a good run: the
    range L+1 … V is applied three times in total and the target equals the source at
    V, with every key once.
    """

    world.create_source(SCHEMA, ROWS)
    checker = CdcChecker(world)
    checker.load(expect_mode="INITIAL")
    src = checker.src
    world.sql(f"UPDATE {src} SET qty = 0 WHERE id <= 5")
    calls = _crash_in_record_progress(monkeypatch)
    with pytest.raises(RuntimeError):
        checker.raw_load()
    world.sql(f"DELETE FROM {src} WHERE id = 1")
    world.sql(f"UPDATE {src} SET id = 1 WHERE id = 2")
    with pytest.raises(RuntimeError):
        checker.raw_load()
    monkeypatch.undo()
    assert calls == [1, 1]

    checker.load(expect_mode="INCREMENTAL")


def test_staging_write_fails_then_rerun(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    """docs/load-types.md, "The standard load sequence" 5-6: "Staging is always complete
    before the target is touched." A failure while staging is written leaves the target
    exactly as it was (rows, history, properties); the re-run loads the range.
    """

    world.create_source(SCHEMA, ROWS)
    checker = CdcChecker(world)
    checker.load(expect_mode="INITIAL")
    world.sql(f"UPDATE {checker.src} SET name = 'staged' WHERE id = 6")
    world.sql(f"DELETE FROM {checker.src} WHERE id = 7")
    before = TableSnapshot.read(world.spark, checker.tgt)
    original = LoadStrategy._write_staging

    def half_written(self: LoadStrategy, frame: DataFrame) -> DataFrame:
        original(self, frame.limit(1))
        raise RuntimeError("QA: staging write interrupted")

    monkeypatch.setattr(LoadStrategy, "_write_staging", half_written)
    with pytest.raises(RuntimeError, match="staging write interrupted"):
        checker.raw_load()
    monkeypatch.undo()
    assert TableSnapshot.read(world.spark, checker.tgt) == before

    checker.load(expect_mode="INCREMENTAL")
