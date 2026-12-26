"""INCREMENTAL_CDC: many commits between loads, source overwrites, commits during a load.

Every load is checked by hf_qa_cdc_oracle.CdcChecker against the source snapshot at the
pinned version (Delta time travel) and the change feed read with plain Spark SQL.
"""

from __future__ import annotations

from typing import Any

import pytest
from hf_qa_cdc_oracle import CdcChecker, overwrite_source
from hf_qa_helpers import World

from handuflow.data_flow_manager.load_strategy.incremental import IncrementalLoadStrategy

SCHEMA = "id INT, name STRING, qty BIGINT"


def _rows(ids: range, tag: str = "v0") -> list[tuple[int, str | None, int | None]]:
    return [(i, None if i % 7 == 0 else f"{tag}-{i}", None if i % 5 == 0 else i * 10) for i in ids]


def test_many_source_commits_between_loads(world: World) -> None:
    """docs/load-types.md, "The standard load sequence" 4: "L < V: an incremental load,
    from the change feed for versions L+1 … V". 24 commits (the source passes Delta
    checkpoints at versions 10 and 20) between two loads, mixing every change kind.
    """

    world.create_source(SCHEMA, _rows(range(1, 31)))
    checker = CdcChecker(world)
    checker.load(expect_mode="INITIAL")
    src = checker.src
    for step in range(24):
        kind = step % 4
        if kind == 0:
            world.insert(SCHEMA, [(1000 + step, f"ins-{step}", step)])
        elif kind == 1:
            world.sql(f"UPDATE {src} SET qty = {step} WHERE id % 6 = {step % 6}")
        elif kind == 2:
            world.sql(f"DELETE FROM {src} WHERE id = {step + 1}")
        else:
            world.sql(f"UPDATE {src} SET name = 'k{step}' WHERE id = {1000 + step - 3}")
    assert checker.source_version() >= 25
    checker.load(expect_mode="INCREMENTAL")


def test_source_overwrite_is_an_upsert_per_key(world: World) -> None:
    """docs/load-types.md, "Turning the change feed into one change per key": overwrites
    are "delete plus insert of the same key, so the result is an upsert". Overwriting
    the source with the same rows changes nothing; overwriting with a different set
    updates, inserts and deletes exactly the differences.
    """

    world.create_source(SCHEMA, _rows(range(1, 16)))
    checker = CdcChecker(world)
    checker.load(expect_mode="INITIAL")
    overwrite_source(world, SCHEMA, _rows(range(1, 16)))
    unchanged = checker.load(expect_mode="INCREMENTAL")
    assert (unchanged.records_inserted, unchanged.records_updated) == (0, 0)
    assert unchanged.records_deleted == 0

    changed = _rows(range(5, 21))
    changed[0] = (5, "changed", 5)
    overwrite_source(world, SCHEMA, changed)
    result = checker.load(expect_mode="INCREMENTAL")
    assert (result.records_inserted, result.records_updated, result.records_deleted) == (
        5,
        1,
        4,
    )


def test_a_commit_during_the_load_is_left_for_the_next_run(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """docs/load-types.md, "The standard load sequence" 1: "Every read of the source in
    this load uses V ... Changes committed while the load runs are picked up by the next
    run." A source commit is made inside the load, right after the version was pinned
    (before the change feed is read), with an exact interleaving.
    """

    world.create_source(SCHEMA, _rows(range(1, 11)))
    checker = CdcChecker(world)
    checker.load(expect_mode="INITIAL")
    world.sql(f"UPDATE {checker.src} SET name = 'before-pin' WHERE id = 1")
    original = IncrementalLoadStrategy._probe_change_feed
    fired: list[int] = []

    def probe_after_a_concurrent_commit(self: IncrementalLoadStrategy, start: int, end: int) -> Any:
        if not fired:
            fired.append(end)
            world.sql(f"UPDATE {checker.src} SET name = 'during-load' WHERE id = 2")
            world.insert(SCHEMA, [(77, "during-load", 7)])
        return original(self, start, end)

    monkeypatch.setattr(
        IncrementalLoadStrategy, "_probe_change_feed", probe_after_a_concurrent_commit
    )
    pinned = checker.source_version()
    result = checker.load(expect_mode="INCREMENTAL")
    assert fired == [pinned]
    assert result.source_version == pinned
    monkeypatch.undo()
    assert 77 not in {r[0] for r in checker.target_rows(["id"])}

    follow_up = checker.load(expect_mode="INCREMENTAL")
    assert follow_up.source_version == pinned + 2
    assert (follow_up.records_inserted, follow_up.records_updated) == (1, 1)


def test_a_source_commit_without_data_changes_loads_nothing(world: World) -> None:
    """docs/load-types.md, "The standard load sequence" 4: "L < V: an incremental load,
    from the change feed for versions L+1 … V". An OPTIMIZE of the source (and a table
    property change) are commits without data changes: the change feed has no rows, so
    the load reads 0 rows, changes no row, and records handuflow.sourceVersion = V.
    """

    world.create_source(SCHEMA, _rows(range(1, 11)))
    world.insert(SCHEMA, _rows(range(11, 21)))
    checker = CdcChecker(world)
    checker.load(expect_mode="INITIAL")
    world.sql(f"OPTIMIZE {checker.src}")
    world.sql(f"ALTER TABLE {checker.src} SET TBLPROPERTIES ('qa.note' = 'metadata only')")

    result = checker.load(expect_mode="INCREMENTAL")
    assert (
        result.records_read,
        result.records_inserted,
        result.records_updated,
        result.records_deleted,
    ) == (0, 0, 0, 0)
