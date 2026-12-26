"""INCREMENTAL_CDC: initial load, inserts, updates, deletes and their combinations.

Every load is checked by hf_qa_cdc_oracle.CdcChecker against the source snapshot at the
pinned version (Delta time travel) and the change feed read with plain Spark SQL.
"""

from __future__ import annotations

from hf_qa_cdc_oracle import CdcChecker, history
from hf_qa_helpers import World

SCHEMA = "id INT, name STRING, qty BIGINT"


def _rows(ids: range, tag: str = "v0") -> list[tuple[int, str | None, int | None]]:
    return [(i, None if i % 7 == 0 else f"{tag}-{i}", None if i % 5 == 0 else i * 10) for i in ids]


def test_initial_snapshot_load_then_unchanged_rerun(world: World) -> None:
    """docs/load-types.md, "The standard load sequence" 4: "L unset: an initial load, from
    the source snapshot at V" and "L == V: the source is unchanged. Nothing is written to
    staging or target. The result is a successful LoadResult with 0 rows."

    "An initial load creates the target with these properties in the same commit as its
    data." The checker also verifies every metadata column, the recomputed row hash, the
    staging rows and the CREATE TABLE AS SELECT + VACUUM history.
    """

    world.create_source(SCHEMA, _rows(range(1, 41)))
    checker = CdcChecker(world)
    first = checker.load(expect_mode="INITIAL")
    assert (first.records_read, first.records_inserted, first.records_written) == (40, 40, 40)
    ops = [op for _, op in history(world.spark, checker.tgt)]
    assert ops[0] == "CREATE TABLE AS SELECT"
    assert "SET TBLPROPERTIES" not in ops

    second = checker.load(expect_mode="UNCHANGED")
    assert second.target_version == first.target_version


def test_inserts_updates_and_deletes_in_separate_commits(world: World) -> None:
    """docs/load-types.md, "INCREMENTAL_CDC": an upsert for a new key inserts the row, an
    upsert with a different hash updates it, a delete removes it; "After every load, the
    target's business columns hold exactly the source snapshot at V."
    """

    world.create_source(SCHEMA, _rows(range(1, 31)))
    checker = CdcChecker(world)
    checker.load(expect_mode="INITIAL")

    world.insert(SCHEMA, _rows(range(31, 36), "new"))
    world.sql(f"UPDATE {checker.src} SET name = concat(name, '-u'), qty = qty + 1 WHERE id <= 6")
    world.sql(f"UPDATE {checker.src} SET name = 'set-from-null' WHERE id = 14")
    world.sql(f"DELETE FROM {checker.src} WHERE id IN (8, 9, 10)")

    result = checker.load(expect_mode="INCREMENTAL")
    # ids 1..6 updated (id 5 has qty NULL: qty + 1 stays NULL but name changes), 14
    # gets a name; 31..35 inserted; 8, 9, 10 deleted.
    assert (result.records_inserted, result.records_updated, result.records_deleted) == (
        5,
        7,
        3,
    )


def test_change_patterns_on_single_keys_between_two_loads(world: World) -> None:
    """docs/load-types.md, "Turning the change feed into one change per key": across
    commits the change from the highest commit version wins. One load after these
    commits, each pattern on its own key:

    - id 1 updated three times (multiple updates to one key): last value,
      __x_source_version = the last commit;
    - id 100 inserted then updated; id 101 inserted then deleted (never reaches the
      target; "A delete for a key the target does not have does nothing");
    - id 2 updated then deleted; id 3 deleted then re-inserted with new values;
    - id 4 deleted then re-inserted with the same values (same hash: nothing).
    """

    world.create_source(SCHEMA, _rows(range(1, 11)))
    checker = CdcChecker(world)
    checker.load(expect_mode="INITIAL")
    src = checker.src
    for value in ("x1", "x2", "x3"):
        world.sql(f"UPDATE {src} SET name = '{value}' WHERE id = 1")
    world.insert(SCHEMA, [(100, "fresh", 1), (101, "short-lived", 2)])
    world.sql(f"UPDATE {src} SET qty = 999 WHERE id = 100")
    world.sql(f"DELETE FROM {src} WHERE id = 101")
    world.sql(f"UPDATE {src} SET name = 'doomed' WHERE id = 2")
    world.sql(f"DELETE FROM {src} WHERE id = 2")
    world.sql(f"DELETE FROM {src} WHERE id IN (3, 4)")
    world.insert(SCHEMA, [(3, "reborn", 33), (4, "v0-4", 40)])

    result = checker.load(expect_mode="INCREMENTAL")
    assert (result.records_inserted, result.records_updated, result.records_deleted) == (
        1,
        2,
        1,
    )
    rows = {r[0]: r for r in checker.target_rows(["id", "name", "qty"])}
    assert rows[1] == (1, "x3", 10)
    assert rows[100] == (100, "fresh", 999)
    assert 101 not in rows and 2 not in rows
    assert rows[3] == (3, "reborn", 33)
    assert rows[4] == (4, "v0-4", 40)


def test_same_value_update_changes_nothing_and_counts_zero(world: World) -> None:
    """docs/load-types.md, "INCREMENTAL_CDC": "An upsert for an existing key with the same
    hash does nothing." An UPDATE that sets the same values produces change feed rows
    (records_read counts them: "the change feed rows") but no insert, update or delete,
    and the rows keep their metadata (run id, load time, source version).
    """

    world.create_source(SCHEMA, _rows(range(1, 21)))
    checker = CdcChecker(world)
    checker.load(expect_mode="INITIAL")
    world.sql(f"UPDATE {checker.src} SET name = name, qty = qty WHERE id <= 12")

    result = checker.load(expect_mode="INCREMENTAL")
    assert result.records_read == 24  # 12 preimages + 12 postimages
    assert (
        result.records_inserted,
        result.records_updated,
        result.records_deleted,
        result.records_written,
    ) == (0, 0, 0, 0)
