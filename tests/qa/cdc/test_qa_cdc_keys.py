"""INCREMENTAL_CDC business keys: key changes, composite keys and the key errors.

docs/load-types.md, "Keys": "INCREMENTAL_CDC and SCD_TYPE_2 match on the key and refuse
bad keys: KEY_COLUMN_MISSING, NULL_KEY, DUPLICATE_KEY (the same key twice in an
initial-load snapshot, or twice in one source commit)."
"""

from __future__ import annotations

from hf_qa_cdc_oracle import CdcChecker, expect_error, table_exists
from hf_qa_helpers import World

from handuflow.platform.exceptions import LoadErrors

SCHEMA = "id INT, name STRING, qty INT"
ROWS = [(i, f"n{i}", i * 10) for i in range(1, 11)]
COMPOSITE = "region STRING, id INT, name STRING"


def test_primary_key_changes(world: World) -> None:
    """docs/load-types.md, "Turning the change feed into one change per key": "key changes
    (the old key gets a delete, the new key an upsert)". One load after:

    - UPDATE SET id = 100 WHERE id = 1 (old key deleted, new key inserted);
    - one commit that swaps the keys of ids 2 and 3 (both become updates);
    - id 4 -> 40 and back 40 -> 4 in two commits (net: nothing);
    - id 5 deleted, then id 6 renamed to 5 (the freed key reused).
    """

    world.create_source(SCHEMA, ROWS)
    checker = CdcChecker(world)
    checker.load(expect_mode="INITIAL")
    src = checker.src
    world.sql(f"UPDATE {src} SET id = 100 WHERE id = 1")
    world.sql(f"UPDATE {src} SET id = CASE id WHEN 2 THEN 3 ELSE 2 END WHERE id IN (2, 3)")
    world.sql(f"UPDATE {src} SET id = 40 WHERE id = 4")
    world.sql(f"UPDATE {src} SET id = 4 WHERE id = 40")
    world.sql(f"DELETE FROM {src} WHERE id = 5")
    world.sql(f"UPDATE {src} SET id = 5 WHERE id = 6")

    result = checker.load(expect_mode="INCREMENTAL")
    # inserted 100; updated 2, 3 (swapped values) and 5 (now n6); deleted 1 and 6.
    assert (result.records_inserted, result.records_updated, result.records_deleted) == (
        1,
        3,
        2,
    )
    assert checker.target_rows(["id", "name"]) == checker.source_rows(columns=["id", "name"])


def test_composite_keys_and_composite_key_changes(world: World) -> None:
    """docs/load-types.md, "Keys": "The business key is feed_specs.composite_key when that
    list is given". A change of one part of a composite key is a key change: the old
    (region, id) is deleted and the new one inserted; the same id in another region is
    a different key.
    """

    rows = [(r, i, f"{r}{i}") for r in ("eu", "us") for i in range(1, 6)]
    world.create_source(COMPOSITE, rows)
    checker = CdcChecker(world, key=("region", "id"), manifest={"composite_key": ["region", "id"]})
    checker.load(expect_mode="INITIAL")
    src = checker.src
    world.sql(f"UPDATE {src} SET region = 'apac' WHERE region = 'eu' AND id = 1")
    world.sql(f"UPDATE {src} SET name = 'renamed' WHERE region = 'us' AND id = 2")
    world.sql(f"UPDATE {src} SET id = 9 WHERE region = 'us' AND id = 3")
    world.sql(f"DELETE FROM {src} WHERE region = 'eu' AND id = 4")
    world.insert(COMPOSITE, [("eu", 6, "eu6"), ("apac", 2, "apac2")])

    result = checker.load(expect_mode="INCREMENTAL")
    assert (result.records_inserted, result.records_updated, result.records_deleted) == (
        4,
        1,
        3,
    )


def test_null_key_in_the_initial_snapshot(world: World) -> None:
    """docs/load-types.md, "Keys": "A null in any key column of the change set: NULL_KEY."
    The initial load fails before anything is written: no target, no staging table.
    A null in one part of a composite key is a null key too.
    """

    world.create_source(SCHEMA, [*ROWS, (None, "no-key", 0)])
    checker = CdcChecker(world)
    expect_error(checker, LoadErrors.NULL_KEY)
    assert not table_exists(world.spark, checker.tgt)

    world.create_source(COMPOSITE, [("eu", 1, "a"), (None, 2, "b")], name="src2")
    composite = CdcChecker(
        world,
        key=("region", "id"),
        source="src2",
        target="tgt2",
        manifest={"composite_key": ["region", "id"]},
    )
    expect_error(composite, LoadErrors.NULL_KEY)
    assert not table_exists(world.spark, composite.tgt)


def test_null_key_in_the_change_feed(world: World) -> None:
    """docs/load-types.md, "Keys": a null key in the change set fails the load with
    NULL_KEY; "Any failure stops the load before anything is written" (target and
    staging untouched). An UPDATE that sets a key to NULL fails the same way.
    """

    world.create_source(SCHEMA, ROWS)
    checker = CdcChecker(world)
    checker.load(expect_mode="INITIAL")
    world.insert(SCHEMA, [(None, "no-key", 0), (11, "ok", 1)])
    expect_error(checker, LoadErrors.NULL_KEY)

    world.create_source(SCHEMA, ROWS, name="src2")
    other = CdcChecker(world, source="src2", target="tgt2")
    other.load(expect_mode="INITIAL")
    world.sql(f"UPDATE {other.src} SET id = NULL WHERE id = 3")
    expect_error(other, LoadErrors.NULL_KEY)


def test_key_column_missing(world: World) -> None:
    """docs/load-types.md, "Keys": "A key column missing from the source:
    KEY_COLUMN_MISSING." For an initial load (nothing is created) and for an existing
    target whose feed now names a key column the source does not have; one missing part
    of a composite key is enough.
    """

    world.create_source(SCHEMA, ROWS)
    checker = CdcChecker(world, key=("missing",))
    expect_error(checker, LoadErrors.KEY_COLUMN_MISSING)
    assert not table_exists(world.spark, checker.tgt)

    good = CdcChecker(world)
    good.load(expect_mode="INITIAL")
    world.insert(SCHEMA, [(11, "x", 1)])
    expect_error(good, LoadErrors.KEY_COLUMN_MISSING, composite_key=["id", "nope"])


def test_duplicate_key_in_the_initial_snapshot_and_in_one_commit(world: World) -> None:
    """docs/load-types.md, "Keys": "The same key twice in an initial-load snapshot, or
    twice in one source commit: DUPLICATE_KEY." Covered: a duplicated key in the initial
    snapshot; two inserted rows with one new key in one commit; one UPDATE that moves two
    rows onto the same key (two postimages of one key in one commit).
    """

    world.create_source(SCHEMA, [*ROWS, (3, "again", 0)])
    initial = CdcChecker(world)
    expect_error(initial, LoadErrors.DUPLICATE_KEY)
    assert not table_exists(world.spark, initial.tgt)

    world.create_source(SCHEMA, ROWS, name="src2")
    checker = CdcChecker(world, source="src2", target="tgt2")
    checker.load(expect_mode="INITIAL")
    world.insert(SCHEMA, [(20, "a", 1), (20, "b", 2)], name="src2")
    expect_error(checker, LoadErrors.DUPLICATE_KEY)

    world.create_source(SCHEMA, ROWS, name="src3")
    moved = CdcChecker(world, source="src3", target="tgt3")
    moved.load(expect_mode="INITIAL")
    world.sql(f"UPDATE {moved.src} SET id = 50 WHERE id IN (1, 2)")
    expect_error(moved, LoadErrors.DUPLICATE_KEY)


def test_key_named_in_another_case_than_the_source_column(world: World) -> None:
    """Invariant, not stated in docs: feed_specs.primary_key "ID" for the source column
    "id" (Spark resolves column names case-insensitively by default). The initial and
    the incremental load keep the target equal to the source at V; the target keeps the
    source's column name.
    """

    world.create_source(SCHEMA, ROWS)
    checker = CdcChecker(world, manifest={"primary_key": "ID"})
    checker.load(expect_mode="INITIAL")
    world.sql(f"UPDATE {checker.src} SET name = 'upper' WHERE id = 2")
    world.sql(f"UPDATE {checker.src} SET id = 30 WHERE id = 3")
    result = checker.load(expect_mode="INCREMENTAL")
    assert (result.records_inserted, result.records_updated, result.records_deleted) == (
        1,
        1,
        1,
    )
    assert "id" in world.spark.table(checker.tgt).columns
