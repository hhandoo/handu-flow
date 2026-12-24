"""INCREMENTAL_CDC and source schema changes.

docs/load-types.md, "Schema changes in the source" (APPEND_LOAD, INCREMENTAL_CDC and
SCD_TYPE_2):
- "An added column is added to the target. Rows loaded before it have NULL there."
- "A removed column stays in the target. Rows loaded after the removal have NULL there."
- "A type change of an existing column fails the load with SCHEMA_CHANGE_INCOMPATIBLE
  before anything is written to the target."
"""

from __future__ import annotations

from hf_qa_cdc_oracle import CdcChecker, expect_error, location, schema_types
from hf_qa_helpers import World

from handuflow.platform.exceptions import LoadErrors

SCHEMA = "id INT, name STRING, qty INT"
ROWS = [(i, f"n{i}", i * 10) for i in range(1, 11)]
MAPPED = (
    "TBLPROPERTIES (delta.enableChangeDataFeed = true, delta.columnMapping.mode = 'name', "
    "delta.minReaderVersion = 2, delta.minWriterVersion = 5)"
)


def _mapped_source(world: World) -> str:
    """A change-feed source with column mapping, so columns can be dropped or renamed."""

    world.sql(f"CREATE TABLE {world.src()} ({SCHEMA}) USING DELTA {MAPPED}")
    world.insert(SCHEMA, ROWS)
    return world.src()


def test_added_column(world: World) -> None:
    """docs/load-types.md, "Schema changes in the source": "An added column is added to
    the target. Rows loaded before it have NULL there." and "Metadata columns": "A newly
    added column that is null does not change existing hashes", so a same-value UPDATE of
    an old row after the column was added (postimage with the new column NULL) changes
    nothing.
    """

    world.create_source(SCHEMA, ROWS)
    checker = CdcChecker(world)
    checker.load(expect_mode="INITIAL")
    world.sql(f"ALTER TABLE {checker.src} ADD COLUMNS (extra STRING)")
    world.insert(f"{SCHEMA}, extra STRING", [(11, "n11", 110, "x11")])
    world.sql(f"UPDATE {checker.src} SET extra = 'e2' WHERE id = 2")
    world.sql(f"UPDATE {checker.src} SET name = name WHERE id = 3")

    result = checker.load(expect_mode="INCREMENTAL")
    assert (result.records_inserted, result.records_updated, result.records_deleted) == (
        1,
        1,
        0,
    )
    assert schema_types(world.spark, checker.tgt)["extra"] == "string"
    rows = {r[0]: r for r in checker.target_rows(["id", "extra"])}
    assert rows[2] == (2, "e2") and rows[11] == (11, "x11")
    assert all(rows[i][1] is None for i in (1, 3, 4, 5, 6, 7, 8, 9, 10))


def test_removed_column(world: World) -> None:
    """docs/load-types.md, "Schema changes in the source": "A removed column stays in the
    target. Rows loaded after the removal have NULL there." The column qty is dropped
    (ALTER TABLE DROP COLUMN, column mapping); then id 1 is updated, id 2 gets a
    same-value update (its hash no longer covers qty, so it is loaded again), id 11 is
    inserted and id 3 deleted. Rows not loaded again keep their qty.
    """

    _mapped_source(world)
    checker = CdcChecker(world)
    checker.load(expect_mode="INITIAL")
    src = checker.src
    world.sql(f"ALTER TABLE {src} DROP COLUMN qty")
    world.sql(f"UPDATE {src} SET name = 'u1' WHERE id = 1")
    world.sql(f"UPDATE {src} SET name = name WHERE id = 2")
    world.insert("id INT, name STRING", [(11, "n11")])
    world.sql(f"DELETE FROM {src} WHERE id = 3")

    result = checker.load(expect_mode="INCREMENTAL")
    assert (result.records_inserted, result.records_updated, result.records_deleted) == (
        1,
        2,
        1,
    )
    qty = dict(checker.target_rows(["id", "qty"]))
    assert qty[1] is None and qty[2] is None and qty[11] is None
    assert {i: qty[i] for i in range(4, 11)} == {i: i * 10 for i in range(4, 11)}


def test_renamed_column_keeps_target_equal_to_source(world: World) -> None:
    """Regression for QA defect NEW-cdc-1 (fixed). Invariant, not stated in docs ("Schema changes in the source"
    describes added and removed columns, not renames): docs/load-types.md,
    "INCREMENTAL_CDC": "After every load, the target's business columns hold exactly the
    source snapshot at V."

    After ALTER TABLE RENAME COLUMN name TO title (column mapping) the source's title
    holds the old name values of every row. A successful load must leave the target's
    title equal to the source for every row (or refuse the change with
    SCHEMA_CHANGE_INCOMPATIBLE and write nothing). Only the rows changed after the
    rename may have name NULL ("A removed column stays in the target. Rows loaded after
    the removal have NULL there.").
    """

    _mapped_source(world)
    checker = CdcChecker(world)
    checker.load(expect_mode="INITIAL")
    world.sql(f"ALTER TABLE {checker.src} RENAME COLUMN name TO title")
    world.sql(f"UPDATE {checker.src} SET title = 't1' WHERE id = 1")
    world.insert("id INT, title STRING, qty INT", [(11, "t11", 110)])

    checker.load_or_refuse([LoadErrors.SCHEMA_CHANGE_INCOMPATIBLE], expect_mode="INCREMENTAL")


def test_type_change_with_type_widening_fails_before_any_write(world: World) -> None:
    """docs/load-types.md, "Schema changes in the source": "A type change of an existing
    column fails the load with SCHEMA_CHANGE_INCOMPATIBLE before anything is written to
    the target." (qty INT -> BIGINT through Delta type widening; rows changed too.)
    """

    world.create_source(SCHEMA, ROWS)
    checker = CdcChecker(world)
    checker.load(expect_mode="INITIAL")
    world.sql(f"ALTER TABLE {checker.src} SET TBLPROPERTIES ('delta.enableTypeWidening' = 'true')")
    world.sql(f"ALTER TABLE {checker.src} ALTER COLUMN qty TYPE BIGINT")
    world.sql(f"UPDATE {checker.src} SET qty = 5000000000 WHERE id = 1")
    assert schema_types(world.spark, checker.src)["qty"] == "bigint"

    expect_error(checker, LoadErrors.SCHEMA_CHANGE_INCOMPATIBLE, staging=False)


def test_type_change_by_schema_overwrite_fails_before_any_write(world: World) -> None:
    """docs/load-types.md, "Schema changes in the source": a type change fails with
    SCHEMA_CHANGE_INCOMPATIBLE before anything is written to the target. Here the source
    is overwritten (same Delta table, overwriteSchema) with qty as STRING.
    """

    world.create_source(SCHEMA, ROWS)
    checker = CdcChecker(world)
    checker.load(expect_mode="INITIAL")
    frame = world.spark.createDataFrame(
        [(i, f"n{i}", str(i * 10)) for i in range(1, 11)], "id INT, name STRING, qty STRING"
    )
    frame.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
        location(world.spark, checker.src)
    )

    expect_error(checker, LoadErrors.SCHEMA_CHANGE_INCOMPATIBLE, staging=False)


def test_reordered_columns_do_not_look_like_a_change(world: World) -> None:
    """docs/load-types.md, "Metadata columns": "Reordering source columns never looks like
    a change." The source is overwritten with the same rows and its columns in another
    order (same Delta table, overwriteSchema); the load inserts, updates and deletes
    nothing.
    """

    world.create_source(SCHEMA, ROWS)
    checker = CdcChecker(world)
    checker.load(expect_mode="INITIAL")
    frame = world.spark.createDataFrame(
        [(i * 10, f"n{i}", i) for i in range(1, 11)], "qty INT, name STRING, id INT"
    )
    frame.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
        location(world.spark, checker.src)
    )
    assert world.spark.table(checker.src).columns == ["qty", "name", "id"]

    result = checker.load(expect_mode="INCREMENTAL")
    assert (result.records_inserted, result.records_updated, result.records_deleted) == (
        0,
        0,
        0,
    )


def test_dropped_and_added_again_column_is_refused(world: World) -> None:
    """Regression for QA defect NEW-cdc-1 (fixed), drop-and-add-again variant.
    docs/load-types.md, "Schema changes in the source", "Renamed columns": a column
    dropped and added again under the same name is NULL for every source row, which the
    change feed does not show, so INCREMENTAL_CDC refuses with SCHEMA_CHANGE_INCOMPATIBLE
    before anything is written.
    """

    _mapped_source(world)
    checker = CdcChecker(world)
    checker.load(expect_mode="INITIAL")
    world.sql(f"ALTER TABLE {checker.src} DROP COLUMN qty")
    world.sql(f"ALTER TABLE {checker.src} ADD COLUMNS (qty INT)")
    world.sql(f"UPDATE {checker.src} SET qty = 5 WHERE id = 1")

    error = expect_error(checker, LoadErrors.SCHEMA_CHANGE_INCOMPATIBLE, staging=False)
    assert "nextLoadMode" in str(error.context.get("recovery"))


def test_renamed_column_loads_with_the_documented_recovery(world: World) -> None:
    """Regression for QA defect NEW-cdc-1 (fixed): the recovery that SCHEMA_CHANGE_INCOMPATIBLE
    names for a rename (handuflow.nextLoadMode = 'SNAPSHOT_COMPARISON') loads the renamed
    column for every key. docs/load-types.md, "INCREMENTAL_CDC": "After every load, the
    target's business columns hold exactly the source snapshot at V."
    """

    _mapped_source(world)
    checker = CdcChecker(world)
    checker.load(expect_mode="INITIAL")
    world.sql(f"ALTER TABLE {checker.src} RENAME COLUMN name TO title")
    world.sql(f"UPDATE {checker.src} SET title = 't1' WHERE id = 1")
    expect_error(checker, LoadErrors.SCHEMA_CHANGE_INCOMPATIBLE, staging=False)

    world.sql(
        f"ALTER TABLE {checker.tgt} SET TBLPROPERTIES "
        "('handuflow.nextLoadMode' = 'SNAPSHOT_COMPARISON')"
    )
    result = world.load("INCREMENTAL_CDC", run_id="qa-run-recovery")
    assert result.success and result.load_mode == "SNAPSHOT_COMPARISON"
    source = {r["id"]: r["title"] for r in world.spark.table(checker.src).collect()}
    target = {r["id"]: (r["title"], r["name"]) for r in world.spark.table(checker.tgt).collect()}
    assert {key: value[0] for key, value in target.items()} == source
    assert {value[1] for value in target.values()} == {None}
