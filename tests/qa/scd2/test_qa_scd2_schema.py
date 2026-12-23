"""SCD_TYPE_2 and source schema changes: added, reordered, removed and retyped columns."""

from __future__ import annotations

import pytest
from hf_qa_helpers import World
from hf_qa_scd2_oracle import (
    IS_CURRENT,
    SCHEMA_CHANGE_INCOMPATIBLE,
    Scd2Harness,
    assert_clean,
    multiset_diff,
    versions_of,
)

from handuflow.platform.exceptions import HanduflowError

SCHEMA = "id INT, name STRING, city STRING"
ROWS = [(1, "ann", "x"), (2, "bob", "y"), (3, "cy", None), (4, "dee", "w")]


def test_added_null_column_and_reorder_create_no_versions(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """docs/load-types.md "Metadata columns": "Reordering source columns never looks like
    a change. A newly added column that is null does not change existing hashes."
    "Schema changes in the source": "An added column is added to the target. Rows loaded
    before it have NULL there."

    Between two loads the source gets a new column ``extra`` and its ``city`` column is
    moved first; every row is then rewritten by an identical UPDATE (pre/post images
    with extra NULL), and only key 2 gets a value in ``extra``. Only key 2 may get a new
    version; the target gains ``extra`` with NULL in every older row.
    """

    h = Scd2Harness(world, monkeypatch)
    src = world.create_source(SCHEMA, ROWS)
    assert_clean(h.load(expect_mode="INITIAL"), "initial")

    world.sql(f"ALTER TABLE {src} ADD COLUMNS (extra STRING)")
    world.sql(f"ALTER TABLE {src} ALTER COLUMN city FIRST")
    world.sql(f"UPDATE {src} SET name = name")
    world.sql(f"UPDATE {src} SET extra = 'v' WHERE id = 2")

    second = h.load(expect_mode="INCREMENTAL")
    assert_clean(second, "after add + reorder")
    assert (second.result.records_inserted, second.result.records_updated) == (1, 1)
    assert "extra" in world.spark.table(h.target).columns
    for key in (1, 3, 4):
        assert len(versions_of(second.rows, id=key)) == 1, f"key {key} got a version"
    assert [r["extra"] for r in versions_of(second.rows, id=2)] == [None, "v"]


def test_removed_column_stays_in_target_with_nulls(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """QA-REFUTES C26 for SCD_TYPE_2 (DROP COLUMN on a column-mapping source).

    docs/load-types.md "Schema changes in the source" (APPEND_LOAD, INCREMENTAL_CDC and
    SCD_TYPE_2): "A removed column stays in the target. Rows loaded after the removal
    have NULL there." A Delta column can only be dropped with column mapping, so the
    source uses delta.columnMapping.mode = 'name'.

    After ``DROP COLUMN city``, key 1 is updated and key 9 inserted. The load must
    succeed: ``city`` stays in the target, the new versions of keys 1 and 9 have NULL
    there, and every earlier version keeps its city value.
    """

    h = Scd2Harness(world, monkeypatch)
    src = world.src()
    world.sql(
        f"CREATE TABLE {src} ({SCHEMA}) USING DELTA TBLPROPERTIES ("
        "delta.enableChangeDataFeed = true, delta.columnMapping.mode = 'name', "
        "delta.minReaderVersion = 2, delta.minWriterVersion = 5)"
    )
    world.insert(SCHEMA, ROWS)
    assert_clean(h.load(expect_mode="INITIAL"), "initial")

    world.sql(f"ALTER TABLE {src} DROP COLUMN city")
    world.sql(f"UPDATE {src} SET name = 'ANN' WHERE id = 1")
    world.insert("id INT, name STRING", [(9, "new")])

    second = h.load(expect_mode="INCREMENTAL")
    assert_clean(second, "after DROP COLUMN")
    assert "city" in world.spark.table(h.target).columns
    assert [(r["name"], r["city"]) for r in versions_of(second.rows, id=1)] == [
        ("ann", "x"),
        ("ANN", None),
    ]
    assert [(r["name"], r["city"]) for r in versions_of(second.rows, id=9)] == [("new", None)]
    assert [r["city"] for r in versions_of(second.rows, id=2)] == ["y"]


def test_type_change_fails_before_the_target_is_written(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """docs/load-types.md "Schema changes in the source": "A type change of an existing
    column fails the load with SCHEMA_CHANGE_INCOMPATIBLE before anything is written to
    the target."

    The source is overwritten (overwriteSchema) with ``city`` as INT. The load fails with
    HF-LOAD-019; the target keeps its rows, schema, Delta version and sourceVersion.
    """

    h = Scd2Harness(world, monkeypatch)
    src = world.create_source(SCHEMA, ROWS)
    assert_clean(h.load(expect_mode="INITIAL"), "initial")
    before_rows, before_version = h.target_rows(), h.target_version()
    before_schema = world.spark.table(h.target).schema

    world.spark.createDataFrame(
        [(1, "ann", 7), (2, "bob", 8)], "id INT, name STRING, city INT"
    ).write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(src)

    with pytest.raises(HanduflowError) as error:
        h.run()
    assert error.value.code == SCHEMA_CHANGE_INCOMPATIBLE
    assert h.target_version() == before_version
    assert world.spark.table(h.target).schema == before_schema
    assert multiset_diff(before_rows, h.target_rows(), list(before_rows[0])) is None
    assert h.last_loaded() == h.loads[0].pinned
    assert sum(1 for r in h.target_rows() if r[IS_CURRENT]) == len(ROWS)


def test_column_removed_by_an_overwrite_stays_in_target_with_nulls(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """QA-REFUTES C26 for SCD_TYPE_2 (column removed by an overwriteSchema overwrite).

    docs/load-types.md "Schema changes in the source": "A removed column stays in the
    target. Rows loaded after the removal have NULL there." "Loading the target from
    staging" > "SCD_TYPE_2": "Upsert, hash differs from the current row: close the
    current row ... and insert a new current version"; "A newly added column that is
    null does not change existing hashes" (null fields are left out of the hash).

    The source (no column mapping) is overwritten with overwriteSchema and without
    ``city``; key 1 also changes name. The overwrite re-inserts every row, so every key
    is an upsert: keys whose city was set get a new version with NULL city, key 3 (city
    already NULL) keeps its version, and earlier versions keep their city.
    """

    h = Scd2Harness(world, monkeypatch)
    src = world.create_source(SCHEMA, ROWS)
    assert_clean(h.load(expect_mode="INITIAL"), "initial")

    world.spark.createDataFrame(
        [(1, "ANN"), (2, "bob"), (3, "cy"), (4, "dee")], "id INT, name STRING"
    ).write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(src)

    second = h.load(expect_mode="INCREMENTAL")
    assert_clean(second, "after an overwrite without city")
    assert "city" in world.spark.table(h.target).columns
    assert [(r["name"], r["city"]) for r in versions_of(second.rows, id=1)] == [
        ("ann", "x"),
        ("ANN", None),
    ]
    assert [(r["name"], r["city"]) for r in versions_of(second.rows, id=2)] == [
        ("bob", "y"),
        ("bob", None),
    ]
    assert [(r["name"], r["city"]) for r in versions_of(second.rows, id=3)] == [("cy", None)]
