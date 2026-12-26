"""APPEND_LOAD schema changes in the source: added, removed (C26) and retyped columns, and
enforce_schema (C43 control on the change-feed path).

Contract: docs/load-types.md "Schema changes in the source": "APPEND_LOAD, INCREMENTAL_CDC
and SCD_TYPE_2: An added column is added to the target. Rows loaded before it have NULL
there. A removed column stays in the target. Rows loaded after the removal have NULL
there. A type change of an existing column fails the load with
SCHEMA_CHANGE_INCOMPATIBLE before anything is written to the target.
feed_specs.enforce_schema, when set, selects and casts the change set to its fields before
staging. It works the same way for every load type."
"""

from __future__ import annotations

import pytest
from hf_qa_append_oracle import (  # noqa: F401 - fast_file_listing is an autouse fixture
    METADATA_TYPES,
    SV,
    column_types,
    error_code,
    fast_file_listing,
    history,
    latest,
    operations_after,
    properties,
    sha256_row,
    snapshot_rows,
    with_version,
)
from hf_qa_helpers import World, assert_same_rows, table_rows

from handuflow.data_flow_manager.dataclass.enforce_schema import EnforceSchema
from handuflow.data_flow_manager.dataclass.schema_field import SchemaField
from handuflow.platform.exceptions import DataFlowError

SCHEMA = "id INT, name STRING"
WIDE = "id INT, name STRING, extra STRING"
COLUMN_MAPPING = (
    "TBLPROPERTIES (delta.enableChangeDataFeed = true, 'delta.columnMapping.mode' = 'name', "
    "'delta.minReaderVersion' = '2', 'delta.minWriterVersion' = '5')"
)


def _load_outcome(world: World, run_id: str, **specs):
    """(result, error): the error a load raised, so the target can be checked before the
    outcome is asserted."""

    try:
        return world.load("APPEND_LOAD", run_id=run_id, **specs), None
    except Exception as error:  # noqa: BLE001 - asserted by the caller
        return None, error


def _describe(error: BaseException | None) -> str:
    if error is None:
        return ""
    cause = getattr(error, "cause", None)
    return f"{error_code(error)} {error} (cause: {type(cause).__name__}: {str(cause)[:300]})"


def test_added_column_is_added_and_earlier_rows_keep_null_and_their_hash(world: World) -> None:
    """An added source column is added to the target; earlier rows have NULL there.

    docs/load-types.md, "Schema changes in the source" (module docstring) and "Metadata
    columns": "A newly added column that is null does not change existing hashes." The
    new rows' __x_row_hash covers the new column (sorted names, JSON without nulls).
    """

    spark = world.spark
    world.create_source(SCHEMA, [(1, "a"), (2, "b")])
    world.load("APPEND_LOAD", run_id="run-0")
    base = latest(spark, world.src())
    old_hashes = {r["id"]: r["__x_row_hash"] for r in table_rows(spark, world.tgt())}
    target_before = latest(spark, world.tgt())

    world.sql(f"ALTER TABLE {world.src()} ADD COLUMNS (extra STRING)")
    world.insert(WIDE, [(3, "c", "x3")])
    world.insert(WIDE, [(4, "d", None)])
    v3, version = latest(spark, world.src()) - 1, latest(spark, world.src())

    result = world.load("APPEND_LOAD", run_id="run-1")

    assert result.success and result.records_inserted == 2
    assert column_types(spark, world.tgt()) == {
        "id": "int",
        "name": "string",
        "extra": "string",
        **METADATA_TYPES,
    }
    columns = ["id", "name", "extra"]
    expected = with_version(snapshot_rows(spark, world.src(), base, columns), base) + [
        {"id": 3, "name": "c", "extra": "x3", SV: v3},
        {"id": 4, "name": "d", "extra": None, SV: version},
    ]
    actual = table_rows(spark, world.tgt())
    assert_same_rows(expected, actual, [*columns, SV], label="target")
    hashes = {r["id"]: r["__x_row_hash"] for r in actual}
    assert {k: hashes[k] for k in old_hashes} == old_hashes
    by_id = {r["id"]: r for r in actual}
    assert hashes[3] == sha256_row(by_id[3], columns)
    assert hashes[4] == sha256_row({"id": 4, "name": "d"}, ["id", "name"])
    assert operations_after(spark, world.tgt(), target_before)[0] == "WRITE"


def test_removed_column_as_first_change_after_l_stays_in_the_target(world: World) -> None:
    """QA-REFUTES C26 (partly): a DROP COLUMN that is the first commit after L loads, and the
    removed column stays in the target with NULL for the rows loaded after the removal.

    docs/load-types.md, "Schema changes in the source": "A removed column stays in the
    target. Rows loaded after the removal have NULL there."
    """

    spark = world.spark
    world.sql(f"CREATE TABLE {world.src()} ({WIDE}) USING DELTA {COLUMN_MAPPING}")
    world.insert(WIDE, [(1, "a", "e1"), (2, "b", "e2")])
    world.load("APPEND_LOAD", run_id="run-0")
    base = latest(spark, world.src())
    world.sql(f"ALTER TABLE {world.src()} DROP COLUMN extra")
    world.insert(SCHEMA, [(3, "c")])
    version = latest(spark, world.src())

    result, error = _load_outcome(world, "run-1")

    assert error is None, _describe(error)
    assert result.records_inserted == 1
    assert "extra" in column_types(spark, world.tgt())
    columns = ["id", "name", "extra"]
    expected = with_version(snapshot_rows(spark, world.src(), base, columns), base)
    assert sorted((r["id"], r["extra"]) for r in expected) == [(1, "e1"), (2, "e2")]
    expected.append({"id": 3, "name": "c", "extra": None, SV: version})
    assert_same_rows(expected, table_rows(spark, world.tgt()), [*columns, SV], label="target")


def test_removed_column_after_older_commits_in_the_range_stays_in_the_target(
    world: World,
) -> None:
    """Regression for QA defect C26 (fixed): a DROP COLUMN with an older-schema commit earlier in L+1..V fails as
    CHANGE_FEED_UNAVAILABLE (Delta refuses the batch change feed across the drop), so the
    documented "removed column stays" behaviour is never reached and the recovery advice
    is to drop the target.

    docs/load-types.md, "Schema changes in the source": "A removed column stays in the
    target. Rows loaded after the removal have NULL there." Expected: rows 3 and 4 are
    appended once; row 4 (inserted after the removal) has NULL in extra; row 3 keeps
    either its value or NULL; the rows loaded before keep theirs.
    """

    spark = world.spark
    world.sql(f"CREATE TABLE {world.src()} ({WIDE}) USING DELTA {COLUMN_MAPPING}")
    world.insert(WIDE, [(1, "a", "e1"), (2, "b", "e2")])
    world.load("APPEND_LOAD", run_id="run-0")
    target_before = history(spark, world.tgt())
    world.insert(WIDE, [(3, "c", "e3")])
    world.sql(f"ALTER TABLE {world.src()} DROP COLUMN extra")
    world.insert(SCHEMA, [(4, "d")])

    result, error = _load_outcome(world, "run-1")

    if error is not None:
        assert history(spark, world.tgt()) == target_before, "a failed load wrote the target"
    assert error is None, _describe(error)
    actual = {r["id"]: r for r in table_rows(spark, world.tgt())}
    assert sorted(actual) == [1, 2, 3, 4]
    assert (actual[1]["extra"], actual[2]["extra"], actual[4]["extra"]) == ("e1", "e2", None)
    assert actual[3]["name"] == "c" and actual[3]["extra"] in (None, "e3")
    assert result.records_inserted == 2


def test_overwrite_that_removes_a_column_mid_range_appends_its_rows(world: World) -> None:
    """Regression for QA defect C26 (fixed) (overwrite variant): an overwrite with overwriteSchema that drops a
    column, preceded by an older-schema insert in L+1..V, fails as CHANGE_FEED_UNAVAILABLE.

    docs/load-types.md, APPEND_LOAD: "An overwrite of the source shows up as a delete of
    every old row and an insert of every new row, so its rows are appended again."
    "Schema changes": "A removed column stays in the target. Rows loaded after the
    removal have NULL there."
    """

    spark = world.spark
    world.create_source(WIDE, [(1, "a", "e1"), (2, "b", "e2")])
    world.load("APPEND_LOAD", run_id="run-0")
    target_before = history(spark, world.tgt())
    world.insert(WIDE, [(3, "c", "e3")])
    (
        spark.createDataFrame([(1, "a"), (5, "z")], SCHEMA)
        .write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(world.src())
    )
    world.insert(SCHEMA, [(6, "y")])

    result, error = _load_outcome(world, "run-1")

    if error is not None:
        assert history(spark, world.tgt()) == target_before, "a failed load wrote the target"
    assert error is None, _describe(error)
    actual = table_rows(spark, world.tgt())
    assert sorted(r["id"] for r in actual) == [1, 1, 2, 3, 5, 6]
    loaded_now = [r for r in actual if r["__x_run_id"] == "run-1" and r["id"] != 3]
    assert [r["extra"] for r in loaded_now] == [None, None, None]
    assert result.records_inserted == 4


def test_type_change_fails_before_anything_is_written(world: World) -> None:
    """A retyped source column: SCHEMA_CHANGE_INCOMPATIBLE (HF-LOAD-019), target unchanged.

    docs/load-types.md, "Schema changes in the source": "A type change of an existing
    column fails the load with SCHEMA_CHANGE_INCOMPATIBLE before anything is written to
    the target."
    """

    spark = world.spark
    world.create_source(SCHEMA, [(1, "a")])
    world.load("APPEND_LOAD", run_id="run-0")
    target_history = history(spark, world.tgt())
    rows = table_rows(spark, world.tgt())
    props = properties(spark, world.tgt())
    (
        spark.createDataFrame([(1, 7), (2, 8)], "id INT, name INT")
        .write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(world.src())
    )

    with pytest.raises(DataFlowError) as excinfo:
        world.load("APPEND_LOAD", run_id="run-1")

    assert error_code(excinfo.value) == "HF-LOAD-019"
    assert history(spark, world.tgt()) == target_history
    assert table_rows(spark, world.tgt()) == rows
    assert properties(spark, world.tgt()) == props


def test_enforce_schema_field_added_after_l_on_the_change_feed_path(world: World) -> None:
    """enforce_schema selects/casts the change set; a field added after L is added to the
    target with NULL for earlier rows (the change-feed control for C43).

    docs/load-types.md, "Schema changes in the source" (module docstring).
    """

    spark = world.spark
    world.create_source("id INT, name STRING, note STRING", [(1, "a", "n1"), (2, "b", "n2")])
    fields = [SchemaField("id", "long"), SchemaField("name", "string")]
    world.load("APPEND_LOAD", run_id="run-0", enforce_schema=EnforceSchema("struct", fields))
    base = latest(spark, world.src())
    assert column_types(spark, world.tgt()) == {"id": "bigint", "name": "string", **METADATA_TYPES}

    world.sql(f"ALTER TABLE {world.src()} ADD COLUMNS (extra STRING)")
    world.insert("id INT, name STRING, note STRING, extra STRING", [(3, "c", "n3", "x3")])
    version = latest(spark, world.src())
    wider = EnforceSchema("struct", [*fields, SchemaField("extra", "string")])

    result = world.load("APPEND_LOAD", run_id="run-1", enforce_schema=wider)

    assert result.load_mode == "INCREMENTAL" and result.records_inserted == 1
    assert column_types(spark, world.tgt()) == {
        "id": "bigint",
        "name": "string",
        "extra": "string",
        **METADATA_TYPES,
    }
    columns = ["id", "name", "extra"]
    expected = with_version(snapshot_rows(spark, world.src(), base, columns), base)
    expected.append({"id": 3, "name": "c", "extra": "x3", SV: version})
    assert_same_rows(expected, table_rows(spark, world.tgt()), [*columns, SV], label="target")


def test_rename_after_older_commits_in_the_range_keeps_the_values(world: World) -> None:
    """Regression for QA defect C26 (fixed), rename variant. docs/load-types.md, "Schema
    changes in the source", "Renamed columns": for APPEND_LOAD the new name is an added
    column and the old name a removed one; the rows a load appends after the rename,
    including rows inserted before it within the range, have their value under the new
    name (never NULL in both).
    """

    spark = world.spark
    world.sql(f"CREATE TABLE {world.src()} ({SCHEMA}) USING DELTA {COLUMN_MAPPING}")
    world.insert(SCHEMA, [(1, "a"), (2, "b")])
    world.load("APPEND_LOAD", run_id="run-0")
    world.insert(SCHEMA, [(3, "c")])
    world.sql(f"ALTER TABLE {world.src()} RENAME COLUMN name TO title")
    world.insert("id INT, title STRING", [(4, "d")])

    result, error = _load_outcome(world, "run-1")

    assert error is None, _describe(error)
    assert result.records_inserted == 2
    rows = {r["id"]: (r["name"], r["title"]) for r in table_rows(spark, world.tgt())}
    assert rows == {1: ("a", None), 2: ("b", None), 3: (None, "c"), 4: (None, "d")}
