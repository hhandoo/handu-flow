"""Unexpected source schema changes: nested field added, column order, type change, new
NULL columns of complex types.

docs/load-types.md "Schema changes in the source":
- "FULL_LOAD: the target takes the new schema."
- "APPEND_LOAD, INCREMENTAL_CDC and SCD_TYPE_2: An added column is added to the target.
  Rows loaded before it have NULL there. [...] A type change of an existing column fails the
  load with SCHEMA_CHANGE_INCOMPATIBLE before anything is written to the target."
"Metadata columns": "Reordering source columns never looks like a change." and "A newly
added column that is null does not change existing hashes."
"""

from __future__ import annotations

import pytest
from hf_qa_adversarial_oracle import (
    CHANGE_FEED_TYPES,
    IS_CURRENT,
    LOAD_TYPES,
    ROW_HASH,
    RUN_ID,
    SCHEMA_CHANGE_INCOMPATIBLE,
    assert_documented_hashes,
    assert_exact_rows,
    assert_types_match,
    business,
    data_operations,
    location,
    read_rows,
    schema_of,
)
from hf_qa_helpers import World, check_scd2_invariants, latest_version, table_property

from handuflow.platform.exceptions import HanduflowError


def _state(world: World, load_type: str) -> list[dict[str, object]]:
    rows = read_rows(world.spark, world.tgt())
    if load_type == "SCD_TYPE_2":
        assert check_scd2_invariants(rows, ["id"]) == []
        return [r for r in rows if r[IS_CURRENT]]
    return rows


# ------------------------------------------------------------------------------ C49

NESTED_SCHEMA = "id BIGINT, s STRUCT<a: INT>, note STRING"


@pytest.mark.parametrize("load_type", LOAD_TYPES)
def test_c49_nested_struct_field_added_to_the_source(world: World, load_type: str) -> None:
    """QA-DEFECT C49 for APPEND_LOAD / INCREMENTAL_CDC / SCD_TYPE_2 (FULL_LOAD is the
    control: "the target takes the new schema"). Docs quoted in the module docstring: an
    added column is added to the target with NULL for older rows; only a "type change of an
    existing column" is SCHEMA_CHANGE_INCOMPATIBLE. Adding the nested field s.b
    (ALTER TABLE ADD COLUMNS (s.b STRING), the additive change Delta's MERGE schema
    evolution and mergeSchema support) is an added column, not a type change; and as a null
    field it leaves the hashes of untouched rows unchanged.

    Expected after load 2: success; s has type struct<a:int,b:string> in the target; the
    target (current rows for SCD2) equals the source at V; untouched keys keep run-1 (SCD2:
    no new version); APPEND_LOAD appends only the new key.
    """

    spark = world.spark
    world.create_source(NESTED_SCHEMA)
    world.sql(
        f"INSERT INTO {world.src()} VALUES (1, named_struct('a', 1), 'x'), "
        f"(2, named_struct('a', 2), 'y'), (3, NULL, 'z')"
    )
    v1 = latest_version(spark, world.src())
    assert world.load(load_type, run_id="run-1").success
    loaded1 = read_rows(spark, world.tgt())

    world.sql(f"ALTER TABLE {world.src()} ADD COLUMNS (s.b STRING)")
    world.sql(f"UPDATE {world.src()} SET s = named_struct('a', 10, 'b', 'new') WHERE id = 1")
    world.sql(f"INSERT INTO {world.src()} VALUES (4, named_struct('a', 4, 'b', 'four'), 'w')")
    v2 = latest_version(spark, world.src())
    assert (
        schema_of(spark, world.src(), v2)["s"].dataType.simpleString() == "struct<a:int,b:string>"
    )

    result = world.load(load_type, run_id="run-2")
    assert result.success and result.source_version == v2
    columns = ["id", "s", "note"]
    assert_types_match(schema_of(spark, world.src(), v2), schema_of(spark, world.tgt()), columns)
    rows = read_rows(spark, world.tgt())
    if load_type == "APPEND_LOAD":
        old = read_rows(spark, world.src(), v1)
        new = [r for r in read_rows(spark, world.src(), v2) if r["id"] == 4]
        # rows loaded before the field existed read back with s.b NULL
        expected = [
            dict(r, s=None if r["s"] is None else {"a": r["s"]["a"], "b": None}) for r in old
        ]
        expected += [dict(r, s={"a": r["s"]["a"], "b": r["s"]["b"]}) for r in new]
        actual = [dict(r, s=None if r["s"] is None else r["s"].asDict()) for r in rows]
        assert_exact_rows(expected, actual, columns, label="APPEND nested field")
        return
    current = _state(world, load_type)
    assert_exact_rows(read_rows(spark, world.src(), v2), current, columns, label=load_type)
    if load_type != "FULL_LOAD":
        untouched = {r["id"]: r[ROW_HASH] for r in loaded1 if r["id"] in (2, 3)}
        assert {r["id"]: r[ROW_HASH] for r in current if r["id"] in (2, 3)} == untouched
        assert sorted(r["id"] for r in current if r[RUN_ID] == "run-2") == [1, 4]
    if load_type == "SCD_TYPE_2":
        assert len(rows) == 5


# ------------------------------------------------------------------------------ type change

TYPE_SCHEMA = "id BIGINT, v INT, note STRING"


@pytest.mark.parametrize("load_type", LOAD_TYPES)
def test_int_column_becomes_string_with_the_same_text(world: World, load_type: str) -> None:
    """docs/load-types.md "Schema changes in the source": FULL_LOAD "the target takes the
    new schema"; for the change-feed types "A type change of an existing column fails the
    load with SCHEMA_CHANGE_INCOMPATIBLE before anything is written to the target."

    v INT 1 becomes v STRING '1' (overwrite with overwriteSchema): a change that to_json
    would see as 1 -> "1". The change-feed types must fail with HF-LOAD-019, write no
    commit and keep handuflow.sourceVersion; FULL_LOAD reloads with the STRING type.
    """

    spark = world.spark
    world.create_source(TYPE_SCHEMA, [(1, 1, "a"), (2, -2147483648, "b")])
    v1 = latest_version(spark, world.src())
    assert world.load(load_type, run_id="run-1").success
    before = read_rows(spark, world.tgt())
    t1 = latest_version(spark, world.tgt())

    path = location(spark, world.src())
    (
        spark.read.format("delta")
        .load(path)
        .selectExpr("id", "CAST(v AS STRING) AS v", "note")
        .write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(path)
    )
    world.sql(f"REFRESH TABLE {world.src()}")
    v2 = latest_version(spark, world.src())
    if load_type == "FULL_LOAD":
        assert world.load(load_type, run_id="run-2").success
        rows = read_rows(spark, world.tgt())
        assert_exact_rows(read_rows(spark, world.src(), v2), rows, ["id", "v", "note"])
        assert schema_of(spark, world.tgt())["v"].dataType.simpleString() == "string"
        return
    with pytest.raises(HanduflowError) as caught:
        world.load(load_type, run_id="run-2")
    assert caught.value.code == SCHEMA_CHANGE_INCOMPATIBLE, caught.value
    assert latest_version(spark, world.tgt()) == t1, "a failed load must not commit"
    assert table_property(spark, world.tgt(), "handuflow.sourceVersion") == str(v1)
    after = read_rows(spark, world.tgt())
    assert_exact_rows(before, after, list(before[0].keys()), label="after the refused load")


# ------------------------------------------------------------------------------ added columns

ADD_SCHEMA = "id BIGINT, name STRING"
ADDED = (
    "m MAP<STRING, INT>, s STRUCT<x: INT, y: ARRAY<STRING>>, arr ARRAY<STRING>, "
    "dec DECIMAL(38,18), ts TIMESTAMP, bin BINARY"
)


@pytest.mark.parametrize("load_type", [t for t in CHANGE_FEED_TYPES if t != "APPEND_LOAD"])
def test_added_null_columns_of_complex_types_change_no_hash(world: World, load_type: str) -> None:
    """docs/load-types.md "Metadata columns": "A newly added column that is null does not
    change existing hashes"; "Schema changes": "An added column is added to the target. Rows
    loaded before it have NULL there."

    Load 1 on (id, name). Six NULL columns of complex and exact types (MAP, STRUCT, ARRAY,
    DECIMAL(38,18), TIMESTAMP, BINARY) are added and two keys are rewritten identically; load 2 must create no SCD2 version and rewrite no row.
    Then one new column gets a value for key 2; load 3 changes exactly key 2, and the target
    has every new column with the source's exact type and the documented hashes.
    """

    spark = world.spark
    world.create_source(ADD_SCHEMA, [(1, "one"), (2, "two"), (3, None)])
    assert world.load(load_type, run_id="run-1").success
    before = read_rows(spark, world.tgt())

    world.sql(f"ALTER TABLE {world.src()} ADD COLUMNS ({ADDED})")
    world.sql(f"UPDATE {world.src()} SET name = name WHERE id IN (1, 2)")
    r2 = world.load(load_type, run_id="run-2")
    assert r2.success
    after2 = read_rows(spark, world.tgt())
    assert "run-2" not in {r[RUN_ID] for r in after2}, "a NULL added column changed hashes"
    assert len(after2) == len(before)
    assert {r["id"]: r[ROW_HASH] for r in after2} == {r["id"]: r[ROW_HASH] for r in before}

    world.sql(
        f"UPDATE {world.src()} SET m = map('k', 1), s = named_struct('x', 1, 'y', array('q')) "
        f"WHERE id = 2"
    )
    v3 = latest_version(spark, world.src())
    r3 = world.load(load_type, run_id="run-3")
    assert r3.success and r3.source_version == v3
    source_rows = read_rows(spark, world.src(), v3)
    source_schema = schema_of(spark, world.src(), v3)
    columns = business(source_schema.fieldNames())
    assert_types_match(source_schema, schema_of(spark, world.tgt()), columns)
    current = _state(world, load_type)
    assert_exact_rows(source_rows, current, columns, label=load_type)
    assert sorted(r["id"] for r in current if r[RUN_ID] == "run-3") == [2]
    assert_documented_hashes(source_rows, source_schema, current, ["id"], columns, label="load 3")
    ops = data_operations(spark, world.tgt())
    assert ops.count("MERGE") >= 1


@pytest.mark.parametrize("load_type", CHANGE_FEED_TYPES)
def test_added_timestamp_ntz_column_is_added_to_the_target(world: World, load_type: str) -> None:
    """QA-DEFECT NEW-adversarial-4. docs/load-types.md "Schema changes in the source":
    "APPEND_LOAD, INCREMENTAL_CDC and SCD_TYPE_2: An added column is added to the target.
    Rows loaded before it have NULL there." CONFIGURATION.md lists timestamp_ntz among the
    supported types.

    A TIMESTAMP_NTZ column is added to the source (Delta needs the timestampNtz table
    feature on the source first; the source owner enables it). The target was created
    without that feature, and the MERGE / mergeSchema append that should add the column
    raises Delta's DELTA_FEATURES_REQUIRE_MANUAL_ENABLEMENT (a raw Py4JJavaError, after the
    staging table was written), on every run until someone alters the target by hand.
    Expected: load 2 succeeds, the target gets the column with type timestamp_ntz, older
    rows have NULL there and the changed / new keys carry the source's exact value.
    """

    spark = world.spark
    world.create_source(ADD_SCHEMA, [(1, "one"), (2, "two")])
    assert world.load(load_type, run_id="run-1").success
    old = read_rows(spark, world.tgt())
    world.sql(
        f"ALTER TABLE {world.src()} SET TBLPROPERTIES ('delta.feature.timestampNtz' = 'supported')"
    )
    world.sql(f"ALTER TABLE {world.src()} ADD COLUMNS (seen TIMESTAMP_NTZ)")
    world.sql(f"UPDATE {world.src()} SET seen = TIMESTAMP_NTZ'0001-01-01 00:00:00' WHERE id = 1")
    world.sql(
        f"INSERT INTO {world.src()} VALUES (3, 'three', TIMESTAMP_NTZ'9999-12-31 23:59:59.999999')"
    )
    v2 = latest_version(spark, world.src())

    result = world.load(load_type, run_id="run-2")
    assert result.success and result.source_version == v2
    source_schema = schema_of(spark, world.src(), v2)
    columns = ["id", "name", "seen"]
    assert_types_match(source_schema, schema_of(spark, world.tgt()), columns)
    if load_type == "APPEND_LOAD":
        expected = [dict(r, seen=None) for r in old] + [
            r for r in read_rows(spark, world.src(), v2) if r["id"] == 3
        ]
        assert_exact_rows(expected, read_rows(spark, world.tgt()), columns, label=load_type)
        return
    assert_exact_rows(
        read_rows(spark, world.src(), v2), _state(world, load_type), columns, label=load_type
    )
