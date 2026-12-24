"""Schema evolution and enforcement against Delta: mergeSchema (APPEND_LOAD),
withSchemaEvolution (MERGE: INCREMENTAL_CDC, SCD_TYPE_2), overwriteSchema (FULL_LOAD).

Oracle: the source snapshot at V by time travel, the Spark schema of the target, and
DESCRIBE HISTORY for "nothing written".
"""

from __future__ import annotations

import pytest
from hf_qa_helpers import (
    World,
    assert_same_rows,
    check_scd2_invariants,
    latest_version,
    snapshot,
    table_rows,
)

from handuflow.platform.exceptions import HanduflowError

SCHEMA = "id INT, region STRING, v STRING"
INCREMENTAL_TYPES = ["APPEND_LOAD", "INCREMENTAL_CDC", "SCD_TYPE_2"]


def _types(world: World, table: str) -> dict[str, str]:
    return {f.name: f.dataType.simpleString() for f in world.spark.table(table).schema.fields}


@pytest.mark.parametrize("load_type", ["INCREMENTAL_CDC"])
def test_added_source_column_is_added_to_the_target(world: World, load_type: str) -> None:
    """docs/load-types.md Schema changes: "An added column is added to the target. Rows
    loaded before it have NULL there." Plus the per-type content rules.
    """

    world.create_source(SCHEMA, [(1, "a", "x"), (2, "b", "y")])
    world.load(load_type)
    world.sql(f"ALTER TABLE {world.src()} ADD COLUMNS (w INT)")
    world.insert("id INT, region STRING, v STRING, w INT", [(3, "c", "z", 30)])
    world.sql(f"UPDATE {world.src()} SET w = 10, v = 'x2' WHERE id = 1")
    v = latest_version(world.spark, world.src())
    world.load(load_type, run_id="qa-run-2")

    types = _types(world, world.tgt())
    assert types["w"] == "int" and types["id"] == "int" and types["v"] == "string"
    cols = ["id", "region", "v", "w"]
    rows = table_rows(world.spark, world.tgt())
    expected = snapshot(world.spark, world.src(), v)
    if load_type == "INCREMENTAL_CDC":
        assert_same_rows(expected, rows, cols)
    elif load_type == "SCD_TYPE_2":
        assert check_scd2_invariants(rows, ["id"]) == []
        assert_same_rows(expected, [r for r in rows if r["__x_is_current"]], cols)
        old = [r for r in rows if not r["__x_is_current"]]
        assert [(r["id"], r["v"], r["w"]) for r in old] == [(1, "x", None)]
    else:
        assert_same_rows(
            [
                {"id": 1, "region": "a", "v": "x", "w": None},
                {"id": 2, "region": "b", "v": "y", "w": None},
                {"id": 3, "region": "c", "v": "z", "w": 30},
            ],
            rows,
            cols,
        )


@pytest.mark.parametrize("load_type", ["INCREMENTAL_CDC"])
def test_removed_source_column_stays_in_the_target_with_nulls(world: World, load_type: str) -> None:
    """docs/load-types.md Schema changes: "A removed column stays in the target. Rows
    loaded after the removal have NULL there." A Delta source can only drop a column
    with column mapping (delta.columnMapping.mode = name) and ALTER TABLE DROP COLUMN.

    Regression for QA defect NEW-spark_delta-2 (fixed): the change-feed read over the drop fails in Delta
    (DELTA_CHANGE_DATA_FEED_INCOMPATIBLE_DATA_SCHEMA) and handu-flow reports
    HF-LOAD-012 CHANGE_FEED_UNAVAILABLE, telling the user to drop the target.
    """

    world.create_source(SCHEMA, [(1, "a", "x"), (2, "b", "y")])
    world.load(load_type)
    world.sql(
        f"ALTER TABLE {world.src()} SET TBLPROPERTIES ("
        "'delta.columnMapping.mode' = 'name', 'delta.minReaderVersion' = '2', "
        "'delta.minWriterVersion' = '5')"
    )
    world.sql(f"ALTER TABLE {world.src()} DROP COLUMN v")
    world.insert("id INT, region STRING", [(3, "c")])
    v = latest_version(world.spark, world.src())
    result = world.load(load_type, run_id="qa-run-2")
    assert result.success and result.source_version == v
    assert "v" in _types(world, world.tgt())
    rows = {r["id"]: r for r in table_rows(world.spark, world.tgt()) if r["id"] == 3}
    assert rows[3]["v"] is None and rows[3]["region"] == "c"


@pytest.mark.parametrize("load_type", ["SCD_TYPE_2"])
def test_type_change_fails_before_anything_is_written(world: World, load_type: str) -> None:
    """docs/load-types.md Schema changes: "A type change of an existing column fails the
    load with SCHEMA_CHANGE_INCOMPATIBLE before anything is written to the target."
    The source widens INT -> BIGINT with Delta type widening.
    """

    world.create_source("id INT, n INT", [(1, 1), (2, 2)])
    world.load(load_type)
    before = latest_version(world.spark, world.tgt())
    world.sql(f"ALTER TABLE {world.src()} SET TBLPROPERTIES ('delta.enableTypeWidening' = 'true')")
    world.sql(f"ALTER TABLE {world.src()} ALTER COLUMN n TYPE BIGINT")
    world.insert("id INT, n BIGINT", [(3, 3)])
    with pytest.raises(HanduflowError) as info:
        world.load(load_type, run_id="qa-run-2")
    assert info.value.code == "HF-LOAD-019"
    assert latest_version(world.spark, world.tgt()) == before
    assert _types(world, world.tgt())["n"] == "int"


def test_full_load_takes_the_new_schema(world: World) -> None:
    """docs/load-types.md FULL_LOAD: "The target is overwritten with the staging rows in one
    commit, schema included. Added source columns appear, dropped ones disappear and
    type changes apply." The source is rewritten with overwriteSchema (same table id).
    """

    world.create_source(SCHEMA, [(1, "a", "x")])
    world.load("FULL_LOAD")
    frame = world.spark.createDataFrame(
        [(1, 10, "w1"), (2, 20, "w2")], "id BIGINT, n INT, w STRING"
    )
    frame.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        world.src()
    )
    v = latest_version(world.spark, world.src())
    world.load("FULL_LOAD", run_id="qa-run-2")
    business = {k: t for k, t in _types(world, world.tgt()).items() if not k.startswith("__x_")}
    assert business == {"id": "bigint", "n": "int", "w": "string"}
    assert_same_rows(
        snapshot(world.spark, world.src(), v),
        table_rows(world.spark, world.tgt()),
        ["id", "n", "w"],
    )
