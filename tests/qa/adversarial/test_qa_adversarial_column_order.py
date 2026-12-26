"""Source column order changed between loads (column-order independence).

docs/load-types.md "Metadata columns": "The row hash covers the business columns in sorted
column-name order [...] So: Reordering source columns never looks like a change."
"""

from __future__ import annotations

import pytest
from hf_qa_adversarial_oracle import (
    IS_CURRENT,
    LOAD_TYPES,
    ROW_HASH,
    RUN_ID,
    assert_exact_rows,
    location,
    read_rows,
)
from hf_qa_helpers import World, check_scd2_invariants, latest_version


def _state(world: World, load_type: str) -> list[dict[str, object]]:
    rows = read_rows(world.spark, world.tgt())
    if load_type == "SCD_TYPE_2":
        assert check_scd2_invariants(rows, ["id"]) == []
        return [r for r in rows if r[IS_CURRENT]]
    return rows


ORDER_SCHEMA = "id BIGINT, a STRING, b STRING, n INT"


@pytest.mark.parametrize("load_type", LOAD_TYPES)
def test_source_column_order_changes_between_loads(world: World, load_type: str) -> None:
    """docs/load-types.md "Metadata columns": "Reordering source columns never looks like a
    change." Invariant, not stated in docs: columns are matched by name, so two STRING
    columns that swap positions never swap values in the target.

    Load 1; the source is reordered in place (ALTER COLUMN b FIRST, ALTER COLUMN n AFTER b:
    b, n, id, a), key 2 changes column a and key 4 is inserted; load 2 must apply only those
    (SCD2: two new versions; CDC: 1 insert, 1 update) with every value in its own column.
    For the keyed types, load 3 follows an overwrite of the source with the original rows
    in yet another column order (a, id, n, b) and must change nothing.
    """

    spark = world.spark
    world.create_source(ORDER_SCHEMA, [(1, "a1", "b1", 1), (2, "a2", "b2", 2), (3, "a3", "b3", 3)])
    assert world.load(load_type, run_id="run-1").success
    loaded1 = {r["id"]: r for r in read_rows(spark, world.tgt())}

    world.sql(f"ALTER TABLE {world.src()} ALTER COLUMN b FIRST")
    world.sql(f"ALTER TABLE {world.src()} ALTER COLUMN n AFTER b")
    assert spark.table(world.src()).columns == ["b", "n", "id", "a"]
    world.sql(f"UPDATE {world.src()} SET a = 'a2x' WHERE id = 2")
    world.sql(f"INSERT INTO {world.src()} (id, a, b, n) VALUES (4, 'a4', 'b4', 4)")
    v2 = latest_version(spark, world.src())
    result = world.load(load_type, run_id="run-2")
    assert result.success and result.source_version == v2
    columns = ["id", "a", "b", "n"]
    rows = read_rows(spark, world.tgt())
    by_id = {}
    for r in rows:
        by_id.setdefault(r["id"], []).append(r)
    assert all(r["a"].startswith("a") and r["b"].startswith("b") for r in rows), rows
    if load_type == "APPEND_LOAD":
        expected = [
            *loaded1.values(),
            *(r for r in read_rows(spark, world.src(), v2) if r["id"] == 4),
        ]
        assert_exact_rows(expected, rows, columns, label="APPEND after reorder")
        return
    current = _state(world, load_type)
    assert_exact_rows(read_rows(spark, world.src(), v2), current, columns, label=load_type)
    if load_type == "FULL_LOAD":
        return
    assert sorted(r["id"] for r in current if r[RUN_ID] == "run-2") == [2, 4]
    assert {r["id"]: r[ROW_HASH] for r in current if r["id"] in (1, 3)} == {
        k: loaded1[k][ROW_HASH] for k in (1, 3)
    }
    if load_type == "INCREMENTAL_CDC":
        assert (result.records_inserted, result.records_updated) == (1, 1)

    before = read_rows(spark, world.tgt())
    path = location(spark, world.src())
    (
        spark.read.format("delta")
        .load(path)
        .select("a", "id", "n", "b")
        .write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(path)
    )
    world.sql(f"REFRESH TABLE {world.src()}")
    assert spark.table(world.src()).columns == ["a", "id", "n", "b"]
    r3 = world.load(load_type, run_id="run-3")
    assert r3.success
    after = read_rows(spark, world.tgt())
    assert "run-3" not in {r[RUN_ID] for r in after}
    assert_exact_rows(before, after, list(before[0].keys()), label="overwrite in a new order")
