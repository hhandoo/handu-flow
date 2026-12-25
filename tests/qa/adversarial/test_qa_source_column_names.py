"""Column names that Delta allows only with column mapping (a space or one of ,;{}()=).

The staging table and the target are tables of their own: they need the mapping too.
"""

from __future__ import annotations

import pytest
from hf_qa_helpers import World, assert_same_rows, table_rows

MAPPED = "TBLPROPERTIES ('delta.columnMapping.mode' = 'name', delta.enableChangeDataFeed = true)"
LOAD_TYPES = ["FULL_LOAD", "APPEND_LOAD", "INCREMENTAL_CDC", "SCD_TYPE_2"]


def key_of(load_type: str, name: str) -> dict[str, str]:
    return {"primary_key": name} if load_type in ("INCREMENTAL_CDC", "SCD_TYPE_2") else {}


@pytest.mark.parametrize("load_type", LOAD_TYPES)
def test_a_source_with_such_names(world: World, load_type: str) -> None:
    src = world.src()
    world.sql(
        f"CREATE TABLE {src} (`customer id` INT, `a,b;c{{}}()=` STRING, "
        f"s STRUCT<`x y`: INT>) USING DELTA {MAPPED}"
    )
    for run in range(2):
        world.sql(f"INSERT INTO {src} VALUES ({run}, 'v{run}', named_struct('x y', {run}))")
        assert world.load(
            load_type, run_id=f"run-{run}", **key_of(load_type, "customer id")
        ).success
        assert_same_rows(
            table_rows(world.spark, src),
            table_rows(world.spark, world.tgt()),
            ["customer id", "a,b;c{}()=", "s"],
            label=load_type,
        )


@pytest.mark.parametrize("load_type", LOAD_TYPES)
def test_such_a_column_arrives_later(world: World, load_type: str) -> None:
    src = world.src()
    world.sql(f"CREATE TABLE {src} (id INT) USING DELTA {MAPPED}")
    world.sql(f"INSERT INTO {src} VALUES (1)")
    assert world.load(load_type, run_id="run-1", **key_of(load_type, "id")).success
    world.sql(f"ALTER TABLE {src} ADD COLUMN `customer name` STRING")
    world.sql(f"INSERT INTO {src} VALUES (2, 'b')")
    for run in ("run-2", "run-3"):
        assert world.load(load_type, run_id=run, **key_of(load_type, "id")).success
    assert_same_rows(
        table_rows(world.spark, src),
        table_rows(world.spark, world.tgt()),
        ["id", "customer name"],
        label=load_type,
    )


def test_other_tables_do_not_get_the_mapping(world: World) -> None:
    world.create_source("id INT, name STRING", [(1, "a")])
    assert world.load("FULL_LOAD", run_id="run-1").success
    properties = world.spark.sql(f"DESCRIBE DETAIL {world.tgt()}").first()["properties"]
    assert "delta.columnMapping.mode" not in properties
