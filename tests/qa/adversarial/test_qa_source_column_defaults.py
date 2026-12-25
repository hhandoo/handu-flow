"""A source whose columns carry properties of the source table only (a DEFAULT, a generated
or an identity column): every load type must load its rows. The target and the staging table
are new tables, so such a property must not be copied to them."""

from __future__ import annotations

import pytest
from hf_qa_helpers import World, assert_same_rows, table_rows

SHAPES = {
    "default": (
        "id INT, c INT",
        "TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'supported', "
        "delta.enableChangeDataFeed = true)",
        "ALTER COLUMN c SET DEFAULT 7",
    ),
    "generated": (
        "id INT, c INT GENERATED ALWAYS AS (id + 1)",
        "TBLPROPERTIES (delta.enableChangeDataFeed = true)",
        None,
    ),
    "identity": (
        "id INT, c BIGINT GENERATED ALWAYS AS IDENTITY",
        "TBLPROPERTIES (delta.enableChangeDataFeed = true)",
        None,
    ),
}


@pytest.mark.parametrize("load_type", ["FULL_LOAD", "APPEND_LOAD", "INCREMENTAL_CDC", "SCD_TYPE_2"])
@pytest.mark.parametrize("shape", SHAPES)
def test_every_load_type(world: World, shape: str, load_type: str) -> None:
    columns, properties, alter = SHAPES[shape]
    src, tgt = world.src(), world.tgt()
    world.sql(f"CREATE TABLE {src} ({columns}) USING DELTA {properties}")
    if alter:
        world.sql(f"ALTER TABLE {src} {alter}")
    key = {"primary_key": "id"} if load_type in ("INCREMENTAL_CDC", "SCD_TYPE_2") else {}
    for run, first in enumerate((1, 3)):
        world.sql(f"INSERT INTO {src} (id) VALUES ({first}), ({first + 1})")
        assert world.load(load_type, run_id=f"run-{run}", **key).success
        expected = table_rows(world.spark, src)
        assert all(row["c"] is not None for row in expected)
        assert_same_rows(expected, table_rows(world.spark, tgt), ["id", "c"], label=load_type)
    # The target takes ordinary writes: nothing of the source's column property came along.
    world.sql(f"INSERT INTO {tgt} (id, c) VALUES (99, 1)")
