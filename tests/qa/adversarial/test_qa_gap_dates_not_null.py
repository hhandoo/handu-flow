"""DATE values of 1582-10-05..14 in a NOT NULL column.

For a NOT NULL column Spark can simplify coalesce(d BETWEEN .., false) to a filter it pushes
down to Parquet. The pushed literals become java.sql.Date, which has no 1582-10-05..14, so
both bounds become 1582-10-15 and a row group with only such days is skipped.
Oracle: the source read with time travel, without any filter, as days since 1970.
"""

from __future__ import annotations

from typing import Any

import pytest
from hf_qa_helpers import World, latest_version
from pyspark.sql import DataFrame


def _rows(frame: DataFrame) -> list[tuple[Any, ...]]:
    return sorted(tuple(r) for r in frame.selectExpr("id", "unix_date(d) AS d", "v").collect())


def _source(world: World) -> list[tuple[Any, ...]]:
    version = latest_version(world.spark, world.src())
    reader = world.spark.read.format("delta").option("versionAsOf", version)
    return _rows(reader.table(world.src()))


def _target(world: World, load_type: str) -> list[tuple[Any, ...]]:
    frame = world.spark.table(world.tgt())
    return _rows(frame.where("__x_is_current") if load_type == "SCD_TYPE_2" else frame)


@pytest.mark.parametrize("load_type", ["INCREMENTAL_CDC", "SCD_TYPE_2"])
@pytest.mark.parametrize("null", ["NOT NULL", ""], ids=["not_null", "nullable"])
def test_gap_date_in_the_key(world: World, load_type: str, null: str) -> None:
    key = {"composite_key": ["id", "d"]}
    world.create_source(f"id INT {null}, d DATE {null}, v INT")
    # One commit, so one data file, per row.
    world.sql(f"INSERT INTO {world.src()} VALUES (1, DATE'1582-10-06', 1)")
    world.sql(f"INSERT INTO {world.src()} VALUES (2, DATE'2024-01-01', 2)")
    assert world.load(load_type, run_id="run-1", **key).success
    assert _target(world, load_type) == _source(world)

    world.sql(f"UPDATE {world.src()} SET v = 10 WHERE id = 1")
    world.sql(f"INSERT INTO {world.src()} VALUES (3, DATE'1582-10-08', 3)")
    assert len(_source(world)) == 3
    assert world.load(load_type, run_id="run-2", **key).success
    assert _target(world, load_type) == _source(world)


@pytest.mark.parametrize("null", ["NOT NULL", ""], ids=["not_null", "nullable"])
def test_gap_date_appended(world: World, null: str) -> None:
    world.create_source(f"id INT {null}, d DATE {null}, v INT")
    world.sql(f"INSERT INTO {world.src()} VALUES (1, DATE'2024-01-01', 1)")
    assert world.load("APPEND_LOAD", run_id="run-1").success
    world.sql(f"INSERT INTO {world.src()} VALUES (2, DATE'1582-10-06', 2)")
    assert world.load("APPEND_LOAD", run_id="run-2").success
    assert _target(world, "APPEND_LOAD") == _source(world)
