"""Adversarial values through the snapshot-comparison path (a RESTORE in the source range).

docs/load-types.md "When the change feed cannot be trusted": with a RESTORE commit in
L+1 .. V, "INCREMENTAL_CDC and SCD_TYPE_2: compare the two snapshots on the key and the row
hash. A key that is new or whose hash changed becomes an upsert; a key that is gone becomes
a delete. APPEND_LOAD: rows present at V and not at L (EXCEPT ALL on the business columns)
are appended." The targets' content rules (exact copy of the source snapshot at V for
INCREMENTAL_CDC, current rows for SCD_TYPE_2, appended rows for APPEND_LOAD) still hold.
"""

from __future__ import annotations

import math

import pytest
from hf_qa_adversarial_data import (
    ADV_COLUMNS,
    ADV_SCHEMA,
    EMOJI,
    NFD_CAFE,
    counterpart_updates,
    initial_rows,
    new_rows,
)
from hf_qa_adversarial_oracle import (
    IS_CURRENT,
    KEYED_TYPES,
    assert_documented_hashes,
    assert_exact_rows,
    read_rows,
    schema_of,
    upsert_source,
    utc,
)
from hf_qa_helpers import World, check_scd2_invariants, latest_version
from pyspark.sql import Row


@pytest.mark.parametrize("load_type", KEYED_TYPES)
def test_snapshot_comparison_with_adversarial_values(world: World, load_type: str) -> None:
    """docs quoted in the module docstring. Load 1 (initial) of the 14 adversarial rows;
    then the counterpart updates and 3 new keys (v2), a junk commit (v3) and RESTORE TO v2
    (v4). Load 2 uses the snapshot comparison and must leave the target (current rows) equal
    to the source at v4, with the documented hashes, and change exactly the keys whose
    documented hash differs between v1 and v4.
    """

    spark = world.spark
    world.create_source(ADV_SCHEMA, initial_rows(long_strings=False))
    assert world.load(load_type, run_id="run-1").success
    v2 = upsert_source(world, ADV_SCHEMA, counterpart_updates() + new_rows())
    world.sql(f"DELETE FROM {world.src()} WHERE id < 6")
    world.sql(f"RESTORE TABLE {world.src()} TO VERSION AS OF {v2}")
    v4 = latest_version(spark, world.src())
    result = world.load(load_type, run_id="run-2")
    assert result.success and result.load_mode == "SNAPSHOT_COMPARISON"
    expected = read_rows(spark, world.src(), v4)
    rows = read_rows(spark, world.tgt())
    if load_type == "SCD_TYPE_2":
        assert check_scd2_invariants(rows, ["id"]) == []
        rows = [r for r in rows if r[IS_CURRENT]]
    assert_exact_rows(expected, rows, ADV_COLUMNS, label=f"{load_type} snapshot comparison")
    assert_documented_hashes(
        expected, schema_of(spark, world.src(), v4), rows, ["id"], ADV_COLUMNS, label=load_type
    )
    touched = sorted(r["id"] for r in rows if r["__x_run_id"] == "run-2")
    assert touched == [1, 2, 5, 7, 8, 10, 12, 14, 100, 101, 102], touched


APPEND_SCHEMA = (
    "id BIGINT, txt STRING, d DOUBLE, f FLOAT, ts TIMESTAMP, bin BINARY, "
    "arr ARRAY<STRING>, st STRUCT<a: DOUBLE, b: STRING>"
)
APPEND_COLUMNS = ["id", "txt", "d", "f", "ts", "bin", "arr", "st"]


def test_append_snapshot_comparison_appends_exact_values(world: World) -> None:
    """Regression for QA defect NEW-adversarial-6 (fixed). docs/load-types.md: APPEND_LOAD "Every row ever added to
    the source"; snapshot comparison: "rows present at V and not at L (EXCEPT ALL on the
    business columns) are appended" (module docstring).

    The rows appended through the snapshot comparison must be the source rows, value for
    value. A new row holds DOUBLE -0.0 (top level and inside a struct) and FLOAT -0.0, and
    no row at L equals it. EXCEPT ALL groups by every column, and Spark's grouping
    normalizes -0.0 to 0.0, so the appended row stores 0.0 (a different value, and a
    different __x_row_hash than the source row's documented hash).
    """

    spark = world.spark
    world.create_source(
        APPEND_SCHEMA, [(1, "base", 1.0, 1.0, utc(2024, 1, 1), b"\x00", ["a"], None)]
    )
    assert world.load("APPEND_LOAD", run_id="run-1").success
    world.insert(
        APPEND_SCHEMA,
        [
            (2, EMOJI, -0.0, -0.0, utc(1, 1, 1), b"", [None, ""], Row(a=-0.0, b=NFD_CAFE)),
            (3, None, float("nan"), float("-inf"), None, None, None, Row(a=None, b=None)),
        ],
    )
    v2 = latest_version(spark, world.src())
    world.insert(APPEND_SCHEMA, [(4, "junk", 4.0, 4.0, None, None, None, None)])
    world.sql(f"RESTORE TABLE {world.src()} TO VERSION AS OF {v2}")
    v4 = latest_version(spark, world.src())
    result = world.load("APPEND_LOAD", run_id="run-2")
    assert result.success and result.load_mode == "SNAPSHOT_COMPARISON"
    source = read_rows(spark, world.src(), v4)
    rows = read_rows(spark, world.tgt())
    new = [r for r in source if r["id"] in (2, 3)]
    assert math.copysign(1.0, next(r["d"] for r in new if r["id"] == 2)) < 0  # the premise
    assert_exact_rows(source, rows, APPEND_COLUMNS, label="APPEND snapshot comparison")
    assert_documented_hashes(
        new,
        schema_of(spark, world.src(), v4),
        [r for r in rows if r["id"] in (2, 3)],
        ["id"],
        APPEND_COLUMNS,
        label="appended",
    )
