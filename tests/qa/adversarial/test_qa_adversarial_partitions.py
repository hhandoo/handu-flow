"""feed_specs.partition_columns over adversarial values.

CONFIGURATION.md "feed_specs": "partition_columns: Optional list; the target is partitioned
by these columns." docs/load-types.md: FULL_LOAD "An exact copy of the source";
INCREMENTAL_CDC "After every load, the target's business columns hold exactly the source
snapshot at V"; step 8 "Apply partition_columns". Partitioning is a physical layout, so it
must not change any value: '' must stay '' (not NULL), path-hostile text must survive, and
TIMESTAMP partition values must keep their instants when the session time zone changes.
"""

from __future__ import annotations

from collections.abc import Callable

import pytest
from hf_qa_adversarial_data import EMOJI, NFC_CAFE, NFD_CAFE
from hf_qa_adversarial_oracle import (
    assert_documented_hashes,
    assert_exact_rows,
    overwrite_identical,
    read_rows,
    schema_of,
    utc,
)
from hf_qa_helpers import World, latest_version

SetConf = Callable[[str, str | None], None]
PART_SCHEMA = "id BIGINT, region STRING, amount INT"
REGIONS = [
    None,
    " ",
    "\t",
    EMOJI,
    "a/b",
    "x=y",
    "%2F",
    "50%",
    NFC_CAFE,
    NFD_CAFE,
    "..",
    "a b",
    "k" * 200,
]


@pytest.mark.parametrize("load_type", ["FULL_LOAD", "INCREMENTAL_CDC"])
def test_partition_values_with_hostile_text_survive(world: World, load_type: str) -> None:
    """docs quoted in the module docstring (exact copy / exact snapshot at V).

    The target is partitioned by a STRING column whose values are NULL, whitespace, ZWJ
    emoji, '/', '=', '%', NFC and NFD forms, '..', a space and a 200-character value. Every
    value reads back exactly and each row keeps the documented hash.
    """

    spark = world.spark
    rows = [(n, region, n) for n, region in enumerate(REGIONS)]
    world.create_source(PART_SCHEMA, rows)
    v = latest_version(spark, world.src())
    assert world.load(load_type, partition_columns=["region"]).success
    detail = spark.sql(f"DESCRIBE DETAIL {world.tgt()}").first()
    assert list(detail["partitionColumns"]) == ["region"]
    source = read_rows(spark, world.src(), v)
    target = read_rows(spark, world.tgt())
    columns = ["id", "region", "amount"]
    assert_exact_rows(source, target, columns, label=f"{load_type} partitioned")
    assert_documented_hashes(source, schema_of(spark, world.src(), v), target, ["id"], columns)


@pytest.mark.parametrize("load_type", ["FULL_LOAD", "INCREMENTAL_CDC"])
def test_empty_string_partition_value_is_not_turned_into_null(world: World, load_type: str) -> None:
    """Invariant (module docstring): partitioning must not change values. A STRING
    partition value '' must read back as '' (not NULL) and keep the hash the load stored
    for it; otherwise the target differs from the source and, for INCREMENTAL_CDC, an
    upsert of the same '' row has the same hash, so the wrong NULL is never repaired.
    """

    spark = world.spark
    world.create_source(PART_SCHEMA, [(1, "", 10), (2, None, 20), (3, "x", 30)])
    v = latest_version(spark, world.src())
    assert world.load(load_type, partition_columns=["region"]).success
    source = read_rows(spark, world.src(), v)
    target = read_rows(spark, world.tgt())
    assert {r["id"]: r["region"] for r in target} == {1: "", 2: None, 3: "x"}
    assert_documented_hashes(
        source, schema_of(spark, world.src(), v), target, ["id"], ["id", "region", "amount"]
    )


TS_PART_SCHEMA = "id BIGINT, ts TIMESTAMP, d DATE, note STRING"


@pytest.mark.parametrize("load_type", ["FULL_LOAD", "INCREMENTAL_CDC", "SCD_TYPE_2"])
def test_timestamp_partition_values_keep_instants_across_time_zones(
    world: World, set_conf: SetConf, load_type: str
) -> None:
    """docs quoted in the module docstring; time zone invariant of test_qa_adversarial_timezone.

    The target is partitioned by a TIMESTAMP and a DATE column. Load 1 in UTC; load 2 in
    Asia/Kolkata after an identical rewrite of the source plus one new row. Every instant
    reads back exactly (as unix microseconds) in both sessions, and the keyed types change
    only the new key.
    """

    spark = world.spark
    set_conf("spark.sql.session.timeZone", "UTC")
    rows = [
        (1, utc(2024, 6, 30, 18, 30), None, "ist midnight"),
        (2, utc(1900, 1, 1), None, "lmt"),
        (3, utc(2024, 3, 31, 1, 30, 0, 123456), None, "dst"),
        (4, None, None, "null"),
    ]
    world.create_source(TS_PART_SCHEMA, [(i, t, t.date() if t else None, n) for i, t, _, n in rows])
    v1 = latest_version(spark, world.src())
    assert world.load(load_type, run_id="run-1", partition_columns=["ts", "d"]).success
    columns = ["id", "ts", "d", "note"]
    current = "__x_is_current" if load_type == "SCD_TYPE_2" else None
    target1 = read_rows(spark, world.tgt(), where=current)
    assert_exact_rows(read_rows(spark, world.src(), v1), target1, columns, label="UTC")

    set_conf("spark.sql.session.timeZone", "Asia/Kolkata")
    assert_exact_rows(
        read_rows(spark, world.src(), v1),
        read_rows(spark, world.tgt(), where=current),
        columns,
        label="read in IST",
    )
    overwrite_identical(world)
    world.insert(TS_PART_SCHEMA, [(5, utc(2030, 1, 1, 0, 0, 0, 5), None, "new")])
    v2 = latest_version(spark, world.src())
    assert world.load(load_type, run_id="run-2", partition_columns=["ts", "d"]).success
    target2 = read_rows(spark, world.tgt(), where=current)
    assert_exact_rows(read_rows(spark, world.src(), v2), target2, columns, label="IST")
    if load_type != "FULL_LOAD":
        assert sorted(r["id"] for r in target2 if r["__x_run_id"] == "run-2") == [5]
