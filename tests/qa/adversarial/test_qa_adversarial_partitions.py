"""feed_specs.partition_columns over adversarial values.

CONFIGURATION.md "feed_specs": "partition_columns: Optional list; the target is partitioned
by these columns." docs/load-types.md: FULL_LOAD "An exact copy of the source";
INCREMENTAL_CDC "After every load, the target's business columns hold exactly the source
snapshot at V"; step 8 "Apply partition_columns". Partitioning is a physical layout, so it
must not change any value: '' is refused (Delta would store NULL), path-hostile text must survive, and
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

from handuflow.platform.exceptions import DataFlowError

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


LOAD_TYPES = ["FULL_LOAD", "APPEND_LOAD", "INCREMENTAL_CDC", "SCD_TYPE_2"]


def _refused(world: World, load_type: str, **specs: object) -> None:
    with pytest.raises(DataFlowError) as caught:
        world.load(load_type, **specs)
    assert caught.value.code == "HF-LOAD-030", caught.value
    assert caught.value.context["columns"] == ["region"]


@pytest.mark.parametrize("load_type", LOAD_TYPES)
def test_empty_string_partition_value_is_refused_not_turned_into_null(
    world: World, load_type: str
) -> None:
    """Regression for QA NEW-adversarial-7 (fixed; owner decision 2026-12-24). Delta stores
    '' as the null partition, so docs/load-types.md step 8 refuses the row: on the first
    load no target is created, later the target keeps its version and rows. Once the
    source maps the value, the load succeeds and equals the source.
    """

    spark = world.spark
    world.create_source(PART_SCHEMA, [(2, None, 20), (3, "x", 30)])
    assert world.load(load_type, partition_columns=["region"]).success
    before = latest_version(spark, world.tgt())
    world.insert(PART_SCHEMA, [(1, "", 10)])
    # Upper case: Spark resolves the partition column case-insensitively.
    _refused(world, load_type, partition_columns=["REGION"])
    assert latest_version(spark, world.tgt()) == before
    assert {r["id"]: r["region"] for r in read_rows(spark, world.tgt())} == {2: None, 3: "x"}

    spark.sql(f"UPDATE {world.src()} SET region = 'none' WHERE region = ''")
    if load_type == "APPEND_LOAD":
        # The change feed still holds the '' insert; "Empty partition values" has the way out.
        _refused(world, load_type, partition_columns=["region"])
        spark.sql(
            f"ALTER TABLE {world.tgt()} SET TBLPROPERTIES "
            "('handuflow.nextLoadMode' = 'SNAPSHOT_COMPARISON')"
        )
    assert world.load(load_type, partition_columns=["region"]).success
    current = "__x_is_current" if load_type == "SCD_TYPE_2" else None
    target = read_rows(spark, world.tgt(), where=current)
    assert {r["id"]: r["region"] for r in target} == {1: "none", 2: None, 3: "x"}


@pytest.mark.parametrize("load_type", LOAD_TYPES)
def test_empty_string_partition_value_on_a_first_load_creates_no_target(
    world: World, load_type: str
) -> None:
    world.create_source(PART_SCHEMA, [(1, "", 10), (3, "x", 30)])
    _refused(world, load_type, partition_columns=["region"])
    assert not world.spark.catalog.tableExists(world.tgt())
    # Without partitioning '' is an ordinary value.
    assert world.load(load_type).success
    assert {r["id"]: r["region"] for r in read_rows(world.spark, world.tgt())} == {1: "", 3: "x"}


@pytest.mark.parametrize(
    ("kind", "value"),
    [
        ("STRING", "'__HIVE_DEFAULT_PARTITION__'"),
        ("BINARY", "X''"),
        ("BINARY", "CAST('__HIVE_DEFAULT_PARTITION__' AS BINARY)"),
    ],
    ids=["null_directory_name", "empty_binary", "null_directory_name_binary"],
)
def test_other_values_delta_stores_as_null_are_refused(world: World, kind: str, value: str) -> None:
    """Delta reads each of these partition values back as NULL, like ''."""

    world.create_source(f"id BIGINT, region {kind}, amount INT", [])
    world.spark.sql(f"INSERT INTO {world.src()} VALUES (1, {value}, 10), (2, NULL, 20)")
    _refused(world, "INCREMENTAL_CDC", partition_columns=["region"])
    assert not world.spark.catalog.tableExists(world.tgt())
    assert world.load("INCREMENTAL_CDC").success
    world.insert(f"id BIGINT, region {kind}, amount INT", [(3, None, 30)])
    with pytest.raises(DataFlowError) as caught:
        world.load("INCREMENTAL_CDC", partition_columns=["region"])
    assert caught.value.code == "HF-LOAD-027", caught.value
    kept = world.spark.sql(f"SELECT id FROM {world.tgt()} WHERE region <=> {value}").collect()
    assert [r["id"] for r in kept] == [1]


def test_empty_string_is_refused_in_the_targets_own_partition_column(world: World) -> None:
    """partition_columns was removed from the feed, but the target is still partitioned
    when the MERGE runs (step 8 changes the partitioning afterwards)."""

    world.create_source(PART_SCHEMA, [(3, "x", 30)])
    assert world.load("INCREMENTAL_CDC", partition_columns=["region"]).success
    world.insert(PART_SCHEMA, [(1, "", 10)])
    _refused(world, "INCREMENTAL_CDC")


def test_a_target_repartitioned_by_hand_accepts_the_empty_string(world: World) -> None:
    """docs/load-types.md "Empty partition values", the second case."""
    world.create_source(PART_SCHEMA, [(3, "x", 30)])
    assert world.load("INCREMENTAL_CDC", partition_columns=["region"]).success
    world.insert(PART_SCHEMA, [(1, "", 10)])
    _refused(world, "INCREMENTAL_CDC")
    (
        world.spark.table(world.tgt())
        .write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(world.tgt())
    )
    assert world.load("INCREMENTAL_CDC").success
    assert {r["id"]: r["region"] for r in read_rows(world.spark, world.tgt())} == {1: "", 3: "x"}


def test_partitioning_an_existing_target_that_holds_an_empty_string_is_refused(
    world: World,
) -> None:
    world.create_source(PART_SCHEMA, [(1, "", 10), (3, "x", 30)])
    assert world.load("INCREMENTAL_CDC").success
    world.insert(PART_SCHEMA, [(4, "y", 40)])
    with pytest.raises(DataFlowError) as caught:
        world.load("INCREMENTAL_CDC", partition_columns=["region"])
    assert caught.value.code == "HF-LOAD-027", caught.value
    rows = {r["id"]: r["region"] for r in read_rows(world.spark, world.tgt())}
    assert rows == {1: "", 3: "x", 4: "y"}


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


@pytest.mark.parametrize("load_type", LOAD_TYPES)
def test_partition_text_that_is_not_valid_utf8_is_refused(world: World, load_type: str) -> None:
    """Delta would store U+FFFD for the bytes, so 'caf' + X'E9' and 'caf' + U+FFFD would become
    one value (for a partitioned key: one row twice). Nothing is written; without the
    partitioning the exact bytes load."""

    world.create_source(PART_SCHEMA, [(3, "x", 30)])
    world.sql(f"INSERT INTO {world.src()} VALUES (1, CAST(X'636166E9' AS STRING), 10)")
    _refused(world, load_type, partition_columns=["region"])
    assert not world.spark.catalog.tableExists(world.tgt())
    assert world.load(load_type).success
    shown = world.spark.table(world.tgt()).selectExpr("id", "hex(CAST(region AS BINARY)) AS h")
    assert {r["id"]: r["h"] for r in shown.collect()} == {1: "636166E9", 3: "78"}


def test_partition_binary_that_is_not_valid_utf8_is_refused(world: World) -> None:
    world.create_source("id BIGINT, region BINARY, amount INT", [])
    world.sql(f"INSERT INTO {world.src()} VALUES (1, X'FF', 10), (2, X'78', 20)")
    _refused(world, "FULL_LOAD", partition_columns=["region"])


def test_repartitioning_a_target_with_text_that_is_not_valid_utf8_changes_nothing(
    world: World,
) -> None:
    """partition_columns added later: the rows are in the target already, so step 8 stops."""

    world.create_source(PART_SCHEMA, [(3, "x", 30)])
    world.sql(f"INSERT INTO {world.src()} VALUES (1, CAST(X'FF' AS STRING), 10)")
    assert world.load("INCREMENTAL_CDC").success
    world.insert(PART_SCHEMA, [(4, "y", 40)])
    with pytest.raises(DataFlowError):
        world.load("INCREMENTAL_CDC", partition_columns=["region"])
    shown = world.spark.table(world.tgt()).selectExpr("id", "hex(CAST(region AS BINARY)) AS h")
    assert {r["id"]: r["h"] for r in shown.collect()} == {1: "FF", 3: "78", 4: "79"}
