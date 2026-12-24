"""__x_row_hash must not depend on Spark session settings or on map entry order.

docs/load-types.md "Metadata columns": the hash is "SHA-256 of the row's business columns"
serialized with to_json, and "to_json leaves out null fields, so a newly added column that
is null does not change it" (load_strategy/base.py docstring, same section: "A newly added
column that is null does not change existing hashes"). "Re-runs": "SCD_TYPE_2: upserts with
the same hash as the current row do nothing"; "INCREMENTAL_CDC: upserts with the same hash
do nothing". An identical rewrite of the source (Delta CDF: delete + insert of the same
rows, which the reduction turns into upserts) must therefore leave the target untouched,
whatever session settings the next run uses.
"""

from __future__ import annotations

import datetime as dt
from collections.abc import Callable

import pytest
from hf_qa_adversarial_oracle import (
    IS_CURRENT,
    ROW_HASH,
    RUN_ID,
    assert_documented_hashes,
    assert_exact_rows,
    location,
    overwrite_identical,
    read_rows,
    schema_of,
)
from hf_qa_helpers import World, check_scd2_invariants, latest_version

SetConf = Callable[[str, str | None], None]
NULLS_SCHEMA = "id BIGINT, name STRING, note STRING, amount DECIMAL(38,18), tags ARRAY<STRING>"
NULLS_COLUMNS = ["id", "name", "note", "amount", "tags"]
NULLS_ROWS = [
    (1, "a", None, None, None),
    (2, None, "n", None, ["x", None]),
    (3, "c", "", None, []),
]


def _assert_untouched(
    world: World, load_type: str, before: list[dict[str, object]], label: str
) -> None:
    after = read_rows(world.spark, world.tgt())
    if load_type == "SCD_TYPE_2":
        assert check_scd2_invariants(after, ["id"]) == []
        new_versions = len(after) - len(before)
        assert new_versions == 0, f"{label}: {new_versions} spurious SCD2 versions"
    rewritten = sorted(r["id"] for r in after if r[RUN_ID] != "run-1")
    assert rewritten == [], f"{label}: identical rows were rewritten: keys {rewritten}"
    assert_exact_rows(before, after, list(before[0].keys()), label=label)


@pytest.mark.parametrize("load_type", ["INCREMENTAL_CDC", "SCD_TYPE_2"])
def test_c29_ignore_null_fields_false_does_not_change_hashes(
    world: World, set_conf: SetConf, load_type: str
) -> None:
    """Regression for QA defect C29 (fixed) (ignoreNullFields). Docs quoted in the module docstring: the hash leaves
    null fields out, and an upsert with the same hash does nothing.

    Load 1 runs with Spark's default (spark.sql.jsonGenerator.ignoreNullFields=true). The
    next run's session sets it to false (a session or platform default handu-flow does not
    pin). After an identical rewrite of the source, load 2 must change nothing: no rewritten
    rows, no new SCD2 versions, every stored hash still the documented hash.
    """

    spark = world.spark
    world.create_source(NULLS_SCHEMA, NULLS_ROWS)
    v1 = latest_version(spark, world.src())
    assert world.load(load_type, run_id="run-1").success
    before = read_rows(spark, world.tgt())
    assert_documented_hashes(
        read_rows(spark, world.src(), v1),
        schema_of(spark, world.src(), v1),
        before,
        ["id"],
        NULLS_COLUMNS,
        label="load 1",
    )

    set_conf("spark.sql.jsonGenerator.ignoreNullFields", "false")
    overwrite_identical(world)
    result = world.load(load_type, run_id="run-2")
    assert result.success
    _assert_untouched(world, load_type, before, "ignoreNullFields=false")
    assert result.records_updated == 0 and result.records_inserted == 0


MAP_SCHEMA = "id BIGINT, attrs MAP<STRING, STRING>"


@pytest.mark.xfail(
    strict=True,
    raises=AssertionError,
    reason="C29 (open by the owner's decision of 2026-12-24): the row hash follows the stored order of map entries",
)
@pytest.mark.parametrize("load_type", ["INCREMENTAL_CDC", "SCD_TYPE_2"])
def test_c29_map_entry_order_is_not_a_change(world: World, load_type: str) -> None:
    """QA-DEFECT C29 (map entry order). Invariant, not stated in docs: a map is a set of
    entries (Spark defines no order on map entries and cannot even compare two maps), so a
    source rewrite that stores the same entries in another order is the same row; docs:
    "SCD_TYPE_2: Upsert, same hash as the current row: nothing" and "History has one
    version per key per load".

    Load 1 loads {'a': '1', 'b': '2', 'c': '3'}; the source is then rewritten in one commit
    with the same entries in reversed order (map_from_arrays(reverse(keys), reverse(values)));
    load 2 must not rewrite the rows or add SCD2 versions.
    """

    spark = world.spark
    world.create_source(MAP_SCHEMA)
    world.sql(
        f"INSERT INTO {world.src()} VALUES (1, map('a', '1', 'b', '2', 'c', '3')), "
        f"(2, map('x', NULL, 'y', 'z'))"
    )
    assert world.load(load_type, run_id="run-1").success
    before = read_rows(spark, world.tgt())

    path = location(spark, world.src())
    reversed_maps = (
        spark.read.format("delta")
        .load(path)
        .selectExpr(
            "id", "map_from_arrays(reverse(map_keys(attrs)), reverse(map_values(attrs))) AS attrs"
        )
    )
    reversed_maps.write.format("delta").mode("overwrite").save(path)
    world.sql(f"REFRESH TABLE {world.src()}")
    stored = {r["id"]: list(r["attrs"].keys()) for r in read_rows_dicts(world)}
    assert stored == {1: ["c", "b", "a"], 2: ["y", "x"]}, stored  # the premise
    result = world.load(load_type, run_id="run-2")
    assert result.success
    _assert_untouched(world, load_type, before, "reversed map entries")


def read_rows_dicts(world: World) -> list[dict[str, object]]:
    """Source rows with the map as an ordered dict (Spark keeps the stored entry order)."""

    rows = read_rows(world.spark, world.src())
    return [{"id": r["id"], "attrs": dict(r["attrs"])} for r in rows]


GAP_SCHEMA = "id BIGINT, d DATE, note STRING"


@pytest.mark.xfail(
    strict=True,
    raises=AssertionError,
    reason="NEW-adversarial-3 (open by the owner's decision of 2026-12-24): Delta's change feed returns 1582-10-05..14 as 1582-10-15",
)
def test_legacy_time_parser_policy_does_not_change_hashes(world: World, set_conf: SetConf) -> None:
    """QA-DEFECT NEW-adversarial-3 (identical rows). Docs quoted in the module docstring.

    to_json formats DATE and TIMESTAMP with the session's datetime formatter. With
    spark.sql.legacy.timeParserPolicy=LEGACY (a common migration setting) the legacy
    hybrid Julian/Gregorian formatter writes the proleptic-Gregorian dates 1582-10-05 ..
    1582-10-14 (which Spark stores and returns unchanged) as '1582-10-15'. Load 1 runs with
    the default policy; the next session sets LEGACY; after an identical rewrite of the
    source, SCD_TYPE_2 load 2 must not add versions.
    """

    spark = world.spark
    world.create_source(
        GAP_SCHEMA, [(1, dt.date(1582, 10, 10), "gap"), (2, dt.date(2024, 2, 29), "ok")]
    )
    assert world.load("SCD_TYPE_2", run_id="run-1").success
    before = read_rows(spark, world.tgt())

    set_conf("spark.sql.legacy.timeParserPolicy", "LEGACY")
    overwrite_identical(world)
    result = world.load("SCD_TYPE_2", run_id="run-2")
    assert result.success
    _assert_untouched(world, "SCD_TYPE_2", before, "timeParserPolicy=LEGACY")


@pytest.mark.xfail(
    strict=True,
    raises=AssertionError,
    reason="NEW-adversarial-3 (open by the owner's decision of 2026-12-24): Delta's change feed returns 1582-10-05..14 as 1582-10-15",
)
def test_legacy_time_parser_policy_does_not_hide_a_date_update(
    world: World, set_conf: SetConf
) -> None:
    """QA-DEFECT NEW-adversarial-3 (different rows). docs/load-types.md "INCREMENTAL_CDC":
    "After every load, the target's business columns hold exactly the source snapshot at V".

    The whole run uses spark.sql.legacy.timeParserPolicy=LEGACY. A DATE is updated from
    1582-10-10 to 1582-10-12: two different values (Spark compares and stores them as
    different days) whose to_json text is the same '1582-10-15', so both rows hash alike and
    the MERGE skips the update.
    """

    spark = world.spark
    set_conf("spark.sql.legacy.timeParserPolicy", "LEGACY")
    world.create_source(
        GAP_SCHEMA, [(1, dt.date(1582, 10, 10), "gap"), (2, dt.date(2024, 2, 29), "ok")]
    )
    assert world.load("INCREMENTAL_CDC", run_id="run-1").success
    world.sql(f"UPDATE {world.src()} SET d = DATE'1582-10-12' WHERE id = 1")
    v = latest_version(spark, world.src())
    assert spark.sql("SELECT DATE'1582-10-10' = DATE'1582-10-12'").first()[0] is False
    result = world.load("INCREMENTAL_CDC", run_id="run-2")
    assert result.success and result.source_version == v
    expected = read_rows(spark, world.src(), v)
    assert {r["id"]: r["d"] for r in expected} == {
        1: dt.date(1582, 10, 12),
        2: dt.date(2024, 2, 29),
    }
    actual = read_rows(spark, world.tgt())
    assert_exact_rows(expected, actual, ["id", "d", "note"], label="LEGACY date update")


def test_ignore_null_fields_default_hash_is_documented_across_load_types(world: World) -> None:
    """QA-REFUTES nothing; control for C29. docs/load-types.md "Metadata columns": with the
    session default, every load type stores the documented hash (null fields left out) for
    rows full of NULLs, so the C29 tests above fail only because of the session setting.
    """

    spark = world.spark
    world.create_source(NULLS_SCHEMA, NULLS_ROWS)
    v1 = latest_version(spark, world.src())
    src = read_rows(spark, world.src(), v1)
    schema = schema_of(spark, world.src(), v1)
    for load_type in ("FULL_LOAD", "APPEND_LOAD", "INCREMENTAL_CDC", "SCD_TYPE_2"):
        target = f"t_{load_type.lower()}"
        assert world.load(load_type, target=target, feed_id=f"f_{load_type}").success
        rows = read_rows(spark, world.tgt(target))
        if load_type == "SCD_TYPE_2":
            rows = [r for r in rows if r[IS_CURRENT]]
        assert_documented_hashes(src, schema, rows, ["id"], NULLS_COLUMNS, label=load_type)
        assert len({r[ROW_HASH] for r in rows}) == len(rows)
