"""APPEND_LOAD: which inserted rows get their values from the data files, and which ones.

Every expected row is read from the source with time travel at the commit that inserted it.
Texts are written and compared as the hex of their bytes, timestamps as microseconds.
"""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

import pytest
from hf_qa_helpers import World, latest_version
from pyspark.sql import DataFrame, SparkSession

from handuflow.data_flow_manager.dataclass.enforce_schema import EnforceSchema, SchemaField

VALID, FF, FE = "EFBFBD", "FF", "FE"


def text(value: str) -> str:
    return f"CAST(X'{value}' AS STRING)"


def rows(frame: DataFrame, *expressions: str) -> list[tuple[Any, ...]]:
    return sorted((tuple(r) for r in frame.selectExpr(*expressions).collect()), key=repr)


def at_commit(world: World, version: int, where: str) -> DataFrame:
    return world.spark.sql(f"SELECT * FROM {world.src()} VERSION AS OF {version} WHERE {where}")


def enforced(**types: str) -> EnforceSchema:
    return EnforceSchema(
        type="struct",
        fields=[SchemaField(name=name, type=kind, nullable=True) for name, kind in types.items()],
    )


def vectors(world: World, on: bool) -> None:
    world.sql(
        f"ALTER TABLE {world.src()} SET TBLPROPERTIES "
        f"('delta.enableDeletionVectors' = '{str(on).lower()}')"
    )


@pytest.mark.parametrize("value", [VALID, FF])
def test_a_row_deleted_later_does_not_hide_a_copied_one(world: World, value: str) -> None:
    """The file of the MERGE holds a copied row and an inserted one, and loses one of them to
    a deletion vector afterwards. Read at the later version it has the expected count."""

    world.create_source("id INT, name STRING")
    vectors(world, False)
    world.sql(f"INSERT INTO {world.src()} VALUES (1, {text(value)})")
    assert world.load("APPEND_LOAD", run_id="run-1").success
    world.sql(
        f"MERGE INTO {world.src()} t USING (SELECT explode(array(1, 3)) AS id) s ON t.id = s.id "
        "WHEN MATCHED AND t.name = 'zz' THEN UPDATE SET name = 'q' "
        f"WHEN NOT MATCHED THEN INSERT (id, name) VALUES (3, {text(value)})"
    )
    vectors(world, True)
    world.sql(f"DELETE FROM {world.src()} WHERE id = 3")
    world.sql(f"INSERT INTO {world.src()} VALUES (9, {text(value)})")
    assert world.load("APPEND_LOAD", run_id="run-2").records_inserted == 2
    assert rows(world.spark.table(world.tgt()), "id", "hex(name)") == [
        (1, value),
        (3, value),
        (9, value),
    ]


def test_values_are_matched_before_enforce_schema_casts_them(world: World) -> None:
    """After a cast to STRING two dates that look alike in the feed are two plain texts."""

    enforce = enforced(id="integer", d="string", name="binary")
    world.create_source("id INT, d DATE, name STRING")
    vectors(world, False)
    world.sql(
        f"INSERT INTO {world.src()} SELECT /*+ COALESCE(1) */ * FROM VALUES "
        f"(1, DATE'1582-10-15', {text(VALID)}), (2, DATE'2020-01-01', 'x')"
    )
    assert world.load("APPEND_LOAD", run_id="run-1", enforce_schema=enforce).success
    world.sql(
        f"MERGE INTO {world.src()} t USING (SELECT explode(array(2, 3)) AS id) s ON t.id = s.id "
        "WHEN MATCHED THEN UPDATE SET name = 'y' "
        f"WHEN NOT MATCHED THEN INSERT (id, d, name) VALUES (3, DATE'1582-10-06', {text(FF)})"
    )
    assert world.load("APPEND_LOAD", run_id="run-2", enforce_schema=enforce).success
    assert rows(world.spark.table(world.tgt()), "id", "d", "hex(name)") == [
        (1, "1582-10-15", VALID),
        (2, "2020-01-01", "78"),
        (3, "1582-10-06", FF),
    ]


def test_map_keys_that_become_one_in_the_feed(world: World) -> None:
    """The feed merges the keys X'FE' and X'FF' and keeps one value, so the inserted map
    looks like the copied one: it must be loaded as it is, or not at all."""

    world.create_source("id INT, m MAP<STRING, INT>")
    vectors(world, False)
    world.sql(
        f"INSERT INTO {world.src()} SELECT /*+ COALESCE(1) */ * FROM VALUES "
        f"(1, map({text(FF)}, 2)), (2, map('a', 1))"
    )
    assert world.load("APPEND_LOAD", run_id="run-1").success
    world.sql(
        f"MERGE INTO {world.src()} t USING (SELECT explode(array(2, 3)) AS id) s ON t.id = s.id "
        "WHEN MATCHED THEN UPDATE SET m = map('a', 2) WHEN NOT MATCHED THEN INSERT (id, m) "
        f"VALUES (1, map({text(FE)}, 1, {text(FF)}, 2))"
    )
    assert world.load("APPEND_LOAD", run_id="run-2").records_inserted == 1
    entries = (
        "concat_ws(',', array_sort(transform(map_entries(m), e -> concat(hex(e.key), e.value))))"
    )
    assert rows(world.spark.table(world.tgt()), "id", entries) == [
        (1, "FE1,FF2"),
        (1, "FF2"),
        (2, "611"),
    ]


def test_negative_zero_next_to_an_altered_text(world: World) -> None:
    world.create_source("id INT, z DOUBLE, name STRING")
    vectors(world, False)
    world.sql(
        f"INSERT INTO {world.src()} SELECT /*+ COALESCE(1) */ * FROM VALUES "
        f"(1, 0.0D, {text(FE)}), (1, -0.0D, {text(FF)}), (2, 1.0D, 'x')"
    )
    assert world.load("APPEND_LOAD", run_id="run-1").success
    first = rows(world.spark.table(world.tgt()), "id", "CAST(z AS STRING)", "hex(name)")
    world.sql(
        f"MERGE INTO {world.src()} t USING (SELECT explode(array(2, 3)) AS id) s ON t.id = s.id "
        "WHEN MATCHED THEN UPDATE SET z = 2.0D "
        f"WHEN NOT MATCHED THEN INSERT (id, z, name) VALUES (1, -0.0D, {text(FE)})"
    )
    assert world.load("APPEND_LOAD", run_id="run-2").records_inserted == 1
    loaded = rows(world.spark.table(world.tgt()), "id", "CAST(z AS STRING)", "hex(name)")
    assert loaded == sorted([*first, (1, "-0.0", FE)], key=repr)


def test_a_source_column_named_like_the_file_metadata(world: World) -> None:
    world.create_source("id INT, `_metadata` STRING")
    world.sql(f"INSERT INTO {world.src()} VALUES (1, 'a')")
    assert world.load("APPEND_LOAD", run_id="run-1").success
    world.sql(f"INSERT INTO {world.src()} VALUES (2, {text(VALID)}), (3, {text(FF)})")
    assert world.load("APPEND_LOAD", run_id="run-2").records_inserted == 2
    assert rows(world.spark.table(world.tgt()), "id", "hex(`_metadata`)") == [
        (1, "61"),
        (2, VALID),
        (3, FF),
    ]


def test_an_unused_struct_that_gets_a_field_after_the_insert(world: World) -> None:
    enforce = enforced(id="integer", name="string")
    world.create_source("id INT, name STRING, n STRUCT<a: INT>")
    world.sql(f"INSERT INTO {world.src()} VALUES (1, 'a', named_struct('a', 1))")
    assert world.load("APPEND_LOAD", run_id="run-1", enforce_schema=enforce).success
    world.sql(
        f"INSERT INTO {world.src()} VALUES (2, {text(FF)}, named_struct('a', 2)), "
        f"(3, {text(VALID)}, NULL)"
    )
    world.sql(f"ALTER TABLE {world.src()} ADD COLUMNS (n.b INT)")
    result = world.load("APPEND_LOAD", run_id="run-2", enforce_schema=enforce)
    assert result.records_inserted == 2
    assert rows(world.spark.table(world.tgt()), "id", "hex(name)") == [
        (1, "61"),
        (2, FF),
        (3, VALID),
    ]


@pytest.fixture
def jvm_zone(spark: SparkSession, request: pytest.FixtureRequest) -> Iterator[str]:
    """The time zone of the JVM, which the change feed converts timestamps with."""

    zones = spark._jvm.java.util.TimeZone
    before = zones.getDefault()
    zones.setDefault(zones.getTimeZone(request.param))
    yield request.param
    zones.setDefault(before)


@pytest.mark.parametrize("load_type", ["APPEND_LOAD", "INCREMENTAL_CDC", "SCD_TYPE_2"])
@pytest.mark.parametrize(
    ("jvm_zone", "micros"),
    [("America/Sitka", -3_225_308_400_000_000), ("America/Goose_Bay", -2_208_988_801_000_000)],
    indirect=["jvm_zone"],
)
def test_timestamps_in_an_hour_the_clocks_went_through_twice(
    world: World, jvm_zone: str, micros: int, load_type: str
) -> None:
    world.create_source("id INT, at TIMESTAMP")
    world.sql(f"INSERT INTO {world.src()} VALUES (1, TIMESTAMP'2024-01-01 00:00:00')")
    keyed = {} if load_type == "APPEND_LOAD" else {"primary_key": "id"}
    assert world.load(load_type, run_id="run-1", **keyed).success
    world.sql(
        f"INSERT INTO {world.src()} VALUES (2, timestamp_micros({micros})), "
        f"(3, timestamp_micros({micros + 86_400_000_000}))"
    )
    feed = world.spark.read.option("readChangeFeed", "true").option(
        "startingVersion", latest_version(world.spark, world.src())
    )
    seen = rows(feed.table(world.src()).where("id = 2"), "unix_micros(at)")
    assert seen != [(micros,)], f"the feed does not alter this value in {jvm_zone}"
    assert world.load(load_type, run_id="run-2", **keyed).success
    assert rows(world.spark.table(world.tgt()), "id", "unix_micros(at)") == rows(
        world.spark.table(world.src()), "id", "unix_micros(at)"
    )


def test_many_commits_with_ranges_that_let_delta_skip_files(world: World) -> None:
    """Ids and times that grow give ranges; NULLs and an old time in one commit do not."""

    world.create_source("id BIGINT, at TIMESTAMP, price DECIMAL(10,2), name STRING")
    world.sql(
        f"INSERT INTO {world.src()} SELECT id, timestamp_micros(id * 1000000), id / 4, "
        f"IF(id % 7 = 0, {text(FF)}, 'x') FROM range(100)"
    )
    assert world.load("APPEND_LOAD", run_id="run-1").success
    expected = rows(world.spark.table(world.src()), "id", "unix_micros(at)", "price", "hex(name)")
    for n in range(6):
        low = 1000 * (n + 1)
        at = "NULL" if n == 2 else "TIMESTAMP'0001-01-01 00:00:00'" if n == 3 else "now()"
        world.sql(
            f"MERGE INTO {world.src()} t USING (SELECT id + {low} AS id FROM range(4) UNION ALL "
            f"SELECT {n}) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET name = {text('FD')} "
            f"WHEN NOT MATCHED THEN INSERT (id, at, price, name) VALUES (s.id, {at}, NULL, "
            f"IF(s.id % 2 = 0, {text(FE if n % 2 else VALID)}, 'plain'))"
        )
        version = latest_version(world.spark, world.src())
        expected += rows(
            at_commit(world, version, f"id >= {low}"),
            "id",
            "unix_micros(at)",
            "price",
            "hex(name)",
        )
    assert world.load("APPEND_LOAD", run_id="run-2").records_inserted == 24
    loaded = rows(world.spark.table(world.tgt()), "id", "unix_micros(at)", "price", "hex(name)")
    assert loaded == sorted(expected, key=repr)


def test_a_merge_that_adds_the_column_the_new_rows_are_found_by(world: World) -> None:
    """The column does not exist in the version before, where the replaced files are read."""

    world.create_source("name STRING")
    vectors(world, False)
    world.sql(f"INSERT INTO {world.src()} VALUES ({text(FF)}), ('x')")
    assert world.load("APPEND_LOAD", run_id="run-1").success
    world.sql(
        f"MERGE WITH SCHEMA EVOLUTION INTO {world.src()} t USING (SELECT 'x' AS name, 1 AS n "
        f"UNION ALL SELECT {text(FE)}, 7) s ON t.name = s.name "
        "WHEN MATCHED THEN UPDATE SET n = s.n WHEN NOT MATCHED THEN INSERT *"
    )
    assert world.load("APPEND_LOAD", run_id="run-2").records_inserted == 1
    assert rows(world.spark.table(world.tgt()), "hex(name)", "n") == [
        ("78", None),
        (FE, 7),
        (FF, None),
    ]


def test_ranges_of_decimals_with_every_digit_in_use(world: World) -> None:
    wide = "1." + "2" * 37
    world.create_source("id INT, w DECIMAL(38,37), z DECIMAL(38,0), name STRING")
    world.sql(f"INSERT INTO {world.src()} VALUES (1, 0, 0, 'a')")
    assert world.load("APPEND_LOAD", run_id="run-1").success
    big = "9" * 38
    world.sql(
        f"INSERT INTO {world.src()} VALUES (2, -{wide}, -{big}, {text(FF)}), "
        f"(3, 0, {big}, {text(FE)}), (4, {wide}, 0, {text(VALID)})"
    )
    assert world.load("APPEND_LOAD", run_id="run-2").records_inserted == 3
    shown = ("id", "CAST(w AS STRING)", "CAST(z AS STRING)", "hex(name)")
    assert rows(world.spark.table(world.tgt()), *shown) == rows(
        world.spark.table(world.src()), *shown
    )


def test_an_overwrite_whose_files_hold_only_new_rows(world: World) -> None:
    """Without a column that tells the rows apart: one of the texts was there before."""

    world.create_source("name STRING")
    world.sql(f"INSERT INTO {world.src()} VALUES ({text(FF)})")
    assert world.load("APPEND_LOAD", run_id="run-1").success
    world.sql(f"INSERT OVERWRITE {world.src()} VALUES ({text(FF)}), ({text(FE)}), ({text(FE)})")
    assert world.load("APPEND_LOAD", run_id="run-2").records_inserted == 3
    assert rows(world.spark.table(world.tgt()), "hex(name)") == [(FE,), (FE,), (FF,), (FF,)]
