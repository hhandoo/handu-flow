"""Values Delta's change feed returns differently from the table (feed_values.py).

The feed replaces the bytes of a STRING that is not valid UTF-8 by U+FFFD, moves dates and
timestamps on 1582-10-05..14 to 1582-10-15 and reorders map entries. The target must hold
what the source table holds, byte for byte. The oracle reads the source table (never the
feed) and compares the bytes (hex) and the days since 1970.
"""

from __future__ import annotations

import datetime as dt
import random
from typing import Any

import pytest
from hf_qa_helpers import World, latest_version, table_rows
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from handuflow.data_flow_manager.load_strategy.feed_values import any_altered, feed_image
from handuflow.platform.exceptions import DataFlowError

KEYED = ["INCREMENTAL_CDC", "SCD_TYPE_2"]
SCHEMA = (
    "id INT, name STRING, d DATE, ts TIMESTAMP, tags ARRAY<STRING>, "
    "attrs MAP<STRING, STRING>, inner STRUCT<s: STRING, d: DATE>"
)


def text(value: str) -> str:
    """SQL for a STRING with these bytes."""

    return f"CAST(X'{value}' AS STRING)"


def row(
    id_: int, name: str = "61", day: str = "2024-01-01", at: str = "2024-01-01 00:00:00"
) -> str:
    return (
        f"({id_}, {text(name)}, DATE'{day}', TIMESTAMP'{at}', array('x', {text(name)}), "
        f"map('k', {text(name)}), named_struct('s', {text(name)}, 'd', DATE'{day}'))"
    )


def exact_rows(frame: DataFrame) -> list[tuple[Any, ...]]:
    """The rows as bytes and numbers, sorted."""

    def as_hex(expression: str) -> str:
        return f"hex(CAST({expression} AS BINARY))"

    rows = frame.selectExpr(
        "id",
        as_hex("name"),
        "unix_date(d)",
        "unix_micros(ts)",
        f"concat_ws(',', transform(tags, x -> {as_hex('x')}))",
        f"concat_ws(',', array_sort(transform(map_entries(attrs), e -> "
        f"concat({as_hex('e.key')}, '=', coalesce({as_hex('e.value')}, 'null')))))",
        as_hex("inner.s"),
        "unix_date(inner.d)",
    ).collect()
    return sorted(tuple(item) for item in rows)


def source_rows(world: World, version: int | None = None) -> list[tuple[Any, ...]]:
    reader = world.spark.read.format("delta")
    if version is not None:
        reader = reader.option("versionAsOf", version)
    return exact_rows(reader.table(world.src()))


def current(world: World, load_type: str) -> DataFrame:
    frame = world.spark.table(world.tgt())
    return frame.where("__x_is_current") if load_type == "SCD_TYPE_2" else frame


@pytest.mark.parametrize("load_type", KEYED)
def test_updates_between_values_the_feed_cannot_tell_apart(world: World, load_type: str) -> None:
    world.create_source(SCHEMA)
    world.sql(
        f"INSERT INTO {world.src()} VALUES {row(1, 'FF')}, {row(2, day='1582-10-06')}, "
        f"{row(3, at='1582-10-07 12:00:00')}, {row(4)}, {row(5, 'EFBFBD')}, {row(6, 'FF')}"
    )
    assert world.load(load_type, run_id="run-1").success
    assert exact_rows(current(world, load_type)) == source_rows(world)

    world.sql(f"UPDATE {world.src()} SET name = {text('FE')} WHERE id = 1")
    world.sql(f"UPDATE {world.src()} SET d = DATE'1582-10-08' WHERE id = 2")
    world.sql(f"UPDATE {world.src()} SET ts = TIMESTAMP'1582-10-09 12:00:00' WHERE id = 3")
    world.sql(f"UPDATE {world.src()} SET tags = array({text('C3')}) WHERE id = 4")
    world.sql(f"UPDATE {world.src()} SET attrs = map({text('FD')}, 'v') WHERE id = 5")
    world.sql(f"DELETE FROM {world.src()} WHERE id = 6")
    world.sql(f"INSERT INTO {world.src()} VALUES {row(7, 'FCFB', '1582-10-14')}")
    result = world.load(load_type, run_id="run-2")

    assert result.success and result.load_mode == "INCREMENTAL"
    assert exact_rows(current(world, load_type)) == source_rows(world)
    if load_type == "SCD_TYPE_2":  # one closed version per changed or deleted key
        closed = world.spark.table(world.tgt()).where("NOT __x_is_current")
        assert sorted(r["id"] for r in closed.collect()) == [1, 2, 3, 4, 5, 6]
    # An identical rewrite is no change.
    before = world.spark.table(world.tgt()).count()
    frame = world.spark.table(world.src()).localCheckpoint()
    frame.write.format("delta").mode("overwrite").saveAsTable(world.src())
    again = world.load(load_type, run_id="run-3")
    assert (again.records_inserted, again.records_updated, again.records_deleted) == (0, 0, 0)
    assert world.spark.table(world.tgt()).count() == before


@pytest.mark.parametrize("load_type", KEYED)
def test_keys_the_feed_cannot_tell_apart(world: World, load_type: str) -> None:
    """X'FF' and X'FE' are two keys; both come back from the feed as U+FFFD.

    The source is changed with hex(id): Delta's data skipping does not find such a text
    with id = <text>."""

    world.create_source("id STRING, v INT")
    world.sql(f"INSERT INTO {world.src()} VALUES ({text('FF')}, 1), ({text('FD')}, 3), ('a', 4)")
    assert world.load(load_type, primary_key="id", run_id="run-1").success
    world.sql(f"INSERT INTO {world.src()} VALUES ({text('FE')}, 2), ({text('FC')}, 5)")
    world.sql(f"UPDATE {world.src()} SET v = 10 WHERE hex(id) = 'FF'")
    world.sql(f"DELETE FROM {world.src()} WHERE hex(id) = 'FD'")
    assert world.load(load_type, primary_key="id", run_id="run-2").success

    def pairs(frame: DataFrame) -> list[tuple[str, int]]:
        return sorted(tuple(r) for r in frame.selectExpr("hex(id)", "v").collect())

    assert pairs(current(world, load_type)) == [("61", 4), ("FC", 5), ("FE", 2), ("FF", 10)]


def append_rows(world: World) -> list[tuple[Any, ...]]:
    return exact_rows(world.spark.table(world.tgt()))


@pytest.mark.parametrize("partitioned", [False, True])
def test_append_takes_altered_inserts_from_the_data_files(world: World, partitioned: bool) -> None:
    """Several insert-only commits, one of them rewritten later by OPTIMIZE, others not."""

    columns = "id INT, name STRING, p STRING"
    world.create_source(columns, partitioned_by=["p"] if partitioned else [])
    world.sql(f"INSERT INTO {world.src()} VALUES (1, {text('FF')}, 'a b/c%=é')")
    assert world.load("APPEND_LOAD", run_id="run-1").success
    commits: dict[int, int] = {}
    for id_, value in enumerate(["FE", "EFBFBD", "61", "FEFF"], start=2):
        world.sql(
            f"INSERT INTO {world.src()} VALUES ({id_}, {text(value)}, 'a b/c%=é'), "
            f"({id_ + 100}, 'ok', 'q')"
        )
        commits[id_] = commits[id_ + 100] = latest_version(world.spark, world.src())
        if id_ == 3:
            world.sql(f"OPTIMIZE {world.src()}")
    result = world.load("APPEND_LOAD", run_id="run-2")
    assert result.success and result.records_inserted == 8

    def rows(table: str) -> list[tuple[Any, ...]]:
        frame = world.spark.table(table).selectExpr("id", "hex(CAST(name AS BINARY))", "p")
        return sorted(tuple(r) for r in frame.collect())

    assert rows(world.tgt()) == rows(world.src())
    versions = {r["id"]: r["__x_source_version"] for r in world.spark.table(world.tgt()).collect()}
    assert {id_: versions[id_] for id_ in commits} == commits


@pytest.mark.parametrize("deletion_vectors", [False, True])
def test_append_tells_inserts_from_updates_in_one_commit(
    world: World, deletion_vectors: bool
) -> None:
    """A MERGE that updates, deletes and inserts: only its inserted rows are appended."""

    world.create_source(SCHEMA)
    world.sql(
        f"ALTER TABLE {world.src()} SET TBLPROPERTIES "
        f"('delta.enableDeletionVectors' = '{str(deletion_vectors).lower()}')"
    )
    world.sql(
        f"INSERT INTO {world.src()} VALUES {row(1, 'FF')}, {row(2, 'FE')}, {row(3, 'FD')}, {row(4)}"
    )
    assert world.load("APPEND_LOAD", run_id="run-1").success
    first = append_rows(world)
    world.sql(
        f"CREATE TEMPORARY VIEW changes_{world.tag} AS SELECT * FROM VALUES {row(1, 'F1')}, "
        f"{row(2)}, {row(8, 'F2')}, {row(9, 'EFBFBD')}, {row(10)} "
        "AS s(id, name, d, ts, tags, attrs, inner)"
    )
    world.sql(
        f"MERGE INTO {world.src()} t USING changes_{world.tag} s "
        "ON t.id = s.id WHEN MATCHED AND s.id = 2 THEN DELETE "
        "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"
    )
    world.spark.catalog.dropTempView(f"changes_{world.tag}")
    assert world.load("APPEND_LOAD", run_id="run-2").records_inserted == 3
    inserted = [item for item in source_rows(world) if item[0] in (8, 9, 10)]
    assert append_rows(world) == sorted(first + inserted)


def test_append_refuses_when_an_insert_cannot_be_told_from_an_update(world: World) -> None:
    """One commit updates a row to X'FE' and inserts X'FF' with all else equal. The feed
    returns both alike, so the load must fail rather than guess; the documented recovery
    then loads the target without inventing a value."""

    world.create_source("id INT, name STRING")
    world.sql(f"INSERT INTO {world.src()} VALUES (1, 'a')")
    assert world.load("APPEND_LOAD", run_id="run-1").success
    world.sql(
        f"MERGE INTO {world.src()} t USING (SELECT 1 AS k, {text('FE')} AS name UNION ALL "
        f"SELECT 2, {text('FF')}) s ON t.id = s.k "
        "WHEN MATCHED THEN UPDATE SET name = s.name "
        "WHEN NOT MATCHED THEN INSERT (id, name) VALUES (1, s.name)"
    )
    with pytest.raises(DataFlowError) as caught:
        world.load("APPEND_LOAD", run_id="run-2")
    assert caught.value.code == "HF-LOAD-012"
    assert world.spark.table(world.tgt()).count() == 1
    world.sql(
        f"ALTER TABLE {world.tgt()} SET TBLPROPERTIES "
        "('handuflow.nextLoadMode' = 'SNAPSHOT_COMPARISON')"
    )
    assert world.load("APPEND_LOAD", run_id="run-3").success
    stored = world.spark.table(world.tgt()).selectExpr("hex(CAST(name AS BINARY)) h").collect()
    assert sorted(r["h"] for r in stored) == ["61", "FE", "FF"]


def test_append_refuses_an_insert_that_equals_the_old_value_of_an_updated_row(
    world: World,
) -> None:
    """One commit updates X'FF' to X'FE' and inserts X'FF' again. The files alone suggest
    that X'FE' was inserted (X'FF' was there before), so counting rows is not enough."""

    world.create_source("id INT, name STRING")
    world.sql(f"INSERT INTO {world.src()} VALUES (1, {text('FF')})")
    assert world.load("APPEND_LOAD", run_id="run-1").success
    world.sql(
        f"MERGE INTO {world.src()} t USING (SELECT 1 AS k, {text('FE')} AS name UNION ALL "
        f"SELECT 2, {text('FF')}) s ON t.id = s.k "
        "WHEN MATCHED THEN UPDATE SET name = s.name "
        "WHEN NOT MATCHED THEN INSERT (id, name) VALUES (1, s.name)"
    )
    with pytest.raises(DataFlowError) as caught:
        world.load("APPEND_LOAD", run_id="run-2")
    assert caught.value.code == "HF-LOAD-012"
    assert world.spark.table(world.tgt()).count() == 1


@pytest.mark.parametrize("deletion_vectors", [False, True])
def test_append_text_with_a_real_replacement_character(
    world: World, deletion_vectors: bool
) -> None:
    """Text that really holds U+FFFD is valid and common in repaired data. Updated, copied,
    deleted and inserted rows that all look alike must not stop the load."""

    world.create_source("id INT, name STRING")
    world.sql(
        f"ALTER TABLE {world.src()} SET TBLPROPERTIES "
        f"('delta.enableDeletionVectors' = '{str(deletion_vectors).lower()}')"
    )
    world.sql(f"INSERT INTO {world.src()} SELECT 1, {text('EFBFBD')} FROM range(6)")
    world.sql(f"INSERT INTO {world.src()} VALUES (2, 'x'), (3, 'y')")
    assert world.load("APPEND_LOAD", run_id="run-1").success
    world.sql(
        f"MERGE INTO {world.src()} t USING (SELECT 2 AS k UNION ALL SELECT 3 UNION ALL "
        "SELECT 8 UNION ALL SELECT 9) s ON t.id = s.k "
        f"WHEN MATCHED AND s.k = 2 THEN UPDATE SET id = 1, name = {text('EFBFBD')} "
        "WHEN MATCHED THEN DELETE "
        f"WHEN NOT MATCHED THEN INSERT (id, name) VALUES (1, {text('EFBFBD')})"
    )
    assert world.load("APPEND_LOAD", run_id="run-2").records_inserted == 2
    stored = world.spark.table(world.tgt()).where("id = 1").selectExpr("hex(name) h").collect()
    assert [r["h"] for r in stored] == ["EFBFBD"] * 8


def test_append_after_an_overwrite_and_a_renamed_column(world: World) -> None:
    world.create_source("id INT, old STRING")
    world.sql(
        f"ALTER TABLE {world.src()} SET TBLPROPERTIES ('delta.columnMapping.mode' = 'name', "
        "'delta.minReaderVersion' = '2', 'delta.minWriterVersion' = '5')"
    )
    world.sql(f"INSERT INTO {world.src()} VALUES (1, 'a')")
    assert world.load("APPEND_LOAD", run_id="run-1").success
    world.sql(f"INSERT INTO {world.src()} VALUES (2, {text('FF')})")
    world.sql(f"ALTER TABLE {world.src()} RENAME COLUMN old TO new")
    world.sql(f"INSERT OVERWRITE {world.src()} VALUES (3, {text('FE')}), (4, 'b')")
    assert world.load("APPEND_LOAD", run_id="run-2").records_inserted == 3
    stored = world.spark.table(world.tgt()).selectExpr("id", "hex(CAST(new AS BINARY)) h")
    assert {r["id"]: r["h"] for r in stored.collect() if r["id"] > 1} == {
        2: "FF",
        3: "FE",
        4: "62",
    }


@pytest.mark.parametrize("load_type", KEYED)
def test_a_key_in_doubt_leaves_every_other_key_alone(world: World, load_type: str) -> None:
    """A column is dropped and one key that looks altered is new. The other keys keep the
    dropped column's value, as for any new key (docs/load-types.md)."""

    world.create_source("id STRING, c STRING, v INT")
    world.sql(
        f"ALTER TABLE {world.src()} SET TBLPROPERTIES ('delta.columnMapping.mode' = 'name', "
        "'delta.minReaderVersion' = '2', 'delta.minWriterVersion' = '5')"
    )
    world.sql(
        f"INSERT INTO {world.src()} VALUES ('a', 'keep', 1), ('b', 'keep', 2), "
        f"({text('FE')}, 'keep', 5)"
    )
    assert world.load(load_type, primary_key="id", run_id="run-1").success
    world.sql(f"ALTER TABLE {world.src()} DROP COLUMN c")
    world.sql(f"INSERT INTO {world.src()} VALUES ({text('EFBFBD')}, 3), ({text('FF')}, 4)")
    result = world.load(load_type, primary_key="id", run_id="run-2")
    assert (result.records_inserted, result.records_updated) == (2, 0)
    stored = world.spark.table(world.tgt()).selectExpr("hex(id)", "c", "v").collect()
    assert sorted(tuple(r) for r in stored) == [
        ("61", "keep", 1),
        ("62", "keep", 2),
        ("EFBFBD", None, 3),
        ("FE", "keep", 5),
        ("FF", None, 4),
    ]


def test_a_valid_text_that_spells_the_mark_of_an_invalid_one(world: World) -> None:
    """The row hash marks X'FF' as its repaired text, U+FFFD and 'FF'. The valid text of just
    those characters is another value."""

    world.create_source("id INT, name STRING")
    world.sql(f"INSERT INTO {world.src()} VALUES (1, {text('FF')})")
    assert world.load("INCREMENTAL_CDC", primary_key="id", run_id="run-1").success
    world.sql(f"UPDATE {world.src()} SET name = {text('EFBFBDEFBFBD4646')} WHERE id = 1")
    assert world.load("INCREMENTAL_CDC", primary_key="id", run_id="run-2").records_updated == 1
    stored = world.spark.table(world.tgt()).selectExpr("hex(name) h").first()
    assert stored is not None and stored["h"] == "EFBFBDEFBFBD4646"


MAP = "map_from_arrays(transform(sequence(1, 9), x -> concat('k', x)), sequence(1, 9))"


@pytest.mark.parametrize("load_type", KEYED)
def test_map_entry_order_of_the_feed_is_not_a_change(world: World, load_type: str) -> None:
    """The feed returns a map of nine entries in another order than the table. After a
    RESTORE the load compares the table itself with the target: nothing changed."""

    world.create_source("id INT, m MAP<STRING, INT>")
    world.sql(f"INSERT INTO {world.src()} SELECT 0, {MAP}")
    assert world.load(load_type, run_id="run-1").success
    world.sql(f"INSERT INTO {world.src()} SELECT 1, {MAP}")
    assert world.load(load_type, run_id="run-2").success
    version = latest_version(world.spark, world.src())
    world.sql(f"INSERT INTO {world.src()} SELECT 2, {MAP}")
    world.sql(f"RESTORE TABLE {world.src()} TO VERSION AS OF {version}")
    result = world.load(load_type, run_id="run-3")
    assert (result.records_inserted, result.records_updated, result.records_deleted) == (0, 0, 0)
    assert world.spark.table(world.tgt()).count() == 2
    # A hash an older release recorded for another entry order is no change either.
    world.sql(f"UPDATE {world.tgt()} SET __x_row_hash = 'older release'")
    world.sql(f"RESTORE TABLE {world.src()} TO VERSION AS OF {version}")
    world.sql(f"INSERT INTO {world.src()} SELECT 3, {MAP}")
    result = world.load(load_type, run_id="run-4")
    assert (result.records_inserted, result.records_updated, result.records_deleted) == (1, 0, 0)
    # The same through the change feed: a source overwritten with the same rows.
    world.sql(f"UPDATE {world.tgt()} SET __x_row_hash = 'older release'")
    frame = world.spark.table(world.src()).localCheckpoint()
    frame.write.format("delta").mode("overwrite").saveAsTable(world.src())
    result = world.load(load_type, run_id="run-5")
    assert result.load_mode == "INCREMENTAL"
    assert (result.records_inserted, result.records_updated, result.records_deleted) == (0, 0, 0)
    # A real change of a map value is still one.
    world.sql(f"UPDATE {world.src()} SET m = map('k1', 7) WHERE id = 1")
    assert world.load(load_type, run_id="run-6").records_updated == 1
    assert table_rows(world.spark, world.tgt(), "id = 1 AND m['k1'] = 7")


def test_every_value_the_feed_alters_is_recognised(world: World) -> None:
    """The flag and the image against Delta itself: random bytes, and the days around 1582.

    For each row: a value the feed returned altered is flagged; the flag and the image are
    the same for the table's value and the feed's.
    """

    spark = world.spark
    seeded = random.Random(20261224)
    pools = [
        bytes(range(256)),
        b"a\xc3\xa9\xe2\x82\xac\xf0\x9f\x98\x80\xff\xc0\xed\xa0\x80\xef\xbf\xbd",
    ]
    start = dt.date(1582, 9, 20)
    rows = [
        (
            index,
            bytearray(seeded.choice(pools[index % 2]) for _ in range(seeded.randrange(9))),
            start + dt.timedelta(days=index % 50),
            (index * 7_654_321_987) % (50 * 86_400_000_000),
        )
        for index in range(20_000)
    ]
    data = spark.createDataFrame(rows, "id INT, b BINARY, d DATE, m BIGINT").selectExpr(
        "id",
        "CAST(b AS STRING) AS s",
        "d",
        "timestamp_micros(-12221452800000000 + m) AS ts",
        "array(CAST(b AS STRING), 'x') AS a",
        "map('k', named_struct('s', CAST(b AS STRING), 'd', d)) AS mp",
    )
    world.create_source(
        ", ".join(f"{f.name} {f.dataType.simpleString()}" for f in data.schema.fields)
    )
    data.write.format("delta").mode("append").saveAsTable(world.src())
    table = spark.table(world.src())
    feed = (
        spark.read.format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", 1)
        .table(world.src())
    )
    types = {f.name: f.dataType for f in table.schema.fields}
    for name in ("s", "d", "ts", "a", "mp"):

        def seen(frame: DataFrame, prefix: str, name: str = name) -> DataFrame:
            value = F.col(name)
            text_of = (
                F.hex(F.col(name).cast("binary")) if name == "s" else F.to_json(F.struct(name))
            )
            if name in ("a", "mp"):
                inner = "a[0]" if name == "a" else "mp['k'].s"
                text_of = F.concat(
                    F.expr(f"hex(CAST({inner} AS BINARY))"),
                    F.expr("CAST(mp['k'].d AS STRING)") if name == "mp" else F.lit(""),
                )
            return frame.select(
                "id",
                text_of.alias(f"{prefix}_value"),
                any_altered([(value, types[name])]).alias(f"{prefix}_flag"),
                F.to_json(F.struct(feed_image(value, types[name]).alias("i"))).alias(
                    f"{prefix}_image"
                ),
            )

        joined = seen(table, "t").join(seen(feed, "f"), on="id")
        counts = joined.agg(
            F.count("*").alias("rows"),
            F.sum(F.expr("int(t_value <> f_value)")).alias("altered"),
            F.sum(F.expr("int(t_value <> f_value AND NOT t_flag)")).alias("missed"),
            F.sum(F.expr("int(t_flag <> f_flag)")).alias("flags"),
            F.sum(F.expr("int(NOT (t_image <=> f_image))")).alias("images"),
        ).first()
        assert counts["rows"] == 20_000 and counts["altered"] > 100, (name, counts)
        assert (counts["missed"], counts["flags"], counts["images"]) == (0, 0, 0), (name, counts)
