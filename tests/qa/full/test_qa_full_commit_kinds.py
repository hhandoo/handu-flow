"""No commit that changes rows or columns may be taken for housekeeping."""

from __future__ import annotations

from pathlib import Path

from hf_qa_full_helpers import hf_qa_full_fast_listing  # noqa: F401 - autouse fixture
from hf_qa_helpers import Project, World, assert_same_rows, feed_yaml, snapshot, table_rows
from pyspark.errors import PySparkException

FULL = "FULL_LOAD"
# (statement, mode the docs promise; None: not checked, only the table's content is)
STEPS = [
    ("VACUUM {src}", "UNCHANGED"),
    ("OPTIMIZE {src}", "RELOAD"),
    ("ANALYZE TABLE {src} COMPUTE STATISTICS FOR ALL COLUMNS", None),
    ("ALTER TABLE {src} CLUSTER BY (id)", None),
    ("DELETE FROM {src} WHERE id = 1", "RELOAD"),
    ("REORG TABLE {src} APPLY (PURGE)", None),
    ("ALTER TABLE {src} ALTER COLUMN n TYPE INT", "RELOAD"),
    ("ALTER TABLE {src} ADD COLUMNS (extra STRING)", "RELOAD"),
    ("ALTER TABLE {src} RENAME COLUMN name TO label", "RELOAD"),
    ("RESTORE TABLE {src} TO VERSION AS OF {first}", "RELOAD"),
    ("TRUNCATE TABLE {src}", "RELOAD"),
]


def business(spark, table: str) -> list[tuple[str, str]]:
    return [
        (f.name, f.dataType.simpleString())
        for f in spark.table(table).schema.fields
        if not f.name.startswith("__x_")
    ]


def test_full_load_follows_every_kind_of_commit(world: World) -> None:
    spark, src = world.spark, world.src()
    world.sql(
        f"CREATE TABLE {src} (id INT, name STRING, n SMALLINT) USING DELTA TBLPROPERTIES ("
        "'delta.enableTypeWidening' = 'true', 'delta.columnMapping.mode' = 'name', "
        "'delta.enableDeletionVectors' = 'true')"
    )
    world.sql(f"INSERT INTO {src} VALUES (1, 'a', 1), (2, 'b', 2)")
    world.sql(f"INSERT INTO {src} VALUES (3, 'c', 3)")
    first = spark.sql(f"DESCRIBE HISTORY {src}").selectExpr("max(version)").first()[0]
    world.load(FULL)
    for statement, mode in STEPS:
        try:
            world.sql(statement.format(src=src, first=first))
        except PySparkException as error:
            # Spark refuses e.g. ANALYZE TABLE for a v2 table: no commit, nothing to check.
            if mode is not None:
                raise
            print(f"skipped, refused by Spark/Delta: {statement}: {str(error)[:200]}")
            continue
        result = world.load(FULL)
        names = business(spark, src)
        assert business(spark, world.tgt()) == names, statement
        rows = table_rows(spark, world.tgt())
        assert_same_rows(snapshot(spark, src), rows, [n for n, _ in names], label=statement)
        if mode is not None:
            assert result.load_mode == mode, statement


def test_a_column_added_by_a_merge_without_rows_reaches_the_next_feed(
    world: World, tmp_path: Path
) -> None:
    """src -> a (INCREMENTAL_CDC, with the lease) -> b (FULL_LOAD, a query on a)."""

    spark, a, b = world.spark, f"{world.target_db}.a", f"{world.target_db}.b"
    world.create_source("id INT, name STRING", [(1, "a"), (2, "b")])
    built = Project(tmp_path / "project", staging_db=world.staging_db)
    built.add_feed(
        "a.yml",
        feed_yaml("feed_a", "INCREMENTAL_CDC", (world.source_db, "src"), (world.target_db, "a")),
    )
    built.add_feed(
        "b.yml",
        feed_yaml(
            "feed_b",
            FULL,
            (world.target_db, "a"),
            (world.target_db, "b"),
            depends_on=["feed_a"],
            custom_selection={"enabled": True, "sql_file": "sql/b.sql"},
        ),
    )
    built.files["sql/b.sql"] = (
        "SELECT * EXCEPT (__x_run_id, __x_row_hash, __x_load_type, __x_ingestion_date, "
        f"__x_source_version) FROM {a}"
    )
    assert built.run(spark).success is True
    world.sql(f"ALTER TABLE {world.src()} ADD COLUMNS (extra STRING)")
    world.sql(f"UPDATE {world.src()} SET name = name")  # new column, no new value
    assert built.run(spark).success is True
    assert business(spark, b) == business(spark, a)
    names = [n for n, _ in business(spark, a)]
    assert_same_rows(table_rows(spark, a), table_rows(spark, b), names)
    world.sql(f"UPDATE {world.src()} SET extra = 'x' WHERE id = 1")
    assert built.run(spark).success is True
    assert_same_rows(snapshot(spark, world.src()), table_rows(spark, b), ["id", "name", "extra"])
