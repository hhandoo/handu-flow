"""Runs in which nothing changed, through a chain of feeds with the target lease on.

Every run takes a lease on each target, which adds commits that change no row. Those are
not changes: docs/load-types.md "FULL_LOAD" reloads when the source changed. A needless
reload is not harmless, because an APPEND_LOAD that reads the target appends the rows of an
overwrite again.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from hf_qa_helpers import Project, World, feed_yaml, latest_data_version, table_property, table_rows

from handuflow.data_flow_manager.load_strategy import full_load, incremental

# Leaves the upstream's metadata columns out.
BUSINESS = {
    "type": "struct",
    "fields": [
        {"name": "id", "type": "integer", "nullable": True, "metadata": {}},
        {"name": "name", "type": "string", "nullable": True, "metadata": {}},
    ],
}


@pytest.mark.parametrize("first", ["FULL_LOAD", "INCREMENTAL_CDC", "APPEND_LOAD"])
def test_runs_without_a_change_load_nothing_again(
    world: World, tmp_path: Path, monkeypatch, first: str
) -> None:
    """source -> a -> b (FULL_LOAD) -> c (APPEND_LOAD), and d, a query that joins a."""

    spark = world.spark
    world.create_source("id INT, name STRING", [(1, "a"), (2, "b")])
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {world.target_db}")
    built = Project(tmp_path / "project", staging_db=world.staging_db)
    source, target = world.source_db, world.target_db
    built.add_feed("a.yml", feed_yaml("feed_a", first, (source, "src"), (target, "a")))
    for name, load_type, upstream in (("b", "FULL_LOAD", "a"), ("c", "APPEND_LOAD", "b")):
        built.add_feed(
            f"{name}.yml",
            feed_yaml(
                f"feed_{name}",
                load_type,
                (target, upstream),
                (target, name),
                depends_on=[f"feed_{upstream}"],
                enforce_schema=BUSINESS,
            ),
        )
    built.add_feed(
        "d.yml",
        feed_yaml(
            "feed_d",
            "FULL_LOAD",
            (source, "src"),
            (target, "d"),
            depends_on=["feed_a"],
            custom_selection={"enabled": True, "sql_file": "sql/d.sql"},
        ),
    )
    built.files["sql/d.sql"] = (
        f"SELECT s.id, a.name FROM {world.src()} s JOIN {target}.a a ON s.id = a.id"
    )
    spark.conf.set("spark.databricks.delta.properties.defaults.enableChangeDataFeed", "true")
    try:
        assert built.run(spark).success is True
        versions = {n: latest_data_version(spark, f"{target}.{n}") for n in "abcd"}
        for _ in range(2):
            assert built.run(spark).success is True
        assert {n: latest_data_version(spark, f"{target}.{n}") for n in "abcd"} == versions
        assert len(table_rows(spark, f"{target}.c")) == 2
        world.insert("id INT, name STRING", [(3, "c")])
        assert built.run(spark).success is True
        for name in "abd":
            rows = table_rows(spark, f"{target}.{name}")
            assert sorted((r["id"], r["name"]) for r in rows) == [(1, "a"), (2, "b"), (3, "c")]
        # Progress that was not recorded for a day is recorded, which is no change either.
        for module in (full_load, incremental):
            monkeypatch.setattr(module, "RECORD_AFTER_SECONDS", -1.0)
        appended = table_rows(spark, f"{target}.c")
        before = int(table_property(spark, f"{target}.b", "handuflow.sourceVersion"))
        loaded = {n: {r["__x_run_id"] for r in table_rows(spark, f"{target}.{n}")} for n in "abd"}
        for _ in range(2):
            assert built.run(spark).success is True
        assert int(table_property(spark, f"{target}.b", "handuflow.sourceVersion")) > before
        assert {
            n: {r["__x_run_id"] for r in table_rows(spark, f"{target}.{n}")} for n in "abd"
        } == loaded
        assert table_rows(spark, f"{target}.c") == appended
        if first != "FULL_LOAD":
            # The source rewrites its rows with the same values, and a table is compacted:
            # commits land on a and b, but no row of them changes.
            world.sql(f"UPDATE {world.src()} SET name = name")
            world.sql(f"OPTIMIZE {target}.a")
            assert built.run(spark).success is True
            assert {r["__x_run_id"] for r in table_rows(spark, f"{target}.b")} == loaded["b"]
            assert table_rows(spark, f"{target}.c") == appended
    finally:
        spark.conf.unset("spark.databricks.delta.properties.defaults.enableChangeDataFeed")
