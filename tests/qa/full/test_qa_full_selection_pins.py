"""custom_selection reads every table at the version noted when the load was planned.

Also when the parsed query holds a name twice, when a table's columns change after the pin,
and for columns with extra metadata.
"""

from __future__ import annotations

from dataclasses import replace
from pathlib import Path

import pytest
from hf_qa_full_helpers import hf_qa_full_fast_listing  # noqa: F401 - autouse fixture
from hf_qa_helpers import World, assert_same_rows, latest_version, snapshot, table_rows

from handuflow.data_flow_manager.dataclass.custom_selection import CustomSelection
from handuflow.data_flow_manager.dataclass.feed_specs import FeedSpecs
from handuflow.data_flow_manager.load_strategy import STRATEGIES
from handuflow.data_flow_manager.run_snapshot import resolve_snapshot
from handuflow.platform.exceptions import DataFlowError

FULL = "FULL_LOAD"


def pinned_run(world: World, tmp_path: Path, sql: str, *, pre_load: bool = False):
    """Pin the source now, as a run does; the returned call loads with that pin."""

    path = tmp_path / "selection.sql"
    path.write_text(sql, encoding="utf-8")
    manifest = replace(
        world.manifest(FULL),
        feed_specs=FeedSpecs(
            primary_key="id",
            custom_selection=CustomSelection(enabled=True, sql_file=str(path)),
        ),
    )
    context = world.context("probe")
    context.run_snapshot = resolve_snapshot(
        world.spark,
        [manifest],
        run_id="probe",
        logger=world.logger,
        pre_load_feeds=["feed"] if pre_load else [],
    )
    return lambda: STRATEGIES[FULL](manifest, context).execute()


# Spark's parser copies the CASE operand into every WHEN branch, and the FROM clause into
# every SELECT that follows it. "plain" is the control.
QUERIES = {
    "plain": "SELECT s.id, 'one' AS mode FROM {src} s",
    "simple_case": (
        "SELECT s.id, CASE (SELECT max(m) FROM {dim}) WHEN 1 THEN 'one' WHEN 2 THEN 'two' END "
        "AS mode FROM {src} s"
    ),
    "from_first_two_selects": (
        "FROM {src} SELECT id, 'one' AS mode WHERE id < 2 SELECT id, 'one' AS mode WHERE id >= 2"
    ),
}


@pytest.mark.parametrize("pre_load", [False, True])
@pytest.mark.parametrize("shape", QUERIES)
def test_source_is_read_at_the_pin(world: World, tmp_path: Path, shape: str, pre_load) -> None:
    world.create_source("id INT", [(1,), (2,)])
    dim = world.create_source("m INT", [(1,)], name="dim")
    pinned = latest_version(world.spark, world.src())
    sql = QUERIES[shape].format(src=world.src(), dim=dim)
    world.spark.sql(sql).collect()  # the query itself is valid
    load = pinned_run(world, tmp_path, sql, pre_load=pre_load)
    world.insert("id INT", [(3,)])

    result = load()

    assert result.source_version == pinned
    expected = [{"id": r["id"], "mode": "one"} for r in snapshot(world.spark, world.src(), pinned)]
    assert_same_rows(expected, table_rows(world.spark, world.tgt()), ["id", "mode"], label=shape)


CHANGES = {
    "add_column": "ALTER TABLE {src} ADD COLUMNS (extra STRING)",
    "drop_column": "ALTER TABLE {src} DROP COLUMN name",
}


@pytest.mark.parametrize("pre_load", [False, True])
@pytest.mark.parametrize("change", CHANGES)
def test_schema_change_after_the_pin(world: World, tmp_path: Path, change: str, pre_load) -> None:
    world.create_source("id INT, name STRING", [(1, "a"), (2, "b")])
    world.sql(
        f"ALTER TABLE {world.src()} SET TBLPROPERTIES ('delta.columnMapping.mode' = 'name', "
        "'delta.minReaderVersion' = '2', 'delta.minWriterVersion' = '5')"
    )
    pinned = latest_version(world.spark, world.src())
    load = pinned_run(world, tmp_path, f"SELECT * FROM {world.src()}", pre_load=pre_load)
    world.sql(CHANGES[change].format(src=world.src()))
    world.sql(f"INSERT INTO {world.src()} (id) VALUES (3)")

    result = load()

    assert result.source_version == pinned
    names = [c for c in world.spark.table(world.tgt()).columns if not c.startswith("__x_")]
    assert names == ["id", "name"]
    assert_same_rows(
        snapshot(world.spark, world.src(), pinned),
        table_rows(world.spark, world.tgt()),
        ["id", "name"],
        label=change,
    )


@pytest.mark.parametrize("pre_load", [False, True])
def test_source_named_directly_beside_a_parquet_table(
    world: World, tmp_path: Path, pre_load
) -> None:
    world.create_source("id INT", [(1,), (2,)])
    other = world.src("plain")
    world.sql(f"CREATE TABLE {other} (id INT, r STRING) USING parquet")
    world.sql(f"INSERT INTO {other} VALUES (1, 'x'), (2, 'y'), (3, 'z')")
    pinned = latest_version(world.spark, world.src())
    sql = f"SELECT s.id, p.r FROM {world.src()} s JOIN {other} p ON s.id = p.id"
    load = pinned_run(world, tmp_path, sql, pre_load=pre_load)
    world.insert("id INT", [(3,)])

    if pre_load:
        # A query that also reads something without a version could read the source in a way
        # that is not seen (table_changes, its files), so the guard applies (documented).
        with pytest.raises(DataFlowError) as caught:
            load()
        assert caught.value.code == "HF-LOAD-026"
        assert not world.spark.catalog.tableExists(world.tgt())
        return
    result = load()

    assert result.source_version == pinned
    lookup = {1: "x", 2: "y", 3: "z"}
    expected = [
        {"id": r["id"], "r": lookup[r["id"]]} for r in snapshot(world.spark, world.src(), pinned)
    ]
    assert_same_rows(expected, table_rows(world.spark, world.tgt()), ["id", "r"])


SHAPES = {
    "char": ("id INT, c CHAR(3)", ""),
    "varchar_comment": ("id INT COMMENT 'key', c VARCHAR(5) COMMENT 'text'", ""),
    "default": (
        "id INT, c INT",
        "TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'supported')",
    ),
    "generated": ("id INT, c INT GENERATED ALWAYS AS (id + 1)", ""),
    "identity": ("id INT, c BIGINT GENERATED ALWAYS AS IDENTITY", ""),
    "mapping": (
        "id INT NOT NULL, c STRUCT<a: INT>",
        "TBLPROPERTIES ('delta.columnMapping.mode' = 'name')",
    ),
}


@pytest.mark.parametrize("shape", SHAPES)
def test_every_column_shape_is_pinned(world: World, tmp_path: Path, shape: str) -> None:
    columns, properties = SHAPES[shape]
    world.sql(f"CREATE TABLE {world.src()} ({columns}) USING DELTA {properties}")
    if shape == "default":  # Delta takes a default only once the table has the feature
        world.sql(f"ALTER TABLE {world.src()} ALTER COLUMN c SET DEFAULT 7")
    world.sql(f"INSERT INTO {world.src()} (id) VALUES (1), (2)")
    pinned = latest_version(world.spark, world.src())
    load = pinned_run(world, tmp_path, f"SELECT * FROM {world.src()}")
    world.sql(f"INSERT INTO {world.src()} (id) VALUES (3)")
    assert load().source_version == pinned
    assert_same_rows(
        snapshot(world.spark, world.src(), pinned),
        table_rows(world.spark, world.tgt()),
        ["id", "c"],
        label=shape,
    )
