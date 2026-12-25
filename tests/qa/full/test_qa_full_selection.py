"""custom_selection: the target holds the query's result at one version of every table.

docs/load-types.md "FULL_LOAD": the tables the query names are pinned, and a change of
the query or of any table it reads loads the target again. The oracle runs the query
itself on the source tables.
"""

from __future__ import annotations

import shutil
from pathlib import Path

import pytest
from hf_qa_full_helpers import table_location
from hf_qa_helpers import (
    Project,
    World,
    assert_same_rows,
    feed_yaml,
    latest_data_version,
    table_rows,
)

from handuflow.data_flow_manager.exceptions import LoadExecutionError
from handuflow.data_flow_manager.load_strategy import FullLoadStrategy

FULL = "FULL_LOAD"


def project(world: World, tmp_path: Path, sql: str | None) -> Project:
    built = Project(tmp_path / "project", staging_db=world.staging_db)
    selection = {"enabled": sql is not None, "sql_file": "sql/selection.sql"}
    built.add_feed(
        "full/selection.yml",
        feed_yaml(
            "sel_feed",
            FULL,
            (world.source_db, "src"),
            (world.target_db, "tgt"),
            custom_selection=selection,
        ),
    )
    built.files["sql/selection.sql"] = sql or "SELECT 1 AS id"
    return built


def run(built: Project, world: World) -> str:
    """Run it; whether the target was RELOADED or UNCHANGED."""

    before = latest_data_version(world.spark, world.tgt())
    result = built.run(world.spark)
    assert result.success is True, result
    return "UNCHANGED" if latest_data_version(world.spark, world.tgt()) == before else "RELOADED"


def check(world: World, sql: str, columns: list[str]) -> None:
    expected = [r.asDict() for r in world.spark.sql(sql).collect()]
    assert_same_rows(expected, table_rows(world.spark, world.tgt()), columns, label=sql)


SHAPES = {
    "join": "SELECT s.id, d.r FROM {src} s LEFT JOIN {dim} d ON s.id = d.id",
    "cte_named_like_its_table": (
        "WITH dim AS (SELECT * FROM {dim}) SELECT s.id, dim.r FROM {src} s, dim WHERE s.id = dim.id"
    ),
    "subqueries": (
        "/* é😀 */ SELECT id, (SELECT max(r) FROM {dim}) AS r FROM {src} "
        "WHERE id IN (SELECT id FROM {dim}); -- done"
    ),
    "view": "SELECT s.id, v.r FROM {src} s JOIN {view} v ON s.id = v.id",
    "only_the_other_table": "SELECT id, r FROM {dim}",
    "recursive": (
        "WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM t WHERE n < 2) "
        "SELECT t.n AS id, d.r FROM t JOIN {dim} d ON t.n = d.id"
    ),
    "union_sample": "SELECT id, r FROM {dim} TABLESAMPLE (100 PERCENT) UNION ALL TABLE {dim}",
}


@pytest.mark.parametrize("shape", SHAPES)
def test_target_follows_every_table_of_the_query(world: World, tmp_path: Path, shape: str) -> None:
    world.create_source("id INT, name STRING", [(1, "a"), (2, "b")])
    dim = world.create_source("id INT, r STRING", [(1, "x"), (2, "y")], name="dim")
    view = world.src("dim_view")
    world.sql(f"CREATE VIEW {view} AS SELECT * FROM {dim}")
    sql = SHAPES[shape].format(src=world.src(), dim=dim, view=view)
    built = project(world, tmp_path, sql)
    assert built.run(world.spark).success is True
    check(world, sql, ["id", "r"])
    assert run(built, world) == "UNCHANGED"
    world.sql(f"UPDATE {dim} SET r = 'new' WHERE id = 1")
    assert run(built, world) == "RELOADED"
    check(world, sql, ["id", "r"])
    assert run(built, world) == "UNCHANGED"


@pytest.mark.parametrize("through_view", [False, True])
def test_a_joined_table_that_changes_during_the_load(
    world: World, tmp_path: Path, monkeypatch, through_view: bool
) -> None:
    """The commit lands after the load was planned. A pinned table is read at the planned
    version; one read through a view may be newer. Either way the next run settles it."""

    world.create_source("id INT", [(1,)])
    dim = world.create_source("id INT, r STRING", [(1, "old")], name="dim")
    name = dim
    if through_view:
        name = world.src("dim_view")
        world.sql(f"CREATE VIEW {name} AS SELECT * FROM {dim}")
    sql = f"SELECT s.id, d.r FROM {world.src()} s JOIN {name} d ON s.id = d.id"
    built = project(world, tmp_path, sql)
    original = FullLoadStrategy._write_staging
    late: list[int] = []

    def commit_then_stage(self, frame):
        if not late:
            late.append(1)
            world.sql(f"UPDATE {dim} SET r = 'new'")
        return original(self, frame)

    monkeypatch.setattr(FullLoadStrategy, "_write_staging", commit_then_stage)
    assert built.run(world.spark).success is True and late
    if not through_view:
        assert [r["r"] for r in table_rows(world.spark, world.tgt())] == ["old"]
    assert run(built, world) == "RELOADED"
    check(world, sql, ["id", "r"])
    assert run(built, world) == "UNCHANGED"


def test_changes_of_the_query_itself(world: World, tmp_path: Path) -> None:
    world.create_source("id INT, name STRING", [(1, "a"), (2, "b")])
    first = f"SELECT id, name FROM {world.src()} WHERE id = 1"
    assert project(world, tmp_path, first).run(world.spark).success is True
    second = f"SELECT id, name FROM {world.src()} WHERE id = 2"
    assert run(project(world, tmp_path, second), world) == "RELOADED"
    check(world, second, ["id", "name"])
    # Switched off: the target is the source table again, and stays so.
    plain = project(world, tmp_path, None)
    assert run(plain, world) == "RELOADED"
    check(world, f"SELECT * FROM {world.src()}", ["id", "name"])
    assert run(plain, world) == "UNCHANGED"
    # Switched on again without any change of the source.
    assert run(project(world, tmp_path, second), world) == "RELOADED"
    check(world, second, ["id", "name"])


def test_a_table_without_versions_loads_every_time(world: World, tmp_path: Path) -> None:
    world.create_source("id INT", [(1,), (2,)])
    other = world.src("plain")
    world.sql(f"CREATE TABLE {other} (id INT, r STRING) USING parquet")
    world.sql(f"INSERT INTO {other} VALUES (1, 'x')")
    sql = f"SELECT s.id, p.r FROM {world.src()} s JOIN {other} p ON s.id = p.id"
    built = project(world, tmp_path, sql)
    assert built.run(world.spark).success is True
    assert run(built, world) == "RELOADED"
    world.sql(f"INSERT INTO {other} VALUES (2, 'y')")
    assert run(built, world) == "RELOADED"
    check(world, sql, ["id", "r"])
    # Switched off afterwards: the plain source again.
    assert run(project(world, tmp_path, None), world) == "RELOADED"
    check(world, f"SELECT * FROM {world.src()}", ["id"])


def test_a_view_that_is_redefined(world: World, tmp_path: Path) -> None:
    world.create_source("id INT", [(1,), (2,)])
    view = world.src("v")
    world.sql(f"CREATE VIEW {view} AS SELECT id FROM {world.src()} WHERE id = 1")
    sql = f"SELECT id FROM {view}"
    built = project(world, tmp_path, sql)
    assert built.run(world.spark).success is True
    assert run(built, world) == "UNCHANGED"
    world.sql(f"CREATE OR REPLACE VIEW {view} AS SELECT id FROM {world.src()} WHERE id = 2")
    assert run(built, world) == "RELOADED"
    check(world, sql, ["id"])


@pytest.mark.parametrize("history_readable", [True, False])
@pytest.mark.parametrize("plain_first", [False, True])
def test_a_crash_before_recording_is_not_forgotten(
    world: World, tmp_path: Path, monkeypatch, plain_first: bool, history_readable: bool
) -> None:
    """A run with a new query stops after its overwrite; then the old configuration comes
    back. The recorded version and query match again, but the target holds the other rows.
    So also when the stopped run could not read the source's history and reloaded for that."""

    world.create_source("id INT, name STRING", [(1, "a"), (2, "b")])
    first = None if plain_first else f"SELECT id, name FROM {world.src()} WHERE id = 1"
    second = f"SELECT id, name FROM {world.src()} WHERE id = 2"
    assert project(world, tmp_path, first).run(world.spark).success is True
    original = FullLoadStrategy._set_table_properties

    def stop(self, table, properties):
        if "handuflow.sourceVersion" in properties:
            raise RuntimeError("stopped before recording")
        return original(self, table, properties)

    with monkeypatch.context() as patched:
        patched.setattr(FullLoadStrategy, "_set_table_properties", stop)
        if not history_readable:
            patched.setattr(FullLoadStrategy, "_quiet_seconds", lambda *_: None)
        with pytest.raises(LoadExecutionError):
            project(world, tmp_path, second).run(world.spark)
    check(world, second, ["id", "name"])  # the overwrite did happen
    assert run(project(world, tmp_path, first), world) == "RELOADED"
    check(world, first or f"SELECT * FROM {world.src()}", ["id", "name"])


def test_variables_and_a_recreated_table(world: World, tmp_path: Path) -> None:
    """A changed ${...} setting is a changed query, and a table that the query reads at a
    version of its own can be dropped and created again with other rows."""

    world.create_source("id INT", [(1,), (2,)])
    dim = world.create_source("id INT, r STRING", [(1, "old"), (2, "old")], name="dim")
    setting = f"qa.wanted{world.tag}"
    sql = (
        f"SELECT s.id, d.r FROM {world.src()} s JOIN {dim} VERSION AS OF 1 d "
        f"ON s.id = d.id WHERE s.id = ${{{setting}}}"
    )
    built = project(world, tmp_path, sql)
    try:
        world.spark.conf.set(setting, "1")
        assert built.run(world.spark).success is True
        assert run(built, world) == "UNCHANGED"
        world.spark.conf.set(setting, "2")
        assert run(built, world) == "RELOADED"
        check(world, sql, ["id", "r"])
        world.sql(f"DROP TABLE {dim}")
        world.create_source("id INT, r STRING", [(1, "new"), (2, "new")], name="dim")
        assert run(built, world) == "RELOADED"
        assert [r["r"] for r in table_rows(world.spark, world.tgt())] == ["new"]
    finally:
        world.spark.conf.unset(setting)


def test_variables_come_from_the_session_of_the_run(world: World, tmp_path: Path) -> None:
    """Two feeds of one wave on spark.newSession(): their threads have no active session of
    their own, and the first session has another value for the setting."""

    world.create_source("id INT", [(1,), (2,)])
    setting = f"qa.wanted{world.tag}"
    sql = f"SELECT id, 'v${{{setting}}}' AS v FROM {world.src()} WHERE id = ${{{setting}}}"
    built = project(world, tmp_path, sql)
    built.add_feed(
        "second.yml",
        feed_yaml(
            "second",
            "FULL_LOAD",
            (world.source_db, "src"),
            (world.target_db, "second"),
            custom_selection={"enabled": True, "sql_file": "sql/second.sql"},
        ),
    )
    built.files["sql/second.sql"] = sql
    other = world.spark.newSession()
    try:
        world.spark.conf.set(setting, "1")
        for value in ("2", "1"):
            other.conf.set(setting, value)
            assert built.run(other).success is True
            for name in ("tgt", "second"):
                rows = table_rows(world.spark, f"{world.target_db}.{name}")
                assert [(r["id"], r["v"]) for r in rows] == [(int(value), f"v{value}")]
    finally:
        world.spark.conf.unset(setting)
        world.spark.sql("SELECT 1")  # makes the first session the active one again


def test_copied_tables_that_share_a_table_id(world: World, tmp_path: Path) -> None:
    """A copied directory has the same Delta table id but versions of its own."""

    world.create_source("id INT", [(1,), (2,)])
    location = table_location(world.spark, world.src())
    copy = tmp_path / "copy"
    shutil.copytree(location, copy)
    world.insert("id INT", [(3,)])
    world.sql(f"DELETE FROM delta.`{copy}` WHERE id = 1")
    world.sql(f"INSERT INTO delta.`{copy}` VALUES (4)")
    sql = f"SELECT id, 's' AS o FROM {world.src()} UNION ALL SELECT id, 'c' FROM delta.`{copy}`"
    built = project(world, tmp_path, sql)
    assert built.run(world.spark).success is True
    check(world, sql, ["id", "o"])
    world.sql(f"INSERT INTO delta.`{copy}` VALUES (5)")
    assert run(built, world) == "RELOADED"
    check(world, sql, ["id", "o"])


def test_a_sql_function_that_reads_a_table(world: World, tmp_path: Path) -> None:
    world.create_source("id INT", [(1,), (2,)])
    dim = world.create_source("id INT", [(10,)], name="dim")
    function = f"{world.source_db}.top"
    world.sql(f"CREATE FUNCTION {function}() RETURNS INT RETURN SELECT max(id) FROM {dim}")
    sql = f"SELECT id, {function}() AS top FROM {world.src()}"
    built = project(world, tmp_path, sql)
    assert built.run(world.spark).success is True
    world.insert("id INT", [(20,)], name="dim")
    assert run(built, world) == "RELOADED"
    check(world, sql, ["id", "top"])
