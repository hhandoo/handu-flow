"""Tables that are not Delta, read by several runs of one Spark session.

Spark keeps the file list of such a table for the session. Feeds and checks that read one
through their own SQL, or one that the user cached, used the old rows in every later run and
reported success. Each test adds a file between two runs of a real project. Found on 2026-12-26.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from hf_qa_helpers import Project, World, feed_yaml


def landing(world: World, tmp_path: Path, name: str) -> Path:
    """A CSV table with the row 1; ``add`` puts another file next to it."""

    folder = tmp_path / name
    folder.mkdir()
    add(folder, 1)
    world.sql(f"CREATE TABLE {world.src(name)} (id INT, v STRING) USING csv LOCATION '{folder}'")
    return folder


def add(folder: Path, number: int) -> None:
    (folder / f"{number}.csv").write_text(f"{number},v{number}\n", encoding="utf-8")


def ids(world: World, name: str = "tgt") -> list[int]:
    return sorted(row["id"] for row in world.spark.table(world.tgt(name)).collect())


def project(world: World, tmp_path: Path, **feed: Any) -> Project:
    built = Project(tmp_path / "project", staging_db=world.staging_db)
    source, target = (world.source_db, "src"), (world.target_db, "tgt")
    built.add_feed("feed.yml", feed_yaml("feed", "FULL_LOAD", source, target, **feed))
    return built


def custom_check(world: World, fail: str, **group: Any) -> list[dict[str, Any]]:
    check = {
        "name": "custom_check",
        "sql_query_full_dataset": f"SELECT * FROM {world.src()}",
        "sql_query_fail_dataset": fail,
    }
    return [
        {
            "check_group_identifier": "listed",
            "description": "ids against a list in files",
            "run_type": "PRE_LOAD",
            "column": "id",
            "checks": [check],
            **group,
        }
    ]


@pytest.mark.parametrize("view", [False, True], ids=["table", "view"])
def test_a_table_joined_by_a_custom_selection(world: World, tmp_path: Path, view: bool) -> None:
    world.create_source("id INT, x STRING", [(1, "a"), (2, "b"), (3, "c")])
    folder = landing(world, tmp_path, "list")
    name = "list"
    if view:
        world.sql(f"CREATE VIEW {world.src('seen')} AS SELECT * FROM {world.src('list')}")
        name = "seen"
    built = project(world, tmp_path, custom_selection={"enabled": True, "sql_file": "sql/s.sql"})
    built.files["sql/s.sql"] = (
        f"WITH l AS (SELECT id, v FROM {world.src(name)}) "
        f"SELECT s.id, l.v FROM {world.src()} s JOIN l ON l.id = s.id"
    )
    for number in (1, 2, 3):
        add(folder, number)
        assert built.run(world.spark).success
        assert ids(world) == list(range(1, number + 1))


def test_a_list_of_bad_ids_read_by_a_custom_check(world: World, tmp_path: Path) -> None:
    world.create_source("id INT, x STRING", [(1, "a")])
    folder = landing(world, tmp_path, "bad")
    fail = f"SELECT s.* FROM {world.src()} s JOIN {world.src('bad')} b ON b.id = s.id AND b.id > 1"
    built = project(world, tmp_path, checks=custom_check(world, fail))
    assert built.run(world.spark).success
    world.sql(f"INSERT INTO {world.src()} VALUES (2, 'b')")
    add(folder, 2)
    result = built.run(world.spark)
    assert not result.success and result.stage == "PRE_LOAD_CHECKS", result
    assert ids(world) == [1]


def test_a_list_of_known_ids_read_by_a_custom_check(world: World, tmp_path: Path) -> None:
    world.create_source("id INT, x STRING", [(1, "a")])
    folder = landing(world, tmp_path, "known")
    known = world.src("known")
    fail = f"SELECT s.* FROM {world.src()} s LEFT ANTI JOIN {known} k ON k.id = s.id"
    checks = custom_check(world, fail, dependency_datasets=[known])
    built = project(world, tmp_path, checks=checks)
    for number in (1, 2, 3):
        if number > 1:
            world.sql(f"INSERT INTO {world.src()} VALUES ({number}, 'x')")
            add(folder, number)
        result = built.run(world.spark)
        assert result.success, result
        assert ids(world) == list(range(1, number + 1))


@pytest.mark.parametrize("how", ["CACHE TABLE", "DataFrame.cache", "view"])
def test_a_source_the_user_cached(world: World, tmp_path: Path, how: str) -> None:
    folder = landing(world, tmp_path, "src")
    built = project(world, tmp_path)
    built.feeds["feed.yml"]["source"]["format"] = "csv"
    if how == "view":
        world.sql(f"CREATE VIEW {world.src('seen')} AS SELECT * FROM {world.src()}")
        built.feeds["feed.yml"]["source"]["name"] = "seen"
        world.sql(f"CACHE TABLE {world.src('seen')}")
    elif how == "CACHE TABLE":
        world.sql(f"CACHE TABLE {world.src()}")
    else:
        assert world.spark.table(world.src()).cache().count() == 1
    try:
        for number in (1, 2, 3):
            add(folder, number)
            assert built.run(world.spark).success
            assert ids(world) == list(range(1, number + 1))
    finally:
        world.spark.catalog.clearCache()
