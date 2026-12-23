"""The QA harness itself works: a direct strategy load and an Orchestrator project run."""

from __future__ import annotations

from pathlib import Path

from hf_qa_helpers import (
    Project,
    World,
    assert_same_rows,
    business_columns,
    feed_yaml,
    latest_version,
    snapshot,
    table_rows,
)

SCHEMA = "id INT, name STRING"


def test_direct_full_load_matches_pinned_snapshot(world: World) -> None:
    world.create_source(SCHEMA, [(1, "a"), (2, "b"), (3, None)])
    version = latest_version(world.spark, world.src())
    result = world.load("FULL_LOAD")
    assert result.success
    assert result.source_version == version
    expected = snapshot(world.spark, world.src(), version)
    actual = table_rows(world.spark, world.tgt())
    assert_same_rows(expected, actual, business_columns(actual[0]))


def test_orchestrator_project_run(world: World, tmp_path: Path) -> None:
    world.create_source(SCHEMA, [(1, "a"), (2, "b")])
    project = Project(tmp_path / "project", staging_db=world.staging_db)
    project.add_feed(
        "f.yml",
        feed_yaml("f1", "FULL_LOAD", (world.source_db, "src"), (world.target_db, "tgt")),
    )
    result = project.run(world.spark)
    assert result.success, result
    assert_same_rows(
        snapshot(world.spark, world.src()), table_rows(world.spark, world.tgt()), ["id", "name"]
    )
