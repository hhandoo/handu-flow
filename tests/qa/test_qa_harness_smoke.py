"""The QA harness itself works: a direct strategy load and an Orchestrator project run."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from hf_qa_helpers import (
    Project,
    World,
    assert_same_rows,
    business_columns,
    change_free_lease_versions,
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


# ------------------------------------------------- the lease commit oracle can fail

USER_METADATA = "spark.databricks.delta.commitInfo.userMetadata"


def _lease_tagged(world: World, statement: str, metadata: str = "handuflow:lease:{}") -> int:
    """Run ``statement`` as a commit whose userMetadata is ``metadata``; its version.

    It carries a Delta transaction id, as every lease commit does: without one Delta
    records no commit for an UPDATE that changes nothing.
    """

    confs = {
        USER_METADATA: metadata,
        "spark.databricks.delta.write.txnAppId": "qa:lease-oracle",
        "spark.databricks.delta.write.txnVersion": str(latest_version(world.spark, world.src())),
    }
    for key, value in confs.items():
        world.spark.conf.set(key, value)
    try:
        world.sql(statement)
    finally:
        for key in confs:
            world.spark.conf.unset(key)
    return latest_version(world.spark, world.src())


def test_a_change_free_lease_commit_is_recognised(world: World) -> None:
    world.create_source(SCHEMA, [(1, "a"), (2, "b")])
    noop = f"UPDATE {world.src()} SET id = id WHERE false"
    lease = _lease_tagged(world, noop)
    _lease_tagged(world, noop, metadata="ordinary")

    assert change_free_lease_versions(world.spark, world.src()) == {lease}


@pytest.mark.parametrize(
    "statement",
    [
        pytest.param("UPDATE {t} SET name = 'x' WHERE id = 1", id="update"),
        pytest.param("INSERT INTO {t} VALUES (3, 'c')", id="insert"),
        pytest.param("DELETE FROM {t}", id="delete_whole_files"),
        pytest.param(
            "MERGE INTO {t} t USING (SELECT 1 AS id) s ON t.id = s.id WHEN MATCHED THEN DELETE",
            id="delete_only_merge",
        ),
        pytest.param("ALTER TABLE {t} SET TBLPROPERTIES ('a' = 'b')", id="alter"),
    ],
)
def test_a_lease_commit_that_changes_the_table_fails_the_oracle(
    world: World, statement: str
) -> None:
    """A commit tagged as a lease commit is never left out when it changed anything."""
    world.create_source(SCHEMA, [(1, "a"), (2, "b")])
    before = latest_version(world.spark, world.src())
    assert _lease_tagged(world, statement.format(t=world.src())) > before

    with pytest.raises(AssertionError, match="a lease commit"):
        change_free_lease_versions(world.spark, world.src())


def test_missing_metrics_do_not_hide_a_change(world: World) -> None:
    """The log's actions decide, so a changing UPDATE without metrics still fails."""
    world.create_source(SCHEMA, [(1, "a"), (2, "b")])
    _lease_tagged(world, f"UPDATE {world.src()} SET name = 'x' WHERE id = 1")

    class NoMetrics:
        def sql(self, query: str) -> Any:
            frame = world.spark.sql(query)
            if not query.startswith("DESCRIBE HISTORY"):
                return frame
            rows = [{**row.asDict(), "operationMetrics": None} for row in frame.collect()]
            return SimpleNamespace(collect=lambda: rows)

    with pytest.raises(AssertionError, match="changed the table"):
        change_free_lease_versions(NoMetrics(), world.src())  # type: ignore[arg-type]
