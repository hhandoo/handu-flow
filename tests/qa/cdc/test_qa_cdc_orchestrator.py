"""INCREMENTAL_CDC end to end: a real project directory run twice with Orchestrator.run().

docs/load-types.md, "INCREMENTAL_CDC": "After every load, the target's business columns
hold exactly the source snapshot at V"; "Metadata columns" (__x_run_id = run that loaded
the row, __x_row_hash, __x_source_version = source commit version the row came from);
"Reference / Table properties". The feed YAML uses feed_specs.composite_key.
"""

from __future__ import annotations

from pathlib import Path

from hf_qa_cdc_oracle import (
    change_feed,
    expected_row_hash,
    properties,
    read_version,
    table_id,
)
from hf_qa_helpers import Project, World, assert_same_rows, feed_yaml, latest_version, row_key

SCHEMA = "region STRING, id INT, name STRING"
KEY = ("region", "id")


def _check(world: World, version: int) -> dict[tuple[object, ...], dict]:
    spark = world.spark
    snap, types = read_version(spark, world.src(), version)
    target, target_types = read_version(spark, world.tgt())
    assert_same_rows(snap, target, list(types), label="target vs source@V")
    keys = [row_key(r, KEY) for r in target]
    assert len(keys) == len(set(keys)), "duplicate keys in the target"
    assert "__x_change" not in target_types
    props = properties(spark, world.tgt())
    assert props["handuflow.sourceVersion"] == str(version)
    assert props["handuflow.loadType"] == "INCREMENTAL_CDC"
    assert props["handuflow.sourceTableId"] == table_id(spark, world.src())
    for row in target:
        assert row["__x_row_hash"] == expected_row_hash(row, list(types)), row
        assert row["__x_load_type"] == "INCREMENTAL_CDC"
    return {row_key(r, KEY): r for r in target}


def test_two_orchestrator_runs_keep_the_target_equal_to_the_source(
    world: World, tmp_path: Path
) -> None:
    """Two runs of a project with one INCREMENTAL_CDC feed (composite key from YAML; the
    YAML also has primary_key, which docs/CONFIGURATION.md says is required). The
    second run's target equals the source at V; rows it changed carry its run id and the
    commit version that last changed the key; rows it did not change keep the first
    run's metadata."""

    rows = [(r, i, f"{r}{i}") for r in ("eu", "us") for i in range(1, 6)]
    world.create_source(SCHEMA, rows)
    project = Project(tmp_path / "project", staging_db=world.staging_db)
    project.add_feed(
        "cdc/feed.yml",
        feed_yaml(
            "qa_cdc_feed",
            "INCREMENTAL_CDC",
            (world.source_db, "src"),
            (world.target_db, "tgt"),
            primary_key="id",  # docs/CONFIGURATION.md: primary_key is required
            composite_key=list(KEY),
        ),
    )
    first = project.run(world.spark)
    assert first.success, first
    v1 = latest_version(world.spark, world.src())
    before = _check(world, v1)
    assert {r["__x_run_id"] for r in before.values()} == {first.run_id}
    assert {r["__x_source_version"] for r in before.values()} == {v1}

    src = world.src()
    world.sql(f"UPDATE {src} SET name = 'changed' WHERE region = 'eu' AND id = 1")
    world.sql(f"UPDATE {src} SET region = 'apac' WHERE region = 'us' AND id = 2")
    world.sql(f"DELETE FROM {src} WHERE region = 'eu' AND id = 3")
    world.insert(SCHEMA, [("eu", 9, "eu9")])

    second = project.run(world.spark)
    assert second.success, second
    assert second.run_id != first.run_id
    v2 = latest_version(world.spark, src)
    after = _check(world, v2)
    last_change: dict[tuple[object, ...], int] = {}
    for change in change_feed(world.spark, src, v1 + 1, v2):
        k = row_key(change, KEY)
        last_change[k] = max(last_change.get(k, -1), int(change["_commit_version"]))
    changed = {("eu", 1), ("apac", 2), ("eu", 9)}
    assert set(after) == (set(before) - {("eu", 3), ("us", 2)}) | changed
    for k, row in after.items():
        if k in changed:
            assert row["__x_run_id"] == second.run_id, row
            assert row["__x_source_version"] == last_change[k], row
        else:
            for name in ("__x_run_id", "__x_row_hash", "__x_ingestion_date", "__x_source_version"):
                assert row[name] == before[k][name], (k, name)
