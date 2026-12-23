"""OPTIMIZE / ZORDER BY, VACUUM, source maintenance commits and Delta table properties.

Oracle: DESCRIBE HISTORY (commit kinds and parameters), Delta time travel of the
target and source, the Spark session configuration, and source snapshots.
"""

from __future__ import annotations

import json

import pytest
from hf_qa_helpers import (
    World,
    assert_same_rows,
    check_scd2_invariants,
    latest_version,
    snapshot,
    table_property,
    table_rows,
)
from hf_qa_spark_delta_helpers import change_feed, commits_after, detail, non_vacuum, ops

from handuflow.data_flow_manager.dataclass.optimize_command import OptimizeCommand
from handuflow.platform.exceptions import HanduflowError

SCHEMA = "id INT, region STRING, v STRING"
BUSINESS = ["id", "region", "v"]
ALL_TYPES = ["FULL_LOAD", "APPEND_LOAD", "INCREMENTAL_CDC", "SCD_TYPE_2"]
INCREMENTAL_TYPES = ["APPEND_LOAD", "INCREMENTAL_CDC", "SCD_TYPE_2"]
RETENTION_CHECK = "spark.databricks.delta.retentionDurationCheck.enabled"


def _content(world: World, load_type: str, v: int) -> None:
    actual = table_rows(world.spark, world.tgt())
    final = snapshot(world.spark, world.src(), v)
    if load_type == "SCD_TYPE_2":
        assert check_scd2_invariants(actual, ["id"]) == []
        actual = [r for r in actual if r["__x_is_current"]]
    assert_same_rows(final, actual, BUSINESS, label=load_type)


@pytest.mark.parametrize("load_type", ["INCREMENTAL_CDC"])
def test_optimize_zorder_runs_after_progress_and_leaves_rows_unchanged(
    world: World, load_type: str
) -> None:
    """docs/load-types.md step 8: "Maintain. Apply partition_columns, run optimize_command
    when enabled, and run vacuum" (after step 7, record progress). CONFIGURATION.md:
    optimize_command "Runs OPTIMIZE after the load" with ZORDER BY. LoadResult
    target_version: "after the load and its maintenance". OPTIMIZE must not change rows.
    """

    world.create_source(SCHEMA, [(1, "a", "x")])
    for i in range(2, 6):  # several small files in the source and target
        world.insert(SCHEMA, [(i, "ab"[i % 2], f"v{i}")])
    optimize = OptimizeCommand(enabled=True, zorder_by=["v"])
    world.load(load_type, optimize_command=optimize)
    before = latest_version(world.spark, world.tgt())
    world.insert(SCHEMA, [(6, "a", "v6")])
    world.insert(SCHEMA, [(7, "b", "v7")])
    v = latest_version(world.spark, world.src())
    result = world.load(load_type, optimize_command=optimize, run_id="qa-run-2")

    new = commits_after(world.spark, world.tgt(), before)
    core = ops(non_vacuum(new))
    assert core[1:] == ["SET TBLPROPERTIES", "OPTIMIZE"], core
    optimize_entry = [e for e in new if e["operation"] == "OPTIMIZE"][0]
    assert json.loads(optimize_entry["operationParameters"]["zOrderBy"]) == ["v"]
    assert [e["operation"] for e in new if e["version"] > optimize_entry["version"]] == [
        "VACUUM START",
        "VACUUM END",
    ]
    assert result.target_version == latest_version(world.spark, world.tgt())
    _content(world, load_type, v)
    # Time travel to the pre-OPTIMIZE version gives the same rows (OPTIMIZE is dataChange=false).
    assert_same_rows(
        snapshot(world.spark, world.tgt(), optimize_entry["version"] - 1),
        table_rows(world.spark, world.tgt()),
        BUSINESS + ["__x_row_hash", "__x_run_id", "__x_source_version"],
    )


@pytest.mark.parametrize("load_type", ["SCD_TYPE_2"])
def test_source_optimize_commit_in_range_changes_nothing(world: World, load_type: str) -> None:
    """docs/load-types.md step 4: an incremental load reads "the change feed for versions
    L+1 ... V". A source OPTIMIZE is a dataChange=false commit with no change-feed rows,
    so the target rows stay as they are and handuflow.sourceVersion moves to V.
    """

    world.create_source(SCHEMA, [(1, "a", "x")])
    world.insert(SCHEMA, [(2, "b", "y")])
    world.load(load_type)
    rows_before = table_rows(world.spark, world.tgt())
    world.sql(f"OPTIMIZE {world.src()}")
    v = latest_version(world.spark, world.src())
    assert change_feed(world.spark, world.src(), v, v) == []  # oracle sanity
    result = world.load(load_type, run_id="qa-run-2")
    assert result.success and result.source_version == v
    assert (result.records_inserted, result.records_updated, result.records_deleted) == (0, 0, 0)
    assert table_property(world.spark, world.tgt(), "handuflow.sourceVersion") == str(v)
    columns = list(rows_before[0].keys())
    assert_same_rows(rows_before, table_rows(world.spark, world.tgt()), columns)


def test_full_load_reloads_on_a_metadata_only_source_commit(world: World) -> None:
    """docs/load-types.md: FULL_LOAD changes are found from "The whole source, whenever its
    version changed"; step 4 "FULL_LOAD reloads the snapshot at V". A metadata-only
    source commit therefore reloads; the rows stay equal to the snapshot at V.

    QA-REFUTES C48 (first half): reloading on a metadata-only commit is the documented
    FULL_LOAD contract, not a deviation from it.
    """

    world.create_source(SCHEMA, [(1, "a", "x"), (2, "b", "y")])
    world.load("FULL_LOAD")
    world.sql(f"ALTER TABLE {world.src()} SET TBLPROPERTIES ('qa.note' = 'metadata only')")
    v = latest_version(world.spark, world.src())
    result = world.load("FULL_LOAD", run_id="qa-run-2")
    assert result.load_mode == "RELOAD" and result.source_version == v
    _content(world, "FULL_LOAD", v)


@pytest.mark.parametrize("load_type", ["INCREMENTAL_CDC"])
def test_vacuum_hours_below_minimum_fails_before_anything_is_written(
    world: World, load_type: str
) -> None:
    """docs/ERROR_CODES.md HF-LOAD-006 VACUUM_RETENTION_TOO_SHORT: "feed_meta.vacuum_hours
    is below the minimum Delta vacuum retention"; CONFIGURATION.md: vacuum_hours 168 -
    26280. docs/load-types.md step 3: "Any failure stops the load before anything is
    written." Checked for a new and for an existing target.
    """

    world.create_source(SCHEMA, [(1, "a", "x")])
    with pytest.raises(HanduflowError) as info:
        world.load(load_type, vacuum_hours=167)
    assert info.value.code == "HF-LOAD-006"
    assert not world.spark.catalog.tableExists(world.tgt())
    world.load(load_type)
    before = latest_version(world.spark, world.tgt())
    world.insert(SCHEMA, [(2, "b", "y")])
    with pytest.raises(HanduflowError) as info:
        world.load(load_type, vacuum_hours=1, run_id="qa-run-2")
    assert info.value.code == "HF-LOAD-006"
    assert latest_version(world.spark, world.tgt()) == before


@pytest.mark.parametrize("load_type", ["FULL_LOAD"])
def test_vacuum_keeps_retention_check_and_time_travel(world: World, load_type: str) -> None:
    """base.py contract and docs/load-types.md step 8 "run vacuum with
    feed_meta.vacuum_hours": the session-wide retentionDurationCheck is left on (the
    VACUUM START commit records retentionCheckEnabled=true), and VACUUM with >= 168 hours
    keeps every earlier target version readable (invariant, not stated in docs).
    """

    previous = world.spark.conf.get(RETENTION_CHECK, None)
    world.create_source(SCHEMA, [(1, "a", "x"), (2, "b", "y")])
    world.load(load_type, vacuum_hours=168)
    first = snapshot(world.spark, world.tgt(), 0)
    world.sql(f"DELETE FROM {world.src()} WHERE id = 1")
    world.insert(SCHEMA, [(3, "c", "z")])
    world.load(load_type, vacuum_hours=168, run_id="qa-run-2")
    world.load(load_type, vacuum_hours=200, run_id="qa-run-3")  # unchanged: no VACUUM run
    assert world.spark.conf.get(RETENTION_CHECK, None) == previous
    starts = [
        e for e in commits_after(world.spark, world.tgt(), -1) if e["operation"] == "VACUUM START"
    ]
    assert len(starts) == 2
    assert {e["operationParameters"]["retentionCheckEnabled"] for e in starts} == {"true"}
    assert_same_rows(first, snapshot(world.spark, world.tgt(), 0), BUSINESS)


@pytest.mark.parametrize("load_type", ["FULL_LOAD"])
def test_user_table_properties_survive_loads(world: World, load_type: str) -> None:
    """Invariant, not stated in docs: properties a user set on the target (here the change
    feed, needed to chain feeds) survive later loads, re-partitioning and FULL_LOAD
    overwrites; handuflow.* properties are correct (docs/load-types.md Reference >
    Table properties) and handuflow.sourceTableId is the source's Delta id.
    """

    world.create_source(SCHEMA, [(1, "a", "x")])
    world.load(load_type)
    world.sql(
        f"ALTER TABLE {world.tgt()} SET TBLPROPERTIES "
        "(delta.enableChangeDataFeed = true, 'qa.owner' = 'team-x')"
    )
    world.insert(SCHEMA, [(2, "b", "y")])
    v = latest_version(world.spark, world.src())
    world.load(load_type, partition_columns=["region"], run_id="qa-run-2")
    assert table_property(world.spark, world.tgt(), "delta.enableChangeDataFeed") == "true"
    assert table_property(world.spark, world.tgt(), "qa.owner") == "team-x"
    assert table_property(world.spark, world.tgt(), "handuflow.loadType") == load_type
    assert table_property(world.spark, world.tgt(), "handuflow.sourceVersion") == str(v)
    assert (
        table_property(world.spark, world.tgt(), "handuflow.sourceTableId")
        == (detail(world.spark, world.src())["id"])
    )
