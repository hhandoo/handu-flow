"""Transaction boundaries, MERGE metrics and row hashes against real Delta history.

Oracle: DESCRIBE HISTORY, the _delta_log JSON of each commit, Delta time travel of the
source, and plain Python (hashlib) for the row hash. Nothing here calls handu-flow's
own change-set, hash or merge code.
"""

from __future__ import annotations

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
from hf_qa_spark_delta_helpers import (
    DATA_OPS,
    VACUUM_OPS,
    commit_configuration,
    commits_after,
    history,
    non_vacuum,
    ops,
    python_row_hash,
    staging_table,
)

SCHEMA = "id INT, region STRING, v STRING"
BUSINESS = ["id", "region", "v"]
ALL_TYPES = ["FULL_LOAD", "APPEND_LOAD", "INCREMENTAL_CDC", "SCD_TYPE_2"]
INCREMENTAL_TYPES = ["APPEND_LOAD", "INCREMENTAL_CDC", "SCD_TYPE_2"]


@pytest.mark.parametrize("load_type", ["FULL_LOAD", "SCD_TYPE_2"])
def test_initial_load_is_one_data_commit_carrying_the_properties(
    world: World, load_type: str
) -> None:
    """docs/load-types.md, Reference > Table properties: "An initial load creates the
    target with these properties in the same commit as its data." Standard load
    sequence step 6: "Load the target from staging ... in a single Delta commit".
    Step 8 only adds maintenance (VACUUM; no OPTIMIZE or partitioning here).

    Regression for QA defect C38 (fixed) for FULL_LOAD (properties recorded by a separate ALTER commit).
    """

    world.create_source(SCHEMA, [(1, "a", "x"), (2, "b", "y")])
    v = latest_version(world.spark, world.src())
    result = world.load(load_type)
    assert result.success and result.load_mode == "INITIAL"

    entries = history(world.spark, world.tgt())
    data = [e for e in entries if e["operation"] not in VACUUM_OPS]
    assert [e["version"] for e in data] == [0], (
        f"{load_type}: initial load must be exactly one non-maintenance commit, got "
        f"{[(e['version'], e['operation']) for e in data]}"
    )
    assert data[0]["operation"] in DATA_OPS
    configuration = commit_configuration(world.spark, world.tgt(), 0) or {}
    assert configuration.get("handuflow.loadType") == load_type
    assert configuration.get("handuflow.sourceVersion") == str(v)
    assert (
        configuration.get("handuflow.sourceTableId")
        == (world.spark.sql(f"DESCRIBE DETAIL {world.src()}").first()["id"])
    )
    assert result.target_version == latest_version(world.spark, world.tgt())


@pytest.mark.parametrize("load_type", ["FULL_LOAD", "APPEND_LOAD", "INCREMENTAL_CDC"])
def test_changed_load_is_data_commit_then_one_alter_then_maintenance_only(
    world: World, load_type: str
) -> None:
    """docs/load-types.md, Reference > Table properties: "Later loads set them in one
    ALTER TABLE commit right after the data commit." Step 6: one overwrite, append or
    one MERGE. Step 8: maintenance (VACUUM only in this configuration). LoadResult:
    target_version is "the target's Delta version after the load and its maintenance".
    """

    world.create_source(SCHEMA, [(1, "a", "x"), (2, "b", "y")])
    world.load(load_type)
    before = latest_version(world.spark, world.tgt())
    world.insert(SCHEMA, [(3, "c", "z")])
    v = latest_version(world.spark, world.src())
    result = world.load(load_type, run_id="qa-run-2")
    assert result.success and result.source_version == v

    new = commits_after(world.spark, world.tgt(), before)
    core = non_vacuum(new)
    expected_data_op = {
        "FULL_LOAD": {"WRITE", "CREATE OR REPLACE TABLE AS SELECT"},
        "APPEND_LOAD": {"WRITE"},
        "INCREMENTAL_CDC": {"MERGE"},
        "SCD_TYPE_2": {"MERGE"},
    }[load_type]
    assert len(core) == 2, f"{load_type}: expected data + ALTER, got {ops(new)}"
    assert core[0]["operation"] in expected_data_op, ops(new)
    assert core[1]["operation"] == "SET TBLPROPERTIES", ops(new)
    assert core[1]["version"] == core[0]["version"] + 1, "ALTER must follow the data commit"
    assert all(e["version"] > core[1]["version"] for e in new if e["operation"] in VACUUM_OPS)
    if load_type == "APPEND_LOAD":
        assert core[0]["operationParameters"]["mode"] == "Append"
    if load_type == "FULL_LOAD" and core[0]["operation"] == "WRITE":
        assert core[0]["operationParameters"]["mode"] == "Overwrite"
    assert table_property(world.spark, world.tgt(), "handuflow.sourceVersion") == str(v)
    assert result.target_version == latest_version(world.spark, world.tgt())


@pytest.mark.parametrize("load_type", ["INCREMENTAL_CDC"])
def test_unchanged_source_writes_nothing_to_staging_or_target(world: World, load_type: str) -> None:
    """docs/load-types.md step 4: "L == V: the source is unchanged. Nothing is written to
    staging or target. The result is a successful LoadResult with 0 rows."
    """

    world.create_source(SCHEMA, [(1, "a", "x")])
    world.load(load_type)
    staging = staging_table(world)
    target_before = history(world.spark, world.tgt())
    staging_before = history(world.spark, staging)
    result = world.load(load_type, run_id="qa-run-2")
    assert result.success and result.load_mode == "UNCHANGED"
    assert (result.records_read, result.records_written) == (0, 0)
    assert history(world.spark, world.tgt()) == target_before
    assert history(world.spark, staging) == staging_before
    assert result.target_version == latest_version(world.spark, world.tgt())


def _apply_mixed_changes(world: World) -> None:
    world.sql(f"UPDATE {world.src()} SET v = 'x2' WHERE id = 1")  # real update
    world.sql(f"UPDATE {world.src()} SET v = v WHERE id = 2")  # no-op update
    world.sql(f"DELETE FROM {world.src()} WHERE id = 3")
    world.insert(SCHEMA, [(5, "e", "n5"), (6, "f", None)])
    world.sql(f"UPDATE {world.src()} SET v = 'x4' WHERE id = 4")
    world.sql(f"UPDATE {world.src()} SET v = 'n4' WHERE id = 4")  # back to the L value


def _expected_counts(old: list[dict], new: list[dict]) -> tuple[int, int, int]:
    o = {r["id"]: tuple(r[c] for c in BUSINESS) for r in old}
    n = {r["id"]: tuple(r[c] for c in BUSINESS) for r in new}
    inserted = len(n.keys() - o.keys())
    deleted = len(o.keys() - n.keys())
    updated = sum(1 for k in n.keys() & o.keys() if n[k] != o[k])
    return inserted, updated, deleted


def test_cdc_merge_metrics_match_independent_counts(world: World) -> None:
    """docs/load-types.md INCREMENTAL_CDC: inserts for new keys, updates when the hash
    differs, nothing for the same hash, deletes remove the row; "After every load, the
    target's business columns hold exactly the source snapshot at V". LoadResult:
    records_inserted/updated/deleted are "What the target commit did".
    Oracle: Python diff of the source snapshots at L and V, and the MERGE commit's
    operationMetrics from DESCRIBE HISTORY.
    """

    world.create_source(SCHEMA, [(1, "a", "x"), (2, "b", "y"), (3, "c", "z"), (4, "d", "n4")])
    world.load("INCREMENTAL_CDC")
    last = latest_version(world.spark, world.src())
    before = latest_version(world.spark, world.tgt())
    _apply_mixed_changes(world)
    v = latest_version(world.spark, world.src())
    result = world.load("INCREMENTAL_CDC", run_id="qa-run-2")

    old, new = snapshot(world.spark, world.src(), last), snapshot(world.spark, world.src(), v)
    inserted, updated, deleted = _expected_counts(old, new)
    assert (inserted, updated, deleted) == (2, 1, 1)  # oracle sanity
    assert (result.records_inserted, result.records_updated, result.records_deleted) == (
        inserted,
        updated,
        deleted,
    )
    assert result.records_written == inserted + updated
    merge = [
        e for e in commits_after(world.spark, world.tgt(), before) if e["operation"] == "MERGE"
    ]
    assert len(merge) == 1
    metrics = merge[0]["operationMetrics"]
    assert int(metrics["numTargetRowsInserted"]) == inserted
    assert int(metrics["numTargetRowsUpdated"]) == updated
    assert int(metrics["numTargetRowsDeleted"]) == deleted
    assert_same_rows(new, table_rows(world.spark, world.tgt()), BUSINESS, label="CDC vs V")


def test_scd2_merge_metrics_match_independent_counts(world: World) -> None:
    """docs/load-types.md SCD_TYPE_2: one MERGE closes old versions and inserts new ones;
    LoadResult "records_updated counts versions closed because their key changed, and
    records_deleted versions closed because their key was deleted"; the current rows
    hold the snapshot at V; the SCD2 invariants hold after every load.
    """

    world.create_source(SCHEMA, [(1, "a", "x"), (2, "b", "y"), (3, "c", "z"), (4, "d", "n4")])
    world.load("SCD_TYPE_2")
    last = latest_version(world.spark, world.src())
    before = latest_version(world.spark, world.tgt())
    _apply_mixed_changes(world)
    v = latest_version(world.spark, world.src())
    result = world.load("SCD_TYPE_2", run_id="qa-run-2")

    old, new = snapshot(world.spark, world.src(), last), snapshot(world.spark, world.src(), v)
    inserted, updated, deleted = _expected_counts(old, new)
    assert result.records_updated == updated
    assert result.records_deleted == deleted
    assert result.records_inserted == inserted + updated  # new keys + new versions
    merge = [
        e for e in commits_after(world.spark, world.tgt(), before) if e["operation"] == "MERGE"
    ]
    assert len(merge) == 1, "closing and inserting must happen in the same commit"
    metrics = merge[0]["operationMetrics"]
    assert int(metrics["numTargetRowsInserted"]) == inserted + updated
    assert int(metrics["numTargetRowsUpdated"]) == updated + deleted
    rows = table_rows(world.spark, world.tgt())
    assert check_scd2_invariants(rows, ["id"]) == []
    assert_same_rows(new, [r for r in rows if r["__x_is_current"]], BUSINESS, label="current")
    assert len(rows) == 4 + inserted + updated


@pytest.mark.parametrize("load_type", ["INCREMENTAL_CDC"])
def test_row_hash_and_metadata_columns_recomputed_independently(
    world: World, load_type: str
) -> None:
    """docs/load-types.md Metadata columns: __x_row_hash is the "SHA-256 of the row's
    business columns ... in sorted column-name order, serialized with to_json";
    __x_source_version is the source commit the row came from (V for snapshot rows);
    __x_load_type and __x_run_id identify the load. Recomputed with hashlib.
    """

    world.create_source("v STRING, id INT, region STRING", [("x", 1, "a"), (None, 2, "b")])
    world.load(load_type, run_id="r1")
    v0 = latest_version(world.spark, world.src())
    world.sql(f"UPDATE {world.src()} SET v = 'q' WHERE id = 2")
    v1 = latest_version(world.spark, world.src())
    world.load(load_type, run_id="r2")
    rows = {r["id"]: r for r in table_rows(world.spark, world.tgt())}
    assert set(rows) == {1, 2}
    for row in rows.values():
        assert row["__x_row_hash"] == python_row_hash(row, BUSINESS)
        assert row["__x_load_type"] == load_type
    if load_type == "FULL_LOAD":
        assert {r["__x_source_version"] for r in rows.values()} == {v1}
        assert {r["__x_run_id"] for r in rows.values()} == {"r2"}
    else:
        assert rows[1]["__x_source_version"] == v0 and rows[1]["__x_run_id"] == "r1"
        assert rows[2]["__x_source_version"] == v1 and rows[2]["__x_run_id"] == "r2"
