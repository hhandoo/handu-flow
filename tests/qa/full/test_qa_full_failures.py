"""FULL_LOAD fault injection: a failed staging write, a target write failing inside the
Spark job after some tasks wrote files, and a stop between the data commit and the
progress commit (after a reload and after an initial load); then a clean re-run."""

from __future__ import annotations

from pathlib import Path

import pytest
from hf_qa_full_helpers import (  # noqa: F401 - hf_qa_full_fast_listing is an autouse fixture
    FULL,
    P_LOAD_TYPE,
    P_SOURCE_VERSION,
    data_change_versions,
    delta_log,
    fail_save_as_table,
    fingerprint,
    handuflow_properties,
    hf_qa_full_fast_listing,
    names_table,
)
from hf_qa_helpers import World, assert_same_rows, latest_version, snapshot, table_rows
from pyspark.sql import functions as F

from handuflow.data_flow_manager.load_strategy.full_load import FullLoadStrategy

SCHEMA = "id INT, name STRING, amount INT"
COLUMNS = ["id", "name", "amount"]
ROWS = [(i, f"n{i}", i * 10) for i in range(1, 41)]


def _loaded_then_changed(world: World) -> tuple[int, int]:
    """Initial load at v1, then a source change to v2 (update, delete, insert)."""
    world.create_source(SCHEMA, ROWS)
    v1 = latest_version(world.spark, world.src())
    world.load(FULL, run_id="good")
    world.sql(f"UPDATE {world.src()} SET name = 'upd' WHERE id <= 5")
    world.sql(f"DELETE FROM {world.src()} WHERE id > 35")
    world.insert(SCHEMA, [(100, "new", 1000)])
    return v1, latest_version(world.spark, world.src())


def _assert_recovers(world: World, monkeypatch, version: int) -> None:
    monkeypatch.undo()
    result = world.load(FULL, run_id="rerun")
    assert result.success is True
    assert result.load_mode == "RELOAD"
    assert result.source_version == version
    assert_same_rows(
        snapshot(world.spark, world.src(), version), table_rows(world.spark, world.tgt()), COLUMNS
    )
    assert handuflow_properties(world.spark, world.tgt())[P_SOURCE_VERSION] == str(version)


def test_failed_staging_write_leaves_the_target_unchanged(world: World, monkeypatch) -> None:
    """docs/load-types.md step 5: "Staging is always complete before the target is touched."
    README "Always through staging". Invariant, not stated in docs: a failed staging write
    leaves the target exactly as it was (rows incl. metadata, Delta version, properties),
    and a clean re-run reloads V."""
    spark = world.spark
    _, v2 = _loaded_then_changed(world)
    before = fingerprint(spark, world.tgt())
    refused = fail_save_as_table(
        monkeypatch, lambda name: names_table(name, world.staging_db), "QA injected staging failure"
    )

    with pytest.raises(RuntimeError, match="QA injected staging failure"):
        world.load(FULL, run_id="bad")

    assert len(refused) == 1
    assert fingerprint(spark, world.tgt()) == before
    _assert_recovers(world, monkeypatch, v2)


def test_target_write_failing_inside_the_spark_job_commits_nothing(
    world: World, monkeypatch, tmp_path: Path
) -> None:
    """docs/ARCHITECTURE.md "a target is never left half-written"; docs/load-types.md step 6
    "in a single Delta commit". The target write's Spark job fails in a task (a Python UDF
    trips on one row once a marker file exists; the marker is created after staging and its
    count, right before the target write), after other tasks may have written files. No
    commit appears, the target reads exactly as before, and a re-run recovers."""
    spark = world.spark
    _, v2 = _loaded_then_changed(world)
    before = fingerprint(spark, world.tgt())
    commits_before = delta_log(spark, world.tgt())
    marker = tmp_path / "trip-the-target-write"
    marker_path = str(marker)

    def trip(value):
        import os

        if value == 100 and os.path.exists(marker_path):
            raise RuntimeError("QA injected executor failure")
        return True

    tripwire = F.udf(trip, "boolean")
    original_stage = FullLoadStrategy._write_staging
    original_prep = FullLoadStrategy._target_prep

    def stage_with_tripwire(self, frame):
        staged = original_stage(self, frame)
        return staged.repartition(4).where(tripwire(F.col("id")))

    def arm_then_prep(self):
        marker.write_text("armed", encoding="utf-8")
        return original_prep(self)

    monkeypatch.setattr(FullLoadStrategy, "_write_staging", stage_with_tripwire)
    monkeypatch.setattr(FullLoadStrategy, "_target_prep", arm_then_prep)

    with pytest.raises(Exception) as raised:
        world.load(FULL, run_id="bad")

    assert "QA injected executor failure" in str(raised.value)
    assert marker.exists()
    assert sorted(delta_log(spark, world.tgt())) == sorted(commits_before)
    assert fingerprint(spark, world.tgt()) == before
    _assert_recovers(world, monkeypatch, v2)


def test_stop_between_data_commit_and_progress_rerun_produces_the_same_table(
    world: World, monkeypatch
) -> None:
    """docs/load-types.md "If a run stops between steps 6 and 7, the next run reads the same
    change range again" and "Re-runs": "FULL_LOAD: the overwrite produces the same table."
    The progress commit is made to fail after the data commit: the target already holds
    the snapshot at V while handuflow.sourceVersion is still the old L. The re-run reloads
    V and produces the same business rows, row hashes and source versions, then records V."""
    spark = world.spark
    v1, v2 = _loaded_then_changed(world)
    commits_before = delta_log(spark, world.tgt())

    def stop(self, table, properties):
        raise RuntimeError("QA injected stop before recording progress")

    monkeypatch.setattr(FullLoadStrategy, "_set_table_properties", stop)

    with pytest.raises(RuntimeError, match="QA injected stop"):
        world.load(FULL, run_id="crashed")

    commits = delta_log(spark, world.tgt())
    assert len([v for v in data_change_versions(commits) if v not in commits_before]) == 1
    crashed_rows = table_rows(spark, world.tgt())
    assert_same_rows(snapshot(spark, world.src(), v2), crashed_rows, COLUMNS)
    assert handuflow_properties(spark, world.tgt())[P_SOURCE_VERSION] == str(v1)
    assert handuflow_properties(spark, world.tgt())[P_LOAD_TYPE] == FULL

    monkeypatch.undo()
    rerun = world.load(FULL, run_id="rerun")

    assert rerun.load_mode == "RELOAD"
    same = COLUMNS + ["__x_row_hash", "__x_source_version", "__x_load_type"]
    assert_same_rows(crashed_rows, table_rows(spark, world.tgt()), same, label="re-run vs crashed")
    assert handuflow_properties(spark, world.tgt())[P_SOURCE_VERSION] == str(v2)
    assert world.load(FULL, run_id="third").load_mode == "UNCHANGED"


def test_stop_after_the_reload_data_commit_is_recovered_by_a_rerun(
    world: World, monkeypatch
) -> None:
    """docs/load-types.md "Re-runs": "A load can stop after writing the target but before
    recording handuflow.sourceVersion ... none of the load types duplicates or loses data".
    A reload stops after its data commit; the target holds the new rows with the old
    progress, and the next run loads the snapshot at V again (no duplicates) and records V.

    (This test used to stop the *initial* load after its data commit. That window no longer
    exists: docs/load-types.md "Table properties": "An initial load creates the target with
    these properties in the same commit as its data", fixed for FULL_LOAD with QA defect
    C38. Later loads still record progress in a separate ALTER TABLE commit, so the re-run
    contract is checked on a reload.)"""
    spark = world.spark
    world.create_source(SCHEMA, ROWS)
    world.load(FULL, run_id="initial")
    first = latest_version(spark, world.src())
    world.insert(SCHEMA, [(100, "new", 1000)])
    version = latest_version(spark, world.src())

    def stop(self, table, properties):
        raise RuntimeError("QA injected stop before recording progress")

    monkeypatch.setattr(FullLoadStrategy, "_set_table_properties", stop)
    with pytest.raises(RuntimeError, match="QA injected stop"):
        world.load(FULL, run_id="crashed")
    assert handuflow_properties(spark, world.tgt())[P_SOURCE_VERSION] == str(first)

    monkeypatch.undo()
    rerun = world.load(FULL, run_id="rerun")

    assert rerun.success is True
    assert_same_rows(snapshot(spark, world.src(), version), table_rows(spark, world.tgt()), COLUMNS)
    assert handuflow_properties(spark, world.tgt())[P_SOURCE_VERSION] == str(version)
