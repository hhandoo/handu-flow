"""APPEND_LOAD change-feed preconditions: CHANGE_FEED_NOT_ENABLED, CHANGE_FEED_UNAVAILABLE
(change data recorded before the feed was enabled, change data vacuumed), the documented
recovery advice (C27), SOURCE_VERSION_REGRESSED and target ownership.

Contract: docs/load-types.md "Preconditions" ("Any failure stops the load before anything
is written"), "Choosing a load type" (enabling the change feed), "Reference / Error
codes"; docs/ERROR_CODES.md HF-LOAD-010..014.
"""

from __future__ import annotations

import pytest
from hf_qa_append_oracle import (  # noqa: F401 - fast_file_listing is an autouse fixture
    METADATA,
    SV,
    error_code,
    fast_file_listing,
    history,
    inserted_by_commit,
    latest,
    properties,
    snapshot_rows,
    staging_identifier,
    table_exists,
    table_location,
    with_version,
)
from hf_qa_helpers import World, assert_same_rows, table_rows

from handuflow.data_flow_manager.load_strategy import AppendLoadStrategy
from handuflow.platform.exceptions import DataFlowError

SCHEMA = "id INT, name STRING"
BUSINESS = ["id", "name"]


class TargetState:
    """Everything a failed load must leave unchanged."""

    def __init__(self, world: World) -> None:
        spark = world.spark
        self.history = history(spark, world.tgt())
        self.rows = table_rows(spark, world.tgt())
        self.props = properties(spark, world.tgt())
        staging = staging_identifier(world)
        self.staging = history(spark, staging) if table_exists(spark, staging) else None

    def assert_unchanged(self, world: World) -> None:
        spark = world.spark
        assert history(spark, world.tgt()) == self.history
        assert_same_rows(self.rows, table_rows(spark, world.tgt()), [*BUSINESS, *METADATA])
        assert properties(spark, world.tgt()) == self.props
        staging = staging_identifier(world)
        after = history(spark, staging) if table_exists(spark, staging) else None
        assert after == self.staging, "staging was written"


def _all_rows_ever_added(world: World, base: int, end: int) -> list[dict]:
    """The initial snapshot at ``base`` plus every insert of base+1..end (change-feed rule)."""

    rows = with_version(snapshot_rows(world.spark, world.src(), base, BUSINESS), base)
    return rows + inserted_by_commit(world.spark, world.src(), base + 1, end, BUSINESS)


def test_source_without_change_feed_is_refused_before_anything_is_written(world: World) -> None:
    """Initial load from a source without delta.enableChangeDataFeed: HF-LOAD-011.

    docs/load-types.md, "Preconditions": "Source has delta.enableChangeDataFeed = true |
    APPEND_LOAD ... | load | CHANGE_FEED_NOT_ENABLED"; "Any failure stops the load before
    anything is written" (no target, no staging table).
    """

    spark = world.spark
    world.create_source(SCHEMA, [(1, "a")], change_feed=False)

    with pytest.raises(DataFlowError) as excinfo:
        world.load("APPEND_LOAD")

    assert error_code(excinfo.value) == "HF-LOAD-011"
    assert "enableChangeDataFeed" in str(excinfo.value)
    assert not table_exists(spark, world.tgt())
    assert not table_exists(spark, staging_identifier(world))


def test_change_feed_switched_off_after_the_initial_load_is_refused(world: World) -> None:
    """CDF turned off after the initial load: HF-LOAD-011 and the target is unchanged.

    docs/load-types.md, "Preconditions" (CHANGE_FEED_NOT_ENABLED, checked at load time).
    """

    world.create_source(SCHEMA, [(1, "a")])
    world.load("APPEND_LOAD", run_id="run-0")
    world.sql(f"ALTER TABLE {world.src()} SET TBLPROPERTIES (delta.enableChangeDataFeed = false)")
    world.insert(SCHEMA, [(2, "b")])
    before = TargetState(world)

    with pytest.raises(DataFlowError) as excinfo:
        world.load("APPEND_LOAD", run_id="run-1")

    assert error_code(excinfo.value) == "HF-LOAD-011"
    before.assert_unchanged(world)


def test_change_data_not_recorded_for_part_of_the_range_is_unavailable(world: World) -> None:
    """Versions in L+1..V written while the change feed was off: HF-LOAD-012, nothing written.

    docs/load-types.md, "Preconditions": "Change data exists for every version L+1 … V
    (not vacuumed, enabled in time) | incremental loads | load | CHANGE_FEED_UNAVAILABLE".
    "Change data is only recorded from that point on ... Otherwise the load stops with
    CHANGE_FEED_UNAVAILABLE".
    """

    world.create_source(SCHEMA, [(1, "a")])
    world.load("APPEND_LOAD", run_id="run-0")
    world.sql(f"ALTER TABLE {world.src()} SET TBLPROPERTIES (delta.enableChangeDataFeed = false)")
    world.insert(SCHEMA, [(2, "b")])
    world.sql(f"ALTER TABLE {world.src()} SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")
    world.insert(SCHEMA, [(3, "c")])
    before = TargetState(world)

    with pytest.raises(DataFlowError) as excinfo:
        world.load("APPEND_LOAD", run_id="run-1")

    assert error_code(excinfo.value) == "HF-LOAD-012"
    before.assert_unchanged(world)


def test_vacuumed_change_data_is_unavailable_before_anything_is_written(world: World) -> None:
    """Insert files of L+1..V removed by OPTIMIZE + VACUUM RETAIN 0 HOURS: HF-LOAD-012.

    docs/load-types.md, "Preconditions": change data must exist for every version
    L+1 … V ("not vacuumed"); "Any failure stops the load before anything is written."
    """

    spark = world.spark
    world.create_source(SCHEMA, [(1, "a")])
    world.load("APPEND_LOAD", run_id="run-0")
    world.insert(SCHEMA, [(2, "b")])
    world.insert(SCHEMA, [(3, "c")])
    world.sql(f"OPTIMIZE {world.src()}")
    key = "spark.databricks.delta.retentionDurationCheck.enabled"
    spark.conf.set(key, "false")
    try:
        world.sql(f"VACUUM {world.src()} RETAIN 0 HOURS")
    finally:
        spark.conf.unset(key)
    before = TargetState(world)

    with pytest.raises(DataFlowError) as excinfo:
        world.load("APPEND_LOAD", run_id="run-1")

    assert error_code(excinfo.value) == "HF-LOAD-012"
    assert excinfo.value.cause is not None
    before.assert_unchanged(world)


def test_source_history_missing_versions_of_the_range_is_unavailable(world: World) -> None:
    """Log entries of L+1..V removed (as log retention does): HF-LOAD-012, nothing written.

    docs/load-types.md, "Preconditions": "Change data exists for every version L+1 … V"
    or CHANGE_FEED_UNAVAILABLE; "Any failure stops the load before anything is written."
    The source writes a checkpoint at every commit, so its latest state stays readable
    after the commit files of two versions of the range are deleted.
    """

    spark = world.spark
    world.create_source(SCHEMA, [(1, "a")])
    world.load("APPEND_LOAD", run_id="run-0")
    base = latest(spark, world.src())
    world.sql(f"ALTER TABLE {world.src()} SET TBLPROPERTIES ('delta.checkpointInterval' = '1')")
    world.insert(SCHEMA, [(2, "b")])
    world.insert(SCHEMA, [(3, "c")])
    log = table_location(spark, world.src()) / "_delta_log"
    for version in (base + 1, base + 2):
        for path in log.glob(f"{version:020d}.*"):
            path.unlink()
    assert [e["version"] for e in history(spark, world.src())][-2:] == [base, base + 3]
    before = TargetState(world)

    with pytest.raises(DataFlowError) as excinfo:
        world.load("APPEND_LOAD", run_id="run-1")

    assert error_code(excinfo.value) == "HF-LOAD-012"
    before.assert_unchanged(world)


def test_transient_read_error_is_not_reported_as_change_feed_unavailable(
    world: World, monkeypatch
) -> None:
    """Regression for QA defect C27 (fixed) (classification side): a transient failure
    while reading change data that does exist was reported as CHANGE_FEED_UNAVAILABLE,
    whose documented recovery was to drop the target.

    docs/load-types.md, "Preconditions": CHANGE_FEED_UNAVAILABLE means change data does
    not exist for some version of L+1 … V ("not vacuumed, enabled in time"); "The
    CHANGE_FEED_UNAVAILABLE ... errors say how to recover: drop the target". Here the
    change data exists (the plain re-run below loads it), so HF-LOAD-012 and its
    destructive advice must not be raised for a connection reset.
    """

    spark = world.spark
    world.create_source(SCHEMA, [(1, "a"), (2, "b")])
    world.load("APPEND_LOAD", run_id="run-0")
    base = latest(spark, world.src())
    world.insert(SCHEMA, [(3, "c")])
    version = latest(spark, world.src())
    before = TargetState(world)

    def connection_reset(self, start, end):
        raise ConnectionResetError(104, "Connection reset by peer (QA transient fault)")

    monkeypatch.setattr(AppendLoadStrategy, "_read_change_feed", connection_reset)
    with pytest.raises(Exception) as excinfo:
        world.load("APPEND_LOAD", run_id="run-1")
    monkeypatch.undo()
    before.assert_unchanged(world)

    rerun = world.load("APPEND_LOAD", run_id="run-2")
    assert rerun.success and rerun.records_inserted == 1
    assert_same_rows(
        _all_rows_ever_added(world, base, version), table_rows(spark, world.tgt()), [*BUSINESS, SV]
    )

    assert error_code(excinfo.value) != "HF-LOAD-012", (
        "a connection reset while the change data exists was reported as "
        f"CHANGE_FEED_UNAVAILABLE with the advice: {excinfo.value}"
    )


def test_following_the_documented_recovery_keeps_every_row_ever_added(world: World) -> None:
    """Regression for QA defect C27 (fixed) (recovery side): the documented recovery for
    CHANGE_FEED_UNAVAILABLE (then: drop the target, initial load) destroyed APPEND_LOAD
    history.

    The fix changed the documented recovery (HF-LOAD-012 message, docs/load-types.md
    "Recovering from CHANGE_FEED_UNAVAILABLE"): an APPEND_LOAD target must not be
    dropped; set handuflow.nextLoadMode = 'SNAPSHOT_COMPARISON' on it instead. This test
    therefore follows the new documented recovery instead of the old one; its oracle
    (every row ever added is still in the target) is unchanged.

    docs/load-types.md: APPEND_LOAD target holds "Every row ever added to the source";
    "Updates and deletes in the source are ignored by design." "The
    CHANGE_FEED_UNAVAILABLE and SOURCE_VERSION_REGRESSED errors say how to recover: drop
    the target, so the next run does an initial load." ERROR_CODES.md HF-LOAD-012: "To
    recover, drop the target table so the next run does an initial load." After following
    that advice the target must still hold every row ever added; rows deleted or updated
    at the source since they were appended are not in the snapshot at V and are lost.
    """

    spark = world.spark
    world.create_source(SCHEMA, [(1, "a"), (2, "b")])
    world.load("APPEND_LOAD", run_id="run-0")
    base = latest(spark, world.src())
    world.insert(SCHEMA, [(3, "c")])
    world.sql(f"DELETE FROM {world.src()} WHERE id = 2")
    world.sql(f"UPDATE {world.src()} SET name = 'a1' WHERE id = 1")
    world.load("APPEND_LOAD", run_id="run-1")
    loaded = latest(spark, world.src())
    history_before = _all_rows_ever_added(world, base, loaded)
    assert_same_rows(history_before, table_rows(spark, world.tgt()), [*BUSINESS, SV])

    world.sql(f"ALTER TABLE {world.src()} SET TBLPROPERTIES (delta.enableChangeDataFeed = false)")
    world.insert(SCHEMA, [(4, "d")])
    world.sql(f"ALTER TABLE {world.src()} SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")
    world.insert(SCHEMA, [(5, "e")])
    with pytest.raises(DataFlowError) as excinfo:
        world.load("APPEND_LOAD", run_id="run-2")
    assert error_code(excinfo.value) == "HF-LOAD-012"
    advice = str(excinfo.value)
    assert "Do not drop an APPEND_LOAD" in advice and "handuflow.nextLoadMode" in advice

    world.sql(  # the documented recovery
        f"ALTER TABLE {world.tgt()} "
        "SET TBLPROPERTIES ('handuflow.nextLoadMode' = 'SNAPSHOT_COMPARISON')"
    )
    recovered = world.load("APPEND_LOAD", run_id="run-3")
    assert recovered.success and recovered.load_mode == "SNAPSHOT_COMPARISON"
    assert "handuflow.nextLoadMode" not in properties(spark, world.tgt())

    ever_added = {(r["id"], r["name"]) for r in history_before} | {(4, "d"), (5, "e")}
    held = {(r["id"], r["name"]) for r in table_rows(spark, world.tgt())}
    assert ever_added <= held, f"rows lost by the documented recovery: {sorted(ever_added - held)}"


def test_recreated_source_is_refused_as_regressed_before_anything_is_written(
    world: World,
) -> None:
    """A dropped and recreated source (new Delta table id): HF-LOAD-010, target unchanged.

    docs/load-types.md, "Reference / Table properties": handuflow.sourceTableId - "If it
    changes, the source was recreated: ... the other load types fail with
    SOURCE_VERSION_REGRESSED." "Any failure stops the load before anything is written."
    """

    world.create_source(SCHEMA, [(1, "a"), (2, "b")])
    world.insert(SCHEMA, [(3, "c")])
    world.load("APPEND_LOAD", run_id="run-0")
    world.sql(f"DROP TABLE {world.src()}")
    world.create_source(SCHEMA, [(7, "x")])
    before = TargetState(world)

    with pytest.raises(DataFlowError) as excinfo:
        world.load("APPEND_LOAD", run_id="run-1")

    assert error_code(excinfo.value) == "HF-LOAD-010"
    before.assert_unchanged(world)


def test_last_loaded_version_above_the_source_version_is_regressed(world: World) -> None:
    """L > V: SOURCE_VERSION_REGRESSED (HF-LOAD-010) before anything is written.

    docs/load-types.md, step 4: "L > V: the source went back in time (it was recreated or
    restored). The load fails with SOURCE_VERSION_REGRESSED." L is forced above V by
    setting handuflow.sourceVersion on the target (the source table id is unchanged).
    """

    world.create_source(SCHEMA, [(1, "a")])
    world.load("APPEND_LOAD", run_id="run-0")
    world.sql(f"ALTER TABLE {world.tgt()} SET TBLPROPERTIES ('handuflow.sourceVersion' = '999')")
    world.insert(SCHEMA, [(2, "b")])
    before = TargetState(world)

    with pytest.raises(DataFlowError) as excinfo:
        world.load("APPEND_LOAD", run_id="run-1")

    assert error_code(excinfo.value) == "HF-LOAD-010"
    before.assert_unchanged(world)


def test_target_ownership_is_checked_before_anything_is_written(world: World) -> None:
    """An unmanaged target (HF-LOAD-014) and a target of another load type (HF-LOAD-013).

    docs/load-types.md, "Preconditions": "An existing target was loaded by the same load
    type (handuflow.loadType) | all | LOAD_TYPE_MISMATCH"; "An existing target without
    handuflow.loadType is not reused | APPEND_LOAD ... | TARGET_NOT_MANAGED".
    """

    spark = world.spark
    world.create_source(SCHEMA, [(1, "a"), (2, "b")])
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {world.target_db}")
    plain = world.tgt("plain")
    spark.sql(f"CREATE TABLE {plain} USING DELTA AS SELECT 99 AS id, 'mine' AS name")
    plain_history = history(spark, plain)

    with pytest.raises(DataFlowError) as unmanaged:
        world.load("APPEND_LOAD", target="plain")
    assert error_code(unmanaged.value) == "HF-LOAD-014"
    assert history(spark, plain) == plain_history
    assert table_rows(spark, plain) == [{"id": 99, "name": "mine"}]

    assert world.load("INCREMENTAL_CDC", target="cdc").success
    cdc_history = history(spark, world.tgt("cdc"))
    with pytest.raises(DataFlowError) as mismatch:
        world.load("APPEND_LOAD", target="cdc")
    assert error_code(mismatch.value) == "HF-LOAD-013"
    assert history(spark, world.tgt("cdc")) == cdc_history
    assert properties(spark, world.tgt("cdc"))["handuflow.loadType"] == "INCREMENTAL_CDC"
