"""Which runs make a restore point, what it holds, and tables with special features."""

from __future__ import annotations

import json
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from hf_qa_helpers import World, latest_version
from hf_qa_restore_support import RestoreProject, change_source

from handuflow import DataFlowError, RestoreError, RunStage, break_target_lease
from handuflow.restore import manager
from handuflow.restore.store import RestoreStore

Make = Callable[..., RestoreProject]


def _check(name: str, run_type: str) -> list[dict[str, object]]:
    return [
        {
            "check_group_identifier": f"{name}_{run_type.lower()}",
            "description": "x is filled",
            "run_type": run_type,
            "column": "x",
            "checks": [{"name": "null_check"}],
        }
    ]


def test_a_point_records_every_target_of_the_run(world: World, project: Make) -> None:
    world.create_source("id INT, x STRING", [(1, "a")])
    p = project()
    p.feed("a", "APPEND_LOAD")
    p.feed("b", "FULL_LOAD")
    result = p.flow.run()
    (point,) = p.flow.list_restore_points()
    assert point.restore_point_id == result.restore_point_id
    assert point.run_id == result.run_id and point.failed_checks == 0
    assert abs(datetime.now(UTC) - point.created_at) < timedelta(minutes=5)
    assert [(f.feed_id, f.load_type) for f in point.feeds] == [
        ("a", "APPEND_LOAD"),
        ("b", "FULL_LOAD"),
    ]
    for feed in point.feeds:
        assert 0 <= feed.version <= latest_version(world.spark, feed.target)
        assert feed.target.startswith("`spark_catalog`.")
        assert feed.state.properties["handuflow.sourceVersion"] == str(
            latest_version(world.spark, world.src())
        )
    report = next(Path(p.root).glob("outbound/*/*/load_report.json"))
    assert json.loads(report.read_text())["run"]["restore_point_id"] == point.restore_point_id
    newer = p.loaded()
    assert [q.restore_point_id for q in p.flow.list_restore_points()] == [
        newer,
        point.restore_point_id,
    ]


def test_runs_that_did_not_load_everything_make_none(world: World, project: Make) -> None:
    world.create_source("id INT, x STRING", [(1, None)])
    p = project()
    p.feed("a", "FULL_LOAD", checks=_check("a", "PRE_LOAD"))
    stopped = p.flow.run()
    assert (stopped.stage, stopped.restore_point_id) == (RunStage.PRE_LOAD_CHECKS, None)
    p.feed("a", "FULL_LOAD")
    p.feed("bad", "INCREMENTAL_CDC", primary_key="x")  # a NULL key: this feed fails
    with pytest.raises(DataFlowError):
        p.flow.run()
    assert p.flow.list_restore_points() == []


def test_a_failed_post_load_check_is_noted_in_the_point(world: World, project: Make) -> None:
    world.create_source("id INT, x STRING", [(1, None)])
    p = project()
    p.feed("a", "FULL_LOAD", checks=_check("a", "POST_LOAD"))
    result = p.flow.run()
    assert (result.success, result.stage) == (False, RunStage.POST_LOAD_CHECKS)
    (point,) = p.flow.list_restore_points()
    assert (point.restore_point_id, point.failed_checks) == (result.restore_point_id, 1)


def test_points_can_be_switched_off_and_old_ones_restored(world: World, project: Make) -> None:
    world.create_source("id INT, x STRING", [(1, "a")])
    p = project()
    p.feed("a", "INCREMENTAL_CDC")
    point = p.loaded()
    first = p.tables()
    p.settings["RESTORE"] = {"enabled": "false"}
    change_source(world)
    result = p.flow.run()
    assert result.success and result.restore_point_id is None
    assert len(p.flow.list_restore_points()) == 1
    p.flow.restore(point)
    assert p.tables() == first
    assert p.flow.run().stage is RunStage.RESTORE_HOLD


def test_a_point_that_cannot_be_written_does_not_fail_the_run(
    world: World, project: Make, monkeypatch: pytest.MonkeyPatch
) -> None:
    world.create_source("id INT, x STRING", [(1, "a")])
    p = project()
    p.feed("a", "FULL_LOAD")

    def refused(*_: object) -> None:
        raise PermissionError("no right to write to the staging schema")

    monkeypatch.setattr(RestoreStore, "add_point", refused)
    result = p.flow.run()
    assert result.success and result.restore_point_id is None
    assert "No restore point was recorded for this run" in p.log_text()
    assert p.rows("a") == [(1, "a")]


def test_a_foreign_table_under_the_name_of_the_metadata(world: World, project: Make) -> None:
    world.create_source("id INT, x STRING", [(1, "a")])
    p = project()
    p.feed("a", "FULL_LOAD")
    world.sql(f"CREATE DATABASE IF NOT EXISTS {world.staging_db}")
    world.sql(f"CREATE TABLE {world.staging_db}.t_system_restore_history (i INT) USING parquet")
    with pytest.raises(RestoreError) as caught:
        p.flow.run()
    assert caught.value.code == "HF-RESTORE-008"
    assert not world.spark.catalog.tableExists(world.tgt("a"))


def test_without_load_leases(world: World, project: Make) -> None:
    world.create_source("id INT, x STRING", [(1, "a")])
    p = project(settings={"LOAD_LEASE": {"enabled": "false"}})
    p.feed("a", "SCD_TYPE_2")
    point = p.loaded()
    first = p.tables()
    change_source(world)
    p.loaded()
    p.flow.restore(point)
    assert p.tables() == first
    assert p.flow.run().stage is RunStage.RESTORE_HOLD
    p.flow.release_restore_hold()
    p.loaded()


@pytest.mark.parametrize(
    "properties",
    [
        "'delta.appendOnly' = 'true'",
        "'delta.columnMapping.mode' = 'name'",
        "'delta.enableDeletionVectors' = 'true'",
        "'delta.enableRowTracking' = 'true'",
        "'delta.enableInCommitTimestamps' = 'true'",
        "'delta.checkpointInterval' = '2'",
    ],
)
def test_targets_with_special_properties(world: World, project: Make, properties: str) -> None:
    world.create_source("id INT, x STRING", [(1, "a"), (2, "b"), (3, "c")])
    p = project()
    append_only = "appendOnly" in properties
    p.feed("a", "APPEND_LOAD" if append_only else "INCREMENTAL_CDC")
    p.loaded()
    world.sql(f"ALTER TABLE {world.tgt('a')} SET TBLPROPERTIES ({properties})")
    world.sql(f"INSERT INTO {world.src()} VALUES (4, 'd')")
    point = p.loaded()
    first = p.tables()
    assert p.flow.restore(point).status == "NO_OP"
    change_source(world)
    p.loaded()
    assert p.tables() != first
    p.flow.restore(point)
    assert p.tables() == first
    p.flow.release_restore_hold()
    p.loaded()
    kept = [(1, "a"), (2, "b")] if append_only else [(1, "changed")]
    assert p.rows("a") == [*kept, (3, "c"), (4, "d"), (9, "new")]


def test_a_target_whose_name_needs_quoting(world: World, project: Make) -> None:
    world.create_source("id INT, x STRING", [(1, "a")])
    p = project()
    p.feed("order", "FULL_LOAD")
    point = p.loaded()
    world.sql(f"INSERT INTO {world.src()} VALUES (2, 'b')")
    p.loaded()
    p.flow.restore(point)
    assert p.rows("order") == [(1, "a")]


def test_a_change_by_hand_that_keeps_all_counts_is_restored(world: World, project: Make) -> None:
    """The same number of files and bytes is no proof of the same rows."""

    world.create_source("id INT, x STRING", [(1, "a")])
    p = project()
    p.feed("a", "FULL_LOAD")
    point = p.loaded()
    first = p.tables()
    world.sql(f"UPDATE {world.tgt('a')} SET x = 'b'")
    assert not p.flow.validate_restore_point(point).already_restored
    assert p.flow.restore(point).status == "COMPLETED"
    assert p.tables() == first


def test_in_commit_timestamps_switched_on_after_the_point(world: World, project: Make) -> None:
    """Going back before that changes how Delta tells the time of every commit."""

    world.create_source("id INT, x STRING", [(1, "a"), (2, "b")])
    p = project()
    p.feed("a", "INCREMENTAL_CDC")
    old = p.loaded()
    first = p.tables()
    world.sql(
        f"ALTER TABLE {world.tgt('a')} SET TBLPROPERTIES ('delta.enableInCommitTimestamps'='true')"
    )
    change_source(world)
    new = p.loaded()
    second = p.tables()
    p.flow.restore(old)
    assert p.tables() == first
    p.flow.undo_restore()
    assert p.tables() == second
    p.flow.restore(old)
    assert p.flow.restore(new).status == "COMPLETED"
    assert p.tables() == second


def test_two_environments_in_one_staging_schema(world: World, project: Make) -> None:
    world.create_source("id INT, x STRING", [(1, "a")])
    production, development = project(system_name="HFQAshared"), project(system_name="HFQAshared")
    development.environment = "dev"
    production.feed("a", "FULL_LOAD")
    development.feed("b", "FULL_LOAD")
    point = production.loaded()
    mine = development.loaded()
    assert [q.restore_point_id for q in development.flow.list_restore_points()] == [mine]
    with pytest.raises(RestoreError) as caught:
        development.flow.restore(point)
    assert caught.value.code == "HF-RESTORE-002"
    world.sql(f"UPDATE {world.tgt('b')} SET x = 'z'")
    development.flow.restore(mine)
    assert development.flow.run().stage is RunStage.RESTORE_HOLD
    production.loaded()


def test_settings_of_the_callers_session(world: World, project: Make) -> None:
    """A transaction id left in the session, and another meaning of TIMESTAMP."""

    settings = {
        "spark.databricks.delta.write.txnAppId": "mine",
        "spark.databricks.delta.write.txnVersion": "7",
        "spark.sql.timestampType": "TIMESTAMP_NTZ",
        "spark.sql.session.timeZone": "America/New_York",
    }
    before = {name: world.spark.conf.get(name, None) for name in settings}
    world.create_source("id INT, x STRING", [(1, "a")])
    p = project()
    p.feed("a", "FULL_LOAD")
    points = []
    try:
        for name, value in settings.items():
            world.spark.conf.set(name, value)
        points += [p.loaded(), p.loaded()]
        assert {name: world.spark.conf.get(name) for name in settings} == settings
    finally:
        for name, value in before.items():
            if value is None:
                world.spark.conf.unset(name)
            else:
                world.spark.conf.set(name, value)
    points.append(p.loaded())
    found = p.flow.list_restore_points()
    assert [q.restore_point_id for q in found] == points[::-1]
    assert all(abs(datetime.now(UTC) - q.created_at) < timedelta(minutes=10) for q in found)


def test_a_run_that_lost_a_lease_records_no_point(
    world: World, project: Make, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Another run may have written the target since; the state would not be this run's."""

    world.create_source("id INT, x STRING", [(1, "a")])
    p = project()
    p.feed("a", "FULL_LOAD")
    p.loaded()
    read_state = manager.read_state

    def robbed(*args: object) -> object:
        break_target_lease(world.spark, world.tgt("a"), "test")
        return read_state(*args)

    monkeypatch.setattr(manager, "read_state", robbed)
    result = p.flow.run()
    assert result.restore_point_id is None
    assert "No restore point was recorded for this run" in p.log_text()
    assert len(p.flow.list_restore_points()) == 1


def test_the_report_of_a_run_on_hold(world: World, project: Make) -> None:
    world.create_source("id INT, x STRING", [(1, "a")])
    p = project()
    p.feed("a", "FULL_LOAD")
    point = p.loaded()
    world.sql(f"UPDATE {world.tgt('a')} SET x = 'z'")
    p.flow.restore(point)
    held = p.flow.run()
    assert held.report_path is not None
    report = json.loads(Path(held.report_path).with_suffix(".json").read_text())
    stages = {stage["name"]: stage["status"] for stage in report["stages"]}
    assert (stages["LOAD_LEASE"], stages["RESTORE_HOLD"]) == ("completed", "failed")
    assert report["run"]["stage"] == "RESTORE_HOLD"
