"""The orchestrator side of the target lease (C30) and the run snapshot (C18).

Real Spark and Delta, real feed files. Design:
artifacts/enterprise-qa/designs/C30_LEASE_AND_C18_PINNING_DESIGN.md sections 3, 7 and 8.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import replace
from typing import Any

import pytest
from hf_qa_dq_support import DQProject, check, group
from hf_qa_helpers import World, close_logger, feed_yaml, latest_version, table_rows
from pyspark.sql import SparkSession

from handuflow.data_flow_manager.lease import TargetLease, read_lease_state
from handuflow.data_flow_manager.load_manager import LoadManager
from handuflow.data_flow_manager.run_snapshot import (
    address_identity,
    resolve_run_snapshot,
    session_catalogs,
)
from handuflow.data_quality import DataQualityError, DataQualityManager
from handuflow.data_quality.base import BaseDataQualityCheck
from handuflow.data_quality.checks.custom_check import CustomCheck
from handuflow.dataclasses.address import Address
from handuflow.orchestrator.run_result import RunStage
from handuflow.platform.configurator.dataclasses.context import ConfigurationContext
from handuflow.platform.configurator.dataclasses.load_lease import LoadLeaseConfiguration
from handuflow.platform.exceptions import DataQualityErrors, LoadErrors

SCHEMA = "id INT, name STRING, amount INT"
ROWS = [(1, "a", 1), (2, "b", 2), (3, "c", 3)]


def _feed(world: World, feed_id: str, source: str, groups: list[dict[str, Any]]) -> dict:
    return feed_yaml(
        feed_id,
        "APPEND_LOAD",
        (world.source_db, source),
        (world.target_db, f"tgt_{feed_id}"),
        checks=groups,
    )


def _custom(world: World, source: str = "src") -> dict[str, Any]:
    table = world.src(source)
    return check(
        "custom_check",
        sql_query_full_dataset=f"SELECT * FROM {table}",
        sql_query_fail_dataset=f"SELECT * FROM {table} WHERE id IS NULL",
    )


@contextmanager
def _pinned_context(project: DQProject, spark: SparkSession) -> Iterator[ConfigurationContext]:
    """A real context whose run snapshot pins every source now, as the orchestrator does."""
    context = project.configure(spark)
    try:
        pre_load = DataQualityManager(context).feeds_with_checks("PRE_LOAD")
        snapshot = resolve_run_snapshot(
            context, LoadManager(context).build_manifests(), pre_load_feeds=pre_load
        )
        yield replace(context, run_snapshot=snapshot)
    finally:
        close_logger(project.system_name)


def _identity(spark: SparkSession, namespace: str, name: str) -> Any:
    return address_identity(Address(None, (namespace,), name, "delta"), session_catalogs(spark))


def _validated_groups(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    calls: list[str] = []
    original = BaseDataQualityCheck.validate

    def recording(self: BaseDataQualityCheck) -> Any:
        calls.append(self.check_obj.check_group_identifier)
        return original(self)

    monkeypatch.setattr(BaseDataQualityCheck, "validate", recording)
    return calls


# ----------------------------------------------------------------------- C18 checks


def test_pre_load_built_in_checks_read_the_pinned_source_version(
    world: World, project: DQProject, spark: SparkSession
) -> None:
    world.create_source(SCHEMA, ROWS)
    project.add_feed("f.yml", _feed(world, "f", "src", [group("ids", "id", [check("null_check")])]))
    pinned = latest_version(spark, world.src())

    with _pinned_context(project, spark) as context:
        world.insert(SCHEMA, [(None, "late", 4)])  # committed after the pin
        (result,) = DataQualityManager(context).run("PRE_LOAD")
        (latest,) = DataQualityManager(replace(context, run_snapshot=None)).run("PRE_LOAD")

    assert (result.total_rows, result.failed_rows, result.is_passed) == (3, 0, True)
    assert result.table_version == pinned
    # Without a run snapshot the check reads the latest version, as before.
    assert (latest.total_rows, latest.failed_rows, latest.table_version) == (4, 1, None)


def test_a_moved_source_is_pinned_again_and_only_its_groups_run_again(
    world: World, project: DQProject, spark: SparkSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    world.create_source(SCHEMA, ROWS)
    world.create_source(SCHEMA, ROWS, name="src2")
    project.add_feed(
        "a.yml",
        _feed(
            world,
            "a",
            "src",
            [group("nulls", "id", [check("null_check")]), group("custom", "id", [_custom(world)])],
        ),
    )
    project.add_feed(
        "b.yml", _feed(world, "b", "src2", [group("other", "id", [check("null_check")])])
    )
    v0 = latest_version(spark, world.src())
    original = CustomCheck._count_both
    moves: list[int] = []

    def moving_once(self: CustomCheck) -> Any:
        if not moves:  # a writer commits while the custom_check's queries run
            world.insert(SCHEMA, [(4, "d", 4)])
            moves.append(latest_version(spark, world.src()))
        return original(self)

    monkeypatch.setattr(CustomCheck, "_count_both", moving_once)
    calls = _validated_groups(monkeypatch)

    with _pinned_context(project, spark) as context:
        manager = DataQualityManager(context)
        results = {r.check_group_identifier: r for r in manager.run("PRE_LOAD")}

    assert calls == ["nulls", "custom", "other", "nulls", "custom"]
    assert set(results) == {"nulls", "custom", "other"}
    assert all(r.is_passed for r in results.values())
    assert manager.run_snapshot is not None and context.run_snapshot is not None
    src = _identity(spark, world.source_db, "src")
    src2 = _identity(spark, world.source_db, "src2")
    assert context.run_snapshot.tables[src].version == v0
    assert manager.run_snapshot.tables[src].version == moves[0] == v0 + 1
    assert manager.run_snapshot.tables[src2] == context.run_snapshot.tables[src2]
    # Every group on the moved source saw the new pin, the other group its first pin.
    assert (results["nulls"].total_rows, results["nulls"].table_version) == (4, v0 + 1)
    assert (results["custom"].total_rows, results["custom"].table_version) == (4, v0 + 1)
    assert results["other"].table_version == context.run_snapshot.tables[src2].version


def test_a_source_that_keeps_moving_fails_with_hf_data_quality_017(
    world: World, project: DQProject, spark: SparkSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    world.create_source(SCHEMA, ROWS)
    project.add_feed("a.yml", _feed(world, "a", "src", [group("custom", "id", [_custom(world)])]))
    original = CustomCheck._count_both
    attempts: list[int] = []

    def always_moving(self: CustomCheck) -> Any:
        attempts.append(1)
        world.insert(SCHEMA, [(10 + len(attempts), "x", 0)])
        return original(self)

    monkeypatch.setattr(CustomCheck, "_count_both", always_moving)

    with _pinned_context(project, spark) as context, pytest.raises(DataQualityError) as raised:
        DataQualityManager(context).run("PRE_LOAD")

    assert raised.value.code == DataQualityErrors.SOURCE_CHANGED_DURING_CHECK.code
    assert len(attempts) == 3
    (move,) = raised.value.context["moves"]
    assert move["when"] == "after" and move["seen_version"] == move["pinned_version"] + 1


def test_a_replaced_source_is_found_by_a_pinned_built_in_check_and_pinned_again(
    world: World, project: DQProject, spark: SparkSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    world.create_source(SCHEMA, ROWS)
    project.add_feed("f.yml", _feed(world, "f", "src", [group("ids", "id", [check("null_check")])]))
    calls = _validated_groups(monkeypatch)

    with _pinned_context(project, spark) as context:
        world.sql(f"DROP TABLE {world.src()}")
        world.create_source(SCHEMA, ROWS + [(None, "new", 9)])
        world.insert(SCHEMA, [(5, "e", 5)])  # the pinned version exists in the new table
        manager = DataQualityManager(context)
        (result,) = manager.run("PRE_LOAD")

    # The version read under the old pin belonged to another table (HF-DATA-QUALITY-017,
    # reason "replaced"); the new table is pinned and the group runs again on it.
    assert calls == ["ids", "ids"]
    assert context.run_snapshot is not None and manager.run_snapshot is not None
    identity = _identity(spark, world.source_db, "src")
    old, new = context.run_snapshot.tables[identity], manager.run_snapshot.tables[identity]
    assert old.table_id != new.table_id
    assert new.version == latest_version(spark, world.src())
    assert (result.total_rows, result.failed_rows, result.table_version) == (5, 1, new.version)


def test_post_load_checks_read_the_target_at_its_committed_version(
    world: World, project: DQProject, spark: SparkSession
) -> None:
    world.create_source(SCHEMA, ROWS)
    world.sql(f"CREATE DATABASE IF NOT EXISTS {world.target_db}")
    target = f"{world.target_db}.tgt_f"
    world.sql(f"CREATE TABLE {target} ({SCHEMA}) USING DELTA")
    world.sql(f"INSERT INTO {target} VALUES (1, 'a', 1), (2, 'b', 2)")
    committed = latest_version(spark, target)
    world.sql(f"INSERT INTO {target} VALUES (NULL, 'foreign', 0)")  # a later foreign commit
    project.add_feed(
        "f.yml",
        _feed(world, "f", "src", [group("t", "id", [check("null_check")], run_type="POST_LOAD")]),
    )

    with _pinned_context(project, spark) as context:
        snapshot = context.run_snapshot
        assert snapshot is not None
        identity = _identity(spark, world.target_db, "tgt_f")
        at_commit = replace(context, run_snapshot=snapshot.with_targets({identity: committed}))
        (result,) = DataQualityManager(at_commit).run("POST_LOAD")
        (unknown,) = DataQualityManager(context).run("POST_LOAD")

    assert (result.total_rows, result.failed_rows, result.table_version) == (2, 0, committed)
    # No committed version known: the latest version, with an INFO line.
    assert (unknown.total_rows, unknown.failed_rows, unknown.table_version) == (3, 1, None)


# ----------------------------------------------------------------------- C30 lease


def test_a_held_target_stops_the_run_with_hf_load_023_and_the_lease_is_released_after(
    world: World, project: DQProject, spark: SparkSession
) -> None:
    world.create_source(SCHEMA, ROWS)
    target = f"{world.target_db}.tgt_f"
    project.add_feed("f.yml", _feed(world, "f", "src", [group("ids", "id", [check("null_check")])]))

    completed = project.run(spark)  # the first load creates the target (lease deferred)

    assert (completed.success, completed.stage) == (True, RunStage.COMPLETED), completed
    assert len(table_rows(spark, target)) == 3
    state = read_lease_state(spark, target, 50)
    assert state.is_free, state  # released after POST_LOAD

    world.insert(SCHEMA, [(4, "d", 4)])
    holder = TargetLease(spark, target, LoadLeaseConfiguration(), run_id="other-run")
    holder.acquire()
    try:
        refused = project.run(spark)

        assert (refused.success, refused.stage) == (False, RunStage.LOAD_LEASE), refused
        assert refused.error_code == LoadErrors.TARGET_LEASE_HELD.code
        assert len(table_rows(spark, target)) == 3  # nothing was loaded
        assert holder.held  # the refused run did not touch the other run's lease
    finally:
        assert holder.release()
