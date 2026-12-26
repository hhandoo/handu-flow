"""A renewal is a commit the driver makes alone, with SQL as the way out where it cannot."""

from __future__ import annotations

import threading
import time
from collections.abc import Iterator
from dataclasses import replace
from typing import Any

import pytest
from conftest import LeaseRig
from hf_lease_helpers import SETTINGS, FakeClock, far_future_wall, lease

from handuflow.data_flow_manager import driver_commit
from handuflow.data_flow_manager import lease as lease_module
from handuflow.data_flow_manager.driver_commit import DriverCommitUnavailable
from handuflow.data_flow_manager.housekeeping import quiet_seconds
from handuflow.data_flow_manager.lease import break_target_lease, read_lease_state


def _last_job(rig: LeaseRig) -> int:
    context: Any = rig.spark.sparkContext._jsc.sc()
    context.listenerBus().waitUntilEmpty()
    jobs = context.statusStore().jobsList(None)
    return max((int(jobs.apply(index).jobId()) for index in range(jobs.size())), default=-1)


def _operations(rig: LeaseRig, table: str) -> list[str]:
    rows = rig.spark.sql(f"DESCRIBE HISTORY {table}").select("version", "operation").collect()
    return [row["operation"] for row in sorted(rows)]


@pytest.mark.parametrize("time_zone", ["UTC", "Asia/Kolkata"])
@pytest.mark.parametrize("properties", ["", "TBLPROPERTIES ('delta.appendOnly' = 'true')"])
def test_a_renewal_starts_no_spark_job_and_changes_nothing(
    rig: LeaseRig, time_zone: str, properties: str
) -> None:
    from delta.tables import DeltaTable

    spark, table = rig.spark, rig.table("quiet")
    if properties:
        spark.sql(f"ALTER TABLE {table} SET {properties}")
    earlier = spark.conf.get("spark.sql.session.timeZone")
    spark.conf.set("spark.sql.session.timeZone", time_zone)
    try:
        holder = lease(spark, table, "holder")
        holder.acquire()
        files, rows = spark.table(table).inputFiles(), sorted(spark.table(table).collect())
        assert holder.renew()  # reads the state the SQL acquire left behind
        first, before = holder.commits, _last_job(rig)
        for _ in range(5):
            assert holder.renew()
        assert _last_job(rig) == before
        assert holder._renews_on_driver
        assert holder.commits == first + 5
        assert spark.table(table).inputFiles() == files
        assert sorted(spark.table(table).collect()) == rows
        # A feed that reads this table must not take renewals for new data.
        latest = spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").first()["version"]
        assert quiet_seconds(DeltaTable.forName(spark, table), latest - 5, latest) is not None
        state = read_lease_state(spark, table, 50)
        assert state.record is not None and state.record.op == "renew"
        assert state.record.run_id == "holder"
        assert holder.release()
    finally:
        spark.conf.set("spark.sql.session.timeZone", earlier)


def test_a_renewal_leaves_the_callers_active_session_alone(rig: LeaseRig) -> None:
    sessions: Any = rig.spark._jvm.org.apache.spark.sql.SparkSession
    holder = lease(rig.spark, rig.table("active"), "holder")
    holder.acquire()
    before = str(sessions.getActiveSession())
    assert holder.renew()
    assert str(sessions.getActiveSession()) == before
    name = driver_commit.FILES_IN_CHECKSUM_CONF
    assert not rig.spark._jsparkSession.sessionState().conf().contains(name)
    holder.release()


@pytest.mark.parametrize("ending", ["takeover", "break"])
def test_a_renewal_on_the_driver_sees_that_the_lease_is_gone(rig: LeaseRig, ending: str) -> None:
    clock, table = FakeClock(), rig.table("gone")
    holder = lease(rig.spark, table, "holder", clock=clock, sleep=clock.sleep)
    holder.acquire()
    assert holder.renew()
    if ending == "takeover":
        lease(rig.spark, table, "other", wall=far_future_wall).acquire()
    else:
        break_target_lease(rig.spark, table, reason="a test")
    assert holder.renew() is False
    assert holder.lost and holder._renews_on_driver


def test_renewals_do_not_wait_for_checkpoints(rig: LeaseRig) -> None:
    """A checkpoint after the commit is a Spark job, and locks the snapshot meanwhile."""

    spark, table = rig.spark, rig.table("checkpoint")
    spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('delta.checkpointInterval' = '1')")
    holder = lease(spark, table, "holder")
    holder.acquire()
    assert holder.renew()
    slots = spark.sparkContext.defaultParallelism

    def nap(rows: Iterator[int]) -> Iterator[int]:
        time.sleep(12)
        return rows

    stage = threading.Thread(
        target=lambda: (
            spark.sparkContext.parallelize(range(slots), slots).mapPartitions(nap).count()
        )
    )
    stage.start()
    time.sleep(2)
    try:
        for _ in range(4):
            assert holder.renew()
        assert stage.is_alive()
        assert holder._renews_on_driver
    finally:
        stage.join()
    assert holder.renew()
    assert holder.release()


@pytest.mark.parametrize("when", ["before", "after"])
def test_sql_renews_where_deltas_transaction_class_cannot_be_used(
    rig: LeaseRig, monkeypatch: pytest.MonkeyPatch, when: str
) -> None:
    """Also when the commit landed first: its token must not be proposed again."""

    table = rig.table("fallback")
    holder = lease(rig.spark, table, "holder")
    holder.acquire()

    def missing(*_: object, **__: object) -> None:
        raise DriverCommitUnavailable("no such class")

    monkeypatch.setattr(driver_commit, "_commit" if when == "before" else "_tokens", missing)
    assert holder.renew()
    assert holder._renews_on_driver  # once may be a store that did not answer
    assert holder.renew()
    assert holder.renew()
    assert not holder._renews_on_driver
    assert holder.held and holder.heartbeat_failures == 0
    assert _operations(rig, table).count("UPDATE") >= 4  # the acquire and three renewals
    assert holder.release()


def test_a_refused_commit_counts_as_a_failed_heartbeat_only_for_a_conflict(
    rig: LeaseRig, monkeypatch: pytest.MonkeyPatch
) -> None:
    holder = lease(rig.spark, rig.table("conflict"), "holder")
    holder.acquire()

    def conflict(*_: object, **__: object) -> None:
        raise RuntimeError("DELTA_CONCURRENT_TRANSACTION")

    with monkeypatch.context() as patch:
        patch.setattr(lease_module, "renew_on_driver", conflict)
        assert holder.renew() is False
    assert holder.heartbeat_failures == 1 and holder._renews_on_driver
    assert holder.renew() and holder.heartbeat_failures == 0
    assert SETTINGS.duration_seconds > 0
    holder.release()


def test_a_renewal_that_does_not_come_back_is_looked_up_in_the_table(
    rig: LeaseRig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Landed: renewed. Not landed: no proof of anything, and the lease stays as it was."""

    holder = lease(rig.spark, rig.table("hangs"), "holder")
    holder.acquire()
    monkeypatch.setattr(lease_module, "MIN_RENEWAL_TIMEOUT", 5.0)
    holder.settings = replace(
        SETTINGS, duration_seconds=15, commit_margin_seconds=2, acquire_margin_seconds=1
    )
    resume = threading.Event()
    real_commit = driver_commit._commit

    def commits_then_hangs(*args: Any) -> Any:
        version = real_commit(*args)
        resume.wait(60)
        return version

    try:
        with monkeypatch.context() as patch:
            patch.setattr(driver_commit, "_commit", commits_then_hangs)
            assert holder.renew()
        valid_until = holder.valid_until
        with monkeypatch.context() as patch:
            patch.setattr(driver_commit, "_commit", lambda *_: resume.wait(60))
            assert holder.renew() is False
        assert holder.valid_until == valid_until
        assert holder.heartbeat_failures == 0 and not holder.lost and holder._renews_on_driver
        assert holder.renew()
    finally:
        resume.set()
    assert holder.release()


def test_a_renewal_that_lands_after_the_release_holds_nothing(
    rig: LeaseRig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The next run was refused until the late record expired, although nobody held the lease."""

    table = rig.table("late")
    holder = lease(rig.spark, table, "holder")
    holder.acquire()
    monkeypatch.setattr(lease_module, "MIN_RENEWAL_TIMEOUT", 5.0)
    holder.settings = replace(
        SETTINGS, duration_seconds=15, commit_margin_seconds=2, acquire_margin_seconds=1
    )
    resume, landed = threading.Event(), threading.Event()
    real_commit = driver_commit._commit

    def commits_late(*args: Any) -> Any:
        resume.wait(60)
        try:
            return real_commit(*args)
        finally:
            landed.set()

    try:
        with monkeypatch.context() as patch:
            patch.setattr(driver_commit, "_commit", commits_late)
            assert holder.renew() is False
        assert holder.release()
    finally:
        resume.set()
    assert landed.wait(60)
    newest = rig.spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").first()
    assert newest is not None and '"op": "renew"' in newest["userMetadata"].replace('":"', '": "')
    assert read_lease_state(rig.spark, table, 50).is_free
    following = lease(rig.spark, table, "next")
    following.acquire()
    assert following.held
