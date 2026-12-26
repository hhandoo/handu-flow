"""Fenced writes: stale and in-flight commits of a lost lease never land."""

from __future__ import annotations

from typing import Any

import pytest
from conftest import LeaseRig
from delta.tables import DeltaTable
from hf_lease_helpers import (
    Background,
    FakeClock,
    Gate,
    far_future_wall,
    gated_udf,
    latest_version,
    lease,
    lease_commits,
    log_actions,
    txn_tokens,
)
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from handuflow.data_flow_manager.lease import (
    HEARTBEAT_APP_ID,
    LEASE_APP_ID,
    lease_token,
    read_lease_state,
)
from handuflow.platform.exceptions import DataFlowError, LoadErrors


def _rows(spark: SparkSession, table: str) -> list[tuple[int, int]]:
    return sorted((int(r["id"]), int(r["v"])) for r in spark.table(table).collect())


def _append_frame(spark: SparkSession, first_id: int, count: int = 1) -> DataFrame:
    return spark.range(first_id, first_id + count).selectExpr("id", "0L AS v")


def _merge(session: SparkSession, table: str, source: DataFrame) -> None:
    (
        DeltaTable.forName(session, table)
        .alias("t")
        .merge(source.alias("s"), "t.id = s.id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )


def test_fenced_append_and_merge_carry_the_token_and_the_epoch_mirror(rig: LeaseRig) -> None:
    table = rig.table()
    holder = lease(rig.spark, table, "holder")
    holder.acquire()

    with holder.fenced("append") as append:
        _append_frame(rig.spark, 100).write.format("delta").mode("append").options(
            **append.options
        ).saveAsTable(table)
    with holder.fenced("merge") as merge:
        _merge(merge.session(), table, rig.spark.range(2).selectExpr("id", "id * 10 AS v"))

    actions = log_actions(rig.spark, table)
    assert txn_tokens(actions[append.version or -1]) == [lease_token(1, 1)]
    assert txn_tokens(actions[merge.version or -1]) == [lease_token(1, 2)]
    for version in (append.version, merge.version):
        info = next(a["commitInfo"] for a in actions[version or -1] if "commitInfo" in a)
        assert str(info["userMetadata"]).startswith("handuflow:holder:")
        assert str(info["userMetadata"]).endswith(";lease=1")
    assert (100, 0) in _rows(rig.spark, table) and (1, 10) in _rows(rig.spark, table)


def test_a_stale_fenced_append_after_a_takeover_is_skipped(rig: LeaseRig) -> None:
    table = rig.table()
    stale = lease(rig.spark, table, "stale")
    stale.acquire()
    lease(rig.spark, table, "new", wall=far_future_wall).acquire()
    before_rows, before_version = _rows(rig.spark, table), latest_version(rig.spark, table)

    with pytest.raises(DataFlowError) as caught:
        with stale.fenced("append") as append:
            _append_frame(rig.spark, 200).write.format("delta").mode("append").options(
                **append.options
            ).saveAsTable(table)

    assert caught.value.code == LoadErrors.TARGET_LEASE_LOST.code
    assert caught.value.context["step"] == "append"
    assert caught.value.context["data_committed"] is False
    assert stale.lost
    assert _rows(rig.spark, table) == before_rows
    assert latest_version(rig.spark, table) == before_version  # Delta committed nothing
    # The stale run's release writes nothing either.
    assert stale.release() is False
    assert latest_version(rig.spark, table) == before_version


def test_an_in_flight_fenced_merge_fails_when_the_lease_is_taken_over(rig: LeaseRig) -> None:
    table = rig.table()
    holder = lease(rig.spark, table, "holder")
    holder.acquire()
    gate = Gate(rig.scratch / "merge-gate")
    slow = gated_udf(gate)
    # One partition: the blocked UDF task leaves the second core to the other commits.
    source = (
        rig.spark.range(4).selectExpr("id", "id * 100 AS v").withColumn("v", slow("v")).coalesce(1)
    )

    def merge() -> int | None:
        with holder.fenced("merge") as write:
            _merge(write.session(), table, source)
        return write.version

    running = Background(merge)
    gate.wait_started()
    taker = lease(rig.spark, table, "taker", wall=far_future_wall)
    taker.acquire()
    gate.open()
    running.join()

    assert isinstance(running.error, DataFlowError), running.error
    assert running.error.code == LoadErrors.TARGET_LEASE_LOST.code
    assert running.error.context["new_epoch"] == 2
    assert "ConcurrentTransaction" in repr(running.error.__cause__) or (
        "DELTA_CONCURRENT_TRANSACTION" in str(running.error.__cause__)
    )
    assert all(v < 100 for _, v in _rows(rig.spark, table))  # no stale MERGE row landed


def test_release_then_a_late_own_commit_is_refused(rig: LeaseRig) -> None:
    table = rig.table()
    holder = lease(rig.spark, table, "holder")
    holder.acquire()
    write = holder.fenced_write("append")  # token taken before the release
    assert holder.release() is True
    before_rows = _rows(rig.spark, table)

    _append_frame(rig.spark, 300).write.format("delta").mode("append").options(
        **write.options
    ).saveAsTable(table)

    with pytest.raises(DataFlowError) as caught:
        holder.confirm(write)
    assert caught.value.code == LoadErrors.TARGET_LEASE_LOST.code
    assert _rows(rig.spark, table) == before_rows
    with pytest.raises(DataFlowError):
        holder.fenced_write("append")  # released: no more fenced writes


def test_a_heartbeat_does_not_abort_the_holders_in_flight_merge(rig: LeaseRig) -> None:
    table = rig.table()
    holder = lease(rig.spark, table, "holder")
    holder.acquire()
    gate = Gate(rig.scratch / "hb-gate")
    slow = gated_udf(gate)
    # One partition: the blocked UDF task leaves the second core to the other commits.
    source = (
        rig.spark.range(4).selectExpr("id", "id * 100 AS v").withColumn("v", slow("v")).coalesce(1)
    )

    def merge() -> int | None:
        with holder.fenced("merge") as write:
            _merge(write.session(), table, source)
        return write.version

    running = Background(merge)
    gate.wait_started()
    assert holder.renew() is True
    heartbeat_version = latest_version(rig.spark, table)
    gate.open()
    running.join()

    assert running.error is None, running.error
    assert running.result is not None and running.result > heartbeat_version
    assert txn_tokens(log_actions(rig.spark, table)[heartbeat_version], HEARTBEAT_APP_ID) == [
        lease_token(1, 1)
    ]
    assert (3, 300) in _rows(rig.spark, table)
    assert holder.held


def test_lease_commits_have_no_data_files_and_no_change_feed_rows(rig: LeaseRig) -> None:
    for name, properties in (("plain", ""), ("cdf", "'delta.enableChangeDataFeed' = 'true'")):
        table = rig.table(name, properties=properties)
        first = latest_version(rig.spark, table) + 1
        holder = lease(rig.spark, table, "holder")
        holder.acquire()
        assert holder.renew() is True
        assert holder.release() is True

        commits = lease_commits(rig.spark, table)
        assert sorted(commits) == [first, first + 1, first + 2]
        for actions in commits.values():
            kinds = {key for action in actions for key in action}
            assert kinds <= {"commitInfo", "txn"}, kinds
        metrics = (
            rig.spark.sql(f"DESCRIBE HISTORY {table}")
            .where(F.col("version") >= first)
            .select("operationMetrics")
            .collect()
        )
        for (metric,) in metrics:
            values = dict(metric or {})
            assert int(values.get("numAddedFiles", "0")) == 0, values
            assert int(values.get("numFiles", "0")) == 0, values
        if properties:
            changes = (
                rig.spark.read.format("delta")
                .option("readChangeFeed", "true")
                .option("startingVersion", first)
                .table(table)
            )
            assert changes.count() == 0
        assert rig.spark.table(table).count() == 4


def test_the_shared_session_conf_is_never_changed(rig: LeaseRig) -> None:
    table = rig.table()
    before: dict[str, Any] = dict(rig.spark.conf.getAll)
    holder = lease(rig.spark, table, "holder")
    holder.acquire()
    with holder.fenced("merge") as merge:
        _merge(merge.session(), table, rig.spark.range(1).selectExpr("id", "7L AS v"))
    holder.renew()
    holder.release()
    created = lease(rig.spark, f"{rig.database}.fresh", "creator")
    created.acquire()
    write = created.fenced_create()
    write.session().range(1).selectExpr("id", "id AS v").write.format("delta").options(
        **write.options
    ).saveAsTable(f"{rig.database}.fresh")
    created.confirm(write)

    assert dict(rig.spark.conf.getAll) == before
    # A plain write on the shared session carries no lease transaction.
    _append_frame(rig.spark, 900).write.format("delta").mode("append").saveAsTable(table)
    assert txn_tokens(log_actions(rig.spark, table)[latest_version(rig.spark, table)]) == []


def test_unfenced_steps_are_checked_against_the_log(rig: LeaseRig) -> None:
    table = rig.table()
    holder = lease(rig.spark, table, "holder")
    holder.acquire()
    holder.check_unfenced_step("alter")  # still ours

    lease(rig.spark, table, "taker", wall=far_future_wall).acquire()
    holder.check("alter")  # the local check alone cannot see the takeover
    with pytest.raises(DataFlowError) as caught:
        holder.check_unfenced_step("alter", data_committed=True)
    assert caught.value.code == LoadErrors.TARGET_LEASE_LOST.code
    assert caught.value.context["data_committed"] is True
    assert caught.value.context["new_epoch"] == 2
    assert read_lease_state(rig.spark, table, 50).epoch == 2


def test_a_commit_needs_the_commit_margin_of_local_validity(
    rig: LeaseRig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The check first tries to renew the lease; without a renewal the commit is refused."""

    table = rig.table()
    clock = FakeClock()
    holder = lease(rig.spark, table, "holder", clock=clock, sleep=clock.sleep)
    holder.acquire()
    version = latest_version(rig.spark, table)
    clock.advance(holder.settings.duration_seconds - holder.settings.commit_margin_seconds + 1)

    def refused(*_: object, **__: object) -> None:
        raise RuntimeError("the store does not answer")

    with monkeypatch.context() as patch:
        patch.setattr("handuflow.data_flow_manager.lease.renew_on_driver", refused)
        patch.setattr("handuflow.data_flow_manager.lease.commit_empty", refused)
        with pytest.raises(DataFlowError) as caught:
            holder.fenced_write("append")
    assert caught.value.code == LoadErrors.TARGET_LEASE_LOST.code
    assert "commit margin" in caught.value.context["reason"]
    assert latest_version(rig.spark, table) == version
    # A successful heartbeat restores the validity.
    assert holder.renew() is True
    holder.check("append")
    assert LEASE_APP_ID == "handuflow:lease"
