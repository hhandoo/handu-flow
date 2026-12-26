"""Lease robustness: concurrent commits while confirming, append-only targets, overwrites,
heartbeats during in-flight writes, release against an in-flight heartbeat."""

from __future__ import annotations

import threading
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
    record_of,
    txn_tokens,
)
from pyspark.sql import DataFrame, SparkSession

from handuflow.data_flow_manager import driver_commit
from handuflow.data_flow_manager import lease as lease_module
from handuflow.data_flow_manager.lease import (
    HEARTBEAT_APP_ID,
    LEASE_APP_ID,
    LeaseRecord,
    LeaseState,
    break_target_lease,
    commit_empty,
    find_tagged_commit,
    lease_token,
    read_lease_state,
)
from handuflow.platform.exceptions import DataFlowError, LoadErrors

APPEND_ONLY = "'delta.appendOnly' = 'true'"


def _rows(spark: SparkSession, table: str) -> list[tuple[int, int]]:
    return sorted((int(r["id"]), int(r["v"])) for r in spark.table(table).collect())


def _frame(spark: SparkSession, first_id: int, count: int = 1) -> DataFrame:
    return spark.range(first_id, first_id + count).selectExpr("id", "0L AS v")


def _plain_append(spark: SparkSession, table: str, first_id: int) -> None:
    _frame(spark, first_id).write.format("delta").mode("append").saveAsTable(table)


def _gated_source(rig: LeaseRig, name: str, first_id: int) -> tuple[Gate, DataFrame]:
    gate = Gate(rig.scratch / name)
    slow = gated_udf(gate)
    # One partition: the blocked UDF task leaves the second core to the other commits.
    source = (
        rig.spark.range(first_id, first_id + 4)
        .selectExpr("id", "id * 100 AS v")
        .withColumn("v", slow("v"))
        .coalesce(1)
    )
    return gate, source


# ----------------------------------------------- confirming while others commit


def _after_history_read(
    monkeypatch: pytest.MonkeyPatch, spark: SparkSession, nth: int, action: Any
) -> list[int]:
    """Run ``action`` right after the ``nth`` DESCRIBE HISTORY from now has executed."""

    real_sql = spark.sql
    seen: list[int] = []

    def sql(query: str, *args: Any, **kwargs: Any) -> Any:
        result = real_sql(query, *args, **kwargs)  # a command: it runs here
        if query.startswith("DESCRIBE HISTORY") and len(seen) < nth:
            seen.append(1)
            if len(seen) == nth:
                monkeypatch.setattr(spark, "sql", real_sql)
                action()
        return result

    monkeypatch.setattr(spark, "sql", sql)
    return seen


def test_a_commit_between_the_history_reads_does_not_hide_the_own_commit(
    rig: LeaseRig, monkeypatch: pytest.MonkeyPatch
) -> None:
    # This run's own heartbeat (another thread in a real run) lands right after
    # the first history read that confirms the fenced append.
    table = rig.table()
    holder = lease(rig.spark, table, "holder")
    holder.acquire()
    beats: list[bool] = []

    with holder.fenced("append") as append:
        _frame(rig.spark, 100).write.format("delta").mode("append").options(
            **append.options
        ).saveAsTable(table)
        seen = _after_history_read(monkeypatch, rig.spark, 1, lambda: beats.append(holder.renew()))

    assert seen == [1] and beats == [True]
    assert append.version is not None
    assert latest_version(rig.spark, table) == append.version + 1  # the heartbeat
    assert holder.held
    assert holder.release() is True
    assert read_lease_state(rig.spark, table, 50).is_free


def test_a_data_commit_during_a_heartbeat_does_not_lose_the_lease(
    rig: LeaseRig, monkeypatch: pytest.MonkeyPatch
) -> None:
    table = rig.table()
    holder = lease(rig.spark, table, "holder")
    holder.acquire()
    holder._renews_on_driver = False  # with SQL; the driver's renewal reads no history
    # Read 1: the version before the heartbeat; read 2: the first lookup of it.
    seen = _after_history_read(
        monkeypatch, rig.spark, 2, lambda: _plain_append(rig.spark, table, 700)
    )

    assert holder.renew() is True
    assert seen == [1, 1]
    assert holder.held and not holder.lost
    assert (700, 0) in _rows(rig.spark, table)


def test_a_data_commit_during_a_renewal_on_the_driver_does_not_conflict(
    rig: LeaseRig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The renewal read the table before the append landed, and commits after it."""

    table = rig.table()
    holder = lease(rig.spark, table, "holder")
    holder.acquire()
    real_operation = driver_commit._append_operation

    def after_an_append(*args: Any) -> Any:
        _plain_append(rig.spark, table, 700)
        return real_operation(*args)

    monkeypatch.setattr(driver_commit, "_append_operation", after_an_append)
    assert holder.renew() is True
    assert holder._renews_on_driver and holder.heartbeat_failures == 0
    assert holder.held and not holder.lost
    assert (700, 0) in _rows(rig.spark, table)


def test_the_tagged_commit_is_found_below_many_newer_commits(rig: LeaseRig) -> None:
    table = rig.table()
    before = latest_version(rig.spark, table)
    version = commit_empty(
        rig.spark, table, app_id=HEARTBEAT_APP_ID, token=lease_token(1), user_metadata="tag-x"
    )
    assert version == before + 1
    for index in range(20):  # more than the first history window
        _plain_append(rig.spark, table, 1000 + index)

    assert find_tagged_commit(rig.spark, table, before, "tag-x") == version
    assert find_tagged_commit(rig.spark, table, version, "tag-x") is None
    assert find_tagged_commit(rig.spark, table, before, "tag-none") is None


# ------------------------------------------------------- append-only targets


def test_append_only_targets_take_renew_release_and_break_the_lease(rig: LeaseRig) -> None:
    for name, properties in (
        ("ao_plain", APPEND_ONLY),
        ("ao_cdf", f"{APPEND_ONLY}, 'delta.enableChangeDataFeed' = 'true'"),
    ):
        table = rig.table(name, properties=properties)
        first = latest_version(rig.spark, table) + 1
        holder = lease(rig.spark, table, "holder")
        holder.acquire()
        assert holder.renew() is True
        assert holder.release() is True
        assert break_target_lease(rig.spark, table, "test") == 2

        commits = lease_commits(rig.spark, table)
        assert sorted(commits) == list(range(first, first + 5))
        for actions in commits.values():
            kinds = {key for action in actions for key in action}
            assert kinds <= {"commitInfo", "txn", "add"}, kinds
            for action in actions:
                if "add" in action:  # the zero-row file Delta writes for an empty append
                    assert '"numRecords":0' in str(action["add"].get("stats", "")), action
        assert txn_tokens(commits[first + 1], HEARTBEAT_APP_ID) == [lease_token(1, 1)]
        assert rig.spark.table(table).count() == 4
        if "enableChangeDataFeed" in properties:
            changes = (
                rig.spark.read.format("delta")
                .option("readChangeFeed", "true")
                .option("startingVersion", first)
                .table(table)
            )
            assert changes.count() == 0


def test_identity_column_targets_take_the_lease(rig: LeaseRig) -> None:
    for name, properties in (("ident_ao", APPEND_ONLY), ("ident_plain", "")):
        table = f"{rig.database}.{name}"
        extra = f" TBLPROPERTIES ({properties})" if properties else ""
        rig.spark.sql(
            f"CREATE TABLE {table} (id BIGINT GENERATED ALWAYS AS IDENTITY, v BIGINT) "
            f"USING delta{extra}"
        )
        rig.spark.sql(f"INSERT INTO {table} (v) VALUES (1), (2)")
        holder = lease(rig.spark, table, "holder")
        holder.acquire()
        assert holder.renew() is True
        assert holder.release() is True
        commits = lease_commits(rig.spark, table)
        assert len(commits) == 3
        tokens = [t for actions in commits.values() for t in txn_tokens(actions)]
        assert tokens == [lease_token(1), lease_token(1, 1)]  # acquire, release
        assert rig.spark.table(table).count() == 2


def test_a_target_of_only_identity_columns_is_refused(rig: LeaseRig) -> None:
    table = f"{rig.database}.ident_only"
    rig.spark.sql(f"CREATE TABLE {table} (id BIGINT GENERATED ALWAYS AS IDENTITY) USING delta")
    version = latest_version(rig.spark, table)

    with pytest.raises(DataFlowError) as caught:
        lease(rig.spark, table, "holder").acquire()

    assert caught.value.code == LoadErrors.TARGET_LEASE_UNSUPPORTED.code
    assert "DELTA_IDENTITY_COLUMNS" in caught.value.context["reason"]
    assert latest_version(rig.spark, table) == version


def test_a_stale_fenced_append_on_an_append_only_target_is_skipped(rig: LeaseRig) -> None:
    table = rig.table(properties=APPEND_ONLY)
    stale = lease(rig.spark, table, "stale")
    stale.acquire()
    lease(rig.spark, table, "new", wall=far_future_wall).acquire()
    before = latest_version(rig.spark, table)
    # A stale lease commit (the zero-row INSERT form) is skipped as well.
    stale_record = commit_empty(
        rig.spark, table, app_id=LEASE_APP_ID, token=lease_token(1, 9), user_metadata="stale"
    )
    assert stale_record is None
    assert latest_version(rig.spark, table) == before

    with pytest.raises(DataFlowError) as caught:
        with stale.fenced("append", data_committed=True) as append:
            _frame(rig.spark, 200).write.format("delta").mode("append").options(
                **append.options
            ).saveAsTable(table)

    assert caught.value.code == LoadErrors.TARGET_LEASE_LOST.code
    assert caught.value.context["data_committed"] is True  # carried from fenced()
    assert latest_version(rig.spark, table) == before


def test_an_in_flight_append_on_an_append_only_target_survives_a_heartbeat(
    rig: LeaseRig,
) -> None:
    table = rig.table(properties=APPEND_ONLY)
    holder = lease(rig.spark, table, "holder")
    holder.acquire()
    gate, source = _gated_source(rig, "ao-hb-gate", 300)

    def append() -> int | None:
        with holder.fenced("append") as write:
            source.write.format("delta").mode("append").options(**write.options).saveAsTable(table)
        return write.version

    running = Background(append)
    gate.wait_started()
    assert holder.renew() is True
    heartbeat_version = latest_version(rig.spark, table)
    gate.open()
    running.join()

    assert running.error is None, running.error
    assert running.result is not None and running.result > heartbeat_version
    assert (303, 30300) in _rows(rig.spark, table)
    assert holder.held


def test_an_in_flight_insert_merge_on_an_append_only_target_is_fenced_by_a_takeover(
    rig: LeaseRig,
) -> None:
    table = rig.table(properties=APPEND_ONLY)
    holder = lease(rig.spark, table, "holder")
    holder.acquire()
    gate, source = _gated_source(rig, "ao-merge-gate", 400)

    def merge() -> int | None:
        with holder.fenced("merge") as write:
            (
                DeltaTable.forName(write.session(), table)
                .alias("t")
                .merge(source.alias("s"), "t.id = s.id")
                .whenNotMatchedInsertAll()
                .execute()
            )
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
    assert all(row_id < 400 for row_id, _ in _rows(rig.spark, table))


# ------------------------------------------------------------- overwrites


def test_a_stale_fenced_overwrite_is_skipped(rig: LeaseRig) -> None:
    table = rig.table(properties="'delta.enableChangeDataFeed' = 'true', 'owner.tag' = 'x'")
    stale = lease(rig.spark, table, "stale")
    stale.acquire()
    with stale.fenced("overwrite") as own:
        _frame(rig.spark, 50, 2).write.format("delta").mode("overwrite").options(
            **own.options
        ).saveAsTable(table)
    assert _rows(rig.spark, table) == [(50, 0), (51, 0)]
    properties = dict(
        rig.spark.sql(f"DESCRIBE DETAIL {table}").first()["properties"]  # type: ignore[index]
    )
    assert properties.get("delta.enableChangeDataFeed") == "true"
    assert properties.get("owner.tag") == "x"

    lease(rig.spark, table, "new", wall=far_future_wall).acquire()
    before = latest_version(rig.spark, table)
    with pytest.raises(DataFlowError) as caught:
        with stale.fenced("overwrite", data_committed=True) as write:
            _frame(rig.spark, 60).write.format("delta").mode("overwrite").options(
                **write.options
            ).saveAsTable(table)

    assert caught.value.code == LoadErrors.TARGET_LEASE_LOST.code
    assert caught.value.context["step"] == "overwrite"
    assert caught.value.context["data_committed"] is True
    assert latest_version(rig.spark, table) == before
    assert _rows(rig.spark, table) == [(50, 0), (51, 0)]


@pytest.mark.parametrize("mode", ["append", "overwrite"])
def test_a_heartbeat_does_not_abort_an_in_flight_append_or_overwrite(
    rig: LeaseRig, mode: str
) -> None:
    table = rig.table()
    holder = lease(rig.spark, table, "holder")
    holder.acquire()
    gate, source = _gated_source(rig, f"hb-{mode}-gate", 500)

    def write() -> int | None:
        with holder.fenced(mode) as fenced:
            source.write.format("delta").mode(mode).options(**fenced.options).saveAsTable(table)
        return fenced.version

    running = Background(write)
    gate.wait_started()
    assert holder.renew() is True
    heartbeat_version = latest_version(rig.spark, table)
    gate.open()
    running.join()

    assert running.error is None, running.error
    assert running.result is not None and running.result > heartbeat_version
    assert (503, 50300) in _rows(rig.spark, table)
    assert holder.held


# ---------------------------------------------------- mapping, release, break


def test_any_commit_conflict_after_a_takeover_is_target_lease_lost(rig: LeaseRig) -> None:
    table = rig.table()
    stale = lease(rig.spark, table, "stale")
    stale.acquire()
    write = stale.fenced_write("merge", data_committed=True)
    lease(rig.spark, table, "new", wall=far_future_wall).acquire()
    # Delta checks added and deleted files before txn ids, so a stale MERGE can
    # fail with ConcurrentAppendException first.
    conflict = RuntimeError("io.delta.exceptions.ConcurrentAppendException: files were added")

    with pytest.raises(DataFlowError) as caught:
        stale.commit_failed(write, conflict)

    assert caught.value.code == LoadErrors.TARGET_LEASE_LOST.code
    assert caught.value.__cause__ is conflict
    assert caught.value.context["new_epoch"] == 2
    assert caught.value.context["data_committed"] is True

    # A conflict while this run still holds the lease is re-raised unchanged.
    holder = lease(rig.spark, rig.table("other"), "holder")
    holder.acquire()
    with pytest.raises(RuntimeError) as unchanged:
        holder.commit_failed(holder.fenced_write("merge"), conflict)
    assert unchanged.value is conflict
    assert holder.held


@pytest.mark.parametrize("on_driver", [True, False])
def test_release_waits_for_a_heartbeat_in_flight(
    rig: LeaseRig, monkeypatch: pytest.MonkeyPatch, on_driver: bool
) -> None:
    table = rig.table()
    holder = lease(rig.spark, table, "holder")
    holder.acquire()
    holder._renews_on_driver = on_driver
    real_commit, real_renewal = lease_module.commit_empty, lease_module.renew_on_driver
    in_heartbeat, resume = threading.Event(), threading.Event()

    def commit(*args: Any, **kwargs: Any) -> int | None:
        if kwargs["app_id"] == HEARTBEAT_APP_ID:
            in_heartbeat.set()
            assert resume.wait(300)
        return real_commit(*args, **kwargs)

    def renewal(*args: Any, **kwargs: Any) -> Any:
        in_heartbeat.set()
        assert resume.wait(300)
        return real_renewal(*args, **kwargs)

    monkeypatch.setattr(lease_module, "commit_empty", commit)
    monkeypatch.setattr(lease_module, "renew_on_driver", renewal)
    beat = Background(holder.renew)
    assert in_heartbeat.wait(300)
    release = Background(lambda: holder.release())
    release.thread.join(3)
    assert release.thread.is_alive()  # waiting for the heartbeat
    resume.set()
    beat.join()
    release.join()

    assert beat.error is None and release.error is None
    assert beat.result is True and release.result is True
    ops = [record_of(a)["op"] for _, a in sorted(lease_commits(rig.spark, table).items())]
    assert ops == ["acquire", "renew", "release"]  # no renew after the release
    assert holder.renew() is False  # released: no heartbeat any more
    assert read_lease_state(rig.spark, table, 50).is_free


def test_break_searches_upward_over_a_forgotten_lease_token(rig: LeaseRig) -> None:
    table = rig.table()
    assert (
        commit_empty(rig.spark, table, app_id=LEASE_APP_ID, token=lease_token(5), user_metadata="x")
        is not None
    )
    assert break_target_lease(rig.spark, table, "records were cleaned up") == 8
    nxt = lease(rig.spark, table, "next")
    nxt.acquire()
    assert nxt.epoch == 9


def test_skip_counts_restart_after_a_live_holder_is_seen(
    rig: LeaseRig, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Skipped proposals that a live holder explains do not add up across holders.
    table = rig.table()
    clock = FakeClock()
    waiter = lease(rig.spark, table, "waiter", clock=clock, sleep=clock.sleep)
    live = LeaseRecord(op="acquire", epoch=1, version=1, committed_at=0.0, run_id="holder")
    free = LeaseRecord(op="release", epoch=1, version=2, committed_at=0.0, run_id="holder")
    script = iter(["free"] * 4 + ["live"] + ["free"] * 4 + ["live"] + ["free"])
    proposals: list[str] = []

    def read_state() -> LeaseState:
        record = live if next(script) == "live" else free
        return LeaseState(1, record, True, True, 2)

    def propose(state: LeaseState, t0: float, takeover: Any) -> str:
        proposals.append("p")
        if len(proposals) == 9:
            waiter.epoch = 2
            return "held"
        return "skipped"

    monkeypatch.setattr(waiter, "read_state", read_state)
    monkeypatch.setattr(waiter, "_propose", propose)
    waiter.acquire(deadline=clock.now + 1000)
    assert len(proposals) == 9 and waiter.epoch == 2
