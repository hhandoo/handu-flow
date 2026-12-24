"""Acquiring the target lease: one winner, refusal, expiry, takeover, first create."""

from __future__ import annotations

import logging
import threading
from dataclasses import replace
from typing import Any

import pytest
from conftest import LeaseRig
from hf_lease_helpers import (
    SETTINGS,
    FakeClock,
    far_future_wall,
    latest_version,
    lease,
    lease_commits,
    log_actions,
    record_of,
    txn_tokens,
)

from handuflow.data_flow_manager import lease as lease_module
from handuflow.data_flow_manager.lease import (
    LEASE_APP_ID,
    TargetLease,
    commit_empty,
    is_create_race,
    lease_token,
    read_lease_state,
)
from handuflow.platform.exceptions import DataFlowError, LoadErrors


def _contend(
    index: int, barrier: threading.Barrier, contenders: list[TargetLease], outcomes: list[Any]
) -> None:
    barrier.wait()
    try:
        contenders[index].acquire()
        outcomes[index] = "won"
    except DataFlowError as error:
        outcomes[index] = error.code
        if error.code != LoadErrors.TARGET_LEASE_HELD.code:
            # Keep the whole story for the assertion message.
            outcomes[index] = f"{error.code}: {error.context} from {error.__cause__!r}"
    except BaseException as error:  # the assertion message shows it
        outcomes[index] = repr(error)


def test_concurrent_acquirers_have_exactly_one_winner_per_round(rig: LeaseRig) -> None:
    table = rig.table()
    threads, rounds = 4, 3
    for round_number in range(rounds):
        epoch_before = read_lease_state(rig.spark, table, 50).epoch
        barrier = threading.Barrier(threads)
        outcomes: list[Any] = [None] * threads
        contenders = [lease(rig.spark, table, f"run-{round_number}-{i}") for i in range(threads)]

        workers = [
            threading.Thread(target=_contend, args=(i, barrier, contenders, outcomes))
            for i in range(threads)
        ]
        for worker in workers:
            worker.start()
        for worker in workers:
            worker.join(600)

        epochs = [contender.epoch for contender in contenders]
        assert outcomes.count("won") == 1, (outcomes, epochs)
        assert outcomes.count(LoadErrors.TARGET_LEASE_HELD.code) == threads - 1, outcomes
        winner = contenders[outcomes.index("won")]
        assert winner.epoch == epoch_before + 1, (outcomes, epochs)
        # Independent check in _delta_log: one commit carries the new epoch's token.
        token = lease_token(epoch_before + 1)
        carrying = [
            version
            for version, actions in log_actions(rig.spark, table).items()
            if token in txn_tokens(actions)
        ]
        assert len(carrying) == 1
        assert record_of(log_actions(rig.spark, table)[carrying[0]])["run_id"] == winner.run_id
        assert winner.release() is True


def test_an_acquirer_with_a_stale_empty_history_does_not_take_a_live_lease(
    rig: LeaseRig,
) -> None:
    # The interleaving behind a two-winner race on a table without lease history:
    # B reads the (still empty) history, A acquires epoch 1, then B proposes
    # epoch 1, which Delta skips. B must not read that skip as a forgotten lease
    # and search upward to epoch 2 over A's live lease.
    table = rig.table()
    first = lease(rig.spark, table, "A")
    second = lease(rig.spark, table, "B")
    stale = second.read_state()
    assert not stale.has_lease_history and stale.whole_log
    reads: list[int] = []
    fresh_read = second.read_state

    def read_state() -> Any:
        reads.append(1)
        return stale if len(reads) == 1 else fresh_read()

    second.read_state = read_state  # type: ignore[method-assign]
    first.acquire()

    with pytest.raises(DataFlowError) as caught:
        second.acquire()

    assert caught.value.code == LoadErrors.TARGET_LEASE_HELD.code
    assert caught.value.context["holder_run_id"] == "A"
    assert second.epoch is None and first.epoch == 1
    tokens = [t for actions in log_actions(rig.spark, table).values() for t in txn_tokens(actions)]
    assert tokens == [lease_token(1)]  # nothing above A's epoch was committed


def test_a_live_lease_is_refused_with_target_lease_held(rig: LeaseRig) -> None:
    table = rig.table()
    holder = lease(rig.spark, table, "holder")
    holder.acquire()
    version = latest_version(rig.spark, table)

    with pytest.raises(DataFlowError) as caught:
        lease(rig.spark, table, "second").acquire()

    error = caught.value
    assert error.code == LoadErrors.TARGET_LEASE_HELD.code
    assert error.recoverable
    assert error.context["holder_run_id"] == "holder"
    assert error.context["epoch"] == 1
    assert error.context["acquired_at"]
    assert "break_target_lease(spark, " in error.context["break_call"]
    assert latest_version(rig.spark, table) == version  # the refused run wrote nothing


def test_waiting_polls_until_the_wait_budget_runs_out(rig: LeaseRig) -> None:
    table = rig.table()
    lease(rig.spark, table, "holder").acquire()
    clock = FakeClock()
    waiter = lease(rig.spark, table, "waiter", clock=clock, sleep=clock.sleep)

    with pytest.raises(DataFlowError) as caught:
        waiter.acquire(deadline=clock.now + 5)

    assert caught.value.code == LoadErrors.TARGET_LEASE_HELD.code
    assert len(clock.sleeps) >= 4  # poll_seconds = 1 with jitter, 5 s budget
    assert all(0 <= pause <= 1.2 for pause in clock.sleeps)


def test_expiry_by_own_observation_takes_over_a_silent_holder(
    rig: LeaseRig, caplog: pytest.LogCaptureFixture
) -> None:
    table = rig.table()
    settings = replace(SETTINGS, skew_allowance_seconds=5)
    holder = lease(rig.spark, table, "silent", settings)
    holder.acquire()
    clock = FakeClock()
    # Rule (i): the same newest record seen unchanged for duration + skew on our clock.
    taker = lease(
        rig.spark,
        table,
        "taker",
        settings,
        clock=clock,
        sleep=lambda seconds: clock.advance(200),
    )

    with caplog.at_level(logging.WARNING, logger="handuflow.lease"):
        taker.acquire(deadline=clock.now + 10_000)

    assert taker.epoch == 2
    assert taker.taken_over_from == "silent"
    assert clock.now - 1000.0 >= settings.duration_seconds + 5
    assert any("took over the lease" in message for message in caplog.messages)
    newest = read_lease_state(rig.spark, table, 50).record
    assert newest is not None and newest.taken_over_from == "silent"


def test_expiry_by_commit_timestamp_takes_over_at_once(rig: LeaseRig) -> None:
    table = rig.table()
    lease(rig.spark, table, "old").acquire()
    # Rule (ii): now_utc - commit timestamp > duration + skew.
    taker = lease(rig.spark, table, "new", wall=far_future_wall)
    taker.acquire()
    assert (taker.epoch, taker.taken_over_from) == (2, "old")


def test_a_released_lease_is_free(rig: LeaseRig) -> None:
    table = rig.table()
    first = lease(rig.spark, table, "first")
    first.acquire()
    assert first.release() is True
    second = lease(rig.spark, table, "second")
    second.acquire()
    assert (second.epoch, second.taken_over_from) == (2, None)


def test_a_target_with_set_transaction_retention_is_refused(rig: LeaseRig) -> None:
    table = rig.table(properties="'delta.setTransactionRetentionDuration' = 'interval 1 days'")
    version = latest_version(rig.spark, table)

    with pytest.raises(DataFlowError) as caught:
        lease(rig.spark, table, "run").acquire()

    assert caught.value.code == LoadErrors.TARGET_LEASE_UNSUPPORTED.code
    assert not caught.value.recoverable
    assert "delta.setTransactionRetentionDuration" in caught.value.context["reason"]
    assert latest_version(rig.spark, table) == version


def test_a_missing_target_is_deferred_and_its_first_create_is_the_acquire(rig: LeaseRig) -> None:
    table = f"{rig.database}.created"
    creator = lease(rig.spark, table, "creator")
    creator.acquire()
    assert creator.deferred and creator.epoch is None

    write = creator.fenced_create()
    write.session().range(3).selectExpr("id", "id AS v").write.format("delta").options(
        **write.options
    ).saveAsTable(table)
    assert creator.confirm(write) == 0
    assert (creator.epoch, creator.deferred) == (1, False)

    version_zero = log_actions(rig.spark, table)[0]
    assert txn_tokens(version_zero) == [lease_token(1)]
    assert record_of(version_zero)["op"] == "acquire"
    assert record_of(version_zero)["run_id"] == "creator"

    # A second creator loses the race and then finds the lease held.
    loser = lease(rig.spark, table, "loser")
    loser.deferred = True
    losing = loser.fenced_create()
    with pytest.raises(Exception) as caught:
        losing.session().range(1).selectExpr("id", "id AS v").write.format("delta").mode(
            "errorifexists"
        ).options(**losing.options).saveAsTable(table)
    assert is_create_race(caught.value)
    loser.deferred = False
    with pytest.raises(DataFlowError) as held:
        loser.acquire()
    assert held.value.code == LoadErrors.TARGET_LEASE_HELD.code

    # The creator's next fenced commit carries epoch 1.
    with creator.fenced("append") as append:
        rig.spark.range(1).selectExpr("10L AS id", "1L AS v").write.format("delta").mode(
            "append"
        ).options(**append.options).saveAsTable(table)
    assert append.version == 1


def test_a_v2_create_in_the_child_session_records_the_acquire(rig: LeaseRig) -> None:
    table = f"{rig.database}.created_v2"
    creator = lease(rig.spark, table, "creator")
    creator.acquire()
    write = creator.fenced_create()
    child = write.session()
    child.range(2).selectExpr("id", "id AS v").writeTo(table).using("delta").option(
        "txnAppId", LEASE_APP_ID
    ).option("txnVersion", str(write.token)).create()
    assert creator.confirm(write) == 0
    state = read_lease_state(rig.spark, table, 50)
    assert state.epoch == 1 and state.record is not None
    assert state.record.run_id == "creator"


def test_history_deepens_when_the_lease_record_is_outside_the_window(rig: LeaseRig) -> None:
    table = rig.table()
    holder = lease(rig.spark, table, "holder")
    holder.acquire()
    for value in range(4):  # plain commits push the record out of a 2-commit window
        rig.spark.range(1).selectExpr(f"{100 + value}L AS id", "0L AS v").write.format(
            "delta"
        ).mode("append").saveAsTable(table)

    state = read_lease_state(rig.spark, table, 2)
    assert state.record is not None and state.record.run_id == "holder"

    narrow = replace(SETTINGS, history_window=2)
    with pytest.raises(DataFlowError) as caught:
        lease(rig.spark, table, "second", narrow).acquire()
    assert caught.value.code == LoadErrors.TARGET_LEASE_HELD.code


def test_a_forgotten_lease_history_is_searched_upward(rig: LeaseRig) -> None:
    table = rig.table()
    # A lease token without any lease record (as after log cleanup removed them).
    assert (
        commit_empty(rig.spark, table, app_id=LEASE_APP_ID, token=lease_token(5), user_metadata="x")
        is not None
    )
    acquirer = lease(rig.spark, table, "run")
    acquirer.acquire()
    assert acquirer.epoch == 8  # 1, 2 and 4 were skipped by Delta, 8 committed
    assert len(lease_commits(rig.spark, table)) == 1


def test_an_acquire_that_returns_after_its_deadline_is_not_held(
    rig: LeaseRig, monkeypatch: pytest.MonkeyPatch
) -> None:
    table = rig.table()
    clock = FakeClock()
    real_commit = lease_module.commit_empty
    calls: list[int] = []

    def slow_first_commit(*args: Any, **kwargs: Any) -> int | None:
        version = real_commit(*args, **kwargs)
        calls.append(kwargs["token"])
        if len(calls) == 1:
            clock.advance(SETTINGS.duration_seconds)  # returned far too late
        return version

    monkeypatch.setattr(lease_module, "commit_empty", slow_first_commit)
    acquirer: TargetLease = lease(rig.spark, table, "slow", clock=clock, sleep=clock.sleep)
    acquirer.acquire()

    # The late epoch 1 is abandoned; this run then holds epoch 2.
    assert calls == [lease_token(1), lease_token(2)]
    assert acquirer.epoch == 2
