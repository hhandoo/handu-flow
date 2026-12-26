"""Heartbeat thread, run-scoped leases, release on every path, break and status."""

from __future__ import annotations

import logging
import time
from dataclasses import replace

import pytest
from conftest import LeaseRig
from hf_lease_helpers import SETTINGS, latest_version, lease, lease_commits, record_of

from handuflow.data_flow_manager.lease import (
    MAX_HEARTBEAT_FAILURES,
    LeaseHeartbeat,
    RunLeases,
    break_target_lease,
    lease_status,
    read_lease_state,
    table_lease_key,
)
from handuflow.platform.exceptions import DataFlowError, LoadErrors


def test_the_heartbeat_thread_renews_off_the_critical_path_and_stops(rig: LeaseRig) -> None:
    table = rig.table()
    holder = lease(rig.spark, table, "holder")
    holder.acquire()
    first_validity = holder.valid_until
    heartbeat = LeaseHeartbeat([holder], interval_seconds=0.5).start()
    deadline = time.monotonic() + 300
    while len(lease_commits(rig.spark, table)) < 3 and time.monotonic() < deadline:
        time.sleep(0.5)
    heartbeat.stop()

    assert not heartbeat.running
    renewals = [
        record_of(actions)
        for actions in lease_commits(rig.spark, table).values()
        if record_of(actions)["op"] == "renew"
    ]
    assert len(renewals) >= 2
    assert holder.valid_until > first_validity
    assert holder.held
    count = len(lease_commits(rig.spark, table))
    time.sleep(1.5)
    assert len(lease_commits(rig.spark, table)) == count  # stopped: no more renewals


def test_heartbeat_failures_are_counted_and_three_in_a_row_lose_the_lease(
    rig: LeaseRig, caplog: pytest.LogCaptureFixture
) -> None:
    table = rig.table()
    holder = lease(rig.spark, table, "holder")
    holder.acquire()
    rig.spark.sql(f"DROP TABLE {table}")  # every heartbeat now fails

    with caplog.at_level(logging.WARNING, logger="handuflow.lease"):
        for attempt in range(1, MAX_HEARTBEAT_FAILURES + 1):
            assert holder.renew() is False
            assert holder.heartbeat_failures == attempt
    assert holder.lost
    assert "heartbeats in a row failed" in (holder.lost_reason or "")
    assert sum("Heartbeat" in message for message in caplog.messages) == MAX_HEARTBEAT_FAILURES
    with pytest.raises(DataFlowError) as caught:
        holder.check("append")
    assert caught.value.code == LoadErrors.TARGET_LEASE_LOST.code
    assert holder.release() is False  # a lost lease writes no release


def test_a_stale_heartbeat_marks_the_lease_lost(rig: LeaseRig) -> None:
    table = rig.table()
    stale = lease(rig.spark, table, "stale")
    stale.acquire()
    taker = lease(rig.spark, table, "taker", wall=lambda: time.time() + 10_000_000)
    taker.acquire()
    assert stale.renew() is False
    assert stale.lost and "epoch 2" in (stale.lost_reason or "")
    assert taker.renew() is True


def test_run_leases_acquire_sorted_and_release_in_reverse(rig: LeaseRig) -> None:
    second = rig.table("b_target")
    first = rig.table("a_target")
    alias = f"`{rig.database}`.`A_TARGET`"  # the same table as `first`
    leases = RunLeases(
        rig.spark,
        [second, first, alias],
        SETTINGS,
        run_id="run",
        feeds_by_target={first: ["feed_a"], second: ["feed_b"], alias: ["feed_c", "feed_a"]},
    )

    with leases:
        assert [lease.table_identifier for lease in leases] == [first, second]
        assert all(lease.held for lease in leases)
        assert leases.get(alias) is leases.get(first)
        assert read_lease_state(rig.spark, first, 50).record.feeds == ("feed_a", "feed_c")  # type: ignore[union-attr]

    releases = {table: max(lease_commits(rig.spark, table)) for table in (first, second)}
    assert all(
        record_of(lease_commits(rig.spark, t)[v])["op"] == "release" for t, v in releases.items()
    )
    release_times = {
        table: rig.spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").first()["timestamp"]
        for table in (first, second)
    }
    assert release_times[second] <= release_times[first]  # reverse order
    assert table_lease_key(rig.spark, alias) == table_lease_key(rig.spark, first)


def test_a_partial_run_acquire_releases_what_it_took(rig: LeaseRig) -> None:
    free = rig.table("a_free")
    held = rig.table("b_held")
    lease(rig.spark, held, "other").acquire()

    with pytest.raises(DataFlowError) as caught:
        RunLeases(rig.spark, [held, free], SETTINGS, run_id="run").acquire_all()

    assert caught.value.code == LoadErrors.TARGET_LEASE_HELD.code
    assert read_lease_state(rig.spark, free, 50).is_free  # taken, then released
    newest = read_lease_state(rig.spark, held, 50).record
    assert newest is not None and newest.run_id == "other"


def test_a_failed_release_is_a_note_on_the_original_error(rig: LeaseRig) -> None:
    table = rig.table()

    class Boom(Exception):
        pass

    with pytest.raises(Boom) as caught:
        with RunLeases(rig.spark, [table], SETTINGS, run_id="run"):
            rig.spark.sql(f"DROP TABLE {table}")  # the release cannot be written
            raise Boom("original")

    assert str(caught.value) == "original"
    notes = getattr(caught.value, "__notes__", [])
    assert any("Release of the lease" in note for note in notes)


def test_release_happens_on_keyboard_interrupt(rig: LeaseRig) -> None:
    table = rig.table()
    with pytest.raises(KeyboardInterrupt):
        with RunLeases(rig.spark, [table], SETTINGS, run_id="run"):
            raise KeyboardInterrupt
    assert read_lease_state(rig.spark, table, 50).is_free


def test_missing_targets_are_deferred_by_run_leases(rig: LeaseRig) -> None:
    existing = rig.table()
    missing = f"{rig.database}.not_yet"
    with RunLeases(rig.spark, [missing, existing], SETTINGS, run_id="run") as leases:
        assert leases.get(missing).deferred
        assert leases.get(existing).held


def test_break_fences_a_live_holder_and_status_reports_it(rig: LeaseRig) -> None:
    table = rig.table()
    holder = lease(rig.spark, table, "holder", replace(SETTINGS, duration_seconds=900))
    holder.acquire()

    status = lease_status(rig.spark, table)
    assert status["exists"] and status["held"]
    assert (status["run_id"], status["epoch"], status["op"]) == ("holder", 1, "acquire")
    assert status["duration_seconds"] == 900
    assert 0 < status["expires_in_seconds"] <= 900

    assert break_target_lease(rig.spark, table, "holder host is gone") == 2
    version = latest_version(rig.spark, table)
    with pytest.raises(DataFlowError) as caught:
        with holder.fenced("append") as append:
            rig.spark.range(1).selectExpr("500L AS id", "0L AS v").write.format("delta").mode(
                "append"
            ).options(**append.options).saveAsTable(table)
    assert caught.value.code == LoadErrors.TARGET_LEASE_LOST.code
    assert latest_version(rig.spark, table) == version

    after = lease_status(rig.spark, table)
    assert (after["held"], after["epoch"], after["op"]) == (False, 2, "release")
    ops = [record_of(a)["op"] for _, a in sorted(lease_commits(rig.spark, table).items())]
    assert ops == ["acquire", "break", "release"]
    # The next run acquires normally after a break.
    nxt = lease(rig.spark, table, "next")
    nxt.acquire()
    assert nxt.epoch == 3


def test_status_of_a_missing_table(rig: LeaseRig) -> None:
    assert lease_status(rig.spark, f"{rig.database}.none") == {
        "target": f"{rig.database}.none",
        "exists": False,
        "held": False,
    }
    with pytest.raises(ValueError):
        break_target_lease(rig.spark, rig.table(), " ")


def test_a_heartbeat_that_fails_after_its_commit_landed_does_not_lose_the_lease(
    rig: LeaseRig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Regression: the retry must not reuse the token of a heartbeat that committed.

    (The renewal with SQL; test_lease_driver_renewal.py has the one on the driver.)
    """
    table = rig.table()
    holder = lease(rig.spark, table, "holder")
    holder.acquire()
    holder._renews_on_driver = False
    assert holder.renew() is True

    real_read_state = holder.read_state
    calls = {"n": 0}

    def read_state_failing_once():  # type: ignore[no-untyped-def]
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("transient failure after the heartbeat committed")
        return real_read_state()

    monkeypatch.setattr(holder, "read_state", read_state_failing_once)
    before = len(lease_commits(rig.spark, table))
    assert holder.renew() is False  # committed, then the read failed
    assert len(lease_commits(rig.spark, table)) == before + 1
    assert holder.heartbeat_failures == 1
    assert not holder.lost

    assert holder.renew() is True  # a fresh token: Delta does not skip it
    assert holder.heartbeat_failures == 0
    assert holder.held
    assert not holder.lost
    holder.check("append")
    assert holder.release() is True
