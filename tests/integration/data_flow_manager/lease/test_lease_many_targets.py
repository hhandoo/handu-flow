"""Leases of a run with several targets stay valid however long taking them all takes."""

from __future__ import annotations

import threading
import time
from collections.abc import Iterator
from dataclasses import replace

import pytest
from conftest import LeaseRig
from hf_lease_helpers import SETTINGS, FakeClock, far_future_wall, lease

from handuflow.data_flow_manager.lease import LeaseHeartbeat, RunLeases
from handuflow.platform.exceptions import DataFlowError, LoadErrors


def test_a_lease_taken_early_outlives_a_long_wait_for_another_target(rig: LeaseRig) -> None:
    """wait_seconds may be longer than duration_seconds: the first leases must be renewed."""

    first, second = rig.table("a_first"), rig.table("b_second")
    other = lease(rig.spark, second, "other")
    other.acquire()
    settings = replace(
        SETTINGS,
        duration_seconds=15,
        wait_seconds=120,
        poll_seconds=0.5,
        commit_margin_seconds=2,
        acquire_margin_seconds=1,
    )
    release = threading.Timer(20, other.release)
    release.start()
    leases = RunLeases(rig.spark, [first, second], settings, run_id="run")
    try:
        leases.acquire_all()
        assert leases.get(second).waited_seconds > settings.duration_seconds
        # Failed with TARGET_LEASE_LOST: "only 0.0 s of lease validity remain".
        leases.get(first).check("append")
    finally:
        release.join()
        leases.release_all()
    assert leases.heartbeat is not None and not leases.heartbeat.running


class _SlowLease:
    lock = threading.Lock()
    running = 0
    peak = 0

    def __init__(self, seconds: float) -> None:
        self.seconds = seconds
        self.renewals = 0

    def renew(self) -> bool:
        cls = type(self)
        with cls.lock:
            cls.running += 1
            cls.peak = max(cls.peak, cls.running)
        time.sleep(self.seconds)
        with cls.lock:
            cls.running -= 1
        self.renewals += 1
        return True


def test_one_pass_over_many_leases_is_not_the_sum_of_their_commits() -> None:
    """One renewal after the other took longer than a lease lasts with hundreds of targets."""

    leases = [_SlowLease(0.1) for _ in range(40)]
    heartbeat = LeaseHeartbeat(leases, interval_seconds=0.05).start()  # type: ignore[arg-type]
    time.sleep(2.0)  # one after the other a single pass takes 4 seconds
    heartbeat.stop()
    assert all(item.renewals >= 1 for item in leases)
    assert 1 < _SlowLease.peak <= 8
    assert not heartbeat.running


def test_a_renewal_that_hangs_does_not_stop_the_others() -> None:
    hanging, healthy = _SlowLease(1.5), _SlowLease(0.0)
    heartbeat = LeaseHeartbeat([hanging, healthy], interval_seconds=0.05).start()  # type: ignore[list-item]
    time.sleep(1.0)
    renewals = healthy.renewals
    heartbeat.stop()
    assert hanging.renewals <= 1
    assert renewals >= 3


BUSY = replace(SETTINGS, duration_seconds=20, commit_margin_seconds=8, acquire_margin_seconds=4)


@pytest.mark.parametrize("on_driver", [True, False])
def test_a_stage_that_fills_every_task_slot_does_not_cost_a_healthy_run_its_lease(
    rig: LeaseRig, on_driver: bool
) -> None:
    """A renewal with SQL is a Spark job: it waits behind a long stage, and the lease ran out.

    The load then failed with TARGET_LEASE_LOST, also on every retry, although no other
    run had touched the target. A renewal on the driver does not wait at all, so no other
    run can take the lease over during the stage either.
    """

    spark = rig.spark
    slots = spark.sparkContext.defaultParallelism
    leases = RunLeases(spark, [rig.table("busy")], BUSY, run_id="run").acquire_all()
    (held,) = list(leases)
    held._renews_on_driver = on_driver
    left: list[float] = []
    stop = threading.Event()

    def watch() -> None:
        while not stop.wait(0.5):
            left.append(held.valid_until - time.monotonic())

    watcher = threading.Thread(target=watch)
    watcher.start()

    def nap(rows: Iterator[int]) -> Iterator[int]:
        time.sleep(26)
        return rows

    try:
        # Every slot taken by one task for longer than the lease lasts.
        spark.sparkContext.parallelize(range(slots), slots).mapPartitions(nap).count()
        stop.set()
        watcher.join()
        if on_driver:
            assert held._renews_on_driver, "the driver-only renewal was not available"
            assert min(left) > 0, "the lease ran out during the stage"
        held.check("append")
        assert held.valid_until - time.monotonic() >= BUSY.commit_margin_seconds
    finally:
        stop.set()
        leases.release_all()


def test_a_run_that_lost_its_lease_meanwhile_is_still_refused(rig: LeaseRig) -> None:
    """Renewing at the check must not bring back a lease another run took over."""

    clock = FakeClock()
    table = rig.table("taken")
    paused = lease(rig.spark, table, "paused", clock=clock, sleep=clock.sleep)
    paused.acquire()
    clock.advance(SETTINGS.duration_seconds + 1)
    other = lease(rig.spark, table, "other", wall=far_future_wall)
    other.acquire()
    with pytest.raises(DataFlowError) as caught:
        paused.check("append")
    assert caught.value.code == LoadErrors.TARGET_LEASE_LOST.code
    assert paused.lost
    other.check("append")
    assert other.release()


def test_an_expired_lease_nobody_took_is_renewed_at_the_check(rig: LeaseRig) -> None:
    clock = FakeClock()
    held = lease(rig.spark, rig.table("late"), "run", clock=clock, sleep=clock.sleep)
    held.acquire()
    clock.advance(SETTINGS.duration_seconds + 1)
    held.check("append")
    assert held.valid_until == clock.now + SETTINGS.duration_seconds
    assert held.release()
