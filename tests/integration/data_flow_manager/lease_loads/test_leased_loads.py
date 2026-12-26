"""The four load types under the run's target lease (C30), on real Spark and Delta.

For each load type: a normal leased load fences its data commits (epoch mirror
in userMetadata, LoadResult lease fields); a stale holder whose lease was taken
over cannot commit (HF-LOAD-024) and leaves the target and its progress
properties unchanged; without run leases the load behaves as before.
"""

from __future__ import annotations

import threading

import pytest
from hf_lease_load_helpers import (
    LOAD_TYPES,
    LeaseLoadRig,
    is_lease_record,
    mirror_epoch,
)
from pyspark.sql import DataFrame

from handuflow.data_flow_manager.lease import MAX_SEQ, FencedWrite, break_target_lease
from handuflow.data_flow_manager.load_strategy.fencing import TargetFence
from handuflow.platform.exceptions import DataFlowError, LoadErrors

ROWS = [(1, "a"), (2, "b")]


def _current_rows(rig: LeaseLoadRig, load_type: str) -> list[tuple[object, ...]]:
    frame = rig.spark.table(rig.target)
    if load_type == "SCD_TYPE_2":
        frame = frame.where("__x_is_current")
    return sorted(tuple(row) for row in frame.select("id", "name").collect())


@pytest.mark.parametrize("load_type", LOAD_TYPES)
def test_a_leased_load_fences_its_commits(rig: LeaseLoadRig, load_type: str) -> None:
    rig.create_source(ROWS)

    first = rig.leased_load(load_type, "run-1")
    assert (first.lease_epoch, first.lease_commits) == (1, 1)
    # The creating commit is the acquire: it carries the lease record.
    assert is_lease_record(rig.history(rig.target)[0]["userMetadata"])

    rig.insert([(3, "c")])
    before = rig.latest_version(rig.target)
    second = rig.leased_load(load_type, "run-2")

    assert second.success
    assert second.lease_epoch == 2
    assert second.lease_commits == 1
    assert second.lease_taken_over_from is None
    mirrored = [
        row["version"]
        for row in rig.history(rig.target)
        if row["version"] > before and mirror_epoch(row["userMetadata"]) == 2
    ]
    assert len(mirrored) == 1
    assert _current_rows(rig, load_type) == [(1, "a"), (2, "b"), (3, "c")]
    assert rig.properties(rig.target)["handuflow.sourceVersion"] == str(
        rig.latest_version(rig.source)
    )


@pytest.mark.parametrize("load_type", LOAD_TYPES)
def test_a_stale_holder_cannot_commit(rig: LeaseLoadRig, load_type: str) -> None:
    rig.create_source(ROWS)
    rig.leased_load(load_type, "run-1")
    rig.insert([(3, "c")])

    stale = rig.leases("run-2")
    # Another party takes the lease over: the holder does not know yet.
    break_target_lease(rig.spark, rig.target, "test: run-2 is presumed dead")
    rows = _current_rows(rig, load_type)
    properties = rig.properties(rig.target)
    version = rig.latest_version(rig.target)

    with pytest.raises(DataFlowError) as caught:
        rig.load(load_type, "run-2", run_leases=stale)
    stale.release_all()

    assert caught.value.code == LoadErrors.TARGET_LEASE_LOST.code
    assert _current_rows(rig, load_type) == rows
    assert rig.properties(rig.target) == properties
    # Nothing of the stale run landed on the target: no data, no progress, no release.
    assert rig.latest_version(rig.target) == version


@pytest.mark.parametrize("load_type", LOAD_TYPES)
def test_without_run_leases_the_load_is_unchanged(rig: LeaseLoadRig, load_type: str) -> None:
    rig.create_source(ROWS)
    first = rig.load(load_type, "run-1")
    rig.insert([(3, "c")])
    second = rig.load(load_type, "run-2")

    for result in (first, second):
        assert result.success
        assert result.lease_epoch is None
        assert result.lease_commits == 0
        assert result.lease_waited_seconds == 0.0
    for row in rig.history(rig.target):
        assert not is_lease_record(row["userMetadata"])
        assert mirror_epoch(row["userMetadata"]) is None
    assert _current_rows(rig, load_type) == [(1, "a"), (2, "b"), (3, "c")]
    assert rig.properties(rig.target)["handuflow.sourceVersion"] == str(
        rig.latest_version(rig.source)
    )


def test_fenced_commits_on_one_target_are_serialized(rig: LeaseLoadRig) -> None:
    """Two feeds of one wave on one target: tokens land in the order they were issued."""

    rig.spark.sql(f"CREATE DATABASE IF NOT EXISTS {rig.target_db}")
    rig.spark.sql(f"CREATE TABLE {rig.target} (id INT, name STRING) USING delta")
    leases = rig.leases("run-1")
    context = rig.context("run-1", run_leases=leases)
    errors: list[BaseException] = []

    def feed(offset: int) -> None:
        fence = TargetFence(context, rig.target)
        try:
            for index in range(3):
                frame = rig.spark.createDataFrame([(offset + index, "x")], "id INT, name STRING")

                def append(write: FencedWrite, frame: DataFrame = frame) -> None:
                    frame.write.format("delta").mode("append").options(**write.options).saveAsTable(
                        rig.target
                    )

                fence.commit("append", append)
        except BaseException as error:  # noqa: BLE001 - reported by the assertion below
            errors.append(error)

    threads = [threading.Thread(target=feed, args=(offset,)) for offset in (0, 100)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(600)
    leases.release_all()

    assert errors == []
    assert rig.spark.table(rig.target).count() == 6


def test_an_exhausted_heartbeat_sequence_marks_the_lease_lost(rig: LeaseLoadRig) -> None:
    rig.spark.sql(f"CREATE DATABASE IF NOT EXISTS {rig.target_db}")
    rig.spark.sql(f"CREATE TABLE {rig.target} (id INT, name STRING) USING delta")
    leases = rig.leases("run-1")
    lease = leases.get(rig.target)
    version = rig.latest_version(rig.target)
    lease._validity.heartbeat_seq = MAX_SEQ  # pyright: ignore[reportPrivateUsage]

    assert lease.renew() is False
    assert lease.lost
    assert "exhausted" in (lease.lost_reason or "")
    assert rig.latest_version(rig.target) == version
    with pytest.raises(DataFlowError) as caught:
        lease.check("append")
    assert caught.value.code == LoadErrors.TARGET_LEASE_LOST.code
    leases.release_all()
