"""Overlapping runs of the same project under the target lease (QA defect C30).

Contract:
- docs/load-types.md "Overlapping runs": one run at a time writes a target; a second
  run waits (``wait_seconds`` / ``feed_meta.lease_wait_seconds``) or fails at once with
  HF-LOAD-023 TARGET_LEASE_HELD, having written nothing; a run whose lease expired, was
  taken over or broken cannot commit to the target any more and ends with HF-LOAD-024
  TARGET_LEASE_LOST; a crashed holder is taken over after ``duration_seconds`` plus
  ``skew_allowance_seconds``; ``break_target_lease`` and ``lease_status`` are public.
- docs/CONFIGURATION.md "[LOAD_LEASE]": on by default, ``wait_seconds`` defaults to 0,
  ``enabled = false`` restores the behaviour without a lease.
- Design artifacts/enterprise-qa/designs/C30_LEASE_AND_C18_PINNING_DESIGN.md sections
  3, 4 and 11 (the lease records, guarantees 1-9, the regression list).

The runs are threads calling ``Orchestrator.run()`` on one SparkSession (as
test_qa_concurrency_overlap.py does). A ``Gate`` pauses run R1 right after it wrote its
staging table: it holds the lease, pinned its source version and has not committed to
the target. Expected target contents come from the source read with Delta time travel
(hf_qa_lease_support.check_target), never from handu-flow's own code; what the runs
wrote is read from the tables: rows, properties and DESCRIBE HISTORY.
"""

from __future__ import annotations

import os
import random
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any

import pytest
from hf_qa_concurrency_harness import Outcome, Source, record_evidence, run_project, wait
from hf_qa_helpers import World, assert_same_rows, close_logger, table_rows
from hf_qa_lease_support import (
    LOAD_TYPES,
    Gate,
    LeaseProject,
    assert_lease_commits_change_nothing,
    check_target,
    codes,
    delta_log_txns,
    lease_commits,
    lease_feed,
    outcome_text,
    record_calls,
    rows_of_run,
    state,
    versions_mentioning,
)

import handuflow
from handuflow.data_flow_manager.lease import RunLeases

HELD = "HF-LOAD-023"
LOST = "HF-LOAD-024"
CONCURRENT = "HF-LOAD-022"

HERE = Path(__file__).resolve().parent
QA_DIR = HERE.parent
REPO = QA_DIR.parent.parent
CHILD = HERE / "hf_qa_lease_child.py"


def _project(
    world: World,
    tmp_path: Path,
    load_type: str,
    *,
    lease: dict[str, str] | None = None,
    lease_wait_seconds: int | None = None,
) -> tuple[Source, LeaseProject, int]:
    """Source s (append-only for APPEND_LOAD), one feed s -> t, a first successful run.

    Returns the source, the project and V0, the source version the first run loaded.
    """

    source = Source(world, "s", random.Random(3030), append_only=load_type == "APPEND_LOAD").create(
        rows=6
    )
    project = LeaseProject(tmp_path / "project", staging_db=world.staging_db, lease=lease)
    project.add_feed(
        "feed.yml",
        lease_feed(
            world.source_db, world.target_db, load_type, lease_wait_seconds=lease_wait_seconds
        ),
    )
    first = run_project(world.spark, project)
    assert first.success, outcome_text(first)
    return source, project, source.version()


class _Background:
    """One run of the project in its own named thread (files not rewritten)."""

    def __init__(self, spark: Any, project: LeaseProject, name: str) -> None:
        self.outcome = Outcome()
        self.thread = threading.Thread(target=self._run, args=(spark, project), name=name)
        self.thread.daemon = True
        self.thread.start()

    def _run(self, spark: Any, project: LeaseProject) -> None:
        self.outcome = run_project(spark, project, close=False, write=False)

    def join(self, timeout: float = 600.0) -> Outcome:
        self.thread.join(timeout)
        assert not self.thread.is_alive(), f"{self.thread.name} still running after {timeout}s"
        return self.outcome


# ------------------------------------------------------------------------------ C30 reproduction


@pytest.mark.parametrize("load_type", LOAD_TYPES)
def test_a_paused_run_cannot_regress_the_target_after_a_newer_run_committed(
    load_type: str, world: World, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """QA defect C30, reproduction V1 < V2 (design section 11 items 2 and 3).

    R1 takes the lease, pins V1 and pauses before its target commit (a stalled driver).
    An operator breaks R1's lease with ``handuflow.break_target_lease``; R2 then loads V2
    and commits. When R1 resumes it must not commit anything: not its V1 data, not its
    progress (``handuflow.sourceVersion`` must stay V2) and not a release record.

    R1 must fail. Its lease was broken, so the documented error is HF-LOAD-024
    TARGET_LEASE_LOST. An incremental load re-plans when it finds the target moved; the
    design's superseded rule (section 7.6, "covers ... lease expiry") may then stop it
    with HF-LOAD-022 CONCURRENT_LOAD before it reaches a fenced commit. Both mean
    "nothing written"; anything else (success, a raw Delta error) is a defect.
    """

    spark = world.spark
    target = world.tgt("t")
    source, project, v0 = _project(world, tmp_path, load_type)
    source.mutate()
    v1 = source.version()

    gate = Gate().install(monkeypatch)
    project.write()
    r1 = _Background(spark, project, "R1")
    wait(gate.reached, "R1 to pause before its target commit")
    held = handuflow.lease_status(spark, target)
    assert held["held"] is True and held["run_id"] == gate.run_id, held

    source.mutate()
    v2 = source.version()
    broken_epoch = handuflow.break_target_lease(spark, target, "QA: R1 stalled")
    assert broken_epoch > held["epoch"], (broken_epoch, held)
    r2 = run_project(spark, project, close=False, write=False)
    assert r2.success, outcome_text(r2)
    check_target(spark, load_type, source.table, target, [v0, v2], label="after R2")
    after_r2 = state(spark, target)

    gate.proceed.set()
    r1_outcome = r1.join()
    close_logger(project.system_name)
    monkeypatch.undo()

    record_evidence(
        "lease_c30_reproduction",
        {
            "load_type": load_type,
            "v": [v0, v1, v2],
            "r1": outcome_text(r1_outcome),
            "r1_codes": sorted(codes(r1_outcome)),
            "lease_records": [(c.version, c.lease) for c in lease_commits(spark, target)],
        },
    )
    assert not r1_outcome.success, f"R1 reported success after its lease was broken: {r1_outcome}"
    assert codes(r1_outcome) & {LOST, CONCURRENT}, outcome_text(r1_outcome)
    assert state(spark, target) == after_r2, "R1 committed to the target after losing its lease"
    check_target(spark, load_type, source.table, target, [v0, v2], label="after R1 resumed")
    assert not rows_of_run(table_rows(spark, target), gate.run_id)
    breaks = [c.version for c in lease_commits(spark, target) if c.record["op"] == "break"]
    assert len(breaks) == 1, breaks
    stale = [v for v in versions_mentioning(spark, target, str(gate.run_id)) if v > breaks[0]]
    assert not stale, f"commits of R1 after the break at version {breaks[0]}: {stale}"
    assert_lease_commits_change_nothing(spark, target)


# ------------------------------------------------------------------------------ refusal


@pytest.mark.parametrize("load_type", ["APPEND_LOAD", "FULL_LOAD"])
def test_a_second_run_with_the_default_wait_fails_fast_and_changes_nothing(
    load_type: str, world: World, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """No [LOAD_LEASE] section: the lease is on and wait_seconds is 0 (approved
    defaults). While R1 holds the lease, R2 fails at once with HF-LOAD-023 naming R1's
    run as the holder, and changes nothing on the target (rows, history, properties).
    R1 then finishes normally; its lease records are change-free commits; afterwards
    ``lease_status`` shows the lease released.
    """

    spark = world.spark
    target = world.tgt("t")
    source, project, v0 = _project(world, tmp_path, load_type)
    gate = Gate().install(monkeypatch)
    source.mutate()
    v1 = source.version()
    project.write()
    r1 = _Background(spark, project, "R1")
    wait(gate.reached, "R1 to pause before its target commit")

    status = handuflow.lease_status(spark, target)
    assert status["exists"] is True and status["held"] is True, status
    assert status["run_id"] == gate.run_id and status["op"] in ("acquire", "renew"), status
    assert "feed" in status["feeds"] and status["epoch"] >= 1, status
    assert status["expires_in_seconds"] is not None and status["expires_in_seconds"] > 0, status

    source.mutate()
    before = state(spark, target)
    started = time.monotonic()
    r2 = run_project(spark, project, close=False, write=False)
    r2_seconds = time.monotonic() - started
    assert not r2.success, outcome_text(r2)
    assert HELD in codes(r2), outcome_text(r2)
    assert gate.run_id is not None and gate.run_id in outcome_text(r2), outcome_text(r2)
    assert state(spark, target) == before, "the refused run changed the target"

    gate.proceed.set()
    r1_outcome = r1.join()
    close_logger(project.system_name)
    monkeypatch.undo()
    record_evidence(
        "lease_refusal",
        {"load_type": load_type, "r2": outcome_text(r2), "r2_seconds": r2_seconds},
    )
    assert r1_outcome.success, outcome_text(r1_outcome)
    check_target(spark, load_type, source.table, target, [v0, v1], label="after R1")
    released = handuflow.lease_status(spark, target)
    assert released["held"] is False and released["op"] == "release", released
    assert released["run_id"] == gate.run_id and released["epoch"] == status["epoch"], released
    assert_lease_commits_change_nothing(spark, target)
    ops = [(c.record["op"], c.record["epoch"]) for c in lease_commits(spark, target)]
    acquires = [epoch for op, epoch in ops if op == "acquire"]
    assert acquires == sorted(set(acquires)), f"one acquire per epoch, increasing: {ops}"


@pytest.mark.parametrize("load_type", ["APPEND_LOAD", "SCD_TYPE_2"])
def test_a_second_run_that_may_wait_loads_after_the_first_released(
    load_type: str, world: World, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``feed_meta.lease_wait_seconds`` lets a run wait for a held lease (the run uses
    the largest value of its feeds, config.ini's wait_seconds is 0 here). R2 starts
    while R1 holds the lease, waits, and loads only after R1 committed V1 and released:
    the target then holds the loads of V0, V1 and V2 in that order, progress is V2.
    """

    spark = world.spark
    target = world.tgt("t")
    source, project, v0 = _project(
        world,
        tmp_path,
        load_type,
        lease={"wait_seconds": "0", "poll_seconds": "1"},
        lease_wait_seconds=300,
    )
    gate = Gate().install(monkeypatch)
    acquiring = record_calls(monkeypatch, RunLeases, "acquire_all")
    source.mutate()
    v1 = source.version()
    project.write()
    r1 = _Background(spark, project, "R1")
    wait(gate.reached, "R1 to pause before its target commit")
    source.mutate()
    v2 = source.version()
    before = state(spark, target)

    r2 = _Background(spark, project, "R2")
    deadline = time.monotonic() + 180
    while "R2" not in acquiring() and time.monotonic() < deadline and r2.thread.is_alive():
        time.sleep(0.5)
    time.sleep(5)  # several polls of the held lease
    assert r2.thread.is_alive(), f"R2 did not wait for the lease: {outcome_text(r2.outcome)}"
    assert state(spark, target) == before, "the waiting run changed the target"

    gate.proceed.set()
    r1_outcome = r1.join()
    r2_outcome = r2.join()
    close_logger(project.system_name)
    monkeypatch.undo()
    assert r1_outcome.success, outcome_text(r1_outcome)
    assert r2_outcome.success, outcome_text(r2_outcome)
    check_target(spark, load_type, source.table, target, [v0, v1, v2], label="after R1, R2")
    ops = [c.record["op"] for c in lease_commits(spark, target)]
    assert ops.count("release") >= 3, ops  # first run, R1, R2
    assert_lease_commits_change_nothing(spark, target)


# ------------------------------------------------------------------------------ takeover


def _child(root: Path, phase: str, expected_code: int) -> dict[str, Any]:
    import json

    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join(
        [str(REPO / "src"), str(QA_DIR), str(HERE), env.get("PYTHONPATH", "")]
    )
    log_path = root / f"{phase}.log"
    with open(log_path, "w", encoding="utf-8") as log:
        process = subprocess.Popen(
            [sys.executable, str(CHILD), str(root), phase],
            cwd=root,
            env=env,
            stdout=log,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        try:
            code = process.wait(timeout=600)
        finally:
            if process.poll() is None:
                process.kill()
                process.wait()
            try:  # the JVM and Python workers of the child share its process group
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
    tail = log_path.read_text(encoding="utf-8", errors="replace")[-4000:]
    assert code == expected_code, f"phase {phase} exited {code}, expected {expected_code}:\n{tail}"
    return json.loads((root / f"{phase}.json").read_text(encoding="utf-8"))


def test_a_crashed_holder_is_taken_over_after_its_lease_expired(tmp_path: Path) -> None:
    """Design 3.6 and guarantee 5: a crashed holder is taken over automatically after
    duration + skew allowance. Short lease in config.ini: duration_seconds = 60,
    skew_allowance_seconds = 0.

    Child process "hold": a first APPEND_LOAD run loads V0; the source gains rows (V1);
    a second run takes the lease, writes staging and its driver is killed (SIGKILL of
    the JVM) before the target commit. Child process "takeover" (a new driver): a run
    while the dead holder's lease is still valid is refused with HF-LOAD-023 and writes
    nothing; once the lease expired, a run takes it over (its acquire record names the
    dead run in ``taken_over_from``), loads V1 exactly once, and records progress V1.
    """

    root = tmp_path / "lease"
    root.mkdir()
    held = _child(root, "hold", 17)
    seen = _child(root, "takeover", 0)
    dead = held["dead_run_id"]
    assert held["status_at_death"]["held"] is True, held["status_at_death"]
    assert held["status_at_death"]["run_id"] == dead, held["status_at_death"]

    early = seen["early"]
    if early["attempted"]:
        assert not early["success"], early
        assert HELD in early["codes"], early
        assert early["target_before"] == early["target_after"], "the refused run wrote"
    assert seen["takeover"]["success"], seen["takeover"]
    takeovers = [r for r in seen["lease_records"] if r.get("taken_over_from") == dead]
    assert len(takeovers) == 1 and takeovers[0]["op"] == "acquire", seen["lease_records"]
    assert takeovers[0]["epoch"] > held["status_at_death"]["epoch"], takeovers
    assert_same_rows(seen["source_v1"], seen["target_rows"], ["id", "name", "amount"])
    assert seen["source_version_property"] == str(held["v1"]), seen
    assert not [r for r in seen["target_rows"] if r.get("__x_run_id") == dead]
    record_evidence("lease_takeover", {"held": held["status_at_death"], "seen": seen})


# ------------------------------------------------------------------------------ opt-out


def test_with_the_lease_disabled_runs_overlap_as_before_and_write_no_lease_records(
    world: World, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """[LOAD_LEASE] enabled = false: the documented opt-out restores the behaviour
    without a lease. A second run is not refused while the first one is busy, no lease
    record is ever written to the target, ``lease_status`` sees no lease (epoch 0), and
    APPEND_LOAD still tags its append with the round-1 idempotent transaction
    ``handuflow:APPEND_LOAD:<target id>`` whose version is the loaded source version.

    The outcome of the paused run is recorded but not asserted: without the lease,
    overlapping runs are not fenced (docs/load-types.md "Overlapping runs").
    """

    spark = world.spark
    target = world.tgt("t")
    source, project, _ = _project(world, tmp_path, "APPEND_LOAD", lease={"enabled": "false"})
    gate = Gate().install(monkeypatch)
    source.insert(4)
    project.write()
    r1 = _Background(spark, project, "R1")
    wait(gate.reached, "R1 to pause before its target commit")
    source.insert(3)
    v2 = source.version()
    r2 = run_project(spark, project, close=False, write=False)
    gate.proceed.set()
    r1_outcome = r1.join()
    close_logger(project.system_name)
    monkeypatch.undo()
    record_evidence("lease_disabled", {"r1": outcome_text(r1_outcome), "r2": outcome_text(r2)})

    assert r2.success, outcome_text(r2)
    assert HELD not in codes(r2) and HELD not in codes(r1_outcome)
    assert lease_commits(spark, target) == []
    status = handuflow.lease_status(spark, target)
    assert status["exists"] is True and status["held"] is False, status
    assert status.get("epoch", 0) == 0 and status.get("op") is None, status
    txns = delta_log_txns(spark, target)
    assert not [t for t in txns if t[1].startswith("handuflow:lease")], txns
    appends = [version for _, app, version in txns if app.startswith("handuflow:APPEND_LOAD:")]
    assert v2 in appends, f"no round-1 APPEND_LOAD transaction at source version {v2}: {txns}"
