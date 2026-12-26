"""Restores next to runs, next to each other, after a lost lease and after a dead driver."""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import threading
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from hf_qa_helpers import World
from hf_qa_restore_support import RestoreProject, change_source

from handuflow import DataFlowError, RestoreError, RestoreErrors, RunStage, break_target_lease
from handuflow.data_flow_manager.lease import TargetLease
from handuflow.data_flow_manager.load_manager import LoadManager
from handuflow.platform.configurator.dataclasses.load_lease import LoadLeaseConfiguration
from handuflow.restore import manager, table_state

Make = Callable[..., RestoreProject]
LEASE_HELD = "HF-LOAD-023"
SOURCES = Path(__file__).resolve().parents[3] / "src"
_WAIT = 240


class _Background:
    """A call in a thread of its own, and what came out of it."""

    def __init__(self, call: Callable[[], Any]) -> None:
        self.result: Any = None
        self.error: BaseException | None = None
        self._call = call
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def _run(self) -> None:
        try:
            self.result = self._call()
        except BaseException as error:  # noqa: BLE001 - asserted by the test
            self.error = error

    @property
    def running(self) -> bool:
        return self._thread.is_alive()

    def join(self) -> _Background:
        self._thread.join(_WAIT)
        assert not self.running, "the call did not come back"
        return self


def _prepared(world: World, make: Make, **options: Any) -> tuple[RestoreProject, str, Any]:
    world.create_source("id INT, x STRING", [(1, "a"), (2, "b")])
    p = make(**options)
    p.feed("a", "INCREMENTAL_CDC")
    p.feed("b", "SCD_TYPE_2")
    point = p.loaded()
    first = p.tables()
    change_source(world)
    return p, point, first


def test_a_restore_is_refused_while_a_run_loads(
    world: World, project: Make, monkeypatch: pytest.MonkeyPatch
) -> None:
    p, point, _ = _prepared(world, project)
    reached, proceed = threading.Event(), threading.Event()
    dispatch = LoadManager.dispatch_load

    def paused(self: LoadManager) -> Any:
        reached.set()
        assert proceed.wait(_WAIT)
        return dispatch(self)

    monkeypatch.setattr(LoadManager, "dispatch_load", paused)
    flow = p.flow
    run = _Background(flow.run)
    assert reached.wait(_WAIT)
    before = p.tables()
    try:
        for call in (lambda: p.flow.restore(point), lambda: p.flow.restore(point)):
            with pytest.raises(DataFlowError) as caught:
                call()
            assert caught.value.code == LEASE_HELD
        assert p.tables() == before and p.flow.restore_history() == []
    finally:
        proceed.set()
    assert run.join().error is None and run.result.success
    assert p.rows("a") == p.rows("b") == [(1, "changed"), (9, "new")]


@pytest.mark.parametrize("wait", [0, 200])
def test_a_run_and_a_second_restore_while_a_restore_works(
    world: World, project: Make, monkeypatch: pytest.MonkeyPatch, wait: int
) -> None:
    """Without waiting they are refused. A run that waits for the leases then sees the hold."""

    lease = {"wait_seconds": str(wait), "poll_seconds": "1"}
    p, point, first = _prepared(world, project, settings={"LOAD_LEASE": lease})
    p.loaded()
    reached, proceed = threading.Event(), threading.Event()
    real = table_state.restore_table

    def paused(*args: Any) -> Any:
        reached.set()
        assert proceed.wait(_WAIT)
        return real(*args)

    monkeypatch.setattr(manager, "restore_table", paused)
    flow = p.flow
    restore = _Background(lambda: flow.restore(point))
    assert reached.wait(_WAIT)
    try:
        if wait:
            other = p.flow
            run = _Background(other.run)
            run._thread.join(15)
            assert run.running, (run.result, run.error)
        else:
            refused = p.flow.run()
            assert (refused.stage, refused.error_code) == (RunStage.LOAD_LEASE, LEASE_HELD)
            for call in (lambda: p.flow.restore(point), p.flow.undo_restore):
                with pytest.raises(DataFlowError) as caught:
                    call()
                assert caught.value.code == LEASE_HELD
    finally:
        proceed.set()
    assert restore.join().error is None and restore.result.status == "COMPLETED"
    if wait:
        assert run.join().error is None
        assert (run.result.success, run.result.stage) == (False, RunStage.RESTORE_HOLD)
    assert p.tables() == first
    assert [e.event for e in p.flow.restore_history()] == ["STARTED", "COMPLETED"]


def test_a_restore_that_loses_a_lease_stops_and_can_be_finished(
    world: World, project: Make, monkeypatch: pytest.MonkeyPatch
) -> None:
    p, point, first = _prepared(world, project)
    p.loaded()
    second = p.tables()
    real = table_state.restore_table

    def robbed(lease: Any, target: str, *args: Any) -> Any:
        if target.endswith("`b`") and not broken:
            broken.append(break_target_lease(world.spark, target, "test"))
        return real(lease, target, *args)

    broken: list[int] = []
    with monkeypatch.context() as patch:
        patch.setattr(manager, "restore_table", robbed)
        patch.setattr(manager, "_PARALLEL", 1)
        with pytest.raises(RestoreError) as caught:
            p.flow.restore(point)
    # b was never changed, so putting a back is all the rollback needs.
    assert caught.value.error is RestoreErrors.RESTORE_ROLLED_BACK
    assert "HF-LOAD-024" in caught.value.context["problems"][0]
    assert p.tables() == second
    assert p.flow.restore(point).status == "COMPLETED"
    assert p.tables() == first


def test_a_restore_that_loses_the_lease_of_its_history_writes_nothing_more(
    world: World, project: Make, monkeypatch: pytest.MonkeyPatch
) -> None:
    p, point, first = _prepared(world, project)
    p.loaded()
    real = table_state.restore_table

    def robbed(*args: Any) -> Any:
        done = real(*args)
        if not broken:
            history = f"{world.staging_db}.t_system_restore_history"
            broken.append(break_target_lease(world.spark, history, "test"))
        return done

    broken: list[int] = []
    with monkeypatch.context() as patch:
        patch.setattr(manager, "restore_table", robbed)
        with pytest.raises(DataFlowError) as caught:
            p.flow.restore(point)
    assert caught.value.code == "HF-LOAD-024"
    assert [e.event for e in p.flow.restore_history()] == ["STARTED"]
    assert p.flow.run().stage is RunStage.RESTORE_HOLD
    assert p.flow.restore(point).status == "COMPLETED"
    assert p.tables() == first


def _child(root: Path, phase: str, expected: int) -> dict[str, Any]:
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join([str(SOURCES), env.get("PYTHONPATH", "")])
    log_path = root / f"{phase}.log"
    with open(log_path, "w", encoding="utf-8") as log:
        child = Path(__file__).with_name("hf_qa_restore_child.py")
        process = subprocess.Popen(
            [sys.executable, str(child), str(root), phase],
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
            try:  # the JVM of the child shares its process group
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
    tail = log_path.read_text(encoding="utf-8", errors="replace")[-4000:]
    assert code == expected, f"phase {phase} exited {code}, expected {expected}:\n{tail}"
    return json.loads((root / f"{phase}.json").read_text(encoding="utf-8"))


def test_a_driver_that_dies_between_two_tables(tmp_path: Path) -> None:
    died = _child(tmp_path, "die", 17)
    first, second = died["first"], died["second"]
    mixed = {"a": first["a"], "b": second["b"]}
    assert died["at_death"] == mixed and first["b"] != second["b"]
    finished = _child(tmp_path, "finish", 0)
    assert finished["found"] == mixed
    success, stage, reason = finished["run"]
    assert (success, stage) == (False, str(RunStage.RESTORE_HOLD)), finished["run"]
    assert "did not finish" in reason and finished["after_run"] == mixed
    assert (finished["restore"], finished["restored"]) == ("COMPLETED", first)
    assert (finished["undo"], finished["undone"]) == ("UNDONE", second)
    assert finished["events"] == ["STARTED", "STARTED", "COMPLETED", "UNDO_STARTED", "UNDONE"]
    assert finished["rows"] == {name: [[1, "changed"], [9, "new"]] for name in ("a", "b")}


@pytest.mark.parametrize("call", ["undo", "release"])
def test_a_call_that_waited_for_another_restore_changes_nothing(
    world: World, project: Make, monkeypatch: pytest.MonkeyPatch, call: str
) -> None:
    """It was meant for the restore before, and has no lease on the tables of the new one."""

    lease = {"wait_seconds": "200", "poll_seconds": "1"}
    world.create_source("id INT, x STRING", [(1, "a"), (2, "b")])
    p = project(settings={"LOAD_LEASE": lease})
    p.feed("a", "INCREMENTAL_CDC")
    small = p.loaded()
    p.feed("b", "INCREMENTAL_CDC")
    change_source(world)
    large = p.loaded()
    second = p.tables()
    world.sql(f"INSERT INTO {world.src()} VALUES (10, 'later')")
    p.loaded()
    p.flow.restore(small)

    reached, proceed = threading.Event(), threading.Event()
    look = manager.RestoreManager._look

    def paused(self: Any, *args: Any) -> Any:
        if not proceed.is_set():
            reached.set()
            assert proceed.wait(_WAIT)
        return look(self, *args)

    monkeypatch.setattr(manager.RestoreManager, "_look", paused)
    flow, other = p.flow, p.flow
    restore = _Background(lambda: flow.restore(large))
    assert reached.wait(_WAIT)
    waiting = _Background(other.undo_restore if call == "undo" else other.release_restore_hold)
    waiting._thread.join(12)
    assert waiting.running, (waiting.result, waiting.error)
    proceed.set()
    assert restore.join().error is None
    assert isinstance(waiting.join().error, RestoreError)
    assert waiting.error.error is RestoreErrors.CHANGED_MEANWHILE  # type: ignore[union-attr]
    assert p.tables() == second
    held = p.flow.run()
    assert held.stage is RunStage.RESTORE_HOLD and large in (held.reason or "")
    # One undo after the other goes back restore by restore.
    assert p.flow.undo_restore().runs_held is True
    held = p.flow.run()
    assert held.stage is RunStage.RESTORE_HOLD and small in (held.reason or "")
    assert p.flow.undo_restore().runs_held is False
    assert p.rows("a") == p.rows("b") == [(1, "changed"), (9, "new"), (10, "later")]


def test_a_restore_that_waited_for_a_renewal_verifies_its_lease_again(world: World) -> None:
    """The renewal hangs until another run has taken the lease over and written the table."""

    world.sql(f"CREATE SCHEMA IF NOT EXISTS {world.target_db}")
    target = world.tgt("locked")
    world.sql(f"CREATE TABLE {target} (id INT) USING delta")
    world.sql(f"INSERT INTO {target} VALUES (1)")
    wanted = table_state.read_state(world.spark, target)
    world.sql(f"INSERT INTO {target} VALUES (2)")
    old = TargetLease(world.spark, target, LoadLeaseConfiguration(), run_id="old")
    old.acquire()
    checked = threading.Event()
    check = old.check_unfenced_step

    def checking(step: str, **options: Any) -> None:
        check(step, **options)
        checked.set()

    old.check_unfenced_step = checking  # type: ignore[method-assign]
    old._commit_lock.acquire()
    try:
        restore = _Background(lambda: table_state.restore_table(old, target, wanted, "old"))
        assert checked.wait(_WAIT)
        break_target_lease(world.spark, target, "test")
        new = TargetLease(world.spark, target, LoadLeaseConfiguration(), run_id="new")
        new.acquire()
        world.sql(f"INSERT INTO {target} VALUES (3)")
    finally:
        old._commit_lock.release()
    error = restore.join().error
    assert isinstance(error, DataFlowError) and error.code == "HF-LOAD-024"
    rows = world.spark.table(target).orderBy("id").collect()
    assert [row.id for row in rows] == [1, 2, 3]
    new.release()
