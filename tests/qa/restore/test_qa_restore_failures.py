"""Restores that are refused, fail half way or are interrupted: never a silent mix of states."""

from __future__ import annotations

import shutil
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from hf_qa_helpers import World
from hf_qa_restore_support import RestoreProject, change_source

from handuflow import DataFlowError, RestoreError, RestoreErrors, RunStage
from handuflow.data_flow_manager.lease import child_session
from handuflow.restore import manager, table_state

Make = Callable[..., RestoreProject]
NAMES = ("a", "b", "c")


def _changed(world: World, make: Make) -> tuple[RestoreProject, str, Any, Any]:
    """Three feeds, a restore point, and a run after it: (project, point, first, second)."""

    world.create_source("id INT, x STRING", [(1, "a"), (2, "b")])
    p = make()
    for name in NAMES:
        p.feed(name, "INCREMENTAL_CDC")
    point = p.loaded()
    first = p.tables()
    change_source(world)
    p.loaded()
    return p, point, first, p.tables()


def _refused(p: RestoreProject, point: str) -> list[str]:
    with pytest.raises(RestoreError) as caught:
        p.flow.restore(point)
    assert caught.value.error is RestoreErrors.NOT_RESTORABLE
    problems = caught.value.context["problems"]
    check = p.flow.validate_restore_point(point)
    # The refused restore took leases, which adds versions, so the texts can differ.
    assert not check.restorable
    assert [p.split(": ")[:2] for p in check.problems] == [p.split(": ")[:2] for p in problems]
    return problems


def _location(world: World, name: str) -> Path:
    detail = world.spark.sql(f"DESCRIBE DETAIL {world.tgt(name)}").first()
    assert detail is not None
    return Path(detail["location"].removeprefix("file:"))


def test_unknown_restore_points(world: World, project: Make) -> None:
    world.create_source("id INT, x STRING", [(1, "a")])
    p = project()
    p.feed("a", "FULL_LOAD")
    for call in (p.flow.restore, p.flow.validate_restore_point):
        with pytest.raises(RestoreError) as caught:
            call("HFRP-none' OR '1'='1")
        assert caught.value.error is RestoreErrors.RESTORE_POINT_NOT_FOUND
    assert p.flow.list_restore_points() == [] and p.flow.restore_history() == []
    assert p.flow.release_restore_hold() is False
    with pytest.raises(RestoreError) as caught:
        p.flow.undo_restore()
    assert caught.value.error is RestoreErrors.NOTHING_TO_UNDO
    point = p.loaded()
    # Another system in the same staging schema neither sees it nor is held by it.
    other = project()
    other.feed("o", "FULL_LOAD")
    assert other.flow.list_restore_points() == []
    with pytest.raises(RestoreError):
        other.flow.restore(point)
    world.sql(f"UPDATE {world.tgt('a')} SET x = 'z'")
    p.flow.restore(point)
    assert p.flow.run().stage is RunStage.RESTORE_HOLD
    other.loaded()


def test_every_problem_is_reported_and_nothing_is_changed(world: World, project: Make) -> None:
    p, point, _, second = _changed(world, project)
    # a: dropped and created again; b: its old files are gone; c could be restored.
    world.sql(f"DROP TABLE {world.tgt('a')}")
    world.sql(f"CREATE TABLE {world.tgt('a')} USING delta AS SELECT 1 AS id, 'other' AS x")
    for index in range(12):
        world.sql(f"INSERT INTO {world.tgt('a')} VALUES ({index}, 'y')")
    live = {Path(f).name for f in world.spark.table(world.tgt("b")).inputFiles()}
    for file in _location(world, "b").glob("*.parquet"):
        if file.name not in live:
            file.unlink()
    recreated = world.spark.table(world.tgt("a")).count()
    problems = _refused(p, point)
    assert len(problems) == 2, problems
    assert problems[0].startswith("a: ") and "dropped and created again" in problems[0]
    assert problems[1].startswith("b: ") and "VACUUM" in problems[1]
    assert "not exist" in problems[1] or "NOT_EXIST" in problems[1], problems[1]
    assert world.spark.table(world.tgt("a")).count() == recreated
    now = p.tables()
    assert (now["b"], now["c"]) == (second["b"], second["c"])
    assert [e.event for e in p.flow.restore_history()] == ["REFUSED"]
    # Runs are not on hold: this one gets as far as the table that is not its own.
    with pytest.raises(DataFlowError) as caught:
        p.flow.run()
    assert "HF-LOAD-014" in str(caught.value.__cause__)


def test_a_table_created_again_with_fewer_versions(world: World, project: Make) -> None:
    p, point, _, _ = _changed(world, project)
    world.sql(f"DROP TABLE {world.tgt('a')}")
    world.sql(f"CREATE TABLE {world.tgt('a')} USING delta AS SELECT 1 AS id, 'other' AS x")
    (problem,) = _refused(p, point)
    assert "dropped and created again" in problem


def test_a_version_that_left_the_log(world: World, project: Make) -> None:
    p, point, _, second = _changed(world, project)
    recorded = p.flow.list_restore_points()[-1].feeds[0].version
    for index in range(12):  # a checkpoint after the recorded version
        world.sql(f"ALTER TABLE {world.tgt('a')} SET TBLPROPERTIES ('n' = '{index}')")
    log = _location(world, "a") / "_delta_log"
    checkpoints = sorted(int(f.name.split(".")[0]) for f in log.glob("*.checkpoint*.parquet"))
    kept = checkpoints[-1]
    assert kept > recorded
    for file in log.glob("[0-9]*"):
        if int(file.name.split(".")[0]) < kept:
            file.unlink()
    world.sql(f"REFRESH TABLE {world.tgt('a')}")
    (problem,) = _refused(p, point)
    assert "no longer in its Delta log" in problem
    assert p.tables()["b"] == second["b"]


def test_a_dropped_table_stops_the_restore_only_while_a_feed_writes_it(
    world: World, project: Make
) -> None:
    p, point, first, _ = _changed(world, project)
    world.sql(f"DROP TABLE {world.tgt('a')}")
    (problem,) = _refused(p, point)
    assert "does not exist" in problem
    # The feed was retired together with its table: there is nothing left to restore.
    retired = p.feeds.pop("a.yml")
    (p.root / "feed_configuration" / "a.yml").unlink()
    p.feed("new", "FULL_LOAD")
    result = p.flow.restore(point)
    assert {t.feed_id: t.status for t in result.tables} == {
        "a": "SKIPPED",
        "b": "RESTORED",
        "c": "RESTORED",
    }
    assert result.feeds_not_covered == ("new",)
    assert (retired["feed_meta"]["unique_identifier"], p.rows("b")) == ("a", [(1, "a"), (2, "b")])
    assert p.flow.undo_restore().status == "UNDONE"
    assert first["b"][0] != p.rows("b")


def test_a_view_in_the_place_of_a_target(world: World, project: Make) -> None:
    p, point, _, _ = _changed(world, project)
    world.sql(f"DROP TABLE {world.tgt('a')}")
    world.sql(f"CREATE VIEW {world.tgt('a')} AS SELECT 1 AS id, 'v' AS x")
    try:
        (problem,) = _refused(p, point)
        assert "no Delta table" in problem
    finally:
        world.sql(f"DROP VIEW {world.tgt('a')}")


def _failing(monkeypatch: pytest.MonkeyPatch, fails: Callable[[str, int], BaseException | None]):
    """``restore_table`` raises what ``fails(target name, nth call)`` returns."""

    real = table_state.restore_table
    calls: list[str] = []

    def restore_table(lease: Any, target: str, wanted: Any, execution_id: str) -> Any:
        name = target.split(".")[-1].strip("`")
        calls.append(name)
        error = fails(name, len(calls))
        if error is not None:
            raise error
        return real(lease, target, wanted, execution_id)

    monkeypatch.setattr(manager, "restore_table", restore_table)
    monkeypatch.setattr(manager, "_PARALLEL", 1)
    return calls


def test_a_restore_that_fails_half_way_is_rolled_back(
    world: World, project: Make, monkeypatch: pytest.MonkeyPatch
) -> None:
    p, point, first, second = _changed(world, project)
    with monkeypatch.context() as patch:
        calls = _failing(patch, lambda name, _: OSError("no space") if name == "b" else None)
        with pytest.raises(RestoreError) as caught:
            p.flow.restore(point)
    assert caught.value.error is RestoreErrors.RESTORE_ROLLED_BACK
    assert "no space" in caught.value.context["problems"][0]
    assert calls == ["a", "b", "c", "a", "c"]
    assert p.tables() == second
    last = p.flow.restore_history()[-1]
    assert (last.event, last.runs_held) == ("ROLLED_BACK", False)
    assert p.loaded()  # runs go on
    assert p.flow.restore(point).status == "COMPLETED"
    assert p.tables() == first


@pytest.mark.parametrize("way_out", ["restore", "undo", "force"])
def test_a_rollback_that_fails_keeps_the_runs_on_hold(
    world: World, project: Make, monkeypatch: pytest.MonkeyPatch, way_out: str
) -> None:
    p, point, first, second = _changed(world, project)
    with monkeypatch.context() as patch:
        # a is restored, b fails, and nothing can be restored any more.
        _failing(patch, lambda _, call: OSError("the store is gone") if call > 1 else None)
        with pytest.raises(RestoreError) as caught:
            p.flow.restore(point)
    assert caught.value.error is RestoreErrors.RESTORE_INCOMPLETE
    assert [n.split(":")[0].split(".")[-1] for n in caught.value.context["not_rolled_back"]] == [
        "`a`"
    ]
    now = p.tables()
    assert (now["a"], now["b"], now["c"]) == (first["a"], second["b"], second["c"])
    held = p.flow.run()
    assert held.stage is RunStage.RESTORE_HOLD and "did not finish" in (held.reason or "")
    with pytest.raises(RestoreError) as caught:
        p.flow.release_restore_hold()
    assert caught.value.error is RestoreErrors.RESTORE_UNFINISHED

    if way_out == "restore":
        assert p.flow.restore(point).status == "COMPLETED"
        assert p.tables() == first
        # The state before the first attempt, not the mix it left.
        p.flow.undo_restore()
        assert p.tables() == second
    elif way_out == "undo":
        assert p.flow.undo_restore().runs_held is False
        assert p.tables() == second
    else:
        assert p.flow.release_restore_hold(force=True)
        assert p.tables() == now
        assert "forced" in (p.flow.restore_history()[-1].message or "")
    if way_out != "restore":
        p.loaded()
        assert p.rows("a") == p.rows("b") == p.rows("c") == [(1, "changed"), (9, "new")]


def test_an_interrupted_restore_holds_the_runs_and_can_be_finished(
    world: World, project: Make, monkeypatch: pytest.MonkeyPatch
) -> None:
    p, point, first, second = _changed(world, project)
    other = p.flow.list_restore_points()[0].restore_point_id
    with monkeypatch.context() as patch:
        _failing(patch, lambda name, _: KeyboardInterrupt() if name == "b" else None)
        with pytest.raises(KeyboardInterrupt):
            p.flow.restore(point)
    assert p.tables() == {"a": first["a"], "b": second["b"], "c": second["c"]}
    assert [e.event for e in p.flow.restore_history()] == ["STARTED"]
    assert p.flow.run().stage is RunStage.RESTORE_HOLD
    # Any restore point brings the tables into one state.
    assert p.flow.restore(other).status == "COMPLETED"
    assert p.tables() == second
    p.flow.undo_restore()
    assert p.tables() == second


def test_a_failed_attempt_to_finish_goes_back_to_the_first_state(
    world: World, project: Make, monkeypatch: pytest.MonkeyPatch
) -> None:
    p, point, _, second = _changed(world, project)
    with monkeypatch.context() as patch:
        _failing(patch, lambda name, _: KeyboardInterrupt() if name == "b" else None)
        with pytest.raises(KeyboardInterrupt):
            p.flow.restore(point)
    with monkeypatch.context() as patch:
        _failing(patch, lambda name, _: OSError("no") if name == "c" else None)
        with pytest.raises(RestoreError) as caught:
            p.flow.restore(point)
    assert caught.value.error is RestoreErrors.RESTORE_ROLLED_BACK
    assert p.tables() == second
    p.loaded()


def test_an_interrupted_undo_can_be_finished(
    world: World, project: Make, monkeypatch: pytest.MonkeyPatch
) -> None:
    p, point, first, second = _changed(world, project)
    p.flow.restore(point)
    with monkeypatch.context() as patch:
        _failing(patch, lambda name, _: KeyboardInterrupt() if name == "b" else None)
        with pytest.raises(KeyboardInterrupt):
            p.flow.undo_restore()
    assert p.tables() == {"a": second["a"], "b": first["b"], "c": first["c"]}
    assert p.flow.run().stage is RunStage.RESTORE_HOLD
    assert p.flow.undo_restore().runs_held is False
    assert p.tables() == second


def test_a_point_without_a_table_of_the_unfinished_restore_is_refused(
    world: World, project: Make, monkeypatch: pytest.MonkeyPatch
) -> None:
    world.create_source("id INT, x STRING", [(1, "a"), (2, "b")])
    p = project()
    p.feed("a", "INCREMENTAL_CDC")
    small = p.loaded()
    p.feed("b", "INCREMENTAL_CDC")
    large = p.loaded()
    change_source(world)
    p.loaded()
    second = p.tables()
    with monkeypatch.context() as patch:
        _failing(patch, lambda name, _: KeyboardInterrupt() if name == "b" else None)
        with pytest.raises(KeyboardInterrupt):
            p.flow.restore(large)
    with pytest.raises(RestoreError) as caught:
        p.flow.restore(small)
    assert "call undo_restore() first" in caught.value.context["problems"][0]
    assert p.flow.run().stage is RunStage.RESTORE_HOLD
    p.flow.undo_restore()
    assert p.tables() == second
    p.flow.restore(small)
    assert p.tables()["b"] == second["b"]


def test_a_restore_cannot_be_undone_after_runs_went_on(world: World, project: Make) -> None:
    p, point, _, _ = _changed(world, project)
    p.flow.restore(point)
    p.flow.release_restore_hold()
    before = p.tables()
    with pytest.raises(RestoreError) as caught:
        p.flow.undo_restore()
    assert caught.value.error is RestoreErrors.NOTHING_TO_UNDO
    assert p.tables() == before


class _Session:
    """A child session whose statements fail before or after they were carried out."""

    def __init__(self, session: Any, failures: list[str]) -> None:
        self._session, self._failures = session, failures

    def sql(self, statement: str) -> Any:
        failure = self._failures.pop(0) if self._failures else None
        if failure == "conflict":
            raise RuntimeError("[DELTA_CONCURRENT_WRITE] ConcurrentWriteException: a renewal")
        result = self._session.sql(statement)
        if failure == "answer lost":
            result.collect()
            raise ConnectionResetError("the connection was reset")
        return result


@pytest.mark.parametrize("failures", [["conflict"] * 3, ["answer lost"]])
def test_a_statement_that_fails_without_harm(
    world: World, project: Make, monkeypatch: pytest.MonkeyPatch, failures: list[str]
) -> None:
    """Delta refuses a RESTORE when any commit lands meanwhile, also a harmless one."""

    p, point, first, _ = _changed(world, project)
    left = list(failures)
    monkeypatch.setattr(
        table_state, "child_session", lambda *args: _Session(child_session(*args), left)
    )
    assert p.flow.restore(point).status == "COMPLETED"
    assert left == [] and p.tables() == first
    restores = [
        row
        for name in NAMES
        for row in world.spark.sql(f"DESCRIBE HISTORY {world.tgt(name)}").collect()
        if row["operation"] == "RESTORE"
    ]
    assert len(restores) == len(NAMES)


def test_metadata_that_cannot_be_read_does_not_let_a_run_load(world: World, project: Make) -> None:
    """Without the history a run cannot know that it is on hold."""

    p, point, first, _ = _changed(world, project)
    p.flow.restore(point)
    detail = world.spark.sql(f"DESCRIBE DETAIL {world.staging_db}.t_system_restore_history").first()
    assert detail is not None
    location = Path(detail["location"].removeprefix("file:"))
    aside = location.with_name(location.name + "_aside")
    aside.mkdir()
    for file in location.glob("*.parquet"):
        shutil.move(file, aside / file.name)
    with pytest.raises(RestoreError) as caught:
        p.flow.run()
    assert caught.value.error is RestoreErrors.METADATA_UNUSABLE and caught.value.__cause__
    assert "Whether runs are on hold cannot be told" in p.log_text()
    assert p.tables() == first


def test_a_second_restore_that_is_rolled_back_leaves_the_first_one_to_undo(
    world: World, project: Make, monkeypatch: pytest.MonkeyPatch
) -> None:
    p, point, first, second = _changed(world, project)
    newest = p.flow.list_restore_points()[0].restore_point_id
    world.sql(f"UPDATE {world.tgt('a')} SET x = 'by hand'")  # no restore point holds this
    by_hand = p.tables()
    p.flow.restore(newest)
    with monkeypatch.context() as patch:
        _failing(patch, lambda name, _: OSError("no") if name == "b" else None)
        with pytest.raises(RestoreError) as caught:
            p.flow.restore(point)
    assert caught.value.error is RestoreErrors.RESTORE_ROLLED_BACK
    assert p.tables() == second != first
    assert p.flow.run().stage is RunStage.RESTORE_HOLD
    assert p.flow.undo_restore().runs_held is False
    assert p.tables() == by_hand


def test_an_undo_that_fails_on_a_table_and_one_that_is_refused(
    world: World, project: Make, monkeypatch: pytest.MonkeyPatch
) -> None:
    p, point, first, second = _changed(world, project)
    old = {name: _parquet(world, name) for name in NAMES}
    p.flow.restore(point)
    with monkeypatch.context() as patch:
        _failing(patch, lambda name, _: OSError("no") if name == "b" else None)
        with pytest.raises(RestoreError) as caught:
            p.flow.undo_restore()
    assert caught.value.error is RestoreErrors.RESTORE_INCOMPLETE
    assert p.tables() == {"a": second["a"], "b": first["b"], "c": second["c"]}
    assert p.flow.restore_history()[-1].event == "INCOMPLETE"
    assert p.flow.run().stage is RunStage.RESTORE_HOLD
    # The files of b's later state are moved away: nothing may be changed now.
    live = {Path(f).name for f in world.spark.table(world.tgt("b")).inputFiles()}
    moved = [file for file in old["b"] if file.name not in live]
    for file in moved:
        shutil.move(file, file.with_suffix(".aside"))
    with pytest.raises(RestoreError) as caught:
        p.flow.undo_restore()
    assert caught.value.error is RestoreErrors.NOT_RESTORABLE
    assert p.tables() == {"a": second["a"], "b": first["b"], "c": second["c"]}
    assert p.flow.run().stage is RunStage.RESTORE_HOLD
    for file in moved:
        shutil.move(file.with_suffix(".aside"), file)
    assert p.flow.undo_restore().status == "UNDONE"
    assert p.tables() == second


def _parquet(world: World, name: str) -> list[Path]:
    return list(_location(world, name).glob("**/*.parquet"))


def test_a_foreign_write_right_after_the_restore_is_noticed(
    world: World, project: Make, monkeypatch: pytest.MonkeyPatch
) -> None:
    """COMPLETED would be wrong: the table does not hold the recorded rows."""

    p, point, _, second = _changed(world, project)
    written: list[str] = []

    class Interfering(_Session):
        def sql(self, statement: str) -> Any:
            result = super().sql(statement)
            result.collect()
            if f"`{NAMES[1]}`" in statement and not written:
                written.append(statement)
                world.sql(f"INSERT INTO {world.tgt(NAMES[1])} (id, x) VALUES (77, 'foreign')")
            return result

    monkeypatch.setattr(
        table_state, "child_session", lambda *args: Interfering(child_session(*args), [])
    )
    with pytest.raises(RestoreError) as caught:
        p.flow.restore(point)
    assert caught.value.error is RestoreErrors.RESTORE_ROLLED_BACK and written
    assert "is not in the state" in caught.value.context["problems"][0]
    assert p.tables() == second


def test_a_target_that_cannot_hold_a_lease(world: World, project: Make) -> None:
    p, point, _, second = _changed(world, project)
    name = "delta.setTransactionRetentionDuration"
    world.sql(f"ALTER TABLE {world.tgt('a')} SET TBLPROPERTIES ('{name}' = 'interval 1 day')")
    (problem,) = _refused(p, point)
    assert "needs a lease" in problem and name in problem
    assert p.tables() == second
    world.sql(f"ALTER TABLE {world.tgt('a')} UNSET TBLPROPERTIES ('{name}')")
    assert p.flow.restore(point).status == "COMPLETED"


def test_a_point_of_another_project(world: World, project: Make) -> None:
    p, point, _, second = _changed(world, project)
    for name in NAMES:
        del p.feeds[f"{name}.yml"]
        (p.root / "feed_configuration" / f"{name}.yml").unlink()
    p.feed("z", "FULL_LOAD")
    (problem,) = _refused(p, point)
    assert "no feed of this project" in problem
    p.feeds.clear()
    (p.root / "feed_configuration" / "z.yml").unlink()
    for name in NAMES:
        p.feed(name, "INCREMENTAL_CDC")
    assert p.tables() == second
