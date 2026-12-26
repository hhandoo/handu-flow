"""Restoring all load types, alone and chained, and what the runs do afterwards."""

from __future__ import annotations

import shutil
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from hf_qa_helpers import World, latest_version
from hf_qa_restore_support import RestoreProject, change_source

from handuflow import DataFlowError, RestoreError, RestoreErrors, RunStage

TYPES = {"f": "FULL_LOAD", "a": "APPEND_LOAD", "c": "INCREMENTAL_CDC", "s": "SCD_TYPE_2"}
Make = Callable[..., RestoreProject]


def _all_types(make: Make) -> RestoreProject:
    project = make()
    for name, load_type in TYPES.items():
        project.feed(name, load_type)
    return project


def test_every_load_type_goes_back_and_the_next_run_catches_up(world: World, project: Make) -> None:
    world.create_source("id INT, x STRING", [(1, "a"), (2, "b"), (3, "c")])
    p = _all_types(project)
    point = p.loaded()
    first = p.tables()

    change_source(world)
    second_point = p.loaded()
    second = p.tables()
    assert all(second[name] != first[name] for name in p.names)

    check = p.flow.validate_restore_point(point)
    assert (check.restorable, check.problems, check.already_restored) == (True, (), False)
    assert p.tables() == second

    result = p.flow.restore(point, initiated_by="a tester")
    assert (result.status, result.runs_held, result.restore_point_id) == ("COMPLETED", True, point)
    assert {t.feed_id: t.status for t in result.tables} == dict.fromkeys(TYPES, "RESTORED")
    assert p.tables() == first

    # Nothing is loaded until the hold is released.
    versions = {name: latest_version(world.spark, world.tgt(name)) for name in p.names}
    held = p.flow.run()
    assert (held.success, held.stage) == (False, RunStage.RESTORE_HOLD)
    assert held.error_code == "HF-RESTORE-001" and "release_restore_hold()" in (held.reason or "")
    assert held.restore_point_id is None and p.tables() == first
    assert versions.keys() == set(p.names)

    assert p.flow.release_restore_hold(released_by="a tester") is True
    assert p.flow.release_restore_hold() is False
    p.loaded()
    assert p.rows("c") == p.rows("s") == p.rows("f") == [(1, "changed"), (3, "c"), (9, "new")]
    # APPEND_LOAD never applies updates or deletes, and holds each row once.
    assert p.rows("a") == [(1, "a"), (2, "b"), (3, "c"), (9, "new")]

    # A later restore point can be restored as well after an earlier one was.
    assert p.flow.restore(second_point).status == "COMPLETED"
    assert p.tables() == second


def test_chained_feeds_go_back_together_and_go_on(world: World, project: Make) -> None:
    """The change range of a chained feed then holds its source's own RESTORE."""

    world.create_source("id INT, x STRING", [(1, "a"), (2, "b"), (3, "c")])
    p = project()
    p.feed("a", "APPEND_LOAD")
    p.feed("c", "INCREMENTAL_CDC")
    p.feed("aa", "APPEND_LOAD", source="a")
    p.feed("cc", "INCREMENTAL_CDC", source="c")
    p.feed("cs", "SCD_TYPE_2", source="c")
    p.feed("cf", "FULL_LOAD", source="c")
    point = p.loaded()
    first = p.tables()
    change_source(world)
    p.loaded()
    expected = {name: p.rows(name) for name in p.names}

    p.flow.restore(point)
    assert p.tables() == first
    p.flow.release_restore_hold()
    p.loaded()
    assert {name: p.rows(name) for name in p.names} == expected
    p.loaded()  # and nothing is loaded twice
    assert {name: p.rows(name) for name in p.names} == expected
    world.sql(f"INSERT INTO {world.src()} VALUES (10, 'later')")
    p.loaded()
    assert all((10, "later") in p.rows(name) for name in p.names)


def test_restoring_the_newest_point_changes_nothing(world: World, project: Make) -> None:
    """The run released its leases after it made the point, so the versions moved on."""

    world.create_source("id INT, x STRING", [(1, "a")])
    p = _all_types(project)
    point = p.loaded()
    before = p.tables()
    assert p.flow.validate_restore_point(point).already_restored
    result = p.flow.restore(point)
    assert (result.status, result.runs_held) == ("NO_OP", False)
    assert {t.status for t in result.tables} == {"UNCHANGED"}
    assert p.tables() == before
    operations = world.spark.sql(f"DESCRIBE HISTORY {world.tgt('c')}").collect()
    assert "RESTORE" not in {row["operation"] for row in operations}
    # A run without new data makes a point of its own, in the same state.
    again = p.loaded()
    assert again != point and p.flow.restore(point).status == "NO_OP"


def test_only_the_tables_that_differ_are_restored(world: World, project: Make) -> None:
    world.create_source("id INT, x STRING", [(1, "a")])
    p = _all_types(project)
    point = p.loaded()
    first = p.tables()
    world.sql(f"UPDATE {world.tgt('c')} SET x = 'by hand'")
    result = p.flow.restore(point)
    assert {t.feed_id: t.status for t in result.tables} == {
        **dict.fromkeys(TYPES, "UNCHANGED"),
        "c": "RESTORED",
    }
    assert p.tables() == first


def test_undo_brings_back_the_state_before_the_restore(world: World, project: Make) -> None:
    world.create_source("id INT, x STRING", [(1, "a"), (2, "b")])
    p = _all_types(project)
    point = p.loaded()
    change_source(world)
    p.loaded()
    second = p.tables()
    p.flow.restore(point)
    result = p.flow.undo_restore(initiated_by="a tester")
    assert (result.status, result.runs_held) == ("UNDONE", False)
    assert p.tables() == second
    # Runs go on, and load nothing they had loaded.
    before = {name: p.rows(name) for name in p.names}
    p.loaded()
    assert {name: p.rows(name) for name in p.names} == before


def test_a_second_restore_while_on_hold_and_its_undo(world: World, project: Make) -> None:
    """The undo goes back one restore, and the hold of the first one stays."""

    world.create_source("id INT, x STRING", [(1, "a")])
    p = project()
    p.feed("c", "INCREMENTAL_CDC")
    points, states = [], []
    for value in ("b", "c", "d"):
        world.sql(f"UPDATE {world.src()} SET x = '{value}'")
        points.append(p.loaded())
        states.append(p.tables())
    p.flow.restore(points[1])
    p.flow.restore(points[0])
    assert p.tables() == states[0]
    undone = p.flow.undo_restore()
    assert undone.runs_held and p.tables() == states[1]
    assert p.flow.run().stage is RunStage.RESTORE_HOLD
    events = [(e.event, e.runs_held) for e in p.flow.restore_history()]
    assert events == [
        ("STARTED", True),
        ("COMPLETED", True),
        ("STARTED", True),
        ("COMPLETED", True),
        ("UNDO_STARTED", True),
        ("UNDONE", True),
    ]
    assert p.flow.release_restore_hold()
    p.loaded()
    assert p.rows("c") == [(1, "d")]


def test_a_schema_change_after_the_point_is_taken_back(world: World, project: Make) -> None:
    source = world.create_source("id INT, x STRING", [(1, "a")])
    p = project()
    p.feed("f", "FULL_LOAD", partition_columns=["x"])
    p.feed("c", "INCREMENTAL_CDC")
    p.feed("s", "SCD_TYPE_2")
    point = p.loaded()
    first = p.tables()
    world.sql(f"ALTER TABLE {source} ADD COLUMN y INT")
    world.sql(f"INSERT INTO {source} VALUES (2, 'b', 7)")
    p.feed("f", "FULL_LOAD")
    p.loaded()
    later = {name: p.rows(name) for name in p.names}
    p.flow.restore(point)
    assert p.tables() == first
    p.flow.release_restore_hold()
    p.loaded()
    assert {name: p.rows(name) for name in p.names} == later
    added: Any = world.spark.table(world.tgt("c")).where("id = 2").select("y").first()
    assert added["y"] == 7


def test_an_append_feed_behind_a_restored_keyed_target(world: World, project: Make) -> None:
    """The rows the keyed target updated are loaded again there, and must not be appended."""

    world.create_source("id INT, x STRING", [(1, "a"), (2, "b"), (3, "c")])
    p = project()
    p.feed("c", "INCREMENTAL_CDC")
    p.feed("d", "APPEND_LOAD", source="c")
    point = p.loaded()
    first = p.tables()
    change_source(world)
    p.loaded()
    expected = [(1, "a"), (2, "b"), (3, "c"), (9, "new")]
    assert p.rows("d") == expected
    for undo in (True, False):
        p.flow.restore(point)
        assert p.tables() == first
        if undo:
            p.flow.undo_restore()
        else:
            p.flow.release_restore_hold()
        p.loaded()
        assert p.rows("c") == [(1, "changed"), (3, "c"), (9, "new")]
        assert p.rows("d") == expected
    world.sql(f"INSERT INTO {world.src()} VALUES (10, 'later')")
    p.loaded()
    assert p.rows("d") == sorted([*expected, (10, "later")])


def test_an_append_feed_that_was_behind_its_restored_source(world: World, project: Make) -> None:
    """The point holds changes of the source that the feed had not loaded yet."""

    world.create_source("id INT, x STRING", [(1, "a"), (2, "b")])
    p = project()
    p.feed("c", "INCREMENTAL_CDC")
    p.loaded()
    p.feed("d", "APPEND_LOAD", source="c")
    p.loaded()
    late = p.feeds.pop("d.yml")
    (p.root / "feed_configuration" / "d.yml").unlink()
    world.sql(f"UPDATE {world.src()} SET x = 'changed' WHERE id = 1")
    world.sql(f"INSERT INTO {world.src()} VALUES (3, 'in the point')")
    point = p.loaded()
    world.sql(f"UPDATE {world.src()} SET x = 'again' WHERE id = 2")
    world.sql(f"INSERT INTO {world.src()} VALUES (4, 'after')")
    p.loaded()
    p.flow.restore(point)
    p.flow.release_restore_hold()
    p.feeds["d.yml"] = late
    p.feed("d", "APPEND_LOAD", source="c")
    p.loaded()
    assert p.rows("d") == [(1, "a"), (2, "b"), (3, "in the point"), (4, "after")]
    p.loaded()
    assert len(p.rows("d")) == 4


def test_an_append_feed_the_point_does_not_cover(world: World, project: Make) -> None:
    """It keeps the rows that go back, and would append them again when they return."""

    world.create_source("id INT, x STRING", [(1, "a")])
    p = project()
    p.feed("c", "INCREMENTAL_CDC")
    point = p.loaded()
    p.feed("mid", "INCREMENTAL_CDC", source="c")
    p.feed("late", "APPEND_LOAD", source="mid")
    p.feed("full", "FULL_LOAD", source="c")
    change_source(world)
    p.loaded()
    before = p.tables()
    rows = {name: p.rows(name) for name in p.names}
    check = p.flow.validate_restore_point(point)
    assert not check.restorable and len(check.problems) == 1
    assert "the feed late (APPEND_LOAD) is not covered" in check.problems[0]
    with pytest.raises(RestoreError) as caught:
        p.flow.restore(point)
    assert caught.value.error is RestoreErrors.NOT_RESTORABLE
    assert p.tables() == before
    world.sql(f"DROP TABLE {world.tgt('late')}")
    assert p.flow.restore(point).feeds_not_covered == ("full", "late", "mid")
    p.flow.release_restore_hold()
    for _ in range(2):
        p.loaded()
        assert {name: p.rows(name) for name in p.names} == rows


def test_a_restore_that_goes_back_and_then_further_on(world: World, project: Make) -> None:
    """The version an uncovered append feed loaded last is itself a restore."""

    spark = world.spark
    world.create_source("id INT, x STRING", [(1, "a")])
    p = project()
    p.feed("c", "INCREMENTAL_CDC")
    old = p.loaded()
    world.sql(f"INSERT INTO {world.src()} VALUES (2, 'b')")
    middle = p.loaded()
    world.sql(f"INSERT INTO {world.src()} VALUES (3, 'c')")
    p.loaded()
    p.flow.restore(old)
    # Another system reads the target now, and again after a restore to a newer point.
    other = project(system_name="HFQAother")
    other.feed("d", "APPEND_LOAD", source="c")
    del other.feeds["d.yml"]["feed_meta"]["depends_on"]
    other.loaded()
    p.flow.restore(middle)
    other.loaded()
    assert [row.id for row in spark.table(world.tgt("c")).orderBy("id").collect()] == [1, 2]
    assert other.rows("d") == [(1, "a"), (2, "b")]


def test_a_source_that_no_longer_keeps_the_changes(world: World, project: Make) -> None:
    world.create_source("id INT, x STRING", [(1, "a"), (2, "b")])
    p = project()
    p.feed("a", "INCREMENTAL_CDC")
    point = p.loaded()
    world.sql(f"UPDATE {world.src()} SET x = 'changed' WHERE id = 1")
    p.loaded()
    assert p.flow.validate_restore_point(point).warnings == ()
    detail = world.spark.sql(f"DESCRIBE DETAIL {world.src()}").collect()[0]
    shutil.rmtree(Path(detail["location"].removeprefix("file:")) / "_change_data")
    check = p.flow.validate_restore_point(point)
    assert check.restorable and len(check.warnings) == 1
    assert "the next load of a may fail" in check.warnings[0]
    result = p.flow.restore(point)
    assert result.status == "COMPLETED" and result.warnings == check.warnings
    assert p.flow.undo_restore().status == "UNDONE"


def test_a_partitioning_that_a_restore_took_back(world: World, project: Make) -> None:
    """The point follows a run without changes, so the source moved on by lease commits only."""

    world.create_source("id INT, x STRING", [(1, "a"), (2, "b"), (3, "c")])
    p = project()
    p.feed("c", "INCREMENTAL_CDC")
    p.feed("d", "APPEND_LOAD", source="c")
    p.loaded()
    point = p.loaded()
    p.feed("c", "INCREMENTAL_CDC", partition_columns=["x"])
    change_source(world)
    p.loaded()
    expected = [(1, "a"), (2, "b"), (3, "c"), (9, "new")]
    assert p.rows("d") == expected
    p.flow.restore(point)
    p.flow.release_restore_hold()
    for _ in range(2):
        p.loaded()
        assert p.rows("c") == [(1, "changed"), (3, "c"), (9, "new")]
        assert p.rows("d") == expected


def test_a_column_type_that_a_restore_took_back(world: World, project: Make) -> None:
    world.create_source("id INT, x STRING", [(1, "a"), (2, "b"), (3, "c")])
    p = project()
    p.feed("c", "FULL_LOAD")
    p.feed("d", "APPEND_LOAD", source="c")
    p.loaded()
    point = p.loaded()
    replace = f"CREATE OR REPLACE TABLE {world.src()} USING delta AS SELECT"
    world.sql(f"{replace} CAST(id AS STRING) AS id, x FROM {world.src()}")
    with pytest.raises(DataFlowError):
        p.flow.run()
    p.flow.restore(point)
    world.sql(f"{replace} CAST(id AS INT) AS id, x FROM {world.src()}")
    world.sql(f"INSERT INTO {world.src()} VALUES (4, 'd')")
    p.flow.release_restore_hold()
    p.loaded()
    assert p.rows("c") == [(1, "a"), (2, "b"), (3, "c"), (4, "d")]
    # An overwrite appends all its rows (documented); nothing of the type taken back stops it.
    assert (4, "d") in p.rows("d")
    count = len(p.rows("d"))
    p.loaded()
    assert len(p.rows("d")) == count


def test_a_restore_is_refused_while_a_feed_file_cannot_be_read(world: World, project: Make) -> None:
    """The feed in that file may be one that would append the same rows again."""

    world.create_source("id INT, x STRING", [(1, "a")])
    p = project()
    p.feed("c", "INCREMENTAL_CDC")
    point = p.loaded()
    change_source(world)
    p.loaded()
    after = p.tables()
    broken = p.root / "feed_configuration" / "broken.yml"
    flow = p.flow
    broken.write_text("feed_meta: [")
    check = flow.validate_restore_point(point)
    assert not check.restorable and "cannot be read" in check.problems[0]
    with pytest.raises(RestoreError) as caught:
        flow.restore(point)
    assert caught.value.error is RestoreErrors.NOT_RESTORABLE
    assert p.tables() == after
    broken.unlink()
    assert flow.restore(point).status == "COMPLETED"


def test_a_target_created_again_is_found_before_anything_changes(
    world: World, project: Make
) -> None:
    """Its versions can look the same: each load ends with the same maintenance commits."""

    world.create_source("id INT, x STRING", [(1, "a"), (2, "b")])
    p = project()
    p.feed("f", "FULL_LOAD")
    p.feed("c", "INCREMENTAL_CDC")
    point = p.loaded()
    world.sql(f"DROP TABLE {world.tgt('c')}")
    p.loaded()
    before = p.tables()
    check = p.flow.validate_restore_point(point)
    assert not check.restorable
    assert len(check.problems) == 1 and "dropped and created again" in check.problems[0]
    with pytest.raises(RestoreError):
        p.flow.restore(point)
    assert p.tables() == before
