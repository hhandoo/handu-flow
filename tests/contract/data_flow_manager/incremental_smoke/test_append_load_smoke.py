"""Smoke tests: APPEND_LOAD appends the rows inserted into the source, once each."""

from __future__ import annotations

from hf_incremental_smoke_helpers import Rig

ROWS = [(1, "ann"), (2, "bob")]


def test_initial_then_incremental_load_appends_only_inserted_rows(rig: Rig) -> None:
    """
    The initial load copies the snapshot; the next load appends the inserts and
    ignores updates, recording the source version and each row's source commit.
    """
    rig.load_type = "APPEND_LOAD"
    rig.create_source(ROWS)

    first = rig.load()

    assert (first.load_mode, first.records_inserted) == ("INITIAL", 2)
    assert rig.rows(rig.target, "id", "name") == ROWS
    initial_version = rig.delta_version(rig.source)
    assert set(rig.rows(rig.target, "__x_source_version")) == {(initial_version,)}
    assert rig.property(rig.target, "handuflow.loadType") == "APPEND_LOAD"
    assert first.target_version == rig.delta_version(rig.target)

    rig.insert([(3, "cy")])
    insert_version = rig.delta_version(rig.source)
    rig.sql("UPDATE {source} SET name = 'BOB' WHERE id = 2")

    second = rig.load()

    assert (second.load_mode, second.records_inserted) == ("INCREMENTAL", 1)
    assert rig.rows(rig.target, "id", "name", "__x_source_version") == [
        (1, "ann", initial_version),
        (2, "bob", initial_version),
        (3, "cy", insert_version),
    ]
    assert rig.property(rig.target, "handuflow.sourceVersion") == str(
        rig.delta_version(rig.source)
    )
    assert second.source_version == rig.delta_version(rig.source)


def test_rerun_after_an_unrecorded_append_appends_nothing_twice(rig: Rig) -> None:
    """
    A load that appended but did not record handuflow.sourceVersion is re-run:
    nothing is appended twice, and inserts made since then are appended once.
    """
    rig.load_type = "APPEND_LOAD"
    rig.create_source(ROWS)
    rig.load()
    loaded_version = rig.delta_version(rig.source)
    rig.insert([(3, "cy")])
    rig.load()
    rig.forget_progress(loaded_version)

    rerun = rig.load()

    assert rerun.records_inserted == 0
    assert rig.rows(rig.target, "id") == [(1,), (2,), (3,)]
    assert rig.property(rig.target, "handuflow.sourceVersion") == str(
        rig.delta_version(rig.source)
    )

    rig.forget_progress(loaded_version)
    rig.insert([(4, "dee")])

    rig.load()

    assert rig.rows(rig.target, "id") == [(1,), (2,), (3,), (4,)]


def test_unchanged_source_writes_nothing(rig: Rig) -> None:
    """
    L == V: no staging or target write, a successful result with 0 rows.
    """
    rig.load_type = "APPEND_LOAD"
    rig.create_source(ROWS)
    rig.load()
    before = rig.delta_version(rig.target)

    result = rig.load()

    assert (result.success, result.load_mode, result.records_written) == (True, "UNCHANGED", 0)
    assert rig.delta_version(rig.target) == before == result.target_version
