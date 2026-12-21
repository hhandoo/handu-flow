"""Smoke tests: SCD_TYPE_2 keeps the current state plus the history of every key."""

from __future__ import annotations

from hf_incremental_smoke_helpers import Rig

ROWS = [(1, "ann"), (2, "bob"), (3, "cy")]
CURRENT = "__x_is_current"


def test_initial_then_incremental_load_keeps_history(rig: Rig) -> None:
    """
    An update closes the old version and opens a new one at the same instant; a
    delete closes the current version and marks it deleted.
    """
    rig.load_type = "SCD_TYPE_2"
    rig.create_source(ROWS)

    first = rig.load()

    assert (first.load_mode, first.records_inserted) == ("INITIAL", 3)
    assert rig.rows(rig.target, "id", "name", CURRENT, "__x_is_deleted") == [
        (1, "ann", True, False),
        (2, "bob", True, False),
        (3, "cy", True, False),
    ]
    assert rig.spark.table(rig.target).where("__x_valid_to IS NOT NULL").count() == 0

    rig.sql("UPDATE {source} SET name = 'ANN' WHERE id = 1")
    rig.sql("DELETE FROM {source} WHERE id = 2")
    rig.insert([(4, "dee")])

    second = rig.load()

    assert (second.records_inserted, second.records_updated, second.records_deleted) == (2, 1, 1)
    assert rig.rows(rig.target, "id", "name", where=CURRENT) == rig.rows(
        rig.source, "id", "name"
    )
    history = rig.spark.table(rig.target).where("id = 1").orderBy("__x_valid_from").collect()
    assert [row["name"] for row in history] == ["ann", "ANN"]
    assert history[0]["__x_valid_to"] == history[1]["__x_valid_from"]
    assert history[1]["__x_valid_to"] is None
    deleted = rig.spark.table(rig.target).where("id = 2").collect()
    assert [(row[CURRENT], row["__x_is_deleted"]) for row in deleted] == [(False, True)]


def test_rerun_of_the_same_range_adds_no_versions(rig: Rig) -> None:
    """
    Upserts with the current row's hash and deletes of keys without a current
    row do nothing.
    """
    rig.load_type = "SCD_TYPE_2"
    rig.create_source(ROWS)
    rig.load()
    loaded_version = rig.delta_version(rig.source)
    rig.sql("UPDATE {source} SET name = 'ANN' WHERE id = 1")
    rig.sql("DELETE FROM {source} WHERE id = 2")
    rig.load()
    before = rig.rows(rig.target, "id", "name", CURRENT, "__x_valid_from", "__x_valid_to")
    rig.forget_progress(loaded_version)

    rerun = rig.load()

    assert (rerun.records_inserted, rerun.records_updated, rerun.records_deleted) == (0, 0, 0)
    assert rig.rows(rig.target, "id", "name", CURRENT, "__x_valid_from", "__x_valid_to") == before
