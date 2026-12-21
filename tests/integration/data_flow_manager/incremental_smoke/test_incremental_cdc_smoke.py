"""Smoke tests: INCREMENTAL_CDC keeps the target equal to the source snapshot."""

from __future__ import annotations

import pytest
from hf_incremental_smoke_helpers import Rig

from handuflow.platform.exceptions import HanduflowError, LoadErrors

ROWS = [(1, "ann"), (2, "bob"), (3, "cy")]


def test_initial_then_incremental_load_applies_inserts_updates_and_deletes(rig: Rig) -> None:
    """
    After each load the target's business columns hold exactly the source.
    """
    rig.create_source(ROWS)

    first = rig.load()

    assert (first.load_mode, first.records_inserted) == ("INITIAL", 3)
    assert rig.rows(rig.target, "id", "name") == ROWS
    assert rig.property(rig.target, "handuflow.loadType") == "INCREMENTAL_CDC"

    rig.insert([(4, "dee")])
    rig.sql("UPDATE {source} SET name = 'BOB' WHERE id = 2")
    rig.sql("DELETE FROM {source} WHERE id = 3")

    second = rig.load()

    assert second.load_mode == "INCREMENTAL"
    assert (second.records_inserted, second.records_updated, second.records_deleted) == (1, 1, 1)
    assert rig.rows(rig.target, "id", "name") == rig.rows(rig.source, "id", "name")
    assert "__x_change" not in rig.spark.table(rig.target).columns


def test_rerun_of_the_same_range_changes_nothing(rig: Rig) -> None:
    """
    Upserts with the same hash and deletes of missing keys do nothing.
    """
    rig.create_source(ROWS)
    rig.load()
    loaded_version = rig.delta_version(rig.source)
    rig.sql("UPDATE {source} SET name = 'ANN' WHERE id = 1")
    rig.sql("DELETE FROM {source} WHERE id = 3")
    rig.load()
    rig.forget_progress(loaded_version)

    rerun = rig.load()

    assert (rerun.records_inserted, rerun.records_updated, rerun.records_deleted) == (0, 0, 0)
    assert rig.rows(rig.target, "id", "name") == [(1, "ANN"), (2, "bob")]


def test_restore_commit_in_the_range_uses_snapshot_comparison(rig: Rig) -> None:
    """
    A RESTORE of the source makes the load compare snapshots instead of reading
    the change feed; the target still matches the source.
    """
    rig.create_source(ROWS)
    rig.load()
    good_version = rig.delta_version(rig.source)
    rig.sql("UPDATE {source} SET name = 'X' WHERE id = 1")
    rig.load()
    rig.sql(f"RESTORE TABLE {{source}} TO VERSION AS OF {good_version}")

    result = rig.load()

    assert result.load_mode == "SNAPSHOT_COMPARISON"
    assert rig.rows(rig.target, "id", "name") == ROWS


def test_a_target_of_another_load_type_is_refused(rig: Rig) -> None:
    """
    LOAD_TYPE_MISMATCH: an INCREMENTAL_CDC feed does not take over a FULL_LOAD target.
    """
    rig.create_source(ROWS)
    rig.load_type = "FULL_LOAD"
    rig.load()
    rig.load_type = "INCREMENTAL_CDC"

    with pytest.raises(HanduflowError) as exc_info:
        rig.load()

    assert exc_info.value.error is LoadErrors.LOAD_TYPE_MISMATCH
