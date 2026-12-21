"""Stage 7: a full load runs only when the source has changed since the last load.

The change test compares the source's version with the handuflow.sourceVersion
property stored on the target.
"""

from __future__ import annotations

import pytest
from hf_full_load_helpers import Rig

ROWS = [(1, "ann"), (2, "bob")]


def test_unchanged_source_is_not_reloaded(rig: Rig) -> None:
    """
    Running again with nothing new leaves the target untouched.
    """
    rig.write_source(ROWS)
    rig.load()
    before = rig.delta_version(rig.target)

    rig.load()

    assert rig.delta_version(rig.target) == before


@pytest.mark.parametrize(
    ("change", "expected"),
    [
        pytest.param(
            lambda r: r.write_source([(3, "cy")], mode="append"),
            [(1, "ann"), (2, "bob"), (3, "cy")],
            id="insert",
        ),
        pytest.param(
            lambda r: r.spark.sql(f"DELETE FROM {r.source} WHERE id = 1"), [(2, "bob")], id="delete"
        ),
        pytest.param(
            lambda r: r.spark.sql(f"UPDATE {r.source} SET name = 'BOB' WHERE id = 2"),
            [(1, "ann"), (2, "BOB")],
            id="update",
        ),
    ],
)
def test_changed_source_replaces_the_target(rig: Rig, change, expected) -> None:
    """
    Inserts, deletes and updates all show up after the next load.
    """
    rig.write_source(ROWS)
    rig.load()

    change(rig)
    rig.load()

    assert rig.rows(rig.target, "id", "name") == expected
    assert rig.property(rig.target, "handuflow.sourceVersion") == str(rig.delta_version(rig.source))


def test_a_dropped_target_is_rebuilt(rig: Rig) -> None:
    """
    If the target disappears, the next run loads it again even though the source is unchanged.
    """
    rig.write_source(ROWS)
    rig.load()
    rig.spark.sql(f"DROP TABLE {rig.target}")

    rig.load()

    assert rig.rows(rig.target, "id", "name") == ROWS


def test_source_columns_added_reach_the_target(rig: Rig) -> None:
    """
    A full load replaces the target, so a new source column appears in it.
    """
    rig.write_source(ROWS)
    rig.load()
    rig.write_source([(1, "ann", 30)], "id INT, name STRING, age INT")

    rig.load()

    assert rig.rows(rig.target, "id", "name", "age") == [(1, "ann", 30)]


def test_source_columns_dropped_leave_the_target(rig: Rig) -> None:
    """
    A column the source no longer has should not linger in the target.
    """
    rig.write_source([(1, "ann", 30)], "id INT, name STRING, age INT")
    rig.load()
    rig.write_source(ROWS)

    rig.load()

    assert "age" not in rig.columns(rig.target)
    assert rig.rows(rig.target, "id", "name") == ROWS


def test_source_column_type_change_reaches_the_target(rig: Rig) -> None:
    """
    A column whose type changed in the source has the new type in the target.
    """
    rig.write_source(ROWS)
    rig.load()
    rig.write_source([("A1", "ann")], "id STRING, name STRING")

    rig.load()

    assert rig.rows(rig.target, "id", "name") == [("A1", "ann")]


def test_changed_non_delta_source_is_reloaded(rig: Rig) -> None:
    """
    A parquet source has no Delta version. New rows must still reach the target
    on the next run instead of the source looking unchanged forever.
    """
    rig.write_source(ROWS, fmt="parquet")
    rig.load(rig.manifest(source_format="parquet"))
    rig.write_source([(3, "cy")], fmt="parquet", mode="append")

    rig.load(rig.manifest(source_format="parquet"))

    assert rig.rows(rig.target, "id", "name") == [(1, "ann"), (2, "bob"), (3, "cy")]
