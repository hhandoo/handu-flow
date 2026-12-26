"""Map hashes recorded by release 1.0.1, which hashed a map in its stored order.

The target is put in the state 1.0.1 left it in by writing that hash into __x_row_hash.
Oracle: nothing in the rows changes, so no row may count as changed or get a version.
"""

from __future__ import annotations

import pytest
from hf_qa_helpers import World

KEYED = ["INCREMENTAL_CDC", "SCD_TYPE_2"]
OPTIONS = (
    "map('timeZone', 'UTC', 'timestampFormat', \"yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX\", "
    "'timestampNTZFormat', \"yyyy-MM-dd'T'HH:mm:ss.SSSSSS\")"
)


@pytest.mark.parametrize("load_type", KEYED)
@pytest.mark.parametrize("compare", [False, True], ids=["feed", "snapshot"])
@pytest.mark.parametrize("added", [False, True], ids=["same_columns", "added_column"])
def test_map_hash_of_an_older_release(
    world: World, load_type: str, compare: bool, added: bool
) -> None:
    """Nothing in the rows changes; a new, all-NULL column is no change either."""

    world.create_source("id INT, m MAP<STRING, INT>")
    world.sql(
        f"INSERT INTO {world.src()} VALUES (1, map('b', 1, 'a', 2)), (2, map('d', 1, 'c', 2))"
    )
    assert world.load(load_type, run_id="run-1").success
    world.sql(  # the hash of 1.0.1: the map in its stored order
        f"UPDATE {world.tgt()} SET __x_row_hash = "
        f"sha2(to_json(named_struct('id', id, 'm', m), {OPTIONS}), 256)"
    )
    if added:
        world.sql(f"ALTER TABLE {world.src()} ADD COLUMN extra INT")
    world.sql(f"UPDATE {world.src()} SET id = id")  # rewrites every row as it is
    if compare:
        world.sql(
            f"ALTER TABLE {world.tgt()} SET TBLPROPERTIES "
            "('handuflow.nextLoadMode' = 'SNAPSHOT_COMPARISON')"
        )
    result = world.load(load_type, run_id="run-2")
    changed = (result.records_inserted, result.records_updated, result.records_deleted)
    assert changed == (0, 0, 0)
    assert world.spark.table(world.tgt()).count() == 2
