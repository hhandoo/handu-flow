"""The way out docs/load-types.md "After a bad key" gives when a bad commit was refused."""

from __future__ import annotations

import pytest
from hf_qa_helpers import World, assert_same_rows, table_rows

from handuflow.platform.exceptions import DataFlowError


@pytest.mark.parametrize("load_type", ["INCREMENTAL_CDC", "SCD_TYPE_2"])
@pytest.mark.parametrize(
    ("bad", "code"), [("(NULL, 'x')", "HF-LOAD-017"), ("(3, 'x'), (3, 'y')", "HF-LOAD-018")]
)
def test_correct_the_source_and_compare(world: World, load_type: str, bad: str, code: str) -> None:
    src = world.create_source("id INT, name STRING", [(1, "a"), (2, "b")])
    assert world.load(load_type, run_id="run-1", primary_key="id").success
    world.sql(f"INSERT INTO {src} VALUES {bad}")
    world.sql(f"UPDATE {src} SET name = 'new' WHERE id = 1")
    for _ in range(2):  # correcting the source alone does not help
        with pytest.raises(DataFlowError) as refused:
            world.load(load_type, run_id="run-2", primary_key="id")
        assert refused.value.code == code
        world.sql(f"DELETE FROM {src} WHERE id IS NULL OR name = 'x'")
    world.sql(
        f"ALTER TABLE {world.tgt()} SET TBLPROPERTIES "
        "('handuflow.nextLoadMode' = 'SNAPSHOT_COMPARISON')"
    )
    for run in ("run-3", "run-4"):
        assert world.load(load_type, run_id=run, primary_key="id").success
    rows = [r for r in table_rows(world.spark, world.tgt()) if r.get("__x_is_current", True)]
    assert_same_rows(table_rows(world.spark, src), rows, ["id", "name"], label=load_type)
