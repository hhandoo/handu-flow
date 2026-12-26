"""Keyed loads refuse a column the change feed cannot bring up to date.

docs/load-types.md: after every load the target's business columns hold the source at V.
The change feed only holds changed rows, so a column that was not loaded before, or that
came back after loads without it, would silently stay NULL or old for every other key.
Each case first failed with a successful INCREMENTAL load and wrong target rows.
"""

from __future__ import annotations

from collections.abc import Callable

import pytest
from hf_qa_helpers import World

from handuflow.data_flow_manager.dataclass.enforce_schema import EnforceSchema
from handuflow.data_flow_manager.dataclass.schema_field import SchemaField
from handuflow.data_flow_manager.load_strategy.incremental import STALE_COLUMNS_PROPERTY
from handuflow.platform.exceptions import DataFlowError, LoadErrors

KEYED = ("INCREMENTAL_CDC", "SCD_TYPE_2")
MAPPED = "'delta.columnMapping.mode' = 'name'"


def _mapped(world: World, schema: str, rows: str) -> str:
    table = world.create_source(schema)
    world.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ({MAPPED})")
    world.sql(f"INSERT INTO {table} VALUES {rows}")
    return table


def _schema(*names: str) -> EnforceSchema:
    return EnforceSchema(
        type="struct",
        fields=[
            SchemaField(name=n, type="integer" if n == "id" else "string", nullable=True)
            for n in names
        ],
    )


def _current(world: World, load_type: str, columns: str) -> list[str]:
    where = "WHERE __x_is_current" if load_type == "SCD_TYPE_2" else ""
    return _rows(world, f"{world.tgt()} {where}", columns)


def _rows(world: World, table: str, columns: str) -> list[str]:
    return sorted(
        str(tuple(r)) for r in world.spark.sql(f"SELECT {columns} FROM {table}").collect()
    )


def _refused_then_repaired(
    world: World, load_type: str, columns: str, load: Callable[[], object], change: str
) -> None:
    before = _rows(world, world.tgt(), "*")
    with pytest.raises(DataFlowError) as caught:
        load()
    assert caught.value.code == LoadErrors.SCHEMA_CHANGE_INCOMPATIBLE.code
    assert change in str(caught.value.context["changes"])
    assert _rows(world, world.tgt(), "*") == before

    world.sql(
        f"ALTER TABLE {world.tgt()} SET TBLPROPERTIES "
        "('handuflow.nextLoadMode' = 'SNAPSHOT_COMPARISON')"
    )
    load()
    assert _current(world, load_type, columns) == _rows(world, world.src(), columns)
    load()  # nothing left to refuse
    assert _current(world, load_type, columns) == _rows(world, world.src(), columns)


@pytest.mark.parametrize("load_type", KEYED)
@pytest.mark.parametrize("source_changes", [True, False])
def test_a_field_added_to_enforce_schema(
    world: World, load_type: str, source_changes: bool
) -> None:
    world.create_source("id INT, x STRING, y STRING", [(1, "a", "y1"), (2, "b", "y2")])
    world.load(load_type, enforce_schema=_schema("id", "x"))
    if source_changes:
        world.sql(f"INSERT INTO {world.src()} VALUES (3, 'c', 'y3')")
    _refused_then_repaired(
        world,
        load_type,
        "id, x, y",
        lambda: world.load(load_type, enforce_schema=_schema("id", "x", "y")),
        "column y",
    )


@pytest.mark.parametrize("load_type", KEYED)
def test_a_field_left_out_of_enforce_schema_and_put_back(world: World, load_type: str) -> None:
    world.create_source("id INT, x STRING, y STRING", [(1, "a", "y1"), (2, "b", "y2")])
    world.load(load_type, enforce_schema=_schema("id", "x", "y"))
    world.sql(f"UPDATE {world.src()} SET y = 'new' WHERE id = 1")
    world.load(load_type, enforce_schema=_schema("id", "x"))
    world.sql(f"INSERT INTO {world.src()} VALUES (3, 'c', 'y3')")
    _refused_then_repaired(
        world,
        load_type,
        "id, x, y",
        lambda: world.load(load_type, enforce_schema=_schema("id", "x", "y")),
        "column y",
    )


@pytest.mark.parametrize("load_type", KEYED)
@pytest.mark.parametrize("recorded", [True, False], ids=["recorded", "older-release"])
def test_a_column_dropped_loaded_and_added_again(
    world: World, load_type: str, recorded: bool
) -> None:
    source = _mapped(world, "id INT, x STRING", "(1, 'a'), (2, 'b')")
    world.load(load_type)
    world.sql(f"ALTER TABLE {source} DROP COLUMN x")
    world.load(load_type)
    if not recorded:
        world.sql(f"ALTER TABLE {world.tgt()} UNSET TBLPROPERTIES ('{STALE_COLUMNS_PROPERTY}')")
    world.sql(f"ALTER TABLE {source} ADD COLUMN x STRING")
    world.sql(f"INSERT INTO {source} VALUES (3, 'c')")
    _refused_then_repaired(world, load_type, "id, x", lambda: world.load(load_type), "column x")


@pytest.mark.parametrize("load_type", KEYED)
@pytest.mark.parametrize(
    ("column", "drop", "add"),
    [
        ("v STRUCT<a: STRING, b: INT>", "v.b", "v.b INT"),
        ("v ARRAY<STRUCT<a: STRING, b: INT>>", "v.element.b", "v.element.b INT"),
        ("v STRUCT<a: STRING, `b.c`: INT>", "v.`b.c`", "v.`b.c` INT"),
    ],
    ids=["struct", "array", "quoted"],
)
def test_a_nested_field_dropped_and_added_again(
    world: World, load_type: str, column: str, drop: str, add: str
) -> None:
    value = (
        "array(named_struct('a', 'x', '{0}', {1}))"
        if "ARRAY" in column
        else ("named_struct('a', 'x', '{0}', {1})")
    )
    name = "b.c" if "b.c" in column else "b"
    source = _mapped(
        world,
        f"id INT, {column}",
        f"(1, {value.format(name, 1)}), (2, {value.format(name, 2)})",
    )
    world.load(load_type)
    world.sql(f"ALTER TABLE {source} DROP COLUMN {drop}")
    world.sql(f"ALTER TABLE {source} ADD COLUMN {add}")
    world.sql(f"INSERT INTO {source} VALUES (3, {value.format(name, 3)})")
    _refused_then_repaired(world, load_type, "id, v", lambda: world.load(load_type), "again")


@pytest.mark.parametrize("load_type", KEYED)
@pytest.mark.parametrize("statement", ["DROP COLUMN `x.y`", "REPLACE COLUMNS (id INT, k INT)"])
def test_other_ways_to_drop_a_column_and_add_it_again(
    world: World, load_type: str, statement: str
) -> None:
    source = _mapped(world, "id INT, k INT, `x.y` STRING", "(1, 1, 'a'), (2, 2, 'b')")
    world.load(load_type)
    world.sql(f"ALTER TABLE {source} {statement}")
    world.sql(f"ALTER TABLE {source} ADD COLUMN `x.y` STRING")
    world.sql(f"INSERT INTO {source} VALUES (3, 3, 'c')")
    _refused_then_repaired(world, load_type, "id, k, `x.y`", lambda: world.load(load_type), "again")


@pytest.mark.parametrize("load_type", KEYED)
def test_a_really_new_column_still_loads(world: World, load_type: str) -> None:
    """No false refusal: old rows are NULL there in the source as well."""

    source = world.create_source("id INT, x STRING", [(1, "a"), (2, "b")])
    world.load(load_type)
    for step, statement in enumerate(
        (f"ALTER TABLE {source} ADD COLUMN z STRING", f"UPDATE {source} SET z = 'z' WHERE id = 1")
    ):
        world.sql(statement)
        result = world.load(load_type)
        assert result.load_mode in ("INCREMENTAL", "UNCHANGED"), step
    assert _current(world, load_type, "id, x, z") == _rows(world, source, "id, x, z")


def test_a_run_that_stopped_before_recording_progress_is_not_refused(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The target already has the new column then, although no load recorded it."""

    from handuflow.data_flow_manager.load_strategy.incremental_cdc import IncrementalCDCStrategy

    source = world.create_source("id INT, x STRING", [(1, "a"), (2, "b")])
    world.load("INCREMENTAL_CDC")
    world.sql(f"ALTER TABLE {source} ADD COLUMN z STRING")
    world.sql(f"INSERT INTO {source} VALUES (3, 'c', 'z')")

    def stop(*_: object) -> None:
        raise RuntimeError("stopped")

    with monkeypatch.context() as patch:
        patch.setattr(IncrementalCDCStrategy, "_record_progress", stop)
        with pytest.raises(RuntimeError, match="stopped"):
            world.load("INCREMENTAL_CDC")
    world.load("INCREMENTAL_CDC")
    assert _rows(world, world.tgt(), "id, x, z") == _rows(world, source, "id, x, z")


def test_full_load_follows_enforce_schema_with_an_unchanged_source(world: World) -> None:
    world.create_source("id INT, x STRING, y STRING", [(1, "a", "y1"), (2, "b", "y2")])
    world.load("FULL_LOAD", enforce_schema=_schema("id", "x"))
    both = _schema("id", "x", "y")
    assert world.load("FULL_LOAD", enforce_schema=both).load_mode == "RELOAD"
    assert _rows(world, world.tgt(), "id, x, y") == _rows(world, world.src(), "id, x, y")
    assert world.load("FULL_LOAD", enforce_schema=both).load_mode == "UNCHANGED"


@pytest.mark.parametrize("load_type", ["APPEND_LOAD", *KEYED])
@pytest.mark.parametrize("old", ["VARCHAR(3)", "CHAR(3)"])
def test_a_widened_text_column(world: World, load_type: str, old: str) -> None:
    """The target kept the old limit and refused longer values on every run.

    A CHAR(n) column loses the padding of every row with the change, which the change feed
    does not hold: a keyed load is refused, and the comparison its error names is right.
    """

    source = world.create_source(f"id INT, x {old}")
    world.sql(f"INSERT INTO {source} VALUES (1, 'abc')")
    world.load(load_type)
    world.sql(f"ALTER TABLE {source} ALTER COLUMN x TYPE VARCHAR(10)")
    world.sql(f"INSERT INTO {source} VALUES (2, 'abcdefgh')")
    if load_type in KEYED and old.startswith("CHAR"):
        with pytest.raises(DataFlowError) as caught:
            world.load(load_type)
        assert caught.value.code == "HF-LOAD-019"
        world.sql(
            f"ALTER TABLE {world.tgt()} SET TBLPROPERTIES "
            "('handuflow.nextLoadMode' = 'SNAPSHOT_COMPARISON')"
        )
    world.load(load_type)
    assert _current(world, load_type, "id, x") == _rows(world, source, "id, x")


@pytest.mark.parametrize("load_type", ["FULL_LOAD", "APPEND_LOAD", *KEYED])
def test_column_names_with_a_dot(world: World, load_type: str) -> None:
    """Every load type, first load and later ones, also for a column that arrives later."""

    names = "`k.1`, `a.b`"
    source = world.create_source("k INT")
    world.sql(f"ALTER TABLE {source} SET TBLPROPERTIES ({MAPPED})")
    world.sql(f"ALTER TABLE {source} ADD COLUMNS (`k.1` INT, `a.b` STRING)")
    world.sql(f"INSERT INTO {source} VALUES (0, 1, 'a'), (0, 2, 'b')")
    world.load(load_type, primary_key="k.1")
    if load_type != "APPEND_LOAD":
        world.sql(f"UPDATE {source} SET `a.b` = 'new' WHERE `k.1` = 1")
    world.sql(f"ALTER TABLE {source} ADD COLUMN `n.w` STRING")
    world.sql(f"INSERT INTO {source} VALUES (0, 3, 'c', 'n')")
    world.load(load_type, primary_key="k.1")
    columns = f"{names}, `n.w`"
    assert _current(world, load_type, columns) == _rows(world, source, columns)
