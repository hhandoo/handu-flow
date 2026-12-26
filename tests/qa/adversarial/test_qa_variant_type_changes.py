"""An update that changes only the type of a value inside a VARIANT.

``CAST('2020-01-01' AS VARIANT)`` and ``CAST(DATE'2020-01-01' AS VARIANT)`` are different
values with one JSON text. The keyed loads decide on the row hash, so the hash must differ.
"""

from __future__ import annotations

import pytest
from hf_qa_helpers import World

TEXT, DATE = "CAST('2020-01-01' AS VARIANT)", "CAST(DATE'2020-01-01' AS VARIANT)"
ONE = "CAST(1 AS VARIANT)"
PLACES = {
    "value": ("VARIANT", "{}", "schema_of_variant(v)"),
    "mixed_array": (
        "VARIANT",
        f"CAST(array({ONE}, {{}}) AS VARIANT)",
        "schema_of_variant(variant_get(v, '$[1]'))",
    ),
    "array_in_an_object": (
        "VARIANT",
        f"to_variant_object(named_struct('k', array({ONE}, {{}})))",
        "schema_of_variant(variant_get(v, '$.k[1]'))",
    ),
    "array_column": ("ARRAY<VARIANT>", "array({})", "schema_of_variant(v[0])"),
    "map_column": ("MAP<STRING, VARIANT>", "map('k', {})", "schema_of_variant(v['k'])"),
    "struct_column": ("STRUCT<a: VARIANT>", "named_struct('a', {})", "schema_of_variant(v.a)"),
}


@pytest.mark.parametrize("compare", [False, True], ids=["feed", "snapshot"])
@pytest.mark.parametrize("place", PLACES)
@pytest.mark.parametrize("load_type", ["INCREMENTAL_CDC", "SCD_TYPE_2"])
def test_a_changed_type_reaches_the_target(
    world: World, load_type: str, place: str, compare: bool
) -> None:
    kind, wrap, shown = PLACES[place]
    src = world.create_source(f"id INT, v {kind}")
    world.sql(f"INSERT INTO {src} SELECT id, {wrap.format(TEXT)} FROM VALUES (1), (2) AS t(id)")
    assert world.load(load_type, run_id="run-1", primary_key="id").success
    world.sql(f"UPDATE {src} SET v = {wrap.format(DATE)} WHERE id = 1")
    if compare:
        world.sql(
            f"ALTER TABLE {world.tgt()} SET TBLPROPERTIES "
            "('handuflow.nextLoadMode' = 'SNAPSHOT_COMPARISON')"
        )
    result = world.load(load_type, run_id="run-2", primary_key="id")
    assert result.records_updated == 1
    current = "WHERE __x_is_current" if load_type == "SCD_TYPE_2" else ""
    kinds = dict(
        tuple(row)
        for row in world.spark.sql(f"SELECT id, {shown} FROM {world.tgt()} {current}").collect()
    )
    assert kinds == {1: "DATE", 2: "STRING"}


@pytest.mark.parametrize("load_type", ["INCREMENTAL_CDC", "SCD_TYPE_2"])
def test_the_hash_of_an_older_release_is_not_a_change(world: World, load_type: str) -> None:
    """Up to 1.0.1 the types were not in the hash: a touched row with equal values stays."""

    src = world.create_source("id INT, v VARIANT")
    world.sql(f"INSERT INTO {src} SELECT 1, {TEXT} UNION ALL SELECT 2, {TEXT}")
    assert world.load(load_type, run_id="run-1", primary_key="id").success
    world.sql(
        f"UPDATE {world.tgt()} SET __x_row_hash = "
        "sha2(to_json(struct(id, v), map('timeZone', 'UTC')), 256)"
    )
    world.sql(f"UPDATE {src} SET v = {TEXT} WHERE id = 1")  # the same value again
    world.sql(f"UPDATE {src} SET v = {DATE} WHERE id = 2")
    result = world.load(load_type, run_id="run-2", primary_key="id")
    assert (result.records_inserted, result.records_updated) == (
        (1, 1) if load_type == "SCD_TYPE_2" else (0, 1)
    )


@pytest.mark.parametrize("compare", [False, True], ids=["feed", "snapshot"])
@pytest.mark.parametrize("load_type", ["INCREMENTAL_CDC", "SCD_TYPE_2"])
def test_the_hash_of_an_older_release_with_a_dropped_column(
    world: World, load_type: str, compare: bool
) -> None:
    """The target keeps a column the source dropped. Rows without a value in it are unchanged."""

    src = world.create_source("id INT, v VARIANT")
    world.sql(f"INSERT INTO {src} SELECT id, {TEXT} FROM VALUES (1), (2), (3) AS t(id)")
    assert world.load(load_type, run_id="run-1", primary_key="id").success
    world.sql(f"ALTER TABLE {world.tgt()} ADD COLUMN x STRING")
    world.sql(
        f"UPDATE {world.tgt()} SET __x_row_hash = "
        "sha2(to_json(struct(id, v), map('timeZone', 'UTC')), 256)"
    )
    world.sql(f"UPDATE {src} SET v = {TEXT} WHERE id = 1")
    world.sql(f"UPDATE {src} SET v = {DATE} WHERE id = 2")
    if compare:
        world.sql(
            f"ALTER TABLE {world.tgt()} SET TBLPROPERTIES "
            "('handuflow.nextLoadMode' = 'SNAPSHOT_COMPARISON')"
        )
    result = world.load(load_type, run_id="run-2", primary_key="id")
    assert result.records_updated == 1
