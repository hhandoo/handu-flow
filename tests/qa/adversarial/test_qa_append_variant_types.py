"""Two VARIANT values with one JSON text, next to an altered text.

``CAST('2020-01-01' AS VARIANT)`` and ``CAST(DATE'2020-01-01' AS VARIANT)`` are different
values, but both are written "2020-01-01" by to_json, which the exact hash of the append
matching uses. The file of the MERGE holds one as a copied row and the other as the inserted
row. The load must append the inserted row exactly, never the copied one.
"""

from __future__ import annotations

from collections import Counter
from typing import Any

import pytest
from hf_qa_helpers import World, latest_version

FF = "CAST(X'FF' AS STRING)"
TEXT, DATE = "CAST('2020-01-01' AS VARIANT)", "CAST(DATE'2020-01-01' AS VARIANT)"
SHOWN = ("id", "hex(name)", "schema_of_variant(v)", "to_json(struct(v))")


def rows(world: World, relation: str) -> list[tuple[Any, ...]]:
    frame = world.spark.sql(f"SELECT {', '.join(SHOWN)} FROM {relation}")
    return sorted((tuple(row) for row in frame.collect()), key=repr)


@pytest.mark.parametrize("compare", [False, True], ids=["feed", "snapshot"])
@pytest.mark.parametrize(("copied", "inserted"), [(TEXT, DATE), (DATE, TEXT)])
def test_variants_with_one_json_text(
    world: World, copied: str, inserted: str, compare: bool
) -> None:
    """Which row is taken depends on its place in the files, not on its value, so there are
    several pairs: the keys that insert (-6..-1, 101..106) sort around the copied ids 1..12."""

    src = world.create_source("id INT, name STRING, v VARIANT")
    world.sql(f"ALTER TABLE {src} SET TBLPROPERTIES ('delta.enableDeletionVectors' = 'false')")
    world.sql(
        f"INSERT INTO {src} SELECT /*+ COALESCE(1) */ * FROM "
        f"(SELECT CAST(id AS INT) AS id, {FF} AS name, {copied} AS v FROM range(1, 13) "
        "UNION ALL SELECT 50, 'x', CAST(NULL AS VARIANT))"
    )
    assert world.load("APPEND_LOAD", run_id="run-1").success
    old_version = latest_version(world.spark, src)
    first = rows(world, world.tgt())
    assert first == rows(world, f"{src} VERSION AS OF {old_version}")

    world.sql(
        f"MERGE INTO {src} t USING (SELECT 50 AS k, 0 AS pair "
        "UNION ALL SELECT CAST(IF(id <= 6, -id, id + 94) AS INT), CAST(id AS INT) "
        "FROM range(1, 13)) s ON t.id = s.k "
        "WHEN MATCHED THEN UPDATE SET name = 'y' "
        f"WHEN NOT MATCHED THEN INSERT (id, name, v) VALUES (s.pair, {FF}, {inserted})"
    )
    new_version = latest_version(world.spark, src)
    # Time travel: the rows with ids 1..12 that the commit added (it touched no old one).
    before = Counter(r for r in rows(world, f"{src} VERSION AS OF {old_version}") if r[0] < 50)
    after = Counter(r for r in rows(world, f"{src} VERSION AS OF {new_version}") if r[0] < 50)
    added = after - before
    assert sum(added.values()) == 12 and after == before + added
    assert not set(added) & set(before), "the two variants must differ"
    assert {(r[0], r[1], r[3]) for r in added} == {(r[0], r[1], r[3]) for r in before}

    if compare:
        world.sql(
            f"ALTER TABLE {world.tgt()} SET TBLPROPERTIES "
            "('handuflow.nextLoadMode' = 'SNAPSHOT_COMPARISON')"
        )
        # Documented: the comparison also appends the new version of an updated row.
        added += Counter(r for r in rows(world, f"{src} VERSION AS OF {new_version}") if r[0] == 50)
    assert world.load("APPEND_LOAD", run_id="run-2").success
    assert Counter(rows(world, world.tgt())) == Counter(first) + added


@pytest.mark.parametrize(
    ("kind", "wrap"),
    [
        ("ARRAY<VARIANT>", "array({})"),
        ("MAP<STRING, VARIANT>", "map('k', {})"),
        ("STRUCT<a: STRUCT<b: VARIANT>>", "named_struct('a', named_struct('b', {}))"),
    ],
    ids=["array", "map", "struct"],
)
def test_nested_variants_replaced_by_one_with_the_same_text(
    world: World, kind: str, wrap: str
) -> None:
    """The string is deleted and the date inserted: the comparison must see a new row."""

    src = world.create_source(f"id INT, v {kind}")
    world.sql(f"INSERT INTO {src} SELECT 1, {wrap.format(TEXT)}")
    assert world.load("APPEND_LOAD", run_id="run-1").success
    world.sql(f"DELETE FROM {src}")
    world.sql(f"INSERT INTO {src} SELECT 1, {wrap.format(DATE)}")
    world.sql(
        f"ALTER TABLE {world.tgt()} SET TBLPROPERTIES "
        "('handuflow.nextLoadMode' = 'SNAPSHOT_COMPARISON')"
    )
    assert world.load("APPEND_LOAD", run_id="run-2").success
    assert world.spark.table(world.tgt()).count() == 2
