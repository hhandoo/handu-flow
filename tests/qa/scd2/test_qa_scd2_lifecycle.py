"""SCD_TYPE_2 history over several loads, against an independent oracle.

Every load is checked by ``Scd2Harness.load`` against: the plain-Python SCD2 model built
from the source snapshots (Delta time travel), the SCD2 invariants, the frozen-history
check (earlier versions never change), the documented row hash, the metadata columns,
the LoadResult counts, the target's Delta history and its handuflow.* properties.
"""

from __future__ import annotations

import pytest
from hf_qa_helpers import World
from hf_qa_scd2_oracle import (
    IS_CURRENT,
    IS_DELETED,
    VALID_FROM,
    VALID_TO,
    Scd2Harness,
    assert_clean,
    versions_of,
)

SCHEMA = "id INT, name STRING, city STRING"
INITIAL = [
    (1, "ann", "x"),
    (2, "bob", "y"),
    (3, "cy", "z"),
    (4, "dee", None),
    (5, "eve", "e"),
    (6, "fay", "f"),
    (7, "gus", "g"),
    (8, "hal", "h"),
    (9, "ida", "i"),
    (10, "xy", ""),
    (11, "a", "b"),
    (12, "q", "r"),
    (13, None, None),
    (20, "twenty", "t0"),
    (21, "twenty-one", "t1"),
    (30, "thirty", "u0"),
    (31, "thirty-one", "u1"),
]


def test_scd2_history_over_five_loads_with_adversarial_changes(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """docs/load-types.md "SCD_TYPE_2", "Turning the change feed into one change per key".

    "Upsert, key has no current row (new, or previously deleted): insert a new current
    version. Upsert, hash differs from the current row: close the current row ... and
    insert a new current version. Upsert, same hash as the current row: nothing. Delete,
    key has a current row: close it and set __x_is_deleted = true." "History has one
    version per key per load. Several changes to a key between two runs become a single
    new version." "The current rows' business columns hold exactly the source snapshot
    at V". "Reordering source columns never looks like a change. A newly added column
    that is null does not change existing hashes." "L == V: ... Nothing is written".

    Adversarial keys: several updates between runs (5), changed then changed back (6),
    deleted and reinserted identically between runs (7), key change 8 -> 18, deleted then
    reinserted identically one load later (9), values whose concatenation collides
    (10: 'xy'+'' vs 'x'+'y'), values swapped between columns (11), a quote-injection
    string (12), NULL <-> '' (13) and NULL <-> value (4), a key updated in the same commit
    in which another key is renamed to it (20 -> 21, 21 -> 22), two keys swapped in one
    commit (30 <-> 31), an identical rewrite (UPDATE SET name = name) and a full overwrite
    of the source with identical rows.
    """

    h = Scd2Harness(world, monkeypatch)
    src = world.create_source(SCHEMA, INITIAL)

    first = h.load(expect_mode="INITIAL")
    assert_clean(first, "initial load")
    assert len(first.rows) == len(INITIAL)

    # ---- round 2: 8 source commits between the runs
    world.sql(
        f"UPDATE {src} SET "
        "name = CASE id WHEN 1 THEN 'ANN' WHEN 5 THEN 'e1' WHEN 6 THEN 'FAY' WHEN 10 THEN 'x' "
        "WHEN 11 THEN 'b' WHEN 12 THEN 'q\",\"city\":\"r' WHEN 13 THEN '' ELSE name END, "
        "city = CASE id WHEN 4 THEN 'c4' WHEN 10 THEN 'y' WHEN 11 THEN 'a' WHEN 12 THEN NULL "
        "ELSE city END "
        "WHERE id IN (1, 4, 5, 6, 10, 11, 12, 13)"
    )
    world.sql(f"UPDATE {src} SET name = CASE id WHEN 5 THEN 'e2' ELSE 'fay' END WHERE id IN (5, 6)")
    world.sql(f"UPDATE {src} SET name = 'e3' WHERE id = 5")
    world.sql(f"DELETE FROM {src} WHERE id IN (3, 7, 9)")
    world.insert(SCHEMA, [(7, "gus", "g"), (40, "new", "n")])
    world.sql(f"UPDATE {src} SET id = 18 WHERE id = 8")
    world.sql(
        f"UPDATE {src} SET id = CASE id WHEN 21 THEN 22 ELSE 21 END, "
        "name = CASE id WHEN 21 THEN 'twenty-one-moved' ELSE name END WHERE id IN (20, 21)"
    )
    world.sql(f"UPDATE {src} SET id = CASE id WHEN 30 THEN 31 ELSE 30 END WHERE id IN (30, 31)")

    second = h.load(expect_mode="INCREMENTAL")
    assert_clean(second, "second load")
    rows = second.rows
    assert [r["name"] for r in versions_of(rows, id=5)] == ["eve", "e3"], "one version per load"
    assert [r["name"] for r in versions_of(rows, id=6)] == ["fay"], "changed back: no version"
    assert [r["name"] for r in versions_of(rows, id=7)] == ["gus"], "re-inserted: no version"
    assert [(r[IS_CURRENT], r[IS_DELETED]) for r in versions_of(rows, id=8)] == [(False, True)]
    assert [r["name"] for r in versions_of(rows, id=21)] == ["twenty-one", "twenty"]
    assert [r["name"] for r in versions_of(rows, id=22)] == ["twenty-one-moved"]
    assert [r["name"] for r in versions_of(rows, id=30)] == ["thirty", "thirty-one"]

    # ---- round 3: NULL again, identical rewrite, reinsert of a deleted key
    world.sql(
        f"UPDATE {src} SET city = CASE id WHEN 4 THEN NULL ELSE city END, "
        "name = CASE id WHEN 18 THEN 'HAL' ELSE name END WHERE id IN (2, 4, 18)"
    )
    world.insert(SCHEMA, [(9, "ida", "i"), (41, "newer", None)])

    third = h.load(expect_mode="INCREMENTAL")
    assert_clean(third, "third load")
    nine = versions_of(third.rows, id=9)
    assert [(r["name"], r[IS_DELETED], r[IS_CURRENT]) for r in nine] == [
        ("ida", True, False),
        ("ida", False, True),
    ]
    assert nine[0][VALID_TO] < nine[1][VALID_FROM], "gap while the key was deleted"
    assert len(versions_of(third.rows, id=2)) == 1, "identical rewrite adds no version"

    # ---- round 4: the source is overwritten with identical rows, except key 2
    world.sql(
        f"INSERT OVERWRITE {src} SELECT id, CASE WHEN id = 2 THEN 'BOB' ELSE name END, city "
        f"FROM {src}"
    )
    fourth = h.load(expect_mode="INCREMENTAL")
    assert_clean(fourth, "fourth load (overwrite)")
    assert (fourth.result.records_inserted, fourth.result.records_updated) == (1, 1)

    # ---- round 5: repeated execution, source unchanged
    fifth = h.load(expect_mode="UNCHANGED")
    assert_clean(fifth, "repeated execution")
    assert fifth.result.records_read == 0


def test_scd2_composite_key_history(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    """docs/load-types.md "Keys": "The business key is feed_specs.composite_key when that
    list is given"; "SCD_TYPE_2" rules per key.

    Adversarial composite keys whose concatenations collide (('a','bc') vs ('ab','c')),
    a key change of one component (('k','1') -> ('k','2')), a key deleted and re-inserted
    with other values between the runs (('z','z'): one new version, not a delete), and a
    key renamed onto a key deleted earlier in the same range (('a','c') -> ('ab','c')).
    """

    schema = "k1 STRING, k2 STRING, v INT"
    h = Scd2Harness(world, monkeypatch, key=("k1", "k2"))
    src = world.create_source(
        schema,
        [("a", "bc", 1), ("ab", "c", 2), ("k", "1", 3), ("z", "z", 4), ("a", "c", 5)],
    )
    assert_clean(h.load(expect_mode="INITIAL"), "initial")

    world.sql(f"UPDATE {src} SET v = 10 WHERE k1 = 'a' AND k2 = 'bc'")
    world.sql(f"UPDATE {src} SET k2 = '2' WHERE k1 = 'k' AND k2 = '1'")
    world.sql(f"DELETE FROM {src} WHERE k1 = 'z' OR (k1 = 'ab' AND k2 = 'c')")
    world.insert(schema, [("z", "z", 40)])
    world.sql(f"UPDATE {src} SET k1 = 'ab', k2 = 'c', v = 99 WHERE k1 = 'a' AND k2 = 'c'")
    second = h.load(expect_mode="INCREMENTAL")
    assert_clean(second, "second")
    rows = second.rows
    assert [r["v"] for r in versions_of(rows, k1="a", k2="bc")] == [1, 10]
    assert [r[IS_DELETED] for r in versions_of(rows, k1="k", k2="1")] == [True]
    assert [r["v"] for r in versions_of(rows, k1="k", k2="2")] == [3]
    assert [(r["v"], r[IS_DELETED]) for r in versions_of(rows, k1="z", k2="z")] == [
        (4, False),
        (40, False),
    ]
    assert [(r["v"], r[IS_DELETED]) for r in versions_of(rows, k1="ab", k2="c")] == [
        (2, False),
        (99, False),
    ]
    assert [r[IS_DELETED] for r in versions_of(rows, k1="a", k2="c")] == [True]
