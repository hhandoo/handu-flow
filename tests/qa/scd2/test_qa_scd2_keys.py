"""SCD_TYPE_2 business keys: missing, NULL and duplicate keys, and transient duplicates."""

from __future__ import annotations

import pytest
from hf_qa_helpers import World, latest_version, snapshot
from hf_qa_scd2_oracle import (
    DUPLICATE_KEY,
    IS_CURRENT,
    KEY_COLUMN_MISSING,
    NULL_KEY,
    Scd2Harness,
    assert_clean,
    multiset_diff,
    versions_of,
)

from handuflow.platform.exceptions import HanduflowError

SCHEMA = "id INT, name STRING"


def test_bad_keys_in_the_initial_snapshot_create_no_target(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """docs/load-types.md "Keys": "A key column missing from the source:
    KEY_COLUMN_MISSING. A null in any key column of the change set: NULL_KEY. The same
    key twice in an initial-load snapshot ...: DUPLICATE_KEY." and "The standard load
    sequence" step 3: "Any failure stops the load before anything is written."

    After each refused attempt the target does not exist; once the source is fixed, the
    initial load succeeds and matches the snapshot.
    """

    h = Scd2Harness(world, monkeypatch)
    src = world.create_source(SCHEMA, [(1, "a"), (None, "null key"), (2, "b")])

    with pytest.raises(HanduflowError) as missing:
        world.load("SCD_TYPE_2", primary_key="customer_id")
    assert missing.value.code == KEY_COLUMN_MISSING
    assert not h.target_exists()

    with pytest.raises(HanduflowError) as null:
        h.run()
    assert null.value.code == NULL_KEY
    assert not h.target_exists()

    world.sql(f"DELETE FROM {src} WHERE id IS NULL")
    world.insert(SCHEMA, [(2, "b again")])
    with pytest.raises(HanduflowError) as duplicate:
        h.run()
    assert duplicate.value.code == DUPLICATE_KEY
    assert not h.target_exists()

    world.sql(f"DELETE FROM {src} WHERE name = 'b again'")
    assert_clean(h.load(expect_mode="INITIAL"), "initial load after the fix")


def test_null_key_part_in_the_change_feed_leaves_the_target_untouched(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """docs/load-types.md "Keys": "A null in any key column of the change set: NULL_KEY";
    step 3: "Any failure stops the load before anything is written."

    Composite key (k1, k2): one commit inserts a row whose k2 is NULL -> NULL_KEY. The
    attempt adds no target commit, changes no row, and handuflow.sourceVersion stays.
    """

    schema = "k1 STRING, k2 INT, v STRING"
    h = Scd2Harness(world, monkeypatch, key=("k1", "k2"))
    world.create_source(schema, [("a", 1, "x"), ("a", 2, "y")])
    assert_clean(h.load(expect_mode="INITIAL"), "initial")
    before_rows, before_version = h.target_rows(), h.target_version()
    world.insert(schema, [("b", None, "null part"), ("c", 3, "fine")])
    with pytest.raises(HanduflowError) as null:
        h.run()
    assert null.value.code == NULL_KEY
    assert h.target_version() == before_version
    assert multiset_diff(before_rows, h.target_rows(), list(before_rows[0])) is None
    assert h.last_loaded() == h.loads[0].pinned


def test_duplicate_key_in_one_commit_is_refused(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """docs/load-types.md "Turning the change feed into one change per key": "Two such
    rows for one key in one commit is a DUPLICATE_KEY error"; step 3: "Any failure stops
    the load before anything is written."
    """

    h = Scd2Harness(world, monkeypatch)
    world.create_source(SCHEMA, [(1, "a"), (2, "b")])
    assert_clean(h.load(expect_mode="INITIAL"), "initial")
    before_rows, before_version = h.target_rows(), h.target_version()
    world.insert(SCHEMA, [(3, "c"), (3, "c twice")])
    with pytest.raises(HanduflowError) as duplicate:
        h.run()
    assert duplicate.value.code == DUPLICATE_KEY
    assert h.target_version() == before_version
    assert multiset_diff(before_rows, h.target_rows(), list(before_rows[0])) is None


def test_transient_duplicate_keys_between_loads_do_not_delete_live_keys(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Regression for QA defect C25 (fixed) (SCD_TYPE_2 manifestation).

    docs/load-types.md "SCD_TYPE_2": "These rules hold after every load: ... The current
    rows' business columns hold exactly the source snapshot at V, without the keys
    deleted at the source." The docs refuse a key twice only "in an initial-load
    snapshot, or twice in one source commit", so these commits are accepted.

    Between two loads, and never twice in one commit:
    - commit 1 inserts a second row for key 1, commit 2 deletes that extra row;
    - commit 3 renames key 3 to 2 (key 2 now has two rows), commit 4 deletes the
      original key-2 row.
    The snapshot at V has unique keys {1: 'a', 2: 'c'}, and key 1 never changed. The
    target's current rows must equal it: key 1 unchanged, key 2 a new version 'c',
    key 3 closed as deleted.
    """

    h = Scd2Harness(world, monkeypatch)
    src = world.create_source(SCHEMA, [(1, "a"), (2, "b"), (3, "c")])
    assert_clean(h.load(expect_mode="INITIAL"), "initial")

    world.insert(SCHEMA, [(1, "dup")])
    world.sql(f"DELETE FROM {src} WHERE name = 'dup'")
    world.sql(f"UPDATE {src} SET id = 2 WHERE id = 3")
    world.sql(f"DELETE FROM {src} WHERE name = 'b'")
    pinned = latest_version(world.spark, src)
    assert sorted((r["id"], r["name"]) for r in snapshot(world.spark, src, pinned)) == [
        (1, "a"),
        (2, "c"),
    ]

    h.run()
    rows = h.target_rows()
    current = sorted((r["id"], r["name"]) for r in rows if r[IS_CURRENT])
    assert current == [(1, "a"), (2, "c")], (
        f"current rows {current} != source snapshot at V {[(1, 'a'), (2, 'c')]}; "
        f"key 1 history {[(r['name'], r['__x_is_deleted']) for r in versions_of(rows, id=1)]}"
    )
