"""INCREMENTAL_CDC key defects and their boundaries: C25, C28, C31 (change-feed path), C32.

docs/load-types.md, "Keys": "INCREMENTAL_CDC and SCD_TYPE_2 match on the key and refuse
bad keys: KEY_COLUMN_MISSING, NULL_KEY, DUPLICATE_KEY (the same key twice in an
initial-load snapshot, or twice in one source commit)."; "INCREMENTAL_CDC": "After every
load, the target's business columns hold exactly the source snapshot at V."
"""

from __future__ import annotations

from hf_qa_cdc_oracle import CdcChecker, expect_error
from hf_qa_helpers import World

from handuflow.platform.exceptions import LoadErrors

SCHEMA = "id INT, name STRING, qty INT"
ROWS = [(i, f"n{i}", i * 10) for i in range(1, 11)]


def test_c25_duplicate_key_built_across_commits_is_not_loaded_silently(world: World) -> None:
    """Regression for QA defect C25 (fixed). Invariant, not stated in docs: "After every load, the target's
    business columns hold exactly the source snapshot at V" (docs/load-types.md,
    "INCREMENTAL_CDC") cannot hold when the source at V holds one key twice, so such a
    load must not succeed. The same source state is refused with DUPLICATE_KEY by the
    initial load ("The same key twice in an initial-load snapshot"). Here the second row
    for key 2 arrives in a later commit than the first.
    """

    world.create_source(SCHEMA, ROWS)
    checker = CdcChecker(world)
    checker.load(expect_mode="INITIAL")
    world.insert(SCHEMA, [(2, "second-row-for-2", 0)])

    expect_error(checker, LoadErrors.DUPLICATE_KEY)


def test_c25_transient_duplicate_across_commits_deletes_a_live_key(world: World) -> None:
    """Regression for QA defect C25 (fixed). docs/load-types.md, "INCREMENTAL_CDC": "After every load, the
    target's business columns hold exactly the source snapshot at V." The source holds
    unique keys at L and at V: commit 1 appends a second row for key 2, commit 2 deletes
    that row again. The source at V equals the source at L, so a successful load must
    leave the target equal to it. (A DUPLICATE_KEY failure would be acceptable too; a
    silent loss of key 2 is not.)
    """

    world.create_source(SCHEMA, ROWS)
    checker = CdcChecker(world)
    checker.load(expect_mode="INITIAL")
    world.insert(SCHEMA, [(2, "transient", 0)])
    world.sql(f"DELETE FROM {checker.src} WHERE name = 'transient'")
    assert checker.source_rows() == sorted(ROWS, key=repr)

    checker.load_or_refuse([LoadErrors.DUPLICATE_KEY], expect_mode="INCREMENTAL")


def test_c25_key_change_into_an_existing_key_and_back_deletes_a_live_key(world: World) -> None:
    """Regression for QA defect C25 (fixed). docs/load-types.md, "INCREMENTAL_CDC": "After every load, the
    target's business columns hold exactly the source snapshot at V." Commit 1 moves id 1
    onto the existing key 2 (UPDATE SET id = 2 WHERE id = 1), commit 2 moves it back.
    The source at V equals the source at L (unique keys), so a successful load must
    leave the target equal to it. (DUPLICATE_KEY would be acceptable; losing key 2 is
    not.)
    """

    world.create_source(SCHEMA, ROWS)
    checker = CdcChecker(world)
    checker.load(expect_mode="INITIAL")
    world.sql(f"UPDATE {checker.src} SET id = 2 WHERE id = 1")
    world.sql(f"UPDATE {checker.src} SET id = 1 WHERE name = 'n1'")
    assert checker.source_rows() == sorted(ROWS, key=repr)

    checker.load_or_refuse([LoadErrors.DUPLICATE_KEY], expect_mode="INCREMENTAL")


def test_c28_bad_key_commit_keeps_failing_after_the_source_is_fixed(world: World) -> None:
    """QA-REFUTES C28 as a contract violation (the mechanics reproduce; see the report).

    docs/load-types.md, "Keys": NULL_KEY for "a null in any key column of the change set"
    and DUPLICATE_KEY for "the same key twice ... in one source commit". The bad commit
    stays in the range L+1..V after the source is fixed, so every later run fails the same
    way, and the target is never written. The contract defines the errors over the change
    range, so this is the documented behaviour; ERROR_CODES.md gives no recovery for
    HF-LOAD-017/018. For INCREMENTAL_CDC, dropping the target is lossless (the target
    is only the current state): the next run is an initial load equal to the source at V.
    """

    world.create_source(SCHEMA, ROWS)
    checker = CdcChecker(world)
    checker.load(expect_mode="INITIAL")
    world.insert(SCHEMA, [(None, "no-key", 0)])
    expect_error(checker, LoadErrors.NULL_KEY)
    world.sql(f"DELETE FROM {checker.src} WHERE id IS NULL")
    expect_error(checker, LoadErrors.NULL_KEY)

    world.create_source(SCHEMA, ROWS, name="src2")
    dup = CdcChecker(world, source="src2", target="tgt2")
    dup.load(expect_mode="INITIAL")
    world.insert(SCHEMA, [(4, "dup-a", 1), (4, "dup-b", 2)], name="src2")
    world.sql(f"DELETE FROM {dup.src} WHERE name LIKE 'dup-%'")
    assert dup.source_rows() == sorted(ROWS, key=repr)
    expect_error(dup, LoadErrors.DUPLICATE_KEY)

    world.sql(f"DROP TABLE {checker.tgt}")
    checker.load(expect_mode="INITIAL")


def test_c32_key_column_named_count(world: World) -> None:
    """Regression for QA defect C32 (fixed). docs/load-types.md, "Keys": the business key is
    [feed_specs.primary_key]; only names starting with __x_ and the three change feed
    names are reserved ("Preconditions", RESERVED_COLUMN), so `count` is a valid key
    column. The initial and the incremental load must work and keep the target equal to
    the source.
    """

    schema = "count INT, name STRING"
    world.create_source(schema, [(1, "a"), (2, "b"), (3, "c")])
    checker = CdcChecker(world, key=("count",))
    checker.load(expect_mode="INITIAL")
    world.sql(f"UPDATE {checker.src} SET name = 'B' WHERE `count` = 2")
    world.insert(schema, [(4, "d")])
    checker.load(expect_mode="INCREMENTAL")


def test_c31_working_column_names_collide_with_business_columns(world: World) -> None:
    """Regression for QA defect C31 (fixed). docs/load-types.md, "Metadata columns": "Business columns are all
    source columns except the reserved ones", and only __x_* and the change feed names
    are reserved. Source columns named __hf_rank and __hf_is_upsert are business columns:
    after an incremental load the target must hold their source values (and the hash
    must cover the real values).
    """

    schema = "id INT, __hf_rank STRING, __hf_is_upsert STRING"
    world.create_source(schema, [(1, "r1", "u1"), (2, "r2", "u2")])
    checker = CdcChecker(world)
    checker.load(expect_mode="INITIAL")
    world.sql(
        f"UPDATE {checker.src} SET __hf_rank = 'r1-new', __hf_is_upsert = 'u1-new' WHERE id = 1"
    )
    world.insert(schema, [(3, "r3", "u3")])
    checker.load(expect_mode="INCREMENTAL")
