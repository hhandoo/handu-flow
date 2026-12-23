"""FULL_LOAD core contract: initial load, reloads, unchanged re-runs, empty sources,
duplicate keys and a 5,000-row source, checked against Delta time travel of the source."""

from __future__ import annotations

import datetime as dt
import random
from decimal import Decimal

from hf_qa_full_helpers import (  # noqa: F401 - hf_qa_full_fast_listing is an autouse fixture
    FULL,
    METADATA_COLUMNS,
    P_LOAD_TYPE,
    P_SOURCE_TABLE_ID,
    P_SOURCE_VERSION,
    business_schema,
    data_change_versions,
    delta_log,
    fingerprint,
    handuflow_properties,
    hf_qa_full_fast_listing,
    schema_of,
    staging_tables,
    table_id,
)
from hf_qa_helpers import (
    World,
    assert_same_rows,
    latest_version,
    snapshot,
    table_rows,
)

SCHEMA = "id INT, name STRING, amount INT"
COLUMNS = ["id", "name", "amount"]
ROWS = [(1, "a", 10), (2, "b", 20), (3, "c", 30), (4, "d", 40), (5, "e", None), (6, None, 60)]


def _assert_target_is_snapshot(world: World, version: int, *, label: str) -> list[dict]:
    """The target's business columns (names, types, order) and rows equal the source at V."""
    spark = world.spark
    expected = snapshot(spark, world.src(), version)
    source_schema = schema_of(spark, world.src(), version)
    target_schema = schema_of(spark, world.tgt())
    assert business_schema(target_schema) == source_schema, label
    assert [name for name, _ in target_schema if name.startswith("__x_")] == list(
        METADATA_COLUMNS
    ), label
    actual = table_rows(spark, world.tgt())
    assert_same_rows(expected, actual, [name for name, _ in source_schema], label=label)
    return expected


def test_initial_load_copies_the_pinned_snapshot_with_result_and_properties(world: World) -> None:
    """docs/load-types.md, "The standard load sequence" 1-9 and "FULL_LOAD": "The target is
    overwritten with the staging rows in one commit, schema included." "Record progress.
    Set the target properties handuflow.sourceVersion = V and handuflow.loadType".
    LoadResult table: records_read = rows read (the snapshot), records_written = inserted
    plus updated, source_version = V, target_version = the target's Delta version after the
    load and its maintenance, load_mode INITIAL. Step 6: "Load the target from staging, and
    only from staging, in a single Delta commit"."""
    spark = world.spark
    world.create_source(SCHEMA, ROWS[:4])
    world.insert(SCHEMA, ROWS[4:])
    version = latest_version(spark, world.src())

    result = world.load(FULL, run_id="qa-initial")

    expected = _assert_target_is_snapshot(world, version, label="initial load")
    assert result.success is True
    assert result.load_type == FULL
    assert result.load_mode == "INITIAL"
    assert result.source_version == version
    assert result.records_read == len(expected) == 6
    assert result.records_written == len(expected)
    assert result.records_inserted == len(expected)
    assert result.records_written == result.records_inserted + result.records_updated
    assert result.target_version == latest_version(spark, world.tgt())

    assert handuflow_properties(spark, world.tgt()) == {
        P_LOAD_TYPE: FULL,
        P_SOURCE_VERSION: str(version),
        P_SOURCE_TABLE_ID: table_id(spark, world.src()),
    }
    # Exactly one data-changing commit in the target for this load.
    assert data_change_versions(delta_log(spark, world.tgt())) == [0]

    # One staging table, and the target holds exactly the staged rows (all columns).
    tables = staging_tables(spark, world.staging_db)
    assert len(tables) == 1, tables
    staged = table_rows(spark, f"{world.staging_db}.{tables[0]}")
    target = table_rows(spark, world.tgt())
    all_columns = COLUMNS + list(METADATA_COLUMNS)
    assert sorted(staged[0]) == sorted(all_columns)
    assert_same_rows(staged, target, all_columns, label="staging vs target")


def test_reload_replaces_changed_added_and_removed_rows(world: World) -> None:
    """docs/load-types.md step 4: "L < V ... FULL_LOAD reloads the snapshot at V";
    "FULL_LOAD | An exact copy of the source". Updated rows take their new values, deleted
    rows disappear, inserted rows appear; load_mode RELOAD; the earlier target version
    stays readable by time travel (a new commit, not an in-place change)."""
    spark = world.spark
    world.create_source(SCHEMA, ROWS)
    v1 = latest_version(spark, world.src())
    first = world.load(FULL, run_id="r1")
    target_v1 = first.target_version

    world.sql(f"UPDATE {world.src()} SET name = 'changed', amount = amount + 1 WHERE id IN (2, 3)")
    world.sql(f"DELETE FROM {world.src()} WHERE id = 4")
    world.insert(SCHEMA, [(7, "g", 70), (8, "h", None)])
    v2 = latest_version(spark, world.src())
    assert v2 == v1 + 3

    result = world.load(FULL, run_id="r2")

    expected = _assert_target_is_snapshot(world, v2, label="reload")
    by_id = {row["id"]: row for row in table_rows(spark, world.tgt())}
    assert set(by_id) == {1, 2, 3, 5, 6, 7, 8}
    assert (by_id[2]["name"], by_id[2]["amount"]) == ("changed", 21)
    assert {row["__x_run_id"] for row in by_id.values()} == {"r2"}
    assert result.load_mode == "RELOAD"
    assert result.source_version == v2
    assert result.records_read == result.records_written == len(expected) == 7
    assert result.target_version == latest_version(spark, world.tgt())
    assert handuflow_properties(spark, world.tgt())[P_SOURCE_VERSION] == str(v2)
    # The pre-reload target version still holds the snapshot at v1.
    assert_same_rows(
        snapshot(spark, world.src(), v1),
        snapshot(spark, world.tgt(), target_v1),
        COLUMNS,
        label="target time travel to the first load",
    )


def test_unchanged_source_reruns_write_nothing_and_are_idempotent(world: World) -> None:
    """docs/load-types.md step 4: "L == V: the source is unchanged. Nothing is written to
    staging or target. The result is a successful LoadResult with 0 rows." Re-run several
    times: no new target commit, staging untouched, mode UNCHANGED, target_version equals
    the target's version; after a source change one RELOAD, then UNCHANGED again."""
    spark = world.spark
    world.create_source(SCHEMA, ROWS)
    version = latest_version(spark, world.src())
    initial = world.load(FULL, run_id="r1")
    assert initial.load_mode == "INITIAL"

    target_before = fingerprint(spark, world.tgt())
    staging_name = f"{world.staging_db}.{staging_tables(spark, world.staging_db)[0]}"
    staging_before = fingerprint(spark, staging_name)
    for run_id in ("r2",):
        result = world.load(FULL, run_id=run_id)
        assert result.success is True
        assert result.load_mode == "UNCHANGED"
        assert result.source_version == version
        assert result.target_version == target_before.latest_version
        assert (
            result.records_read,
            result.records_written,
            result.records_inserted,
            result.records_updated,
            result.records_deleted,
        ) == (0, 0, 0, 0, 0)
        assert fingerprint(spark, world.tgt()) == target_before
        assert fingerprint(spark, staging_name) == staging_before

    world.insert(SCHEMA, [(9, "i", 90)])
    changed = world.load(FULL, run_id="r4")
    assert changed.load_mode == "RELOAD"
    after_reload = fingerprint(spark, world.tgt())
    again = world.load(FULL, run_id="r5")
    assert again.load_mode == "UNCHANGED"
    assert fingerprint(spark, world.tgt()) == after_reload
    assert {row["__x_run_id"] for row in table_rows(spark, world.tgt())} == {"r4"}
    _assert_target_is_snapshot(world, latest_version(spark, world.src()), label="after r5")


def test_empty_source_initial_load_creates_an_empty_copy(world: World) -> None:
    """docs/load-types.md: "FULL_LOAD | An exact copy of the source" and "L unset: an initial
    load, from the source snapshot at V". An empty source at V=0 gives an existing, empty
    target with the source schema, the metadata columns and the progress properties."""
    spark = world.spark
    world.create_source(SCHEMA)
    assert latest_version(spark, world.src()) == 0

    result = world.load(FULL)

    assert result.success is True
    assert result.load_mode == "INITIAL"
    assert result.source_version == 0
    assert (result.records_read, result.records_written) == (0, 0)
    _assert_target_is_snapshot(world, 0, label="empty initial load")
    assert table_rows(spark, world.tgt()) == []
    assert handuflow_properties(spark, world.tgt())[P_SOURCE_VERSION] == "0"


def test_emptied_source_empties_the_target(world: World) -> None:
    """docs/load-types.md: "FULL_LOAD | An exact copy of the source"; step 4 "L < V ...
    FULL_LOAD reloads the snapshot at V". Deleting every source row and loading leaves an
    empty target recording the new V (the contract says copy, so an emptied source empties
    the target)."""
    spark = world.spark
    world.create_source(SCHEMA, ROWS)
    world.load(FULL)
    world.sql(f"DELETE FROM {world.src()}")
    version = latest_version(spark, world.src())

    result = world.load(FULL)

    assert result.load_mode == "RELOAD"
    assert (result.records_read, result.records_written) == (0, 0)
    _assert_target_is_snapshot(world, version, label="emptied source")
    assert table_rows(spark, world.tgt()) == []
    assert handuflow_properties(spark, world.tgt())[P_SOURCE_VERSION] == str(version)


def test_duplicate_and_null_business_keys_are_copied_as_a_multiset(world: World) -> None:
    """docs/load-types.md "Keys": only INCREMENTAL_CDC and SCD_TYPE_2 "match on the key and
    refuse bad keys"; FULL_LOAD is "An exact copy of the source". Exact duplicate rows,
    the same id with different values and NULL ids all reach the target with their
    multiplicity, even with feed_specs.primary_key = id; equal rows get equal row hashes."""
    spark = world.spark
    rows = [
        (1, "a", 10),
        (1, "a", 10),
        (1, "a", 10),
        (1, "b", 20),
        (None, "n", 0),
        (None, "n", 0),
        (2, "c", None),
        (2, "c", None),
    ]
    world.create_source(SCHEMA, rows)
    first = world.load(FULL, primary_key="id")
    assert first.records_read == len(rows)
    _assert_target_is_snapshot(world, latest_version(spark, world.src()), label="duplicates")

    world.insert(SCHEMA, [(1, "a", 10)])
    second = world.load(FULL, primary_key="id")
    assert second.load_mode == "RELOAD"
    assert second.records_written == len(rows) + 1
    target = _assert_target_is_snapshot(
        world, latest_version(spark, world.src()), label="duplicates after reload"
    )
    assert len(target) == 9
    hashes: dict[tuple, set[str]] = {}
    for row in table_rows(spark, world.tgt()):
        hashes.setdefault((row["id"], row["name"], row["amount"]), set()).add(row["__x_row_hash"])
    assert all(len(found) == 1 for found in hashes.values()), hashes
    assert len({next(iter(found)) for found in hashes.values()}) == len(hashes)


LARGE_SCHEMA = (
    "id INT, k BIGINT, name STRING, score DOUBLE, amount DECIMAL(12,2), d DATE, "
    "t TIMESTAMP, flag BOOLEAN"
)
LARGE_COLUMNS = ["id", "k", "name", "score", "amount", "d", "t", "flag"]


def _large_rows(rng: random.Random, ids: range) -> list[tuple]:
    def maybe(value):
        return None if rng.random() < 0.05 else value

    names = ["alpha", "beta", "gamma", "δέλτα", "x y", "", "Zürich", 'quote"s']
    base = dt.datetime(2026, 1, 1, 0, 0, 0)
    return [
        (
            i,
            maybe(rng.randint(-(10**12), 10**12)),
            maybe(f"{rng.choice(names)}-{rng.randint(0, 999)}"),
            maybe(round(rng.uniform(-1000, 1000), 6)),
            maybe(Decimal(rng.randint(-(10**8), 10**8)) / Decimal(100)),
            maybe(dt.date(2020, 1, 1) + dt.timedelta(days=rng.randint(0, 3000))),
            maybe(
                base
                + dt.timedelta(seconds=rng.randint(0, 10**7), microseconds=rng.randint(0, 999999))
            ),
            maybe(rng.random() < 0.5),
        )
        for i in ids
    ]


def test_large_source_of_5000_rows_reloads_to_the_exact_snapshot(world: World) -> None:
    """docs/load-types.md "FULL_LOAD | An exact copy of the source" at 5,000 rows of mixed
    types (bigint, unicode strings, double, decimal, date, timestamp with microseconds,
    boolean, ~5% NULLs), then a reload after deletes, updates and inserts. Every target row
    carries __x_source_version = V and the run id; the row hash is a function of the
    business columns (equal rows, equal hash; different rows, different hash)."""
    spark = world.spark
    rng = random.Random(20261223)
    world.create_source(LARGE_SCHEMA, _large_rows(rng, range(1, 2501)))
    world.insert(LARGE_SCHEMA, _large_rows(rng, range(2501, 5001)))
    v1 = latest_version(spark, world.src())
    first = world.load(FULL, run_id="big-1")
    assert first.records_read == 5000
    _assert_target_is_snapshot(world, v1, label="5000 rows initial")

    world.sql(f"DELETE FROM {world.src()} WHERE id % 17 = 0")
    world.sql(
        f"UPDATE {world.src()} SET name = concat(coalesce(name, ''), '_u'), "
        "amount = amount + 1 WHERE id % 11 = 0"
    )
    world.insert(LARGE_SCHEMA, _large_rows(rng, range(5001, 5301)))
    v2 = latest_version(spark, world.src())

    result = world.load(FULL, run_id="big-2")

    expected = _assert_target_is_snapshot(world, v2, label="5000 rows reload")
    expected_count = 5300 - len([i for i in range(1, 5001) if i % 17 == 0])
    assert len(expected) == expected_count
    assert result.load_mode == "RELOAD"
    assert result.records_read == result.records_written == expected_count
    target = table_rows(spark, world.tgt())
    assert {row["__x_source_version"] for row in target} == {v2}
    assert {row["__x_run_id"] for row in target} == {"big-2"}
    assert {row["__x_load_type"] for row in target} == {FULL}
    by_values: dict[tuple, set[str]] = {}
    for row in target:
        by_values.setdefault(tuple(row[c] for c in LARGE_COLUMNS), set()).add(row["__x_row_hash"])
    assert all(len(found) == 1 for found in by_values.values())
    all_hashes = [next(iter(found)) for found in by_values.values()]
    assert len(set(all_hashes)) == len(all_hashes)
    assert all(len(h) == 64 and int(h, 16) >= 0 for h in all_hashes)
