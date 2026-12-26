"""Adversarial values through all four load types: exact records, types, keys, metadata.

Dataset: hf_qa_adversarial_data (NULLs everywhere except the key, '', whitespace-only,
CJK / Arabic RTL / combining marks, NFC vs NFD, ZWJ emoji, 1 MiB strings, DECIMAL(38,18) and
DECIMAL(38,0) limits, BIGINT/INT limits, NaN, +/-Infinity, -0.0, FLOAT, TIMESTAMP and
TIMESTAMP_NTZ at 0001-01-01 / 9999-12-31, DATE limits, arrays, maps, nested structs, BINARY).

Every expected value is read from the source with Delta time travel; every expected
``__x_row_hash`` is recomputed by the plain-Python model of the documented hash
(hf_qa_adversarial_oracle.doc_row_hash), never by handu-flow.
"""

from __future__ import annotations

from typing import Any

import pytest
from hf_qa_adversarial_data import (
    ADV_COLUMNS,
    ADV_SCHEMA,
    DELETED_KEYS,
    counterpart_updates,
    initial_rows,
    new_rows,
)
from hf_qa_adversarial_oracle import (
    IS_CURRENT,
    IS_DELETED,
    LOAD_TYPE_COLUMN,
    LOAD_TYPES,
    METADATA_COLUMNS,
    ROW_HASH,
    RUN_ID,
    SCD2_COLUMNS,
    SOURCE_VERSION,
    assert_documented_hashes,
    assert_exact_rows,
    assert_types_match,
    assert_unique_keys,
    data_operations,
    doc_row_hash,
    overwrite_identical,
    progress,
    read_rows,
    row_key,
    schema_of,
    upsert_source,
)
from hf_qa_helpers import World, check_scd2_invariants, latest_version

KEY = ["id"]


def _by_key(rows: list[dict[str, Any]]) -> dict[Any, dict[str, Any]]:
    return {row_key(row, KEY): row for row in rows}


def _check_common(
    world: World, load_type: str, source_version: int, target_rows: list[dict[str, Any]]
) -> None:
    """Types, column set, metadata columns and progress properties of the target."""

    spark = world.spark
    source_schema = schema_of(spark, world.src(), source_version)
    target_schema = schema_of(spark, world.tgt())
    assert_types_match(source_schema, target_schema, ADV_COLUMNS, label=load_type)
    expected_columns = set(ADV_COLUMNS) | set(METADATA_COLUMNS)
    if load_type == "SCD_TYPE_2":
        expected_columns |= set(SCD2_COLUMNS)
    assert set(target_schema.fieldNames()) == expected_columns
    assert {row[LOAD_TYPE_COLUMN] for row in target_rows} == {load_type}
    assert all(len(row[ROW_HASH]) == 64 for row in target_rows)
    assert progress(spark, world.tgt()) == (load_type, str(source_version))


@pytest.mark.parametrize("load_type", LOAD_TYPES)
def test_adversarial_values_survive_initial_incremental_and_identical_rewrite(
    world: World, load_type: str
) -> None:
    """docs/load-types.md: FULL_LOAD "An exact copy of the source"; APPEND_LOAD "Every row
    ever added to the source"; INCREMENTAL_CDC "After every load, the target's business
    columns hold exactly the source snapshot at V"; SCD_TYPE_2 "The current rows' business
    columns hold exactly the source snapshot at V" and the SCD2 invariants; "Metadata
    columns": __x_row_hash is the SHA-256 of the business columns in sorted column-name
    order serialized with to_json; __x_source_version is the commit the row came from (V for
    snapshot rows); "An upsert for an existing key with the same hash does nothing".

    Load 1 is an initial load of 15 adversarial rows. Load 2 follows one source MERGE that
    moves values to near-identical counterparts (NULL -> '', '' -> NULL, NFC -> NFD,
    -0.0 -> 0.0, NaN -> Infinity, DECIMAL max -> max - 1E-18, TIMESTAMP max - 1 us, a map
    value NULL -> 0), rewrites one key with identical values and inserts 3 keys, plus one
    DELETE of 2 keys. Load 3 follows an identical rewrite of the source (not for
    APPEND_LOAD, which re-appends an overwrite by design). Values are compared exactly
    (-0.0 differs from 0.0, decimals keep their scale, bytes, microseconds).
    """

    spark = world.spark
    world.create_source(ADV_SCHEMA, initial_rows())
    v1 = latest_version(spark, world.src())

    # ---- load 1: initial
    r1 = world.load(load_type, run_id="run-1")
    assert r1.success and r1.load_mode == "INITIAL" and r1.source_version == v1
    src1 = read_rows(spark, world.src(), v1)
    schema1 = schema_of(spark, world.src(), v1)
    tgt1 = read_rows(spark, world.tgt())
    _check_common(world, load_type, v1, tgt1)
    current1 = [r for r in tgt1 if r[IS_CURRENT]] if load_type == "SCD_TYPE_2" else tgt1
    assert_exact_rows(src1, current1, ADV_COLUMNS, label=f"{load_type} initial")
    assert_unique_keys(tgt1, KEY, label=load_type)
    assert_documented_hashes(src1, schema1, tgt1, KEY, ADV_COLUMNS, label=load_type)
    assert {row[SOURCE_VERSION] for row in tgt1} == {v1}
    assert {row[RUN_ID] for row in tgt1} == {"run-1"}
    hashes1 = [row[ROW_HASH] for row in tgt1]
    assert len(set(hashes1)) == len(hashes1), "distinct rows must hash differently"
    t1 = latest_version(spark, world.tgt())

    # ---- load 2: counterpart updates, an identical upsert, inserts, deletes
    v_merge = upsert_source(world, ADV_SCHEMA, counterpart_updates() + new_rows())
    world.sql(f"DELETE FROM {world.src()} WHERE id IN {DELETED_KEYS}")
    v2 = latest_version(spark, world.src())
    r2 = world.load(load_type, run_id="run-2")
    assert r2.success and r2.source_version == v2
    assert r2.load_mode == ("RELOAD" if load_type == "FULL_LOAD" else "INCREMENTAL")
    src2 = read_rows(spark, world.src(), v2)
    schema2 = schema_of(spark, world.src(), v2)
    tgt2 = read_rows(spark, world.tgt())
    _check_common(world, load_type, v2, tgt2)
    data_commits = [
        op for op in data_operations(spark, world.tgt(), t1) if op != "SET TBLPROPERTIES"
    ]
    assert len(data_commits) == 1, f"one data commit per load, got {data_commits}"

    old, new = _by_key(src1), _by_key(src2)
    old_hash = {k: doc_row_hash(r, schema1, ADV_COLUMNS) for k, r in old.items()}
    new_hash = {k: doc_row_hash(r, schema2, ADV_COLUMNS) for k, r in new.items()}
    changed = {k for k in old.keys() & new.keys() if old_hash[k] != new_hash[k]}
    inserted = new.keys() - old.keys()
    deleted = old.keys() - new.keys()
    # the dataset's own premise: 8 counterpart updates, 1 identical upsert, 3 new, 2 gone
    assert (len(changed), len(inserted), len(deleted)) == (8, 3, 2)
    assert (4,) not in changed  # key 4 was rewritten with identical values

    if load_type in ("FULL_LOAD", "INCREMENTAL_CDC"):
        assert_exact_rows(src2, tgt2, ADV_COLUMNS, label=f"{load_type} load 2")
        assert_unique_keys(tgt2, KEY, label=load_type)
        assert_documented_hashes(src2, schema2, tgt2, KEY, ADV_COLUMNS, label=load_type)
    if load_type == "FULL_LOAD":
        assert {row[SOURCE_VERSION] for row in tgt2} == {v2}
        assert {row[RUN_ID] for row in tgt2} == {"run-2"}
    if load_type == "INCREMENTAL_CDC":
        assert (r2.records_inserted, r2.records_updated, r2.records_deleted) == (3, 8, 2)
        for row in tgt2:
            k = row_key(row, KEY)
            touched = k in changed or k in inserted
            assert row[RUN_ID] == ("run-2" if touched else "run-1"), k
            assert row[SOURCE_VERSION] == (v_merge if touched else v1), k
    if load_type == "APPEND_LOAD":
        appended = [new[k] for k in inserted]
        assert_exact_rows(src1 + appended, tgt2, ADV_COLUMNS, label="APPEND load 2")
        assert_documented_hashes(
            src1 + appended, schema2, tgt2, KEY, ADV_COLUMNS, label="APPEND load 2"
        )
        assert sorted(row[SOURCE_VERSION] for row in tgt2) == sorted(
            [v1] * len(src1) + [v_merge] * len(appended)
        )
    if load_type == "SCD_TYPE_2":
        assert check_scd2_invariants(tgt2, KEY) == []
        current = [r for r in tgt2 if r[IS_CURRENT]]
        assert_exact_rows(src2, current, ADV_COLUMNS, label="SCD2 current rows")
        assert_unique_keys(current, KEY, label="SCD2 current")
        assert_documented_hashes(src2, schema2, current, KEY, ADV_COLUMNS, label="SCD2")
        closed = [r for r in tgt2 if not r[IS_CURRENT]]
        expected_closed = [old[k] for k in changed | deleted]
        assert_exact_rows(expected_closed, closed, ADV_COLUMNS, label="SCD2 closed versions")
        assert_documented_hashes(
            expected_closed, schema1, closed, KEY, ADV_COLUMNS, label="SCD2 closed"
        )
        assert {row_key(r, KEY) for r in closed if r[IS_DELETED]} == deleted
        assert len(tgt2) == len(old) + len(changed) + len(inserted)

    if load_type == "APPEND_LOAD":
        return

    # ---- load 3: identical rewrite of the source; nothing may change
    before = read_rows(spark, world.tgt())
    t2 = latest_version(spark, world.tgt())
    v3 = overwrite_identical(world)
    r3 = world.load(load_type, run_id="run-3")
    assert r3.success and r3.source_version == v3
    after = read_rows(spark, world.tgt())
    if load_type == "FULL_LOAD":
        assert_exact_rows(read_rows(spark, world.src(), v3), after, ADV_COLUMNS, label="FULL 3")
        assert sorted(r[ROW_HASH] for r in after) == sorted(r[ROW_HASH] for r in before)
        return
    assert_exact_rows(before, after, list(after[0].keys()), label=f"{load_type} identical rewrite")
    assert {r[RUN_ID] for r in after} == {r[RUN_ID] for r in before}
    assert "run-3" not in {r[RUN_ID] for r in after}
    ops = data_operations(spark, world.tgt(), t2)
    assert set(ops) <= {"MERGE", "SET TBLPROPERTIES"}, ops
