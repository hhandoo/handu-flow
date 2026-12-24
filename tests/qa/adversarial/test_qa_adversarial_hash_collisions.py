"""__x_row_hash: different rows must hash differently, identical rows identically.

docs/load-types.md "Metadata columns": "__x_row_hash: SHA-256 of the row's business
columns ... The row hash covers the business columns in sorted column-name order,
serialized with to_json." and "INCREMENTAL_CDC: An upsert for an existing key whose
__x_row_hash differs updates the business and metadata columns." / "SCD_TYPE_2: Upsert,
same hash as the current row: nothing." So the hash decides whether a change is applied:
two different rows with one hash lose an update, one row with two hashes creates spurious
updates and SCD2 versions.
"""

from __future__ import annotations

from collections import defaultdict
from decimal import Decimal

import pytest
from hf_qa_adversarial_data import NFC_CAFE, NFD_CAFE
from hf_qa_adversarial_oracle import (
    IS_CURRENT,
    ROW_HASH,
    RUN_ID,
    assert_documented_hashes,
    assert_exact_rows,
    data_operations,
    exact,
    overwrite_identical,
    read_rows,
    schema_of,
    utc,
)
from hf_qa_helpers import World, check_scd2_invariants, latest_version
from pyspark.sql import Row

# A payload without a key: APPEND_LOAD does not match on keys, so the hash covers only
# these columns and two rows that differ in one adversarial detail are hashed apart.
PAYLOAD_SCHEMA = (
    "txt STRING, i INT, d DOUBLE, dec DECIMAL(38,18), ts TIMESTAMP, "
    "arr ARRAY<STRING>, mp MAP<STRING, INT>, st STRUCT<a: INT, b: STRING>"
)
PAYLOAD_COLUMNS = ["txt", "i", "d", "dec", "ts", "arr", "mp", "st"]


def _p(
    txt=None, i=None, d=None, dec=None, ts=None, arr=None, mp=None, st=None
) -> tuple[object, ...]:
    return (txt, i, d, dec, ts, arr, mp, st)


NEAR_IDENTICAL = [
    # NULL vs '' vs whitespace-only vs NBSP vs the text "null"
    _p(),
    _p(txt=""),
    _p(txt=" "),
    _p(txt="\u00a0"),
    _p(txt="null"),
    # NFC vs NFD of the same text; trailing space
    _p(txt=NFC_CAFE),
    _p(txt=NFD_CAFE),
    _p(txt=NFC_CAFE + " "),
    # string "1" vs int 1 vs double 1.0 vs decimal 1 (to_json: "1" / 1 / 1.0 / 1.000...)
    _p(txt="1"),
    _p(i=1),
    _p(d=1.0),
    _p(dec=Decimal("1.000000000000000000")),
    # -0.0 vs 0.0, NaN vs Infinity vs the text "NaN"
    _p(d=0.0),
    _p(d=-0.0),
    _p(d=float("nan")),
    _p(d=float("inf")),
    _p(txt="NaN"),
    # decimals 1E-18 apart, timestamps 1 microsecond apart
    _p(dec=Decimal("0.000000000000000001")),
    _p(dec=Decimal("0.000000000000000002")),
    _p(ts=utc(2024, 1, 1, 0, 0, 0, 0)),
    _p(ts=utc(2024, 1, 1, 0, 0, 0, 1)),
    # to_json leaves null fields out: an empty struct, a struct of NULLs, a NULL struct;
    # [] vs [NULL] vs ['']; {} vs {'k': NULL} vs {'k': 0}
    _p(st=Row(a=None, b=None)),
    _p(st=Row(a=1, b=None)),
    _p(st=Row(a=None, b="1")),
    _p(arr=[]),
    _p(arr=[None]),
    _p(arr=[""]),
    _p(mp={}),
    _p(mp={"k": None}),
    _p(mp={"k": 0}),
    # values that look like JSON of another column
    _p(txt='{"i":1}'),
    _p(txt='"1"'),
    _p(arr=["a,b"]),
    _p(arr=["a", "b"]),
    _p(mp={"a": 1, "b": 2}),
    _p(mp={"a,b": 1}),
]


def test_near_identical_rows_hash_differently_and_duplicates_identically(world: World) -> None:
    """QA-REFUTES collision attempts on to_json semantics (null fields dropped, -0.0 vs 0.0,
    NaN, string "1" vs int 1, empty vs NULL nested values). docs/load-types.md "Metadata
    columns" (quoted in the module docstring).

    APPEND_LOAD (no key) of 36 rows that differ pairwise in exactly one adversarial detail,
    plus a second copy of every row: every distinct row gets a distinct hash, the copies get
    the same hash, each hash equals the documented hash, and the target holds the exact
    multiset of the source rows.
    """

    rows = NEAR_IDENTICAL + NEAR_IDENTICAL
    world.create_source(PAYLOAD_SCHEMA, rows)
    v = latest_version(world.spark, world.src())
    result = world.load("APPEND_LOAD")
    assert result.success and result.load_mode == "INITIAL"
    src = read_rows(world.spark, world.src(), v)
    tgt = read_rows(world.spark, world.tgt())
    assert_exact_rows(src, tgt, PAYLOAD_COLUMNS, label="APPEND near-identical")

    by_hash: dict[str, set[object]] = defaultdict(set)
    by_value: dict[object, set[str]] = defaultdict(set)
    for row in tgt:
        value = tuple(exact(row[c]) for c in PAYLOAD_COLUMNS)
        by_hash[row[ROW_HASH]].add(value)
        by_value[value].add(row[ROW_HASH])
    collisions = {h: vals for h, vals in by_hash.items() if len(vals) > 1}
    assert not collisions, f"distinct rows share a hash: {list(collisions.values())[:3]}"
    unstable = {v: hs for v, hs in by_value.items() if len(hs) > 1}
    assert not unstable, f"identical rows hash differently: {list(unstable)[:3]}"
    assert len(by_value) == len(NEAR_IDENTICAL)

    # The documented hash, recomputed in Python, for every row (rows have no key: match
    # each target row with the source rows of the same exact value).
    schema = schema_of(world.spark, world.src(), v)
    src_keyed = [dict(r, __qa_k=tuple(exact(r[c]) for c in PAYLOAD_COLUMNS)) for r in src]
    tgt_keyed = [dict(r, __qa_k=tuple(exact(r[c]) for c in PAYLOAD_COLUMNS)) for r in tgt]
    assert_documented_hashes(
        src_keyed, schema, tgt_keyed, ["__qa_k"], PAYLOAD_COLUMNS, label="near-identical"
    )


# ------------------------------------------------------------------------------ invalid UTF-8

LATIN1_SCHEMA = "id BIGINT, name STRING"


@pytest.mark.xfail(
    strict=True,
    raises=AssertionError,
    reason="NEW-adversarial-2 (open by the owner's decision of 2026-12-24): Delta's change feed returns invalid UTF-8 as U+FFFD",
)
@pytest.mark.parametrize("load_type", ["INCREMENTAL_CDC", "SCD_TYPE_2"])
def test_update_between_two_invalid_utf8_strings_is_applied(world: World, load_type: str) -> None:
    """QA-DEFECT NEW-adversarial-2. docs/load-types.md "INCREMENTAL_CDC": "After every load,
    the target's business columns hold exactly the source snapshot at V"; "SCD_TYPE_2: The
    current rows' business columns hold exactly the source snapshot at V".

    A STRING column holding Latin-1 bytes (not valid UTF-8, e.g. 'caf\\xe9' from a binary
    cast) is updated to other Latin-1 bytes ('caf\\xe8'). Spark keeps the two values
    distinct (they compare unequal and are stored byte for byte), but to_json decodes both
    to 'caf\\ufffd', so both rows get the same __x_row_hash and the MERGE treats the update
    as "same hash: nothing". The check compares the stored bytes (hex) of source and target.
    """

    spark = world.spark
    world.create_source(LATIN1_SCHEMA)
    world.sql(
        f"INSERT INTO {world.src()} VALUES "
        f"(1, CAST(X'636166E9' AS STRING)), (2, CAST(X'FF' AS STRING)), (3, 'plain')"
    )
    assert world.load(load_type, run_id="run-1").success
    assert (
        spark.sql("SELECT CAST(X'636166E9' AS STRING) = CAST(X'636166E8' AS STRING)").first()[0]
        is False
    )
    world.sql(f"UPDATE {world.src()} SET name = CAST(X'636166E8' AS STRING) WHERE id = 1")
    world.sql(f"UPDATE {world.src()} SET name = CAST(X'FE' AS STRING) WHERE id = 2")
    v = latest_version(spark, world.src())
    result = world.load(load_type, run_id="run-2")
    assert result.success and result.source_version == v

    location = spark.sql(f"DESCRIBE DETAIL {world.src()}").first()["location"]
    source_hex = {
        r["id"]: r["h"]
        for r in spark.read.format("delta")
        .option("versionAsOf", v)
        .load(location)
        .selectExpr("id", "hex(CAST(name AS BINARY)) AS h")
        .collect()
    }
    target = spark.table(world.tgt())
    if load_type == "SCD_TYPE_2":
        target = target.where(IS_CURRENT)
    target_hex = {
        r["id"]: r["h"] for r in target.selectExpr("id", "hex(CAST(name AS BINARY)) AS h").collect()
    }
    assert source_hex == {1: "636166E8", 2: "FE", 3: "706C61696E"}
    assert target_hex == source_hex, "an update between two invalid UTF-8 strings was lost"


# ------------------------------------------------------------------------------ map keys

MAP_KEY_CASES = {
    "binary": ("MAP<BINARY, INT>", "map(X'01', 1, X'02', 2)"),
    "array": ("MAP<ARRAY<STRING>, INT>", "map(array('a', 'b'), 1)"),
    "struct": ("MAP<STRUCT<x: STRING, y: INT>, INT>", "map(named_struct('x', 'p', 'y', 1), 1)"),
}


@pytest.mark.parametrize("case", sorted(MAP_KEY_CASES))
def test_identical_rows_with_non_string_map_keys_hash_the_same_across_reads(
    world: World, case: str
) -> None:
    """Regression for QA defect NEW-adversarial-1 (fixed). docs/load-types.md "SCD_TYPE_2": "Upsert, same hash as
    the current row: nothing" and "History has one version per key per load"; the hash is
    "SHA-256 of the row's business columns" (a function of the row's values).

    A MAP whose key type is BINARY, ARRAY or STRUCT is serialized by to_json with the JVM
    object's toString as the key (e.g. "[B@6178a246",
    "org.apache.spark.sql.vectorized.ColumnarArray@14ec8af4"): an identity hash that
    differs on every read. An identical rewrite of the source (delete + insert of the same
    rows) must not create new SCD2 versions; with such a column every key gets one.
    """

    spark = world.spark
    type_sql, value_sql = MAP_KEY_CASES[case]
    world.create_source(f"id BIGINT, label STRING, m {type_sql}")
    world.sql(
        f"INSERT INTO {world.src()} SELECT id, concat('row ', id), {value_sql} FROM range(1, 4)"
    )
    assert world.load("SCD_TYPE_2", run_id="run-1").success
    before = read_rows(spark, world.tgt())
    t1 = latest_version(spark, world.tgt())
    overwrite_identical(world)
    result = world.load("SCD_TYPE_2", run_id="run-2")
    assert result.success
    after = read_rows(spark, world.tgt())
    assert check_scd2_invariants(after, ["id"]) == []
    assert len(after) == len(before) == 3, (
        f"identical rows produced {len(after) - len(before)} new SCD2 versions"
    )
    assert {r[RUN_ID] for r in after} == {"run-1"}
    assert sorted(r[ROW_HASH] for r in after) == sorted(r[ROW_HASH] for r in before)
    assert data_operations(spark, world.tgt(), t1) in (
        [],
        ["MERGE", "SET TBLPROPERTIES"],
        ["SET TBLPROPERTIES"],
    )
