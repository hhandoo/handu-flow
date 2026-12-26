"""Adversarial keys: duplicate records, adversarial composite keys, NULL key components,
duplicate composite keys, highly skewed keys and out-of-order business timestamps.

docs/load-types.md "Keys": "The business key is feed_specs.composite_key when that list is
given [...] INCREMENTAL_CDC and SCD_TYPE_2 match on the key and refuse bad keys: [...] A
null in any key column of the change set: NULL_KEY. The same key twice in an initial-load
snapshot, or twice in one source commit: DUPLICATE_KEY. APPEND_LOAD does not match on keys."
"Turning the change feed into one change per key": "Across commits: the change from the
highest commit version wins."
"""

from __future__ import annotations

import datetime as dt
from collections.abc import Callable
from decimal import Decimal

import pytest
from hf_qa_adversarial_data import (
    DEC18_MAX,
    DEC18_MIN,
    DEC18_TINY,
    EMOJI,
    NFC_CAFE,
    NFD_CAFE,
    TS_MAX,
    TS_MIN,
)
from hf_qa_adversarial_oracle import (
    IS_CURRENT,
    IS_DELETED,
    KEYED_TYPES,
    NULL_KEY,
    ROW_HASH,
    RUN_ID,
    assert_documented_hashes,
    assert_exact_rows,
    assert_unique_keys,
    overwrite_identical,
    read_rows,
    row_key,
    schema_of,
    utc,
)
from hf_qa_helpers import World, check_scd2_invariants, latest_version

from handuflow.platform.exceptions import HanduflowError

SetConf = Callable[[str, str | None], None]


def _current(world: World, load_type: str, key: list[str]) -> list[dict[str, object]]:
    rows = read_rows(world.spark, world.tgt())
    if load_type == "SCD_TYPE_2":
        assert check_scd2_invariants(rows, key) == []
        rows = [r for r in rows if r[IS_CURRENT]]
    assert_unique_keys(rows, key, label=load_type)
    return rows


# ------------------------------------------------------------------------------ duplicates

DUP_SCHEMA = "id BIGINT, txt STRING, d DOUBLE, mp MAP<STRING, INT>"
DUP_COLUMNS = ["id", "txt", "d", "mp"]
THE_DUPLICATE = (7, EMOJI, -0.0, {"k": None})


def _skewed_rows() -> list[tuple[object, ...]]:
    rows: list[tuple[object, ...]] = [THE_DUPLICATE] * 3000
    rows += [(1000 + n % 7, "hot", float(n % 3), None) for n in range(1500)]  # 7 ids, skewed
    rows += [(1, None, None, None), (2, "", 0.0, {}), (3, NFC_CAFE, float("nan"), {"a": 1})]
    rows += [(3, NFD_CAFE, float("nan"), {"a": 1})]  # same id, different text: not a duplicate
    return rows


@pytest.mark.parametrize("load_type", ["FULL_LOAD", "APPEND_LOAD"])
def test_duplicate_and_skewed_records_are_kept_exactly(world: World, load_type: str) -> None:
    """docs/load-types.md: FULL_LOAD "An exact copy of the source"; APPEND_LOAD "Every row
    ever added to the source" and "APPEND_LOAD does not match on keys".

    4,504 rows: 3,000 copies of one adversarial row (ZWJ emoji, -0.0, a map with a NULL
    value), 1,500 rows over 7 ids (skewed), and adversarial singles. The target holds the
    exact multiset; every copy has the same documented hash. APPEND_LOAD then gets 1,000
    more copies in one commit and appends exactly those.
    """

    spark = world.spark
    world.create_source(DUP_SCHEMA, _skewed_rows())
    v1 = latest_version(spark, world.src())
    assert world.load(load_type, run_id="run-1").success
    src = read_rows(spark, world.src(), v1)
    tgt = read_rows(spark, world.tgt())
    assert len(src) == 4504
    assert_exact_rows(src, tgt, DUP_COLUMNS, label=load_type)
    copies = [r for r in tgt if r["id"] == 7]
    assert len(copies) == 3000 and len({r[ROW_HASH] for r in copies}) == 1
    schema = schema_of(spark, world.src(), v1)
    keyed = [dict(r, __k=row_key(r, DUP_COLUMNS)) for r in src]
    assert_documented_hashes(
        keyed, schema, [dict(r, __k=row_key(r, DUP_COLUMNS)) for r in tgt], ["__k"], DUP_COLUMNS
    )
    if load_type == "FULL_LOAD":
        return
    world.insert(DUP_SCHEMA, [THE_DUPLICATE] * 1000)
    v2 = latest_version(spark, world.src())
    r2 = world.load(load_type, run_id="run-2")
    assert r2.success and r2.records_inserted == 1000
    tgt2 = read_rows(spark, world.tgt())
    assert_exact_rows(
        src + [r for r in read_rows(spark, world.src(), v2) if r["id"] == 7][:1000],
        tgt2,
        DUP_COLUMNS,
        label="APPEND duplicates",
    )


# ------------------------------------------------------------------------------ composite keys

CK_SCHEMA = "k_txt STRING, k_ts TIMESTAMP, k_dec DECIMAL(38,18), payload STRING, n INT"
CK = ["k_txt", "k_ts", "k_dec"]
CK_COLUMNS = [*CK, "payload", "n"]
KEY_TEXTS = ["", " ", "\u00a0", NFC_CAFE, NFD_CAFE, EMOJI, "a", "A", "a "]


def _ck_rows() -> list[tuple[object, ...]]:
    rows = []
    n = 0
    for text in KEY_TEXTS:
        for ts in (TS_MIN, TS_MAX):
            for dec in (DEC18_MIN, DEC18_MAX, DEC18_TINY):
                rows.append((text, ts, dec, f"p{n}", n))
                n += 1
    return rows


@pytest.mark.parametrize("load_type", KEYED_TYPES)
def test_adversarial_composite_keys_match_exactly(
    world: World, set_conf: SetConf, load_type: str
) -> None:
    """docs/load-types.md "Keys" (module docstring); "INCREMENTAL_CDC": "After every load,
    the target's business columns hold exactly the source snapshot at V"; "SCD_TYPE_2" rules.

    54 composite keys (k_txt in '', ' ', NBSP, NFC, NFD, ZWJ emoji, 'a', 'A', 'a ';
    k_ts at 0001-01-01 / 9999-12-31; k_dec at DECIMAL(38,18) min / max / 1E-18), none NULL
    and all distinct (NFC and NFD forms of one text are different keys). Load 2 updates the
    payload of the NFD and '' keys only, deletes the emoji keys and inserts an NBSP+tiny key
    with TS_MAX - 1 us: exactly those keys change. Load 3 runs in Asia/Kolkata after an
    identical rewrite: nothing changes (TIMESTAMP key components match across time zones).
    """

    spark = world.spark
    set_conf("spark.sql.session.timeZone", "UTC")
    world.create_source(CK_SCHEMA, _ck_rows())
    v1 = latest_version(spark, world.src())
    assert world.load(load_type, run_id="run-1", composite_key=CK).success
    assert_exact_rows(read_rows(spark, world.src(), v1), _current(world, load_type, CK), CK_COLUMNS)

    world.sql(
        f"UPDATE {world.src()} SET payload = concat(payload, '!'), n = -n "
        f"WHERE k_txt IN ('{NFD_CAFE}', '')"
    )
    world.sql(f"DELETE FROM {world.src()} WHERE k_txt = '{EMOJI}'")
    world.insert(
        CK_SCHEMA, [("\u00a0", TS_MAX - dt.timedelta(microseconds=1), DEC18_TINY, "new", 99)]
    )
    v2 = latest_version(spark, world.src())
    r2 = world.load(load_type, run_id="run-2", composite_key=CK)
    assert r2.success and r2.source_version == v2
    src2 = read_rows(spark, world.src(), v2)
    current = _current(world, load_type, CK)
    assert_exact_rows(src2, current, CK_COLUMNS, label=f"{load_type} load 2")
    assert_documented_hashes(src2, schema_of(spark, world.src(), v2), current, CK, CK_COLUMNS)
    touched = sorted((r["k_txt"], r["n"]) for r in current if r[RUN_ID] == "run-2")
    expected_touched = sorted(
        (r["k_txt"], r["n"]) for r in src2 if r["k_txt"] in (NFD_CAFE, "") or r["n"] == 99
    )
    assert touched == expected_touched and len(touched) == 13
    if load_type == "SCD_TYPE_2":
        rows = read_rows(spark, world.tgt())
        deleted = [r for r in rows if r[IS_DELETED]]
        assert len(deleted) == 6 and {r["k_txt"] for r in deleted} == {EMOJI}
    else:
        assert (r2.records_inserted, r2.records_updated, r2.records_deleted) == (1, 12, 6)

    before = read_rows(spark, world.tgt())
    set_conf("spark.sql.session.timeZone", "Asia/Kolkata")
    overwrite_identical(world)
    assert world.load(load_type, run_id="run-3", composite_key=CK).success
    after = read_rows(spark, world.tgt())
    assert "run-3" not in {r[RUN_ID] for r in after}
    assert_exact_rows(before, after, list(before[0].keys()), label="IST identical rewrite")


@pytest.mark.parametrize("load_type", KEYED_TYPES)
def test_null_composite_key_component_is_refused(world: World, load_type: str) -> None:
    """docs/load-types.md "Keys": "A null in any key column of the change set: NULL_KEY."
    "Check preconditions [...] Any failure stops the load before anything is written."

    '' and whitespace components are not NULL and load. An initial snapshot with one row
    whose k_dec is NULL fails with NULL_KEY and creates no target; after a good initial
    load, a commit inserting a row whose k_ts is NULL fails with NULL_KEY and the target
    keeps its data and handuflow.sourceVersion.
    """

    spark = world.spark
    world.create_source(
        CK_SCHEMA, [("", TS_MIN, DEC18_TINY, "ok", 1), (" ", TS_MAX, None, "bad", 2)]
    )
    with pytest.raises(HanduflowError) as caught:
        world.load(load_type, composite_key=CK)
    assert caught.value.code == NULL_KEY
    assert not spark.catalog.tableExists(world.tgt())

    world.sql(f"DELETE FROM {world.src()} WHERE k_dec IS NULL")
    assert world.load(load_type, run_id="run-1", composite_key=CK).success
    before = read_rows(spark, world.tgt())
    t1 = latest_version(spark, world.tgt())
    world.insert(CK_SCHEMA, [("\t", None, DEC18_MAX, "bad", 3)])
    with pytest.raises(HanduflowError) as caught:
        world.load(load_type, run_id="run-2", composite_key=CK)
    assert caught.value.code == NULL_KEY
    assert latest_version(spark, world.tgt()) == t1
    assert_exact_rows(before, read_rows(spark, world.tgt()), list(before[0].keys()))


# ------------------------------------------------------------------------------ skew

SKEW_SCHEMA = "region STRING, n INT, amount DECIMAL(38,0), note STRING"


@pytest.mark.parametrize("load_type", KEYED_TYPES)
def test_highly_skewed_composite_key_prefix(world: World, load_type: str) -> None:
    """docs/load-types.md "INCREMENTAL_CDC" / "SCD_TYPE_2" (exact state after every load).

    5,000 keys (region, n): 4,000 share region 'HOT' (80 % skew), 1,000 regions have one
    key each. One MERGE commit updates 2,000 HOT keys (DECIMAL(38,0) amounts near the
    limit), one commit deletes 500 HOT keys and one inserts 500 new HOT keys: the target
    (current rows) equals the source at V and exactly 3,000 keys were touched.
    """

    spark = world.spark
    big = 10**37
    rows = [("HOT", n, Decimal(big + n), "h") for n in range(4000)]
    rows += [(f"cold-{n}", 0, Decimal(-n), None) for n in range(1000)]
    world.create_source(SKEW_SCHEMA, rows)
    key = ["region", "n"]
    assert world.load(load_type, run_id="run-1", composite_key=key).success
    world.sql(
        f"UPDATE {world.src()} SET amount = amount * 9, note = 'u' "
        f"WHERE region = 'HOT' AND n < 2000"
    )
    world.sql(f"DELETE FROM {world.src()} WHERE region = 'HOT' AND n >= 3500")
    world.insert(SKEW_SCHEMA, [("HOT", 4000 + n, Decimal(-big - n), "i") for n in range(500)])
    v = latest_version(spark, world.src())
    r2 = world.load(load_type, run_id="run-2", composite_key=key)
    assert r2.success
    columns = ["region", "n", "amount", "note"]
    current = _current(world, load_type, key)
    assert_exact_rows(read_rows(spark, world.src(), v), current, columns, label="skew")
    assert sum(1 for r in current if r[RUN_ID] == "run-2") == 2500
    if load_type == "INCREMENTAL_CDC":
        assert (r2.records_inserted, r2.records_updated, r2.records_deleted) == (500, 2000, 500)
    else:
        assert len(read_rows(spark, world.tgt())) == 5000 + 2000 + 500


# ------------------------------------------------------------------------------ out of order

EVENT_SCHEMA = "id BIGINT, event_ts TIMESTAMP, status STRING"


@pytest.mark.parametrize("load_type", KEYED_TYPES)
def test_out_of_order_business_timestamps_do_not_reorder_changes(
    world: World, load_type: str
) -> None:
    """docs/load-types.md "Turning the change feed into one change per key": "Across
    commits: the change from the highest commit version wins." "History has one version per
    key per load. Several changes to a key between two runs become a single new version."

    Between two loads key 1 is updated twice: first to event_ts 2024-06-01 ('newer'), then
    in a later commit to event_ts 2023-01-01 ('late-arriving'); key 2 is deleted and then
    re-inserted with an event_ts older than its first one; key 3 gets an event_ts in 0001.
    The target follows commit order (the source snapshot at V), never the business
    timestamps; SCD2 adds exactly one version for each of keys 1, 2 and 3.
    """

    spark = world.spark
    world.create_source(
        EVENT_SCHEMA,
        [(1, utc(2024, 1, 1), "first"), (2, utc(2024, 1, 1), "first"), (3, utc(2024, 1, 1), "x")],
    )
    assert world.load(load_type, run_id="run-1").success
    world.sql(
        f"UPDATE {world.src()} SET event_ts = TIMESTAMP'2024-06-01 00:00:00Z', status = 'newer' WHERE id = 1"
    )
    world.sql(
        f"UPDATE {world.src()} SET event_ts = TIMESTAMP'2023-01-01 00:00:00Z', status = 'late-arriving' WHERE id = 1"
    )
    world.sql(f"DELETE FROM {world.src()} WHERE id = 2")
    world.insert(EVENT_SCHEMA, [(2, utc(2020, 1, 1), "reinserted-older")])
    world.sql(f"UPDATE {world.src()} SET event_ts = TIMESTAMP'0001-01-01 00:00:00Z' WHERE id = 3")
    v = latest_version(spark, world.src())
    assert world.load(load_type, run_id="run-2").success
    current = _current(world, load_type, ["id"])
    expected = read_rows(spark, world.src(), v)
    assert {r["id"]: r["status"] for r in expected} == {
        1: "late-arriving",
        2: "reinserted-older",
        3: "x",
    }
    assert_exact_rows(expected, current, ["id", "event_ts", "status"], label=load_type)
    if load_type == "SCD_TYPE_2":
        rows = read_rows(spark, world.tgt())
        assert len(rows) == 6, "one new version per changed key per load"
        assert not any(r[IS_DELETED] for r in rows)
