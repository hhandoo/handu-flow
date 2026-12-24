"""Duplicate composite keys: refused with DUPLICATE_KEY, near duplicates load.

docs/load-types.md "Keys": "INCREMENTAL_CDC and SCD_TYPE_2 match on the key and refuse bad
keys: [...] The same key twice in an initial-load snapshot, or twice in one source commit:
DUPLICATE_KEY." ERROR_CODES.md HF-LOAD-018 DUPLICATE_KEY.
"""

from __future__ import annotations

from decimal import Decimal

import pytest
from hf_qa_adversarial_data import DEC18_MAX, DEC18_MIN, DEC18_TINY, NFC_CAFE, NFD_CAFE, TS_MIN
from hf_qa_adversarial_oracle import (
    DUPLICATE_KEY,
    IS_CURRENT,
    KEYED_TYPES,
    assert_exact_rows,
    assert_unique_keys,
    read_rows,
    utc,
)
from hf_qa_helpers import World, check_scd2_invariants, latest_version

from handuflow.platform.exceptions import HanduflowError

CK_SCHEMA = "k_txt STRING, k_ts TIMESTAMP, k_dec DECIMAL(38,18), payload STRING, n INT"
CK = ["k_txt", "k_ts", "k_dec"]
CK_COLUMNS = [*CK, "payload", "n"]


def _current(world: World, load_type: str, key: list[str]) -> list[dict[str, object]]:
    rows = read_rows(world.spark, world.tgt())
    if load_type == "SCD_TYPE_2":
        assert check_scd2_invariants(rows, key) == []
        rows = [r for r in rows if r[IS_CURRENT]]
    assert_unique_keys(rows, key, label=load_type)
    return rows


@pytest.mark.parametrize("load_type", KEYED_TYPES)
def test_duplicate_composite_key_is_refused_but_near_duplicates_load(
    world: World, load_type: str
) -> None:
    """docs/load-types.md "Keys": "The same key twice in an initial-load snapshot, or twice
    in one source commit: DUPLICATE_KEY."

    An initial snapshot with one exact composite-key duplicate (NFC text, a 2024 timestamp,
    1E-18) fails with DUPLICATE_KEY and creates no target. Without it, the near duplicates
    (the NFD form, a trailing space, k_dec 2E-18, k_ts + 1 us) are distinct keys and all
    load.
    """

    spark = world.spark
    base_ts = utc(2024, 5, 1, 12, 0, 0)
    near = [
        (NFC_CAFE, base_ts, DEC18_TINY, "base", 1),
        (NFD_CAFE, base_ts, DEC18_TINY, "nfd", 2),
        (NFC_CAFE + " ", base_ts, DEC18_TINY, "space", 3),
        (NFC_CAFE, base_ts, Decimal("0.000000000000000002"), "dec", 4),
        (NFC_CAFE, utc(2024, 5, 1, 12, 0, 0, 1), DEC18_TINY, "us", 5),
    ]
    world.create_source(CK_SCHEMA, [*near, (NFC_CAFE, base_ts, DEC18_TINY, "dupe", 6)])
    with pytest.raises(HanduflowError) as caught:
        world.load(load_type, composite_key=CK)
    assert caught.value.code == DUPLICATE_KEY
    assert not spark.catalog.tableExists(world.tgt())

    world.sql(f"DELETE FROM {world.src()} WHERE payload = 'dupe'")
    v = latest_version(spark, world.src())
    assert world.load(load_type, composite_key=CK).success
    assert_exact_rows(read_rows(spark, world.src(), v), _current(world, load_type, CK), CK_COLUMNS)


@pytest.mark.parametrize("phase", ["initial", "incremental"])
@pytest.mark.parametrize("load_type", KEYED_TYPES)
def test_duplicate_key_with_extreme_timestamp_is_reported_as_duplicate_key(
    world: World, load_type: str, phase: str
) -> None:
    """Regression for QA defect NEW-adversarial-5 (fixed). docs/load-types.md "Keys": "The same key twice in an
    initial-load snapshot, or twice in one source commit: DUPLICATE_KEY"; ERROR_CODES.md
    HF-LOAD-018.

    The duplicated composite key holds the smallest TIMESTAMP, 0001-01-01 00:00:00 UTC
    (twice in the initial snapshot, or twice in one source commit for the incremental
    load). Building the DUPLICATE_KEY error collects the key value to Python, and PySpark's
    local-time conversion of a TIMESTAMP within a day of 0001-01-01 raises ValueError
    ("year 0 is out of range"), so the load fails with a raw ValueError instead of
    HF-LOAD-018. Expected: HanduflowError with code HF-LOAD-018; nothing written.
    """

    spark = world.spark
    world.create_source(CK_SCHEMA, [("a", utc(2024, 1, 1), DEC18_TINY, "seed", 0)])
    if phase == "initial":
        world.insert(
            CK_SCHEMA, [("dup", TS_MIN, DEC18_MAX, "one", 1), ("dup", TS_MIN, DEC18_MAX, "two", 2)]
        )
    else:
        assert world.load(load_type, run_id="run-1", composite_key=CK).success
        world.insert(
            CK_SCHEMA, [("dup", TS_MIN, DEC18_MIN, "one", 1), ("dup", TS_MIN, DEC18_MIN, "two", 2)]
        )
    t_before = latest_version(spark, world.tgt()) if phase == "incremental" else None
    with pytest.raises(HanduflowError) as caught:
        world.load(load_type, run_id="run-2", composite_key=CK)
    assert caught.value.code == DUPLICATE_KEY
    if phase == "initial":
        assert not spark.catalog.tableExists(world.tgt())
    else:
        assert latest_version(spark, world.tgt()) == t_before
