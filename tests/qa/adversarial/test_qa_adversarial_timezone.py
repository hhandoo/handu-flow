"""Session time zone changed between loads (UTC -> Asia/Kolkata).

handu-flow's base.py: "The row hash serializes timestamps with microseconds and in UTC, so
the hash neither misses a sub-millisecond change nor depends on the session time zone."
docs/load-types.md "Metadata columns": __x_ingestion_date is the "Time the row was staged",
__x_valid_from "When this version became current (load time)". A change of
spark.sql.session.timeZone between runs therefore must not create spurious SCD2 versions or
CDC updates, must not shift any stored instant, and must still detect a 1-microsecond change.

Instants are compared as unix microseconds (read_rows projects TIMESTAMP with unix_micros),
so the comparison itself depends on no time zone.
"""

from __future__ import annotations

import datetime as dt
import time
from collections.abc import Callable

import pytest
from hf_qa_adversarial_data import DATE_MAX, DATE_MIN, NTZ_MAX, NTZ_MIN, TS_MAX, TS_MIN
from hf_qa_adversarial_oracle import (
    INGESTION_DATE,
    IS_CURRENT,
    ROW_HASH,
    RUN_ID,
    VALID_FROM,
    VALID_TO,
    assert_documented_hashes,
    assert_exact_rows,
    micros,
    overwrite_identical,
    read_rows,
    schema_of,
    utc,
)
from hf_qa_helpers import World, check_scd2_invariants, latest_version
from pyspark.sql import Row

SetConf = Callable[[str, str | None], None]
TZ_SCHEMA = (
    "id BIGINT, ts TIMESTAMP, ntz TIMESTAMP_NTZ, d DATE, ts_arr ARRAY<TIMESTAMP>, "
    "ts_map MAP<STRING, TIMESTAMP>, ev STRUCT<at: TIMESTAMP, label: STRING>"
)
TZ_COLUMNS = ["id", "ts", "ntz", "d", "ts_arr", "ts_map", "ev"]
KOLKATA = "Asia/Kolkata"


def _rows() -> list[tuple[object, ...]]:
    dst_eu = utc(2024, 3, 31, 1, 30, 0, 123456)  # Europe springs forward at 01:00 UTC
    dst_us = utc(2024, 11, 3, 6, 30, 0, 999999)  # US falls back at 06:00 UTC
    ist_midnight = utc(2024, 6, 30, 18, 30, 0)  # 2024-07-01 00:00 in Asia/Kolkata
    return [
        (
            1,
            dst_eu,
            dt.datetime(2024, 3, 31, 2, 30),
            dt.date(2024, 2, 29),
            [dst_eu, None],
            {"eu": dst_eu, "none": None},
            Row(at=dst_eu, label="eu"),
        ),
        (
            2,
            utc(1970, 1, 1, 0, 0, 0, 1),
            dt.datetime(1969, 12, 31, 23, 59, 59, 999999),
            dt.date(1970, 1, 1),
            [utc(1969, 12, 31, 23, 59, 59, 999999)],
            {},
            None,
        ),
        (3, TS_MIN, NTZ_MIN, DATE_MIN, None, None, Row(at=None, label="min")),
        (4, TS_MAX, NTZ_MAX, DATE_MAX, [], {"max": utc(9999, 12, 30)}, None),
        (
            5,
            utc(1900, 1, 1),
            dt.datetime(1900, 1, 1),
            dt.date(1900, 1, 1),
            [utc(1900, 1, 1), dst_us],
            {"lmt": utc(1900, 1, 1)},
            Row(at=dst_us, label="us"),
        ),
        (
            6,
            ist_midnight,
            dt.datetime(2024, 7, 1),
            dt.date(2024, 6, 30),
            [ist_midnight],
            {"ist": ist_midnight},
            Row(at=ist_midnight, label="ist"),
        ),
        (7, None, None, None, None, None, None),
    ]


def _now_micros() -> int:
    return time.time_ns() // 1000


def _check_exact(world: World, version: int, rows: list[dict[str, object]], label: str) -> None:
    source = read_rows(world.spark, world.src(), version)
    assert_exact_rows(source, rows, TZ_COLUMNS, label=label)
    assert_documented_hashes(
        source, schema_of(world.spark, world.src(), version), rows, ["id"], TZ_COLUMNS, label=label
    )


@pytest.mark.parametrize("load_type", ["INCREMENTAL_CDC", "SCD_TYPE_2"])
def test_time_zone_change_creates_no_spurious_changes_and_keeps_instants(
    world: World, set_conf: SetConf, load_type: str
) -> None:
    """Invariant (quoted in the module docstring; docs/load-types.md "INCREMENTAL_CDC: An
    upsert for an existing key with the same hash does nothing", "SCD_TYPE_2: Upsert, same
    hash as the current row: nothing", and the SCD2 rules).

    Load 1 in UTC. The session switches to Asia/Kolkata (UTC+05:30, LMT before 1942) and
    the source is rewritten identically: load 2 changes nothing. Then, still in Kolkata,
    two keys change by one microsecond (TIMESTAMP and TIMESTAMP_NTZ) and a key is added:
    load 3 applies exactly those three, every stored instant equals the source's, and the
    load-time columns are the real wall-clock instant of the load (not shifted by +05:30).
    """

    spark = world.spark
    set_conf("spark.sql.session.timeZone", "UTC")
    world.create_source(TZ_SCHEMA, _rows())
    v1 = latest_version(spark, world.src())
    assert world.load(load_type, run_id="run-1").success
    before = read_rows(spark, world.tgt())
    _check_exact(world, v1, before, "load 1 (UTC)")

    set_conf("spark.sql.session.timeZone", KOLKATA)
    overwrite_identical(world)
    r2 = world.load(load_type, run_id="run-2")
    assert r2.success
    after2 = read_rows(spark, world.tgt())
    assert_exact_rows(before, after2, list(before[0].keys()), label="identical rewrite in IST")
    assert r2.records_updated == 0 and r2.records_inserted == 0

    world.sql(f"UPDATE {world.src()} SET ts = ts + INTERVAL 1 MICROSECOND WHERE id = 1")
    world.sql(f"UPDATE {world.src()} SET ntz = ntz + INTERVAL 1 MICROSECOND WHERE id = 2")
    world.insert(
        TZ_SCHEMA,
        [
            (
                8,
                utc(2030, 1, 1, 0, 0, 0, 7),
                dt.datetime(2030, 1, 1),
                dt.date(2030, 1, 1),
                None,
                None,
                None,
            )
        ],
    )
    v3 = latest_version(spark, world.src())
    started = _now_micros()
    r3 = world.load(load_type, run_id="run-3")
    finished = _now_micros()
    assert r3.success and r3.source_version == v3
    rows3 = read_rows(spark, world.tgt())
    touched = sorted(r["id"] for r in rows3 if r[RUN_ID] == "run-3")
    assert touched == [1, 2, 8], f"exactly the 1-us changes and the new key; got {touched}"
    for row in rows3:
        if row[RUN_ID] == "run-3":
            assert started <= row[INGESTION_DATE] <= finished, row[INGESTION_DATE]
    if load_type == "SCD_TYPE_2":
        assert check_scd2_invariants(rows3, ["id"]) == []
        current = [r for r in rows3 if r[IS_CURRENT]]
        _check_exact(world, v3, current, "load 3 current (IST)")
        assert len(rows3) == len(before) + 3
        for row in rows3:
            if row[RUN_ID] == "run-3":
                assert started <= row[VALID_FROM] <= finished, "valid_from is not the load time"
            elif not row[IS_CURRENT]:
                assert started <= row[VALID_TO] <= finished, "valid_to is not the load time"
    else:
        assert (r3.records_inserted, r3.records_updated, r3.records_deleted) == (1, 2, 0)
        _check_exact(world, v3, rows3, "load 3 (IST)")
    assert {r["id"]: r["ts"] for r in read_rows(spark, world.src(), v3)}[1] == micros(
        utc(2024, 3, 31, 1, 30, 0, 123457)
    )


@pytest.mark.parametrize("load_type", ["FULL_LOAD", "APPEND_LOAD"])
def test_time_zone_change_keeps_instants_and_hashes_for_full_and_append(
    world: World, set_conf: SetConf, load_type: str
) -> None:
    """docs/load-types.md: FULL_LOAD "An exact copy of the source"; APPEND_LOAD "Every row
    ever added to the source"; "Metadata columns" (__x_row_hash covers the business columns;
    base.py: the hash does not depend on the session time zone).

    Load 1 in UTC; a row is added in Asia/Kolkata; load 2 in Kolkata. The target holds the
    source rows with the same instants, the hashes of the unchanged rows are the ones load 1
    stored, and the new row's __x_ingestion_date is the wall-clock instant of load 2.
    """

    spark = world.spark
    set_conf("spark.sql.session.timeZone", "UTC")
    world.create_source(TZ_SCHEMA, _rows())
    v1 = latest_version(spark, world.src())
    assert world.load(load_type, run_id="run-1").success
    rows1 = read_rows(spark, world.tgt())
    _check_exact(world, v1, rows1, "load 1 (UTC)")
    hashes1 = {r["id"]: r[ROW_HASH] for r in rows1}

    set_conf("spark.sql.session.timeZone", KOLKATA)
    world.insert(
        TZ_SCHEMA,
        [
            (
                8,
                utc(2030, 1, 1, 0, 0, 0, 7),
                dt.datetime(2030, 1, 1),
                dt.date(2030, 1, 1),
                [utc(2030, 1, 1)],
                None,
                None,
            )
        ],
    )
    v2 = latest_version(spark, world.src())
    started = _now_micros()
    assert world.load(load_type, run_id="run-2").success
    finished = _now_micros()
    rows2 = read_rows(spark, world.tgt())
    _check_exact(world, v2, rows2, "load 2 (IST)")
    hashes2 = {r["id"]: r[ROW_HASH] for r in rows2}
    assert {k: hashes2[k] for k in hashes1} == hashes1, "hashes changed with the time zone"
    new = [r for r in rows2 if r["id"] == 8]
    assert len(new) == 1 and started <= new[0][INGESTION_DATE] <= finished
