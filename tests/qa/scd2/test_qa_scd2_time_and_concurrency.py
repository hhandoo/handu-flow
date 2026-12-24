"""SCD_TYPE_2 validity timestamps (load time) and source commits during a load."""

from __future__ import annotations

import datetime as dt

import pytest
from hf_qa_helpers import World, latest_version, snapshot, table_property
from hf_qa_scd2_oracle import (
    IS_CURRENT,
    VALID_FROM,
    VALID_TO,
    Scd2Harness,
    assert_clean,
    multiset_diff,
    scd2_violations,
    utc,
    versions_of,
    wrap_once,
)

from handuflow.data_flow_manager.load_strategy.incremental import IncrementalLoadStrategy
from handuflow.data_flow_manager.load_strategy.scd_type_2 import SCDType2Strategy
from handuflow.platform.exceptions import HanduflowError

SCHEMA = "id INT, name STRING"
ROWS = [(1, "a"), (2, "b"), (3, "c")]


def test_load_time_behind_the_current_versions_never_breaks_the_intervals(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Regression for QA defect C34 (fixed).

    docs/load-types.md "SCD_TYPE_2": "These rules hold after every load: ... A key's
    versions never overlap in time. Each closed version ends exactly when the next
    version of that key starts". "__x_valid_from: When this version became current
    (load time)". The load time is the driver's wall clock (``load_timestamp``).

    A later load runs on a driver whose clock is one hour behind the clock of the load
    that wrote the current versions (another host, an NTP step, a VM resume). The
    load must either be refused before anything is written, or keep every key's
    versions ordered: no valid_to before its valid_from, no overlapping versions.
    """

    h = Scd2Harness(world, monkeypatch)
    src = world.create_source(SCHEMA, ROWS)
    first = h.load(expect_mode="INITIAL")
    assert_clean(first, "initial")
    assert first.load_time is not None
    world.sql(f"UPDATE {src} SET name = 'A' WHERE id = 1")
    world.sql(f"DELETE FROM {src} WHERE id = 2")

    before_rows, before_version = h.target_rows(), h.target_version()
    h.next_load_time = first.load_time - dt.timedelta(hours=1)
    error: HanduflowError | None = None
    try:
        h.run()
    except HanduflowError as caught:  # a refusal is an acceptable outcome
        error = caught
    rows = h.target_rows()
    if error is not None:
        assert error.code == "HF-LOAD-029", error
        assert h.target_version() == before_version, "refused load wrote the target"
        assert multiset_diff(before_rows, rows, list(before_rows[0])) is None
    else:
        problems = scd2_violations(rows, h.key)
        assert not problems, "skewed clock broke the SCD2 intervals:\n  " + "\n  ".join(problems)


def test_consecutive_loads_in_quick_succession_and_a_source_commit_during_the_load(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """docs/load-types.md "The standard load sequence", step 1: "Read the source's latest
    Delta version V once. Every read of the source in this load uses V ... Changes
    committed while the load runs are picked up by the next run." "SCD_TYPE_2": "Each
    closed version ends exactly when the next version of that key starts". "The load
    time is captured once per load".

    Load 2 runs right after load 1. While load 2 runs, three source commits land at two
    points: right after the version is pinned (UPDATE key 2, INSERT key 9), and right
    before staging is written (ADD COLUMN extra, UPDATE key 3 with a value in extra).
    Load 2 must hold exactly the snapshot at its pinned V; load 3, started immediately
    after, picks up the three commits. Load times strictly increase and consecutive
    versions of a key share their boundary.
    """

    h = Scd2Harness(world, monkeypatch)
    src = world.create_source(SCHEMA, ROWS)
    assert_clean(h.load(expect_mode="INITIAL"), "load 1")
    world.sql(f"UPDATE {src} SET name = 'A' WHERE id = 1")
    pinned = latest_version(world.spark, src)

    def commit_after_pin(*_: object) -> None:
        world.sql(f"UPDATE {src} SET name = 'B' WHERE id = 2")
        world.insert(SCHEMA, [(9, "z")])

    def commit_before_staging(*_: object) -> None:
        world.sql(f"ALTER TABLE {src} ADD COLUMNS (extra STRING)")
        world.sql(f"UPDATE {src} SET name = 'C', extra = 'e' WHERE id = 3")

    pins = wrap_once(monkeypatch, IncrementalLoadStrategy, "_pin_source", after=commit_after_pin)
    stages = wrap_once(
        monkeypatch, SCDType2Strategy, "_write_staging", before=commit_before_staging
    )
    second = h.load(expect_mode="INCREMENTAL", pinned=pinned)
    assert pins and stages
    assert latest_version(world.spark, src) == pinned + 4
    assert_clean(second, "load 2 with commits during the load")
    assert table_property(world.spark, h.target, "handuflow.sourceVersion") == str(pinned)
    assert "extra" not in world.spark.table(h.target).columns

    third = h.load(expect_mode="INCREMENTAL")
    assert_clean(third, "load 3")
    current = sorted((r["id"], r["name"], r["extra"]) for r in third.rows if r[IS_CURRENT])
    assert current == sorted(
        (r["id"], r["name"], r["extra"]) for r in snapshot(world.spark, src, pinned + 4)
    )
    times = [utc(o.load_time) for o in h.loads]
    assert times == sorted(times) and len(set(times)) == len(times), times
    one = versions_of(third.rows, id=1)
    two = versions_of(third.rows, id=2)
    assert one[0][VALID_TO] == one[1][VALID_FROM] == times[1]
    assert two[0][VALID_TO] == two[1][VALID_FROM] == times[2]
