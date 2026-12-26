"""SCD_TYPE_2 when the source's history holds a RESTORE (snapshot comparison path)."""

from __future__ import annotations

import logging

import pytest
from hf_qa_helpers import World, latest_version, snapshot
from hf_qa_scd2_oracle import (
    IS_CURRENT,
    Scd2Harness,
    assert_clean,
    wrap_once,
)

from handuflow.data_flow_manager.load_strategy.scd_type_2 import SCDType2Strategy

SCHEMA = "id INT, name STRING"
ROWS = [(1, "a"), (2, "b"), (3, "c")]


def _boom(*_: object, **__: object) -> None:
    raise RuntimeError("QA injected failure")


def test_restore_in_the_range_is_loaded_by_snapshot_comparison(
    world: World, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """docs/load-types.md "When the change feed cannot be trusted": with a RESTORE commit
    in L+1..V, SCD_TYPE_2 compares "the two snapshots on the key and the row hash. A key
    that is new or whose hash changed becomes an upsert; a key that is gone becomes a
    delete. The load logs at WARNING that it used a snapshot comparison". "LoadResult":
    records_read is "both snapshots (snapshot comparison)", load_mode
    SNAPSHOT_COMPARISON, and __x_source_version is "V for snapshot rows".

    After load 1 (version L): update key 1, delete key 2, insert key 4 (version R), then
    update key 3 and restore the source to R. Load 2 must compare the snapshots at L and
    V: key 1 a new version, key 2 closed as deleted, key 4 inserted, key 3 unchanged (its
    update was undone by the restore before any load saw it).
    """

    h = Scd2Harness(world, monkeypatch)
    src = world.create_source(SCHEMA, ROWS)
    assert_clean(h.load(expect_mode="INITIAL"), "load 1")
    world.sql(f"UPDATE {src} SET name = 'A' WHERE id = 1")
    world.sql(f"DELETE FROM {src} WHERE id = 2")
    world.insert(SCHEMA, [(4, "d")])
    restore_to = latest_version(world.spark, src)
    world.sql(f"UPDATE {src} SET name = 'C' WHERE id = 3")
    world.sql(f"RESTORE TABLE {src} TO VERSION AS OF {restore_to}")

    caplog.set_level(logging.WARNING, logger=world.logger.name)
    second = h.load(expect_mode="SNAPSHOT_COMPARISON")
    assert_clean(second, "load 2 after RESTORE")
    result = second.result
    assert (result.records_inserted, result.records_updated, result.records_deleted) == (2, 1, 1)
    assert result.records_read == 3 + 3
    warnings = [
        r for r in caplog.records if r.levelno == logging.WARNING and "RESTORE" in r.getMessage()
    ]
    assert warnings, "no WARNING about the snapshot comparison"


def test_restore_after_an_interrupted_load_keeps_target_equal_to_source(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Regression for QA defect C24 (fixed) (SCD_TYPE_2 manifestation).

    docs/load-types.md "SCD_TYPE_2": "These rules hold after every load: ... The current
    rows' business columns hold exactly the source snapshot at V". "Re-runs": a load
    that stopped after writing the target is re-run over the same range, and "none of
    the load types duplicates or loses data". "When the change feed cannot be trusted":
    the RESTORE case is the one where "a system restore rolled it back".

    Load 2's MERGE commits key 1 = 'A' and the run stops before recording progress
    (sourceVersion stays L). The source is then restored to L. The re-run sees a
    RESTORE in L+1..V and compares the snapshots at L and V, which are equal, but the
    target's current key 1 is 'A' while the source has 'a'. After the re-run the
    current rows must equal the source snapshot at V.
    """

    h = Scd2Harness(world, monkeypatch)
    src = world.create_source(SCHEMA, ROWS)
    first = h.load(expect_mode="INITIAL")
    assert_clean(first, "load 1")
    world.sql(f"UPDATE {src} SET name = 'A' WHERE id = 1")
    wrap_once(monkeypatch, SCDType2Strategy, "_record_progress", before=_boom)
    crashed = h.failed_load()
    assert crashed.operations == ["MERGE"], crashed.operations

    world.sql(f"RESTORE TABLE {src} TO VERSION AS OF {first.pinned}")
    pinned = latest_version(world.spark, src)
    h.run()
    current = sorted((r["id"], r["name"]) for r in h.target_rows() if r[IS_CURRENT])
    expected = sorted((r["id"], r["name"]) for r in snapshot(world.spark, src, pinned))
    assert current == expected, f"current rows {current} != source snapshot at V {expected}"
