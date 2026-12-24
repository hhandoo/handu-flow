"""INCREMENTAL_CDC when the source was restored or recreated.

docs/load-types.md, "When the change feed cannot be trusted": with a RESTORE commit in
L+1 … V the load compares the source snapshots at L and V ("A key that is new or whose
hash changed becomes an upsert; a key that is gone becomes a delete"), logs a WARNING,
and fails with CHANGE_FEED_UNAVAILABLE "if either snapshot is no longer readable".
"Reference / Table properties": handuflow.sourceTableId; "If it changes, the source was
recreated: ... the other load types fail with SOURCE_VERSION_REGRESSED."
"""

from __future__ import annotations

import logging
from collections.abc import Callable

import pytest
from hf_qa_cdc_oracle import CdcChecker, expect_error
from hf_qa_helpers import World

from handuflow.data_flow_manager.load_strategy.incremental import IncrementalLoadStrategy
from handuflow.platform.exceptions import LoadErrors

SCHEMA = "id INT, name STRING, qty INT"
ROWS = [(i, f"n{i}", i * 10) for i in range(1, 11)]


def test_restore_in_the_range_uses_snapshot_comparison(
    world: World, caplog: pytest.LogCaptureFixture
) -> None:
    """docs/load-types.md, "When the change feed cannot be trusted": snapshot comparison
    for a RESTORE commit in L+1 … V; "The load logs at WARNING that it used a snapshot
    comparison, and why"; records_read counts "both snapshots"; snapshot rows carry
    __x_source_version = V. A further UPDATE after the RESTORE is in the same range.
    """

    world.create_source(SCHEMA, ROWS)
    checker = CdcChecker(world)
    checker.load(expect_mode="INITIAL")
    good = checker.source_version()
    src = checker.src
    world.sql(f"UPDATE {src} SET name = 'X' WHERE id = 1")
    world.sql(f"DELETE FROM {src} WHERE id = 2")
    world.insert(SCHEMA, [(11, "n11", 110)])
    checker.load(expect_mode="INCREMENTAL")
    world.sql(f"RESTORE TABLE {src} TO VERSION AS OF {good}")
    world.sql(f"UPDATE {src} SET name = 'after-restore' WHERE id = 5")

    with caplog.at_level(logging.WARNING):
        result = checker.load(expect_mode="SNAPSHOT_COMPARISON")
    assert (result.records_inserted, result.records_updated, result.records_deleted) == (
        1,
        2,
        1,
    )
    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert any("RESTORE" in r.getMessage() for r in warnings), [r.getMessage() for r in warnings]


def test_restore_to_the_empty_first_version_deletes_every_key(world: World) -> None:
    """docs/load-types.md, "When the change feed cannot be trusted": "a key that is gone
    becomes a delete". The source is restored to version 0 (the empty table)."""

    world.create_source(SCHEMA, ROWS)
    checker = CdcChecker(world)
    checker.load(expect_mode="INITIAL")
    world.insert(SCHEMA, [(11, "n11", 110)])
    checker.load(expect_mode="INCREMENTAL")
    world.sql(f"RESTORE TABLE {checker.src} TO VERSION AS OF 0")

    result = checker.load(expect_mode="SNAPSHOT_COMPARISON")
    assert result.records_deleted == 11
    assert checker.target_rows(["id"]) == []


def test_c24_interrupted_run_then_restore_then_rerun(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Regression for QA defect C24 (fixed). docs/load-types.md, "The standard load sequence": "If a run stops
    between steps 6 and 7, the next run reads the same change range again. Every load
    type is safe to re-run in that case"; and "INCREMENTAL_CDC": "After every load, the
    target's business columns hold exactly the source snapshot at V."

    The source is {1:n1, 2:n2, 3:n3}, loaded at L. Then: UPDATE id 1, DELETE id 2,
    INSERT id 9. The load's MERGE commits, and the run stops before recording progress
    (fault injected in _record_progress). The source is then restored to L. The re-run
    sees the RESTORE and compares the source at L with the source at V, which are equal,
    so it changes nothing; the target must still end up equal to the source at V.
    """

    rows = [(1, "n1", 10), (2, "n2", 20), (3, "n3", 30)]
    world.create_source(SCHEMA, rows)
    checker = CdcChecker(world)
    checker.load(expect_mode="INITIAL")
    good = checker.source_version()
    src = checker.src
    world.sql(f"UPDATE {src} SET name = 'X' WHERE id = 1")
    world.sql(f"DELETE FROM {src} WHERE id = 2")
    world.insert(SCHEMA, [(9, "new", 90)])

    def crash(self: IncrementalLoadStrategy, pinned: object) -> None:
        raise RuntimeError("QA: the run stops between steps 6 and 7")

    monkeypatch.setattr(IncrementalLoadStrategy, "_record_progress", crash)
    with pytest.raises(RuntimeError, match="between steps 6 and 7"):
        checker.raw_load()
    monkeypatch.undo()
    assert checker.target_rows(["id", "name"]) == [(1, "X"), (3, "n3"), (9, "new")]

    world.sql(f"RESTORE TABLE {src} TO VERSION AS OF {good}")
    assert checker.source_rows() == sorted(rows, key=repr)
    checker.load(expect_mode="SNAPSHOT_COMPARISON")


def test_old_snapshot_vacuumed_is_change_feed_unavailable(
    world: World, set_conf: Callable[[str, str], None]
) -> None:
    """docs/load-types.md, "When the change feed cannot be trusted": "If either snapshot is
    no longer readable, the load fails with CHANGE_FEED_UNAVAILABLE." The RESTORE puts
    the load on the snapshot path; VACUUM RETAIN 0 HOURS (retention check off for this
    test) removed every data file of the snapshot at L. Nothing is written.
    """

    world.create_source(SCHEMA, ROWS)
    checker = CdcChecker(world)
    checker.load(expect_mode="INITIAL")
    src = checker.src
    world.sql(f"UPDATE {src} SET qty = qty + 1")
    keep = checker.source_version()
    world.insert(SCHEMA, [(11, "n11", 110)])
    world.sql(f"RESTORE TABLE {src} TO VERSION AS OF {keep}")
    set_conf("spark.databricks.delta.retentionDurationCheck.enabled", "false")
    world.sql(f"VACUUM {src} RETAIN 0 HOURS")

    expect_error(checker, LoadErrors.CHANGE_FEED_UNAVAILABLE)


def test_replaced_source_with_a_higher_version_is_regressed(world: World) -> None:
    """docs/load-types.md, "Reference / Table properties": handuflow.sourceTableId; "If it
    changes, the source was recreated: FULL_LOAD reloads, the other load types fail with
    SOURCE_VERSION_REGRESSED." CREATE OR REPLACE TABLE gives the source a new Delta
    table id while its version keeps growing (V > L), so only the table id shows the
    recreation. Nothing is written; dropping the target recovers ("drop the target, so
    the next run does an initial load").
    """

    world.create_source(SCHEMA, ROWS)
    checker = CdcChecker(world)
    checker.load(expect_mode="INITIAL")
    first_id = checker.source_table_id()
    world.sql(
        f"CREATE OR REPLACE TABLE {checker.src} ({SCHEMA}) USING DELTA "
        "TBLPROPERTIES (delta.enableChangeDataFeed = true)"
    )
    world.insert(SCHEMA, [(1, "other", 1), (2, "rows", 2)])
    assert checker.source_table_id() != first_id

    expect_error(checker, LoadErrors.SOURCE_VERSION_REGRESSED)
    world.sql(f"DROP TABLE {checker.tgt}")
    checker.load(expect_mode="INITIAL")


def test_recreated_source_at_the_same_version_is_regressed_not_unchanged(world: World) -> None:
    """docs/load-types.md, "Reference / Table properties": a changed handuflow.sourceTableId
    means the source was recreated: SOURCE_VERSION_REGRESSED. The source is dropped and
    created again with exactly as many commits as before (V == L), so the version alone
    would look unchanged. A lower version (V < L) fails the same way ("L > V: the source
    went back in time").
    """

    world.create_source(SCHEMA, ROWS)
    world.insert(SCHEMA, [(11, "n11", 110)])
    checker = CdcChecker(world)
    checker.load(expect_mode="INITIAL")
    assert checker.source_version() == 2
    world.sql(f"DROP TABLE {checker.src}")
    world.create_source(SCHEMA, [(1, "recreated", 1)])
    world.insert(SCHEMA, [(2, "recreated", 2)])
    assert checker.source_version() == 2
    expect_error(checker, LoadErrors.SOURCE_VERSION_REGRESSED)

    world.sql(f"DROP TABLE {checker.src}")
    world.create_source(SCHEMA, [(1, "lower", 1)])
    assert checker.source_version() == 1
    expect_error(checker, LoadErrors.SOURCE_VERSION_REGRESSED)


def test_c31_compare_hash_working_column_on_the_snapshot_path(world: World) -> None:
    """Regression for QA defect C31 (fixed). docs/load-types.md, "Metadata columns": every source column except
    the reserved ones (__x_*, _change_type, _commit_version, _commit_timestamp) is a
    business column. A source column named __hf_compare_hash must load like any other,
    also on the snapshot comparison path (RESTORE in the range): target == source at V.
    """

    schema = "id INT, __hf_compare_hash STRING"
    world.create_source(schema, [(1, "h1"), (2, "h2")])
    checker = CdcChecker(world)
    checker.load(expect_mode="INITIAL")
    good = checker.source_version()
    world.sql(f"UPDATE {checker.src} SET __hf_compare_hash = 'h1-new' WHERE id = 1")
    world.sql(f"RESTORE TABLE {checker.src} TO VERSION AS OF {good}")
    world.sql(f"UPDATE {checker.src} SET __hf_compare_hash = 'h2-new' WHERE id = 2")

    checker.load(expect_mode="SNAPSHOT_COMPARISON")
