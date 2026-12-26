"""APPEND_LOAD re-runs: a crash between the target append and progress recording, the
"M" logic when the source moved on, a RESTORE of the target, a staging failure, and
overlapping runs (the re-run guard side of C30).

Contract: docs/load-types.md ("The standard load sequence" steps 5-7, "Loading the target
from staging / APPEND_LOAD", "Re-runs", "Reference / APPEND_LOAD re-runs when the source
moved on"). Faults are injected by monkeypatching AppendLoadStrategy methods at the exact
lifecycle point; the patch is removed before the recovery run.
"""

from __future__ import annotations

import threading

import pytest
from hf_qa_append_oracle import (  # noqa: F401 - fast_file_listing is an autouse fixture
    METADATA,
    SV,
    change_feed_row_count,
    fast_file_listing,
    inserted_by_commit,
    latest,
    operations_after,
    properties,
    snapshot_rows,
    warnings_of,
    with_version,
)
from hf_qa_helpers import World, assert_same_rows, table_rows

from handuflow.data_flow_manager.load_strategy import AppendLoadStrategy

SCHEMA = "id INT, name STRING"
BUSINESS = ["id", "name"]
VACUUM = ["VACUUM START", "VACUUM END"]


class SimulatedCrash(RuntimeError):
    """Raised by a patched lifecycle step."""


def _crash(*_args, **_kwargs):
    raise SimulatedCrash("QA: the process stopped here")


def _expected(world: World, base: int, end: int) -> list[dict]:
    """Snapshot at ``base`` (as loaded by the initial load) plus every insert to ``end``."""

    rows = with_version(snapshot_rows(world.spark, world.src(), base, BUSINESS), base)
    return rows + inserted_by_commit(world.spark, world.src(), base + 1, end, BUSINESS)


def test_crash_after_append_before_progress_then_rerun_appends_nothing_twice(
    world: World, monkeypatch, caplog
) -> None:
    """A stop between step 6 (append) and step 7 (record) is safe to re-run (M == V).

    docs/load-types.md, "Re-runs": "APPEND_LOAD: target rows with __x_source_version > L
    show that the range was already appended, so nothing is appended again." APPEND_LOAD:
    "the load only records handuflow.sourceVersion and appends nothing."
    """

    spark = world.spark
    world.create_source(SCHEMA, [(1, "a"), (2, "b")])
    world.load("APPEND_LOAD", run_id="run-0")
    base = latest(spark, world.src())
    world.sql(f"UPDATE {world.src()} SET name = 'a1' WHERE id = 1")
    world.insert(SCHEMA, [(3, "c")])
    world.insert(SCHEMA, [(4, "d"), (4, "d")])
    version = latest(spark, world.src())
    target_before = latest(spark, world.tgt())

    monkeypatch.setattr(AppendLoadStrategy, "_record_progress", _crash)
    with pytest.raises(SimulatedCrash):
        world.load("APPEND_LOAD", run_id="run-crash")
    monkeypatch.undo()

    after_crash = table_rows(spark, world.tgt())
    assert_same_rows(_expected(world, base, version), after_crash, [*BUSINESS, SV], label="crash")
    assert max(r[SV] for r in after_crash) == version
    assert operations_after(spark, world.tgt(), target_before) == ["WRITE"]
    assert properties(spark, world.tgt())["handuflow.sourceVersion"] == str(base)
    target_crashed = latest(spark, world.tgt())

    rerun = world.load("APPEND_LOAD", run_id="run-rerun")

    assert rerun.success and rerun.load_mode == "INCREMENTAL", rerun
    assert rerun.source_version == version
    assert_same_rows(after_crash, table_rows(spark, world.tgt()), [*BUSINESS, *METADATA])
    assert operations_after(spark, world.tgt(), target_crashed) == ["SET TBLPROPERTIES", *VACUUM]
    assert properties(spark, world.tgt())["handuflow.sourceVersion"] == str(version)
    assert any("earlier attempt" in m for m in warnings_of(caplog, world))
    assert (rerun.records_inserted, rerun.records_written) == (0, 0)

    again = world.load("APPEND_LOAD", run_id="run-again")
    assert again.load_mode == "UNCHANGED"
    assert_same_rows(
        _expected(world, base, version), table_rows(spark, world.tgt()), [*BUSINESS, SV]
    )


def test_crash_when_last_commit_was_an_update_rerun_reports_what_it_wrote(
    world: World, monkeypatch
) -> None:
    """Regression for QA defect C33 (fixed) (APPEND_LOAD side): after a stopped attempt whose pinned V was an
    UPDATE commit (M < V), the re-run appends nothing but reports the stopped attempt's
    append as its own records_inserted / records_written.

    docs/load-types.md, "Reference / LoadResult": "records_inserted ... What the target
    commit did"; "records_written: Rows written to the target". The re-run writes no row
    (Delta skips the empty append commit), so both must be 0. Data integrity (no
    duplicates, nothing lost, progress recorded) is checked first.
    """

    spark = world.spark
    world.create_source(SCHEMA, [(1, "a"), (2, "b")])
    world.load("APPEND_LOAD", run_id="run-0")
    base = latest(spark, world.src())
    world.insert(SCHEMA, [(3, "c")])
    world.insert(SCHEMA, [(4, "d"), (4, "d")])
    world.sql(f"UPDATE {world.src()} SET name = 'a1' WHERE id = 1")
    version = latest(spark, world.src())

    monkeypatch.setattr(AppendLoadStrategy, "_record_progress", _crash)
    with pytest.raises(SimulatedCrash):
        world.load("APPEND_LOAD", run_id="run-crash")
    monkeypatch.undo()
    after_crash = table_rows(spark, world.tgt())
    target_crashed = latest(spark, world.tgt())

    rerun = world.load("APPEND_LOAD", run_id="run-rerun")

    assert rerun.success, rerun
    assert_same_rows(after_crash, table_rows(spark, world.tgt()), [*BUSINESS, *METADATA])
    assert_same_rows(_expected(world, base, version), after_crash, [*BUSINESS, SV])
    assert "WRITE" not in operations_after(spark, world.tgt(), target_crashed)
    assert properties(spark, world.tgt())["handuflow.sourceVersion"] == str(version)
    assert (rerun.records_inserted, rerun.records_written) == (0, 0), (
        "the re-run appended no row but reported the earlier attempt's append",
        rerun,
    )


def test_crash_then_source_moves_on_rerun_appends_only_inserts_after_m(
    world: World, monkeypatch, caplog
) -> None:
    """After a stopped attempt, a re-run with a newer V appends only inserts after M.

    docs/load-types.md, "APPEND_LOAD re-runs when the source moved on": "Let M be the
    highest __x_source_version above L in the target. That attempt appended every insert
    up to M, so the re-run reads the changes after M instead of after L ... only the later
    inserts are appended." Here the stopped attempt pinned V_a > M (its last commit was an
    UPDATE), and a later insert repeats a value appended before (not a duplicate: a new
    insert). records_read = the change feed rows read (versions M+1..V).
    """

    spark = world.spark
    world.create_source(SCHEMA, [(1, "a"), (2, "b")])
    world.load("APPEND_LOAD", run_id="run-0")
    base = latest(spark, world.src())
    world.insert(SCHEMA, [(3, "c")])
    world.insert(SCHEMA, [(4, "d")])
    m = latest(spark, world.src())
    world.sql(f"UPDATE {world.src()} SET name = 'a1' WHERE id = 1")
    v_a = latest(spark, world.src())

    monkeypatch.setattr(AppendLoadStrategy, "_record_progress", _crash)
    with pytest.raises(SimulatedCrash):
        world.load("APPEND_LOAD", run_id="run-crash")
    monkeypatch.undo()
    crashed = table_rows(spark, world.tgt())
    assert max(r[SV] for r in crashed) == m < v_a

    world.insert(SCHEMA, [(5, "e")])
    world.sql(f"DELETE FROM {world.src()} WHERE id = 2")
    world.insert(SCHEMA, [(6, "f"), (3, "c")])
    world.sql(f"ALTER TABLE {world.src()} SET TBLPROPERTIES ('qa.note' = 'x')")
    v_b = latest(spark, world.src())

    rerun = world.load("APPEND_LOAD", run_id="run-rerun")

    expected = _expected(world, base, v_b)
    actual = table_rows(spark, world.tgt())
    assert_same_rows(expected, actual, [*BUSINESS, SV], label="after re-run")
    new_rows = [r for r in actual if r["__x_run_id"] == "run-rerun"]
    assert sorted((r["id"], r[SV]) for r in new_rows) == sorted(
        (r["id"], r[SV]) for r in expected if r[SV] > m
    )
    assert rerun.records_inserted == 3
    assert rerun.records_read == change_feed_row_count(spark, world.src(), m + 1, v_b) == 6
    assert properties(spark, world.tgt())["handuflow.sourceVersion"] == str(v_b)
    assert any(f"after version {m}" in w for w in warnings_of(caplog, world))


def test_restore_of_the_target_then_rerun_reappends_the_rolled_back_range_once(
    world: World,
) -> None:
    """RESTORE TABLE on the target rolls back data and properties; the re-run re-appends once.

    docs/load-types.md, APPEND_LOAD: "This check reads the data itself, not Delta
    transaction ids. A system restore (RESTORE TABLE) rolls back data and table properties
    but not transaction ids, so only the data-based check stays correct after a restore."
    """

    spark = world.spark
    world.create_source(SCHEMA, [(1, "a"), (2, "b")])
    world.load("APPEND_LOAD", run_id="run-0")
    base = latest(spark, world.src())
    restore_point = latest(spark, world.tgt())
    world.insert(SCHEMA, [(3, "c"), (4, "d")])
    world.load("APPEND_LOAD", run_id="run-1")
    version = latest(spark, world.src())

    world.sql(f"RESTORE TABLE {world.tgt()} TO VERSION AS OF {restore_point}")
    assert properties(spark, world.tgt())["handuflow.sourceVersion"] == str(base)
    assert sorted(r["id"] for r in table_rows(spark, world.tgt())) == [1, 2]

    rerun = world.load("APPEND_LOAD", run_id="run-2")

    assert rerun.records_inserted == 2 and rerun.load_mode == "INCREMENTAL"
    actual = table_rows(spark, world.tgt())
    assert_same_rows(_expected(world, base, version), actual, [*BUSINESS, SV], label="target")
    assert {r["__x_run_id"] for r in actual if r["id"] in (3, 4)} == {"run-2"}
    assert properties(spark, world.tgt())["handuflow.sourceVersion"] == str(version)


def test_failure_while_writing_staging_leaves_the_target_untouched(
    world: World, monkeypatch
) -> None:
    """A failure in step 5 (staging) happens before the target is touched.

    docs/load-types.md, step 5: "Staging is always complete before the target is touched."
    Step 3/4: the target is only written from staging. The re-run then loads normally.
    """

    spark = world.spark
    world.create_source(SCHEMA, [(1, "a")])
    world.load("APPEND_LOAD", run_id="run-0")
    base = latest(spark, world.src())
    world.insert(SCHEMA, [(2, "b")])
    version = latest(spark, world.src())
    target_before = latest(spark, world.tgt())
    rows_before = table_rows(spark, world.tgt())

    monkeypatch.setattr(AppendLoadStrategy, "_write_staging", _crash)
    with pytest.raises(SimulatedCrash):
        world.load("APPEND_LOAD", run_id="run-crash")
    monkeypatch.undo()

    assert latest(spark, world.tgt()) == target_before
    assert_same_rows(rows_before, table_rows(spark, world.tgt()), [*BUSINESS, *METADATA])
    assert properties(spark, world.tgt())["handuflow.sourceVersion"] == str(base)

    rerun = world.load("APPEND_LOAD", run_id="run-1")
    assert rerun.records_inserted == 1
    assert_same_rows(
        _expected(world, base, version), table_rows(spark, world.tgt()), [*BUSINESS, SV]
    )


def test_overlapping_runs_do_not_append_the_same_range_twice(world: World, monkeypatch) -> None:
    """Regression for QA defect C30 (fixed) (re-run guard side): check-then-append lets two overlapping runs both
    append the range L+1..V.

    Invariant, not stated in docs for concurrent runs: docs/ARCHITECTURE.md "Incremental
    loads are safe to re-run ... a repeated range does not duplicate or lose rows", and the
    APPEND_LOAD contract "Every row ever added to the source" (once). Exact interleaving:
    run B passes the __x_source_version guard (_start_version) before run A appends; run
    A then completes (stage, append, record) before run B stages and appends. Staging is
    not shared at the same time, so only the guard is exercised.
    """

    spark = world.spark
    world.create_source(SCHEMA, [(1, "a"), (2, "b")])
    world.load("APPEND_LOAD", run_id="run-0")
    base = latest(spark, world.src())
    world.insert(SCHEMA, [(3, "c")])
    world.insert(SCHEMA, [(4, "d")])
    version = latest(spark, world.src())

    original = AppendLoadStrategy._start_version
    b_checked = threading.Event()
    a_finished = threading.Event()

    def start_version(self, context):
        start = original(self, context)
        if self.configuration_context.run_id == "run-B":
            b_checked.set()
            assert a_finished.wait(timeout=600), "run A did not finish"
        else:
            assert b_checked.wait(timeout=600), "run B did not pass the guard"
        return start

    monkeypatch.setattr(AppendLoadStrategy, "_start_version", start_version)
    results: dict[str, object] = {}

    def run(run_id: str) -> None:
        try:
            results[run_id] = world.load("APPEND_LOAD", run_id=run_id)
        except BaseException as error:  # noqa: BLE001 - reported by the main thread
            results[run_id] = error
        finally:
            if run_id == "run-A":
                a_finished.set()
            else:
                b_checked.set()

    threads = [threading.Thread(target=run, args=(r,), name=r) for r in ("run-A", "run-B")]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=900)
    monkeypatch.undo()
    assert not any(t.is_alive() for t in threads)
    for run_id, outcome in results.items():
        assert not isinstance(outcome, BaseException), (run_id, outcome)

    actual = table_rows(spark, world.tgt())
    assert_same_rows(
        _expected(world, base, version), actual, [*BUSINESS, SV], label="after overlapping runs"
    )
