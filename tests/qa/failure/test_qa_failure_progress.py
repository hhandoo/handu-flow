"""A fault while recording progress (step 7), after the target's data commit, then a re-run.

docs/load-types.md, "The standard load sequence":
  "If a run stops between steps 6 and 7, the next run reads the same change range again.
   Every load type is safe to re-run in that case: see 'Re-runs' below."
"Re-runs": "A load can stop after writing the target but before recording
  handuflow.sourceVersion. The next run then applies the same change range again, and none
  of the load types duplicates or loses data".
"LoadResult": "records_inserted, records_updated, records_deleted: What the target commit
  did." and "target_version: The target's Delta version after the load and its
  maintenance".

The fault is the Spark call step 7 makes: ``ALTER TABLE <target> SET TBLPROPERTIES
('handuflow.sourceVersion' = ...)`` raises. (Hard process death at the same point is
covered per load type by the full/append/cdc/scd2 QA areas; this file adds the reporting
and metrics side.)
"""

from __future__ import annotations

from collections.abc import Callable

import pytest
from hf_qa_failure_checks import DATA_OPS, assert_staging_change_set
from hf_qa_failure_faults import (
    FAILED_RUN,
    KEYED,
    LOAD_TYPES,
    RETRY_RUN,
    Injected,
    Rig,
    SqlSpy,
    counts,
    data_ops,
    is_progress_alter,
    ops_after,
)
from hf_qa_helpers import latest_version, table_property


def _fail_progress(rig: Rig) -> tuple[int, int, SqlSpy]:
    """Initial load, source changes, then a load whose ALTER (step 7) fails."""

    rig.setup()
    before = latest_version(rig.spark, rig.tgt)
    version = rig.change()
    with pytest.MonkeyPatch.context() as mp:
        spy = SqlSpy(rig.spark).install(mp)
        spy.fail_when = is_progress_alter(rig.tgt)
        with pytest.raises(Injected, match="ALTER"):
            rig.load(FAILED_RUN)
    assert spy.failures == 1
    return before, version, spy


@pytest.mark.parametrize("load_type", LOAD_TYPES)
def test_progress_fault_after_data_commit_then_rerun_is_exact(
    make_rig: Callable[..., Rig], load_type: str
) -> None:
    """Fault in step 7: data committed, progress not; the re-run neither duplicates nor loses.

    After the fault (asserted): exactly one new data commit and no SET TBLPROPERTIES; the
    target's business columns already equal the oracle at V; handuflow.sourceVersion is
    still L; step 8 (VACUUM) did not run; staging holds the change set.
    After the re-run (docs "Re-runs"): no duplicates, no lost rows, SCD2 history has one
    version per key per load; handuflow.sourceVersion = V; the re-run's own commits are a
    reload (FULL_LOAD), a MERGE that changes nothing (CDC, SCD2) or nothing (APPEND_LOAD,
    "only records handuflow.sourceVersion and appends nothing"), then one ALTER.
    """

    rig = make_rig(load_type)
    before, version, spy = _fail_progress(rig)

    failed_ops = ops_after(rig.spark, rig.tgt, before)
    assert len(failed_ops) == 1 and failed_ops[0] in DATA_OPS[load_type], failed_ops
    assert table_property(rig.spark, rig.tgt, "handuflow.sourceVersion") == str(rig.initial_version)
    assert not spy.matching("VACUUM"), "step 8 ran although step 7 failed"
    rig.assert_target_matches(version, "after the progress fault (data commit complete)")
    assert_staging_change_set(
        rig,
        rig.state().staging_rows,
        version,
        FAILED_RUN,
        "staging after the progress fault",
    )
    failed_version = latest_version(rig.spark, rig.tgt)

    result = rig.load(RETRY_RUN)
    assert result.success, result
    assert result.source_version == version
    rerun_ops = ops_after(rig.spark, rig.tgt, failed_version)
    expected_data = {"FULL_LOAD": 1, "APPEND_LOAD": 0, "INCREMENTAL_CDC": 1, "SCD_TYPE_2": 1}
    assert len(data_ops(rerun_ops)) == expected_data[load_type], rerun_ops
    assert rerun_ops.count("SET TBLPROPERTIES") == 1, rerun_ops
    assert table_property(rig.spark, rig.tgt, "handuflow.sourceVersion") == str(version)
    # Rows the first attempt wrote keep its run id: the re-run changed nothing (except
    # FULL_LOAD, whose reload rewrites every row).
    if load_type == "FULL_LOAD":
        rig.assert_target_matches(version, "after the re-run")
    else:
        _assert_matches_with_failed_run_ids(rig, version)
    assert result.target_version == latest_version(rig.spark, rig.tgt), result
    if load_type == "FULL_LOAD":  # a reload: every row is read and written again
        n = len(rig.state().rows)
        assert counts(result) == (n, n, 0, 0, n), counts(result)
    if load_type == "APPEND_LOAD":  # "appends nothing"
        assert (result.records_inserted, result.records_written) == (0, 0), counts(result)


def _assert_matches_with_failed_run_ids(rig: Rig, version: int) -> None:
    rig.assert_target_matches(version, "after the re-run")
    upserts, _ = rig.expected_change_keys(version)
    rows = rig.state().rows
    for row in rows:
        if rig.load_type == "SCD_TYPE_2" and not row["__x_is_current"]:
            continue
        if row["id"] in upserts:
            assert row["__x_run_id"] == FAILED_RUN, row
    assert RETRY_RUN not in {r["__x_run_id"] for r in rows}


@pytest.mark.parametrize("load_type", KEYED)
def test_rerun_after_progress_fault_reports_what_its_own_commit_did(
    make_rig: Callable[..., Rig], load_type: str
) -> None:
    """QA-REFUTES C33 (crash side): the re-run's LoadResult counts describe its own commit.

    C33 suspected that a re-run's MERGE that changes nothing writes no Delta commit, so
    ``_last_commit`` (history(1)) would return the first attempt's MERGE metrics. On
    Delta 4.5 the no-op MERGE is recorded as its own commit (asserted below), so the
    counts are the re-run's: this candidate does not reproduce on the crash side.

    docs "LoadResult": records_inserted/updated/deleted are "What the target commit did";
    records_written is inserted plus updated; records_read is the change feed rows read
    (the same range L+1..V is read again). The re-run's MERGE matches nothing, so
    inserted, updated, deleted and written must all be 0, and not the first attempt's
    numbers.
    """

    rig = make_rig(load_type)
    _, version, _ = _fail_progress(rig)
    failed_version = latest_version(rig.spark, rig.tgt)
    result = rig.load(RETRY_RUN)
    assert result.success, result
    assert data_ops(ops_after(rig.spark, rig.tgt, failed_version)) == ["MERGE"]
    read, *_ = rig.expected_counts(version)
    assert counts(result) == (read, 0, 0, 0, 0), (
        f"re-run LoadResult (read, inserted, updated, deleted, written) {counts(result)}, "
        f"expected {(read, 0, 0, 0, 0)}"
    )
