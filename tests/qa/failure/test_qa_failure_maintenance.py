"""Faults in step 8 (maintenance: partitioning, OPTIMIZE, VACUUM) after the data commit.

docs/load-types.md, "The standard load sequence":
  "8. Maintain. Apply partition_columns, run optimize_command when enabled, and run vacuum
   with feed_meta.vacuum_hours."
  "4. ... L == V: the source is unchanged. Nothing is written to staging or target."
docs/CONFIGURATION.md, feed_specs: "partition_columns: Optional list; the target is
  partitioned by these columns." "optimize_command: ... Runs OPTIMIZE after the load."
docs/ERROR_CODES.md: HF-LOAD-007 OPTIMIZE_FAILED, HF-LOAD-008 VACUUM_FAILED.
README.md, "Errors and logging": "All handu-flow errors are HanduflowError subclasses with
  a stable code".

A step-8 failure happens after steps 6 and 7 committed. The tests record what is then
committed (data and progress), that the failure is reported, and what a re-run does once
the fault is removed (C45: the source is unchanged, so the re-run returns UNCHANGED and the
failed maintenance is never retried).
"""

from __future__ import annotations

from collections.abc import Callable

import pytest
from hf_qa_failure_checks import DATA_OPS
from hf_qa_failure_faults import (
    FAILED_RUN,
    LOAD_TYPES,
    RETRY_RUN,
    Injected,
    Rig,
    SqlSpy,
    counts,
    data_ops,
    is_vacuum,
    ops_after,
)
from hf_qa_helpers import latest_version, table_property

from handuflow import HanduflowError
from handuflow.data_flow_manager.dataclass.optimize_command import OptimizeCommand
from handuflow.platform.exceptions import DataFlowError, LoadErrors

BROKEN_OPTIMIZE = OptimizeCommand(enabled=True, zorder_by=["no_such_column"])
FIXED_OPTIMIZE = OptimizeCommand(enabled=True, zorder_by=["qty"])


def _committed_then_failed(rig: Rig, before: int, version: int, label: str) -> list[str]:
    """Steps 6 and 7 committed: one data commit, one progress commit, target == oracle."""

    ops = ops_after(rig.spark, rig.tgt, before)
    assert len(data_ops(ops)) == 1 and ops[0] in DATA_OPS[rig.load_type], f"{label}: {ops}"
    assert ops.count("SET TBLPROPERTIES") == 1, f"{label}: {ops}"
    assert table_property(rig.spark, rig.tgt, "handuflow.sourceVersion") == str(version)
    rig.assert_target_matches(version, label)
    assert rig.state().staging_exists, f"{label}: staging should still be there"
    return ops


@pytest.mark.parametrize("load_type", LOAD_TYPES)
def test_optimize_failure_after_commit_is_reported_with_its_code(
    make_rig: Callable[..., Rig], load_type: str
) -> None:
    """OPTIMIZE fails in step 8 (zorder_by names a column the target does not have).

    Expected: DataFlowError HF-LOAD-007 (OPTIMIZE_FAILED) with the Spark error as
    __cause__; steps 6 and 7 are committed (target == oracle at V, sourceVersion = V); no
    OPTIMIZE commit; VACUUM (after OPTIMIZE in step 8) did not run. A re-run with the
    command fixed and the source unchanged is UNCHANGED (step 4): no rows, no commits.
    """

    rig = make_rig(load_type)
    rig.setup()
    before = latest_version(rig.spark, rig.tgt)
    version = rig.change()
    rig.specs["optimize_command"] = BROKEN_OPTIMIZE
    with pytest.MonkeyPatch.context() as mp:
        spy = SqlSpy(rig.spark).install(mp)
        with pytest.raises(DataFlowError) as info:
            rig.load(FAILED_RUN)
    error = info.value
    assert error.code == LoadErrors.OPTIMIZE_FAILED.code == "HF-LOAD-007", error
    assert error.context["feed"] == "feed"
    assert error.__cause__ is not None and "no_such_column" in str(error.__cause__)
    assert spy.matching("OPTIMIZE") and not spy.matching("VACUUM")
    ops = _committed_then_failed(rig, before, version, "after the OPTIMIZE failure")
    assert "OPTIMIZE" not in ops

    rig.specs["optimize_command"] = FIXED_OPTIMIZE
    failed_version = latest_version(rig.spark, rig.tgt)
    result = rig.load(RETRY_RUN)
    assert result.success and result.load_mode == "UNCHANGED", result
    assert counts(result) == (0, 0, 0, 0, 0)
    assert latest_version(rig.spark, rig.tgt) == failed_version
    rig.assert_target_matches(version, "after the UNCHANGED re-run")


@pytest.mark.parametrize("load_type", ["FULL_LOAD", "INCREMENTAL_CDC"])
def test_failed_optimize_is_applied_once_the_command_is_fixed(
    make_rig: Callable[..., Rig], load_type: str
) -> None:
    """QA-DEFECT C45: a failed OPTIMIZE is never retried; the next run reports success.

    docs CONFIGURATION.md: optimize_command "Runs OPTIMIZE after the load"; load-types.md
    step 8 runs it in every load. After the OPTIMIZE of the load that committed V failed,
    the operator fixes the command and re-runs. Invariant asserted: once a run reports
    success, the configured OPTIMIZE has run on the data committed for V. Actual: the
    re-run returns UNCHANGED before step 8 (step 4, "L == V"), so OPTIMIZE never runs
    until the source changes again, while every later run reports success.
    """

    rig = make_rig(load_type)
    rig.setup()
    rig.change()
    rig.specs["optimize_command"] = BROKEN_OPTIMIZE
    with pytest.raises(DataFlowError, match="OPTIMIZE"):
        rig.load(FAILED_RUN)
    data_commit = max(v for v, op in rig.state().ops if op in DATA_OPS[load_type])

    rig.specs["optimize_command"] = FIXED_OPTIMIZE
    result = rig.load(RETRY_RUN)
    assert result.success, result
    assert "OPTIMIZE" in ops_after(rig.spark, rig.tgt, data_commit), (
        f"run reported success ({result.load_mode}) but the configured OPTIMIZE never ran "
        f"after the data commit {data_commit}: {rig.state().ops}"
    )


@pytest.mark.parametrize("load_type", LOAD_TYPES)
def test_vacuum_failure_after_commit_is_reported_with_its_code(
    make_rig: Callable[..., Rig], load_type: str
) -> None:
    """VACUUM fails in step 8 (the Spark ``VACUUM`` statement raises, e.g. storage refusal).

    Expected: DataFlowError HF-LOAD-008 (VACUUM_FAILED) with the injected error as
    __cause__ and the feed, target and vacuum_hours in its context; steps 6 and 7
    committed; the re-run with the fault removed and the source unchanged is UNCHANGED and
    writes nothing.
    """

    rig = make_rig(load_type)
    rig.setup()
    before = latest_version(rig.spark, rig.tgt)
    version = rig.change()
    with pytest.MonkeyPatch.context() as mp:
        spy = SqlSpy(rig.spark).install(mp)
        spy.fail_when = is_vacuum(rig.tgt)
        with pytest.raises(DataFlowError) as info:
            rig.load(FAILED_RUN)
    error = info.value
    assert error.code == LoadErrors.VACUUM_FAILED.code == "HF-LOAD-008", error
    assert isinstance(error.__cause__, Injected), repr(error.__cause__)
    assert error.context["vacuum_hours"] == 168
    assert error.context["target"].replace("`", "") == rig.tgt
    assert spy.failures == 1
    _committed_then_failed(rig, before, version, "after the VACUUM failure")

    failed_version = latest_version(rig.spark, rig.tgt)
    result = rig.load(RETRY_RUN)
    assert result.success and result.load_mode == "UNCHANGED", result
    assert latest_version(rig.spark, rig.tgt) == failed_version
    rig.assert_target_matches(version, "after the UNCHANGED re-run")


def test_failed_vacuum_runs_again_on_the_next_successful_run(
    make_rig: Callable[..., Rig],
) -> None:
    """QA-DEFECT C45: after a failed VACUUM, the next successful run never vacuums.

    docs load-types.md step 8 ("run vacuum with feed_meta.vacuum_hours"), "Every load
    type, every run, follows the same steps". Invariant asserted: a run that reports
    success has vacuumed the target with vacuum_hours after its last data commit. Actual:
    the re-run returns UNCHANGED before step 8; VACUUM is skipped until the source changes.
    """

    rig = make_rig("SCD_TYPE_2")
    rig.setup()
    rig.change()
    with pytest.MonkeyPatch.context() as mp:
        spy = SqlSpy(rig.spark).install(mp)
        spy.fail_when = is_vacuum(rig.tgt)
        with pytest.raises(DataFlowError, match="VACUUM"):
            rig.load(FAILED_RUN)
    with pytest.MonkeyPatch.context() as mp:
        spy = SqlSpy(rig.spark).install(mp)
        result = rig.load(RETRY_RUN)
    assert result.success, result
    assert spy.matching("VACUUM"), (
        f"run reported success ({result.load_mode}) without the VACUUM that failed before"
    )


def _add_partitioning(rig: Rig, columns: list[str]) -> pytest.ExceptionInfo[Exception]:
    """Initial load, change the source, then load with partition_columns = ``columns``."""

    rig.setup()
    rig.change()
    rig.specs["partition_columns"] = columns
    with pytest.raises(Exception) as info:
        rig.load(FAILED_RUN)
    return info


def test_partitioning_failure_after_commit_is_reported_as_a_handuflow_error(
    make_rig: Callable[..., Rig],
) -> None:
    """QA-DEFECT NEW-failure-2: a step-8 partitioning failure escapes as a raw Spark error.

    README "Errors and logging": "All handu-flow errors are HanduflowError subclasses with
    a stable code". OPTIMIZE and VACUUM failures in the same step are wrapped
    (HF-LOAD-007/008, with feed and target context); a failure of the partition rewrite in
    step 8 (here partition_columns names a column the source does not have, which
    validation cannot know) surfaces as a bare AnalysisException without a code or the
    feed, after the data and progress commits.
    """

    rig = make_rig("INCREMENTAL_CDC")
    info = _add_partitioning(rig, ["nme"])
    assert table_property(rig.spark, rig.tgt, "handuflow.sourceVersion") != str(
        rig.initial_version
    ), "precondition: the data and progress were committed before step 8 failed"
    assert isinstance(info.value, HanduflowError), (
        f"step-8 partitioning failure raised {type(info.value).__module__}."
        f"{type(info.value).__name__}, not a HanduflowError: {str(info.value)[:200]}"
    )


def test_partitioning_is_applied_once_the_partition_columns_are_fixed(
    make_rig: Callable[..., Rig],
) -> None:
    """QA-DEFECT C45: partition_columns fixed after a failed step 8 are never applied.

    docs CONFIGURATION.md: "partition_columns: ... the target is partitioned by these
    columns." The load that adds partition_columns (with a typo) commits data and
    progress, then fails in step 8. The operator fixes the column name and re-runs with
    the source unchanged. Invariant asserted: after the run reports success the target is
    partitioned by partition_columns. Actual: UNCHANGED returns before step 8, so the
    target stays unpartitioned until the source changes.
    """

    rig = make_rig("INCREMENTAL_CDC")
    _add_partitioning(rig, ["nme"])
    rig.specs["partition_columns"] = ["name"]
    result = rig.load(RETRY_RUN)
    assert result.success, result
    detail = rig.spark.sql(f"DESCRIBE DETAIL {rig.tgt}").first()
    assert list(detail["partitionColumns"]) == ["name"], (
        f"run reported success ({result.load_mode}) but the target is partitioned by "
        f"{list(detail['partitionColumns'])}, not by partition_columns ['name']"
    )
