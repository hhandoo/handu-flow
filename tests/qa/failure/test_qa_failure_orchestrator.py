"""Orchestrator-level failures: a failed wave, POST_LOAD failures, log storage failures.

README.md, "Errors and logging":
  "run() returns success=False with the stage and reason when validation or a data
   quality check fails. A load failure is logged and raised (DataFlowError, code
   HF-DISPATCH-002, with the original error chained)."
  "All handu-flow errors are HanduflowError subclasses with a stable code"
  "Each run logs to <directory>/<log_directory_name>/YYYY/MM/DD/<log_file_name>_<run_id>.log"
docs/ARCHITECTURE.md: "A failed feed stops the later waves and raises DataFlowError
  (HF-DISPATCH-002)." "8. Post-load DQ ... Any failed check -> RunResult(success=False,
  stage=POST_LOAD_CHECKS)". Orchestrator.run: "loads are not undone after a failed
  post-load check". There is no atomicity across tables: a feed that finished in the
  failed wave stays loaded (asserted, not assumed otherwise).
"""

from __future__ import annotations

import errno
import re
import threading
from pathlib import Path
from typing import Any

import pytest
from hf_qa_failure_faults import (
    BASE_ROWS,
    BUSINESS,
    SCHEMA,
    Injected,
    SqlSpy,
    TaskFault,
    chain_text,
    history,
    immutable,
    is_vacuum,
    outcome,
)
from hf_qa_helpers import (
    Project,
    World,
    assert_same_rows,
    feed_yaml,
    latest_version,
    snapshot,
    table_property,
    table_rows,
)

from handuflow import HanduflowError
from handuflow.data_flow_manager.exceptions import LoadExecutionError
from handuflow.data_flow_manager.load_manager import LoadManager
from handuflow.data_quality.checks.null_check import NullCheck
from handuflow.orchestrator.run_result import RunResult, RunStage
from handuflow.platform.exceptions import DataFlowError, LoadErrors
from handuflow.platform.storage.providers.local import LocalStorageProvider

LINE_START = re.compile(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2},\d{3} - ")


def _three_feed_project(world: World, root: Path) -> Project:
    """Wave 0: A (INCREMENTAL_CDC) and B (SCD_TYPE_2); wave 1: C (FULL_LOAD) after B."""

    for name in ("a", "b", "c"):
        world.create_source(SCHEMA, BASE_ROWS, name=name)
    project = Project(root, staging_db=world.staging_db)
    s, t = world.source_db, world.target_db
    project.add_feed("a.yml", feed_yaml("fa", "INCREMENTAL_CDC", (s, "a"), (t, "ta")))
    project.add_feed("b.yml", feed_yaml("fb", "SCD_TYPE_2", (s, "b"), (t, "tb")))
    project.add_feed("c.yml", feed_yaml("fc", "FULL_LOAD", (s, "c"), (t, "tc"), depends_on=["fb"]))
    return project


def _assert_loaded(world: World, source: str, target: str, label: str) -> None:
    rows = table_rows(world.spark, world.tgt(target))
    if "__x_is_current" in rows[0]:
        rows = [r for r in rows if r["__x_is_current"]]
    expected = snapshot(world.spark, world.src(source))
    assert_same_rows(expected, rows, BUSINESS, label=label)
    assert table_property(world.spark, world.tgt(target), "handuflow.sourceVersion") == str(
        latest_version(world.spark, world.src(source))
    ), label


def test_failed_wave_reports_the_feed_error_and_keeps_finished_feeds(
    world: World, tmp_path: Path
) -> None:
    """Feed B fails in step 8 (VACUUM refused); A in the same wave finished; C waits on B.

    Expected (README, ARCHITECTURE): Orchestrator.run raises LoadExecutionError
    (DataFlowError, HF-DISPATCH-002) naming the failed feed, with B's VACUUM_FAILED error
    chained as __cause__ (and the injected error under it); the failure is logged; wave 1
    (C) never starts and POST_LOAD checks do not run. A stays loaded (no multi-table
    atomicity) and B's data commit stays. The re-run with the fault removed completes and
    loads C.
    """

    project = _three_feed_project(world, tmp_path / "project")
    with pytest.MonkeyPatch.context() as mp:
        spy = SqlSpy(world.spark).install(mp)
        spy.fail_when = is_vacuum(world.tgt("tb"))
        error = outcome(lambda: project.run(world.spark))
    assert isinstance(error, LoadExecutionError), repr(error)
    assert isinstance(error, DataFlowError) and isinstance(error, HanduflowError)
    assert error.code == "HF-DISPATCH-002"
    assert error.context["wave"] == 0 and error.context["feeds"] == ["fb"], error.context
    assert [r.unique_identifier for r in error.failed_results] == ["fb"]
    cause = error.__cause__
    assert isinstance(cause, DataFlowError) and cause.code == LoadErrors.VACUUM_FAILED.code
    assert isinstance(cause.__cause__, Injected), chain_text(error)

    log = project.log_text()
    assert "[Wave 0] Feed failed: fb" in log
    assert "Loading failed, terminating workflow: [HF-DISPATCH-002]" in log
    assert "[Wave 1] Starting feed: fc" not in log
    assert "[POST_LOAD]" not in log
    assert not world.spark.catalog.tableExists(world.tgt("tc"))
    _assert_loaded(world, "a", "ta", "A, finished in the failed wave")
    _assert_loaded(world, "b", "tb", "B, committed before its VACUUM failed")
    a_history, b_history = (
        history(world.spark, world.tgt("ta")),
        history(world.spark, world.tgt("tb")),
    )

    result = project.run(world.spark)
    assert isinstance(result, RunResult) and result.success, result
    assert result.stage == RunStage.COMPLETED
    _assert_loaded(world, "c", "tc", "C, loaded by the re-run")
    assert history(world.spark, world.tgt("ta")) == a_history, "A was rewritten"
    assert history(world.spark, world.tgt("tb")) == b_history, "B was rewritten"


def _checked_project(world: World, root: Path) -> Project:
    project = Project(root, staging_db=world.staging_db)
    checks = [
        {
            "check_group_identifier": "fq_post_names",
            "description": "no NULL names in the target",
            "run_type": "POST_LOAD",
            "column": "name",
            "checks": [{"name": "null_check"}],
        }
    ]
    project.add_feed(
        "q.yml",
        feed_yaml(
            "fq",
            "INCREMENTAL_CDC",
            (world.source_db, "src"),
            (world.target_db, "tgt"),
            checks=checks,
        ),
    )
    return project


def test_failed_post_load_check_reports_the_stage_and_keeps_the_loads(
    world: World, tmp_path: Path
) -> None:
    """A POST_LOAD null_check fails on the loaded data.

    Expected: RunResult(success=False, stage=POST_LOAD_CHECKS, reason "[1] post-load data
    quality check(s) failed, the loads are not undone."), the failed check logged at ERROR
    with its counts, the load committed (target == oracle). A re-run with nothing changed
    reports the same and writes nothing; after the source is fixed the run completes.
    """

    world.create_source(SCHEMA, [*BASE_ROWS, (9, None, 90)])
    project = _checked_project(world, tmp_path / "project")
    first = project.run(world.spark)
    assert isinstance(first, RunResult), repr(first)
    assert not first.success and first.stage == RunStage.POST_LOAD_CHECKS, first
    assert first.reason == "[1] post-load data quality check(s) failed, the loads are not undone."
    log = project.log_text()
    assert "[POST_LOAD] data quality check failed: group [fq_post_names], check [null_check]" in log
    assert "[1] of [9] row(s) failed" in log
    assert f"did not complete, stopped at stage [POST_LOAD_CHECKS]: {first.reason}" in log
    _assert_loaded(world, "src", "tgt", "after the failed POST_LOAD check")
    ops = history(world.spark, world.tgt())

    second = project.run(world.spark)
    assert (second.success, second.stage, second.reason) == (False, first.stage, first.reason)
    assert history(world.spark, world.tgt()) == ops, "an unchanged re-run wrote to the target"

    world.sql(f"UPDATE {world.src()} SET name = 'fixed' WHERE id = 9")
    third = project.run(world.spark)
    assert third.success and third.stage == RunStage.COMPLETED, third
    _assert_loaded(world, "src", "tgt", "after the source was fixed")


def test_post_load_check_that_cannot_execute_is_reported_as_a_handuflow_error(
    world: World, tmp_path: Path, task_fault: TaskFault
) -> None:
    """Regression for QA defect NEW-failure-4 (fixed): a Spark failure inside a POST_LOAD
    check used to escape raw.

    README "Errors and logging": "All handu-flow errors are HanduflowError subclasses with
    a stable code"; ERROR_CODES.md defines HF-DATA-QUALITY-013 CHECK_EXECUTION_FAILED
    ("The data quality check execution failed.") and HF-DATA-QUALITY-999 UNKNOWN. The
    null_check's count job fails in a task (as an executor loss or a storage error would).
    Expected: RunResult(success=False, stage=POST_LOAD_CHECKS) or a HanduflowError with a
    code; the load stays committed either way. Was: the raw pyspark exception
    propagated out of Orchestrator.run.
    """

    world.create_source(SCHEMA, BASE_ROWS)
    project = _checked_project(world, tmp_path / "project")
    original = NullCheck._generate_test_table_df

    def failing_frame(self: NullCheck) -> Any:
        task_fault.arm("error")
        return task_fault.wrap(original(self))

    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(NullCheck, "_generate_test_table_df", failing_frame)
        result = outcome(lambda: project.run(world.spark))
    task_fault.disarm()
    _assert_loaded(world, "src", "tgt", "after the failed check execution")
    if isinstance(result, RunResult):
        assert not result.success and result.stage == RunStage.POST_LOAD_CHECKS, result
    else:
        assert TaskFault.MESSAGE in chain_text(result)
        assert isinstance(result, HanduflowError), (
            f"POST_LOAD check failure raised {type(result).__module__}."
            f"{type(result).__name__}, not a HanduflowError"
        )
    rerun = project.run(world.spark)
    assert rerun.success and rerun.stage == RunStage.COMPLETED, rerun


def _log_files(project: Project) -> list[Path]:
    return sorted(project.root.glob("logs/**/*.log"))


def test_unwritable_log_directory_follows_the_python_logging_contract(
    world: World, tmp_path: Path, capfd: pytest.CaptureFixture[str]
) -> None:
    """Pins documented behaviour; QA review NEW-failure-1: not a defect, see verifier
    reasoning.

    README "Errors and logging": each run logs to its file "through Python ``logging``".
    The standard library contract (logging.Handler.emit / handleError) is that a failed
    log write never breaks the application: with ``logging.raiseExceptions`` (the
    default) the error is reported on stderr as "--- Logging error ---" and the program
    goes on. No doc says a run fails when its log cannot be written. With the log
    directory immutable, the oracle is: the run completes, the data equals the source
    (independent read), the failed writes are reported on stderr, and no log file exists.
    """

    import logging

    assert logging.raiseExceptions, "precondition: the stdlib default reports log errors"
    world.create_source(SCHEMA, BASE_ROWS)
    project = _checked_project(world, tmp_path / "project")
    logs = project.root / "logs"
    logs.mkdir(parents=True)
    with immutable(logs):
        result = outcome(lambda: project.run(world.spark))
    stderr = capfd.readouterr().err
    assert isinstance(result, RunResult), chain_text(result)
    assert result.success and result.stage == RunStage.COMPLETED, result
    _assert_loaded(world, "src", "tgt", "loaded with an unwritable log directory")
    assert "--- Logging error ---" in stderr, "the failed log writes were not reported"
    assert _log_files(project) == []


def test_log_storage_exhausted_during_the_load_keeps_earlier_log_and_data_intact(
    world: World, tmp_path: Path
) -> None:
    """ENOSPC from the storage provider for every log write during the load stage.

    Invariant, not stated in docs: a failed log write (StorageProvider.write_safe writes a
    temporary file, then moves it over the log) never truncates or corrupts the log
    already written, and does not change what is loaded. Asserted: the run completes,
    the target equals the oracle, the log still holds the validation records written
    before the fault and the records after it, every line is a whole record, and the
    load-stage records are missing (they are lost; see
    test_unwritable_log_directory_follows_the_python_logging_contract).
    """

    world.create_source(SCHEMA, BASE_ROWS)
    project = _checked_project(world, tmp_path / "project")
    full = threading.Event()
    failed_writes: list[str] = []
    write = LocalStorageProvider._write
    dispatch = LoadManager.dispatch_load

    def exhausted(self: LocalStorageProvider, path: Any, data: bytes, **kwargs: Any) -> None:
        if full.is_set():
            failed_writes.append(str(path.uri))
            raise OSError(errno.ENOSPC, "No space left on device (QA injected)", str(path.uri))
        write(self, path, data, **kwargs)

    def dispatch_while_full(self: LoadManager) -> Any:
        full.set()
        try:
            return dispatch(self)
        finally:
            full.clear()

    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(LocalStorageProvider, "_write", exhausted)
        mp.setattr(LoadManager, "dispatch_load", dispatch_while_full)
        result = project.run(world.spark)
    assert result.success and result.stage == RunStage.COMPLETED, result
    assert failed_writes, "precondition: log writes failed during the load"
    _assert_loaded(world, "src", "tgt", "loaded while log storage was full")
    files = _log_files(project)
    assert len(files) == 1, files
    text = files[0].read_text(encoding="utf-8")
    assert "System validation completed and no issues have been detected." in text
    assert "Thank you for using handu-flow" in text
    assert "[Wave 0] Starting feed: fq" not in text
    lines = text.splitlines()
    assert LINE_START.match(lines[0]) and LINE_START.match(lines[-1]), (lines[0], lines[-1])
    assert text.endswith("\n"), "the last record was cut off"
    assert text.index("System validation completed") < text.index("Thank you for using")
