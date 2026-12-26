"""Stage 8: how a handu-flow run ends.

After the loads, the run should close its log, run the post-load checks,
and tell the caller whether it worked.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from hf_finish_helpers import CLOSING, Run, check_result, drop_loggers, write_hf_dir

from handuflow.platform.exceptions import DataFlowError, LoadErrors

# ------------------------------------------------------------------ the run log


def test_a_run_writes_one_log_file_named_after_its_run_id(run: Run) -> None:
    """
    The run's log file carries the run id that the orchestrator exposes.
    """
    run.start()

    assert run.orchestrator.run_id
    assert run.log_file().name == f"hf_log_{run.orchestrator.run_id}.log"


def test_the_log_opens_with_the_welcome_line(run: Run) -> None:
    """
    The first line of the run log is the welcome banner.
    """
    run.start()

    assert "Welcome to handu-flow" in run.log_lines()[0]


def test_closing_line_is_written_after_the_loads_finish(run: Run) -> None:
    """
    "Thank you for using handu-flow" marks the end of the run, so it must come
    after the loads, not before them.
    """
    run.start()

    assert run.line_index("stand-in: loads finished") < run.line_index(CLOSING)
    assert CLOSING in run.log_lines()[-1]


def test_a_failed_load_is_recorded_in_the_run_log(run: Run) -> None:
    """
    When loading fails, the run log says so at ERROR level. The log is the
    record of the run; the error must not live only in the caller's traceback.
    """
    run.load_error = RuntimeError("target table is locked")

    run.start_expecting_failure()

    errors = [line for line in run.log_lines() if line.startswith(("ERROR|", "CRITICAL|"))]
    assert any("target table is locked" in line for line in errors), run.log_lines()


def test_a_failed_load_does_not_reach_the_closing_line(run: Run) -> None:
    """
    After a load failure the run must not log its normal closing line.
    """
    run.load_error = RuntimeError("target table is locked")

    run.start_expecting_failure()

    assert not any(CLOSING in line for line in run.log_lines()), run.log_lines()


# ------------------------------------------------------------- the caller's view


def test_a_load_failure_reaches_the_caller(run: Run) -> None:
    """
    An exception from loading is not swallowed.
    """
    run.load_error = RuntimeError("target table is locked")

    _, error = run.start_expecting_failure()

    assert error is not None


@pytest.mark.parametrize(
    "error",
    [
        pytest.param(DataFlowError(LoadErrors.TARGET_LEASE_UNSUPPORTED), id="handuflow_error"),
        pytest.param(RuntimeError("history is unreadable"), id="unexpected_error"),
    ],
)
def test_a_failure_to_take_the_leases_is_logged_and_raised(run: Run, error: Exception) -> None:
    """
    An error of the lease / snapshot step other than HF-LOAD-023 reaches the caller and is
    in the run log at ERROR with its traceback, like a load error; nothing is loaded.
    """
    run.guard_error = error

    result, raised = run.start_expecting_failure()

    assert result is None
    assert raised is error
    index = run.line_index("Taking the target leases or pinning the sources failed")
    assert run.log_lines()[index].startswith("ERROR|")
    assert "Traceback (most recent call last):" in run.log_lines()[index + 1 :]
    assert run.calls == []


def test_a_held_lease_is_returned_not_raised(run: Run) -> None:
    """HF-LOAD-023 is a RunResult at stage LOAD_LEASE with its error code; nothing loads."""
    run.guard_error = DataFlowError(LoadErrors.TARGET_LEASE_HELD)

    result, raised = run.start_expecting_failure()

    assert raised is None
    assert (result.success, result.stage) == (False, "LOAD_LEASE")
    assert result.error_code == LoadErrors.TARGET_LEASE_HELD.code
    assert run.calls == []


def test_the_caller_can_tell_a_good_run_from_a_failed_validation(
    run: Run,
    tmp_path: Path,
) -> None:
    """
    A job or notebook running handu-flow needs to know whether the run worked:
    a failed validation must either raise or return something different from
    a successful run.
    """
    good = run.start()

    drop_loggers()
    root = tmp_path / "bad"
    write_hf_dir(root)
    bad_run = Run(root=root, monkeypatch=run.monkeypatch, validation_passes=False)
    bad, error = bad_run.start_expecting_failure()

    assert error is not None or bad != good, f"both runs returned {good!r}"


# ------------------------------------------------------------- data quality


def test_post_load_checks_run_after_the_loads(run: Run) -> None:
    """
    Validation accepts run_type POST_LOAD, so those checks must run once the
    loads are done.
    """
    run.start()

    assert "dq:POST_LOAD" in run.calls, run.calls
    assert run.calls.index("dispatch") < run.calls.index("dq:POST_LOAD")


def test_a_failed_pre_load_check_is_reported_in_the_run_log(run: Run) -> None:
    """
    A pre-load check that did not pass is logged as a warning or error naming
    its check group.
    """
    run.dq_results["PRE_LOAD"] = [check_result("orders_not_null", "PRE_LOAD", passed=False)]

    run.start_expecting_failure()

    flagged = [line for line in run.log_lines() if line.startswith(("WARNING|", "ERROR|"))]
    assert any("orders_not_null" in line for line in flagged), run.log_lines()


def test_a_failed_pre_load_check_stops_the_load(run: Run) -> None:
    """
    Pre-load checks exist to stop bad data before it is loaded: when one
    fails, nothing is loaded.
    """
    run.dq_results["PRE_LOAD"] = [check_result("orders_not_null", "PRE_LOAD", passed=False)]

    run.start_expecting_failure()

    assert "dispatch" not in run.calls


def test_passing_pre_load_checks_let_the_load_run(run: Run) -> None:
    """
    When every pre-load check passes, the loads run.
    """
    run.dq_results["PRE_LOAD"] = [check_result("orders_not_null", "PRE_LOAD", passed=True)]

    run.start()

    assert run.calls[:2] == ["dq:PRE_LOAD", "dispatch"]
