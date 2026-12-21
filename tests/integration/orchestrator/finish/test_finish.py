"""Stage 8: how a handu-flow run ends.

After the loads, the run should close its log, run the post-load checks,
and tell the caller whether it worked.
"""

from __future__ import annotations

from pathlib import Path

from hf_finish_helpers import CLOSING, Run, check_result, drop_loggers, write_hf_dir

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
