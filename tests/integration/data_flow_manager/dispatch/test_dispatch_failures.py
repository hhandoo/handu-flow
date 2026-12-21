"""Stage 6: what the dispatcher does when a feed fails.

A failed wave must stop the run before later waves start, because later feeds
depend on it. The failure should be reported with every feed that failed.
"""

from __future__ import annotations

import time

import pytest
from hf_dispatch_helpers import Recorder, fake_context, manifest, ok_result, plan_for

from handuflow.data_flow_manager.exceptions import LoadExecutionError
from handuflow.data_flow_manager.load_dispatcher import LoadDispatcher
from handuflow.data_flow_manager.load_planner import LoadPlanner
from handuflow.platform.exceptions import HanduflowError


def _boom(_manifest: object) -> None:
    raise RuntimeError("boom")


def _dispatch(plan: object) -> Exception | None:
    try:
        LoadDispatcher(fake_context()).dispatch_plan(plan)
    except Exception as error:  # noqa: BLE001 - the tests inspect it
        return error
    return None


def test_a_failing_feed_stops_later_waves(recorder: Recorder) -> None:
    """
    If wave 0 fails, nothing in wave 1 starts.
    """
    recorder.behaviours["a"] = _boom

    error = _dispatch(plan_for({"a": [], "b": ["a"]}))

    assert error is not None
    assert "b" not in recorder.started()


def test_a_failing_feed_lets_its_wave_siblings_finish(recorder: Recorder) -> None:
    """
    A failure in a parallel wave does not leave sibling loads half-run, and
    later waves still do not start.
    """
    recorder.behaviours["a"] = _boom
    recorder.behaviours["b"] = lambda _m: time.sleep(0.1)

    error = _dispatch(plan_for({"a": [], "b": [], "c": ["b"]}))

    assert error is not None
    assert "b" in recorder.finished()
    assert "c" not in recorder.started()


def test_a_failed_wave_raises_load_execution_error_listing_every_failed_feed(
    recorder: Recorder,
) -> None:
    """
    LoadExecutionError exists for this: "Raised when a load wave fails and later
    waves must not start". It should carry a result for each failed feed.
    """
    recorder.behaviours["a"] = _boom
    recorder.behaviours["b"] = _boom

    error = _dispatch(plan_for({"a": [], "b": [], "ok": [], "later": ["ok"]}))

    assert isinstance(error, LoadExecutionError), f"got {type(error).__name__}: {error}"
    failed = {result.unique_identifier: result for result in error.failed_results}
    assert sorted(failed) == ["a", "b"]
    assert all(not result.success and result.wave_index == 0 for result in failed.values())


def test_a_load_that_reports_failure_stops_later_waves(recorder: Recorder) -> None:
    """
    A strategy can report failure by returning LoadResult(success=False). That
    must stop dependent feeds just as an exception does.
    """
    recorder.behaviours["a"] = lambda _m: ok_result(success=False)

    _dispatch(plan_for({"a": [], "b": ["a"]}))

    assert "b" not in recorder.started(), "b loaded although its dependency a reported failure"


def test_an_unsupported_load_type_is_a_handuflow_error(recorder: Recorder) -> None:
    """
    A load type with no strategy is a configuration problem: report it with a
    handu-flow error naming the feed and the type, not a bare KeyError.
    """
    odd = manifest("orders")
    odd.load_type = "NO_SUCH_LOAD"

    error = _dispatch(LoadPlanner().build_plan([odd]))

    assert isinstance(error, HanduflowError), f"got {type(error).__name__}: {error}"
    assert "orders" in str(error.context) + error.message
    assert "NO_SUCH_LOAD" in str(error.context) + error.message


def test_an_unsupported_load_type_is_found_before_any_feed_loads(recorder: Recorder) -> None:
    """
    Every load type is known before wave 0. Finding a bad one only when its wave
    comes up would leave earlier waves loaded and the run half done.
    """
    last = manifest("last", "first")
    last.load_type = "NO_SUCH_LOAD"

    error = _dispatch(LoadPlanner().build_plan([manifest("first"), last]))

    assert error is not None
    assert recorder.started() == [], "wave 0 loaded before the bad load type was noticed"


@pytest.mark.parametrize("failing", ["a", "b"])
def test_failure_is_raised_whichever_feed_fails(recorder: Recorder, failing: str) -> None:
    """
    The run fails whichever feed of the wave fails.
    """
    recorder.behaviours[failing] = _boom

    assert _dispatch(plan_for({"a": [], "b": []})) is not None
