"""Stage 6: LoadDispatcher runs a plan wave by wave.

Feeds in one wave run in parallel; a wave starts only once the previous wave
has finished; each feed is handed to the strategy for its load type.
"""

from __future__ import annotations

import logging
import threading
import time
import uuid

import pytest
from hf_dispatch_helpers import Recorder, fake_context, manifest, plan_for

from handuflow.data_flow_manager.load_dispatcher import LoadDispatcher
from handuflow.data_flow_manager.load_planner import LoadPlanner
from handuflow.data_flow_manager.load_strategy import STRATEGIES
from handuflow.platform.validation.validations.enforce_load_details import LOAD_TYPES


def test_empty_plan_runs_nothing(recorder: Recorder) -> None:
    """
    No feeds, no strategy calls.
    """
    LoadDispatcher(fake_context()).dispatch_plan(LoadPlanner().build_plan([]))

    assert recorder.calls == []


def test_every_feed_runs_once_with_its_manifest_and_the_context(recorder: Recorder) -> None:
    """
    Each manifest goes to its strategy exactly once, with the run's context.
    """
    context = fake_context()
    plan = plan_for({"a": [], "b": [], "c": ["a"], "d": ["c", "b"]})
    manifests = {m.feed_meta.unique_identifier: m for wave in plan for m in wave}

    LoadDispatcher(context).dispatch_plan(plan)

    assert sorted(recorder.started()) == ["a", "b", "c", "d"]
    for _, given_manifest, given_context in recorder.calls:
        assert given_manifest is manifests[given_manifest.feed_meta.unique_identifier]
        assert given_context is context


def test_strategy_is_chosen_by_load_type(recorder: Recorder) -> None:
    """
    The load_type of each manifest decides which strategy runs it.
    """
    full, test = manifest("full"), manifest("test")
    test.load_type = "TEST_LOAD"

    LoadDispatcher(fake_context()).dispatch_plan(LoadPlanner().build_plan([full, test]))

    chosen = {m.feed_meta.unique_identifier: load_type for load_type, m, _ in recorder.calls}
    assert chosen == {"full": "FULL_LOAD", "test": "TEST_LOAD"}


def test_a_wave_starts_only_after_the_previous_wave_has_finished(recorder: Recorder) -> None:
    """
    Every feed of wave N ends before any feed of wave N+1 starts.
    """
    for slow in ("a", "b", "c"):
        recorder.behaviours[slow] = lambda _m: time.sleep(0.05)
    plan = plan_for({"a": [], "b": [], "c": [], "d": ["a"], "e": ["b", "c"], "f": ["d", "e"]})

    LoadDispatcher(fake_context()).dispatch_plan(plan)

    events = {(event.feed_id, event.kind): event.at for event in recorder.events}
    for earlier, later in zip(plan.waves, plan.waves[1:], strict=False):
        last_end = max(events[(feed_id, "end")] for feed_id in earlier.unique_identifiers)
        first_start = min(events[(feed_id, "start")] for feed_id in later.unique_identifiers)
        assert last_end <= first_start, (earlier.index, later.index)


@pytest.mark.parametrize("width", [2, 5, 25])
def test_feeds_in_one_wave_run_at_the_same_time(recorder: Recorder, width: int) -> None:
    """
    All feeds of a parallel wave are in flight together. Each waits at a barrier
    for the others; run one after another they would time out.
    """
    barrier = threading.Barrier(width, timeout=5)
    ids = [f"f{index:02d}" for index in range(width)]
    for feed_id in ids:
        recorder.behaviours[feed_id] = lambda _m: barrier.wait()

    LoadDispatcher(fake_context()).dispatch_plan(plan_for({feed_id: [] for feed_id in ids}))

    assert sorted(recorder.finished()) == ids


def test_parallel_feeds_run_on_named_wave_threads(recorder: Recorder) -> None:
    """
    Worker threads are named after their wave, which makes thread dumps readable.
    """
    LoadDispatcher(fake_context()).dispatch_plan(
        plan_for({"a": [], "b": [], "c": ["a"], "d": ["a"]})
    )

    threads = {event.feed_id: event.thread for event in recorder.events}
    assert threads["a"].startswith("handuflow-wave-0")
    assert threads["c"].startswith("handuflow-wave-1")


@pytest.mark.parametrize("load_type", sorted(LOAD_TYPES))
def test_every_load_type_that_validation_accepts_can_be_dispatched(load_type: str) -> None:
    """
    Validation passes feeds with any of these load types, so the dispatcher must
    have a strategy for each of them.
    """
    assert load_type in STRATEGIES, f"{load_type} passes validation but has no load strategy"


def test_dispatch_progress_is_written_to_the_run_log(
    recorder: Recorder,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """
    Which wave and feed is running should be in the run's log, not only on stdout.
    """
    logger = logging.getLogger(f"HFDispatch{uuid.uuid4().hex[:8]}")
    caplog.set_level(logging.DEBUG, logger=logger.name)

    LoadDispatcher(fake_context(logger)).dispatch_plan(plan_for({"orders": []}))

    text = "\n".join(record.getMessage() for record in caplog.records).lower()
    assert "orders" in text and "wave" in text, "dispatch progress was printed to stdout only"
