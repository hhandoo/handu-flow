"""Shared helpers for the stage 6 (dispatch) contract tests.

Real load strategies need Spark and Delta tables. These tests replace them with
recording fakes, so they check only how the dispatcher runs the plan.
"""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime
from types import SimpleNamespace
from typing import Any

from hf_planning_helpers import manifest  # noqa: F401  (re-exported for tests)

from handuflow.data_flow_manager.dataclass.load_manifest import LoadManifest
from handuflow.data_flow_manager.dataclass.load_plan import LoadPlan
from handuflow.data_flow_manager.dataclass.load_result import LoadResult
from handuflow.data_flow_manager.load_planner import LoadPlanner

Behaviour = Callable[[LoadManifest], Any]


@dataclass
class Event:
    feed_id: str
    kind: str  # "start" or "end"
    at: float
    thread: str


@dataclass
class Recorder:
    """Collects what the fake strategies were asked to do."""

    behaviours: dict[str, Behaviour] = field(default_factory=dict)
    events: list[Event] = field(default_factory=list)
    calls: list[tuple[str, LoadManifest, Any]] = field(default_factory=list)
    lock: threading.Lock = field(default_factory=threading.Lock)

    def record(self, feed_id: str, kind: str) -> None:
        with self.lock:
            self.events.append(
                Event(feed_id, kind, time.monotonic(), threading.current_thread().name)
            )

    def started(self) -> list[str]:
        return [event.feed_id for event in self.events if event.kind == "start"]

    def finished(self) -> list[str]:
        return [event.feed_id for event in self.events if event.kind == "end"]

    def strategy(self, load_type: str) -> type:
        recorder = self

        class FakeStrategy:
            def __init__(self, load_manifest: LoadManifest, configuration_context: Any) -> None:
                self.load_manifest = load_manifest
                self.configuration_context = configuration_context

            def execute(self) -> Any:
                feed_id = self.load_manifest.feed_meta.unique_identifier
                with recorder.lock:
                    recorder.calls.append(
                        (load_type, self.load_manifest, self.configuration_context)
                    )
                recorder.record(feed_id, "start")
                try:
                    behaviour = recorder.behaviours.get(feed_id)
                    if behaviour is not None:
                        outcome = behaviour(self.load_manifest)
                        # A behaviour that only waits or sleeps returns no LoadResult;
                        # the fake still honours execute() -> LoadResult (QA C53).
                        if isinstance(outcome, LoadResult):
                            return outcome
                    return ok_result(load_type)
                finally:
                    recorder.record(feed_id, "end")

        FakeStrategy.__name__ = f"Fake_{load_type}"
        return FakeStrategy


def ok_result(load_type: str = "FULL_LOAD", success: bool = True) -> LoadResult:
    now = datetime.now()
    return LoadResult(
        success=success,
        load_type=load_type,
        started_at=now,
        completed_at=now,
        error_message=None if success else "load reported failure",
    )


def plan_for(edges: dict[str, list[str]], load_type: str = "FULL_LOAD") -> LoadPlan:
    manifests = []
    for feed_id, deps in edges.items():
        item = manifest(feed_id, *deps)
        item.load_type = load_type
        manifests.append(item)
    return LoadPlanner().build_plan(manifests)


def fake_context(logger: logging.Logger | None = None) -> Any:
    """A stand-in ConfigurationContext; strategies are fakes, so only logging is real."""

    logger = logger or logging.getLogger("HFDispatch.unused")
    return SimpleNamespace(
        logging=SimpleNamespace(logger=logger),
        spark_config=None,
        restore=SimpleNamespace(enabled=False),
    )
