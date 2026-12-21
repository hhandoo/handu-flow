"""Stage 6: what LoadDispatcher.dispatch_plan returns when every feed loads.

Ported from the old planner/executor tests of this folder. Their wave, thread
and failure checks are covered by tests/integration/data_flow_manager/planning and
tests/integration/data_flow_manager/dispatch against the current API. The one
behaviour only they checked is that a successful dispatch reports success: it
returns a PlanResult with a successful FeedLoadResult for every feed.
"""

from __future__ import annotations

import logging
from datetime import datetime
from types import SimpleNamespace
from typing import Any

import pytest

import handuflow.data_flow_manager.load_dispatcher as load_dispatcher_module
from handuflow.data_flow_manager.dataclass.feed_meta import FeedMeta
from handuflow.data_flow_manager.dataclass.feed_specs import FeedSpecs
from handuflow.data_flow_manager.dataclass.load_manifest import LoadManifest
from handuflow.data_flow_manager.dataclass.load_result import LoadResult
from handuflow.data_flow_manager.dataclass.plan_result import PlanResult
from handuflow.data_flow_manager.load_dispatcher import LoadDispatcher
from handuflow.data_flow_manager.load_planner import LoadPlanner
from handuflow.dataclasses.address import Address


def _manifest(feed_id: str, *depends_on: str) -> LoadManifest:
    return LoadManifest(
        feed_meta=FeedMeta(unique_identifier=feed_id, depends_on=list(depends_on)),
        source_address=Address(catalog=None, namespace=("demo",), name=feed_id, format="delta"),
        target_address=Address(catalog=None, namespace=("test",), name=feed_id, format="delta"),
        load_type="FULL_LOAD",
        feed_specs=FeedSpecs(primary_key="id"),
    )


class _SucceedingStrategy:
    """Stands in for FullLoadStrategy, which would need Spark and Delta tables."""

    def __init__(self, load_manifest: LoadManifest, configuration_context: Any) -> None:
        self.load_manifest = load_manifest
        self.configuration_context = configuration_context

    def execute(self) -> LoadResult:
        now = datetime.now()
        return LoadResult(
            success=True,
            load_type=self.load_manifest.load_type,
            started_at=now,
            completed_at=now,
        )


@pytest.fixture
def dispatcher(monkeypatch: pytest.MonkeyPatch) -> LoadDispatcher:
    """A dispatcher whose FULL_LOAD strategy always succeeds."""

    monkeypatch.setattr(load_dispatcher_module, "STRATEGIES", {"FULL_LOAD": _SucceedingStrategy})
    context = SimpleNamespace(
        logging=SimpleNamespace(logger=logging.getLogger("HFLegacyDispatch")),
        spark_config=None,
    )
    return LoadDispatcher(context)  # type: ignore[arg-type]


def test_successful_dispatch_returns_a_successful_plan_result(dispatcher: LoadDispatcher) -> None:
    """
    C loads first, then A and B in parallel; the returned PlanResult is a success
    and holds a successful result for each feed, with the wave it ran in.
    """
    plan = LoadPlanner().build_plan([_manifest("C"), _manifest("A", "C"), _manifest("B", "C")])

    result = dispatcher.dispatch_plan(plan)

    assert isinstance(result, PlanResult), f"dispatch_plan returned {result!r}"
    assert result.success
    assert {feed.unique_identifier: feed.wave_index for feed in result.results} == {
        "C": 0,
        "A": 1,
        "B": 1,
    }
    assert all(feed.success for feed in result.results)
