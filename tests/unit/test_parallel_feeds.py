"""How many feeds of a wave load at the same time, and what an interrupt does to the rest."""

from __future__ import annotations

import logging
import threading
import time
from types import SimpleNamespace
from typing import Any, ClassVar

import pytest

from handuflow.data_flow_manager.dataclass.load_plan import LoadPlan, LoadWave
from handuflow.data_flow_manager.dataclass.load_result import LoadResult
from handuflow.data_flow_manager.exceptions import LoadExecutionError
from handuflow.data_flow_manager.load_dispatcher import LoadDispatcher
from handuflow.platform.configurator.dataclasses import OrchestrationConfiguration
from handuflow.platform.configurator.dataclasses.orchestration import (
    DEFAULT_MAX_PARALLEL_FEEDS,
    parse_orchestration_section,
)
from handuflow.platform.exceptions import ConfigurationError


class _Strategy:
    """Records how many loads run at once; ``behaviour`` decides what one feed does."""

    lock = threading.Lock()
    running = 0
    peak = 0
    ran: ClassVar[list[str]] = []
    behaviour: ClassVar[dict[str, BaseException]] = {}

    def __init__(self, load_manifest: Any, configuration_context: Any) -> None:
        self.feed = load_manifest.feed_meta.unique_identifier

    def execute(self) -> LoadResult:
        cls = type(self)
        with cls.lock:
            cls.running += 1
            cls.peak = max(cls.peak, cls.running)
            cls.ran.append(self.feed)
        try:
            time.sleep(0.03)
            if self.feed in cls.behaviour:
                raise cls.behaviour[self.feed]
        finally:
            with cls.lock:
                cls.running -= 1
        now = SimpleNamespace()
        return LoadResult(success=True, load_type="FAKE", started_at=now, completed_at=now)  # type: ignore[arg-type]


@pytest.fixture
def strategy() -> type[_Strategy]:
    _Strategy.running = _Strategy.peak = 0
    _Strategy.ran = []
    _Strategy.behaviour = {}
    return _Strategy


def _dispatch(strategy: type[_Strategy], feeds: int, limit: int | None) -> Any:
    context = SimpleNamespace(logging=SimpleNamespace(logger=logging.getLogger("hf-parallel")))
    if limit is not None:
        context.orchestration = OrchestrationConfiguration(max_parallel_feeds=limit)
    dispatcher = LoadDispatcher(context)  # type: ignore[arg-type]
    dispatcher._strategies = {"FAKE": strategy}  # type: ignore[dict-item]
    wave = LoadWave(
        index=0,
        manifests=[
            SimpleNamespace(
                load_type="FAKE", feed_meta=SimpleNamespace(unique_identifier=f"f{number:03d}")
            )  # type: ignore[misc]
            for number in range(feeds)
        ],
    )
    return dispatcher.dispatch_plan(LoadPlan(waves=[wave]))


def test_a_wide_wave_never_loads_more_feeds_at_once_than_configured(
    strategy: type[_Strategy],
) -> None:
    result = _dispatch(strategy, feeds=30, limit=4)
    assert strategy.peak == 4
    # Every feed ran once and the results keep the wave's order.
    assert [item.unique_identifier for item in result.results] == [f"f{n:03d}" for n in range(30)]
    assert sorted(strategy.ran) == [f"f{n:03d}" for n in range(30)]


def test_the_default_limit_bounds_a_wave_of_any_width(strategy: type[_Strategy]) -> None:
    _dispatch(strategy, feeds=60, limit=None)
    assert 1 < strategy.peak <= DEFAULT_MAX_PARALLEL_FEEDS


def test_a_limit_of_one_loads_one_feed_at_a_time(strategy: type[_Strategy]) -> None:
    _dispatch(strategy, feeds=5, limit=1)
    assert strategy.peak == 1


def test_a_failed_feed_does_not_keep_the_waiting_feeds_of_its_wave_from_loading(
    strategy: type[_Strategy],
) -> None:
    strategy.behaviour = {"f001": ValueError("broken")}
    with pytest.raises(LoadExecutionError) as caught:
        _dispatch(strategy, feeds=10, limit=2)
    assert len(strategy.ran) == 10
    assert [item.unique_identifier for item in caught.value.failed_results] == ["f001"]


def test_an_interrupt_starts_no_further_feed(strategy: type[_Strategy]) -> None:
    # With a limit some feeds still wait when the run is stopped: they must not start.
    strategy.behaviour = {"f000": KeyboardInterrupt()}
    with pytest.raises(KeyboardInterrupt):
        _dispatch(strategy, feeds=40, limit=2)
    assert len(strategy.ran) < 10


def test_the_section_is_optional_and_its_values_are_checked() -> None:
    assert parse_orchestration_section(None).max_parallel_feeds == DEFAULT_MAX_PARALLEL_FEEDS
    section = {"max_parallel_feeds": " 3 ", "system_name": "x"}
    assert parse_orchestration_section(section, ignored_keys=["system_name"]) == (
        OrchestrationConfiguration(max_parallel_feeds=3)
    )


@pytest.mark.parametrize(
    "section",
    [
        {"max_parallel_feeds": "0"},
        {"max_parallel_feeds": "-1"},
        {"max_parallel_feeds": "2.5"},
        {"max_parallel_feeds": ""},
        {"max_parallel_feeds": "many"},
        {"max_parallel_feeds": "1000000"},
        {"max_paralel_feeds": "4"},
    ],
)
def test_an_invalid_section_is_refused(section: dict[str, str]) -> None:
    with pytest.raises(ConfigurationError) as caught:
        parse_orchestration_section(section)
    assert caught.value.code == "HF-CONFIGURATION-008"
