"""Fixtures for the stage 4 (build load manifests) contract tests.

LoadManager.dispatch_load() builds one LoadManifest per feed and hands the
list to LoadPlanner.build_plan(). These tests replace the planner and the
dispatcher with recorders, so they see exactly the manifests that would be
planned and nothing is loaded. No Spark session is needed.
"""

from __future__ import annotations

import logging
import uuid
from collections.abc import Callable, Iterator, Mapping
from pathlib import Path
from typing import Any

import pytest
import yaml
from hf_manifest_helpers import (
    CONFIG,
    LOGGER_PREFIX,
    RecordingDispatcher,
    RecordingLocalProvider,
    RecordingPlanner,
)

import handuflow.data_flow_manager.load_manager as load_manager_module
from handuflow.data_flow_manager.load_manager import LoadManager
from handuflow.platform.configurator import ConfigurationContext, SystemConfigurator


@pytest.fixture(autouse=True)
def isolate_loggers() -> Iterator[None]:
    yield
    manager = logging.Logger.manager
    for name in [name for name in manager.loggerDict if name.startswith(LOGGER_PREFIX)]:
        logger = logging.getLogger(name)
        for handler in list(logger.handlers):
            logger.removeHandler(handler)
            handler.close()
        del manager.loggerDict[name]


@pytest.fixture(autouse=True)
def recorders(monkeypatch: pytest.MonkeyPatch) -> None:
    """Replace the planner and dispatcher used by LoadManager."""

    RecordingPlanner.received = None
    RecordingDispatcher.plans = []
    monkeypatch.setattr(load_manager_module, "LoadPlanner", RecordingPlanner)
    monkeypatch.setattr(load_manager_module, "LoadDispatcher", RecordingDispatcher)


@pytest.fixture
def make_hf_dir(tmp_path: Path) -> Callable[..., Path]:
    """Return a factory that writes a handu-flow directory with the given feeds."""

    def _make_hf_dir(feeds: Mapping[str, Any]) -> Path:
        root = tmp_path / f"hf_{uuid.uuid4().hex[:6]}"
        root.mkdir()
        system_name = f"{LOGGER_PREFIX}{uuid.uuid4().hex[:12]}"
        (root / "config.ini").write_text(CONFIG.format(system_name=system_name), encoding="utf-8")
        for relative, content in feeds.items():
            path = root / "feed_configuration" / relative
            path.parent.mkdir(parents=True, exist_ok=True)
            text = content if isinstance(content, str) else yaml.safe_dump(content)
            path.write_text(text, encoding="utf-8")
        return root

    return _make_hf_dir


@pytest.fixture
def configure() -> Callable[..., ConfigurationContext]:
    def _configure(hf_dir: Path, provider: Any = None) -> ConfigurationContext:
        configurator = SystemConfigurator(str(hf_dir), object())
        if provider is not None:
            configurator.set_storage_provider(provider)
        context = configurator.configure()
        assert context is not None
        return context

    return _configure


@pytest.fixture
def build_manifests(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., ConfigurationContext],
) -> Callable[..., list[Any]]:
    """Write feeds, configure, run dispatch_load() and return the planned manifests."""

    def _build(feeds: Mapping[str, Any]) -> list[Any]:
        LoadManager(configure(make_hf_dir(feeds))).dispatch_load()
        assert RecordingPlanner.received is not None
        return RecordingPlanner.received

    return _build


@pytest.fixture
def build_one(build_manifests: Callable[..., list[Any]]) -> Callable[..., Any]:
    """Build the manifest of a single feed."""

    def _build_one(feed: Any) -> Any:
        manifests = build_manifests({"orders/orders.yml": feed})
        assert len(manifests) == 1
        return manifests[0]

    return _build_one


@pytest.fixture
def recording_provider() -> RecordingLocalProvider:
    return RecordingLocalProvider()
