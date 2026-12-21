"""Fixtures for the stage 6 (dispatch) contract tests."""

from __future__ import annotations

import logging
import sys
from collections.abc import Iterator
from pathlib import Path

import pytest

# The manifest builder is shared with the stage 5 tests.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "planning"))

from hf_dispatch_helpers import Recorder  # noqa: E402

import handuflow.data_flow_manager.load_dispatcher as load_dispatcher_module  # noqa: E402


@pytest.fixture
def recorder(monkeypatch: pytest.MonkeyPatch) -> Recorder:
    """Replace the registered strategies with recording fakes for FULL_LOAD and TEST_LOAD."""

    rec = Recorder()
    monkeypatch.setattr(
        load_dispatcher_module,
        "STRATEGIES",
        {"FULL_LOAD": rec.strategy("FULL_LOAD"), "TEST_LOAD": rec.strategy("TEST_LOAD")},
    )
    return rec


@pytest.fixture(autouse=True)
def isolate_loggers() -> Iterator[None]:
    yield
    for name in list(logging.root.manager.loggerDict):
        if name.startswith("HFDispatch"):
            logger = logging.getLogger(name)
            for handler in list(logger.handlers):
                logger.removeHandler(handler)
                handler.close()
