"""Stage 6: the orchestrator dispatches loads only after validation passes."""

from __future__ import annotations

import logging
from typing import Any

import pytest
from hf_dispatch_helpers import fake_context

import handuflow.orchestrator.orchestrator as orchestrator_module
from handuflow.orchestrator.orchestrator import Orchestrator
from handuflow.orchestrator.run_guard import RunGuard


@pytest.fixture
def dispatched(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    calls: list[str] = []
    context = fake_context(logging.getLogger("HFDispatch.gate"))
    # No lease and no run snapshot: the loads behave as before the run guard.
    context.run_snapshot = None

    class RecordingLoadManager:
        def __init__(self, config_context: Any) -> None:
            pass

        def dispatch_load(self) -> None:
            calls.append("dispatch")

    class RecordingDQ:
        def __init__(self, context: Any) -> None:
            pass

        run_snapshot = None

        def feeds_with_checks(self, run_type: str) -> list[str]:
            return []

        def run(self, run_type: str) -> list[Any]:
            calls.append(f"dq:{run_type}")
            return []

    monkeypatch.setattr(orchestrator_module, "LoadManager", RecordingLoadManager)
    monkeypatch.setattr(orchestrator_module, "DataQualityManager", RecordingDQ)

    class NoRestores:
        """No tables here, so runs are not on hold (tested in tests/qa/restore)."""

        def __init__(self, context: Any) -> None:
            pass

        def hold(self) -> None:
            return None

    monkeypatch.setattr(orchestrator_module, "RestoreManager", NoRestores)
    monkeypatch.setattr(
        orchestrator_module,
        "open_run_guard",
        lambda run_context, _feeds: RunGuard(context=run_context, manifests=[]),
    )
    monkeypatch.setattr(
        Orchestrator, "_Orchestrator__get_configuration_context", lambda self: context
    )
    return calls


def _set_validation(monkeypatch: pytest.MonkeyPatch, passed: bool) -> None:
    monkeypatch.setattr(
        Orchestrator,
        "_Orchestrator__run_validation",
        staticmethod(lambda _context: ([], passed)),
    )


def test_loads_are_dispatched_after_validation_and_pre_load_dq(
    monkeypatch: pytest.MonkeyPatch,
    dispatched: list[str],
) -> None:
    """
    A valid configuration runs the pre-load checks, then dispatches the loads.
    """
    _set_validation(monkeypatch, passed=True)

    Orchestrator(object(), "/unused").run()

    # Post-load checks may follow the loads; only the order up to dispatch matters here.
    assert dispatched[:2] == ["dq:PRE_LOAD", "dispatch"]


def test_loads_are_not_dispatched_when_validation_fails(
    monkeypatch: pytest.MonkeyPatch,
    dispatched: list[str],
) -> None:
    """
    The orchestrator logs "terminating workflow" on a failed validation, so it
    must not go on to load data.
    """
    _set_validation(monkeypatch, passed=False)

    try:
        Orchestrator(object(), "/unused").run()
    except Exception:  # noqa: BLE001 - stopping with an error is also fine
        pass

    assert "dispatch" not in dispatched
