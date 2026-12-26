"""Shared helpers for the stage 8 (finish) contract tests.

The orchestrator runs for real, with a real configuration and run log file.
Validation, data quality and loading are replaced by stand-ins whose outcome
each test chooses, because this stage is about how a run ends.
"""

from __future__ import annotations

import logging
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest

import handuflow.orchestrator.orchestrator as orchestrator_module
from handuflow.data_quality.dataclass.result import CheckResult
from handuflow.orchestrator.orchestrator import Orchestrator
from handuflow.orchestrator.run_guard import RunGuard

LOGGER_PREFIX = "HFFinish"
CLOSING = "Thank you for using handu-flow"


def check_result(group: str, run_type: str, passed: bool) -> CheckResult:
    failed = 0 if passed else 4
    return CheckResult(
        check_group_identifier=group,
        description="stand-in check",
        run_type=run_type,
        check_name="null_check",
        column="id",
        table_name="raw.orders",
        total_rows=10,
        passed_rows=10 - failed,
        failed_rows=failed,
        pass_pct=100.0 - failed * 10,
        fail_pct=failed * 10.0,
        threshold_pct=0.0,
        is_passed=passed,
    )


@dataclass
class Run:
    """One orchestrator run and what its stand-ins saw."""

    root: Path
    monkeypatch: pytest.MonkeyPatch
    validation_passes: bool = True
    dq_results: dict[str, list[CheckResult]] = field(default_factory=dict)
    load_error: Exception | None = None
    guard_error: Exception | None = None
    calls: list[str] = field(default_factory=list)
    orchestrator: Orchestrator | None = None

    def start(self) -> Any:
        """Run the orchestrator and return what run() returned."""

        run = self

        class StandInDQ:
            def __init__(self, context: Any) -> None:
                self.context = context

            run_snapshot = None

            def run(self, run_type: str = "PRE_LOAD") -> list[CheckResult]:
                run.calls.append(f"dq:{run_type}")
                return run.dq_results.get(run_type, [])

            def feeds_with_checks(self, run_type: str) -> set[str]:
                return set()

        class StandInLoadManager:
            def __init__(self, config_context: Any) -> None:
                self.context = config_context

            def dispatch_load(self) -> None:
                run.calls.append("dispatch")
                self.context.logging.logger.info("stand-in: loads started")
                if run.load_error is not None:
                    raise run.load_error
                self.context.logging.logger.info("stand-in: loads finished")

        def stand_in_guard(context: Any, _feeds: Any) -> RunGuard:
            if run.guard_error is not None:
                raise run.guard_error
            return RunGuard(context=context, manifests=[])

        self.monkeypatch.setattr(orchestrator_module, "DataQualityManager", StandInDQ)
        self.monkeypatch.setattr(orchestrator_module, "LoadManager", StandInLoadManager)
        # No real tables: no leases and no run snapshot (tested in ../lease_snapshot).
        # No real tables: runs are not on hold (tested in tests/qa/restore).
        self.monkeypatch.setattr(orchestrator_module.RestoreManager, "hold", lambda _self: None)
        self.monkeypatch.setattr(
            orchestrator_module,
            "open_run_guard",
            stand_in_guard,
        )
        self.monkeypatch.setattr(
            Orchestrator,
            "_Orchestrator__run_validation",
            staticmethod(lambda _context: ([], self.validation_passes)),
        )
        self.orchestrator = Orchestrator(object(), str(self.root))
        return self.orchestrator.run()

    def start_expecting_failure(self) -> tuple[Any, Exception | None]:
        try:
            return self.start(), None
        except Exception as error:  # noqa: BLE001 - tests inspect it
            return None, error

    # ------------------------------------------------------------------ log

    def log_file(self) -> Path:
        files = sorted((self.root / "logs").rglob("*.log"))
        assert len(files) == 1, files
        return files[0]

    def log_lines(self) -> list[str]:
        return self.log_file().read_text(encoding="utf-8").splitlines()

    def line_index(self, text: str) -> int:
        for index, line in enumerate(self.log_lines()):
            if text in line:
                return index
        raise AssertionError(f"{text!r} is not in the run log:\n" + "\n".join(self.log_lines()))


def write_hf_dir(root: Path) -> str:
    """Write a minimal handu-flow directory; return its system name (logger name)."""

    system_name = f"{LOGGER_PREFIX}{uuid.uuid4().hex[:10]}"
    root.mkdir(parents=True, exist_ok=True)
    (root / "config.ini").write_text(
        f"[DEFAULT]\nsystem_name={system_name}\nenvironment=local\n"
        "[STAGING_LAYER]\ncatalog=spark_catalog\nnamespace_comma_separated=staging\n"
        "table_prefix=t_\ntable_suffix=_s\nformat=delta\n"
        "[LOGGING]\ntype=standard\n"
        "log_format=%(levelname)s|%(message)s\n"
        "log_directory_name=logs\nlog_file_name=hf_log\ndefault_log_level=10\n",
        encoding="utf-8",
    )
    (root / "feed_configuration").mkdir(exist_ok=True)
    return system_name


def drop_loggers() -> None:
    manager = logging.Logger.manager
    for name in [name for name in manager.loggerDict if name.startswith(LOGGER_PREFIX)]:
        logger = logging.getLogger(name)
        for handler in list(logger.handlers):
            logger.removeHandler(handler)
            handler.close()
        del manager.loggerDict[name]
