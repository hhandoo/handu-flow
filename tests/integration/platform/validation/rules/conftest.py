"""Fixtures for the stage 2 (validate) contract tests.

Each test writes its own handu-flow directory under ``tmp_path``, runs the real
stage 1 (SystemConfigurator.configure) on it, then runs one validation rule
or the ValidationRunner against the resulting context.

Error assertions compare the ErrorDefinition object itself, not only its code,
because several validation errors share the same code.
"""

from __future__ import annotations

import logging
import uuid
from collections.abc import Callable, Iterator, Mapping
from pathlib import Path
from typing import Any

import pytest
import yaml
from hf_validation_helpers import LOGGER_PREFIX, error_name, render_config, valid_feed

from handuflow.platform.configurator import ConfigurationContext, SystemConfigurator
from handuflow.platform.exceptions.domains.validation import ValidationError
from handuflow.platform.validation import Validation, ValidationResult
from handuflow.platform.validation.validations import VALIDATIONS


@pytest.fixture(autouse=True)
def isolate_loggers() -> Iterator[None]:
    """Remove the loggers a test created, so handlers never leak between tests."""

    yield

    manager = logging.Logger.manager
    for name in [name for name in manager.loggerDict if name.startswith(LOGGER_PREFIX)]:
        logger = logging.getLogger(name)
        for handler in list(logger.handlers):
            logger.removeHandler(handler)
            handler.close()
        del manager.loggerDict[name]


@pytest.fixture(autouse=True)
def restore_registered_validations() -> Iterator[None]:
    """Undo any change a test makes to the global VALIDATIONS list."""

    saved = list(VALIDATIONS)
    yield
    VALIDATIONS[:] = saved


@pytest.fixture
def system_name() -> str:
    return f"{LOGGER_PREFIX}{uuid.uuid4().hex[:12]}"


@pytest.fixture
def make_hf_dir(tmp_path: Path, system_name: str) -> Callable[..., Path]:
    """Return a factory that writes a handu-flow directory.

    feeds maps a path under feed_configuration/ to a YAML document (dict or
    list), raw text (str) or raw bytes. By default one valid feed is written.
    """

    def _make(
        feeds: Mapping[str, Any] | None = None,
        *,
        config_overrides: Mapping[str, Mapping[str, str]] | None = None,
        name: str = "handuflow_dir",
    ) -> Path:
        root = tmp_path / name
        root.mkdir(parents=True, exist_ok=True)
        (root / "config.ini").write_text(
            render_config(system_name, config_overrides), encoding="utf-8"
        )
        if feeds is None:
            feeds = {"orders/orders.yml": valid_feed()}
        for relative, content in feeds.items():
            path = root / "feed_configuration" / relative
            path.parent.mkdir(parents=True, exist_ok=True)
            if isinstance(content, bytes):
                path.write_bytes(content)
            elif isinstance(content, str):
                path.write_text(content, encoding="utf-8")
            else:
                path.write_text(yaml.safe_dump(content, sort_keys=False), encoding="utf-8")
        return root

    return _make


@pytest.fixture
def configure() -> Callable[[Path], ConfigurationContext]:
    """Run stage 1 on a directory and return its context."""

    def _configure(hf_dir: Path) -> ConfigurationContext:
        context = SystemConfigurator(str(hf_dir), object()).configure()
        assert context is not None
        return context

    return _configure


@pytest.fixture
def validate(
    configure: Callable[[Path], ConfigurationContext],
) -> Callable[..., ValidationResult]:
    """Configure a directory and run one rule on it; return its result."""

    def _validate(rule: Validation, hf_dir: Path) -> ValidationResult:
        return rule.validate(configure(hf_dir))

    return _validate


@pytest.fixture
def rejects(
    configure: Callable[[Path], ConfigurationContext],
) -> Callable[..., None]:
    """Assert that a rule fails on a directory with exactly the expected error.

    A context may be passed instead of a directory, for cases where the
    directory is changed after configure() ran.
    """

    def _rejects(rule: Validation, target: Path | ConfigurationContext, expected: Any) -> None:
        context = target if isinstance(target, ConfigurationContext) else configure(target)

        with pytest.raises(ValidationError) as exc_info:
            rule.validate(context)

        actual = exc_info.value.error
        assert actual is expected, (
            f"expected {error_name(expected)} ({expected.code}), "
            f"got {error_name(actual)} ({actual.code}: {actual.message})"
        )

    return _rejects


@pytest.fixture
def log_text() -> Callable[[ConfigurationContext], str]:
    """Return everything written so far to the run's standard log file."""

    def _log_text(context: ConfigurationContext) -> str:
        files = list(Path(context.storage_path.uri, "logs").rglob(f"*{context.run_id}.log"))
        return files[0].read_text(encoding="utf-8") if files else ""

    return _log_text
