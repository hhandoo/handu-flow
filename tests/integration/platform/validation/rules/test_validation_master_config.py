"""Stage 2, rule 2: EnforceMasterConfig checks the values in config.ini.

Values that stage 1 already rejects (a missing [LOGGING] section, a
non-integer level) are written after configure() has run, to test the rule
on its own.
"""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from hf_validation_helpers import render_config

from handuflow.platform.exceptions.errors.validation import ValidationErrors as VE
from handuflow.platform.validation.validations.enforce_master_config import EnforceMasterConfig

RULE = EnforceMasterConfig()

SANDBOX_LOG_FORMAT = (
    "[%(asctime)s] [%(levelname)-8s] [%(name)s] [PID:%(process)d] [%(threadName)s] "
    "[%(module)s.%(funcName)s:%(lineno)d]: %(message)s"
)


def _rewrite_config(hf_dir: Path, system_name: str, **overrides: dict[str, str]) -> None:
    """Rewrite config.ini after configure(); a value of None removes the key."""

    text = render_config(system_name, overrides)
    lines = [line for line in text.splitlines() if not line.endswith("=None")]
    (hf_dir / "config.ini").write_text("\n".join(lines) + "\n", encoding="utf-8")


def test_valid_config_passes(
    make_hf_dir: Callable[..., Path],
    validate: Callable[..., Any],
) -> None:
    """
    The default test config should pass.
    """
    result = validate(RULE, make_hf_dir())

    assert (result.validation_key, result.validation_name, result.passed) == (
        3,
        "hf_config_validation",
        True,
    )


def test_sandbox_log_format_with_percent_fields_passes(
    make_hf_dir: Callable[..., Path],
    validate: Callable[..., Any],
) -> None:
    """
    A log_format full of %(...)s fields must not be treated as INI interpolation.
    """
    hf_dir = make_hf_dir(config_overrides={"LOGGING": {"log_format": SANDBOX_LOG_FORMAT}})

    assert validate(RULE, hf_dir).passed


@pytest.mark.parametrize("log_type", ["standard", "rotating", "Rotating", " STANDARD "])
def test_known_logging_types_pass_in_any_case(
    log_type: str,
    make_hf_dir: Callable[..., Path],
    validate: Callable[..., Any],
) -> None:
    """
    type is checked case-insensitively against standard and rotating.
    """
    hf_dir = make_hf_dir(config_overrides={"LOGGING": {"type": log_type}})

    assert validate(RULE, hf_dir).passed


@pytest.mark.parametrize("system_name", ["Handu_Flow", "handu flow", "handu-flow", "handu-flow!"])
def test_system_name_must_be_alphanumeric(
    system_name: str,
    make_hf_dir: Callable[..., Path],
    rejects: Callable[..., None],
) -> None:
    """
    system_name may only contain letters and digits.
    """
    hf_dir = make_hf_dir(config_overrides={"DEFAULT": {"system_name": f"HFVal{system_name}"}})

    rejects(RULE, hf_dir, VE.CONFIGURATION_SYSTEM_NAME_INVALID)


def test_missing_system_name_is_rejected(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
    rejects: Callable[..., None],
    system_name: str,
) -> None:
    """
    system_name is required.
    """
    hf_dir = make_hf_dir()
    context = configure(hf_dir)
    _rewrite_config(hf_dir, system_name, DEFAULT={"system_name": None})

    rejects(RULE, context, VE.CONFIGURATION_SYSTEM_NAME_MISSING)


@pytest.mark.parametrize("environment", ["", "   "])
def test_blank_environment_is_rejected(
    environment: str,
    make_hf_dir: Callable[..., Path],
    rejects: Callable[..., None],
) -> None:
    """
    environment is required and may not be blank.
    """
    hf_dir = make_hf_dir(config_overrides={"DEFAULT": {"environment": environment}})

    rejects(RULE, hf_dir, VE.CONFIGURATION_ENVIRONMENT_MISSING)


def test_missing_logging_section_is_rejected(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
    rejects: Callable[..., None],
    system_name: str,
) -> None:
    """
    [LOGGING] is required.
    """
    hf_dir = make_hf_dir()
    context = configure(hf_dir)
    text = (hf_dir / "config.ini").read_text(encoding="utf-8")
    (hf_dir / "config.ini").write_text(text.split("[LOGGING]")[0], encoding="utf-8")

    rejects(RULE, context, VE.CONFIGURATION_LOGGING_TYPE_MISSING)


@pytest.mark.parametrize("log_type", ["json", "file", ""])
def test_unknown_logging_type_is_rejected(
    log_type: str,
    make_hf_dir: Callable[..., Path],
    rejects: Callable[..., None],
) -> None:
    """
    type must be standard or rotating; blank counts as missing.
    """
    hf_dir = make_hf_dir(config_overrides={"LOGGING": {"type": log_type}})
    expected = (
        VE.CONFIGURATION_LOGGING_TYPE_MISSING
        if not log_type
        else (VE.CONFIGURATION_LOGGING_TYPE_INVALID)
    )

    rejects(RULE, hf_dir, expected)


@pytest.mark.parametrize(
    ("key", "expected"),
    [
        ("log_directory_name", VE.CONFIGURATION_LOG_DIRECTORY_MISSING),
        ("log_file_name", VE.CONFIGURATION_LOG_FILE_MISSING),
    ],
)
def test_blank_log_location_is_rejected(
    key: str,
    expected: Any,
    make_hf_dir: Callable[..., Path],
    rejects: Callable[..., None],
) -> None:
    """
    log_directory_name and log_file_name may not be blank.
    """
    hf_dir = make_hf_dir(config_overrides={"LOGGING": {key: " "}})

    rejects(RULE, hf_dir, expected)


def test_missing_default_log_level_is_rejected(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
    rejects: Callable[..., None],
    system_name: str,
) -> None:
    """
    default_log_level is required.
    """
    hf_dir = make_hf_dir()
    context = configure(hf_dir)
    _rewrite_config(hf_dir, system_name, LOGGING={"default_log_level": None})

    rejects(RULE, context, VE.CONFIGURATION_DEFAULT_LOG_LEVEL_MISSING)


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("default_log_level", "INFO"),
        ("backup_count", "five"),
        ("max_bytes", "1MB"),
        ("log_retention_days", "1.5"),
    ],
)
def test_non_integer_numbers_are_rejected(
    key: str,
    value: str,
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
    rejects: Callable[..., None],
    system_name: str,
) -> None:
    """
    Numeric [LOGGING] settings must be integers.
    """
    hf_dir = make_hf_dir()
    context = configure(hf_dir)
    _rewrite_config(hf_dir, system_name, LOGGING={key: value})

    rejects(RULE, context, VE.CONFIGURATION_VALUE_INVALID)


@pytest.mark.parametrize("key", ["backup_count", "max_bytes", "log_retention_days"])
def test_optional_numbers_may_be_left_out(
    key: str,
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
    system_name: str,
) -> None:
    """
    backup_count, max_bytes and log_retention_days are optional.
    """
    hf_dir = make_hf_dir()
    context = configure(hf_dir)
    _rewrite_config(hf_dir, system_name, LOGGING={key: None})

    assert RULE.validate(context).passed
