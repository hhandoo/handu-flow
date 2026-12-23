"""Stage 1.4: build the logger (console + file) from [LOGGING]."""

from __future__ import annotations

import logging
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from handuflow.platform.configurator import SystemConfigurator
from handuflow.platform.configurator.configurator import DEFAULT_LOG_FORMAT
from handuflow.platform.exceptions import ConfigurationError, ConfigurationErrors
from handuflow.platform.logging import StorageFileHandler, StorageRotatingFileHandler

LOGGER_ERROR = ConfigurationErrors.LOGGER_ERROR

MISSING_LOGGING_SETTINGS = [
    ("LOGGING", None),
    ("LOGGING", "type"),
    ("LOGGING", "log_directory_name"),
    ("LOGGING", "log_file_name"),
    ("LOGGING", "default_log_level"),
]

NON_INTEGER_SETTINGS = [
    ("default_log_level", "INFO"),
    ("max_bytes", "1MB"),
    ("backup_count", "five"),
    ("log_retention_days", "1w"),
]


def _file_handler(context: Any) -> logging.Handler:
    handlers = [
        handler
        for handler in context.logging.logger.handlers
        if isinstance(handler, (StorageFileHandler, StorageRotatingFileHandler))
    ]
    assert len(handlers) == 1
    return handlers[0]


def _configure_error(hf_dir: Path, fake_spark: Any) -> ConfigurationError:
    with pytest.raises(ConfigurationError) as exc_info:
        SystemConfigurator(str(hf_dir), fake_spark).configure()
    return exc_info.value


def test_logger_is_named_after_system_name(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
    system_name: str,
) -> None:
    """
    The context logger is the run's own logger, named after system_name; the
    process-wide logger of that name carries the same handlers (QA defect C11: it is no
    longer the same object, so concurrent runs cannot swap each other's handlers).
    """
    _, context = configure(make_hf_dir())

    assert context.logging.logger.name == system_name
    assert logging.getLogger(system_name).handlers == context.logging.logger.handlers


def test_logger_level_comes_from_config(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
) -> None:
    """
    default_log_level should set the logger level.
    """
    _, context = configure(make_hf_dir(overrides={"LOGGING": {"default_log_level": "30"}}))

    assert context.logging.logger.level == logging.WARNING
    assert context.logging.default_log_level == 30


def test_logger_does_not_propagate_to_the_root_logger(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """
    Records should go only to handu-flow's own handlers, not to the root logger.
    """
    _, context = configure(make_hf_dir())

    with caplog.at_level(logging.DEBUG):
        context.logging.logger.warning("only in handu-flow handlers")

    assert context.logging.logger.propagate is False
    assert "only in handu-flow handlers" not in caplog.text


def test_logger_has_one_file_handler_and_one_console_handler(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
) -> None:
    """
    The logger should have exactly one storage file handler and one stdout handler.
    """
    _, context = configure(make_hf_dir())

    handlers = context.logging.logger.handlers
    console = [handler for handler in handlers if type(handler) is logging.StreamHandler]

    assert len(handlers) == 2
    assert _file_handler(context) in handlers
    assert len(console) == 1
    assert console[0].stream is sys.stdout


@pytest.mark.parametrize(
    ("log_type", "handler_class"),
    [("standard", StorageFileHandler), ("rotating", StorageRotatingFileHandler)],
)
def test_logging_type_selects_the_file_handler(
    log_type: str,
    handler_class: type[logging.Handler],
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
) -> None:
    """
    type=standard and type=rotating should pick their own file handler.
    """
    _, context = configure(make_hf_dir(overrides={"LOGGING": {"type": log_type}}))

    assert isinstance(_file_handler(context), handler_class)
    assert context.logging.type == log_type


@pytest.mark.parametrize("log_type", ["Rotating", "ROTATING"])
def test_logging_type_is_case_insensitive(
    log_type: str,
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
) -> None:
    """
    Config validation accepts any letter case for type, so the configurator should too.
    """
    _, context = configure(make_hf_dir(overrides={"LOGGING": {"type": log_type}}))

    handler = _file_handler(context)
    assert isinstance(handler, StorageRotatingFileHandler), (
        f"type={log_type} passes config validation but configured {type(handler).__name__}"
    )


def test_both_handlers_use_the_configured_format(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
) -> None:
    """
    The file and console handlers should share the configured log_format.
    """
    log_format = "%(asctime)s :: %(levelname)s :: %(message)s"

    _, context = configure(make_hf_dir(overrides={"LOGGING": {"log_format": log_format}}))

    formats = {handler.formatter._fmt for handler in context.logging.logger.handlers}
    assert formats == {log_format}


def test_messages_reach_the_log_file_and_the_console(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
    standard_log_file: Callable[[Path, str], Path],
    system_name: str,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """
    One log call should be written, formatted, to both the file and stdout.
    """
    hf_dir = make_hf_dir()
    configurator, context = configure(hf_dir)

    context.logging.logger.warning("hello both")

    expected = f"WARNING|{system_name}|hello both"
    assert expected in capsys.readouterr().out
    assert expected in standard_log_file(hf_dir, configurator.run_id).read_text(encoding="utf-8")


def test_messages_below_the_level_are_dropped(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
    standard_log_file: Callable[[Path, str], Path],
) -> None:
    """
    Records below default_log_level should not be written.
    """
    hf_dir = make_hf_dir(overrides={"LOGGING": {"default_log_level": "30"}})
    configurator, context = configure(hf_dir)

    context.logging.logger.info("dropped")
    context.logging.logger.warning("kept")

    content = standard_log_file(hf_dir, configurator.run_id).read_text(encoding="utf-8")
    assert "kept" in content
    assert "dropped" not in content


@pytest.mark.parametrize(
    ("overrides", "drop"),
    [
        pytest.param({"LOGGING": {"log_format": ""}}, (), id="blank"),
        pytest.param(None, [("LOGGING", "log_format")], id="missing"),
    ],
)
def test_default_log_format_is_used_when_blank_or_missing(
    overrides: Any,
    drop: Any,
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
) -> None:
    """
    A blank or missing log_format should fall back to the built-in format.
    """
    _, context = configure(make_hf_dir(overrides=overrides, drop=drop))

    assert context.logging.log_format == DEFAULT_LOG_FORMAT
    assert _file_handler(context).formatter._fmt == DEFAULT_LOG_FORMAT


def test_optional_logging_settings_have_defaults(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
) -> None:
    """
    max_bytes, backup_count and log_retention_days should default to 1 MiB, 5 and 10.
    """
    hf_dir = make_hf_dir(
        drop=[
            ("LOGGING", "max_bytes"),
            ("LOGGING", "backup_count"),
            ("LOGGING", "log_retention_days"),
        ]
    )

    _, context = configure(hf_dir)

    assert context.logging.max_bytes == 1048576
    assert context.logging.backup_count == 5
    assert context.logging.log_retention_days == 10


def test_logging_settings_are_exposed_in_the_context(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
) -> None:
    """
    Every [LOGGING] value should be available, typed, in context.logging.
    """
    hf_dir = make_hf_dir(
        overrides={
            "LOGGING": {
                "type": "rotating",
                "log_directory_name": "run_logs",
                "log_file_name": "pipeline",
                "backup_count": "3",
                "max_bytes": "2048",
                "default_log_level": "20",
                "log_retention_days": "14",
            }
        }
    )

    _, context = configure(hf_dir)
    settings = context.logging

    assert (
        settings.type,
        settings.log_format,
        settings.log_directory_name,
        settings.log_file_name,
        settings.backup_count,
        settings.max_bytes,
        settings.default_log_level,
        settings.log_retention_days,
    ) == (
        "rotating",
        "%(levelname)s|%(name)s|%(message)s",
        "run_logs",
        "pipeline",
        3,
        2048,
        20,
        14,
    )


@pytest.mark.parametrize(
    ("section", "key"),
    MISSING_LOGGING_SETTINGS,
    ids=["[LOGGING]" if key is None else key for _, key in MISSING_LOGGING_SETTINGS],
)
def test_missing_logging_setting_raises_logger_error(
    section: str,
    key: str | None,
    make_hf_dir: Callable[..., Path],
    fake_spark: Any,
) -> None:
    """
    A missing required [LOGGING] setting should raise HF-CONFIGURATION-003.
    """
    error = _configure_error(make_hf_dir(drop=[(section, key)]), fake_spark)

    assert error.code == LOGGER_ERROR.code
    assert isinstance(error.cause, KeyError)
    assert error.cause.args[0] == (key or section)


@pytest.mark.parametrize(
    ("key", "value"),
    NON_INTEGER_SETTINGS,
    ids=[key for key, _ in NON_INTEGER_SETTINGS],
)
def test_non_integer_logging_setting_raises_logger_error(
    key: str,
    value: str,
    make_hf_dir: Callable[..., Path],
    fake_spark: Any,
) -> None:
    """
    A non-integer numeric [LOGGING] setting should raise HF-CONFIGURATION-003.
    """
    error = _configure_error(make_hf_dir(overrides={"LOGGING": {key: value}}), fake_spark)

    assert error.code == LOGGER_ERROR.code
    assert isinstance(error.cause, ValueError)


def test_log_format_without_placeholders_raises_logger_error(
    make_hf_dir: Callable[..., Path],
    fake_spark: Any,
) -> None:
    """
    A log_format with no %(...)s fields is invalid and should raise HF-CONFIGURATION-003.
    """
    hf_dir = make_hf_dir(overrides={"LOGGING": {"log_format": "plain text"}})

    error = _configure_error(hf_dir, fake_spark)

    assert error.code == LOGGER_ERROR.code
    assert isinstance(error.cause, ValueError)


def test_reconfiguring_does_not_duplicate_output(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
    standard_log_file: Callable[[Path, str], Path],
    capsys: pytest.CaptureFixture[str],
) -> None:
    """
    Calling configure() twice should replace the handlers, not add a second set.
    """
    hf_dir = make_hf_dir()
    configurator, _ = configure(hf_dir)
    context = configurator.configure()

    context.logging.logger.info("logged once")

    log_text = standard_log_file(hf_dir, configurator.run_id).read_text(encoding="utf-8")
    assert len(context.logging.logger.handlers) == 2
    assert capsys.readouterr().out.count("logged once") == 1
    assert log_text.count("logged once") == 1
