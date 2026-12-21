"""Stage 1.2: read and parse config.ini."""

from __future__ import annotations

import codecs
import configparser
import os
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from handuflow.platform.configurator import SystemConfigurator
from handuflow.platform.exceptions import ConfigurationError, ConfigurationErrors

READ_ERROR = ConfigurationErrors.READ_CONFIGURATION_ERROR


def _configure_error(hf_dir: Path | str, fake_spark: Any) -> ConfigurationError:
    configurator = SystemConfigurator(str(hf_dir), fake_spark)
    with pytest.raises(ConfigurationError) as exc_info:
        configurator.configure()
    return exc_info.value


def test_valid_config_is_parsed(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
    system_name: str,
) -> None:
    """
    A complete config.ini should configure without errors.
    """
    _, context = configure(make_hf_dir())

    assert context.default.system_name == system_name
    assert context.logging.type == "standard"
    assert context.staging_layer.format == "delta"


def test_missing_config_file_raises_read_error(
    make_hf_dir: Callable[..., Path],
    fake_spark: Any,
) -> None:
    """
    A missing config.ini should raise HF-CONFIGURATION-002 naming the path.
    """
    hf_dir = make_hf_dir(with_config=False)

    error = _configure_error(hf_dir, fake_spark)

    assert error.code == READ_ERROR.code
    assert Path(error.context["path"]) == hf_dir / "config.ini"
    assert isinstance(error.cause, FileNotFoundError)
    assert error.__cause__ is error.cause


def test_missing_directory_raises_read_error(tmp_path: Path, fake_spark: Any) -> None:
    """
    A directory that does not exist should raise HF-CONFIGURATION-002.
    """
    error = _configure_error(tmp_path / "does_not_exist", fake_spark)

    assert error.code == READ_ERROR.code
    assert isinstance(error.cause, FileNotFoundError)


def test_config_path_that_is_a_directory_raises_read_error(
    make_hf_dir: Callable[..., Path],
    fake_spark: Any,
) -> None:
    """
    A folder named config.ini should raise HF-CONFIGURATION-002.
    """
    hf_dir = make_hf_dir(with_config=False)
    (hf_dir / "config.ini").mkdir()

    error = _configure_error(hf_dir, fake_spark)

    assert error.code == READ_ERROR.code
    assert isinstance(error.cause, OSError)


def test_utf16_config_raises_read_error(
    make_hf_dir: Callable[..., Path],
    config_text: Callable[..., str],
    fake_spark: Any,
) -> None:
    """
    A config.ini saved as UTF-16 should raise HF-CONFIGURATION-002.
    """
    hf_dir = make_hf_dir(raw_config=config_text().encode("utf-16"))

    error = _configure_error(hf_dir, fake_spark)

    assert error.code == READ_ERROR.code
    assert isinstance(error.cause, UnicodeDecodeError)


@pytest.mark.parametrize(
    "content",
    [
        "system_name=HanduFLOW\n",
        "[DEFAULT]\nsystem_name=a\n\n[LOGGING]\ntype=standard\n\n[LOGGING]\ntype=rotating\n",
        "[DEFAULT]\nsystem_name=a\nsystem_name=b\n",
    ],
    ids=["no_section_header", "duplicate_section", "duplicate_key"],
)
def test_malformed_ini_raises_read_error(
    content: str,
    make_hf_dir: Callable[..., Path],
    fake_spark: Any,
) -> None:
    """
    INI syntax errors should raise HF-CONFIGURATION-002.
    """
    error = _configure_error(make_hf_dir(raw_config=content), fake_spark)

    assert error.code == READ_ERROR.code
    assert isinstance(error.cause, configparser.Error)


def test_percent_signs_are_read_verbatim(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
) -> None:
    """
    %-placeholders in values (such as log_format) should not be interpolated.
    """
    log_format = (
        "[%(asctime)s] [%(levelname)-8s] [%(name)s] [PID:%(process)d] "
        "[%(threadName)s] [%(module)s.%(funcName)s:%(lineno)d]: %(message)s"
    )

    _, context = configure(make_hf_dir(overrides={"LOGGING": {"log_format": log_format}}))

    assert context.logging.log_format == log_format


def test_utf8_bom_config_is_accepted(
    make_hf_dir: Callable[..., Path],
    config_text: Callable[..., str],
    configure: Callable[..., Any],
    system_name: str,
) -> None:
    """
    A config.ini saved as UTF-8 with a byte-order mark (common on Windows) should load.
    """
    hf_dir = make_hf_dir(raw_config=codecs.BOM_UTF8 + config_text().encode("utf-8"))

    try:
        _, context = configure(hf_dir)
    except ConfigurationError as exc:
        pytest.fail(f"config.ini with a UTF-8 BOM was rejected: {exc} (cause: {exc.cause!r})")

    assert context.default.system_name == system_name


def test_directory_path_with_trailing_separator_is_accepted(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
    system_name: str,
) -> None:
    """
    A directory path ending in a separator should work like one without.
    """
    hf_dir = make_hf_dir()

    _, context = configure(f"{hf_dir}{os.sep}")

    assert context.default.system_name == system_name


def test_directory_path_with_spaces_is_accepted(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
    system_name: str,
) -> None:
    """
    A directory path containing spaces should work.
    """
    hf_dir = make_hf_dir(directory_name="my handuflow dir")

    _, context = configure(hf_dir)

    assert context.default.system_name == system_name


def test_read_error_serialises_for_logging(
    make_hf_dir: Callable[..., Path],
    fake_spark: Any,
) -> None:
    """
    to_dict() should expose the code, message, path and cause of a read error.
    """
    hf_dir = make_hf_dir(with_config=False)

    details = _configure_error(hf_dir, fake_spark).to_dict()

    assert details["code"] == READ_ERROR.code
    assert details["message"] == READ_ERROR.message
    assert details["recoverable"] is False
    assert Path(details["context"]["path"]) == hf_dir / "config.ini"
    assert "FileNotFoundError" in details["cause"]
