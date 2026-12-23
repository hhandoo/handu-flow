"""Log location checks, symlink-safe retention purge and per-run loggers.

Regressions for QA defects NEW-security-1, NEW-security-2, C59 and C11. The clock is
frozen at 2026-12-20 (see conftest.frozen_clock); with the default config,
log_retention_days=7, so day folders before 2026-12-13 are expired.
"""

from __future__ import annotations

import logging
import os
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from handuflow.platform.configurator import SystemConfigurator
from handuflow.platform.exceptions import ConfigurationError, ConfigurationErrors

INVALID_LOG_LOCATION = ConfigurationErrors.INVALID_LOG_LOCATION


@pytest.mark.parametrize(
    "value",
    ["../escaped", "logs/../../escaped", "/abs/logs", "\\abs\\logs", "C:logs", "file:///tmp/x"],
)
def test_log_directory_name_outside_the_project_is_rejected_before_any_write(
    make_hf_dir: Callable[..., Path], fake_spark: Any, tmp_path: Path, value: str
) -> None:
    """A log_directory_name that leaves the project raises HF-CONFIGURATION-005, and
    nothing is written or purged outside the project."""
    outside = tmp_path / "escaped" / "2020" / "01" / "01" / "other_team.log"
    outside.parent.mkdir(parents=True)
    outside.write_text("keep", encoding="utf-8")
    hf_dir = make_hf_dir(overrides={"LOGGING": {"log_directory_name": value}})

    with pytest.raises(ConfigurationError) as exc_info:
        SystemConfigurator(str(hf_dir), fake_spark).configure()

    assert exc_info.value.code == INVALID_LOG_LOCATION.code
    assert exc_info.value.context["parameter"] == "log_directory_name"
    assert outside.exists()
    assert sorted(p.name for p in (tmp_path / "escaped").rglob("*")) == [
        "01",
        "01",
        "2020",
        "other_team.log",
    ]


@pytest.mark.parametrize("value", ["../../../../escaped", "a/b", "a\\b", "C:escaped"])
def test_log_file_name_with_a_path_is_rejected(
    make_hf_dir: Callable[..., Path], fake_spark: Any, tmp_path: Path, value: str
) -> None:
    """A log_file_name holding a path raises HF-CONFIGURATION-005; no log file exists."""
    hf_dir = make_hf_dir(overrides={"LOGGING": {"log_file_name": value}})

    with pytest.raises(ConfigurationError) as exc_info:
        SystemConfigurator(str(hf_dir), fake_spark).configure()

    assert exc_info.value.code == INVALID_LOG_LOCATION.code
    assert exc_info.value.context["parameter"] == "log_file_name"
    assert list(tmp_path.rglob("*.log")) == []


@pytest.mark.parametrize("value", ["logs", "var/logs", "./logs", "logs.d"])
def test_relative_log_directory_names_stay_accepted(
    make_hf_dir: Callable[..., Path], configure: Callable[..., Any], value: str
) -> None:
    hf_dir = make_hf_dir(overrides={"LOGGING": {"log_directory_name": value}})

    _, context = configure(hf_dir)

    assert context.logging.log_directory_name == value


def test_purge_skips_symlinked_year_and_day_folders(
    make_hf_dir: Callable[..., Path], configure: Callable[..., Any], tmp_path: Path
) -> None:
    """Expired-looking folders reached through a symlink are neither entered nor
    removed, the run still configures, and a real expired day folder is still purged."""
    hf_dir = make_hf_dir()
    logs = hf_dir / "logs"
    archive_day = tmp_path / "archive" / "2020" / "01" / "01"
    archive_day.mkdir(parents=True)
    (archive_day / "keep.txt").write_text("keep", encoding="utf-8")
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    (elsewhere / "keep.txt").write_text("keep", encoding="utf-8")
    (logs / "2021" / "01").mkdir(parents=True)
    os.symlink(tmp_path / "archive" / "2020", logs / "2020")
    os.symlink(elsewhere, logs / "2021" / "01" / "02")
    expired = logs / "2026" / "12" / "01"
    expired.mkdir(parents=True)

    configure(hf_dir)

    assert (archive_day / "keep.txt").exists()
    assert (elsewhere / "keep.txt").exists()
    assert (logs / "2021" / "01" / "02").is_symlink()
    assert not expired.exists()


def test_two_runs_with_one_system_name_keep_their_own_loggers(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
    standard_log_file: Callable[[Path, str], Path],
    system_name: str,
) -> None:
    """The second configure() must not take the first run's handlers away."""
    first_dir = make_hf_dir(directory_name="first")
    second_dir = make_hf_dir(directory_name="second")
    first, first_context = configure(first_dir)
    second, second_context = configure(second_dir)

    first_context.logging.logger.info("line of the first run")
    second_context.logging.logger.info("line of the second run")

    first_text = standard_log_file(first_dir, first.run_id).read_text(encoding="utf-8")
    second_text = standard_log_file(second_dir, second.run_id).read_text(encoding="utf-8")
    assert first_context.logging.logger is not second_context.logging.logger
    assert first_context.logging.logger.name == second_context.logging.logger.name
    assert "line of the first run" in first_text
    assert "line of the second run" not in first_text
    assert "line of the second run" in second_text
    assert "line of the first run" not in second_text
    # Lookup by name gets the last configured run.
    assert logging.getLogger(system_name).handlers == second_context.logging.logger.handlers


def test_system_name_root_leaves_the_root_logger_alone(
    tmp_path: Path, config_text: Callable[..., str], fake_spark: Any
) -> None:
    root_dir = tmp_path / "rootproj"
    (root_dir / "feed_configuration").mkdir(parents=True)
    lines = [
        "system_name = root" if line.replace(" ", "").startswith("system_name=") else line
        for line in config_text().splitlines()
    ]
    (root_dir / "config.ini").write_text("\n".join(lines) + "\n", encoding="utf-8")
    root = logging.getLogger()
    before = list(root.handlers)
    level = root.level

    context = SystemConfigurator(str(root_dir), fake_spark).configure()

    assert context is not None
    assert context.logging.logger is not root
    assert context.logging.logger.name == "root"
    assert root.handlers == before
    assert root.level == level
