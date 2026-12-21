"""Stage 2, rule 1: EnforceHFDirStructure checks the layout of the handu-flow directory.

Some cases (for example a missing config.ini) would already stop stage 1, so
those tests change the directory after configure() has run. The rule reads
from storage itself, so it still sees the change.
"""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from hf_validation_helpers import valid_feed

from handuflow.platform.exceptions.errors.validation import ValidationErrors as VE
from handuflow.platform.validation.validations.enforce_HFdir_structure import (
    EnforceHFDirStructure,
)

RULE = EnforceHFDirStructure()


def test_valid_directory_passes(
    make_hf_dir: Callable[..., Path],
    validate: Callable[..., Any],
) -> None:
    """
    A directory with config.ini and snake_case feed folders and files should pass.
    """
    result = validate(RULE, make_hf_dir())

    assert (result.validation_key, result.validation_name, result.passed) == (
        2,
        "enforce_HFdir_structure",
        True,
    )


def test_feeds_at_several_depths_pass(
    make_hf_dir: Callable[..., Path],
    validate: Callable[..., Any],
) -> None:
    """
    Each deepest folder holds a feed, so nesting at any depth should pass.
    """
    hf_dir = make_hf_dir(
        {
            "top_level.yml": valid_feed(),
            "sales/orders.yml": valid_feed(),
            "sales/eu/returns.yml": valid_feed(),
        }
    )

    assert validate(RULE, hf_dir).passed


def test_missing_config_file_is_rejected(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
    rejects: Callable[..., None],
) -> None:
    """
    config.ini must exist at the root.
    """
    hf_dir = make_hf_dir()
    context = configure(hf_dir)
    (hf_dir / "config.ini").unlink()

    rejects(RULE, context, VE.CONFIGURATION_FILE_MISSING)


def test_config_path_that_is_a_folder_is_rejected(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
    rejects: Callable[..., None],
) -> None:
    """
    config.ini must be a file, not a folder.
    """
    hf_dir = make_hf_dir()
    context = configure(hf_dir)
    (hf_dir / "config.ini").unlink()
    (hf_dir / "config.ini").mkdir()

    rejects(RULE, context, VE.CONFIGURATION_FILE_NOT_FILE)


def test_config_that_is_not_utf8_is_rejected(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
    rejects: Callable[..., None],
) -> None:
    """
    config.ini must be UTF-8.
    """
    hf_dir = make_hf_dir()
    context = configure(hf_dir)
    (hf_dir / "config.ini").write_bytes("[DEFAULT]\nsystem_name=Hé\n".encode("latin-1"))

    rejects(RULE, context, VE.CONFIGURATION_FILE_INVALID_ENCODING)


def test_config_with_broken_ini_syntax_is_rejected(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
    rejects: Callable[..., None],
) -> None:
    """
    config.ini must parse as INI.
    """
    hf_dir = make_hf_dir()
    context = configure(hf_dir)
    (hf_dir / "config.ini").write_text("no section header\n", encoding="utf-8")

    rejects(RULE, context, VE.CONFIGURATION_FILE_INVALID_INI)


def test_missing_feed_folder_is_rejected(
    make_hf_dir: Callable[..., Path],
    rejects: Callable[..., None],
) -> None:
    """
    feed_configuration/ must exist.
    """
    rejects(RULE, make_hf_dir({}), VE.FEED_CONFIGURATION_DIR_MISSING)


def test_feed_folder_that_is_a_file_is_rejected(
    make_hf_dir: Callable[..., Path],
    rejects: Callable[..., None],
) -> None:
    """
    feed_configuration must be a folder.
    """
    hf_dir = make_hf_dir({})
    (hf_dir / "feed_configuration").write_text("not a folder\n", encoding="utf-8")

    rejects(RULE, hf_dir, VE.FEED_CONFIGURATION_DIR_NOT_DIRECTORY)


@pytest.mark.parametrize(
    "files",
    [
        pytest.param({}, id="empty"),
        pytest.param({"orders/orders.yaml": "x: 1\n", "orders/notes.txt": "x"}, id="no_yml"),
    ],
)
def test_feed_folder_without_any_yml_is_rejected(
    files: dict[str, str],
    make_hf_dir: Callable[..., Path],
    rejects: Callable[..., None],
) -> None:
    """
    At least one .yml feed must exist under feed_configuration/.
    """
    hf_dir = make_hf_dir(files)
    (hf_dir / "feed_configuration").mkdir(exist_ok=True)

    rejects(RULE, hf_dir, VE.FEED_CONFIGURATION_YML_MISSING)


def test_deepest_folder_without_a_feed_is_rejected(
    make_hf_dir: Callable[..., Path],
    rejects: Callable[..., None],
) -> None:
    """
    Every deepest folder must contain a .yml feed.
    """
    hf_dir = make_hf_dir()
    (hf_dir / "feed_configuration" / "returns").mkdir()

    rejects(RULE, hf_dir, VE.FEED_CONFIGURATION_LEAF_YML_MISSING)


@pytest.mark.parametrize("folder", ["Orders", "sales-eu", "2026_orders", "sales eu"])
def test_folder_names_must_be_snake_case(
    folder: str,
    make_hf_dir: Callable[..., Path],
    rejects: Callable[..., None],
) -> None:
    """
    Folder names must be lower snake_case and start with a letter.
    """
    hf_dir = make_hf_dir({f"{folder}/orders.yml": valid_feed()})

    rejects(RULE, hf_dir, VE.DIRECTORY_NAME_INVALID)


@pytest.mark.parametrize("file_name", ["Orders.yml", "orders-v2.yml", "1_orders.yml"])
def test_file_names_must_be_snake_case(
    file_name: str,
    make_hf_dir: Callable[..., Path],
    rejects: Callable[..., None],
) -> None:
    """
    Feed file names (without extension) must be lower snake_case.
    """
    hf_dir = make_hf_dir({f"orders/{file_name}": valid_feed()})

    rejects(RULE, hf_dir, VE.FILE_NAME_INVALID)


@pytest.mark.parametrize("log_type", ["standard", "rotating"])
def test_log_files_written_by_stage_1_are_ignored(
    log_type: str,
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
) -> None:
    """
    Log folders and files (dated folders, run_id with hyphens, .log.1 backups) are exempt.
    """
    hf_dir = make_hf_dir(
        config_overrides={"LOGGING": {"type": log_type, "max_bytes": "40"}},
    )
    context = configure(hf_dir)
    for line in range(5):
        context.logging.logger.info("line %d of the run log", line)

    assert RULE.validate(context).passed


def test_nested_log_folder_is_ignored_too(
    make_hf_dir: Callable[..., Path],
    configure: Callable[..., Any],
) -> None:
    """
    A log_directory_name with sub-folders (var/logs) should be exempt like a plain one.
    """
    hf_dir = make_hf_dir(config_overrides={"LOGGING": {"log_directory_name": "var/logs"}})
    context = configure(hf_dir)
    context.logging.logger.info("written under var/logs/2026/...")

    result = RULE.validate(context)

    assert result.passed
