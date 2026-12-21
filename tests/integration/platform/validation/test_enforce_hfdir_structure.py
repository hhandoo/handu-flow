"""Negative tests for EnforceHFDirStructure."""

from __future__ import annotations

from collections.abc import Callable

from handuflow.platform.configurator.dataclasses.context import ConfigurationContext
from handuflow.platform.exceptions.errors.validation import ValidationErrors
from handuflow.platform.validation.validations.enforce_HFdir_structure import (
    EnforceHFDirStructure,
)


def test_enforce_hfdir_structure_positive(
    enforce_hfdir_structure: EnforceHFDirStructure,
    positive_configuration_context: ConfigurationContext,
    assert_validation_passes: Callable[..., None],
) -> None:
    """Directory structure validation should pass for a valid handu-flow directory."""

    assert_validation_passes(
        enforce_hfdir_structure,
        positive_configuration_context,
    )


def test_missing_config_ini(
    enforce_hfdir_structure: EnforceHFDirStructure,
    make_validation_context: Callable[[str], ConfigurationContext],
    assert_validation_raises: Callable[..., None],
) -> None:
    """Missing config.ini should fail directory structure validation."""

    assert_validation_raises(
        enforce_hfdir_structure,
        make_validation_context("missing_config_ini"),
        error=ValidationErrors.CONFIGURATION_FILE_MISSING,
    )


def test_missing_feed_configuration(
    enforce_hfdir_structure: EnforceHFDirStructure,
    make_validation_context: Callable[[str], ConfigurationContext],
    assert_validation_raises: Callable[..., None],
) -> None:
    """Missing feed_configuration directory should fail validation."""

    assert_validation_raises(
        enforce_hfdir_structure,
        make_validation_context("missing_feed_configuration"),
        error=ValidationErrors.FEED_CONFIGURATION_DIR_MISSING,
    )


def test_invalid_directory_name(
    enforce_hfdir_structure: EnforceHFDirStructure,
    make_validation_context: Callable[[str], ConfigurationContext],
    assert_validation_raises: Callable[..., None],
) -> None:
    """Non snake_case directory names should fail validation."""

    assert_validation_raises(
        enforce_hfdir_structure,
        make_validation_context("invalid_directory_name"),
        error=ValidationErrors.DIRECTORY_NAME_INVALID,
    )


def test_leaf_without_yml(
    enforce_hfdir_structure: EnforceHFDirStructure,
    make_validation_context: Callable[[str], ConfigurationContext],
    assert_validation_raises: Callable[..., None],
) -> None:
    """Leaf directories without YAML files should fail validation."""

    assert_validation_raises(
        enforce_hfdir_structure,
        make_validation_context("leaf_without_yml"),
        error=ValidationErrors.FEED_CONFIGURATION_LEAF_YML_MISSING,
    )
