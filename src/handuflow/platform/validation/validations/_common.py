"""Shared utilities for built-in handu-flow validation rules."""

from __future__ import annotations

import logging
from collections.abc import Callable
from contextvars import ContextVar
from typing import Any, cast

import yaml

from ...configurator.dataclasses.context import ConfigurationContext
from ...exceptions.definition import ErrorDefinition
from ...exceptions.domains.validation import ValidationError
from ...exceptions.errors.validation import ValidationErrors
from ...storage import StoragePath
from ...storage.base import StorageProvider
from ..base import Validation
from ..dataclasses import ValidationResult

FEED_CONFIGURATION_DIR = "feed_configuration"
YML_SUFFIX = ".yml"
CONFIGURATION_FILE = "config.ini"

# The context whose feed files are being validated. Set for the duration of
# FeedConfigurationValidation._run_feed_configuration_validation so that
# _load_yaml_document reads each file through the run's FeedFileContents (the
# rule objects are shared singletons, so this cannot live on ``self``).
_ACTIVE_CONTEXT: ContextVar[ConfigurationContext | None] = ContextVar(
    "handuflow_validation_context",
    default=None,
)


def ignored_paths(
    configuration_context: ConfigurationContext,
) -> tuple[set[str], set[str]]:
    """Return the directories and file names the directory-structure scans skip.

    The only directory skipped is the run's log directory itself,
    ``<project>/<log_directory_name>`` (``log_directory_name`` may be a relative
    path such as ``var/logs``). A folder elsewhere that merely has the same name,
    for example ``feed_configuration/sales/logs``, is not skipped; see
    ``Validation._is_ignored_directory``. Feed files are never filtered: every
    rule checks every file of ``ConfigurationContext.list_of_feed_ymls``.
    """

    root = configuration_context.storage_path.uri.rstrip("/")
    log_directory = configuration_context.logging.log_directory_name.strip().strip("/")

    return (
        {f"{root}/{log_directory}"} if log_directory else set(),
        {configuration_context.logging.log_file_name},
    )


def feed_configuration_path(
    root: StoragePath,
) -> StoragePath:
    """Return the feed_configuration directory under the project root."""

    return StoragePath(f"{root.uri}/{FEED_CONFIGURATION_DIR}")


def require_mapping(
    value: object,
    error: ErrorDefinition,
    *,
    require_string_keys: bool = False,
) -> dict[str, Any]:
    """Validate and return a YAML mapping with optional string-key enforcement."""

    if not isinstance(value, dict):
        raise ValidationError(error)

    if not require_string_keys:
        return cast(dict[str, Any], value)

    mapping = cast(dict[object, object], value)
    result: dict[str, Any] = {}

    for key, item in mapping.items():
        if not isinstance(key, str):
            raise ValidationError(error)

        result[key] = item

    return result


class FeedConfigurationValidation(Validation):
    """Base class for validators that scan feed-configuration YAML files."""

    @staticmethod
    def _discover_yml_files(
        configuration_context: ConfigurationContext,
    ) -> list[StoragePath]:
        """Return the run's feed files: the list the loaders use too.

        Validation does not search feed_configuration/ again: the list was made
        once, by ``SystemConfigurator.configure()``, so the feeds validated are
        exactly the feeds that are loaded.
        """

        return list(configuration_context.list_of_feed_ymls)

    def _load_yaml_document(
        self,
        provider: StorageProvider,
        yml_file: StoragePath,
        logger: logging.Logger,
    ) -> object:
        """Read and parse a YAML file, raising validation errors on failure."""

        try:
            configuration_context = _ACTIVE_CONTEXT.get()
            if configuration_context is not None:
                # The bytes the data quality and load managers will use too.
                content = configuration_context.read_feed_file(yml_file).decode("utf-8")
            else:
                content = self._read_text(
                    provider,
                    yml_file,
                )

            return yaml.safe_load(content)

        except UnicodeDecodeError:
            logger.warning(
                "YAML file is not valid UTF-8: %s",
                yml_file.uri,
            )

            self._raise_validation_error(
                ValidationErrors.FEED_CONFIGURATION_INVALID_ENCODING,
            )

        except yaml.YAMLError:
            logger.warning(
                "Invalid YAML file: %s",
                yml_file.uri,
            )

            self._raise_validation_error(
                ValidationErrors.FEED_CONFIGURATION_INVALID_YML,
            )

    def _run_feed_configuration_validation(
        self,
        configuration_context: ConfigurationContext,
        *,
        scope_label: str,
        success_message: str,
        unexpected_error_message: str,
        validate_file: Callable[
            [StorageProvider, StoragePath, logging.Logger],
            None,
        ],
        finalize: Callable[[logging.Logger], None] | None = None,
    ) -> ValidationResult:
        """Run a validation rule across all feed-configuration YAML files.

        ``finalize`` runs once after every file was validated, for checks that
        span several feed files.
        """

        logger = configuration_context.logging.logger
        provider = configuration_context.storage_manager.provider
        root = configuration_context.storage_path
        path = feed_configuration_path(root)

        logger.info(
            "Starting %s validation under %s",
            scope_label,
            path.uri,
        )

        token = _ACTIVE_CONTEXT.set(configuration_context)
        try:
            yml_files = self._discover_yml_files(configuration_context)

            logger.info(
                "Found %d YAML files for %s validation",
                len(yml_files),
                scope_label,
            )

            for yml_file in yml_files:
                validate_file(
                    provider,
                    yml_file,
                    logger,
                )

            if finalize is not None:
                finalize(logger)

        except ValidationError as exc:
            logger.warning(
                "%s validation failed: %s",
                scope_label.capitalize(),
                exc,
            )
            raise

        except Exception as exc:
            logger.exception(unexpected_error_message)

            raise ValidationError(
                ValidationErrors.VALIDATION_UNKNOWN,
                cause=exc,
            ) from exc

        finally:
            _ACTIVE_CONTEXT.reset(token)

        logger.info(success_message)

        return ValidationResult(
            self.key,
            self.name,
            True,
            success_message,
        )
