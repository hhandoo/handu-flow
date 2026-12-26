"""handu-flow directory structure validation."""

from __future__ import annotations

import configparser
import logging
import re
from pathlib import PurePath

from ...configurator.dataclasses.context import ConfigurationContext
from ...exceptions.domains.validation import ValidationError
from ...exceptions.errors.validation import ValidationErrors
from ...storage import StoragePath
from ...storage.base import StorageProvider
from ..base import Validation
from ..dataclasses import ValidationResult
from ._common import (
    CONFIGURATION_FILE,
    FEED_CONFIGURATION_DIR,
    YML_SUFFIX,
    feed_configuration_path,
    ignored_paths,
)

__all__ = ["EnforceHFDirStructure"]


# <report folder>/<YYYY-MM-DD>/<run id>/load_report.html, as reporting/writer.py names them.
_REPORT = re.compile(r"[^/]+(/[^/]+)*/\d{4}-\d{2}-\d{2}(/[^/]+(/load_report\.(html|json))?)?")


def _is_report(root: StoragePath, path: StoragePath) -> bool:
    """Whether a path belongs to the load reports of an earlier [OUTBOUND] directory_name."""

    try:
        inside = PurePath(path.uri).relative_to(PurePath(root.uri))
    except ValueError:
        return False
    return (
        inside.parts[:1] != (FEED_CONFIGURATION_DIR,)
        and _REPORT.fullmatch(inside.as_posix()) is not None
    )


class EnforceHFDirStructure(Validation):
    """Validate the handu-flow directory structure."""

    @property
    def name(self) -> str:
        return "enforce_HFdir_structure"

    @property
    def key(self) -> int:
        return 2

    def validate(
        self,
        configuration_context: ConfigurationContext,
    ) -> ValidationResult:
        """Validate the handu-flow directory structure."""

        logger = configuration_context.logging.logger
        provider = configuration_context.storage_manager.provider
        root = configuration_context.storage_path

        logger.info(
            "Starting directory structure validation for %s",
            root.uri,
        )

        ignored_directories, ignored_files = ignored_paths(configuration_context)

        try:
            self.__validate_root_configuration(
                provider,
                root,
                logger,
            )

            self.__validate_feed_configuration(
                provider,
                root,
                ignored_directories,
                ignored_files,
                logger,
            )

            self.__validate_naming(
                provider,
                root,
                ignored_directories,
                ignored_files,
                logger,
            )

        except ValidationError as exc:
            logger.warning(
                "Directory structure validation failed: %s",
                exc,
            )
            raise

        except Exception as exc:
            logger.exception(
                "Unexpected error during directory structure validation.",
            )

            raise ValidationError(
                ValidationErrors.VALIDATION_UNKNOWN,
                cause=exc,
            ) from exc

        message = "handu-flow directory structure is valid."

        logger.info(message)

        return ValidationResult(
            self.key,
            self.name,
            True,
            message,
        )

    def __validate_root_configuration(
        self,
        provider: StorageProvider,
        root: StoragePath,
        logger: logging.Logger,
    ) -> None:
        """Validate the required root config.ini file."""

        config_path = StoragePath(
            f"{root.uri}/{CONFIGURATION_FILE}",
        )

        logger.info(
            "Checking required configuration file: %s",
            config_path.uri,
        )

        if not provider.exists(config_path):
            logger.warning(
                "Required configuration file is missing: %s",
                config_path.uri,
            )

            self._raise_validation_error(
                ValidationErrors.CONFIGURATION_FILE_MISSING,
            )

        if provider.is_directory(config_path):
            logger.warning(
                "Configuration path is a directory: %s",
                config_path.uri,
            )

            self._raise_validation_error(
                ValidationErrors.CONFIGURATION_FILE_NOT_FILE,
            )

        try:
            # utf-8-sig, as SystemConfigurator reads it: a leading byte order
            # mark is accepted (and dropped) by both.
            content = self._read_text(
                provider,
                config_path,
                encoding="utf-8-sig",
            )
        except UnicodeDecodeError:
            logger.warning(
                "Configuration file is not valid UTF-8: %s",
                config_path.uri,
            )

            self._raise_validation_error(
                ValidationErrors.CONFIGURATION_FILE_INVALID_ENCODING,
            )

        except OSError:
            logger.exception(
                "Failed to read configuration file: %s",
                config_path.uri,
            )

            self._raise_validation_error(
                ValidationErrors.CONFIGURATION_FILE_READ_FAILED,
            )

        try:
            parser = configparser.ConfigParser()
            parser.read_string(content)
        except configparser.Error:
            logger.warning(
                "Configuration file contains invalid INI syntax: %s",
                config_path.uri,
            )

            self._raise_validation_error(
                ValidationErrors.CONFIGURATION_FILE_INVALID_INI,
            )

        logger.info(
            "Configuration file is valid: %s",
            config_path.uri,
        )

    def __validate_feed_configuration(
        self,
        provider: StorageProvider,
        root: StoragePath,
        ignored_directories: set[str],
        ignored_files: set[str],
        logger: logging.Logger,
    ) -> None:
        """Validate the feed_configuration directory."""

        feed_config_path = feed_configuration_path(root)

        logger.info(
            "Checking required directory: %s",
            feed_config_path.uri,
        )

        if not provider.exists(feed_config_path):
            logger.warning(
                "Feed configuration directory is missing: %s",
                feed_config_path.uri,
            )

            self._raise_validation_error(
                ValidationErrors.FEED_CONFIGURATION_DIR_MISSING,
            )

        if not provider.is_directory(feed_config_path):
            logger.warning(
                "Feed configuration path is not a directory: %s",
                feed_config_path.uri,
            )

            self._raise_validation_error(
                ValidationErrors.FEED_CONFIGURATION_DIR_NOT_DIRECTORY,
            )

        directories = self._recursive_directory_lookup(
            provider,
            feed_config_path,
            ignored_directories,
            logger,
        )

        all_directories = [
            feed_config_path,
            *directories,
        ]

        all_files = self._recursive_file_lookup(
            provider,
            feed_config_path,
            ignored_directories,
            ignored_files,
            logger,
        )

        yml_files = [
            file_path for file_path in all_files if self._has_suffix(file_path, YML_SUFFIX)
        ]

        if not yml_files:
            logger.warning(
                "No YAML files found under %s",
                feed_config_path.uri,
            )

            self._raise_validation_error(
                ValidationErrors.FEED_CONFIGURATION_YML_MISSING,
            )

        for directory in all_directories:
            children = list(provider.list(directory))

            if any(
                provider.is_directory(child)
                and not self._is_ignored_directory(child, ignored_directories)
                for child in children
            ):
                continue

            if any(
                not provider.is_directory(child)
                and self._path_name(child) not in ignored_files
                and self._has_suffix(child, YML_SUFFIX)
                for child in children
            ):
                continue

            logger.warning(
                "Deepest directory does not contain a YAML file: %s",
                directory.uri,
            )

            self._raise_validation_error(
                ValidationErrors.FEED_CONFIGURATION_LEAF_YML_MISSING,
            )

        logger.info(
            "Checked %d directories under %s",
            len(all_directories),
            FEED_CONFIGURATION_DIR,
        )

        logger.info(
            "Found %d YAML files under %s",
            len(yml_files),
            FEED_CONFIGURATION_DIR,
        )

    def __validate_naming(
        self,
        provider: StorageProvider,
        root: StoragePath,
        ignored_directories: set[str],
        ignored_files: set[str],
        logger: logging.Logger,
    ) -> None:
        """Validate directory and file names.

        Names of other tools that start with a dot (.git, .gitignore) are left alone in the
        project folder itself, and so are the load reports in a former report folder.
        """

        hidden = {
            child.uri for child in provider.list(root) if self._path_name(child).startswith(".")
        }
        ignored_directories = ignored_directories | hidden

        directories = self._recursive_directory_lookup(
            provider,
            root,
            ignored_directories,
            logger,
        )
        reports = [PurePath(path.uri) for path in directories if _is_report(root, path)]
        report_folders = {str(path) for path in reports}.union(
            *({str(parent) for parent in path.parents} for path in reports)
        )

        for directory in directories:
            if (
                self._is_snake_case_directory(directory)
                or str(PurePath(directory.uri)) in report_folders
            ):
                continue

            logger.warning(
                "Directory name is not lower snake_case: %s",
                directory.uri,
            )

            self._raise_validation_error(
                ValidationErrors.DIRECTORY_NAME_INVALID,
            )

        files = self._recursive_file_lookup(
            provider,
            root,
            ignored_directories,
            ignored_files,
            logger,
        )

        for file_path in files:
            if (
                file_path.uri in hidden
                or self._is_snake_case_file(file_path)
                or _is_report(root, file_path)
            ):
                continue

            logger.warning(
                "File name is not lower snake_case: %s",
                file_path.uri,
            )

            self._raise_validation_error(
                ValidationErrors.FILE_NAME_INVALID,
            )

        logger.info(
            "Checked %d directories and %d files for naming",
            len(directories),
            len(files),
        )
