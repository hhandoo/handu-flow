"""Source and target validation for HanduFLOW."""

from __future__ import annotations

import logging
from collections.abc import Callable
from typing import Any

from ....dataclasses.address import normalize_catalog, normalize_namespace
from ...configurator.dataclasses.context import ConfigurationContext
from ...exceptions.definition import ErrorDefinition
from ...exceptions.errors.validation import ValidationErrors
from ...storage import StoragePath
from ...storage.base import StorageProvider
from ..dataclasses import ValidationResult
from ._common import FeedConfigurationValidation, require_mapping

# Read the same way the load manager and the data quality manager read them:
# catalog is optional, namespace is a list of names (or one name).
_FIELDS = ("catalog", "namespace", "name", "format")

_SECTION_ERRORS: dict[str, tuple[ErrorDefinition, ErrorDefinition]] = {
    "source": (
        ValidationErrors.SOURCE_MISSING,
        ValidationErrors.SOURCE_INVALID,
    ),
    "target": (
        ValidationErrors.TARGET_MISSING,
        ValidationErrors.TARGET_INVALID,
    ),
}

_FIELD_ERRORS: dict[str, ErrorDefinition] = {
    "source": ValidationErrors.SOURCE_FIELD_MISSING,
    "target": ValidationErrors.TARGET_FIELD_MISSING,
}


class EnforceSourceAndTarget(FeedConfigurationValidation):
    """Validate source and target in HanduFLOW feed configuration files."""

    @property
    def name(self) -> str:
        return "enforce_source_and_target"

    @property
    def key(self) -> int:
        return 6

    def validate(
        self,
        configuration_context: ConfigurationContext,
    ) -> ValidationResult:
        """Validate source and target in all feed configuration YAML files."""

        # Target table -> the feed file that writes it, for the cross-feed check.
        targets: dict[tuple[str | None, tuple[str, ...], str], StoragePath] = {}

        return self._run_feed_configuration_validation(
            configuration_context,
            scope_label="source and target",
            success_message="Source and target are valid.",
            unexpected_error_message=(
                "Unexpected error during source and target validation."
            ),
            validate_file=lambda provider, yml_file, logger: self.__validate_file(
                provider,
                yml_file,
                logger,
                targets,
            ),
        )

    def __validate_file(
        self,
        provider: StorageProvider,
        yml_file: StoragePath,
        logger: logging.Logger,
        targets: dict[tuple[str | None, tuple[str, ...], str], StoragePath],
    ) -> None:
        """Validate source and target in one YAML file."""

        logger.info(
            "Validating source and target: %s",
            yml_file.uri,
        )

        data = require_mapping(
            self._load_yaml_document(
                provider,
                yml_file,
                logger,
            ),
            ValidationErrors.FEED_CONFIGURATION_INVALID_YML,
        )

        for section_name in ("source", "target"):
            self.__validate_section(
                data.get(section_name),
                section_name,
                yml_file,
                logger,
            )

        self.__validate_target_has_one_feed(
            data["target"],
            yml_file,
            logger,
            targets,
        )

        logger.info(
            "Source and target are valid: %s",
            yml_file.uri,
        )

    def __validate_target_has_one_feed(
        self,
        target: dict[str, Any],
        yml_file: StoragePath,
        logger: logging.Logger,
        targets: dict[tuple[str | None, tuple[str, ...], str], StoragePath],
    ) -> None:
        """Reject a target table that another feed file already writes.

        Tables are compared by catalog, namespace and name, ignoring case and
        surrounding blanks, as Spark resolves them.
        """

        catalog = normalize_catalog(target.get("catalog"))
        identity = (
            catalog.lower() if catalog is not None else None,
            tuple(part.lower() for part in normalize_namespace(target.get("namespace"))),
            str(target.get("name")).strip().lower(),
        )
        existing = targets.get(identity)

        if existing is not None:
            logger.warning(
                "Target table %s is written by both %s and %s",
                ".".join(part for part in (identity[0], *identity[1], identity[2]) if part),
                existing.uri,
                yml_file.uri,
            )

            self._raise_validation_error(
                ValidationErrors.TARGET_WRITTEN_BY_SEVERAL_FEEDS,
            )

        targets[identity] = yml_file

    def __validate_section(
        self,
        section_value: object,
        section_name: str,
        yml_file: StoragePath,
        logger: logging.Logger,
    ) -> None:
        """Validate a source or target section."""

        missing_error, invalid_error = _SECTION_ERRORS[section_name]

        if section_value is None:
            logger.warning(
                "%s section is missing: %s",
                section_name,
                yml_file.uri,
            )

            self._raise_validation_error(missing_error)

        section = require_mapping(
            section_value,
            invalid_error,
        )

        for field_name in _FIELDS:
            self.__validate_field(
                section,
                section_name,
                field_name,
                yml_file,
                logger,
            )

    def __validate_field(
        self,
        section: dict[str, Any],
        section_name: str,
        field_name: str,
        yml_file: StoragePath,
        logger: logging.Logger,
    ) -> None:
        """Validate one source or target field."""

        value = section.get(field_name)
        field_error = _FIELD_ERRORS[section_name]

        if field_name == "catalog":
            valid = _is_valid(normalize_catalog, value)
        elif field_name == "namespace":
            valid = _is_valid(normalize_namespace, value)
        else:
            valid = isinstance(value, str) and bool(value.strip())

        if not valid:
            logger.warning(
                "%s.%s is missing or invalid: %s",
                section_name,
                field_name,
                yml_file.uri,
            )

            self._raise_validation_error(field_error)


def _is_valid(normalize: Callable[[object], object], value: object) -> bool:
    try:
        normalize(value)
    except ValueError:
        return False
    return True
