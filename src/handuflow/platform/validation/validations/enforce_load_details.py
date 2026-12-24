"""Load details validation for handu-flow."""

from __future__ import annotations

import logging
from typing import Any, cast

from ...configurator.dataclasses.context import ConfigurationContext
from ...exceptions.errors.validation import ValidationErrors
from ...storage import StoragePath
from ...storage.base import StorageProvider
from ..dataclasses import ValidationResult
from ._common import (
    LOAD_DETAILS_KEYS,
    FeedConfigurationValidation,
    reject_unknown_keys,
    require_mapping,
)

# Only load types that have a registered load strategy are accepted.
LOAD_TYPES = frozenset(
    {
        "FULL_LOAD",
        "APPEND_LOAD",
        "INCREMENTAL_CDC",
        "SCD_TYPE_2",
    }
)

# Load types that read the source's Delta Change Data Feed. They need Delta
# source and target tables, and cannot use a custom selection.
CHANGE_FEED_LOAD_TYPES = frozenset(
    {
        "APPEND_LOAD",
        "INCREMENTAL_CDC",
        "SCD_TYPE_2",
    }
)


class EnforceLoadDetails(FeedConfigurationValidation):
    """Validate load_details in handu-flow feed configuration files."""

    @property
    def name(self) -> str:
        return "enforce_load_details"

    @property
    def key(self) -> int:
        return 5

    def validate(
        self,
        configuration_context: ConfigurationContext,
    ) -> ValidationResult:
        """Validate load_details in all feed configuration YAML files."""

        return self._run_feed_configuration_validation(
            configuration_context,
            scope_label="load_details",
            success_message="Load details are valid.",
            unexpected_error_message="Unexpected error during load_details validation.",
            validate_file=self.__validate_file,
        )

    def __validate_file(
        self,
        provider: StorageProvider,
        yml_file: StoragePath,
        logger: logging.Logger,
    ) -> None:
        """Validate load_details in one YAML file."""

        logger.info(
            "Validating load details: %s",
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

        load_details_value = data.get("load_details")

        if load_details_value is None:
            logger.warning(
                "load_details section is missing: %s",
                yml_file.uri,
            )

            self._raise_validation_error(
                ValidationErrors.FEED_META_LOAD_DETAILS_MISSING,
            )

        load_details = require_mapping(
            load_details_value,
            ValidationErrors.FEED_META_LOAD_DETAILS_INVALID,
        )

        self.__validate_type(
            load_details,
            yml_file,
            logger,
        )

        if load_details["type"] in CHANGE_FEED_LOAD_TYPES:
            self.__validate_change_feed_feed(
                data,
                load_details["type"],
                yml_file,
                logger,
            )

        reject_unknown_keys(load_details, LOAD_DETAILS_KEYS, "load_details", yml_file, logger)

        logger.info(
            "Load details are valid: %s",
            yml_file.uri,
        )

    def __validate_type(
        self,
        load_details: dict[str, Any],
        yml_file: StoragePath,
        logger: logging.Logger,
    ) -> None:
        """Validate load_details.type."""

        load_type = load_details.get("type")

        if not isinstance(load_type, str) or not load_type.strip():
            logger.warning(
                "load_details.type is missing or invalid: %s",
                yml_file.uri,
            )

            self._raise_validation_error(
                ValidationErrors.FEED_META_LOAD_DETAILS_TYPE_MISSING,
            )

        if load_type not in LOAD_TYPES:
            logger.warning(
                "Invalid load_details.type '%s': %s",
                load_type,
                yml_file.uri,
            )

            self._raise_validation_error(
                ValidationErrors.FEED_META_LOAD_DETAILS_TYPE_INVALID,
            )

    def __validate_change_feed_feed(
        self,
        data: dict[str, Any],
        load_type: str,
        yml_file: StoragePath,
        logger: logging.Logger,
    ) -> None:
        """Check what a change-feed load type needs from the rest of the feed.

        The shape of source, target and feed_specs is checked by their own rules;
        a section that is missing or malformed is left to them.
        """

        for section_name in ("source", "target"):
            section = data.get(section_name)
            if not isinstance(section, dict):
                continue
            section_format = cast(dict[str, Any], section).get("format")
            if isinstance(section_format, str) and section_format.strip().lower() != "delta":
                logger.warning(
                    "%s needs a delta %s, got format '%s': %s",
                    load_type,
                    section_name,
                    section_format,
                    yml_file.uri,
                )

                self._raise_validation_error(
                    ValidationErrors.LOAD_TYPE_REQUIRES_DELTA,
                )

        feed_specs = data.get("feed_specs")
        if not isinstance(feed_specs, dict):
            return
        custom_selection = cast(dict[str, Any], feed_specs).get("custom_selection")
        if isinstance(custom_selection, dict) and (
            cast(dict[str, Any], custom_selection).get("enabled") is True
        ):
            logger.warning(
                "%s cannot use feed_specs.custom_selection: %s",
                load_type,
                yml_file.uri,
            )

            self._raise_validation_error(
                ValidationErrors.LOAD_TYPE_CUSTOM_SELECTION_UNSUPPORTED,
            )
