"""Feed specifications validation for handu-flow."""

from __future__ import annotations

import datetime
import logging
import re
from collections.abc import Callable
from typing import cast

from ...configurator.dataclasses.context import ConfigurationContext
from ...exceptions.errors.validation import ValidationErrors
from ...storage import StoragePath
from ...storage.base import StorageProvider
from ..dataclasses import ValidationResult
from ._common import (
    CUSTOM_SELECTION_KEYS,
    ENFORCE_SCHEMA_KEYS,
    FEED_SPECS_KEYS,
    OPTIMIZE_COMMAND_KEYS,
    SCHEMA_FIELD_KEYS,
    FeedConfigurationValidation,
    reject_unknown_keys,
    require_mapping,
)

VALID_SCHEMA_TYPES: frozenset[str] = frozenset(
    {
        "string",
        "binary",
        "boolean",
        "byte",
        "short",
        "integer",
        "long",
        "float",
        "double",
        "date",
        "timestamp",
        "timestamp_ntz",
        "interval",
        "interval year to month",
        "interval day to second",
        "void",
        # array, map and struct are not accepted: Spark cannot parse them as
        # plain type strings, they need a nested JSON type definition.
    }
)

# The YAML scalars an optimize_command.where value may be (bool is an int).
WHERE_VALUE_TYPES: tuple[type, ...] = (str, int, float, datetime.date)

# The longest optimize_command.where value, in characters.
MAX_WHERE_VALUE_LENGTH = 1024

DECIMAL_TYPE_PATTERN = re.compile(
    r"^decimal\((\d+),(\d+)\)$",
)

# Spark's DecimalType.MAX_PRECISION.
MAX_DECIMAL_PRECISION = 38


class EnforceFeedSpecs(FeedConfigurationValidation):
    """Validate feed_specs in handu-flow feed configuration files."""

    @property
    def name(self) -> str:
        return "enforce_feed_specs"

    @property
    def key(self) -> int:
        return 7

    def validate(
        self,
        configuration_context: ConfigurationContext,
    ) -> ValidationResult:
        """Validate feed_specs in all feed configuration YAML files."""

        return self._run_feed_configuration_validation(
            configuration_context,
            scope_label="feed_specs",
            success_message="Feed specifications are valid.",
            unexpected_error_message="Unexpected error during feed_specs validation.",
            validate_file=self.__validate_file,
        )

    def __validate_file(
        self,
        provider: StorageProvider,
        yml_file: StoragePath,
        logger: logging.Logger,
    ) -> None:
        """Validate feed_specs in one YAML file."""

        logger.info(
            "Validating feed specifications: %s",
            yml_file.uri,
        )

        root_data = require_mapping(
            self._load_yaml_document(
                provider,
                yml_file,
                logger,
            ),
            ValidationErrors.FEED_CONFIGURATION_INVALID_YML,
        )

        if "feed_specs" not in root_data:
            logger.warning(
                "feed_specs section is missing: %s",
                yml_file.uri,
            )

            self._raise_validation_error(
                ValidationErrors.FEED_SPECS_MISSING,
            )

        feed_specs = require_mapping(
            root_data["feed_specs"],
            ValidationErrors.FEED_SPECS_INVALID,
        )

        self.__validate_primary_key(
            feed_specs,
            yml_file,
            logger,
        )

        optional_validators: tuple[tuple[str, Callable[..., None]], ...] = (
            ("composite_key", self.__validate_column_list),
            ("partition_columns", self.__validate_column_list),
            ("optimize_command", self.__validate_optimize_command),
            ("custom_selection", self.__validate_custom_selection),
            ("enforce_schema", self.__validate_enforce_schema),
        )

        for field_name, validator in optional_validators:
            if field_name in feed_specs:
                validator(
                    feed_specs[field_name],
                    field_name,
                    yml_file,
                    logger,
                )

        reject_unknown_keys(feed_specs, FEED_SPECS_KEYS, "feed_specs", yml_file, logger)

        logger.info(
            "Feed specifications are valid: %s",
            yml_file.uri,
        )

    def __validate_primary_key(
        self,
        feed_specs: dict[str, object],
        yml_file: StoragePath,
        logger: logging.Logger,
    ) -> None:
        """Validate feed_specs.primary_key."""

        primary_key = feed_specs.get("primary_key")

        if not isinstance(primary_key, str) or not primary_key.strip():
            logger.warning(
                "feed_specs.primary_key is missing or invalid: %s",
                yml_file.uri,
            )

            self._raise_validation_error(
                ValidationErrors.FEED_SPECS_PRIMARY_KEY_MISSING,
            )

    def __validate_column_list(
        self,
        value: object,
        field_name: str,
        yml_file: StoragePath,
        logger: logging.Logger,
    ) -> None:
        """Validate a list of column names."""

        if not isinstance(value, list) or not value:
            logger.warning(
                "feed_specs.%s must be a non-empty list: %s",
                field_name,
                yml_file.uri,
            )

            self._raise_validation_error(
                ValidationErrors.FEED_SPECS_COLUMN_LIST_INVALID,
            )

        for column_value in cast(list[object], value):
            if not isinstance(column_value, str) or not column_value.strip():
                logger.warning(
                    "feed_specs.%s contains an invalid column: %s",
                    field_name,
                    yml_file.uri,
                )

                self._raise_validation_error(
                    ValidationErrors.FEED_SPECS_COLUMN_LIST_INVALID,
                )

    def __validate_optimize_command(
        self,
        value: object,
        _field_name: str,
        yml_file: StoragePath,
        logger: logging.Logger,
    ) -> None:
        """Validate feed_specs.optimize_command."""

        optimize_command = require_mapping(
            value,
            ValidationErrors.FEED_SPECS_OPTIMIZE_COMMAND_INVALID,
        )

        if "enabled" not in optimize_command:
            logger.warning(
                "feed_specs.optimize_command.enabled is missing: %s",
                yml_file.uri,
            )

            self._raise_validation_error(
                ValidationErrors.FEED_SPECS_OPTIMIZE_ENABLED_INVALID,
            )

        enabled = optimize_command["enabled"]

        if not isinstance(enabled, bool):
            logger.warning(
                "feed_specs.optimize_command.enabled must be a boolean: %s",
                yml_file.uri,
            )

            self._raise_validation_error(
                ValidationErrors.FEED_SPECS_OPTIMIZE_ENABLED_INVALID,
            )

        if "where" in optimize_command:
            self.__validate_where(
                optimize_command["where"],
                yml_file,
                logger,
            )

        if "zorder_by" in optimize_command:
            self.__validate_zorder_by(
                optimize_command["zorder_by"],
                yml_file,
                logger,
            )

        reject_unknown_keys(
            optimize_command,
            OPTIMIZE_COMMAND_KEYS,
            "feed_specs.optimize_command",
            yml_file,
            logger,
        )

    def __validate_where(
        self,
        value: object,
        yml_file: StoragePath,
        logger: logging.Logger,
    ) -> None:
        """Validate optimize_command.where."""

        if not isinstance(value, dict) or not value:
            logger.warning(
                "feed_specs.optimize_command.where must be a non-empty mapping: %s",
                yml_file.uri,
            )

            self._raise_validation_error(
                ValidationErrors.FEED_SPECS_OPTIMIZE_WHERE_INVALID,
            )

        where = cast(dict[str, object], value)

        for column_name, column_value in where.items():
            if not isinstance(column_name, str) or not column_name.strip():
                logger.warning(
                    "feed_specs.optimize_command.where contains an invalid column: %s",
                    yml_file.uri,
                )

                self._raise_validation_error(
                    ValidationErrors.FEED_SPECS_OPTIMIZE_WHERE_INVALID,
                )

            # A value is one partition value: a scalar of bounded length. A list or
            # mapping (for example a YAML alias chain, which str() would expand to
            # megabytes) or a null is not a value.
            if not isinstance(column_value, WHERE_VALUE_TYPES) or (
                len(str(column_value)) > MAX_WHERE_VALUE_LENGTH
            ):
                logger.warning(
                    "feed_specs.optimize_command.where value of %r must be a single value "
                    "(text, number, boolean or date) of at most %d characters: %s",
                    column_name,
                    MAX_WHERE_VALUE_LENGTH,
                    yml_file.uri,
                )

                self._raise_validation_error(
                    ValidationErrors.FEED_SPECS_OPTIMIZE_WHERE_INVALID,
                )

    def __validate_zorder_by(
        self,
        value: object,
        yml_file: StoragePath,
        logger: logging.Logger,
    ) -> None:
        """Validate optimize_command.zorder_by."""

        if not isinstance(value, list) or not value:
            logger.warning(
                "feed_specs.optimize_command.zorder_by must be a non-empty list: %s",
                yml_file.uri,
            )

            self._raise_validation_error(
                ValidationErrors.FEED_SPECS_ZORDER_BY_INVALID,
            )

        for column_value in cast(list[object], value):
            if not isinstance(column_value, str) or not column_value.strip():
                logger.warning(
                    "feed_specs.optimize_command.zorder_by contains an invalid column: %s",
                    yml_file.uri,
                )

                self._raise_validation_error(
                    ValidationErrors.FEED_SPECS_ZORDER_BY_INVALID,
                )

    def __validate_custom_selection(
        self,
        value: object,
        _field_name: str,
        yml_file: StoragePath,
        logger: logging.Logger,
    ) -> None:
        """Validate feed_specs.custom_selection."""

        custom_selection = require_mapping(
            value,
            ValidationErrors.FEED_SPECS_CUSTOM_SELECTION_INVALID,
        )

        if "enabled" not in custom_selection:
            logger.warning(
                "feed_specs.custom_selection.enabled is missing: %s",
                yml_file.uri,
            )

            self._raise_validation_error(
                ValidationErrors.FEED_SPECS_CUSTOM_SELECTION_ENABLED_INVALID,
            )

        enabled = custom_selection["enabled"]

        if not isinstance(enabled, bool):
            logger.warning(
                "feed_specs.custom_selection.enabled must be a boolean: %s",
                yml_file.uri,
            )

            self._raise_validation_error(
                ValidationErrors.FEED_SPECS_CUSTOM_SELECTION_ENABLED_INVALID,
            )

        if enabled:
            sql_file = custom_selection.get("sql_file")

            if not isinstance(sql_file, str) or not sql_file.strip():
                logger.warning(
                    "feed_specs.custom_selection.sql_file is missing or invalid: %s",
                    yml_file.uri,
                )

                self._raise_validation_error(
                    ValidationErrors.FEED_SPECS_CUSTOM_SELECTION_SQL_FILE_MISSING,
                )

        reject_unknown_keys(
            custom_selection,
            CUSTOM_SELECTION_KEYS,
            "feed_specs.custom_selection",
            yml_file,
            logger,
        )

    def __validate_enforce_schema(
        self,
        value: object,
        _field_name: str,
        yml_file: StoragePath,
        logger: logging.Logger,
    ) -> None:
        """Validate feed_specs.enforce_schema."""

        enforce_schema = require_mapping(
            value,
            ValidationErrors.FEED_SPECS_ENFORCE_SCHEMA_INVALID,
        )

        schema_type = enforce_schema.get("type")

        if schema_type != "struct":
            logger.warning(
                "feed_specs.enforce_schema.type must be 'struct': %s",
                yml_file.uri,
            )

            self._raise_validation_error(
                ValidationErrors.FEED_SPECS_ENFORCE_SCHEMA_TYPE_INVALID,
            )

        fields_value = enforce_schema.get("fields")

        if not isinstance(fields_value, list) or not fields_value:
            logger.warning(
                "feed_specs.enforce_schema.fields must be a non-empty list: %s",
                yml_file.uri,
            )

            self._raise_validation_error(
                ValidationErrors.FEED_SPECS_ENFORCE_SCHEMA_FIELDS_INVALID,
            )

        # Spark resolves column names case-insensitively (spark.sql.caseSensitive
        # is false by default), so ``id`` and ``ID`` select the same column.
        field_names: dict[str, str] = {}

        for field_value in cast(list[object], fields_value):
            name = self.__validate_schema_field(
                field_value,
                yml_file,
                logger,
            )

            folded = name.strip().casefold()
            if folded in field_names:
                logger.warning(
                    "feed_specs.enforce_schema has the field '%s' twice ('%s'): %s",
                    name,
                    field_names[folded],
                    yml_file.uri,
                )

                self._raise_validation_error(
                    ValidationErrors.FEED_SPECS_SCHEMA_FIELD_NAME_DUPLICATE,
                    detail=f"Field '{name.strip()}' is listed more than once.",
                )
            field_names[folded] = name

        reject_unknown_keys(
            enforce_schema,
            ENFORCE_SCHEMA_KEYS,
            "feed_specs.enforce_schema",
            yml_file,
            logger,
        )

    def __validate_schema_field(
        self,
        value: object,
        yml_file: StoragePath,
        logger: logging.Logger,
    ) -> str:
        """Validate one enforce_schema field; return its name."""

        field = require_mapping(
            value,
            ValidationErrors.FEED_SPECS_SCHEMA_FIELD_INVALID,
        )

        name = field.get("name")

        if not isinstance(name, str) or not name.strip():
            logger.warning(
                "Schema field name is missing or invalid: %s",
                yml_file.uri,
            )

            self._raise_validation_error(
                ValidationErrors.FEED_SPECS_SCHEMA_FIELD_NAME_MISSING,
            )

        field_type = field.get("type")

        if not isinstance(field_type, str) or not self.__is_valid_schema_type(field_type):
            logger.warning(
                "Schema field type is missing or invalid: %s",
                yml_file.uri,
            )

            self._raise_validation_error(
                ValidationErrors.FEED_SPECS_SCHEMA_FIELD_TYPE_INVALID,
            )

        nullable = field.get("nullable")

        if not isinstance(nullable, bool):
            logger.warning(
                "Schema field nullable must be true or false: %s",
                yml_file.uri,
            )

            self._raise_validation_error(
                ValidationErrors.FEED_SPECS_SCHEMA_FIELD_NULLABLE_INVALID,
            )

        metadata_value = field.get("metadata")

        if not isinstance(metadata_value, dict):
            logger.warning(
                "Schema field metadata must be a mapping: %s",
                yml_file.uri,
            )

            self._raise_validation_error(
                ValidationErrors.FEED_SPECS_SCHEMA_FIELD_METADATA_INVALID,
            )

        reject_unknown_keys(
            field,
            SCHEMA_FIELD_KEYS,
            f"feed_specs.enforce_schema.fields[{name.strip()}]",
            yml_file,
            logger,
        )

        return name

    @staticmethod
    def __is_valid_schema_type(
        field_type: str,
    ) -> bool:
        """Return whether a schema field type is supported."""

        normalized_type = field_type.strip()

        if normalized_type in VALID_SCHEMA_TYPES:
            return True

        match = DECIMAL_TYPE_PATTERN.fullmatch(normalized_type)

        if match is None:
            return False

        # The decimals Spark can represent: 1 <= precision <= 38, 0 <= scale <= precision.
        precision, scale = int(match.group(1)), int(match.group(2))
        return 1 <= precision <= MAX_DECIMAL_PRECISION and scale <= precision
