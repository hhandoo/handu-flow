"""Configuration error code catalog for handu-flow."""

from __future__ import annotations

from handuflow.platform.exceptions.definition import ErrorDefinition


class ConfigurationErrors:
    """
    Configuration Error Catalog.
    """

    MISSING_HANDUFLOW_DIRECTORY = ErrorDefinition(
        code="HF-CONFIGURATION-001",
        message="Missing handu-flow directory path.",
    )

    READ_CONFIGURATION_ERROR = ErrorDefinition(
        code="HF-CONFIGURATION-002",
        message="Something went wrong while reading configuration file.",
    )
    LOGGER_ERROR = ErrorDefinition(
        code="HF-CONFIGURATION-003",
        message="Something went wrong while creating the logger.",
    )

    UNKNOWN_CONFIGURATION_ERROR = ErrorDefinition(
        code="HF-CONFIGURATION-004",
        message="Unknown configuration error.",
    )

    INVALID_LOG_LOCATION = ErrorDefinition(
        code="HF-CONFIGURATION-005",
        message=(
            "Invalid log location: log_directory_name must be a relative folder under the "
            "project directory and log_file_name a plain file name."
        ),
    )
