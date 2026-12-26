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

    # C30/C18 lease and run snapshot (numbers may be renumbered at merge)
    INVALID_LOAD_LEASE = ErrorDefinition(
        code="HF-CONFIGURATION-006",
        message=(
            "Invalid [LOAD_LEASE] section in config.ini: a key is unknown or a value is not "
            "a valid boolean or whole number in its allowed range."
        ),
    )

    INVALID_OUTBOUND = ErrorDefinition(
        code="HF-CONFIGURATION-007",
        message=(
            "Invalid [OUTBOUND] section in config.ini: a key is unknown, enabled is not a "
            "boolean, or directory_name is not a folder of its own under the project directory."
        ),
    )

    INVALID_ORCHESTRATION = ErrorDefinition(
        code="HF-CONFIGURATION-008",
        message=(
            "Invalid [ORCHESTRATION] section in config.ini: a key is unknown or "
            "max_parallel_feeds is not a whole number in its allowed range."
        ),
    )

    INVALID_RESTORE = ErrorDefinition(
        code="HF-CONFIGURATION-009",
        message=(
            "Invalid [RESTORE] section in config.ini: a key is unknown or enabled is not a boolean."
        ),
    )
