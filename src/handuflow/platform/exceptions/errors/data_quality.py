"""Data quality error definitions for handu-flow."""

from __future__ import annotations

from handuflow.platform.exceptions.definition import ErrorDefinition


class DataQualityErrors:
    """Error catalog for the handu-flow data quality framework."""

    YML_FILE_NOT_FOUND = ErrorDefinition(
        code="HF-DATA-QUALITY-001",
        message=(
            "YML file specified was not found. Please check the file path and ensure "
            "that the file exists."
        ),
    )

    INVALID_YAML = ErrorDefinition(
        code="HF-DATA-QUALITY-002",
        message="Failed to parse the data quality YAML configuration.",
    )

    INVALID_CONFIGURATION = ErrorDefinition(
        code="HF-DATA-QUALITY-003",
        message="The data quality configuration is invalid.",
    )

    INVALID_FEED_SOURCE_CONFIGURATION = ErrorDefinition(
        code="HF-DATA-QUALITY-004",
        message=(
            "The feed source configuration specified in YML is invalid, please check the "
            "YML file and ensure that the source configuration is correct."
        ),
    )

    INVALID_FEED_METADATA = ErrorDefinition(
        code="HF-DATA-QUALITY-005",
        message="The feed metadata is invalid.",
    )

    INVALID_CHECK_CONFIGURATION = ErrorDefinition(
        code="HF-DATA-QUALITY-006",
        message="The data quality check configuration is invalid.",
    )

    UNKNOWN_CHECK_TYPE = ErrorDefinition(
        code="HF-DATA-QUALITY-007",
        message="Unsupported data quality check type.",
    )

    CHECK_CONFIGURATION_PARSE_ERROR = ErrorDefinition(
        code="HF-DATA-QUALITY-008",
        message="Failed to parse the data quality check configuration.",
    )

    DEPENDENCY_DATASET_NOT_FOUND = ErrorDefinition(
        code="HF-DATA-QUALITY-009",
        message="The required dependency dataset was not found.",
    )

    TABLE_NOT_FOUND = ErrorDefinition(
        code="HF-DATA-QUALITY-010",
        message="The requested table was not found.",
    )

    COLUMN_NOT_FOUND = ErrorDefinition(
        code="HF-DATA-QUALITY-011",
        message="The requested column was not found.",
    )

    SQL_QUERY_ERROR = ErrorDefinition(
        code="HF-DATA-QUALITY-012",
        message="Failed to execute the SQL query for the data quality check.",
    )

    CHECK_EXECUTION_FAILED = ErrorDefinition(
        code="HF-DATA-QUALITY-013",
        message="The data quality check execution failed.",
    )

    INVALID_DEPENDENCY_DATASET = ErrorDefinition(
        code="HF-DATA-QUALITY-014",
        message="Dependency dataset configuration is invalid or missing required fields.",
    )

    INVALID_FEED_TARGET_CONFIGURATION = ErrorDefinition(
        code="HF-DATA-QUALITY-015",
        message=(
            "The feed target configuration specified in YML is invalid, please check the "
            "YML file and ensure that the target configuration is correct."
        ),
    )

    INVALID_RUN_TYPE = ErrorDefinition(
        code="HF-DATA-QUALITY-016",
        message="Unsupported data quality run type; expected PRE_LOAD or POST_LOAD.",
    )

    # C30/C18 lease and run snapshot (numbers may be renumbered at merge)
    SOURCE_CHANGED_DURING_CHECK = ErrorDefinition(
        code="HF-DATA-QUALITY-017",
        message=(
            "A table a data quality check reads moved away from the version this run pinned "
            "(a commit landed or the table was replaced) before or while the check ran, so "
            "the check may not have seen the pinned version. Run the checks again."
        ),
        recoverable=True,
    )

    CUSTOM_CHECK_NOT_A_QUERY = ErrorDefinition(
        code="HF-DATA-QUALITY-018",
        message=(
            "A custom_check holds a statement, not a read-only query: sql_query_full_dataset "
            "and sql_query_fail_dataset must each hold exactly one query (SELECT, WITH, "
            "VALUES, TABLE or FROM ... SELECT). Statements such as INSERT, DELETE, DROP, "
            "CREATE or SET are refused before anything runs."
        ),
    )

    UNKNOWN = ErrorDefinition(
        code="HF-DATA-QUALITY-999",
        message="An unexpected error occurred while executing data quality checks.",
    )
