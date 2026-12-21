"""Load strategy error definitions for HanduFLOW."""

from __future__ import annotations

from handuflow.platform.exceptions.definition import ErrorDefinition


class LoadErrors:
    """Error catalog for running a load strategy against source and target tables. Codes: HF-LOAD-NNN."""

    SOURCE_NOT_FOUND = ErrorDefinition(
        code="HF-LOAD-001",
        message="The source table of the feed does not exist.",
    )

    CUSTOM_SELECTION_SQL_FILE_MISSING = ErrorDefinition(
        code="HF-LOAD-002",
        message="feed_specs.custom_selection is enabled but no sql_file is configured.",
    )

    CUSTOM_SELECTION_SQL_FILE_UNREADABLE = ErrorDefinition(
        code="HF-LOAD-003",
        message="The custom selection SQL file could not be read.",
    )

    CUSTOM_SELECTION_QUERY_FAILED = ErrorDefinition(
        code="HF-LOAD-004",
        message="The custom selection SQL query failed.",
    )

    ENFORCE_SCHEMA_MISMATCH = ErrorDefinition(
        code="HF-LOAD-005",
        message="The source rows do not match feed_specs.enforce_schema.",
    )

    VACUUM_RETENTION_TOO_SHORT = ErrorDefinition(
        code="HF-LOAD-006",
        message="feed_meta.vacuum_hours is below the minimum Delta vacuum retention.",
    )

    OPTIMIZE_FAILED = ErrorDefinition(
        code="HF-LOAD-007",
        message="OPTIMIZE of the target table failed.",
    )

    VACUUM_FAILED = ErrorDefinition(
        code="HF-LOAD-008",
        message="VACUUM of the target table failed.",
    )

    SOURCE_UNREADABLE = ErrorDefinition(
        code="HF-LOAD-009",
        message="The source table of the feed could not be read.",
    )
