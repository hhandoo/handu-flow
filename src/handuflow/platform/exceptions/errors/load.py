"""Load strategy error definitions for handu-flow."""

from __future__ import annotations

from handuflow.platform.exceptions.definition import ErrorDefinition


class LoadErrors:
    """Error catalog for running a load strategy against source and target tables.

    Codes: HF-LOAD-NNN.
    """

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

    SOURCE_VERSION_REGRESSED = ErrorDefinition(
        code="HF-LOAD-010",
        message=(
            "The source went back in time: its Delta version is older than the version the "
            "target was last loaded from, or the source table was recreated. To recover, drop "
            "the target table so the next run does an initial load."
        ),
    )

    CHANGE_FEED_NOT_ENABLED = ErrorDefinition(
        code="HF-LOAD-011",
        message=(
            "The source has no Delta Change Data Feed (delta.enableChangeDataFeed is not true). "
            "Enable it with ALTER TABLE <source> SET TBLPROPERTIES "
            "(delta.enableChangeDataFeed = true)."
        ),
    )

    CHANGE_FEED_UNAVAILABLE = ErrorDefinition(
        code="HF-LOAD-012",
        message=(
            "The source's change data for the versions to load is not available (vacuumed, "
            "recorded before the change feed was enabled, or no longer readable). To recover, "
            "drop the target table so the next run does an initial load."
        ),
    )

    LOAD_TYPE_MISMATCH = ErrorDefinition(
        code="HF-LOAD-013",
        message="The target was loaded by a different load type (handuflow.loadType).",
    )

    TARGET_NOT_MANAGED = ErrorDefinition(
        code="HF-LOAD-014",
        message=(
            "The target exists but was not created by this handu-flow load type "
            "(handuflow.loadType or handuflow.sourceVersion is missing); it is not reused."
        ),
    )

    RESERVED_COLUMN = ErrorDefinition(
        code="HF-LOAD-015",
        message=(
            "A source column uses a reserved name: names starting with __x_, _change_type, "
            "_commit_version and _commit_timestamp are reserved."
        ),
    )

    KEY_COLUMN_MISSING = ErrorDefinition(
        code="HF-LOAD-016",
        message=(
            "A key column (feed_specs.composite_key or primary_key) is missing from the source."
        ),
    )

    NULL_KEY = ErrorDefinition(
        code="HF-LOAD-017",
        message="A key column of the change set holds a null.",
    )

    DUPLICATE_KEY = ErrorDefinition(
        code="HF-LOAD-018",
        message=(
            "The same key appears twice in the initial-load snapshot, or twice in one "
            "source commit."
        ),
    )

    SCHEMA_CHANGE_INCOMPATIBLE = ErrorDefinition(
        code="HF-LOAD-019",
        message="The type of an existing column changed in the source; the target was not changed.",
    )

    CUSTOM_SELECTION_NOT_SUPPORTED = ErrorDefinition(
        code="HF-LOAD-020",
        message="feed_specs.custom_selection cannot be enabled for this load type.",
    )
