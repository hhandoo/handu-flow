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
            "The source's change data for the versions to load does not exist (vacuumed, "
            "recorded before the change feed was enabled, or not readable across a schema "
            "change). To recover without losing anything, set the target table property "
            "handuflow.nextLoadMode = 'SNAPSHOT_COMPARISON' so the next run compares source "
            "snapshots instead of reading the change feed. Do not drop an APPEND_LOAD or "
            "SCD_TYPE_2 target: it holds rows or history the source no longer has. Only for "
            "INCREMENTAL_CDC, or when the older snapshot is no longer readable either, drop "
            "the target so the next run does an initial load from the current source."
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
            "The same key appears twice in the initial-load snapshot, twice in one "
            "source commit, or twice in the source snapshot at the pinned version."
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

    CHANGE_FEED_READ_FAILED = ErrorDefinition(
        code="HF-LOAD-021",
        message=(
            "Reading the source's change data or an older source snapshot failed for a reason "
            "other than missing change data (for example a network, storage or cluster "
            "error). Nothing was written; the change data may still exist. Run the load "
            "again; do not drop the target."
        ),
        recoverable=True,
    )

    CONCURRENT_LOAD = ErrorDefinition(
        code="HF-LOAD-022",
        message=(
            "Another run loaded the same target while this run was loading it (the target's "
            "handuflow.sourceVersion or this run's staging table changed under it). This run "
            "did not record progress. Run the load again, and do not run the same feed twice "
            "at the same time."
        ),
        recoverable=True,
    )

    PARTITIONING_FAILED = ErrorDefinition(
        code="HF-LOAD-027",
        message=(
            "Applying feed_specs.partition_columns to the target table failed (for example a "
            "partition column the target does not have). The load's data and progress were "
            "already committed; fix partition_columns, and the next run that loads a source "
            "change partitions the target."
        ),
    )

    CUSTOM_SELECTION_NOT_A_QUERY = ErrorDefinition(
        code="HF-LOAD-028",
        message=(
            "The custom selection SQL file holds a statement, not a read-only query: it "
            "must hold exactly one query (SELECT, WITH, VALUES, TABLE or FROM ... SELECT). "
            "Statements such as INSERT, DELETE, DROP, CREATE or SET are refused before "
            "anything runs."
        ),
    )

    LOAD_TIME_NOT_AFTER_TARGET = ErrorDefinition(
        code="HF-LOAD-029",
        message=(
            "The load time (the driver's clock, UTC) is not later than the newest validity "
            "time already in the SCD_TYPE_2 target, so the new versions would break the "
            "target's history. Nothing was written. Check the driver's clock and run the "
            "load again."
        ),
        recoverable=True,
    )
