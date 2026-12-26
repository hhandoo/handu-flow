"""The steps of the form: fields, labels and help. Data only; rules live in handu-flow.

The help texts are short versions of docs/CONFIGURATION.md and docs/load-types.md.
"""

from __future__ import annotations

import configparser
from typing import Any


def _f(path: str, label: str, kind: str, help: str, **more: Any) -> dict[str, Any]:
    return {"path": path.split("."), "label": label, "kind": kind, "help": help, **more}


def _address(section: str, what: str) -> list[dict[str, Any]]:
    return [
        _f(
            f"{section}.catalog",
            "Catalog",
            "text",
            "Leave empty to use the current catalog of your Spark session, normally spark_catalog.",
        ),
        _f(
            f"{section}.namespace",
            "Namespace",
            "list",
            "The schema (database) the table is in. Add one entry for each part of the name.",
            required=True,
            item="Part",
        ),
        _f(f"{section}.name", "Table name", "text", what, required=True),
        _f(
            f"{section}.format",
            "Table format",
            "text",
            "The three change-feed load types need delta here."
            if section == "source"
            else "The target is written as a Delta table, so this should be delta.",
            required=True,
            suggestions=["delta"],
        ),
    ]


FEED_STEPS: list[dict[str, Any]] = [
    {
        "id": "basics",
        "title": "Basics",
        "intro": "Name the feed and say what must load before it.",
        "fields": [
            _f(
                "feed_meta.unique_identifier",
                "Feed identifier",
                "text",
                "A name for this feed. No other feed in the project may use it.",
                required=True,
            ),
            _f(
                "feed_meta.pipeline",
                "Pipeline",
                "text",
                "An optional label to group feeds, for example nightly.",
            ),
            _f(
                "feed_meta.depends_on",
                "Loads after",
                "list",
                "Feeds that must finish before this one starts. Feeds that do not depend on "
                "each other load in parallel. A circle of dependencies is rejected.",
                item="Feed",
                suggest="feeds",
            ),
        ],
    },
    {
        "id": "load",
        "title": "Load type",
        "intro": "Choose how rows get from the source to the target.",
        "fields": [
            _f(
                "load_details.type",
                "Load type",
                "choice",
                "",
                required=True,
                options="load_types",
                descriptions={
                    "FULL_LOAD": "The target becomes an exact copy of the source. Use it when "
                    "the source is small or fully rewritten each time.",
                    "APPEND_LOAD": "Adds the rows that were inserted into the source. Use it "
                    "when the source only ever grows: events, logs, transactions.",
                    "INCREMENTAL_CDC": "Applies inserts, updates and deletes, so the target "
                    "holds the current state. Use it when the source is large and changes in "
                    "place.",
                    "SCD_TYPE_2": "Keeps the current state and the history of every key. Use "
                    "it when you need to know what a row looked like at an earlier time.",
                },
            ),
        ],
        "note": "APPEND_LOAD, INCREMENTAL_CDC and SCD_TYPE_2 read the source's Delta Change "
        "Data Feed. The source needs the table property delta.enableChangeDataFeed = true, "
        "source and target must both be delta, and a custom selection cannot be used.",
    },
    {
        "id": "source",
        "title": "Source",
        "intro": "The table to read.",
        "fields": _address("source", "The table to read, without its namespace."),
    },
    {
        "id": "target",
        "title": "Target",
        "intro": "The table to write. Only one feed may write a table, and a feed cannot write "
        "its own source.",
        "fields": _address(
            "target",
            "In spark_catalog, use letters, digits and underscores only. The name also becomes "
            "part of the staging table's name.",
        ),
    },
    {
        "id": "keys",
        "title": "Keys and columns",
        "intro": "Say what identifies a row and how the target is laid out.",
        "fields": [
            _f(
                "feed_specs.primary_key",
                "Primary key",
                "text",
                "The column that identifies one row.",
                required=True,
            ),
            _f(
                "feed_specs.composite_key",
                "Composite key",
                "list",
                "Fill this in when one column is not enough. These columns are then the key "
                "instead of the primary key.",
                item="Column",
            ),
            _f(
                "feed_specs.partition_columns",
                "Partition columns",
                "list",
                "The target is stored in one folder per value of these columns. A row with an "
                "empty value in one of them stops the load. Changing the list later rewrites "
                "the whole table.",
                item="Column",
            ),
            _f(
                "feed_specs.enforce_schema",
                "Fixed schema",
                "schema",
                "Load only these fields, cast to these types. Leave it off to take the source's "
                "columns as they are.",
            ),
            _f(
                "feed_specs.custom_selection",
                "Custom selection",
                "group",
                "Read the result of one SQL query instead of the source table. FULL_LOAD only.",
                fields=[
                    _f(
                        "feed_specs.custom_selection.sql_file",
                        "SQL file",
                        "text",
                        "A file with one read-only query. A relative path starts at the project "
                        "folder, for example sql/orders.sql.",
                    ),
                ],
            ),
        ],
    },
    {
        "id": "checks",
        "title": "Quality checks",
        "intro": "Each group runs its checks on one column. Every feed needs at least one group.",
        "fields": [
            _f(
                "data_quality_checks",
                "Check groups",
                "checks",
                "PRE_LOAD reads the source before anything loads; a failed check stops the run. "
                "POST_LOAD reads the target after all feeds loaded; loads are not undone. If "
                "the source is another feed's target, use POST_LOAD.",
                descriptions={
                    "null_check": "No value is NULL.",
                    "not_blank_check": "No text is empty or only white space. NULL is not blank.",
                    "duplicate_check": "No value occurs twice.",
                    "range_check": "Values are at or above the first bound and below the second.",
                    "custom_check": "Your SQL finds the failing rows.",
                },
            ),
        ],
    },
    {
        "id": "maintenance",
        "title": "Maintenance",
        "intro": "What happens to the target table after each load.",
        "fields": [
            _f(
                "feed_meta.vacuum_hours",
                "Keep old versions for (hours)",
                "number",
                "VACUUM removes files of table versions older than this. From 168 (7 days) to "
                "26280 (3 years).",
                required=True,
            ),
            _f(
                "feed_specs.optimize_command",
                "Optimize after loading",
                "group",
                "Runs OPTIMIZE, which joins small files so that queries read faster.",
                fields=[
                    _f(
                        "feed_specs.optimize_command.zorder_by",
                        "Z-order by",
                        "list",
                        "Keeps rows with similar values of these columns together. Choose "
                        "columns you often filter on.",
                        item="Column",
                    ),
                    _f(
                        "feed_specs.optimize_command.where",
                        "Only these partitions",
                        "map",
                        "Limits OPTIMIZE to the partitions with these values. Name one or more "
                        "of the partition columns, with one value each; you need not name all.",
                    ),
                ],
            ),
            _f(
                "feed_meta.lease_wait_seconds",
                "Wait for a busy target (seconds)",
                "number",
                "How long to wait when another run is writing this target, from 0 to 86400. "
                "Empty uses wait_seconds of config.ini.",
            ),
        ],
    },
]


# yes, on, 1 and so on, in the words of the options.
_BOOLEAN_WORDS = {
    word: str(value).lower() for word, value in configparser.ConfigParser.BOOLEAN_STATES.items()
}


def _i(section: str, key: str, label: str, help: str, **more: Any) -> dict[str, Any]:
    return {
        "path": [section, key], "label": label, "kind": more.pop("kind", "text"), "help": help,
        **more,
    }  # fmt: skip


CONFIG_STEPS: list[dict[str, Any]] = [
    {
        "id": "project",
        "title": "Project",
        "intro": "Settings shared by every feed.",
        "fields": [
            _i(
                "DEFAULT",
                "system_name",
                "System name",
                "Letters and digits only. Log records carry this name.",
                required=True,
            ),
            _i(
                "DEFAULT",
                "environment",
                "Environment",
                "Free text, for example dev or prod. It does not change which tables are used.",
                required=True,
                suggestions=["dev", "test", "prod"],
            ),
        ],
    },
    {
        "id": "staging",
        "title": "Staging tables",
        "intro": "Every load writes a staging table first and fills the target from it.",
        "fields": [
            _i(
                "STAGING_LAYER",
                "catalog",
                "Catalog",
                "Catalog of the staging tables. Empty means the session's current catalog.",
                keep_empty=True,
                suggestions=["spark_catalog"],
            ),
            _i(
                "STAGING_LAYER",
                "namespace_comma_separated",
                "Namespace",
                "Schema of the staging tables. Separate several parts with commas.",
                required=True,
            ),
            _i(
                "STAGING_LAYER",
                "table_prefix",
                "Name prefix",
                "Put before every staging table name. May be empty.",
                keep_empty=True,
            ),
            _i(
                "STAGING_LAYER",
                "table_suffix",
                "Name suffix",
                "Put after every staging table name. May be empty.",
                keep_empty=True,
            ),
            _i(
                "STAGING_LAYER",
                "format",
                "Table format",
                "Normally delta.",
                required=True,
                suggestions=["delta"],
            ),
        ],
    },
    {
        "id": "logging",
        "title": "Logging",
        "intro": "Each run writes a log file inside the project folder.",
        "fields": [
            _i(
                "LOGGING",
                "type",
                "Log type",
                "standard writes one file per run in day folders. rotating starts a new file "
                "when the current one is full.",
                kind="select",
                options="logging_types",
                required=True,
            ),
            _i(
                "LOGGING",
                "log_directory_name",
                "Log folder",
                "A folder inside the project, such as logs. Absolute paths and .. are rejected.",
                required=True,
            ),
            _i(
                "LOGGING",
                "log_file_name",
                "Log file name",
                "A plain name without a folder. The run id is added to it.",
                required=True,
            ),
            _i(
                "LOGGING",
                "default_log_level",
                "Log level",
                "How much is logged. DEBUG logs the most.",
                kind="select",
                required=True,
                options=[
                    ["10", "10 – DEBUG"],
                    ["20", "20 – INFO"],
                    ["30", "30 – WARNING"],
                    ["40", "40 – ERROR"],
                ],
            ),
            _i(
                "LOGGING",
                "log_retention_days",
                "Keep logs for (days)",
                "Older day folders are removed when a run starts. 0 keeps everything. "
                "Empty means 10.",
            ),
            _i(
                "LOGGING",
                "log_format",
                "Log format",
                "A Python logging format. Empty uses the default.",
            ),
            _i(
                "LOGGING",
                "max_bytes",
                "File size limit (bytes)",
                "rotating only. Empty means 1048576.",
            ),
            _i("LOGGING", "backup_count", "Rotated files kept", "rotating only. Empty means 5."),
        ],
    },
    {
        "id": "lease",
        "title": "Overlapping runs",
        "intro": "A run reserves (leases) each target table so that two runs never write it at "
        "the same time. All settings are optional; the defaults suit most projects.",
        "fields": [
            _i(
                "LOAD_LEASE",
                "enabled",
                "Use leases",
                "Turn this off only when your schedule makes overlapping runs impossible. "
                "The default is true.",
                kind="select",
                options=[["true", "true"], ["false", "false"]],
                same=_BOOLEAN_WORDS,
            ),
            _i(
                "LOAD_LEASE",
                "duration_seconds",
                "Lease duration (seconds)",
                "How long a lease lasts without renewal, 60 to 86400. It must be longer than the "
                "longest single commit. Empty means 900.",
            ),
            _i(
                "LOAD_LEASE",
                "wait_seconds",
                "Wait for a held lease (seconds)",
                "0 to 86400. Empty means 0: the run stops at once.",
            ),
            _i(
                "LOAD_LEASE",
                "poll_seconds",
                "Look again every (seconds)",
                "Pause between two looks while waiting. Must be below the duration. "
                "Empty means 15.",
            ),
            _i(
                "LOAD_LEASE",
                "skew_allowance_seconds",
                "Clock difference allowed (seconds)",
                "Extra time before another run's lease counts as expired. Empty means 300.",
            ),
            _i(
                "LOAD_LEASE",
                "history_window",
                "History entries read",
                "Newest commits of the target read first, 1 to 10000. Empty means 50.",
            ),
            _i(
                "LOAD_LEASE",
                "commit_margin_seconds",
                "Commit margin (seconds)",
                "Lease time that must be left before a commit, at most two thirds of the "
                "duration. Empty means one third.",
            ),
            _i(
                "LOAD_LEASE",
                "acquire_margin_seconds",
                "Acquire margin (seconds)",
                "A lease whose commit took longer than the duration minus this is not used. "
                "Empty means 60, or a third of the duration when that is smaller.",
            ),
        ],
    },
    {
        "id": "parallel",
        "title": "Parallel loads",
        "intro": "Feeds that do not depend on each other load at the same time. The setting is "
        "optional.",
        "fields": [
            _i(
                "ORCHESTRATION",
                "max_parallel_feeds",
                "Feeds loaded at once",
                "1 to 256. Lower it when the Spark driver runs short of memory. Empty means 32.",
            ),
        ],
    },
    {
        "id": "report",
        "title": "Load report",
        "intro": "Each run writes a page with a diagram of all feeds, the rows they changed and "
        "the results of their checks. Both settings are optional.",
        "fields": [
            _i(
                "OUTBOUND",
                "enabled",
                "Write a load report",
                "The default is true. A report that cannot be written never fails a run.",
                kind="select",
                options=[["true", "true"], ["false", "false"]],
                same=_BOOLEAN_WORDS,
            ),
            _i(
                "OUTBOUND",
                "directory_name",
                "Report folder",
                "A folder in the project, not the log or feed folder. Each run gets "
                "<folder>/<date>/<run id>. Empty means outbound. Old reports are not deleted.",
            ),
        ],
    },
    {
        "id": "restore",
        "title": "Restore points",
        "intro": "After each run that loaded every feed, the state of all targets is noted, so "
        "that they can be put back to it together. The setting is optional.",
        "fields": [
            _i(
                "RESTORE",
                "enabled",
                "Record restore points",
                "The default is true. A restore point that cannot be recorded never fails a run.",
                kind="select",
                options=[["true", "true"], ["false", "false"]],
                same=_BOOLEAN_WORDS,
            ),
        ],
    },
]

# Which step shows the fields a rule checks.
STEP_OF_RULE = {
    "Enforce Feed Meta": "basics",
    "enforce_load_details": "load",
    "enforce_source_and_target": "source",
    "enforce_feed_specs": "keys",
    "enforce_data_quality_checks": "checks",
}
STEP_WORDS = [
    ["OUTBOUND", "report"],
    ["RESTORE", "restore"],
    ["vacuum_hours", "maintenance"],
    ["lease_wait_seconds", "maintenance"],
    ["optimize", "maintenance"],
    ["target", "target"],
    ["STAGING_LAYER", "staging"],
    ["LOAD_LEASE", "lease"],
    ["ORCHESTRATION", "parallel"],
    ["log", "logging"],
    ["system_name", "project"],
    ["environment", "project"],
]
